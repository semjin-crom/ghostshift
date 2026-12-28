#!/usr/bin/env python3
"""GhostShift — overnight stand-in agent on a Fly.io Sprite.

Single-file server (Python stdlib only).
Pipeline: text POST -> file queue -> memory search -> LLM investigation
          -> isolated test run (stage 2, optional) -> draft PR (optional)
          -> completion notice -> back to sleep.

Two layers (PLAN.md):
  - Public layer: fixed-sample replay + memory search only. No code execution.
  - Judge layer: live pipeline behind a token (env GS_JUDGE_TOKEN), presets or
    free text up to 2000 chars, 1 job at a time, 20/day, 100 total.

Connector access goes through the Sprites gateway; raw provider keys never
live on this machine. Gateway base URL is generation-dependent and MUST be
recorded at gate time:
  - Sprites 2: http://sprite.internal/v1/gateway
  - legacy:    https://api.sprites.dev/v1/gateway
Set env GS_GATEWAY_BASE accordingly. Until the gate is measured, live
connector calls fail closed and the job finishes at stage 1 with the reason
recorded (never silently faked).

Local verification stub: GS_LLM_STUB=1 makes the "LLM" deterministic so the
wiring can be tested without any connector. Stub results are labelled.
Real generation goes through the Sprites gateway's Custom API connector
(provider "custom_api", upstream OpenRouter): the connection is resolved
from GET {GS_GATEWAY_BASE}/list?provider=custom_api at call time, and the
gateway attaches the credentials, so no raw API key lives on this machine.
"""
import hashlib
import json
import os
import queue
import re
import subprocess
import threading
import time
import urllib.request
import urllib.error
import uuid
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

APP_DIR = Path(__file__).resolve().parent
DATA_DIR = Path(os.environ.get("GS_DATA", APP_DIR / "data"))
JOBS_DIR = DATA_DIR / "jobs"
WORK_DIR = DATA_DIR / "work"
JOBS_DIR.mkdir(parents=True, exist_ok=True)
WORK_DIR.mkdir(parents=True, exist_ok=True)

JUDGE_TOKEN = os.environ.get("GS_JUDGE_TOKEN", "")
GATEWAY_BASE = os.environ.get("GS_GATEWAY_BASE", "").rstrip("/")
LLM_STUB = os.environ.get("GS_LLM_STUB", "") == "1"
LLM_MODEL = os.environ.get("GS_LLM_MODEL", "openai/gpt-4o-mini")
LLM_PROVIDER = os.environ.get("GS_LLM_PROVIDER", "custom_api")
# Stage-2 delivery target: the dedicated sandbox repo created for this
# project during the event window. Fixed on purpose — never the owner's
# existing repositories. Draft PRs only, never auto-merged.
GITHUB_REPO = os.environ.get("GS_GITHUB_REPO", "semjin-crom/ghostshift-sandbox")
# Test hook (retention gate): make the stub "investigation" take this many
# seconds so a ~3 min dummy job can prove disconnect/idle survival.
STUB_DELAY = float(os.environ.get("GS_STUB_DELAY", "0"))
KEEP_AWAKE = os.environ.get("GS_KEEP_AWAKE", "1") == "1"
MEMORY_BACKEND = os.environ.get("GS_MEMORY_BACKEND", "local")  # local | pinecone

MAX_INPUT_CHARS = 2000
MAX_JOBS_PER_DAY = 20
MAX_JOBS_TOTAL = 100
STAGE2_CAP_SECONDS = 15 * 60
MAX_REPAIRS = 2
STEP_ORDER = ["transcribe", "memory", "investigate", "test", "pr", "notify"]

job_queue: "queue.Queue[str]" = queue.Queue()
state_lock = threading.Lock()


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def today_key() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


# ---------------------------------------------------------------- memory ---
def load_memory_entries():
    """Real entries (approved under FAILURE_CRITERIA.md) win over mock data."""
    real = APP_DIR / "memory_real.json"
    path = real if real.exists() else APP_DIR / "memory_mock.json"
    data = json.loads(path.read_text(encoding="utf-8"))
    return data["entries"], path.name


def tokenize(text: str):
    toks = re.findall(r"[a-z0-9]+", text.lower())
    toks += [c for c in text if "぀" <= c <= "鿿"]
    return toks


def memory_search_local(query: str, top_k: int = 3):
    entries, _ = load_memory_entries()
    q = tokenize(query)
    scored = []
    for e in entries:
        hay = tokenize(" ".join([e.get("situation", ""), e.get("failure", ""),
                                  e.get("lesson", ""), " ".join(e.get("keywords", []))]))
        overlap = sum(1 for t in set(q) if t in hay)
        kw_hit = sum(1 for k in e.get("keywords", []) if k.lower() in query.lower())
        score = overlap + 3 * kw_hit
        if score > 0:
            scored.append((score, e))
    scored.sort(key=lambda x: -x[0])
    return [e for _, e in scored[:top_k]]


def memory_search(query: str):
    """Returns (hits, backend_note). Pinecone path fails closed until gated."""
    if MEMORY_BACKEND == "pinecone":
        try:
            return gateway_memory_search(query), "pinecone (gateway)"
        except Exception as exc:  # fall back to local, and say so
            return memory_search_local(query), f"local fallback (pinecone error: {exc})"
    return memory_search_local(query), "local"


# ---------------------------------------------------------------- gateway --
def gateway_call(path: str, payload: dict, timeout: int = 120) -> dict:
    """Call a connector through the Sprites gateway. Fails closed if unset."""
    if not GATEWAY_BASE:
        raise RuntimeError("GS_GATEWAY_BASE not set (connector gate not measured yet)")
    req = urllib.request.Request(
        GATEWAY_BASE + path,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def gateway_get(path: str, timeout: int = 30) -> dict:
    if not GATEWAY_BASE:
        raise RuntimeError("GS_GATEWAY_BASE not set (connector gate not measured yet)")
    req = urllib.request.Request(GATEWAY_BASE + path, method="GET")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


_gw_base_cache: dict = {}


def resolve_gateway_base(provider: str) -> str:
    """Resolve a provider connection's gateway_base_url from the gateway
    list (connection IDs change when the owner reconnects, so never hardcode
    one). Short-lived per-provider cache."""
    now = time.time()
    hit = _gw_base_cache.get(provider)
    if hit and now - hit["at"] < 600:
        return hit["base"]
    out = gateway_get(f"/list?provider={provider}")
    for conn in out.get("connections", []):
        if conn.get("provider") == provider and conn.get("gateway_base_url"):
            base = conn["gateway_base_url"].rstrip("/")
            _gw_base_cache[provider] = {"base": base, "at": now}
            return base
    raise RuntimeError(f"no {provider} connection on the gateway "
                       "(connector not configured by the owner)")


def resolve_llm_base() -> str:
    return resolve_gateway_base(LLM_PROVIDER)


def gateway_api(base: str, method: str, path: str, payload: dict = None,
                timeout: int = 60) -> dict:
    """Call a provider API through a resolved gateway base. The gateway
    attaches the credentials; no provider key lives on this machine."""
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    req = urllib.request.Request(
        base + path, data=data, method=method,
        headers={"Content-Type": "application/json",
                 "Accept": "application/vnd.github+json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read().decode("utf-8")
            return json.loads(body) if body else {}
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", "replace")[:400] if exc.fp else ""
        raise RuntimeError(f"gateway {method} {path} -> HTTP {exc.code}: {detail}")


def gateway_memory_search(query: str):
    # Path shape is connector-specific and is fixed at gate time (GATE_TABLE).
    out = gateway_call("/pinecone/query", {"query": query, "top_k": 3})
    return out.get("matches", [])


def keep_awake(acquire: bool) -> str:
    """S2 keep-awake hold (gate-measured): a running job must not let the
    Sprite warm-stop mid-shift. Bounded hold, always released at job end."""
    if not KEEP_AWAKE:
        return "disabled (GS_KEEP_AWAKE=0)"
    try:
        args = ["sprite-env", "keep-awake", "--for", "20m"] if acquire \
            else ["sprite-env", "keep-awake", "--release"]
        proc = subprocess.run(args, capture_output=True, text=True, timeout=15)
        return (proc.stdout or proc.stderr).strip()[:200] or "ok"
    except Exception as exc:
        return f"unavailable: {exc}"


LLM_SYSTEM = (
    "You are GhostShift, an overnight stand-in agent. You receive one short "
    "work request, sometimes with a relevant past failure you must not repeat. "
    "Respond with a single JSON object and nothing else, with these keys:\n"
    '- "report": a concise investigation report (plain text): what you '
    "checked, the conclusion, and — if a past failure was supplied — the "
    "decision it changed and why.\n"
    '- "code": if the request can be served by a small self-contained Python '
    "prototype, the complete source of solution.py (standard library only, "
    'no network, no file writes outside the working directory); else "".\n'
    '- "test": if code is non-empty, a runnable test_solution.py that imports '
    "solution, asserts the key behaviours and prints PASS; else \"\".\n"
    "Keep the prototype minimal. Never invent sources you did not check."
)


def _parse_llm_json(content: str) -> dict:
    """Parse the model's JSON; degrade honestly to report-only if it is not
    JSON (the raw text still becomes the report, never silently dropped)."""
    text = content.strip()
    if text.startswith("```"):
        text = re.sub(r"^```(?:json)?\s*|\s*```$", "", text, flags=re.S)
    try:
        out = json.loads(text)
        if isinstance(out, dict):
            return out
    except json.JSONDecodeError:
        pass
    return {"report": content, "code": "", "test": ""}


def llm_generate(prompt: str) -> dict:
    """Returns {report, code, test, stub, model, usage}.
    code/test may be empty (stage 1 only). Real path: OpenRouter chat
    completions through the gateway's Custom API connector."""
    if LLM_STUB:
        if STUB_DELAY > 0:
            time.sleep(STUB_DELAY)
        return {
            "report": ("[STUB] Investigation report generated by the local stub "
                       "for wiring verification. Real generation goes through "
                       "the Custom API connector (OpenRouter) via the gateway.\n\n"
                       f"Request summary: {prompt[:200]}"),
            "code": "def add(a, b):\n    return a + b\n",
            "test": ("from solution import add\n\n"
                     "def test_add():\n    assert add(2, 3) == 5\n    assert add(-1, 1) == 0\n\n"
                     "if __name__ == '__main__':\n    test_add()\n    print('PASS')\n"),
            "stub": True, "model": "stub", "usage": None,
        }
    base = resolve_llm_base()
    payload = {
        "model": LLM_MODEL,
        "messages": [
            {"role": "system", "content": LLM_SYSTEM},
            {"role": "user", "content": prompt},
        ],
        "response_format": {"type": "json_object"},
        "usage": {"include": True},
    }
    req = urllib.request.Request(
        base + "/chat/completions",
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=300) as resp:
            out = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", "replace")[:500] if exc.fp else ""
        raise RuntimeError(f"LLM gateway call failed: HTTP {exc.code} {detail}")
    choices = out.get("choices") or []
    if not choices:
        raise RuntimeError(f"LLM returned no choices: {json.dumps(out)[:300]}")
    content = (choices[0].get("message") or {}).get("content") or ""
    parsed = _parse_llm_json(content)
    usage = out.get("usage") or {}
    return {
        "report": parsed.get("report", ""),
        "code": parsed.get("code", "") or "",
        "test": parsed.get("test", "") or "",
        "stub": False,
        "model": out.get("model", LLM_MODEL),
        "usage": {
            "prompt_tokens": usage.get("prompt_tokens"),
            "completion_tokens": usage.get("completion_tokens"),
            "total_tokens": usage.get("total_tokens"),
            "cost": usage.get("cost"),
        },
    }


def github_create_pr(job: dict, gen: dict) -> str:
    """Stage 2 delivery: branch + commits + draft PR on the dedicated
    sandbox repo, entirely through the gateway GitHub API (Contents API).
    Draft only — never merged. Fails closed with the reason on any error."""
    import base64 as b64
    base = resolve_gateway_base("github")
    repo_path = f"/repos/{GITHUB_REPO}"
    repo = gateway_api(base, "GET", repo_path)
    default_branch = repo.get("default_branch", "main")
    ref = gateway_api(base, "GET", f"{repo_path}/git/ref/heads/{default_branch}")
    base_sha = ref["object"]["sha"]
    branch = f"ghostshift/job-{job['id']}"
    gateway_api(base, "POST", f"{repo_path}/git/refs",
                {"ref": f"refs/heads/{branch}", "sha": base_sha})

    stage2 = job.get("stage2") or {}
    mem = (job.get("memory") or {}).get("hits") or []
    report_md = f"# GhostShift run {job['id']}\n\n## Request\n\n{job['text']}\n\n"
    if mem:
        top = mem[0]
        report_md += ("## Past failure matched\n\n"
                      f"- Failure: {top.get('failure', '')}\n"
                      f"- Lesson: {top.get('lesson', '')}\n"
                      f"- Decision changed: {top.get('decision_change', '')}\n\n")
    report_md += (f"## Investigation report\n\n{job.get('report', '')}\n\n"
                  f"## Test result\n\npassed={stage2.get('passed')} "
                  f"attempts={stage2.get('attempts')}\n\n"
                  f"```\n{(stage2.get('log') or '')[-800:]}\n```\n")
    files = {
        "solution.py": gen.get("code", ""),
        "test_solution.py": gen.get("test", ""),
        "REPORT.md": report_md,
    }
    for name, content in files.items():
        gateway_api(base, "PUT", f"{repo_path}/contents/{name}", {
            "message": f"GhostShift job {job['id']}: add {name}",
            "content": b64.b64encode(content.encode("utf-8")).decode("ascii"),
            "branch": branch,
        })
    title = f"GhostShift: {job['text'][:60]}"
    body = (f"Opened by GhostShift (job {job['id']}) after the prototype's "
            f"tests passed on the Sprite (attempts={stage2.get('attempts')}).\n\n"
            f"{(job.get('report') or '')[:1500]}\n\n"
            f"See REPORT.md on this branch for the full report, the matched "
            f"past failure, and the test log. Draft only — not merged.")
    pr = gateway_api(base, "POST", f"{repo_path}/pulls", {
        "title": title, "body": body, "head": branch,
        "base": default_branch, "draft": True,
    })
    return pr.get("html_url", "")


def send_notice(job: dict) -> str:
    """Completion notice via AgentMail/Postmark connector. Optional step."""
    gateway_call("/mail/send", {"job_id": job["id"], "status": job["status"]})
    return "sent"


# ------------------------------------------------------------------ jobs ---
def job_path(job_id: str) -> Path:
    return JOBS_DIR / f"{job_id}.json"


def save_job(job: dict):
    job_path(job["id"]).write_text(json.dumps(job, ensure_ascii=False, indent=1),
                                   encoding="utf-8")


def load_job(job_id: str):
    p = job_path(job_id)
    if not p.exists():
        return None
    return json.loads(p.read_text(encoding="utf-8"))


def set_step(job: dict, step: str, status: str, note: str = ""):
    job["steps"][step] = {"status": status, "note": note, "at": now_iso()}
    job["updated_at"] = now_iso()
    save_job(job)


def counters() -> dict:
    p = DATA_DIR / "counters.json"
    if p.exists():
        return json.loads(p.read_text(encoding="utf-8"))
    return {"total": 0, "days": {}}


def bump_counters():
    c = counters()
    c["total"] += 1
    c["days"][today_key()] = c["days"].get(today_key(), 0) + 1
    (DATA_DIR / "counters.json").write_text(json.dumps(c), encoding="utf-8")
    return c


def run_stage2(job: dict, gen: dict) -> dict:
    """Run generated code+test in an isolated dir. Repairs capped (2 / 15 min)."""
    started = time.time()
    workdir = WORK_DIR / job["id"]
    workdir.mkdir(parents=True, exist_ok=True)
    code, test = gen.get("code", ""), gen.get("test", "")
    attempts = 0
    last_log = ""
    repair_calls = []
    while True:
        attempts += 1
        (workdir / "solution.py").write_text(code, encoding="utf-8")
        (workdir / "test_solution.py").write_text(test, encoding="utf-8")
        try:
            proc = subprocess.run(
                ["python3", "test_solution.py"], cwd=workdir,
                capture_output=True, text=True, timeout=120)
            last_log = (proc.stdout + proc.stderr)[-2000:]
            passed = proc.returncode == 0
        except subprocess.TimeoutExpired:
            last_log, passed = "test timed out (120s)", False
        result = {"passed": passed, "attempts": attempts, "log": last_log,
                  "repair_calls": repair_calls}
        if passed:
            return result
        if attempts > MAX_REPAIRS or (time.time() - started) > STAGE2_CAP_SECONDS:
            return result
        # Repair: ask the model again (stub cannot repair -> stop honestly)
        if LLM_STUB:
            return result
        gen = llm_generate(
            f"The test failed. Fix the code.\nCode:\n{code}\nTest:\n{test}\nLog:\n{last_log}")
        repair_calls.append({"model": gen.get("model"),
                             "usage": gen.get("usage")})
        code, test = gen.get("code", code), gen.get("test", test)


def process_job(job_id: str):
    job = load_job(job_id)
    if not job:
        return
    job["status"] = "working"
    job["started_at"] = now_iso()
    job["keep_awake"] = keep_awake(acquire=True)
    save_job(job)
    try:
        # 1. transcribe: text input -> not applicable, closed honestly
        set_step(job, "transcribe", "done", "text input (audio path not in MVP scope)")
        # 2. memory
        hits, backend = memory_search(job["text"])
        job["memory"] = {"backend": backend, "hits": hits}
        if hits:
            top = hits[0]
            job["memory"]["decision_change"] = top.get("decision_change", "")
            set_step(job, "memory", "done",
                     f"{len(hits)} hit(s) via {backend}; top={top.get('id')}")
        else:
            set_step(job, "memory", "done", "no matching failure memory")
        # 3. investigate (+ optional stage-2 generation)
        prompt = job["text"]
        if hits:
            prompt += ("\n\nRelevant past failure (do not repeat it): "
                       + json.dumps(hits[0], ensure_ascii=False))
        gen = llm_generate(prompt)
        job["report"] = gen.get("report", "")
        job["generation_stub"] = bool(gen.get("stub"))
        job["generation"] = {
            "stub": bool(gen.get("stub")),
            "model": gen.get("model"),
            "provider": LLM_PROVIDER if not gen.get("stub") else "local stub",
            "usage": gen.get("usage"),
        }
        set_step(job, "investigate", "done",
                 "stub generation (wiring check)" if gen.get("stub")
                 else f"via gateway ({LLM_PROVIDER}/OpenRouter, {gen.get('model')})")
        # 4. test (stage 2 only when code was produced)
        stage2 = None
        if gen.get("code") and gen.get("test"):
            stage2 = run_stage2(job, gen)
            job["stage2"] = stage2
            set_step(job, "test", "done" if stage2["passed"] else "failed",
                     f"attempts={stage2['attempts']}")
        else:
            set_step(job, "test", "not_run", "no prototype produced (stage 1 only)")
        # 5. PR only when tests passed
        if stage2 and stage2["passed"]:
            try:
                url = github_create_pr(job, gen)
                job["pr_url"] = url
                set_step(job, "pr", "done", url)
            except Exception as exc:
                set_step(job, "pr", "failed", f"gateway PR failed: {exc}")
        else:
            set_step(job, "pr", "not_run", "tests did not pass / stage 1 only")
        # 6. notice (optional; failure never fails the job)
        try:
            send_notice(job)
            set_step(job, "notify", "done", "sent via gateway")
        except Exception as exc:
            set_step(job, "notify", "not_run", f"connector unavailable: {exc}")
        job["status"] = "done"
    except Exception as exc:
        job["status"] = "failed"
        job["error"] = str(exc)
    finally:
        # Always release the hold so the Sprite can go back to sleep.
        job["keep_awake_release"] = keep_awake(acquire=False)
    job["finished_at"] = now_iso()
    save_job(job)


def worker_loop():
    while True:
        job_id = job_queue.get()
        try:
            process_job(job_id)
        finally:
            job_queue.task_done()


threading.Thread(target=worker_loop, daemon=True).start()


def requeue_persisted_jobs():
    """A job accepted before a warm-stop must still finish after the wake:
    job files live on the persistent disk, so re-enqueue anything that was
    left queued/working by a previous process."""
    for p in sorted(JOBS_DIR.glob("*.json")):
        try:
            j = json.loads(p.read_text(encoding="utf-8"))
        except Exception:
            continue
        if j.get("status") in ("queued", "working"):
            j["status"] = "queued"
            j["resumed_at"] = now_iso()
            save_job(j)
            job_queue.put(j["id"])


requeue_persisted_jobs()


def create_job(text: str, source: str) -> dict:
    c = counters()
    if c["total"] >= MAX_JOBS_TOTAL:
        raise RuntimeError("total live-job budget exhausted (100)")
    if c["days"].get(today_key(), 0) >= MAX_JOBS_PER_DAY:
        raise RuntimeError("daily live-job budget exhausted (20)")
    digest = hashlib.sha256(text.encode("utf-8")).hexdigest()[:12]
    for p in JOBS_DIR.glob("*.json"):
        j = json.loads(p.read_text(encoding="utf-8"))
        if j.get("digest") == digest and j.get("status") in ("queued", "working"):
            raise RuntimeError(f"duplicate of running job {j['id']}")
    job = {
        "id": uuid.uuid4().hex[:10],
        "digest": digest,
        "text": text,
        "source": source,
        "status": "queued",
        "created_at": now_iso(),
        "steps": {s: {"status": "waiting", "note": "", "at": ""} for s in STEP_ORDER},
    }
    save_job(job)
    bump_counters()
    job_queue.put(job["id"])
    return job


def latest_job():
    files = sorted(JOBS_DIR.glob("*.json"), key=lambda p: p.stat().st_mtime)
    if not files:
        return None
    return json.loads(files[-1].read_text(encoding="utf-8"))


# -------------------------------------------------------------------- UI ---
PAGE = """<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>GhostShift — night desk</title>
<style>
 :root{--bg:#0a0f1e;--panel:#131a2e;--ink:#d8dce6;--meta:#7c869e;
 --amber:#e8a33d;--red:#c8453c;--green:#3f9e7a;--line:#232c47}
 *{box-sizing:border-box} body{margin:0;background:var(--bg);color:var(--ink);
 font-family:Georgia,'Hiragino Mincho ProN',serif}
 .mono{font-family:ui-monospace,Menlo,Consolas,monospace}
 main{max-width:880px;margin:0 auto;padding:28px 18px 60px}
 h1{font-size:20px;font-weight:normal;letter-spacing:.12em}
 .state{font-size:26px;margin:18px 0 4px}
 .amber{color:var(--amber)} .dim{color:var(--meta)} .green{color:var(--green)}
 .panel{background:var(--panel);border:1px solid var(--line);border-radius:6px;
 padding:16px 18px;margin:14px 0}
 .steps{list-style:none;margin:0;padding:0}
 .steps li{padding:7px 0;border-bottom:1px solid var(--line);display:flex;
 justify-content:space-between;gap:12px}
 .steps li:last-child{border-bottom:none}
 .st-done{color:var(--meta)} .st-running{color:var(--amber)}
 .st-failed{color:var(--red)} .st-not_run{color:var(--meta)}
 .failure{border:1.5px solid var(--red);border-radius:6px;padding:16px 18px;margin:14px 0}
 .failure h3{margin:0 0 8px;color:var(--red);font-size:15px;letter-spacing:.08em}
 textarea{width:100%;background:#0d1326;color:var(--ink);border:1px solid var(--line);
 border-radius:6px;padding:10px;font-size:15px}
 button{background:var(--amber);color:#14100a;border:none;border-radius:6px;
 padding:10px 18px;font-size:15px;cursor:pointer}
 pre{white-space:pre-wrap;font-size:13px}
 .topbar{position:sticky;top:0;z-index:10;background:var(--bg);
 border-bottom:1px solid var(--line);padding:10px 18px;display:flex;
 flex-wrap:wrap;align-items:baseline;gap:8px 18px}
 .topbar .brand{color:var(--ink);text-decoration:none;font-size:16px;
 letter-spacing:.12em}
 .topbar nav{display:flex;flex-wrap:wrap;gap:6px 14px}
 .topbar nav a{color:var(--meta);text-decoration:none;font-size:13px}
 .topbar nav a:hover{color:var(--ink)}
 section{scroll-margin-top:64px}
 .howto{list-style:none;margin:0;padding:0;counter-reset:step}
 .howto li{padding:9px 0;border-bottom:1px solid var(--line)}
 .howto li:last-child{border-bottom:none}
 .howto b{font-weight:normal;color:var(--ink)}
 .note{font-size:13px;line-height:1.55}
 footer{margin-top:26px;padding-top:14px;border-top:1px solid var(--line)}
 footer a{color:var(--meta);text-decoration:none;font-size:13px}
 footer a:hover{color:var(--ink)}
</style></head><body>
<header class="topbar">
<a class="brand" href="#top">GHOSTSHIFT <span class="dim mono" style="font-size:11px">night desk</span></a>
<nav>
<a href="#status">Status</a>
<a href="#how">How it works</a>
<a href="#log">Shift log</a>
<a href="#report-sec">Report</a>
<a href="#memory">Memory search</a>
</nav>
</header>
<main id="top">
<section id="status">
<div class="dim" style="letter-spacing:.1em;font-size:12px">STATUS — LATEST RUN</div>
<div id="state" class="state">💤 Sleeping</div>
<div id="meta" class="dim mono" style="font-size:12px"></div>
<div id="status-note" class="dim note" style="margin-top:6px">No runs yet — the Sprite is asleep, and no compute is charged while it sleeps.</div>
</section>
<section id="how" class="panel">
<div class="dim" style="margin-bottom:8px;letter-spacing:.08em">HOW IT WORKS</div>
<ol class="howto">
<li><b>1. Leave a note before bed.</b> <span class="note">A short text request is enough. (Voice memos are planned; audio transcription is not connected yet.)</span></li>
<li><b>2. The Sprite wakes and checks its memory.</b> <span class="note">It searches a record of past failures, and states the decision that memory changes — so the same mistake is not made twice.</span></li>
<li><b>3. It investigates and tests for real.</b> <span class="note">The work happens on this Sprite's own Linux, with a persistent disk: a sourced report, plus a minimal prototype that is actually run. Only work whose tests pass is kept.</span></li>
<li><b>4. It reports, then sleeps.</b> <span class="note">When the job ends, the connection closes and the Sprite goes back to sleep. While it is asleep, no compute is charged.</span></li>
</ol>
<div class="note" style="margin-top:12px">
<p style="margin:6px 0"><b>Public layer</b> — this page, no sign-in: the live status, the latest run's log and report, and searching the failure memory. Nothing on this layer executes code.</p>
<p style="margin:6px 0"><b>Judge layer</b> — with a token, the full pipeline runs live: investigation, prototype tests, and — only when the tests pass — a draft pull request on a dedicated sandbox repository. Not connected yet: voice transcription and email notification — in the shift log those steps close with the reason shown, never silently faked.</p>
</div>
</section>
<div class="panel" id="log"><div class="dim" style="margin-bottom:8px">SHIFT LOG</div>
<ul class="steps" id="steps"></ul></div>
<div id="failure"></div>
<div class="panel" id="report-sec"><div class="dim" style="margin-bottom:8px">REPORT — FROM THE LATEST RUN</div>
<div id="report">No job yet tonight.</div></div>
<div class="panel" id="judge" style="display:none">
<div class="dim" style="margin-bottom:8px">NEW REQUEST (judge layer)</div>
<textarea id="req" rows="4" maxlength="2000" placeholder="Leave a short note for the night shift…"></textarea>
<div style="margin-top:10px"><button id="send">Hand to the night shift</button></div>
</div>
<div class="panel" id="memory"><div class="dim" style="margin-bottom:8px">MEMORY SEARCH (public)</div>
<textarea id="q" rows="2" placeholder="Search the failure memory…"></textarea>
<div style="margin-top:10px"><button id="search">Search memory</button></div>
<div id="hits" style="margin-top:10px"></div></div>
<footer><a href="#top">↑ Back to top</a> <span class="dim" style="font-size:12px">· GHOSTSHIFT night desk</span></footer>
<script>
const token = new URLSearchParams(location.search).get('k') || '';
if (token) document.getElementById('judge').style.display = 'block';
const STEP_LABEL = {transcribe:'Transcribe', memory:'Memory', investigate:'Investigate',
 test:'Test', pr:'Pull request', notify:'Notify'};
let es = null;
function render(job){
  const st = document.getElementById('state'), meta = document.getElementById('meta');
  const note = document.getElementById('status-note');
  if(!job){ st.textContent='💤 Sleeping'; meta.textContent='no job · connection closed';
    note.textContent='No runs yet — the Sprite is asleep, and no compute is charged while it sleeps.'; return; }
  note.textContent = (job.status==='queued'||job.status==='working')
    ? 'This run is in progress — the log below updates live.'
    : 'Showing the most recent run. When it ended, the connection closed and the Sprite went back to sleep.';
  if(job.status==='done'){ st.innerHTML='✅ Done'; }
  else if(job.status==='failed'){ st.innerHTML='⚠ Failed'; }
  else { st.innerHTML='<span class="amber">⚡ Working</span>'; }
  meta.textContent = 'job ' + job.id + ' · ' + job.status + ' · updated ' + (job.updated_at||job.created_at);
  const ul = document.getElementById('steps'); ul.innerHTML='';
  for(const s of Object.keys(STEP_LABEL)){
    const d = job.steps[s]||{status:'waiting',note:''};
    const li = document.createElement('li');
    li.innerHTML = '<span>'+STEP_LABEL[s]+'</span><span class="mono st-'+d.status+'">'+
      d.status+(d.note?' · '+d.note:'')+'</span>';
    ul.appendChild(li);
  }
  const f = document.getElementById('failure');
  if(job.memory && job.memory.hits && job.memory.hits.length){
    const h = job.memory.hits[0];
    f.innerHTML = '<div class="failure"><h3>PAST FAILURE — MATCHED</h3>'+
      '<p>'+h.failure+'</p><p class="dim">Lesson: '+h.lesson+'</p>'+
      '<p>Decision changed: '+h.decision_change+'</p></div>';
  } else f.innerHTML='';
  document.getElementById('report').innerHTML =
    job.report ? '<pre>'+job.report.replace(/</g,'&lt;')+'</pre>' : 'Working…';
}
async function poll(){
  const r = await fetch('/api/status'); const j = await r.json();
  render(j.job);
  if(j.job && (j.job.status==='queued'||j.job.status==='working')) watch(j.job.id);
}
function watch(id){
  if(es) es.close();
  es = new EventSource('/api/jobs/'+id+'/events');
  es.onmessage = e => { const j = JSON.parse(e.data); render(j);
    if(j.status==='done'||j.status==='failed'){ es.close(); es=null; } };
  es.onerror = () => { if(es){ es.close(); es=null; } };
}
document.getElementById('send').onclick = async () => {
  const text = document.getElementById('req').value.trim(); if(!text) return;
  const r = await fetch('/api/jobs', {method:'POST',
    headers:{'Content-Type':'application/json','X-Judge-Token':token},
    body: JSON.stringify({text})});
  const j = await r.json();
  if(j.job){ render(j.job); watch(j.job.id); } else alert(j.error||'rejected');
};
document.getElementById('search').onclick = async () => {
  const q = document.getElementById('q').value;
  const r = await fetch('/api/memory/search?q='+encodeURIComponent(q));
  const j = await r.json();
  document.getElementById('hits').innerHTML = j.hits.length ?
    j.hits.map(h=>'<p>• '+h.failure+' <span class="dim">('+h.id+')</span></p>').join('') :
    '<p class="dim">No matching failure memory.</p>';
};
poll();
</script></main></body></html>"""


# ----------------------------------------------------------------- HTTP ----
class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):  # quiet
        pass

    def _json(self, obj, code=200):
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        from urllib.parse import urlparse, parse_qs
        u = urlparse(self.path)
        if u.path == "/":
            body = PAGE.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        elif u.path == "/api/status":
            with state_lock:
                job = latest_job()
            self._json({"job": job, "counters": counters()})
        elif u.path == "/api/memory/search":
            q = parse_qs(u.query).get("q", [""])[0]
            hits, backend = memory_search(q)
            self._json({"hits": hits, "backend": backend})
        elif u.path.startswith("/api/jobs/") and u.path.endswith("/events"):
            self._sse(u.path.split("/")[3])
        elif u.path.startswith("/api/jobs/"):
            job = load_job(u.path.split("/")[3])
            self._json({"job": job} if job else {"error": "not found"}, 200 if job else 404)
        else:
            self._json({"error": "not found"}, 404)

    def _sse(self, job_id):
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        last = ""
        try:
            for _ in range(900):  # ~15 min max, then close so the Sprite can sleep
                job = load_job(job_id)
                if not job:
                    break
                snap = json.dumps(job, ensure_ascii=False)
                if snap != last:
                    self.wfile.write(f"data: {snap}\n\n".encode("utf-8"))
                    self.wfile.flush()
                    last = snap
                if job["status"] in ("done", "failed"):
                    break
                time.sleep(1)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def do_POST(self):
        if self.path != "/api/jobs":
            self._json({"error": "not found"}, 404)
            return
        if not JUDGE_TOKEN or self.headers.get("X-Judge-Token") != JUDGE_TOKEN:
            self._json({"error": "judge token required for live execution"}, 403)
            return
        length = int(self.headers.get("Content-Length", "0"))
        try:
            payload = json.loads(self.rfile.read(length) or b"{}")
        except json.JSONDecodeError:
            self._json({"error": "invalid json"}, 400)
            return
        text = (payload.get("text") or "").strip()
        if not text:
            self._json({"error": "text is required"}, 400)
            return
        if len(text) > MAX_INPUT_CHARS:
            self._json({"error": f"text exceeds {MAX_INPUT_CHARS} chars"}, 400)
            return
        with state_lock:
            try:
                job = create_job(text, source="judge")
            except RuntimeError as exc:
                self._json({"error": str(exc)}, 429)
                return
        self._json({"job": job}, 201)


def main():
    port = int(os.environ.get("PORT", "8080"))
    ThreadingHTTPServer(("0.0.0.0", port), Handler).serve_forever()


if __name__ == "__main__":
    main()
