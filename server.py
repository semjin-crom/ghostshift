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


BOOT_AT = now_iso()
SLEEP_FILE = DATA_DIR / "sleep.json"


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


def set_step(job: dict, step: str, status: str, note: str = "", detail: str = ""):
    # "note" is user-facing copy for the desk UI. Raw diagnostics (exception
    # text, gateway errors) go to "detail" only and are never rendered.
    entry = {"status": status, "note": note, "at": now_iso()}
    if detail:
        entry["detail"] = detail[:500]
    job["steps"][step] = entry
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
        # 1. transcribe: text input -> nothing to transcribe, closed honestly
        set_step(job, "transcribe", "done",
                 "Text note received — no audio to transcribe")
        # 2. memory
        hits, backend = memory_search(job["text"])
        job["memory"] = {"backend": backend, "hits": hits}
        if hits:
            top = hits[0]
            job["memory"]["decision_change"] = top.get("decision_change", "")
            set_step(job, "memory", "done",
                     "1 past failure matched" if len(hits) == 1
                     else f"{len(hits)} past failures matched",
                     detail=f"backend={backend} top={top.get('id')}")
        else:
            set_step(job, "memory", "done",
                     "No matching past failure — proceeding on standard checks",
                     detail=f"backend={backend}")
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
        model_short = str(gen.get("model") or "").split("/")[-1]
        set_step(job, "investigate", "done",
                 "Written by the stand-in generator (test mode)" if gen.get("stub")
                 else f"Report written · {model_short}",
                 detail=f"provider={LLM_PROVIDER} model={gen.get('model')}")
        # 4. test (stage 2 only when code was produced)
        stage2 = None
        if gen.get("code") and gen.get("test"):
            stage2 = run_stage2(job, gen)
            job["stage2"] = stage2
            if stage2["passed"]:
                set_step(job, "test", "done",
                         "Tests passed" if stage2["attempts"] == 1
                         else f"Tests passed on attempt {stage2['attempts']}",
                         detail=f"attempts={stage2['attempts']}")
            else:
                set_step(job, "test", "failed", "Tests failed",
                         detail=f"attempts={stage2['attempts']}")
        else:
            set_step(job, "test", "not_run", "No prototype to test — report only")
        # 5. PR only when tests passed
        if stage2 and stage2["passed"]:
            try:
                url = github_create_pr(job, gen)
                job["pr_url"] = url
                set_step(job, "pr", "done", "Draft pull request opened")
            except Exception as exc:
                raw = str(exc)
                note = ("Not connected for this run"
                        if ("no github connection" in raw
                            or "not configured" in raw
                            or "GS_GATEWAY_BASE" in raw)
                        else "Pull request could not be opened")
                set_step(job, "pr", "failed", note, detail=raw)
        else:
            set_step(job, "pr", "not_run",
                     "Not run — tests did not pass" if stage2
                     else "Not run — report only")
        # 6. notice (optional; failure never fails the job)
        try:
            send_notice(job)
            set_step(job, "notify", "done", "sent")
        except Exception as exc:
            set_step(job, "notify", "not_run", "not connected",
                     detail=str(exc))
        job["status"] = "done"
    except Exception as exc:
        job["status"] = "failed"
        job["error"] = str(exc)
    finally:
        # Always release the hold so the Sprite can go back to sleep.
        job["keep_awake_release"] = keep_awake(acquire=False)
    job["finished_at"] = now_iso()
    try:
        job["duration_seconds"] = round(
            datetime.fromisoformat(job["finished_at"]).timestamp()
            - datetime.fromisoformat(job["started_at"]).timestamp(), 1)
    except Exception:
        pass
    save_job(job)


def worker_loop():
    while True:
        job_id = job_queue.get()
        try:
            process_job(job_id)
        finally:
            job_queue.task_done()


threading.Thread(target=worker_loop, daemon=True).start()


def _record_sleep_episode(gap_seconds: float):
    rec = {
        "suspended_at": datetime.fromtimestamp(
            time.time() - gap_seconds, timezone.utc).isoformat(),
        "resumed_at": now_iso(),
        "slept_seconds": round(gap_seconds, 1),
    }
    data = {"last": rec, "episodes": 1}
    if SLEEP_FILE.exists():
        try:
            prev = json.loads(SLEEP_FILE.read_text(encoding="utf-8"))
            data["episodes"] = int(prev.get("episodes", 0)) + 1
        except Exception:
            pass
    SLEEP_FILE.write_text(json.dumps(data), encoding="utf-8")


def _freeze_watcher():
    """Detect warm-stops from inside: while the Sprite is suspended this
    process is frozen, so the wall clock jumps ahead of the tick loop.
    The gap is the measured sleep — recorded, never estimated."""
    last = time.time()
    while True:
        time.sleep(0.25)
        now = time.time()
        gap = now - last
        if gap > 2.0:
            _record_sleep_episode(gap - 0.25)
        last = now


threading.Thread(target=_freeze_watcher, daemon=True).start()


def sprite_info() -> dict:
    last_sleep = None
    if SLEEP_FILE.exists():
        try:
            last_sleep = json.loads(
                SLEEP_FILE.read_text(encoding="utf-8")).get("last")
        except Exception:
            last_sleep = None
    job = latest_job()
    anchor = BOOT_AT
    if job:
        anchor = job.get("finished_at") or job.get("updated_at") or anchor
    try:
        idle = max(0.0, time.time()
                   - datetime.fromisoformat(anchor).timestamp())
    except Exception:
        idle = 0.0
    return {"boot_at": BOOT_AT, "last_sleep": last_sleep,
            "idle_seconds": round(idle)}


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
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600&family=JetBrains+Mono:wght@400;500&display=swap" rel="stylesheet">
<style>
 :root{
  --bg:#0a0f1e; --bg-sleep:#070b14; --bg-work:#12192c;
  --panel:#131a2e; --ink:#d8dce6; --meta:#8b96b0;
  --amber:#e8a33d; --red:#c8453c; --red-text:#e0655c; --red-wash:rgba(200,69,60,.10);
  --green:#3f9e7a; --green-text:#4cb894; --line:#232c47;
  --focus:#8b96b0;
 }
 *{box-sizing:border-box}
 html{scroll-behavior:smooth}
 body{margin:0;background-color:var(--bg);color:var(--ink);
  font-family:Inter,-apple-system,BlinkMacSystemFont,'Segoe UI','Hiragino Kaku Gothic ProN','Noto Sans JP',sans-serif;
  transition:background-color .6s ease-out}
 body[data-state="sleeping"]{background-color:var(--bg-sleep);--focus:#8b96b0}
 body[data-state="woke"]{background-color:var(--bg-work);--focus:var(--amber)}
 body[data-state="working"]{background-color:var(--bg-work);--focus:var(--amber)}
 body[data-state="done"]{background-color:var(--bg-work);--focus:var(--amber)}
 body[data-state="failed"]{background-color:var(--bg-work);--focus:var(--amber)}
 body[data-state="returning"]{background-color:var(--bg-sleep);--focus:#8b96b0}
 .mono{font-family:'JetBrains Mono',ui-monospace,Menlo,Consolas,monospace;
  font-variant-numeric:tabular-nums}
 :focus-visible{outline:2px solid var(--focus);outline-offset:2px}
 a{color:var(--ink);text-underline-offset:3px}
 /* ---------- header ---------- */
 .topbar{position:sticky;top:0;z-index:20;height:52px;
  display:flex;align-items:center;gap:14px;padding:0 16px;
  background-color:var(--bg);border-bottom:1px solid var(--line);
  transition:background-color .6s ease-out}
 body[data-state="sleeping"] .topbar,body[data-state="returning"] .topbar{background-color:var(--bg-sleep)}
 body[data-state="woke"] .topbar,body[data-state="working"] .topbar,
 body[data-state="done"] .topbar,body[data-state="failed"] .topbar{background-color:var(--bg-work)}
 .brand{color:var(--ink);text-decoration:none;font-size:15px;font-weight:600;letter-spacing:.04em;white-space:nowrap;flex:none}
 .brand .sub{color:var(--meta);font-weight:400;font-size:12px;margin-left:8px;letter-spacing:0}
 .badge{font-family:'JetBrains Mono',ui-monospace,Menlo,Consolas,monospace;font-size:12px;
  color:var(--meta);border:1px solid var(--line);border-radius:2px;padding:3px 8px;white-space:nowrap;flex:none}
 .topbar nav{display:flex;gap:20px;margin-left:auto;min-width:0}
 .topbar nav a{color:var(--meta);text-decoration:none;font-size:13px;white-space:nowrap;flex:none}
 @media(max-width:640px){
  .topbar{gap:10px;padding:0 12px}
  .brand .sub{display:none}
  .topbar nav{flex:1 1 auto;overflow-x:auto;flex-wrap:nowrap;gap:16px;
   scrollbar-width:none;-webkit-overflow-scrolling:touch}
  .topbar nav::-webkit-scrollbar{display:none}
 }
 @media(hover:hover){.topbar nav a:hover{color:var(--ink)}}
 .chip{display:flex;align-items:center;gap:8px;text-decoration:none;color:var(--ink);flex:none;
  font-family:'JetBrains Mono',ui-monospace,Menlo,Consolas,monospace;font-size:12px;white-space:nowrap}
 .lamp{width:8px;height:8px;border-radius:50%;flex:none;
  border:1.5px solid #4d5873;background:transparent;
  transition:background-color 1.2s ease,border-color .6s ease}
 body[data-state="woke"] .lamp,body[data-state="working"] .lamp{background:var(--amber);border-color:var(--amber)}
 body[data-state="done"] .lamp{background:var(--green);border-color:var(--green)}
 body[data-state="failed"] .lamp{background:var(--red);border-color:var(--red)}
 /* ---------- layout ---------- */
 main{max-width:1040px;margin:0 auto;padding:28px 16px 64px}
 @media(min-width:720px){main{padding:36px 32px 72px}}
 section{scroll-margin-top:68px;margin-top:48px}
 @media(min-width:720px){section{margin-top:64px}}
 section:first-child{margin-top:8px}
 #failure-slot{margin-top:24px}
 .sec-h{font-size:13px;font-weight:600;color:var(--meta);margin:0 0 14px}
 .fadable{transition:opacity .6s ease-out}
 body.ret-1 .fadable{opacity:.72}
 body.ret-2 .fadable{opacity:.45}
 /* ---------- desk ---------- */
 #desk{position:relative;max-width:720px;padding-left:20px;
  border-left:3px solid transparent;transition:border-color .6s ease-out}
 #desk::before{content:"";position:absolute;left:-23px;right:-20px;top:-12px;height:190px;
  background:radial-gradient(ellipse 65% 90% at 50% 0%,rgba(232,163,61,.08),transparent 72%);
  opacity:0;transition:opacity .6s ease-out;pointer-events:none}
 body[data-state="woke"] #desk,body[data-state="working"] #desk{border-left-color:var(--amber)}
 body[data-state="woke"] #desk::before,body[data-state="working"] #desk::before{opacity:1}
 body[data-state="done"] #desk::before{
  background:radial-gradient(ellipse 55% 80% at 50% 0%,rgba(59,156,121,.07),transparent 70%);opacity:1}
 .tagline{font-size:16px;line-height:1.55;color:var(--ink);max-width:38rem;margin:0 0 20px}
 .state-row{display:flex;align-items:center;gap:12px;min-height:44px}
 #state-word{font-size:32px;font-weight:600;line-height:1.15;margin:0;color:var(--meta);
  transition:color .6s ease-out,opacity .3s ease-out}
 body[data-state="woke"] #state-word,body[data-state="working"] #state-word{color:var(--amber)}
 body[data-state="done"] #state-word{color:var(--green)}
 body[data-state="failed"] #state-word{color:var(--red-text)}
 body[data-state="returning"] #state-word{color:var(--ink)}
 #state-sub{font-size:13px;color:var(--meta);margin-top:8px;min-height:20px}
 #state-note{font-size:15px;line-height:1.6;color:var(--ink);margin:8px 0 0;max-width:38rem}
 /* ---------- action slot ---------- */
 #action{max-width:720px}
 .slot-row{display:flex;align-items:center;gap:14px;flex-wrap:wrap}
 .slot-note{font-size:13px;color:var(--meta)}
 .btn{background:#1a243d;border:1px solid #334366;color:var(--ink);border-radius:6px;
  padding:12px 20px;min-height:44px;font-size:15px;font-weight:500;cursor:pointer;
  font-family:inherit;transition:transform .15s ease-out,background-color .2s ease-out}
 @media(hover:hover){.btn:hover{background:#223050}}
 .btn:active:not(:disabled){transform:scale(.96)}
 .btn:disabled{opacity:.55;cursor:default}
 .quota{font-size:13px;color:var(--meta);margin:0 0 12px}
 .preset{display:block;width:100%;text-align:left;background:transparent;
  border:1px solid var(--line);border-radius:4px;padding:12px 16px;min-height:48px;
  margin:8px 0;cursor:pointer;color:var(--ink);font-family:inherit;
  transition:transform .15s ease-out,border-color .2s ease-out}
 .preset .p-title{font-size:15px;font-weight:500;display:block}
 .preset .p-sub{font-size:13px;color:var(--meta);display:block;margin-top:2px}
 @media(hover:hover){.preset:hover{border-color:#334366}}
 .preset:active:not(:disabled){transform:scale(.99)}
 .preset:disabled{opacity:.55;cursor:default}
 .preset.running{border-color:var(--ink)}
 details.own{margin-top:14px}
 details.own summary{font-size:13px;color:var(--meta);cursor:pointer;padding:6px 0}
 textarea,input[type="text"]{width:100%;background:#0d1326;color:var(--ink);
  border:1px solid var(--line);border-radius:6px;padding:10px 12px;font-size:16px;font-family:inherit}
 .err-line{font-size:13px;color:var(--red-text);margin-top:10px;display:none}
 .back-link{font-size:13px;color:var(--meta)}
 /* ---------- failure component ---------- */
 #failure-slot{max-width:720px}
 .failure{border:1.5px solid var(--red);background:var(--red-wash);border-radius:4px;padding:24px}
 .failure.appear{animation:fIn .3s ease-out 1}
 @keyframes fIn{from{opacity:0;transform:translateY(8px)}to{opacity:1;transform:none}}
 .f-head{display:flex;justify-content:space-between;gap:12px;align-items:baseline;margin-bottom:14px}
 .f-head .f-kind{font-family:'JetBrains Mono',ui-monospace,Menlo,Consolas,monospace;
  font-size:12px;letter-spacing:.06em;color:var(--red-text)}
 .f-head .f-id{font-family:'JetBrains Mono',ui-monospace,Menlo,Consolas,monospace;
  font-size:12px;color:var(--meta)}
 .f-label{font-family:'JetBrains Mono',ui-monospace,Menlo,Consolas,monospace;
  font-size:12px;letter-spacing:.06em;color:var(--meta);margin:0 0 6px}
 .f-label.red{color:var(--red-text)}
 .f-fail{font-size:15px;line-height:1.6;margin:0}
 .f-lesson{font-size:15px;line-height:1.6;color:var(--meta);margin:0}
 .f-block{margin-top:16px}
 .f-block:first-of-type{margin-top:0}
 .failure hr{border:none;border-top:1px solid rgba(200,69,60,.45);margin:20px 0 16px}
 .f-decision{font-size:21px;font-weight:600;line-height:1.45;margin:0;max-width:28rem}
 @media(min-width:720px){.f-decision{font-size:24px}}
 .f-more{font-family:'JetBrains Mono',ui-monospace,Menlo,Consolas,monospace;
  font-size:13px;color:var(--meta);margin-top:14px}
 .none-line{font-size:16px;line-height:1.5;color:var(--meta);margin:0;max-width:720px}
 .memory-hit{border:1px solid var(--line);background:var(--panel);border-radius:4px;
  padding:20px 24px;margin-top:14px}
 .memory-hit .f-decision{font-size:17px}
 /* ---------- steps ---------- */
 .steps{list-style:none;margin:0;padding:0;max-width:720px}
 .steps li{padding:10px 0 10px 12px;border-bottom:1px solid var(--line);
  display:flex;flex-wrap:wrap;gap:4px 12px;align-items:baseline}
 .steps li:last-child{border-bottom:none}
 .steps li.s-running{box-shadow:inset 2px 0 0 var(--amber)}
 .step-name{font-weight:500;min-width:128px;font-size:15px}
 .step-status{font-family:'JetBrains Mono',ui-monospace,Menlo,Consolas,monospace;font-size:13px}
 .step-note{flex-basis:100%;font-size:13px;color:var(--meta);line-height:1.5}
 .steps li.s-done{color:var(--meta)}
 .steps li.s-done .step-name{color:var(--meta);font-weight:400}
 .steps li.s-waiting{color:var(--meta);opacity:.7}
 .steps li.s-waiting .step-name{font-weight:400}
 .steps li.s-not_run{color:var(--meta)}
 .steps li.s-not_run .step-name{font-weight:400}
 .steps li.s-running .step-status{color:var(--amber)}
 .steps li.s-failed .step-status{color:var(--red-text)}
 .notify-line{font-family:'JetBrains Mono',ui-monospace,Menlo,Consolas,monospace;
  font-size:13px;color:var(--meta);margin-top:14px}
 /* ---------- report ---------- */
 #report{font-size:15px;line-height:1.65;max-width:42rem;white-space:pre-wrap;margin:0}
 .report-meta{display:flex;gap:14px;align-items:center;flex-wrap:wrap;margin-bottom:14px}
 .pass{font-family:'JetBrains Mono',ui-monospace,Menlo,Consolas,monospace;font-size:12px;
  color:var(--green-text);border:1px solid var(--green);border-radius:2px;padding:3px 8px}
 .report-meta a{font-size:15px}
 /* ---------- memory ---------- */
 .mem-row{display:flex;gap:10px;flex-wrap:wrap}
 .mem-row input{flex:1 1 260px}
 .chips{display:flex;gap:8px;flex-wrap:wrap;margin-top:12px}
 .chip-btn{background:#1a243d;border:1px solid #334366;color:var(--ink);border-radius:6px;
  padding:8px 14px;min-height:40px;font-size:13px;cursor:pointer;font-family:inherit;
  transition:transform .15s ease-out,background-color .2s ease-out}
 @media(hover:hover){.chip-btn:hover{background:#223050}}
 .chip-btn:active:not(:disabled){transform:scale(.96)}
 .chip-btn:disabled{opacity:.55;cursor:default}
 /* ---------- how ---------- */
 .how-list{list-style:none;margin:0;padding:0;max-width:42rem}
 .how-list li{padding:16px 0;border-bottom:1px solid var(--line)}
 .how-list li:last-child{border-bottom:none}
 .how-list .h-title{font-size:18px;font-weight:500;line-height:1.4;display:block}
 .how-list .h-body{font-size:15px;line-height:1.6;display:block;margin-top:4px}
 .layer-cards{display:grid;grid-template-columns:1fr;gap:14px;margin-top:28px;max-width:880px}
 @media(min-width:720px){.layer-cards{grid-template-columns:1fr 1fr}}
 .layer-card{background:var(--panel);border-radius:4px;padding:20px 24px}
 .layer-card .lc-title{font-size:15px;font-weight:600;margin:0 0 6px}
 .layer-card p{font-size:14px;line-height:1.6;color:var(--meta);margin:0}
 .why{list-style:none;margin:28px 0 0;padding:0;max-width:42rem}
 .why li{font-size:15px;line-height:1.6;padding:8px 0;border-bottom:1px solid var(--line)}
 .why li:last-child{border-bottom:none}
 .why b{font-weight:600}
 footer{max-width:1040px;margin:0 auto;padding:0 16px 40px}
 @media(min-width:720px){footer{padding:0 32px 48px}}
 footer a{font-size:14px}
 @media(prefers-reduced-motion:reduce){
  *,*::before,*::after{transition-duration:.01ms !important;animation-duration:.01ms !important}
  html{scroll-behavior:auto}
 }
</style></head><body data-state="sleeping">
<header class="topbar">
<a class="brand" href="#top">GhostShift<span class="sub mono">night desk</span></a>
<span class="badge" id="badge">PLAYBACK</span>
<nav>
<a href="#desk">Desk</a>
<a href="#how">How it works</a>
<a href="#memory">Memory</a>
</nav>
<a class="chip" href="#top"><span class="lamp"></span><span id="chip-word">Sleeping</span></a>
</header>
<main id="top">
<section id="desk">
<p class="tagline">A night-shift stand-in on Fly.io Sprites. It wakes for a short note, checks the failures it has made before, tests its work for real — then reports, and goes back to sleep.</p>
<div class="state-row"><span class="lamp"></span><h1 id="state-word">Sleeping</h1></div>
<div id="state-sub" class="mono"></div>
<p id="state-note">Asleep — no compute is charged while it sleeps. It wakes for the next note.</p>
</section>
<section id="action">
<div id="slot-public">
<div class="slot-row">
<button class="btn" id="replay-btn" type="button">Replay recorded shift</button>
<span class="slot-note" id="replay-note">A recorded run, replayed — not a live execution.</span>
</div>
</div>
<div id="slot-judge" style="display:none">
<p class="quota mono" id="quota-line"></p>
<div id="presets"></div>
<details class="own">
<summary>Write your own note instead</summary>
<div style="margin-top:10px">
<textarea id="req" rows="4" maxlength="2000" placeholder="Leave a short note for the night shift…"></textarea>
<div style="margin-top:10px"><button class="btn" id="send" type="button">Hand to the night shift</button></div>
</div>
</details>
<div class="err-line" id="send-err"></div>
<p style="margin-top:14px"><a class="back-link" href="/">← Public view</a></p>
</div>
</section>
<div id="failure-slot" class="fadable"></div>
<section id="log" class="fadable" style="display:none">
<h2 class="sec-h">Shift log</h2>
<ul class="steps" id="steps"></ul>
<div class="notify-line" id="notify-line"></div>
</section>
<section id="report-sec" class="fadable" style="display:none">
<h2 class="sec-h">Report</h2>
<div class="report-meta" id="report-meta"></div>
<p id="report"></p>
</section>
<section id="memory" class="fadable">
<h2 class="sec-h">Memory search</h2>
<p class="slot-note mono" id="mem-count" style="margin:0 0 12px"></p>
<div class="mem-row">
<input type="text" id="q" placeholder="Search the failure memory…">
<button class="btn" id="search" type="button">Search memory</button>
</div>
<div class="chips" id="chips"></div>
<div class="err-line" id="search-err"></div>
<div id="hits" style="margin-top:16px"></div>
</section>
<section id="how" class="fadable">
<h2 class="sec-h">How it works</h2>
<ol class="how-list">
<li><span class="h-title">Leave a note</span><span class="h-body">One short note before bed is the whole request.</span></li>
<li><span class="h-title">Check past failures</span><span class="h-body">If a real past failure matches, the shift states the decision that keeps the same mistake from happening again.</span></li>
<li><span class="h-title">Test on the machine</span><span class="h-body">It runs a minimal prototype on this Sprite's own Linux. Only a run whose tests pass is kept.</span></li>
<li><span class="h-title">Report, then sleep</span><span class="h-body">It leaves the result, closes the connection, and sleeps. Sleep charges no compute.</span></li>
</ol>
<div class="layer-cards">
<div class="layer-card"><p class="lc-title">Public layer</p><p>The recorded shift replay and the failure-memory search. Nothing on this layer executes code.</p></div>
<div class="layer-card"><p class="lc-title">Judge layer</p><p>With a token, the full pipeline runs live on this Sprite, inside a fixed daily and total run budget.</p></div>
</div>
<ul class="why">
<li><b>Real Linux, persistent disk</b> — prototypes are executed and tested here, not described.</li>
<li><b>Sleep is free</b> — the Sprite suspends when the shift ends; idle time bills no compute.</li>
<li><b>No raw keys on the machine</b> — connectors are reached through the Sprites gateway, so provider keys never live on this disk.</li>
</ul>
</section>
</main>
<footer class="fadable"><a href="#top">↑ Back to top</a></footer>
<script>
const $ = id => document.getElementById(id);
const token = new URLSearchParams(location.search).get('k') || '';
const layer = token ? 'judge' : 'public';
const WORDS = {sleeping:'Sleeping', woke:'Woke up', working:'Working',
  done:'Done', returning:'Returning to sleep', failed:'Failed'};
const NOTES = {
  sleeping:'Asleep — no compute is charged while it sleeps. It wakes for the next note.',
  woke:'The Sprite is awake and taking the note in.',
  working:'Working through the steps below — the log updates live.',
  done:'Finished. The report and any pull request are below.',
  returning:'The connection has closed. The desk dims as the Sprite falls back asleep.',
  failed:'This run failed. The log below shows where it stopped.'
};
const STEP_ORDER = ['transcribe','memory','investigate','test','pr'];
const STEP_LABEL = {transcribe:'Transcribe', memory:'Memory',
  investigate:'Investigate', test:'Test', pr:'Pull request'};
const STATUS_WORD = {waiting:'waiting', running:'running', done:'done',
  failed:'failed', not_run:'not run'};
const PRESETS = [
  {title:'CSV summary script',
   sub:'A small delivery — a past failure is on file for this kind of work',
   text:"Aggregate this week's sales CSV into a summary table, and deliver the script."},
  {title:'Deadline form submission',
   sub:'A Japanese note — a past failure is on file for this kind of work',
   text:'締切直前の提出フォーム送信を代行して。必須欄の確認を先に済ませてから送って。'},
  {title:'Meeting room booking',
   sub:'Nothing on file — the honest no-match path',
   text:"Book a meeting room for tomorrow afternoon and draft the agenda."}
];
const CHIPS = ['csv 集計', '提出フォーム 締切', '長時間ジョブ 見張り'];

let latestJob = null, spriteInfoData = null, countersData = null;
let es = null, tickTimer = null, returnTimers = [], replayTimers = [];
let lastMsgAt = 0, wokeShownAt = 0, closedAt = 0, replaying = false;

function pad(n){ return (n < 10 ? '0' : '') + n; }
function fmtClock(iso){
  if(!iso) return '';
  const d = new Date(iso);
  return pad(d.getHours()) + ':' + pad(d.getMinutes());
}
function dur(s){
  if(s == null || isNaN(s)) return '';
  s = Math.max(0, s);
  if(s < 60) return (Math.round(s * 10) / 10) + 's';
  const m = Math.floor(s / 60), r = Math.round(s % 60);
  return m + 'm ' + pad(r) + 's';
}
function el(tag, cls, text){
  const e = document.createElement(tag);
  if(cls) e.className = cls;
  if(text != null) e.textContent = text;
  return e;
}
function setSub(text){ $('state-sub').textContent = text || ''; }
function setDesk(state){
  document.body.dataset.state = state;
  const w = $('state-word');
  if(w.textContent !== WORDS[state]){
    w.style.opacity = '0';
    setTimeout(() => { w.textContent = WORDS[state]; w.style.opacity = '1'; }, 160);
  }
  $('chip-word').textContent = WORDS[state];
  $('state-note').textContent = NOTES[state];
}
function sleepSubLine(){
  const ls = spriteInfoData && spriteInfoData.last_sleep;
  if(ls) return 'last sleep · suspended ' + fmtClock(ls.suspended_at) +
    ' · slept ' + dur(ls.slept_seconds) + ' (recorded on the Sprite)';
  if(latestJob) return 'last shift ' + fmtClock(latestJob.finished_at || latestJob.updated_at) +
    ' · asleep now';
  return 'no shift recorded yet';
}
function cleanNote(k, d){
  const n = (d.note || '').trim();
  if(k === 'pr' && d.status === 'done') return 'Draft pull request opened';
  if(!n) return '';
  if(/http|gateway|stub|wiring|mvp|not_run|via local|top=|attempts=|404/i.test(n)){
    const fall = {transcribe:'Text note received', memory:'Past failures matched',
      investigate:'Report written', test:(d.status === 'done' ? 'Tests passed' : ''),
      pr:(d.status === 'failed' ? 'Not connected for this run' : '')};
    return fall[k] || '';
  }
  return n;
}
function failureBlock(h, first){
  const box = el('div', first ? 'failure' : 'memory-hit');
  const head = el('div', 'f-head');
  head.appendChild(el('span', 'f-kind', 'PAST FAILURE'));
  head.appendChild(el('span', 'f-id', h.id || ''));
  box.appendChild(head);
  const b1 = el('div', 'f-block');
  b1.appendChild(el('p', 'f-label', 'WHAT HAPPENED'));
  b1.appendChild(el('p', 'f-fail', h.failure || ''));
  box.appendChild(b1);
  const b2 = el('div', 'f-block');
  b2.appendChild(el('p', 'f-label', 'LESSON'));
  b2.appendChild(el('p', 'f-lesson', h.lesson || ''));
  box.appendChild(b2);
  box.appendChild(document.createElement('hr'));
  const b3 = el('div', 'f-block');
  b3.appendChild(el('p', 'f-label red', 'THIS TIME'));
  b3.appendChild(el('p', 'f-decision', h.decision_change || ''));
  box.appendChild(b3);
  return box;
}
function renderSteps(job, visibleCount){
  const ul = $('steps'); ul.innerHTML = '';
  STEP_ORDER.forEach((k, i) => {
    const d = (job.steps && job.steps[k]) || {status:'waiting', note:''};
    const shown = (visibleCount == null || i < visibleCount) ? d
      : {status:'waiting', note:''};
    const li = el('li', 's-' + shown.status);
    li.appendChild(el('span', 'step-name', STEP_LABEL[k]));
    li.appendChild(el('span', 'step-status', STATUS_WORD[shown.status] || shown.status));
    const note = cleanNote(k, shown);
    if(note) li.appendChild(el('span', 'step-note', note));
    ul.appendChild(li);
  });
  const nd = (job.steps && job.steps.notify) || null;
  const nl = $('notify-line');
  if(!nd || nd.status === 'waiting') nl.textContent = '';
  else if(nd.status === 'done') nl.textContent = 'Email · sent';
  else nl.textContent = 'Email · not sent — notification is not connected';
}
function renderFailure(job, animate){
  const slot = $('failure-slot'); slot.innerHTML = '';
  if(!job) return;
  const hits = (job.memory && job.memory.hits) || [];
  if(hits.length){
    const box = failureBlock(hits[0], true);
    if(animate) box.classList.add('appear');
    slot.appendChild(box);
    if(hits.length > 1){
      slot.appendChild(el('div', 'f-more',
        (hits.length - 1) + ' more matched ' +
        (hits.length - 1 === 1 ? 'memory' : 'memories') + ' — see Memory search below'));
    }
  } else {
    const md = (job.steps && job.steps.memory) || {};
    if(md.status === 'done'){
      slot.appendChild(el('p', 'none-line',
        'No matching past failure in this run — proceeded on standard checks.'));
    }
  }
}
function sanitizeReport(job){
  const r = job.report || '';
  if(job.generation_stub || r.indexOf('[STUB]') === 0){
    return 'This run used the stand-in generator in test mode, so no investigation report was produced.' +
      (job.text ? ' Request: ' + job.text : '');
  }
  return r;
}
function renderReport(job){
  const sec = $('report-sec'), meta = $('report-meta'), rep = $('report');
  meta.innerHTML = '';
  if(!job || !job.report){ rep.textContent = job ? 'Working…' : ''; return; }
  sec.style.display = '';
  if(job.stage2 && job.stage2.passed)
    meta.appendChild(el('span', 'pass', 'TESTS PASS'));
  if(job.pr_url){
    const a = el('a', null, 'Draft pull request');
    a.href = job.pr_url; a.target = '_blank'; a.rel = 'noopener';
    meta.appendChild(a);
  }
  rep.textContent = sanitizeReport(job);
}
function renderJob(job, opts){
  opts = opts || {};
  if(!job){
    $('log').style.display = 'none';
    $('report-sec').style.display = 'none';
    return;
  }
  $('log').style.display = '';
  renderSteps(job, opts.visibleSteps);
  renderFailure(job, opts.animateFailure);
  if(opts.hideReport) $('report-sec').style.display = 'none';
  else renderReport(job);
}
function stopTick(){ if(tickTimer){ clearInterval(tickTimer); tickTimer = null; } }
function startElapsedTicker(){
  stopTick();
  tickTimer = setInterval(() => {
    const j = latestJob;
    if(!j || j.status !== 'working'){ stopTick(); return; }
    const started = new Date(j.started_at || j.created_at).getTime();
    const updated = new Date(j.updated_at || j.created_at).getTime();
    const elapsed = (updated - started) / 1000 +
      Math.max(0, (Date.now() - lastMsgAt) / 1000);
    const ago = Math.max(0, Math.round((Date.now() - lastMsgAt) / 1000));
    setSub('elapsed ' + dur(elapsed) + ' · last event ' + ago + 's ago');
  }, 1000);
}
function clearReturn(){
  returnTimers.forEach(clearTimeout); returnTimers = [];
  document.body.classList.remove('ret-1', 'ret-2');
}
function startReturning(){
  clearReturn();
  setDesk('returning');
  document.body.classList.add('ret-1');
  closedAt = Date.now();
  setSub('connection closed · 0s ago');
  const iv = setInterval(() => {
    const s = Math.floor((Date.now() - closedAt) / 1000);
    if(document.body.dataset.state !== 'returning'){ clearInterval(iv); return; }
    setSub('connection closed · ' + s + 's ago');
    if(s >= 30){
      clearInterval(iv);
      document.body.classList.remove('ret-1', 'ret-2');
      setDesk('sleeping');
      setSub('asleep · connection closed ' + s + 's ago · the Sprite idles into sleep on its own');
    }
  }, 500);
  returnTimers.push(setTimeout(() => {
    if(document.body.dataset.state === 'returning')
      document.body.classList.add('ret-2');
  }, 8000));
}
function finishLive(j){
  if(es){ es.close(); es = null; }
  stopTick();
  setDesk(j.status === 'done' ? 'done' : 'failed');
  const parts = [];
  if(j.duration_seconds != null) parts.push('took ' + dur(j.duration_seconds));
  if(j.finished_at) parts.push('finished ' + fmtClock(j.finished_at));
  setSub(parts.join(' · '));
  returnTimers.push(setTimeout(() => {
    if(latestJob && latestJob.id === j.id) startReturning();
  }, 4000));
}
function watch(id){
  if(es) es.close();
  es = new EventSource('/api/jobs/' + id + '/events');
  es.onmessage = e => {
    const j = JSON.parse(e.data);
    latestJob = j; lastMsgAt = Date.now();
    renderJob(j);
    if(j.status === 'working'){
      if(performance.now() - wokeShownAt < 900){
        setTimeout(() => {
          if(latestJob && latestJob.id === id && latestJob.status === 'working'){
            setDesk('working'); startElapsedTicker();
          }
        }, 900 - (performance.now() - wokeShownAt));
      } else { setDesk('working'); startElapsedTicker(); }
    }
    if(j.status === 'done' || j.status === 'failed') finishLive(j);
  };
  es.onerror = () => {
    if(latestJob && (latestJob.status === 'done' || latestJob.status === 'failed'))
      return;
    if(es){ es.close(); es = null; }
  };
}
function setJudgeBusy(busy, label){
  document.querySelectorAll('.preset').forEach(b => { b.disabled = busy; });
  const send = $('send');
  send.disabled = busy;
  if(label) send.textContent = label;
}
async function submitJob(text){
  const err = $('send-err'); err.style.display = 'none';
  clearReturn(); stopTick();
  setJudgeBusy(true, 'Handing over…');
  const t0 = performance.now();
  try {
    const r = await fetch('/api/jobs', {method:'POST',
      headers:{'Content-Type':'application/json', 'X-Judge-Token':token},
      body: JSON.stringify({text})});
    const j = await r.json();
    if(!j.job) throw new Error(j.error || 'rejected');
    latestJob = j.job;
    wokeShownAt = performance.now();
    setDesk('woke');
    setSub('responded in ' + dur((performance.now() - t0) / 1000) +
      ' · measured in this browser');
    renderJob(j.job);
    watch(j.job.id);
  } catch(e) {
    err.textContent = e.message || 'The shift could not take the note.';
    err.style.display = 'block';
    setDesk('sleeping'); setSub(sleepSubLine());
  } finally {
    setJudgeBusy(false, 'Hand to the night shift');
  }
}
function clearReplay(){ replayTimers.forEach(clearTimeout); replayTimers = []; }
function startReplay(){
  const job = latestJob;
  if(!job || replaying) return;
  replaying = true;
  clearReplay(); clearReturn(); stopTick();
  if(es){ es.close(); es = null; }
  $('replay-btn').disabled = true;
  $('replay-note').textContent = 'Recorded run — replaying.';
  const at = k => {
    const d = job.steps && job.steps[k];
    return d && d.at ? new Date(d.at).getTime() : null;
  };
  const gaps = [];
  let prev = new Date(job.created_at).getTime();
  STEP_ORDER.forEach(k => {
    const t = at(k);
    let g = t ? (t - prev) / 1000 : 1.2;
    g = Math.min(2.2, Math.max(0.8, g));
    gaps.push(g); if(t) prev = t;
  });
  setDesk('sleeping'); setSub('recorded run · about to wake');
  renderJob(job, {visibleSteps: 0, hideReport: true});
  $('failure-slot').innerHTML = '';
  let t = 700;
  replayTimers.push(setTimeout(() => {
    setDesk('woke');
    setSub('recorded · the run took ' + dur(job.duration_seconds) +
      ' · started ' + fmtClock(job.created_at));
  }, t));
  STEP_ORDER.forEach((k, i) => {
    t += gaps[i] * 1000;
    replayTimers.push(setTimeout(() => {
      if(i === 0) setDesk('working');
      renderJob(job, {visibleSteps: i + 1, hideReport: true});
      if(k === 'memory') renderFailure(job, true);
    }, t));
  });
  t += 900;
  replayTimers.push(setTimeout(() => {
    renderJob(job);
    setDesk(job.status === 'done' ? 'done' : 'failed');
    setSub('recorded · finished ' + fmtClock(job.finished_at || job.updated_at) +
      ' · took ' + dur(job.duration_seconds));
  }, t));
  t += 2200;
  replayTimers.push(setTimeout(() => {
    setDesk('returning'); document.body.classList.add('ret-1');
    setSub('recorded · connection closed');
  }, t));
  t += 600;
  replayTimers.push(setTimeout(() => {
    document.body.classList.add('ret-2');
  }, t));
  t += 600;
  replayTimers.push(setTimeout(() => {
    document.body.classList.remove('ret-1', 'ret-2');
    setDesk('sleeping'); setSub(sleepSubLine());
    $('replay-note').textContent = 'Recorded run — replay finished.';
    $('replay-btn').disabled = false;
    replaying = false;
  }, t));
}
function renderQuota(){
  if(layer !== 'judge' || !countersData) return;
  const d = new Date();
  const key = d.getUTCFullYear() + '-' + pad(d.getUTCMonth() + 1) + '-' + pad(d.getUTCDate());
  const today = (countersData.days && countersData.days[key]) || 0;
  const leftToday = Math.max(0, 20 - today);
  const leftTotal = Math.max(0, 100 - (countersData.total || 0));
  $('quota-line').textContent = 'Live runs left today: ' + leftToday +
    ' of 20 · total: ' + leftTotal + ' of 100';
  $('badge').textContent = 'LIVE · ' + leftToday + ' left today';
  if(leftToday <= 0 || leftTotal <= 0)
    document.querySelectorAll('.preset').forEach(b => { b.disabled = true; });
}
function buildPresets(){
  const box = $('presets');
  PRESETS.forEach(p => {
    const b = el('button', 'preset');
    b.type = 'button';
    b.appendChild(el('span', 'p-title', p.title));
    b.appendChild(el('span', 'p-sub', p.sub));
    b.onclick = () => {
      document.querySelectorAll('.preset').forEach(x => x.classList.remove('running'));
      b.classList.add('running');
      submitJob(p.text);
    };
    box.appendChild(b);
  });
}
function buildChips(){
  const box = $('chips');
  CHIPS.forEach(c => {
    const b = el('button', 'chip-btn', 'Try: ' + c);
    b.type = 'button';
    b.onclick = () => { $('q').value = c; doSearch(); };
    box.appendChild(b);
  });
}
async function doSearch(){
  const q = $('q').value;
  const btn = $('search'), err = $('search-err'), hits = $('hits');
  err.style.display = 'none';
  btn.disabled = true; btn.textContent = 'Searching…';
  try {
    const r = await fetch('/api/memory/search?q=' + encodeURIComponent(q));
    const j = await r.json();
    hits.innerHTML = '';
    if(j.hits && j.hits.length){
      j.hits.forEach((h, i) => hits.appendChild(failureBlock(h, i === 0)));
    } else {
      hits.appendChild(el('p', 'none-line', 'No matching failure memory.'));
    }
  } catch(e) {
    err.textContent = 'Search failed — try again.';
    err.style.display = 'block';
  } finally {
    btn.disabled = false; btn.textContent = 'Search memory';
  }
}
async function init(){
  buildChips();
  if(layer === 'judge'){
    $('slot-public').style.display = 'none';
    $('slot-judge').style.display = '';
    buildPresets();
  }
  try {
    const r = await fetch('/api/status');
    const j = await r.json();
    latestJob = j.job; spriteInfoData = j.sprite; countersData = j.counters;
    if(j.memory){
      $('mem-count').textContent = j.memory.count + ' failure ' +
        (j.memory.count === 1 ? 'memory' : 'memories') + ' on record' +
        (j.memory.sample ? ' · sample set' : '');
    }
    renderQuota();
    if(latestJob) renderJob(latestJob);
    if(latestJob && (latestJob.status === 'queued' || latestJob.status === 'working')){
      wokeShownAt = performance.now() - 2000;
      setDesk(latestJob.status === 'queued' ? 'woke' : 'working');
      lastMsgAt = Date.now();
      if(latestJob.status === 'working') startElapsedTicker();
      watch(latestJob.id);
    } else {
      setDesk('sleeping'); setSub(sleepSubLine());
      if(layer === 'public' && latestJob)
        replayTimers.push(setTimeout(startReplay, 900));
    }
  } catch(e) {
    setDesk('sleeping');
  }
}
$('send').onclick = () => {
  const text = $('req').value.trim();
  if(text) submitJob(text);
};
$('search').onclick = doSearch;
$('q').addEventListener('keydown', e => { if(e.key === 'Enter') doSearch(); });
$('replay-btn').onclick = startReplay;
init();
</script></body></html>
"""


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
            entries, mem_src = load_memory_entries()
            self._json({"job": job, "counters": counters(),
                        "sprite": sprite_info(),
                        "memory": {"count": len(entries),
                                   "sample": mem_src == "memory_mock.json"}})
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
