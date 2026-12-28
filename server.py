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

The failure memory lives in Pinecone, reached the same way through the
gateway's Pinecone connector (provider "pinecone", documents API, index
"ghostshift-memory"; the index embeds the text server-side with
multilingual-e5-large). GS_MEMORY_BACKEND=pinecone is the production
setting. The on-disk memory_real.json is the seed corpus for that index
and the fallback corpus if the connector is unreachable — a fallback is
always labelled as one in the job record, never presented as the backend.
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
MEMORY_BACKEND = os.environ.get("GS_MEMORY_BACKEND", "pinecone")  # pinecone | local
PINECONE_INDEX = os.environ.get("GS_PINECONE_INDEX", "ghostshift-memory")
PINECONE_NAMESPACE = "__default__"
PINECONE_API_VERSION = "2026-10"
# Hit threshold for Pinecone semantic scores, measured through the gateway
# on 2026-12-28 (multilingual-e5-large, cosine): genuine matches scored
# 0.84-0.90, unrelated requests topped out at 0.78. Below the threshold a
# query honestly finds nothing.
PINECONE_MIN_SCORE = float(os.environ.get("GS_PINECONE_MIN_SCORE", "0.81"))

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


# English function words carry no signal for matching; with real (English)
# entries they made every query "hit" on a/the alone and broke the honest
# no-match path. They are excluded from the overlap count (keyword hits are
# unaffected), and a hit needs a score of at least 2 so a single stray
# content word cannot claim a match either.
STOPWORDS = frozenset("""
a an the and or of to in on for with without from by at as is was were are be
been it its this that these those i you he she we they me him her us them my
your his their our mine yours ours theirs do does did not no if then than so
such can could will would should just about over under after before when
while which who whom what how all any each one two s t
""".split())


def memory_search_local(query: str, top_k: int = 3):
    entries, _ = load_memory_entries()
    q = [t for t in tokenize(query) if t not in STOPWORDS]
    scored = []
    for e in entries:
        hay = [t for t in tokenize(" ".join([e.get("situation", ""), e.get("failure", ""),
                                  e.get("lesson", ""), " ".join(e.get("keywords", []))]))
               if t not in STOPWORDS]
        overlap = sum(1 for t in set(q) if t in hay)
        kw_hit = sum(1 for k in e.get("keywords", []) if k.lower() in query.lower())
        score = overlap + 3 * kw_hit
        if score >= 2:
            scored.append((score, e))
    scored.sort(key=lambda x: -x[0])
    return [e for _, e in scored[:top_k]]


def memory_search(query: str):
    """Returns (hits, backend_note). Production backend is Pinecone through
    the gateway; on a connector error it falls back to the local corpus and
    the note says so, so a fallback is never mistaken for the backend."""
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
    """Semantic search over the failure memory in Pinecone, through the
    gateway connector (documents API; the index embeds the query text
    server-side with multilingual-e5-large). Measured end to end through
    the gateway on 2026-12-28. Returns entry dicts in the same shape as
    memory_search_local; matches below PINECONE_MIN_SCORE are dropped so
    an unrelated request honestly finds nothing."""
    base = resolve_gateway_base("pinecone")
    payload = {
        "score_by": [{"fields": ["text"], "query": query, "type": "embed"}],
        "top_k": 3,
        "include_fields": ["entry_id", "situation", "failure", "lesson",
                           "decision_change", "keywords"],
    }
    req = urllib.request.Request(
        base + f"/indexes/{PINECONE_INDEX}/namespaces/{PINECONE_NAMESPACE}"
               "/documents/search",
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json",
                 "x-pinecone-api-version": PINECONE_API_VERSION},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            out = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", "replace")[:400] if exc.fp else ""
        raise RuntimeError(f"pinecone search -> HTTP {exc.code}: {detail}")
    hits = []
    for m in out.get("matches", []):
        if float(m.get("_score", 0)) < PINECONE_MIN_SCORE:
            continue
        hits.append({
            "id": m.get("entry_id") or m.get("_id"),
            "situation": m.get("situation", ""),
            "failure": m.get("failure", ""),
            "lesson": m.get("lesson", ""),
            "decision_change": m.get("decision_change", ""),
            "keywords": m.get("keywords", []),
            "mock": False,
        })
    return hits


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
PAGE = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>GhostShift — Night Desk</title>
<style>
/* ---------- fonts (deployed next to server.py first, Fontshare CDN fallback) ---------- */
@font-face{font-family:'Satoshi';src:url('/fonts/Satoshi-400.woff2') format('woff2'),url('https://cdn.fontshare.com/wf/TTX2Z3BF3P6Y5BQT3IV2VNOK6FL22KUT/7QYRJOI3JIMYHGY6CH7SOIFRQLZOLNJ6/KFIAZD4RUMEZIYV6FQ3T3GP5PDBDB6JY.woff2') format('woff2');font-weight:400;font-display:swap}
@font-face{font-family:'Satoshi';src:url('/fonts/Satoshi-500.woff2') format('woff2'),url('https://cdn.fontshare.com/wf/P2LQKHE6KA6ZP4AAGN72KDWMHH6ZH3TA/ZC32TK2P7FPS5GFTL46EU6KQJA24ZYDB/7AHDUZ4A7LFLVFUIFSARGIWCRQJHISQP.woff2') format('woff2');font-weight:500;font-display:swap}
@font-face{font-family:'Satoshi';src:url('/fonts/Satoshi-700.woff2') format('woff2'),url('https://cdn.fontshare.com/wf/LAFFD4SDUCDVQEXFPDC7C53EQ4ZELWQI/PXCT3G6LO6ICM5I3NTYENYPWJAECAWDD/GHM6WVH6MILNYOOCXHXB5GTSGNTMGXZR.woff2') format('woff2');font-weight:700;font-display:swap}
@font-face{font-family:'Satoshi';src:url('/fonts/Satoshi-900.woff2') format('woff2'),url('https://cdn.fontshare.com/wf/NHPGVFYUXYXE33DZ75OIT4JFGHITX5PE/PSUTMASCDJTVPERDYJZPN23BVUFUCQIF/J64QX5IPOHK56I2KYUNBQ5M2XWZEYKYX.woff2') format('woff2');font-weight:900;font-display:swap}
@font-face{font-family:'Clash Display';src:url('/fonts/ClashDisplay-500.woff2') format('woff2'),url('https://cdn.fontshare.com/wf/2GQIT54GKQY3JRFTSHS4ARTRNRQISSAA/3CIP5EBHRRHE5FVQU3VFROPUERNDSTDF/JTSL5QESUXATU47LCPUNHZQBDDIWDOSW.woff2') format('woff2');font-weight:500;font-display:swap}
@font-face{font-family:'Clash Display';src:url('/fonts/ClashDisplay-600.woff2') format('woff2'),url('https://cdn.fontshare.com/wf/FPDAZ2S6SW4QMSRIIKNNGTPM6VIXYMKO/5HNPQ453FRLIQWV2FNOBUU3FKTDZQVSG/Z3MGHFHX6DCTLQ55LJYRJ5MDCZPMFZU6.woff2') format('woff2');font-weight:600;font-display:swap}
@font-face{font-family:'Clash Display';src:url('/fonts/ClashDisplay-700.woff2') format('woff2'),url('https://cdn.fontshare.com/wf/BFBSY7LX5W2U2EROCLVVTQP4VS7S4PC3/IIUX4FGTMD2LK2VWD3RVTAS4SSMUN7B5/53RZKGODFYDW3QHTIL7IPOWTBCSUEZK7.woff2') format('woff2');font-weight:700;font-display:swap}
@font-face{font-family:'JetBrains Mono';src:url('/fonts/JetBrainsMono.woff2') format('woff2');font-weight:400 700;font-display:swap}

/* ---------- tokens ---------- */
:root{
  --bg-sleep:#05080f;
  --bg-work:#0d1526;
  --bg-done:#0b1a1c;
  --inset:#070c16;
  --ink:#eef1f6;
  --sub:#aeb9cc;
  --amber:#f2b04a;
  --green:#5fd68b;
  --red:#e0655c;
  --paper:#f2e9d8;
  --paper-edge:#e7dcc2;
  --paper-ink:#221d15;
  --paper-sub:#5d5342;
  --paper-red:#b3261e;
  --line:rgba(174,185,204,.16);
  --line-strong:rgba(174,185,204,.30);
  --fd:'Clash Display','Satoshi',system-ui,sans-serif;
  --fs:'Satoshi',system-ui,-apple-system,'Segoe UI','Hiragino Kaku Gothic ProN','Noto Sans JP',sans-serif;
  --fm:'JetBrains Mono',ui-monospace,'SF Mono',Menlo,Consolas,monospace;
}
*{box-sizing:border-box;margin:0;padding:0}
html{scroll-behavior:smooth}
body{
  font-family:var(--fs);
  font-size:16px;line-height:1.6;
  color:var(--ink);
  background:var(--bg-sleep);
  transition:background-color 900ms ease-out;
  -webkit-font-smoothing:antialiased;
}
body[data-state="woke"]{background:var(--bg-work)}
body[data-state="working"]{background:var(--bg-work)}
body[data-state="failed"]{background:var(--bg-work)}
body[data-state="done"]{background:var(--bg-done)}
body[data-state="returning"]{background:var(--bg-sleep)}
::selection{background:rgba(242,176,74,.35)}
a{color:var(--ink)}
:focus-visible{outline:2px solid var(--amber);outline-offset:3px;border-radius:2px}
button{font-family:inherit;cursor:pointer}
button:not(:disabled):active{transform:scale(.96)}
button{transition:transform 150ms ease-out,background-color 150ms ease-out,border-color 150ms ease-out}
button:disabled{cursor:default;opacity:.45}
.wrap{max-width:1040px;margin:0 auto;padding:0 24px}
.mono{font-family:var(--fm)}

/* ---------- header ---------- */
.topbar{
  position:sticky;top:0;z-index:40;
  background:color-mix(in srgb, var(--bg-sleep) 88%, transparent);
  backdrop-filter:blur(10px);
  border-bottom:1px solid var(--line);
}
body[data-state="working"] .topbar,body[data-state="woke"] .topbar,body[data-state="failed"] .topbar{background:color-mix(in srgb, var(--bg-work) 88%, transparent)}
body[data-state="done"] .topbar{background:color-mix(in srgb, var(--bg-done) 88%, transparent)}
.topbar-in{max-width:1040px;margin:0 auto;padding:0 24px;height:60px;display:flex;align-items:center;gap:28px}
.brand{display:flex;align-items:baseline;gap:10px;text-decoration:none;flex:none}
.brand-name{font-family:var(--fd);font-weight:600;font-size:21px;letter-spacing:.01em;color:var(--ink)}
.brand-sub{font-family:var(--fm);font-size:13px;letter-spacing:.18em;color:var(--sub)}
.nav{display:flex;gap:26px;margin-left:auto}
.nav a{color:var(--sub);text-decoration:none;font-size:15px;font-weight:500;padding:6px 2px;white-space:nowrap}
.nav a[aria-current]{color:var(--ink);box-shadow:0 1.5px 0 var(--ink)}
@media (hover:hover){.nav a:hover{color:var(--ink)}}
.chip{flex:none;margin-left:6px;display:flex;align-items:center;gap:9px;font-family:var(--fm);font-size:13px;color:var(--ink)}
.lamp{width:9px;height:9px;border-radius:50%;background:var(--sub);flex:none;transition:background-color 600ms ease-out}
body[data-state="woke"] .lamp,body[data-state="working"] .lamp{background:var(--amber)}
body[data-state="done"] .lamp{background:var(--green)}
body[data-state="failed"] .lamp{background:var(--red)}
section{scroll-margin-top:84px}

/* ---------- hero / the night arc ---------- */
.hero{padding:26px 0 8px;position:relative}
.lightfield{
  position:absolute;inset:-40px -10% auto;height:480px;pointer-events:none;
  background:radial-gradient(58% 62% at 50% 0%,rgba(242,176,74,.13),rgba(242,176,74,0) 70%);
  opacity:0;transition:opacity 1200ms ease-out;
}
body[data-state="woke"] .lightfield,body[data-state="working"] .lightfield{opacity:1}
body[data-state="done"] .lightfield{opacity:.3}
.arc-wrap{position:relative}
.arc-wrap svg{display:block;width:100%;height:auto;overflow:visible}
.arc-ends{display:flex;justify-content:space-between;font-family:var(--fm);font-size:13px;color:var(--sub);margin-top:2px}
.layerline{display:flex;align-items:center;gap:14px;margin-top:34px;flex-wrap:wrap}
.badge{font-family:var(--fm);font-size:13px;letter-spacing:.14em;color:var(--ink);border:1px solid var(--line-strong);border-radius:2px;padding:4px 9px}
.layerline-note{font-size:15px;color:var(--sub)}
.stateword{
  font-family:var(--fd);font-weight:600;
  font-size:clamp(58px,10.5vw,98px);line-height:1.02;letter-spacing:-.01em;
  margin-top:18px;color:var(--ink);
  transition:color 600ms ease-out,opacity 300ms ease-out;
}
body[data-state="woke"] .stateword,body[data-state="working"] .stateword{color:var(--amber)}
body[data-state="done"] .stateword{color:var(--green)}
body[data-state="failed"] .stateword{color:var(--red)}
.stateword.swap{opacity:0}
.statesub{font-size:19px;line-height:1.55;color:var(--ink);max-width:56ch;margin-top:14px}
.tagline{font-size:17px;line-height:1.65;color:var(--sub);max-width:62ch;margin-top:10px}
.hero-grid{display:grid;grid-template-columns:minmax(0,1fr) auto;gap:24px 72px;margin-top:40px;align-items:start}
.note-label{font-family:var(--fm);font-size:13px;letter-spacing:.16em;color:var(--sub)}
.note-quote{font-size:21px;line-height:1.5;font-weight:500;color:var(--ink);max-width:30ch;margin-top:10px}
.gauges{display:flex;gap:52px}
.gauge dt{font-family:var(--fm);font-size:13px;letter-spacing:.16em;color:var(--sub)}
.gauge dd{font-family:var(--fm);font-weight:500;font-size:31px;line-height:1.25;font-variant-numeric:tabular-nums;color:var(--ink);margin-top:4px}
.gauge dd.hot{color:var(--amber)}

/* ---------- generic section furniture ---------- */
.sect{margin-top:88px}
.sect-head{display:flex;align-items:baseline;gap:16px;margin-bottom:28px}
.sect-label{font-family:var(--fm);font-size:13px;letter-spacing:.18em;color:var(--ink);white-space:nowrap}
.sect-note{font-size:15px;color:var(--sub)}
.sect-rule{flex:1;height:1px;background:var(--line);align-self:center}

/* ---------- slot ---------- */
.slot{margin-top:56px}
.replay-row{display:flex;align-items:center;gap:18px;flex-wrap:wrap}
.btn{
  min-height:48px;padding:12px 22px;border-radius:6px;
  border:1px solid var(--line-strong);background:rgba(238,241,246,.05);
  color:var(--ink);font-size:16px;font-weight:600;
}
@media (hover:hover){.btn:hover{background:rgba(238,241,246,.1)}}
.replay-cap{font-size:15px;color:var(--sub)}
.presets{display:grid;gap:12px}
.preset{
  display:flex;align-items:center;gap:18px;text-align:left;width:100%;
  min-height:64px;padding:14px 20px;border-radius:6px;
  border:1px solid var(--line);background:transparent;color:var(--ink);
}
@media (hover:hover){.preset:hover{border-color:var(--sub)}}
.preset.running{border-color:var(--ink)}
.preset-key{font-family:var(--fm);font-size:14px;color:var(--sub);border:1px solid var(--line-strong);border-radius:2px;width:30px;height:30px;display:grid;place-items:center;flex:none}
.preset-main{flex:1;min-width:0}
.preset-title{display:block;font-size:17px;font-weight:700}
.preset-desc{display:block;font-size:15px;color:var(--sub)}
.quota{display:flex;gap:56px;flex-wrap:wrap;margin-bottom:24px}
.quota-num{font-family:var(--fm);font-size:26px;font-weight:500;font-variant-numeric:tabular-nums}
.quota-num small{font-size:16px;color:var(--sub)}
.quota-label{font-family:var(--fm);font-size:13px;letter-spacing:.16em;color:var(--sub);margin-top:2px}
.meter{height:3px;background:rgba(174,185,204,.18);border-radius:2px;margin-top:8px;width:190px}
.meter i{display:block;height:100%;background:var(--ink);border-radius:2px}
.freenote{margin-top:18px}
.freenote summary{font-size:15px;color:var(--sub);cursor:pointer;min-height:44px;display:flex;align-items:center}
.freenote textarea{
  width:100%;min-height:88px;margin-top:6px;padding:14px 16px;border-radius:6px;
  border:1px solid var(--line-strong);background:var(--inset);color:var(--ink);
  font-family:var(--fs);font-size:16px;line-height:1.6;resize:vertical;
}
.freenote .btn{margin-top:12px}
.back-link{font-size:15px;color:var(--sub)}
.err-line{font-size:15px;color:var(--red);margin-top:12px;display:none}
.hidden{display:none !important}

/* ---------- the incident report (paper) ---------- */
.paper-zone{margin-top:64px}
.paper{
  position:relative;max-width:760px;
  background:linear-gradient(180deg,var(--paper),var(--paper-edge));
  color:var(--paper-ink);border-radius:3px;
  transform:rotate(-.4deg);
  box-shadow:0 1px 0 rgba(0,0,0,.45),0 30px 60px -18px rgba(0,0,0,.6);
  padding:34px 44px 38px 64px;
}
.paper::before{ /* punched holes */
  content:"";position:absolute;left:20px;top:0;bottom:0;width:14px;
  background:
    radial-gradient(circle 6px at 7px 74px, #0a0f1c 6px, rgba(0,0,0,.28) 7px, transparent 8px),
    radial-gradient(circle 6px at 7px calc(100% - 74px), #0a0f1c 6px, rgba(0,0,0,.28) 7px, transparent 8px);
}
.paper::after{ /* red margin line of the report form */
  content:"";position:absolute;left:46px;top:0;bottom:0;width:1px;background:rgba(179,38,30,.32);
}
.paper-head{display:flex;justify-content:space-between;align-items:baseline;gap:16px}
.paper-kicker{font-family:var(--fm);font-weight:700;font-size:13px;letter-spacing:.15em;color:var(--paper-red);min-width:0}
.paper-id{font-family:var(--fm);font-size:13px;color:var(--paper-sub);white-space:nowrap}
.paper-rule{height:2px;background:var(--paper-ink);opacity:.85;margin:14px 0 22px}
.paper h3{font-family:var(--fm);font-weight:500;font-size:13px;letter-spacing:.15em;color:var(--paper-sub);margin-bottom:8px}
.paper h3.red{color:var(--paper-red);font-weight:700}
.paper-body{font-size:17px;line-height:1.65;max-width:58ch}
.paper-sect{margin-top:20px}
.paper-decision{
  font-family:var(--fd);font-weight:600;font-size:27px;line-height:1.32;letter-spacing:.002em;max-width:24ch;
}
.paper-foot{display:flex;justify-content:space-between;align-items:flex-end;gap:20px;margin-top:26px}
.paper-more{font-size:14.5px;color:var(--paper-sub)}
.stamp{
  flex:none;font-family:var(--fm);font-weight:700;font-size:14px;letter-spacing:.22em;color:var(--paper-red);
  border:2.5px solid var(--paper-red);border-radius:3px;padding:7px 12px 6px;
  transform:rotate(-7deg);opacity:.85;
}
.paper.enter{animation:paperIn 380ms cubic-bezier(.2,0,0,1) both}
@keyframes paperIn{from{opacity:0;transform:rotate(-.4deg) translateY(14px) scale(.985)}to{opacity:1;transform:rotate(-.4deg) translateY(0) scale(1)}}
.none-line{font-size:16.5px;color:var(--sub);border:1px dashed var(--line-strong);border-radius:6px;padding:20px 22px;max-width:760px}

/* ---------- shift log + report ---------- */
.log-cols{display:grid;grid-template-columns:1fr 1fr;gap:24px 64px;align-items:start}
.logrow{
  display:grid;grid-template-columns:52px 18px minmax(0,1fr) auto;gap:14px;align-items:baseline;
  padding:15px 0;border-bottom:1px solid var(--line);
}
.logrow:first-child{padding-top:2px}
.log-time{font-family:var(--fm);font-size:14px;color:var(--sub);font-variant-numeric:tabular-nums;text-align:right}
.log-sym{font-family:var(--fm);font-size:15px;color:var(--sub);text-align:center}
.log-name{font-size:17px;font-weight:500}
.log-note{display:block;font-size:15.5px;color:var(--sub);line-height:1.55;margin-top:2px}
.log-status{font-family:var(--fm);font-size:13px;color:var(--sub);white-space:nowrap}
.logrow[data-run="running"] .log-name{font-weight:700}
.logrow[data-run="running"] .log-sym{color:var(--amber)}
.logrow[data-run="running"] .log-status{color:var(--amber)}
.logrow[data-run="done"] .log-sym{color:var(--green)}
.logrow[data-run="failed"] .log-sym,.logrow[data-run="failed"] .log-status{color:var(--red)}
.notify-line{font-family:var(--fm);font-size:13.5px;color:var(--sub);padding-top:16px}
.report-head{display:flex;align-items:center;gap:14px;flex-wrap:wrap}
.pass-chip{font-family:var(--fm);font-size:13px;letter-spacing:.12em;color:var(--green);border:1px solid var(--green);border-radius:2px;padding:4px 9px}
.pass-chip.fail{color:var(--red);border-color:var(--red)}
.pr-link{font-size:16.5px;font-weight:700;text-underline-offset:4px}
.report-when{font-family:var(--fm);font-size:13px;color:var(--sub)}
.report-body{font-size:16.5px;line-height:1.7;max-width:60ch;margin-top:16px}
.report-body.sub{color:var(--sub)}
.testlog{
  margin-top:20px;background:var(--inset);border-radius:6px;padding:16px 18px;
  font-family:var(--fm);font-size:13.5px;line-height:1.75;color:var(--sub);white-space:pre-wrap;
}
.testlog .ok{color:var(--green)}
.testlog .bad{color:var(--red)}

/* ---------- memory search ---------- */
.mem-count{font-size:16px;color:var(--sub);margin-bottom:18px}
.mem-form{display:flex;gap:12px;flex-wrap:wrap}
.mem-input{
  flex:1;min-width:220px;min-height:52px;padding:12px 16px;border-radius:6px;
  border:1px solid var(--line-strong);background:var(--inset);color:var(--ink);
  font-family:var(--fs);font-size:16.5px;
}
.mem-input::placeholder{color:var(--sub)}
.chips{display:flex;gap:10px;flex-wrap:wrap;margin-top:16px}
.chipbtn{
  min-height:44px;padding:10px 16px;border-radius:999px;
  border:1px solid var(--line-strong);background:transparent;color:var(--ink);font-size:15px;
}
@media (hover:hover){.chipbtn:hover{border-color:var(--sub)}}
.mem-results{margin-top:30px}
.mem-none{font-size:16.5px;color:var(--sub);border:1px dashed var(--line-strong);border-radius:6px;padding:20px 22px}
.mem-rest{display:grid;gap:0;margin-top:8px}
.mem-row{padding:16px 0;border-bottom:1px solid var(--line)}
.mem-row-title{font-size:16.5px;font-weight:700}
.mem-row-title .mono{font-size:13px;color:var(--sub);font-weight:400;margin-left:10px}
.mem-row p{font-size:15.5px;color:var(--sub);line-height:1.6;max-width:64ch;margin-top:3px}

/* ---------- how it works ---------- */
.steps{display:grid;gap:0}
.step{display:grid;grid-template-columns:84px minmax(0,1fr);gap:20px;padding:26px 0;border-bottom:1px solid var(--line);align-items:start}
.step:first-child{padding-top:4px}
.step-num{font-family:var(--fd);font-weight:500;font-size:46px;line-height:1;color:var(--ink)}
.step h3{font-size:20px;font-weight:700}
.step p{font-size:16px;line-height:1.65;color:var(--sub);max-width:56ch;margin-top:5px}
.layers{display:grid;grid-template-columns:1fr 1fr;gap:24px 64px;margin-top:44px}
.layer h3{font-size:18px;font-weight:700;border-top:2px solid var(--line-strong);padding-top:16px}
.layer p{font-size:16px;line-height:1.65;color:var(--sub);max-width:52ch;margin-top:7px}
.why{margin-top:44px}
.why-row{display:grid;grid-template-columns:250px minmax(0,1fr);gap:20px;padding:15px 0;border-bottom:1px solid var(--line);align-items:baseline}
.why-row dt{font-size:17px;font-weight:700}
.why-row dd{font-size:16px;line-height:1.65;color:var(--sub);max-width:62ch}

/* ---------- footer ---------- */
footer{margin-top:96px;border-top:1px solid var(--line);padding:26px 0 40px}
.foot-in{display:flex;justify-content:space-between;gap:20px;flex-wrap:wrap;align-items:baseline}
.foot-note{font-family:var(--fm);font-size:13px;color:var(--sub)}
.totop{font-size:15px;font-weight:600;text-underline-offset:4px}

/* ---------- returning: staged dimming ---------- */
.fadable{transition:opacity 600ms ease-out}
body[data-state="returning"] .fadable{opacity:.28}

/* ---------- responsive ---------- */
@media (max-width:900px){
  .log-cols{grid-template-columns:1fr}
  .layers{grid-template-columns:1fr}
}
@media (max-width:640px){
  .wrap{padding:0 18px}
  .topbar-in{padding:0 18px;height:auto;flex-wrap:wrap;gap:4px 18px;padding-top:10px;padding-bottom:10px}
  .nav{order:3;width:100%;margin-left:0;gap:22px;padding-bottom:2px}
  /* mobile nav: drop Report / How it works so no link is ever cut mid-word;
     both sections stay reachable by scrolling (Desk / Log / Memory remain). */
  .nav a[href="#report"],.nav a[href="#how"]{display:none}
  .chip{margin-left:auto}
  section{scroll-margin-top:118px}
  .hero{padding-top:14px}
  .hero-grid{grid-template-columns:1fr;gap:28px}
  .gauges{gap:34px;flex-wrap:wrap}
  .gauge dd{font-size:27px}
  .paper{padding:28px 22px 30px 44px;transform:rotate(-.3deg)}
  .paper::before{left:10px}
  .paper::after{left:30px}
  .paper-decision{font-size:24px}
  .step{grid-template-columns:56px minmax(0,1fr)}
  .step-num{font-size:36px}
  .why-row{grid-template-columns:1fr;gap:4px}
  .logrow{grid-template-columns:44px 14px minmax(0,1fr) auto;gap:10px}
  .sect{margin-top:72px}
}
@media (prefers-reduced-motion: reduce){
  html{scroll-behavior:auto}
  *,*::before,*::after{transition-duration:.01ms !important;animation-duration:.01ms !important}
}
</style>
</head>
<body data-state="sleeping">
<header class="topbar">
  <div class="topbar-in">
    <a class="brand" href="#desk"><span class="brand-name">GhostShift</span><span class="brand-sub">NIGHT DESK</span></a>
    <nav class="nav" aria-label="Sections">
      <a href="#desk" aria-current="true">Desk</a>
      <a href="#log">Log</a>
      <a href="#report">Report</a>
      <a href="#memory">Memory</a>
      <a href="#how">How it works</a>
    </nav>
    <div class="chip"><span class="lamp" aria-hidden="true"></span><span id="chipState">Sleeping</span></div>
  </div>
</header>

<main class="wrap">
  <!-- ============ STATUS / THE NIGHT ARC ============ -->
  <section class="hero" id="desk">
    <div class="lightfield" aria-hidden="true"></div>
    <div class="arc-wrap" aria-hidden="true">
      <svg id="arcSvg" viewBox="0 0 1200 190" role="img" aria-label="The night arc: one shift from lights-out to morning">
        <defs>
          <radialGradient id="haloGrad" cx="50%" cy="50%" r="50%">
            <stop offset="0%" stop-color="#f2b04a" stop-opacity=".55"></stop>
            <stop offset="55%" stop-color="#f2b04a" stop-opacity=".16"></stop>
            <stop offset="100%" stop-color="#f2b04a" stop-opacity="0"></stop>
          </radialGradient>
        </defs>
        <path id="arcTrack" d="M -30 190 A 1714 1714 0 0 1 1230 190" fill="none" stroke="rgba(174,185,204,.16)" stroke-width="2"></path>
        <path id="arcProg" d="M -30 190 A 1714 1714 0 0 1 1230 190" fill="none" stroke="#f2b04a" stroke-width="2.5" stroke-linecap="round"></path>
        <g id="arcTicks"></g>
        <g id="moonG">
          <circle id="moonHalo" r="58" fill="url(#haloGrad)" opacity="0"></circle>
          <circle id="moonDisc" r="12" fill="#aeb9cc"></circle>
        </g>
      </svg>
      <div class="arc-ends"><span>22:40 — LIGHTS OUT</span><span>MORNING — 06:10</span></div>
    </div>

    <div class="layerline">
      <span class="badge" id="badge">PLAYBACK</span>
      <span class="layerline-note" id="layerNote">Recorded run — this layer executes no code.</span>
    </div>

    <h1 class="stateword" id="stateWord">Sleeping</h1>
    <p class="statesub" id="stateSub">Asleep — no compute is charged while it sleeps. It wakes for the next note.</p>
    <p class="tagline">A night-shift stand-in on Fly.io Sprites. It wakes for a short note, checks the failures it has made before, tests its work for real — then reports, and goes back to sleep.</p>

    <div class="hero-grid">
      <div>
        <p class="note-label" id="noteLabel">NO NOTE YET</p>
        <p class="note-quote" id="noteQuote">The desk is waiting for tonight&rsquo;s note.</p>
      </div>
      <dl class="gauges">
        <div class="gauge"><dt>WAKE</dt><dd id="gWake">—</dd></div>
        <div class="gauge"><dt>ELAPSED</dt><dd id="gElapsed">—</dd></div>
        <div class="gauge"><dt>LAST SLEEP</dt><dd id="gSleep">—</dd></div>
      </dl>
    </div>
  </section>

  <!-- ============ SLOT ============ -->
  <section class="slot fadable" id="slot">
    <div id="slotPublic">
      <div class="replay-row">
        <button class="btn" id="replayBtn" type="button">Replay recorded shift</button>
        <span class="replay-cap" id="replayCap">A recorded run, replayed — not a live execution.</span>
      </div>
    </div>

    <div id="slotJudge" class="hidden">
      <div class="quota">
        <div>
          <p class="quota-num"><span id="quotaToday">–</span> <small>/ 20</small></p>
          <p class="quota-label">RUNS LEFT TODAY</p>
          <div class="meter"><i id="meterToday"></i></div>
        </div>
        <div>
          <p class="quota-num"><span id="quotaTotal">–</span> <small>/ 100</small></p>
          <p class="quota-label">RUNS LEFT IN TOTAL</p>
          <div class="meter"><i id="meterTotal"></i></div>
        </div>
      </div>
      <div class="presets" id="presets"></div>
      <details class="freenote">
        <summary>Write your own note instead</summary>
        <textarea id="req" rows="4" maxlength="2000" placeholder="Leave a short note for the night shift…"></textarea>
        <div><button class="btn" id="send" type="button">Hand to the night shift</button></div>
      </details>
      <div class="err-line" id="send-err"></div>
      <p style="margin-top:14px"><a class="back-link" href="/">← Public view</a></p>
    </div>
  </section>

  <!-- ============ FAILURE: THE INCIDENT REPORT ============ -->
  <section class="paper-zone fadable hidden" id="failureZone"></section>

  <!-- ============ LOG + REPORT ============ -->
  <section class="sect fadable hidden" id="log">
    <div class="sect-head">
      <span class="sect-label">SHIFT LOG</span>
      <span class="sect-note" id="logNote"></span>
      <span class="sect-rule"></span>
    </div>
    <div class="log-cols">
      <div>
        <div id="logRows"></div>
        <p class="notify-line" id="notifyLine"></p>
      </div>

      <div id="report">
        <div class="report-head" id="reportHead">
          <span class="sect-label">REPORT</span>
        </div>
        <div id="reportBody"></div>
        <div id="testlogSlot"></div>
      </div>
    </div>
  </section>

  <!-- ============ MEMORY SEARCH ============ -->
  <section class="sect fadable" id="memory">
    <div class="sect-head">
      <span class="sect-label">MEMORY SEARCH</span>
      <span class="sect-note">Public layer</span>
      <span class="sect-rule"></span>
    </div>
    <p class="mem-count" id="memCount"></p>
    <form class="mem-form" id="memForm">
      <input class="mem-input" id="memInput" type="text" placeholder="Search the failure memory…" aria-label="Search the failure memory">
      <button class="btn" id="searchBtn" type="submit">Search memory</button>
    </form>
    <div class="chips" id="chips"></div>
    <div class="err-line" id="search-err"></div>
    <div class="mem-results" id="memResults"></div>
  </section>

  <!-- ============ HOW IT WORKS ============ -->
  <section class="sect fadable" id="how">
    <div class="sect-head">
      <span class="sect-label">HOW IT WORKS</span>
      <span class="sect-rule"></span>
    </div>
    <div class="steps">
      <div class="step"><span class="step-num">1</span><div><h3>Leave a note</h3><p>One short note before bed is the whole request.</p></div></div>
      <div class="step"><span class="step-num">2</span><div><h3>Check past failures</h3><p>If a real past failure matches, the shift states the decision that keeps the same mistake from happening again.</p></div></div>
      <div class="step"><span class="step-num">3</span><div><h3>Test on the machine</h3><p>It runs a minimal prototype on this Sprite&rsquo;s own Linux. Only a run whose tests pass is kept.</p></div></div>
      <div class="step"><span class="step-num">4</span><div><h3>Report, then sleep</h3><p>It leaves the result, closes the connection, and sleeps. Sleep charges no compute.</p></div></div>
    </div>
    <div class="layers">
      <div class="layer"><h3>Public layer</h3><p>The recorded shift replay and the failure-memory search. Nothing on this layer executes code.</p></div>
      <div class="layer"><h3>Judge layer</h3><p>With a token, the full pipeline runs live on this Sprite, inside a fixed daily and total run budget.</p></div>
    </div>
    <dl class="why">
      <div class="why-row"><dt>Real Linux, persistent disk</dt><dd>Prototypes are executed and tested here, not described.</dd></div>
      <div class="why-row"><dt>Sleep is free</dt><dd>The Sprite suspends when the shift ends; idle time bills no compute.</dd></div>
      <div class="why-row"><dt>No raw keys on the machine</dt><dd>Connectors are reached through the Sprites gateway, so provider keys never live on this disk.</dd></div>
    </dl>
  </section>

  <footer class="fadable">
    <div class="foot-in">
      <span class="foot-note">GHOSTSHIFT · FLY.IO SPRITES · HACK-MAS 2026</span>
      <a class="totop" href="#desk">Back to top</a>
    </div>
  </footer>
</main>

<script>
(function(){
  "use strict";
  var $ = function(id){ return document.getElementById(id); };
  var token = new URLSearchParams(location.search).get('k') || '';
  var layer = token ? 'judge' : 'public';
  var reduced = window.matchMedia('(prefers-reduced-motion: reduce)').matches;

  var WORDS = {sleeping:'Sleeping', woke:'Woke up', working:'Working',
    done:'Done', returning:'Returning to sleep', failed:'Failed'};
  var NOTES = {
    sleeping:'Asleep — no compute is charged while it sleeps. It wakes for the next note.',
    woke:'The Sprite is awake and taking the note in.',
    working:'Working through the steps below — the log updates as each one lands.',
    done:'Report filed. The desk is closing the connection.',
    returning:'Connection closed. The room dims until the Sprite is asleep again.',
    failed:'This run failed. The log below shows where it stopped.'
  };
  var STEP_ORDER = ['transcribe','memory','investigate','test','pr'];
  var STEP_LABEL = {transcribe:'Transcribe', memory:'Memory',
    investigate:'Investigate', test:'Test', pr:'Pull request'};
  var WAITING_NOTES = {transcribe:'Waiting for the note.',
    memory:'Past failures not checked yet.', investigate:'Nothing to investigate yet.',
    test:'Nothing to test yet.', pr:'No pull request yet.'};
  var STATUS_WORD = {waiting:'waiting', running:'running', done:'done',
    failed:'failed', not_run:'not run'};
  var PRESETS = [
    {key:'A', title:'Submission requirements check',
     sub:'A past failure is on file for this kind of work',
     text:'Check the official submission requirements for this contest and list everything I need to prepare before the deadline.'},
    {key:'B', title:'Delivered demo video check',
     sub:'A past failure is on file for this kind of work',
     text:'A demo video was just delivered for my submission. Check it and write the delivery note.'},
    {key:'C', title:'Meeting room booking',
     sub:'Nothing on file — the honest no-match path',
     text:'Book a meeting room for tomorrow afternoon and draft the agenda.'}
  ];
  var CHIPS = ['提出 要件 フォーム', '納品 検収 動画', 'リーク 検証 エンコーディング'];

  var latestJob = null, spriteInfoData = null, countersData = null;
  var es = null, tickTimer = null, returnTimers = [], replayTimers = [];
  var lastMsgAt = 0, wokeShownAt = 0, closedAt = 0, replaying = false;

  function pad(n){ return (n < 10 ? '0' : '') + n; }
  function fmtClock(iso){
    if(!iso) return '';
    var d = new Date(iso);
    return pad(d.getHours()) + ':' + pad(d.getMinutes());
  }
  function dur(s){
    if(s == null || isNaN(s)) return '—';
    s = Math.max(0, s);
    if(s < 60) return (Math.round(s * 10) / 10) + 's';
    var m = Math.floor(s / 60), r = Math.round(s % 60);
    return m + 'm ' + pad(r) + 's';
  }
  function fmtElapsed(s){
    if(s == null || isNaN(s)) return '—';
    s = Math.max(0, Math.floor(s));
    return pad(Math.floor(s / 60)) + ':' + pad(s % 60);
  }
  function el(tag, cls, text){
    var e = document.createElement(tag);
    if(cls) e.className = cls;
    if(text != null) e.textContent = text;
    return e;
  }
  function setSub(text){ $('stateSub').textContent = text || ''; }

  /* ---------- the night arc (position derived from real job state) ---------- */
  var track = $('arcTrack'), prog = $('arcProg'), moonG = $('moonG');
  var moonDisc = $('moonDisc'), moonHalo = $('moonHalo'), ticksG = $('arcTicks');
  var L = track.getTotalLength();
  prog.style.strokeDasharray = L;
  prog.style.strokeDashoffset = L;
  var arcPos = 0.045, arcAnim = null;
  function drawArc(){
    var f = Math.min(1, Math.max(0, arcPos));
    var p = track.getPointAtLength(f * L);
    moonG.setAttribute('transform', 'translate(' + p.x + ' ' + p.y + ')');
    prog.style.strokeDashoffset = L * (1 - f);
  }
  function setArc(f, animate){
    if(arcAnim){ cancelAnimationFrame(arcAnim); arcAnim = null; }
    if(!animate || reduced){ arcPos = f; drawArc(); return; }
    var from = arcPos, to = f, t0 = null, durMs = 1100;
    function frame(t){
      if(t0 === null) t0 = t;
      var k = Math.min(1, Math.max(0, (t - t0) / durMs));
      var e = 1 - Math.pow(1 - k, 3);
      arcPos = from + (to - from) * e;
      drawArc();
      if(k < 1) arcAnim = requestAnimationFrame(frame);
      else arcAnim = null;
    }
    arcAnim = requestAnimationFrame(frame);
  }
  (function buildTicks(){
    var NS = 'http://www.w3.org/2000/svg';
    [.25, .5, .75].forEach(function(f){
      var p = track.getPointAtLength(f * L);
      var line = document.createElementNS(NS, 'line');
      line.setAttribute('x1', p.x); line.setAttribute('x2', p.x);
      line.setAttribute('y1', p.y - 7); line.setAttribute('y2', p.y + 7);
      line.setAttribute('stroke', 'rgba(174,185,204,.35)');
      line.setAttribute('stroke-width', '1.5');
      ticksG.appendChild(line);
    });
    [['WAKE', .16], ['WORK', .5], ['REPORT', .86]].forEach(function(pair){
      var p = track.getPointAtLength(pair[1] * L);
      var t = document.createElementNS(NS, 'text');
      t.setAttribute('x', p.x); t.setAttribute('y', p.y - 16);
      t.setAttribute('text-anchor', 'middle');
      t.setAttribute('fill', '#aeb9cc');
      t.setAttribute('style', "font-family:'JetBrains Mono',monospace;font-size:15px;letter-spacing:.18em");
      t.textContent = pair[0];
      ticksG.appendChild(t);
    });
  })();
  function setMoon(mode){
    if(mode === 'asleep'){ moonDisc.setAttribute('fill', '#aeb9cc'); moonHalo.setAttribute('opacity', '0'); }
    if(mode === 'awake'){ moonDisc.setAttribute('fill', '#f2b04a'); moonHalo.setAttribute('opacity', '.85'); }
    if(mode === 'done'){ moonDisc.setAttribute('fill', '#5fd68b'); moonHalo.setAttribute('opacity', '.25'); }
    if(mode === 'failed'){ moonDisc.setAttribute('fill', '#e0655c'); moonHalo.setAttribute('opacity', '.25'); }
  }
  /* Fraction of the 5 display steps that are resolved (done / not run /
     failed count as resolved; the step currently running counts half). */
  function stepFraction(job){
    if(!job || !job.steps) return 0;
    var sum = 0, runningAssigned = false;
    STEP_ORDER.forEach(function(k){
      var st = (job.steps[k] || {}).status || 'waiting';
      if(st === 'done' || st === 'not_run' || st === 'failed') sum += 1;
      else if(st === 'waiting' && job.status === 'working' && !runningAssigned){
        sum += 0.5; runningAssigned = true;
      }
    });
    return sum / STEP_ORDER.length;
  }
  function arcForWorking(job){ return 0.30 + 0.60 * stepFraction(job); }

  /* ---------- state machine ---------- */
  function setState(name, arcTarget, subOverride){
    document.body.setAttribute('data-state', name);
    var w = $('stateWord');
    $('chipState').textContent = WORDS[name];
    if(w.textContent !== WORDS[name]){
      if(reduced){ w.textContent = WORDS[name]; }
      else {
        w.classList.add('swap');
        setTimeout(function(){
          w.textContent = WORDS[name]; w.classList.remove('swap');
        }, 160);
      }
    }
    setSub(subOverride != null ? subOverride : NOTES[name]);
    if(arcTarget !== undefined) setArc(arcTarget, true);
    setMoon(name === 'sleeping' || name === 'returning' ? 'asleep'
      : (name === 'done' ? 'done' : (name === 'failed' ? 'failed' : 'awake')));
  }
  function sleepSubLine(){
    var ls = spriteInfoData && spriteInfoData.last_sleep;
    if(ls) return 'last sleep · suspended ' + fmtClock(ls.suspended_at) +
      ' · slept ' + dur(ls.slept_seconds) + ' (recorded on the Sprite)';
    return NOTES.sleeping;
  }
  function renderNote(job, live){
    if(!job){
      $('noteLabel').textContent = 'NO NOTE YET';
      $('noteQuote').textContent = 'The desk is waiting for tonight\u2019s note.';
      return;
    }
    $('noteLabel').textContent = (live ? 'NOTE RECEIVED · ' : 'LAST NOTE · ') +
      fmtClock(job.created_at);
    $('noteQuote').textContent = '\u201C' + job.text + '\u201D';
  }
  function renderGaugesStatic(){
    var ls = spriteInfoData && spriteInfoData.last_sleep;
    $('gSleep').textContent = ls ? dur(ls.slept_seconds) : '—';
    if(latestJob && latestJob.duration_seconds != null)
      $('gElapsed').textContent = fmtElapsed(latestJob.duration_seconds);
  }

  /* ---------- copy hygiene (same rules as before: no internals on screen) ---------- */
  function cleanNote(k, d){
    var n = (d.note || '').trim();
    if(k === 'pr' && d.status === 'done') return 'Draft pull request opened';
    if(!n) return '';
    if(/http|gateway|stub|wiring|mvp|not_run|via local|top=|attempts=|404/i.test(n)){
      var fall = {transcribe:'Text note received', memory:'Past failures matched',
        investigate:'Report written', test:(d.status === 'done' ? 'Tests passed' : ''),
        pr:(d.status === 'failed' ? 'Not connected for this run' : '')};
      return fall[k] || '';
    }
    return n;
  }
  function sanitizeReport(job){
    var r = job.report || '';
    if(job.generation_stub || r.indexOf('[STUB]') === 0){
      return 'This run used the stand-in generator in test mode, so no investigation report was produced.' +
        (job.text ? ' Request: ' + job.text : '');
    }
    return r;
  }

  /* ---------- the incident report (paper card) ---------- */
  function paperCard(h, moreText, animate){
    var card = el('article', 'paper' + (animate ? ' enter' : ''));
    var head = el('div', 'paper-head');
    head.appendChild(el('span', 'paper-kicker', 'INCIDENT REPORT — PAST FAILURE'));
    head.appendChild(el('span', 'paper-id', h.id || ''));
    card.appendChild(head);
    card.appendChild(el('div', 'paper-rule'));
    function sect(label, text, cls, red){
      var s = el('section', cls || '');
      var h3 = el('h3', red ? 'red' : '', label);
      s.appendChild(h3);
      s.appendChild(el('p', cls === 'decision' ? 'paper-decision' : 'paper-body', text || ''));
      return s;
    }
    card.appendChild(sect('WHAT HAPPENED', h.failure, ''));
    card.appendChild(sect('LESSON', h.lesson, 'paper-sect'));
    var dec = el('section', 'paper-sect');
    dec.appendChild(el('h3', 'red', 'THIS TIME'));
    dec.appendChild(el('p', 'paper-decision', h.decision_change || ''));
    card.appendChild(dec);
    var foot = el('div', 'paper-foot');
    foot.appendChild(el('p', 'paper-more', moreText || 'Filed by the night desk.'));
    var stamp = el('span', 'stamp', 'FLAGGED');
    stamp.setAttribute('aria-hidden', 'true');
    foot.appendChild(stamp);
    card.appendChild(foot);
    return card;
  }
  function renderFailure(job, animate){
    var zone = $('failureZone');
    zone.innerHTML = '';
    if(!job){ zone.classList.add('hidden'); return; }
    var hits = (job.memory && job.memory.hits) || [];
    if(hits.length){
      zone.classList.remove('hidden');
      var more = hits.length > 1
        ? 'Filed by the night desk. ' + (hits.length - 1) + ' more failure' +
          (hits.length - 1 === 1 ? '' : 's') + ' on record — search them below.'
        : 'Filed by the night desk.';
      zone.appendChild(paperCard(hits[0], more, animate));
    } else {
      var md = (job.steps && job.steps.memory) || {};
      if(md.status === 'done'){
        zone.classList.remove('hidden');
        zone.appendChild(el('p', 'none-line',
          'No matching past failure in this run — proceeded on standard checks.'));
      } else {
        zone.classList.add('hidden');
      }
    }
  }

  /* ---------- shift log + report ---------- */
  function renderSteps(job, visibleCount){
    var box = $('logRows'); box.innerHTML = '';
    var runningAssigned = false;
    STEP_ORDER.forEach(function(k, i){
      var d = (job.steps && job.steps[k]) || {status:'waiting', note:'', at:''};
      var shown = d, disp = d.status || 'waiting';
      if(visibleCount != null && i >= visibleCount){
        shown = {status:'waiting', note:'', at:''}; disp = 'waiting';
      } else if(job.status === 'working' && disp === 'waiting' && !runningAssigned){
        disp = 'running'; runningAssigned = true;
      }
      var row = el('div', 'logrow');
      row.setAttribute('data-run', disp);
      row.appendChild(el('span', 'log-time', shown.at ? fmtClock(shown.at) : '—'));
      row.appendChild(el('span', 'log-sym',
        disp === 'done' ? '+' : (disp === 'running' ? '>' : (disp === 'failed' ? '×' : '·'))));
      var main = el('div', '');
      main.appendChild(el('span', 'log-name', STEP_LABEL[k]));
      var note = disp === 'waiting' ? WAITING_NOTES[k] : cleanNote(k, shown);
      if(note){
        var n = el('span', 'log-note', note);
        main.appendChild(n);
      }
      row.appendChild(main);
      row.appendChild(el('span', 'log-status', STATUS_WORD[disp] || disp));
      box.appendChild(row);
    });
    var nd = (job.steps && job.steps.notify) || null;
    var nl = $('notifyLine');
    if(!nd || nd.status === 'waiting') nl.textContent = '';
    else if(nd.status === 'done') nl.textContent = 'Email · sent';
    else nl.textContent = 'Email · not sent — notification is not connected';
  }
  function renderReport(job, hideReport){
    var head = $('reportHead'), body = $('reportBody'), slot = $('testlogSlot');
    head.innerHTML = '';
    head.appendChild(el('span', 'sect-label', 'REPORT'));
    body.innerHTML = ''; slot.innerHTML = '';
    if(!job) return;
    if(hideReport){
      body.appendChild(el('p', 'report-body sub',
        'The report is filed here when the investigation step lands.'));
      return;
    }
    if(job.stage2){
      head.appendChild(el('span', 'pass-chip' + (job.stage2.passed ? '' : ' fail'),
        job.stage2.passed ? 'TESTS PASS' : 'TESTS FAILED'));
    }
    if(job.pr_url){
      var a = el('a', 'pr-link', 'Draft pull request');
      var m = /github\.com\/([^\/]+)\/([^\/]+)\/pull\/(\d+)/.exec(job.pr_url);
      if(m) a.textContent = 'Draft PR #' + m[3] + ' — ' + m[2];
      a.href = job.pr_url; a.target = '_blank'; a.rel = 'noopener';
      head.appendChild(a);
      head.appendChild(el('span', 'report-when',
        'opened ' + fmtClock(job.finished_at || job.updated_at)));
    }
    if(!job.report){
      body.appendChild(el('p', 'report-body sub',
        'The report is filed here when the investigation step lands.'));
    } else {
      sanitizeReport(job).split(/\n{2,}/).forEach(function(para){
        if(para.trim()) body.appendChild(el('p', 'report-body', para.trim()));
      });
    }
    if(job.stage2 && job.stage2.log){
      var lines = String(job.stage2.log).replace(/\s+$/, '').split('\n').slice(-6);
      var pre = el('div', 'testlog');
      pre.appendChild(document.createTextNode('$ python3 test_solution.py\n'));
      lines.forEach(function(line, idx){
        var span = null;
        if(job.stage2.passed && /pass/i.test(line)) span = el('span', 'ok', line);
        else if(!job.stage2.passed && /error|fail|assert/i.test(line)) span = el('span', 'bad', line);
        pre.appendChild(span || document.createTextNode(line));
        if(idx < lines.length - 1) pre.appendChild(document.createTextNode('\n'));
      });
      slot.appendChild(pre);
    }
  }
  function renderJob(job, opts){
    opts = opts || {};
    if(!job){
      $('log').classList.add('hidden');
      renderFailure(null, false);
      return;
    }
    $('log').classList.remove('hidden');
    renderSteps(job, opts.visibleSteps);
    if(!opts.keepFailure) renderFailure(job, opts.animateFailure);
    renderReport(job, opts.hideReport);
    $('logNote').textContent = job.status === 'working'
      ? 'Live — the shift is running'
      : ('Last shift — finished ' + fmtClock(job.finished_at || job.updated_at));
  }

  /* ---------- live run (judge layer, SSE) ---------- */
  function stopTick(){ if(tickTimer){ clearInterval(tickTimer); tickTimer = null; } }
  function startElapsedTicker(){
    stopTick();
    tickTimer = setInterval(function(){
      var j = latestJob;
      if(!j || j.status !== 'working'){ stopTick(); return; }
      var started = new Date(j.started_at || j.created_at).getTime();
      var updated = new Date(j.updated_at || j.created_at).getTime();
      var elapsed = (updated - started) / 1000 +
        Math.max(0, (Date.now() - lastMsgAt) / 1000);
      $('gElapsed').textContent = fmtElapsed(elapsed);
    }, 500);
  }
  function clearReturn(){
    returnTimers.forEach(clearTimeout); returnTimers = [];
  }
  function startReturning(){
    clearReturn();
    setState('returning', 0.985);
    closedAt = Date.now();
    setSub('connection closed · 0s ago');
    var iv = setInterval(function(){
      var s = Math.floor((Date.now() - closedAt) / 1000);
      if(document.body.getAttribute('data-state') !== 'returning'){
        clearInterval(iv); return;
      }
      setSub('connection closed · ' + s + 's ago');
      if(s >= 30){
        clearInterval(iv);
        setState('sleeping', 0.045,
          'asleep · connection closed ' + s + 's ago · the Sprite idles into sleep on its own');
        fetchStatus(false);
      }
    }, 500);
    returnTimers.push(iv);
  }
  function finishLive(j){
    if(es){ es.close(); es = null; }
    stopTick();
    if(j.duration_seconds != null) $('gElapsed').textContent = fmtElapsed(j.duration_seconds);
    setState(j.status === 'done' ? 'done' : 'failed', j.status === 'done' ? 0.95 : arcForWorking(j));
    returnTimers.push(setTimeout(function(){
      if(latestJob && latestJob.id === j.id) startReturning();
    }, 4000));
  }
  function watch(id){
    if(es) es.close();
    es = new EventSource('/api/jobs/' + id + '/events');
    es.onmessage = function(e){
      var j = JSON.parse(e.data);
      latestJob = j; lastMsgAt = Date.now();
      renderJob(j);
      renderNote(j, true);
      if(j.status === 'working'){
        var wait = 900 - (performance.now() - wokeShownAt);
        if(wait > 0){
          setTimeout(function(){
            if(latestJob && latestJob.id === id && latestJob.status === 'working'){
              setState('working', arcForWorking(j)); startElapsedTicker();
            }
          }, wait);
        } else { setState('working', arcForWorking(j)); startElapsedTicker(); }
      }
      if(j.status === 'done' || j.status === 'failed') finishLive(j);
    };
    es.onerror = function(){
      if(latestJob && (latestJob.status === 'done' || latestJob.status === 'failed')) return;
      if(es){ es.close(); es = null; }
    };
  }
  function setJudgeBusy(busy, label){
    document.querySelectorAll('.preset').forEach(function(b){ b.disabled = busy; });
    var send = $('send');
    send.disabled = busy;
    if(label) send.textContent = label;
  }
  async function submitJob(text){
    var err = $('send-err'); err.style.display = 'none';
    clearReturn(); stopTick();
    setJudgeBusy(true, 'Handing over…');
    var t0 = performance.now();
    try {
      var r = await fetch('/api/jobs', {method:'POST',
        headers:{'Content-Type':'application/json', 'X-Judge-Token':token},
        body: JSON.stringify({text:text})});
      var j = await r.json();
      if(!j.job) throw new Error(j.error || 'rejected');
      latestJob = j.job;
      wokeShownAt = performance.now();
      var secs = (performance.now() - t0) / 1000;
      $('gWake').textContent = (Math.round(secs * 10) / 10) + 's';
      $('gWake').classList.add('hot');
      $('gElapsed').textContent = '00:00';
      renderNote(j.job, true);
      setState('woke', 0.16, 'responded in ' + dur(secs) + ' · measured in this browser');
      renderJob(j.job);
      watch(j.job.id);
    } catch(e) {
      err.textContent = e.message || 'The shift could not take the note.';
      err.style.display = 'block';
      setState('sleeping', 0.045, sleepSubLine());
    } finally {
      setJudgeBusy(false, 'Hand to the night shift');
    }
  }

  /* ---------- recorded replay (public layer) ---------- */
  function clearReplay(){ replayTimers.forEach(clearTimeout); replayTimers = []; }
  function startReplay(){
    var job = latestJob;
    if(!job || replaying) return;
    replaying = true;
    clearReplay(); clearReturn(); stopTick();
    if(es){ es.close(); es = null; }
    $('replayBtn').disabled = true;
    $('replayCap').textContent = 'Recorded run — replaying.';
    var at = function(k){
      var d = job.steps && job.steps[k];
      return d && d.at ? new Date(d.at).getTime() : null;
    };
    var gaps = [], prev = new Date(job.created_at).getTime();
    STEP_ORDER.forEach(function(k){
      var t = at(k);
      var g = t ? (t - prev) / 1000 : 1.2;
      g = Math.min(2.2, Math.max(0.8, g));
      gaps.push(g); if(t) prev = t;
    });
    renderNote(job, true);
    setState('sleeping', 0.045, 'recorded run · about to wake');
    renderJob(job, {visibleSteps: 0, hideReport: true});
    $('failureZone').innerHTML = '';
    $('failureZone').classList.add('hidden');
    $('gElapsed').textContent = '—';
    var t = 700;
    replayTimers.push(setTimeout(function(){
      setState('woke', 0.16, 'recorded · the run took ' + dur(job.duration_seconds) +
        ' · started ' + fmtClock(job.created_at));
    }, t));
    STEP_ORDER.forEach(function(k, i){
      t += gaps[i] * 1000;
      replayTimers.push(setTimeout(function(){
        if(i === 0) setState('working', 0.30 + 0.60 * (i + 1) / STEP_ORDER.length);
        else setArc(0.30 + 0.60 * (i + 1) / STEP_ORDER.length, true);
        renderJob(job, {visibleSteps: i + 1, hideReport: true,
          keepFailure: k !== 'memory', animateFailure: k === 'memory'});
        $('logNote').textContent = 'Recorded run — replaying';
      }, t));
    });
    t += 900;
    replayTimers.push(setTimeout(function(){
      renderJob(job);
      renderNote(job, false);
      if(job.duration_seconds != null) $('gElapsed').textContent = fmtElapsed(job.duration_seconds);
      setState(job.status === 'done' ? 'done' : 'failed', 0.95,
        'recorded · finished ' + fmtClock(job.finished_at || job.updated_at) +
        ' · took ' + dur(job.duration_seconds));
    }, t));
    t += 2200;
    replayTimers.push(setTimeout(function(){
      setState('returning', 0.985, 'recorded · connection closed');
    }, t));
    t += 1400;
    replayTimers.push(setTimeout(function(){
      setState('sleeping', 0.045, sleepSubLine());
      renderNote(job, false);
      $('replayCap').textContent = 'Recorded run — replay finished.';
      $('replayBtn').disabled = false;
      replaying = false;
    }, t));
  }

  /* ---------- quota / presets / chips ---------- */
  function renderQuota(){
    if(layer !== 'judge' || !countersData) return;
    var d = new Date();
    var key = d.getUTCFullYear() + '-' + pad(d.getUTCMonth() + 1) + '-' + pad(d.getUTCDate());
    var today = (countersData.days && countersData.days[key]) || 0;
    var leftToday = Math.max(0, 20 - today);
    var leftTotal = Math.max(0, 100 - (countersData.total || 0));
    $('quotaToday').textContent = leftToday;
    $('quotaTotal').textContent = leftTotal;
    $('meterToday').style.width = (leftToday / 20 * 100) + '%';
    $('meterTotal').style.width = (leftTotal / 100 * 100) + '%';
    if(leftToday <= 0 || leftTotal <= 0)
      document.querySelectorAll('.preset').forEach(function(b){ b.disabled = true; });
  }
  function buildPresets(){
    var box = $('presets');
    PRESETS.forEach(function(p){
      var b = el('button', 'preset');
      b.type = 'button';
      b.appendChild(el('span', 'preset-key', p.key));
      var main = el('span', 'preset-main');
      main.appendChild(el('span', 'preset-title', p.title));
      main.appendChild(el('span', 'preset-desc', p.sub));
      b.appendChild(main);
      b.addEventListener('click', function(){
        document.querySelectorAll('.preset').forEach(function(x){ x.classList.remove('running'); });
        b.classList.add('running');
        submitJob(p.text);
      });
      box.appendChild(b);
    });
  }
  function buildChips(){
    var box = $('chips');
    CHIPS.forEach(function(c){
      var b = el('button', 'chipbtn', 'Try: ' + c);
      b.type = 'button';
      b.addEventListener('click', function(){
        $('memInput').value = c; doSearch();
      });
      box.appendChild(b);
    });
  }

  /* ---------- memory search ---------- */
  async function doSearch(){
    var q = $('memInput').value;
    var btn = $('searchBtn'), err = $('search-err'), results = $('memResults');
    err.style.display = 'none';
    btn.disabled = true; btn.textContent = 'Searching…';
    try {
      var r = await fetch('/api/memory/search?q=' + encodeURIComponent(q));
      var j = await r.json();
      results.innerHTML = '';
      if(j.hits && j.hits.length){
        results.appendChild(paperCard(j.hits[0],
          'Filed by the night desk.', true));
        if(j.hits.length > 1){
          var rest = el('div', 'mem-rest');
          j.hits.slice(1).forEach(function(h){
            var row = el('div', 'mem-row');
            var title = el('p', 'mem-row-title',
              (h.failure || '').split('。')[0] + ((h.failure || '').indexOf('。') >= 0 ? '。' : ''));
            var idSpan = el('span', 'mono', h.id || '');
            title.appendChild(idSpan);
            row.appendChild(title);
            row.appendChild(el('p', '', h.lesson || ''));
            rest.appendChild(row);
          });
          results.appendChild(rest);
        }
      } else {
        results.appendChild(el('p', 'mem-none', 'No matching failure memory.'));
      }
    } catch(e) {
      err.textContent = 'Search failed — try again.';
      err.style.display = 'block';
    } finally {
      btn.disabled = false; btn.textContent = 'Search memory';
    }
  }

  /* ---------- status / init ---------- */
  async function fetchStatus(rerender){
    var r = await fetch('/api/status');
    var j = await r.json();
    latestJob = j.job; spriteInfoData = j.sprite; countersData = j.counters;
    if(j.memory){
      $('memCount').textContent = j.memory.count + ' failure ' +
        (j.memory.count === 1 ? 'memory' : 'memories') + ' on record' +
        (j.memory.sample ? ' — sample set' : '') +
        '. Search them the way the shift does.';
    }
    renderQuota();
    renderGaugesStatic();
    if(rerender && latestJob){
      renderJob(latestJob);
      renderNote(latestJob, false);
    }
  }
  async function init(){
    buildChips();
    if(layer === 'judge'){
      $('slotPublic').classList.add('hidden');
      $('slotJudge').classList.remove('hidden');
      $('badge').textContent = 'LIVE';
      $('layerNote').textContent = 'Live layer — the full pipeline runs on this Sprite, inside a fixed run budget.';
      buildPresets();
    }
    drawArc();
    try {
      await fetchStatus(true);
      if(latestJob && (latestJob.status === 'queued' || latestJob.status === 'working')){
        wokeShownAt = performance.now() - 2000;
        lastMsgAt = Date.now();
        renderNote(latestJob, true);
        setState(latestJob.status === 'queued' ? 'woke' : 'working',
          latestJob.status === 'queued' ? 0.16 : arcForWorking(latestJob));
        if(latestJob.status === 'working') startElapsedTicker();
        watch(latestJob.id);
      } else {
        setState('sleeping', 0.045, sleepSubLine());
        if(latestJob) renderNote(latestJob, false);
        if(layer === 'public' && latestJob)
          replayTimers.push(setTimeout(startReplay, 900));
      }
    } catch(e) {
      setState('sleeping', 0.045);
    }
  }
  $('send').addEventListener('click', function(){
    var text = $('req').value.trim();
    if(text) submitJob(text);
  });
  $('memForm').addEventListener('submit', function(e){
    e.preventDefault(); doSearch();
  });
  $('replayBtn').addEventListener('click', startReplay);
  init();
})();
</script>
</body>
</html>
"""


FONT_FILES = {
    "Satoshi-400.woff2", "Satoshi-500.woff2", "Satoshi-700.woff2",
    "Satoshi-900.woff2", "ClashDisplay-500.woff2", "ClashDisplay-600.woff2",
    "ClashDisplay-700.woff2", "JetBrainsMono.woff2",
}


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
        if u.path.startswith("/fonts/"):
            name = u.path[len("/fonts/"):]
            fp = APP_DIR / "fonts" / name
            if name in FONT_FILES and fp.exists():
                body = fp.read_bytes()
                self.send_response(200)
                self.send_header("Content-Type", "font/woff2")
                self.send_header("Cache-Control", "public, max-age=86400")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            else:
                self._json({"error": "not found"}, 404)
        elif u.path == "/":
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
