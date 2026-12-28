# GhostShift

An overnight stand-in agent on a [Fly.io](https://fly.io) Sprite, built for
Fly.io Hack-mas 2026.

Leave a short note before bed. The Sprite — asleep until then — wakes up,
searches a record of past failures so it does not repeat one, investigates
the request, and writes a small prototype that is actually tested on the
Sprite's own Linux. Only when the tests pass does it open a **draft** pull
request, on a dedicated sandbox repository. Then it reports and goes back
to sleep; while it sleeps, no compute is charged.

**Status: running.** The app is deployed on a Sprite and verified end to
end (see "Verified" below). The demo is live at
https://ghostshift-b72vx.sprites.app

## Why the memory is the point

GhostShift is not "an agent that writes code". It is an agent that
remembers a failure it has already made and changes today's decision
because of it. On a memory hit the screen shows three lines: what the
failure was, the lesson, and the decision it changed. The pull request is
stage 2 — it exists only when the tests pass.

## Pipeline

1. **Intake** — a text POST (up to 2,000 characters) enters a file-backed
   queue on the Sprite's persistent disk. Audio transcription is not
   connected yet; for text jobs that step closes as not applicable.
2. **Memory** — the request is searched against the stored failure
   records, and the top hit's `decision_change` is attached to the job.
3. **Investigate** — a model writes the investigation report and, when the
   request suits it, a minimal prototype plus its test.
4. **Test** — the prototype runs in an isolated directory on the Sprite.
   Repairs are capped at 2 attempts and generation-through-test at
   15 minutes; past the cap the job ends at stage 1 and says so.
5. **Pull request** — only after a pass: a branch is created on the
   sandbox repository, the code, test, and a `REPORT.md` are committed,
   and a draft PR is opened. Nothing is ever auto-merged.
6. **Notify, then sleep** — the notification connector is not configured
   yet, so this step closes with the reason recorded. The progress stream
   closes and the Sprite returns to sleep.

## Connectors (all through the Sprites gateway)

No raw provider keys live on the Sprite. Everything goes through the
Sprites connector gateway, which attaches the credentials.

| Connector | Role | State |
|---|---|---|
| Custom API → OpenRouter (`openai/gpt-4o-mini`) | Report and prototype generation | **Connected, measured** |
| GitHub | Branch + draft PR on the sandbox repo | **Connected, measured** |
| Pinecone | Failure memory (semantic search) | **Connected, measured** |
| AssemblyAI / Deepgram | Voice transcription | Not configured (text-only for now) |
| AgentMail / Postmark | Completion notice | Not configured (step closes as `not_run` with the reason) |
| Exa / Tavily | Web cross-checks | Not configured |

The Custom API and GitHub connectors are exercised end to end by the
recorded run linked under "Verified" below: the report and prototype
are generated through the Custom API connector, and the branch, commits,
and draft PR are made through the GitHub connector. The Pinecone
connector serves the memory step of every live run and the public
memory search: the five failure records live in a dedicated Pinecone
index (`ghostshift-memory`), embedded server-side by Pinecone's hosted
model (multilingual-e5-large), and a match is only claimed above a
measured score threshold — below it, a request honestly finds nothing.
If the Pinecone connector is ever unreachable, the server falls back to
the same records on disk and labels the run as a fallback.

## Two layers

- **Public layer** (no sign-in): the live status, the latest run's log
  and report, and searching the failure memory. Nothing here executes
  code.
- **Judge layer** (token required): the full pipeline runs live. Caps:
  1 job at a time, 20 jobs/day, 100 jobs total, duplicate submissions
  rejected, repairs ≤ 2, 15-minute generation-to-test cap.

While a job runs, the server holds a Sprites keep-awake hold and always
releases it at job end, so the Sprite can go back to sleep. Jobs left
unfinished by a stop are re-queued from the persistent disk on startup.

## Verified (2026-12-28, on the real Sprite)

- **Retention gate: 5/5.** A ~3-minute job was submitted, every
  connection was dropped, and after ~4.7 minutes (well past the 30-second
  idle window) the same job id showed `done` with passing tests. A
  no-hold control run froze on suspend and did not finish unattended —
  the keep-awake hold is a required mechanism, not decoration.
- **Real end-to-end run (the recorded run the public demo replays):**
  a request to cross-check this submission against the official
  requirements → memory hit (REAL-01, below) → real report generation →
  a prototype that parses the official form text itself and lists the
  one element still missing (the link to the tagged post) → isolated
  tests PASS on the first attempt → draft PR opened, 13.8 s end to end:
  https://github.com/semjin-crom/ghostshift-sandbox/pull/5
- **Memory backend switched to Pinecone (2026-12-28).** The five
  records were upserted into the dedicated `ghostshift-memory` index
  through the gateway (the connector's access policy only allows
  indexes under that name prefix), and the production service now runs
  with `GS_MEMORY_BACKEND=pinecone`. Measured through the gateway:
  targeted requests in English and Japanese rank the right record
  first (cosine 0.84–0.90), unrelated requests score at most 0.78, and
  the hit threshold sits between them at 0.81. A fresh end-to-end run
  on the Pinecone backend — memory hit REAL-01 → real report → tests
  PASS on the first attempt → draft PR — is
  https://github.com/semjin-crom/ghostshift-sandbox/pull/6
- **Sleep is real, and measured.** Idle for ~30 s, the Sprite suspends.
  An in-process freeze detector measures each suspension, and the desk
  shows the most recent one as LAST SLEEP with its real duration (a
  1,598.8-second suspension is on record from 2026-12-28). Nothing about
  the sleep state is simulated in the UI.

## Repository layout

- `server.py` — the whole app: one file, Python standard library only.
- `memory_real.json` — the failure-memory corpus: five real past
  failures from the author's own project logs, selected under a written
  criteria sheet and generalized for publication (no project names,
  scores, or personal data). `pinecone_seed.py` loads these records
  into the Pinecone index that serves live search; the file is also the
  fallback corpus if the connector is unreachable.
- `pinecone_seed.py` — idempotent upsert of `memory_real.json` into the
  Pinecone index, run inside the Sprite through the gateway.
- `memory_mock.json` — labelled sample records (MOCK in the data and on
  screen), used only when no real corpus is present.

Built during the Hack-mas event window (2026-12-26 – 2027-01-01): the
code and pipeline were written in that window. The five failure memories
describe real incidents from before the event; that provenance is
disclosed here and in the submission form.

The PR sandbox repository (where live runs open their draft PRs) is
https://github.com/semjin-crom/ghostshift-sandbox
