#!/usr/bin/env python3
"""Seed the GhostShift failure memory into Pinecone (idempotent upsert).

Run INSIDE the Sprite. The Pinecone connector is reached through the
Sprites gateway, which attaches the owner's API key — no raw key is read
or stored by this script. Documents go to the dedicated index
"ghostshift-memory", namespace "__default__"; the searchable `text`
field is embedded server-side by the index (multilingual-e5-large).

Source corpus: memory_real.json next to this script (the same entries
the local fallback searches). Re-running simply overwrites the same
document ids.
"""
import json
import os
import urllib.request
import urllib.error
from pathlib import Path

APP_DIR = Path(__file__).resolve().parent
GATEWAY_BASE = os.environ.get(
    "GS_GATEWAY_BASE", "http://sprite.internal/v1/gateway").rstrip("/")
INDEX = os.environ.get("GS_PINECONE_INDEX", "ghostshift-memory")
NAMESPACE = "__default__"
API_VERSION = "2026-10"


def gateway_get(path: str) -> dict:
    req = urllib.request.Request(GATEWAY_BASE + path, method="GET")
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.loads(resp.read().decode("utf-8"))


def resolve_base(provider: str) -> str:
    out = gateway_get(f"/list?provider={provider}")
    for conn in out.get("connections", []):
        if conn.get("provider") == provider and conn.get("gateway_base_url"):
            return conn["gateway_base_url"].rstrip("/")
    raise RuntimeError(f"no {provider} connection on the gateway")


def main() -> None:
    entries = json.loads(
        (APP_DIR / "memory_real.json").read_text(encoding="utf-8"))["entries"]
    docs = []
    for e in entries:
        text = " ".join([e.get("situation", ""), e.get("failure", ""),
                         e.get("lesson", ""),
                         " ".join(e.get("keywords", []))])
        docs.append({
            "_id": e["id"], "text": text,
            "entry_id": e["id"], "situation": e.get("situation", ""),
            "failure": e.get("failure", ""), "lesson": e.get("lesson", ""),
            "decision_change": e.get("decision_change", ""),
            "keywords": e.get("keywords", []),
        })
    base = resolve_base("pinecone")
    req = urllib.request.Request(
        base + f"/indexes/{INDEX}/namespaces/{NAMESPACE}/documents/upsert",
        data=json.dumps({"documents": docs}).encode("utf-8"),
        headers={"Content-Type": "application/json",
                 "x-pinecone-api-version": API_VERSION},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=120) as resp:
            out = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", "replace")[:400] if exc.fp else ""
        raise SystemExit(f"upsert failed: HTTP {exc.code}: {detail}")
    print(f"upserted_count={out.get('upserted_count')} "
          f"entries={len(docs)} index={INDEX}")


if __name__ == "__main__":
    main()
