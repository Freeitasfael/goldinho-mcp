#!/usr/bin/env python3
"""Goldinho worker client: poll pending MCP asset requests and upload results.

Usage:
  GOLDINHO_MCP_URL=https://goldinho-mcp.onrender.com WORKER_TOKEN=... \
    python3 worker.py pending
  ... python3 worker.py complete <id> <file>
"""
import base64
import json
import mimetypes
import os
import sys
import urllib.request

BASE = os.environ["GOLDINHO_MCP_URL"].rstrip("/")
TOKEN = os.environ["WORKER_TOKEN"]


def call(path, payload=None):
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(
        BASE + path, data=data,
        headers={"X-Worker-Token": TOKEN, "Content-Type": "application/json"},
        method="POST" if payload is not None else "GET",
    )
    with urllib.request.urlopen(req, timeout=60) as resp:
        return json.loads(resp.read())


def main():
    cmd = sys.argv[1]
    if cmd == "pending":
        print(json.dumps(call("/worker/pending"), ensure_ascii=False, indent=2))
    elif cmd == "complete":
        rid, path = sys.argv[2], sys.argv[3]
        mime = mimetypes.guess_type(path)[0] or "application/octet-stream"
        with open(path, "rb") as fh:
            payload = {"id": rid, "mime": mime, "data_base64": base64.b64encode(fh.read()).decode()}
        print(json.dumps(call("/worker/complete", payload)))
    else:
        sys.exit("uso: worker.py pending | complete <id> <arquivo>")


if __name__ == "__main__":
    main()
