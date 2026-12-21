#!/usr/bin/env python3
"""Goldinho worker client: poll pending MCP asset requests and upload results.

Usage:
  GOLDINHO_MCP_URL=https://goldinho-mcp.onrender.com WORKER_TOKEN=... \
    python3 worker.py pending
  ... python3 worker.py claim <id>
  ... python3 worker.py complete <id> <file>
  ... python3 worker.py complete-multi <id> <manifest.json>
      manifest: {"arquivos":[{"nome","mime","caminho"}], "resultado":{...}}
  ... python3 worker.py fail <id> "<motivo>" [--bloqueado]
  ... python3 worker.py import <arquivo.json>   # {"requests":[...]} ou {"pending":[...]}
  ... python3 worker.py posts-pending
  ... python3 worker.py post-update <id> <processando|pronto|bloqueado|erro> [motivo] [--link URL] [--resultado TXT]
"""
import base64
import json
import mimetypes
import os
import sys
import time
import urllib.request

BASE = os.environ["GOLDINHO_MCP_URL"].rstrip("/")
TOKEN = os.environ["WORKER_TOKEN"]


def call(path, payload=None):
    data = json.dumps(payload).encode() if payload is not None else None
    last = None
    for attempt in range(4):
        req = urllib.request.Request(
            BASE + path, data=data,
            headers={"X-Worker-Token": TOKEN, "Content-Type": "application/json"},
            method="POST" if payload is not None else "GET",
        )
        try:
            with urllib.request.urlopen(req, timeout=90) as resp:
                return json.loads(resp.read())
        except urllib.error.HTTPError as e:
            body = e.read().decode()[:1000]
            raise RuntimeError(f"HTTP {e.code} em {path}: {body}") from None
        except Exception as e:  # cold start / IncompleteRead etc.
            last = e
            time.sleep(10)
    raise RuntimeError(f"falha de rede em {path}: {last}")


def main():
    cmd = sys.argv[1]
    if cmd == "pending":
        print(json.dumps(call("/worker/pending"), ensure_ascii=False, indent=2))
    elif cmd == "claim":
        print(json.dumps(call("/worker/claim", {"id": sys.argv[2]}), ensure_ascii=False))
    elif cmd == "complete":
        rid, path = sys.argv[2], sys.argv[3]
        mime = mimetypes.guess_type(path)[0] or "application/octet-stream"
        with open(path, "rb") as fh:
            payload = {"id": rid, "mime": mime, "data_base64": base64.b64encode(fh.read()).decode()}
        print(json.dumps(call("/worker/complete", payload)))
    elif cmd == "complete-multi":
        rid, manifest_path = sys.argv[2], sys.argv[3]
        with open(manifest_path, encoding="utf-8") as fh:
            manifest = json.load(fh)
        arquivos = []
        for item in manifest.get("arquivos") or []:
            caminho = item["caminho"]
            mime = item.get("mime") or mimetypes.guess_type(caminho)[0] or "application/octet-stream"
            with open(caminho, "rb") as fh:
                arquivos.append({
                    "nome": item["nome"], "mime": mime,
                    "data_base64": base64.b64encode(fh.read()).decode(),
                })
        payload = {"id": rid, "arquivos": arquivos, "resultado": manifest.get("resultado") or {}}
        print(json.dumps(call("/worker/complete-multi", payload), ensure_ascii=False))
    elif cmd == "fail":
        rid, motivo = sys.argv[2], sys.argv[3]
        bloqueado = "--bloqueado" in sys.argv[4:]
        print(json.dumps(call("/worker/fail", {"id": rid, "motivo": motivo, "bloqueado": bloqueado})))
    elif cmd == "import":
        with open(sys.argv[2], encoding="utf-8") as fh:
            data = json.load(fh)
        items = data.get("requests") or data.get("pending") or []
        print(json.dumps(call("/worker/import", {"requests": items})))
    elif cmd == "posts-pending":
        print(json.dumps(call("/worker/posts/pending"), ensure_ascii=False, indent=2))
    elif cmd == "post-update":
        rid, status = sys.argv[2], sys.argv[3]
        rest = sys.argv[4:]
        payload = {"id": rid, "status": status}
        motivo_parts = []
        i = 0
        while i < len(rest):
            if rest[i] == "--link" and i + 1 < len(rest):
                payload["link"] = rest[i + 1]
                i += 2
            elif rest[i] == "--resultado" and i + 1 < len(rest):
                payload["resultado"] = rest[i + 1]
                i += 2
            else:
                motivo_parts.append(rest[i])
                i += 1
        if motivo_parts:
            payload["motivo"] = " ".join(motivo_parts)
        print(json.dumps(call("/worker/posts/update", payload), ensure_ascii=False))
    else:
        sys.exit("uso: worker.py pending | claim <id> | complete <id> <arquivo> | complete-multi <id> <manifest.json> | fail <id> <motivo> [--bloqueado] | import <arquivo.json> | posts-pending | post-update <id> <status> [motivo] [--link URL] [--resultado TXT]")


if __name__ == "__main__":
    main()
