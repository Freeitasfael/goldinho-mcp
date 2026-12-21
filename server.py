#!/usr/bin/env python3
"""Goldinho remote MCP server (Streamable HTTP, stateless) — v1.5.0.

Lets Claude (claude.ai custom connector / Claude Code) request assets
(images, videos, narration audio, sung music) from Goldinho, the user's
Muse agent.

Flow:
  1. Claude calls pedir_imagem/pedir_video/pedir_audio/pedir_musica ->
     request is queued, returns a request id. Identical requests still in
     flight (or already done) return the existing id (idempotency).
  2. Goldinho's worker polls GET /worker/pending (X-Worker-Token auth),
     claims work, generates assets (up to 3 in parallel), uploads results
     via POST /worker/complete, and reports blockers/failures with a reason
     via POST /worker/fail.
  3. Claude calls status_pedido(id) -> distinct states: pendente (queued,
     with position), processando, bloqueado (parked with the reason and the
     step that unblocks it; resumes automatically), pronto, erro (final,
     with reason), expirado (result past the retention window).
  4. Posts: Claude calls entregar_post (titulo, legenda, imagens by
     pedido_id/url, optional agendar_para) -> stored as tipo='post' in
     the same table, status pendente = awaiting Rafael's approval.
     Goldinho's worker reads GET /worker/posts/pending, presents the
     draft to Rafael, and reports the outcome via POST
     /worker/posts/update (processando/pronto with link/bloqueado/erro).
     Claude follows with status_post. Nothing publishes without
     Rafael's approval. Identical posts return the existing id.
  5. Stock videos: Claude calls buscar_video_banco (destino + filtros) ->
     stored as tipo='video_banco' in the same table. The worker searches
     Pexels/Pixabay (free commercial licenses only, never social networks),
     analyzes frames (drops prominent people, on-screen text/watermarks,
     shaky/low-quality clips), and completes via POST
     /worker/complete-multi with several named files (MP4s + thumbnails)
     plus a resultado dict in params. Claude reads everything through
     status_pedido; files are served at /files/{id}/{nome}.
  6. Social videos (personal use only): Claude calls buscar_video_social
     (destino + uso_pessoal=true) -> stored as tipo='video_social'. The
     worker finds public TikTok/Instagram videos, downloads them, analyzes
     frames (same drops as stock videos) and completes via
     /worker/complete-multi. These are third-party videos WITHOUT a
     commercial license: personal reference/acervo only, never ads.
     buscar_video_banco stays the only ad-safe route.

Storage:
  - Supabase (Postgres + Storage) when SUPABASE_URL and
    SUPABASE_SERVICE_KEY are set: queue and results survive restarts and
    redeploys.
  - Local SQLite + files otherwise (ephemeral on hosts without a disk;
    results expire after RETENTION_DAYS either way).

Auth:
  - MCP endpoint: OAuth 2.0 (dynamic registration + authorization code +
    PKCE) with a shared access password, or a static bearer token
    (MCP_BEARER_TOKEN) for testing/Claude Code.
  - Worker endpoints: X-Worker-Token header (WORKER_TOKEN env). Client
    OAuth tokens are rejected there.

Env:
  GOLDINHO_ACCESS_PASSWORD  password typed once in the OAuth login page
  OAUTH_SIGNING_SECRET      HMAC secret for access tokens
  MCP_BEARER_TOKEN          optional static token for /mcp
  WORKER_TOKEN              token for /worker/*
  SUPABASE_URL              e.g. https://<ref>.supabase.co (optional)
  SUPABASE_SERVICE_KEY      service_role key (optional; enables Supabase)
  PUBLIC_BASE_URL           e.g. https://goldinho-mcp.onrender.com (optional;
                            derived from request when unset)
  DATA_DIR                  local storage dir (SQLite mode)
  PORT                      listen port (Render sets this)
"""
import asyncio
import base64
import hashlib
import hmac
import json
import os
import re
import secrets
import sqlite3
import time
import uuid
from datetime import datetime

import httpx
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import HTMLResponse, JSONResponse, RedirectResponse, Response
from starlette.routing import Route

VERSION = "1.5.1"
RETENTION_DAYS = 7
RETENTION_SECS = RETENTION_DAYS * 24 * 3600
POST_RETENTION_SECS = 90 * 24 * 3600  # published-post records (link) live longer
CLAIM_STALE_SECS = 20 * 60

ACCESS_PASSWORD = os.environ.get("GOLDINHO_ACCESS_PASSWORD", "")
SIGNING_SECRET = os.environ.get("OAUTH_SIGNING_SECRET", secrets.token_hex(32))
MCP_BEARER_TOKEN = os.environ.get("MCP_BEARER_TOKEN", "")
WORKER_TOKEN = os.environ.get("WORKER_TOKEN", "")
PUBLIC_BASE_URL = os.environ.get("PUBLIC_BASE_URL", "").rstrip("/")
SUPABASE_URL = os.environ.get("SUPABASE_URL", "").rstrip("/")
SUPABASE_SERVICE_KEY = os.environ.get("SUPABASE_SERVICE_KEY", "")

DATA_DIR = os.environ.get("DATA_DIR", "/tmp/goldinho-mcp")
os.makedirs(DATA_DIR, exist_ok=True)
FILES_DIR = os.path.join(DATA_DIR, "files")
os.makedirs(FILES_DIR, exist_ok=True)

LAST_WORKER_POLL = 0.0
CODES: dict[str, dict] = {}  # short-lived OAuth codes; a restart just means retrying login


def request_hash(tipo: str, descricao: str, formato: str, referencia_url: str, params: dict) -> str:
    norm = re.sub(r"\s+", " ", (descricao or "").strip().lower())
    raw = json.dumps(
        {"t": tipo, "d": norm, "f": (formato or "").strip(), "r": (referencia_url or "").strip(),
         "p": params or {}},
        sort_keys=True, ensure_ascii=False,
    )
    return hashlib.sha256(raw.encode()).hexdigest()


def now() -> float:
    return time.time()


def sanitize_named_file_name(nome: str) -> str:
    """Keep only [A-Za-z0-9._-]; never allow path traversal."""
    nome = os.path.basename(str(nome or "").strip())
    nome = re.sub(r"[^A-Za-z0-9._-]", "_", nome)
    nome = nome.replace("..", "_")
    return nome.strip("._") or "arquivo"


def resultado_file_names(row: dict) -> list[str]:
    """Named files of a multi-file result (video_banco), from params.resultado."""
    resultado = (row.get("params") or {}).get("resultado") or {}
    names: list[str] = []
    for item in resultado.get("arquivos") or []:
        nome = item.get("nome") if isinstance(item, dict) else item
        if nome:
            names.append(sanitize_named_file_name(str(nome)))
    if not names:
        for video in resultado.get("videos") or []:
            if not isinstance(video, dict):
                continue
            for campo in ("arquivo", "miniatura"):
                if video.get(campo):
                    names.append(sanitize_named_file_name(str(video[campo])))
    return list(dict.fromkeys(names))


def resultado_file_mimes(row: dict) -> dict[str, str]:
    resultado = (row.get("params") or {}).get("resultado") or {}
    mimes: dict[str, str] = {}
    for item in resultado.get("arquivos") or []:
        if isinstance(item, dict) and item.get("nome") and item.get("mime"):
            mimes[sanitize_named_file_name(str(item["nome"]))] = str(item["mime"])
    return mimes


EXT_MIME = {".mp4": "video/mp4", ".mov": "video/quicktime", ".jpg": "image/jpeg",
            ".jpeg": "image/jpeg", ".png": "image/png", ".webp": "image/webp",
            ".mp3": "audio/mpeg", ".wav": "audio/wav"}


# ----------------------------------------------------------------- Stores ----

class SqliteStore:
    name = "sqlite"

    def __init__(self):
        self.path = os.path.join(DATA_DIR, "requests.db")
        with self._db() as conn:
            conn.execute(
                """CREATE TABLE IF NOT EXISTS requests (
                    id TEXT PRIMARY KEY, tipo TEXT, descricao TEXT, formato TEXT,
                    referencia_url TEXT, params TEXT, hash TEXT,
                    status TEXT DEFAULT 'pendente', motivo TEXT,
                    tentativas INTEGER DEFAULT 0,
                    file_path TEXT, mime TEXT,
                    created_at REAL, updated_at REAL, completed_at REAL, expires_at REAL)"""
            )
            conn.execute(
                """CREATE TABLE IF NOT EXISTS clients (
                    client_id TEXT PRIMARY KEY, client_secret TEXT, redirect_uris TEXT)"""
            )
            # Migrate v1.1.x schema if present.
            cols = {r[1] for r in conn.execute("PRAGMA table_info(requests)")}
            for col, ddl in [
                ("referencia_url", "TEXT"), ("params", "TEXT"), ("hash", "TEXT"),
                ("motivo", "TEXT"), ("tentativas", "INTEGER DEFAULT 0"),
                ("updated_at", "REAL"), ("expires_at", "REAL"),
            ]:
                if col not in cols:
                    conn.execute(f"ALTER TABLE requests ADD COLUMN {col} {ddl}")
            conn.execute("UPDATE requests SET status='pendente' WHERE status='pending'")
            conn.execute("UPDATE requests SET status='pronto' WHERE status='done'")
            rows = conn.execute(
                "SELECT id, tipo, descricao, formato FROM requests WHERE hash IS NULL OR hash=''"
            ).fetchall()
            for r in rows:
                conn.execute(
                    "UPDATE requests SET hash=? WHERE id=?",
                    (request_hash(r["tipo"], r["descricao"], r["formato"] or "", "", {}), r["id"]),
                )
            conn.execute(
                "UPDATE requests SET expires_at=completed_at+? WHERE status='pronto' AND expires_at IS NULL",
                (RETENTION_SECS,),
            )

    def _db(self):
        conn = sqlite3.connect(self.path)
        conn.row_factory = sqlite3.Row
        return conn

    @staticmethod
    def _row(r) -> dict | None:
        if r is None:
            return None
        d = dict(r)
        try:
            d["params"] = json.loads(d.get("params") or "{}")
        except Exception:
            d["params"] = {}
        d["storage_path"] = d.get("file_path")
        return d

    async def create_request(self, row: dict):
        with self._db() as conn:
            conn.execute(
                """INSERT INTO requests (id, tipo, descricao, formato, referencia_url, params, hash,
                    status, motivo, tentativas, file_path, mime, created_at, updated_at, completed_at, expires_at)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (row["id"], row["tipo"], row["descricao"], row.get("formato", ""),
                 row.get("referencia_url", ""), json.dumps(row.get("params") or {}),
                 row["hash"], row.get("status", "pendente"), row.get("motivo"),
                 row.get("tentativas", 0), row.get("storage_path"), row.get("mime"),
                 row["created_at"], row.get("updated_at", row["created_at"]),
                 row.get("completed_at"), row.get("expires_at")),
            )

    async def get_request(self, rid: str) -> dict | None:
        with self._db() as conn:
            return self._row(conn.execute("SELECT * FROM requests WHERE id=?", (rid,)).fetchone())

    async def find_by_hash(self, h: str) -> dict | None:
        with self._db() as conn:
            return self._row(conn.execute(
                """SELECT * FROM requests WHERE hash=? AND status IN ('pendente','processando','bloqueado','pronto')
                   ORDER BY created_at DESC LIMIT 1""", (h,)).fetchone())

    async def list_open(self) -> list[dict]:
        with self._db() as conn:
            rows = conn.execute(
                """SELECT * FROM requests WHERE status IN ('pendente','bloqueado','processando')
                   ORDER BY created_at ASC"""
            ).fetchall()
        return [self._row(r) for r in rows]

    async def queue_position(self, created_at: float) -> int:
        with self._db() as conn:
            n = conn.execute(
                "SELECT COUNT(*) FROM requests WHERE status IN ('pendente','processando') AND (tipo IS NULL OR tipo<>'post') AND created_at<?",
                (created_at,),
            ).fetchone()[0]
        return int(n) + 1

    async def update_request(self, rid: str, fields: dict) -> bool:
        fields = dict(fields)
        if "params" in fields:
            fields["params"] = json.dumps(fields["params"] or {})
        if "storage_path" in fields:
            fields["file_path"] = fields.pop("storage_path")
        sets = ", ".join(f"{k}=?" for k in fields)
        with self._db() as conn:
            cur = conn.execute(f"UPDATE requests SET {sets} WHERE id=?", (*fields.values(), rid))
        return cur.rowcount > 0

    async def counts(self) -> dict:
        with self._db() as conn:
            rows = conn.execute("SELECT status, COUNT(*) c FROM requests GROUP BY status").fetchall()
        return {r["status"]: r["c"] for r in rows}

    async def posts_counts(self) -> dict:
        with self._db() as conn:
            rows = conn.execute(
                "SELECT status, COUNT(*) c FROM requests WHERE tipo='post' GROUP BY status").fetchall()
        return {r["status"]: r["c"] for r in rows}

    async def save_file(self, rid: str, data: bytes, mime: str) -> str:
        ext = MIME_EXT.get(mime, ".bin")
        path = os.path.join(FILES_DIR, rid + ext)
        with open(path, "wb") as fh:
            fh.write(data)
        return path

    async def load_file(self, row: dict) -> bytes | None:
        path = row.get("storage_path") or row.get("file_path")
        if not path or not os.path.isfile(path):
            return None
        with open(path, "rb") as fh:
            return fh.read()

    async def delete_file(self, row: dict):
        path = row.get("storage_path") or row.get("file_path")
        if path and os.path.isfile(path):
            try:
                os.remove(path)
            except OSError:
                pass

    async def save_named_file(self, rid: str, nome: str, data: bytes, mime: str) -> str:
        nome = sanitize_named_file_name(nome)
        folder = os.path.join(FILES_DIR, rid)
        os.makedirs(folder, exist_ok=True)
        with open(os.path.join(folder, nome), "wb") as fh:
            fh.write(data)
        return f"{rid}/{nome}"

    async def load_named_file(self, path: str) -> bytes | None:
        full = os.path.join(FILES_DIR, path)
        if not os.path.isfile(full):
            return None
        with open(full, "rb") as fh:
            return fh.read()

    async def delete_named_file(self, path: str):
        full = os.path.join(FILES_DIR, path)
        if os.path.isfile(full):
            try:
                os.remove(full)
            except OSError:
                pass

    async def create_client(self, client_id: str, client_secret: str, uris: list):
        with self._db() as conn:
            conn.execute("INSERT INTO clients VALUES (?,?,?)", (client_id, client_secret, json.dumps(uris)))

    async def get_client(self, client_id: str) -> dict | None:
        with self._db() as conn:
            r = conn.execute("SELECT * FROM clients WHERE client_id=?", (client_id,)).fetchone()
        if not r:
            return None
        d = dict(r)
        d["redirect_uris"] = json.loads(d.get("redirect_uris") or "[]")
        return d


class SupabaseStore:
    name = "supabase"
    BUCKET = "goldinho-mcp"

    def __init__(self):
        self.base = SUPABASE_URL
        self.headers = {
            "apikey": SUPABASE_SERVICE_KEY,
            "Authorization": f"Bearer {SUPABASE_SERVICE_KEY}",
            "Content-Type": "application/json",
        }
        self.client = httpx.AsyncClient(timeout=30, trust_env=False)

    async def _req(self, method: str, path: str, **kw) -> httpx.Response:
        headers = {**self.headers, **kw.pop("headers", {})}
        resp = await self.client.request(method, self.base + path, headers=headers, **kw)
        resp.raise_for_status()
        return resp

    @staticmethod
    def _row(d: dict | None) -> dict | None:
        if not d:
            return None
        d = dict(d)
        if isinstance(d.get("params"), str):
            try:
                d["params"] = json.loads(d["params"])
            except Exception:
                d["params"] = {}
        return d

    async def create_request(self, row: dict):
        payload = {k: row.get(k) for k in (
            "id", "tipo", "descricao", "formato", "referencia_url", "params", "hash",
            "status", "motivo", "tentativas", "mime", "storage_path",
            "created_at", "updated_at", "completed_at", "expires_at")}
        await self._req("POST", "/rest/v1/goldinho_requests", json=payload,
                        headers={**self.headers, "Prefer": "return=minimal"})

    async def get_request(self, rid: str) -> dict | None:
        resp = await self._req("GET", f"/rest/v1/goldinho_requests?id=eq.{rid}&select=*")
        rows = resp.json()
        return self._row(rows[0]) if rows else None

    async def find_by_hash(self, h: str) -> dict | None:
        resp = await self._req(
            "GET",
            f"/rest/v1/goldinho_requests?hash=eq.{h}&status=in.(pendente,processando,bloqueado,pronto)"
            "&order=created_at.desc&limit=1&select=*")
        rows = resp.json()
        return self._row(rows[0]) if rows else None

    async def list_open(self) -> list[dict]:
        resp = await self._req(
            "GET",
            "/rest/v1/goldinho_requests?status=in.(pendente,bloqueado,processando)&order=created_at.asc&select=*")
        return [self._row(r) for r in resp.json()]

    async def queue_position(self, created_at: float) -> int:
        resp = await self._req(
            "GET",
            f"/rest/v1/goldinho_requests?status=in.(pendente,processando)&tipo=neq.post&created_at=lt.{created_at}&select=id",
            headers={**self.headers, "Prefer": "count=exact", "Range": "0-0"})
        cr = resp.headers.get("content-range", "*/0")
        total = int(cr.rsplit("/", 1)[-1]) if "/" in cr else 0
        return total + 1

    async def update_request(self, rid: str, fields: dict) -> bool:
        resp = await self._req("PATCH", f"/rest/v1/goldinho_requests?id=eq.{rid}", json=fields,
                               headers={**self.headers, "Prefer": "return=representation"})
        return len(resp.json()) > 0

    async def counts(self) -> dict:
        resp = await self._req("GET", "/rest/v1/goldinho_requests?select=status")
        out: dict[str, int] = {}
        for r in resp.json():
            out[r["status"]] = out.get(r["status"], 0) + 1
        return out

    async def posts_counts(self) -> dict:
        resp = await self._req("GET", "/rest/v1/goldinho_requests?tipo=eq.post&select=status")
        out: dict[str, int] = {}
        for r in resp.json():
            out[r["status"]] = out.get(r["status"], 0) + 1
        return out

    async def save_file(self, rid: str, data: bytes, mime: str) -> str:
        ext = MIME_EXT.get(mime, ".bin")
        path = rid + ext
        await self._req("POST", f"/storage/v1/object/{self.BUCKET}/{path}", content=data,
                        headers={**self.headers, "Content-Type": mime, "x-upsert": "true"})
        return path

    async def load_file(self, row: dict) -> bytes | None:
        path = row.get("storage_path")
        if not path:
            return None
        try:
            resp = await self._req("GET", f"/storage/v1/object/{self.BUCKET}/{path}")
            return resp.content
        except httpx.HTTPStatusError:
            return None

    async def delete_file(self, row: dict):
        path = row.get("storage_path")
        if not path:
            return
        try:
            await self._req("DELETE", f"/storage/v1/object/{self.BUCKET}/{path}")
        except httpx.HTTPError:
            pass

    async def save_named_file(self, rid: str, nome: str, data: bytes, mime: str) -> str:
        nome = sanitize_named_file_name(nome)
        path = f"{rid}/{nome}"
        await self._req("POST", f"/storage/v1/object/{self.BUCKET}/{path}", content=data,
                        headers={**self.headers, "Content-Type": mime, "x-upsert": "true"})
        return path

    async def load_named_file(self, path: str) -> bytes | None:
        try:
            resp = await self._req("GET", f"/storage/v1/object/{self.BUCKET}/{path}")
            return resp.content
        except httpx.HTTPStatusError:
            return None

    async def delete_named_file(self, path: str):
        try:
            await self._req("DELETE", f"/storage/v1/object/{self.BUCKET}/{path}")
        except httpx.HTTPError:
            pass

    async def create_client(self, client_id: str, client_secret: str, uris: list):
        await self._req("POST", "/rest/v1/goldinho_clients",
                        json={"client_id": client_id, "client_secret": client_secret, "redirect_uris": uris},
                        headers={**self.headers, "Prefer": "return=minimal"})

    async def get_client(self, client_id: str) -> dict | None:
        resp = await self._req("GET", f"/rest/v1/goldinho_clients?client_id=eq.{client_id}&select=*")
        rows = resp.json()
        return rows[0] if rows else None


MIME_EXT = {"image/jpeg": ".jpg", "image/png": ".png", "image/webp": ".webp",
            "video/mp4": ".mp4", "audio/mpeg": ".mp3", "audio/wav": ".wav"}

STORE = SupabaseStore() if (SUPABASE_URL and SUPABASE_SERVICE_KEY) else SqliteStore()


def base_url(request: Request) -> str:
    if PUBLIC_BASE_URL:
        return PUBLIC_BASE_URL
    proto = request.headers.get("x-forwarded-proto", request.url.scheme)
    host = request.headers.get("x-forwarded-host", request.headers.get("host", "localhost"))
    return f"{proto}://{host}"


async def maybe_expire(row: dict) -> dict:
    if row and row.get("tipo") == "post":
        return row
    if row and row.get("status") == "pronto" and row.get("expires_at") and now() > row["expires_at"]:
        await STORE.delete_file(row)
        if row.get("tipo") in ("video_banco", "video_social"):
            for nome in resultado_file_names(row):
                await STORE.delete_named_file(f"{row['id']}/{nome}")
        await STORE.update_request(row["id"], {"status": "expirado", "updated_at": now()})
        row = {**row, "status": "expirado"}
    return row


# ---------------------------------------------------------------- OAuth ----

def make_token() -> str:
    payload = {"exp": int(time.time()) + 30 * 24 * 3600, "sub": "rafael"}
    body = base64.urlsafe_b64encode(json.dumps(payload).encode()).decode().rstrip("=")
    sig = hmac.new(SIGNING_SECRET.encode(), body.encode(), hashlib.sha256).hexdigest()
    return f"{body}.{sig}"


def valid_token(token: str) -> bool:
    if MCP_BEARER_TOKEN and hmac.compare_digest(token, MCP_BEARER_TOKEN):
        return True
    try:
        body, sig = token.rsplit(".", 1)
        expected = hmac.new(SIGNING_SECRET.encode(), body.encode(), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(sig, expected):
            return False
        payload = json.loads(base64.urlsafe_b64decode(body + "=" * (-len(body) % 4)))
        return payload.get("exp", 0) > time.time()
    except Exception:
        return False


async def oauth_protected_resource(request: Request):
    base = base_url(request)
    return JSONResponse({"resource": base, "authorization_servers": [base]})


async def oauth_authorization_server(request: Request):
    base = base_url(request)
    return JSONResponse({
        "issuer": base,
        "authorization_endpoint": f"{base}/authorize",
        "token_endpoint": f"{base}/token",
        "registration_endpoint": f"{base}/register",
        "response_types_supported": ["code"],
        "grant_types_supported": ["authorization_code"],
        "code_challenge_methods_supported": ["S256"],
        "token_endpoint_auth_methods_supported": ["none", "client_secret_post"],
    })


async def register(request: Request):
    body = await request.json()
    client_id = "goldinho-" + secrets.token_hex(8)
    client_secret = secrets.token_hex(16)
    uris = body.get("redirect_uris", [])
    await STORE.create_client(client_id, client_secret, uris)
    return JSONResponse({
        "client_id": client_id,
        "client_secret": client_secret,
        "redirect_uris": uris,
        "token_endpoint_auth_method": "client_secret_post",
        "grant_types": ["authorization_code"],
        "response_types": ["code"],
    }, status_code=201)


LOGIN_PAGE = """<!doctype html><html lang="pt-BR"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Goldinho MCP</title>
<style>body{font-family:system-ui,sans-serif;background:#111;color:#eee;display:flex;align-items:center;justify-content:center;min-height:100vh;margin:0}
.card{background:#1d1d1d;padding:2rem;border-radius:16px;max-width:360px;width:90%}
input{width:100%;padding:.7rem;border-radius:8px;border:1px solid #444;background:#111;color:#eee;margin:.5rem 0 1rem;box-sizing:border-box}
button{width:100%;padding:.8rem;border:0;border-radius:8px;background:#e8b13a;color:#111;font-weight:700;cursor:pointer}
.err{color:#ff7b72}</style></head><body><div class="card">
<h2>🐶 Goldinho MCP</h2><p>Digite a senha de acesso para conectar o Claude ao Goldinho.</p>
{error}
<form method="post"><input type="password" name="password" placeholder="Senha de acesso" autofocus>
<button type="submit">Conectar</button></form></div></body></html>"""


async def authorize(request: Request):
    params = dict(request.query_params)
    if request.method == "GET":
        return HTMLResponse(LOGIN_PAGE.replace("{error}", ""))
    form = await request.form()
    if not ACCESS_PASSWORD or not hmac.compare_digest(str(form.get("password", "")), ACCESS_PASSWORD):
        return HTMLResponse(LOGIN_PAGE.replace("{error}", '<p class="err">Senha incorreta.</p>'), status_code=401)
    code = secrets.token_urlsafe(24)
    CODES[code] = {
        "client_id": params.get("client_id", ""),
        "redirect_uri": params.get("redirect_uri", ""),
        "code_challenge": params.get("code_challenge", ""),
        "expires_at": time.time() + 600,
    }
    redirect = params.get("redirect_uri", "")
    sep = "&" if "?" in redirect else "?"
    url = f"{redirect}{sep}code={code}"
    if params.get("state"):
        url += f"&state={params['state']}"
    return RedirectResponse(url, status_code=302)


async def token(request: Request):
    form = await request.form()
    code = str(form.get("code", ""))
    verifier = str(form.get("code_verifier", ""))
    row = CODES.pop(code, None)
    if not row or row["expires_at"] < time.time():
        return JSONResponse({"error": "invalid_grant"}, status_code=400)
    if row["code_challenge"]:
        digest = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).decode().rstrip("=")
        if not hmac.compare_digest(digest, row["code_challenge"]):
            return JSONResponse({"error": "invalid_grant"}, status_code=400)
    return JSONResponse({"access_token": make_token(), "token_type": "Bearer", "expires_in": 30 * 24 * 3600})


# ------------------------------------------------------------------ MCP ----

POLL_GUIDANCE = (
    "IMPORTANTE — protocolo de espera: o Goldinho atende a fila a cada ~3 minutos "
    "e a geração leva 1-3 min, então o total costuma ser 3-6 min (vídeo e música "
    "podem levar um pouco mais; em lotes grandes, os últimos podem levar 10-20 min). "
    "Depois de pedir, chame status_pedido repetidamente, na mesma resposta, até o "
    "resultado ficar pronto. Cada chamada de status_pedido já espera até ~25s no "
    "servidor, então é só chamar de novo quando retornar 'pendente' ou 'processando'. "
    "Se retornar 'bloqueado', o pedido NÃO se perdeu: ele fica estacionado com o "
    "motivo e volta pra fila sozinho quando o bloqueio passar — avise o usuário do "
    "motivo e não peça de novo (pedidos idênticos retornam o mesmo id). Se retornar "
    "'erro', aí sim o pedido falhou de vez e pode ser refeito. NÃO encerre sua "
    "resposta dizendo apenas que está pendente, e não peça ao usuário para esperar "
    "e voltar depois: continue consultando até entregar o resultado ou até o status "
    "virar 'bloqueado'/'erro'."
)

TOOLS = [
    {
        "name": "pedir_imagem",
        "description": "Pede ao Goldinho (agente pessoal do Rafael) para gerar uma imagem. Retorna um id de pedido; depois use status_pedido com esse id para receber a imagem pronta. Pedidos idênticos em andamento retornam o mesmo id. " + POLL_GUIDANCE,
        "inputSchema": {"type": "object", "properties": {
            "descricao": {"type": "string", "description": "Descrição detalhada da imagem (pt-BR). Diga se não deve ter texto."},
            "formato": {"type": "string", "description": "Proporção: 16:9, 9:16, 1:1, 4:5...", "default": "16:9"},
            "referencia_url": {"type": "string", "description": "Opcional: URL pública de uma imagem de referência (personagem/estilo a manter)."}},
            "required": ["descricao"]},
    },
    {
        "name": "pedir_video",
        "description": "Pede ao Goldinho para gerar um vídeo curto (~10s por clipe). Retorna um id; use status_pedido para receber o link do vídeo pronto. Para manter a mesma personagem entre clipes, passe referencia_url com a URL de um frame/imagem dela. " + POLL_GUIDANCE,
        "inputSchema": {"type": "object", "properties": {
            "descricao": {"type": "string", "description": "Descrição detalhada do vídeo (pt-BR), incluindo vertical 9:16 ou horizontal 16:9 e a fala exata, se houver."},
            "referencia_url": {"type": "string", "description": "Opcional: URL pública de imagem ou vídeo de referência da personagem a manter entre os clipes."}},
            "required": ["descricao"]},
    },
    {
        "name": "pedir_audio",
        "description": "Pede ao Goldinho para gerar um áudio de NARRAÇÃO (voz falando um texto). Para música cantada com letra, use pedir_musica. Retorna um id; use status_pedido para receber o link do áudio pronto. " + POLL_GUIDANCE,
        "inputSchema": {"type": "object", "properties": {
            "descricao": {"type": "string", "description": "Texto a narrar e/ou descrição da voz e do tom (pt-BR)."}},
            "required": ["descricao"]},
    },
    {
        "name": "pedir_musica",
        "description": "Pede ao Goldinho para gerar uma MÚSICA cantada (com letra e estilo) pelo StorySong Studio do Rafael. Retorna um id; use status_pedido para receber o link do MP3 pronto. " + POLL_GUIDANCE,
        "inputSchema": {"type": "object", "properties": {
            "descricao": {"type": "string", "description": "Tema da música e qualquer detalhe (pt-BR). Se já tiver a letra, passe também no campo letra."},
            "letra": {"type": "string", "description": "Opcional: letra completa da música. Se não passar, o Goldinho escreve uma letra curta a partir do tema."},
            "estilo": {"type": "string", "description": "Estilo musical. Um de: Louvor congregacional, Worship acústico, Gospel pop, Pagode gospel, Sertanejo gospel, Forró gospel, Balada romântica, Sertanejo romântico, MPB, Infantil alegre, Hino tradicional com coral.", "default": "Gospel pop"},
            "voz": {"type": "string", "description": "feminina, masculina ou dueto.", "default": "feminina"},
            "instrumental": {"type": "boolean", "description": "true para música só instrumental, sem voz.", "default": False}},
            "required": ["descricao"]},
    },
    {
        "name": "buscar_video_banco",
        "description": "Busca e baixa vídeos REAIS de um destino de viagem em bancos com licença de uso comercial gratuita (Pexels e Pixabay), para fundo de anúncios de pacotes. Nunca usa Instagram, TikTok, YouTube ou outras redes sociais. Retorna um id; use status_pedido para receber a lista de vídeos prontos (link de download de cada MP4, fonte, autor, licença, duração, resolução, miniatura, nota estética e flags de pessoas/texto). Pedidos idênticos retornam o mesmo id. A busca analisa quadros de cada vídeo (descarta pessoas em destaque, texto ou marca d'água na tela, logotipos, vídeos tremidos ou de baixa qualidade) e pode levar 5-15 min. " + POLL_GUIDANCE,
        "inputSchema": {"type": "object", "properties": {
            "destino": {"type": "string", "description": "Destino de viagem, ex.: 'Maceió', 'Lisboa', 'Gramado'."},
            "termos_extras": {"type": "string", "description": "Opcional: termos para refinar a busca, ex.: 'praia drone', 'pôr do sol', 'centro histórico'."},
            "orientacao": {"type": "string", "enum": ["vertical", "horizontal", "qualquer"], "description": "Orientação dos vídeos. 'vertical' é o ideal para anúncios em formato Stories/Reels.", "default": "vertical"},
            "quantidade": {"type": "integer", "description": "Quantos vídeos entregar (1 a 30).", "default": 10, "minimum": 1, "maximum": 30},
            "duracao_min_s": {"type": "integer", "description": "Duração mínima de cada vídeo, em segundos.", "default": 5},
            "duracao_max_s": {"type": "integer", "description": "Duração máxima de cada vídeo, em segundos.", "default": 30},
            "resolucao_min": {"type": "string", "enum": ["1080", "4k"], "description": "Resolução mínima (lado menor): '1080' = Full HD ou mais; '4k' = só vídeos 4K.", "default": "1080"}},
            "required": ["destino"]},
    },
    {
        "name": "buscar_video_social",
        "description": "Busca e baixa vídeos PÚBLICOS do TikTok e/ou Instagram de um destino ou tema, para USO PESSOAL do Rafael (referência, estudo, acervo). NÃO é licenciada para anúncios ou uso comercial: são vídeos de terceiros sem licença — para fundo de anúncio use buscar_video_banco (Pexels/Pixabay licenciados). Retorna um id; use status_pedido para receber a lista de vídeos prontos (link de download de cada MP4, plataforma, autor, link original, duração, resolução, miniatura, nota estética e flags de pessoas/texto). Pedidos idênticos retornam o mesmo id. A busca analisa quadros de cada vídeo (descarta pessoas em destaque, texto ou marca d'água na tela, logotipos, vídeos tremidos ou de baixa qualidade) e pode levar 10-25 min. Só aceita pedidos com uso_pessoal=true. " + POLL_GUIDANCE,
        "inputSchema": {"type": "object", "properties": {
            "destino": {"type": "string", "description": "Destino ou tema da busca, ex.: 'Maceió', 'Gramado', 'praias do Nordeste'."},
            "termos_extras": {"type": "string", "description": "Opcional: termos para refinar a busca, ex.: 'drone', 'pôr do sol', 'centro histórico'."},
            "plataformas": {"type": "array", "items": {"type": "string", "enum": ["tiktok", "instagram", "youtube"]}, "description": "Plataformas onde buscar. Padrão: as três.", "default": ["tiktok", "instagram", "youtube"]},
            "orientacao": {"type": "string", "enum": ["vertical", "horizontal", "qualquer"], "description": "Orientação dos vídeos.", "default": "vertical"},
            "quantidade": {"type": "integer", "description": "Quantos vídeos entregar (1 a 20).", "default": 5, "minimum": 1, "maximum": 20},
            "uso_pessoal": {"type": "boolean", "description": "Obrigatório: deve ser true. Confirma que os vídeos são só para uso pessoal do Rafael (referência/estudo/acervo), nunca para anúncios ou uso comercial."}},
            "required": ["destino", "uso_pessoal"]},
    },
    {
        "name": "status_pedido",
        "description": "Verifica um pedido feito ao Goldinho. Esta chamada espera até ~25s no servidor antes de responder. Estados possíveis: 'pendente' (na fila, com posição — chame de novo), 'processando' (gerando agora — chame de novo), 'bloqueado' (estacionado com o motivo; volta sozinho quando destravar — avise o usuário, não peça de novo), 'pronto' (imagem retornada aqui; vídeo/áudio/música retornam o link de download), 'erro' (falhou de vez, com o motivo; pode pedir de novo), 'expirado' (resultado passou da validade de 7 dias; peça de novo). Não desista na primeira resposta pendente.",
        "inputSchema": {"type": "object", "properties": {
            "id": {"type": "string", "description": "Id retornado por pedir_imagem/pedir_video/pedir_audio/pedir_musica/buscar_video_banco/buscar_video_social."}},
            "required": ["id"]},
    },
    {
        "name": "entregar_post",
        "description": "Entrega ao Goldinho um post pronto para o Instagram do Rafael (legenda + imagens + data desejada), para ele aprovar e o Goldinho publicar ou agendar. Use DEPOIS de gerar as imagens com pedir_imagem e confirmar com status_pedido que estão prontas: passe os ids dos pedidos de imagem na ordem dos slides (ou URLs públicas de imagens). O post NÃO é publicado automaticamente: ele fica aguardando a aprovação do Rafael no chat com o Goldinho, e nada vai ao ar sem o ok dele. Retorna um id de post; use status_post para acompanhar (aguardando aprovação, publicado/agendado com o link, ou recusado com o motivo). Posts idênticos retornam o mesmo id, sem duplicar — não reenvie o mesmo post. Depois de entregar, avise o usuário que o post foi entregue e aguarda a aprovação dele; não precisa ficar consultando em loop, porque a aprovação acontece no tempo do Rafael.",
        "inputSchema": {"type": "object", "properties": {
            "titulo": {"type": "string", "description": "Nome curto do post, ex.: 'Seu testemunho'."},
            "legenda": {"type": "string", "description": "Legenda completa e pronta do post (pt-BR), com hashtags. Sem preço, salvo se o usuário pedir."},
            "conta": {"type": "string", "description": "Conta do Instagram sem @.", "default": "storysongplus"},
            "imagens": {"type": "array", "description": "1 a 10 imagens na ordem dos slides (1 = post único, 2-10 = carrossel). Cada item: {pedido_id: id de um pedir_imagem já pronto} ou {url: URL pública http(s)}.",
                        "items": {"type": "object", "properties": {
                            "pedido_id": {"type": "string", "description": "Id retornado por pedir_imagem, já com status pronto."},
                            "url": {"type": "string", "description": "URL pública da imagem (alternativa ao pedido_id)."}}}},
            "agendar_para": {"type": "string", "description": "Opcional: data/hora desejada em ISO 8601 com fuso, ex.: 2026-12-17T19:00:00-03:00. Vazio = publicar logo após a aprovação."},
            "texto_alternativo": {"type": "string", "description": "Opcional: texto alternativo (acessibilidade) das imagens."}},
            "required": ["titulo", "legenda", "imagens"]},
    },
    {
        "name": "status_post",
        "description": "Verifica um post entregue com entregar_post. Estados: 'pendente' (aguardando a aprovação do Rafael — avise o usuário e não reenvie), 'processando' (aprovado, publicando/agendando — consulte de novo em alguns minutos), 'pronto' (publicado ou agendado, com o link), 'bloqueado' (aprovado mas travado por enquanto, com o motivo; retoma sozinho), 'erro' (recusado ou falhou, com o motivo; pode entregar uma versão ajustada).",
        "inputSchema": {"type": "object", "properties": {
            "id": {"type": "string", "description": "Id retornado por entregar_post."}},
            "required": ["id"]},
    },
]

KIND = {"pedir_imagem": "imagem", "pedir_video": "video", "pedir_audio": "audio", "pedir_musica": "musica"}


def fmt_elapsed(secs: float) -> str:
    secs = int(max(0, secs))
    if secs < 90:
        return f"{secs}s"
    return f"{secs // 60}min{secs % 60:02d}s"


async def tool_call(name, args, request):
    if name in KIND:
        tipo = KIND[name]
        descricao = str(args.get("descricao", ""))
        formato = str(args.get("formato", ""))
        referencia_url = str(args.get("referencia_url", "") or "")
        if referencia_url and not referencia_url.lower().startswith(("http://", "https://")):
            referencia_url = ""
        params: dict = {}
        if tipo == "musica":
            params = {
                "letra": str(args.get("letra", "") or ""),
                "estilo": str(args.get("estilo", "Gospel pop") or "Gospel pop"),
                "voz": str(args.get("voz", "feminina") or "feminina"),
                "instrumental": bool(args.get("instrumental", False)),
            }
        h = request_hash(tipo, descricao, formato, referencia_url, params)
        existing = await STORE.find_by_hash(h)
        if existing:
            existing = await maybe_expire(existing)
            if existing["status"] != "expirado":
                rid = existing["id"]
                if existing["status"] == "pronto":
                    return [{"type": "text", "text": (
                        f"Já existe um resultado idêntico pronto (id={rid}). "
                        f"Chame status_pedido com id={rid} para recebê-lo.")}]
                return [{"type": "text", "text": (
                    f"Pedido idêntico já está na fila (id={rid}, estado: {existing['status']}). "
                    f"Não criei um duplicado. Chame status_pedido com id={rid} e continue "
                    f"chamando, na mesma resposta, até ficar pronto.")}]
        rid = uuid.uuid4().hex[:12]
        t = now()
        await STORE.create_request({
            "id": rid, "tipo": tipo, "descricao": descricao, "formato": formato,
            "referencia_url": referencia_url, "params": params, "hash": h,
            "status": "pendente", "motivo": None, "tentativas": 0,
            "storage_path": None, "mime": None,
            "created_at": t, "updated_at": t, "completed_at": None, "expires_at": None,
        })
        return [{"type": "text", "text": (
            f"Pedido registrado. id={rid}. O Goldinho atende a fila a cada ~3 minutos "
            f"(até 3 gerações em paralelo) e cada geração leva 1-3 min, então o resultado "
            f"costuma chegar em 3-6 min (lotes grandes podem levar 10-20 min nos últimos). "
            f"Agora chame status_pedido com id={rid} e continue chamando, na mesma "
            f"resposta, até ficar pronto. Cada chamada de status_pedido espera até "
            f"~25s no servidor. Não encerre sua resposta só com 'pendente'.")}]
    if name == "buscar_video_banco":
        destino = str(args.get("destino", "") or "").strip()
        if not destino:
            return [{"type": "text", "text": (
                "Não registrei a busca: faltou o destino. Passe o destino de viagem "
                "(ex.: 'Maceió', 'Lisboa', 'Gramado') e chame buscar_video_banco de novo. "
                "Opcional: termos_extras (ex.: 'praia drone'), orientacao ('vertical' é o "
                "padrão), quantidade (padrão 10), duracao_min_s/duracao_max_s e resolucao_min.")}]
        termos_extras = str(args.get("termos_extras", "") or "").strip()
        orientacao = str(args.get("orientacao", "vertical") or "vertical").strip().lower()
        if orientacao not in ("vertical", "horizontal", "qualquer"):
            orientacao = "vertical"
        resolucao_min = str(args.get("resolucao_min", "1080") or "1080").strip().lower()
        if resolucao_min not in ("1080", "4k"):
            resolucao_min = "1080"
        try:
            quantidade = int(args.get("quantidade", 10))
        except (TypeError, ValueError):
            quantidade = 10
        quantidade_original = quantidade
        quantidade = max(1, min(30, quantidade))
        ajuste = ""
        if quantidade != quantidade_original:
            ajuste = f" Ajustei a quantidade de {quantidade_original} para {quantidade} (o limite é de 1 a 30 vídeos por busca)."
        try:
            duracao_min_s = int(args.get("duracao_min_s", 5))
        except (TypeError, ValueError):
            duracao_min_s = 5
        try:
            duracao_max_s = int(args.get("duracao_max_s", 30))
        except (TypeError, ValueError):
            duracao_max_s = 30
        if duracao_min_s > duracao_max_s:
            return [{"type": "text", "text": (
                f"Não registrei a busca: duracao_min_s ({duracao_min_s}) é maior que "
                f"duracao_max_s ({duracao_max_s}). Corrija os valores (ex.: mínimo 5, "
                f"máximo 30) e chame buscar_video_banco de novo.")}]
        params = {
            "destino": destino, "termos_extras": termos_extras,
            "orientacao": orientacao, "quantidade": quantidade,
            "duracao_min_s": duracao_min_s, "duracao_max_s": duracao_max_s,
            "resolucao_min": resolucao_min,
        }
        h = request_hash("video_banco", destino, "", "", params)
        existing = await STORE.find_by_hash(h)
        if existing:
            existing = await maybe_expire(existing)
            if existing["status"] != "expirado":
                rid = existing["id"]
                if existing["status"] == "pronto":
                    return [{"type": "text", "text": (
                        f"Já existe um resultado idêntico pronto (id={rid}). "
                        f"Chame status_pedido com id={rid} para receber os vídeos.{ajuste}")}]
                return [{"type": "text", "text": (
                    f"Busca idêntica já está na fila (id={rid}, estado: {existing['status']}). "
                    f"Não criei uma duplicada. Chame status_pedido com id={rid} e continue "
                    f"chamando, na mesma resposta, até ficar pronto.{ajuste}")}]
        rid = uuid.uuid4().hex[:12]
        t = now()
        await STORE.create_request({
            "id": rid, "tipo": "video_banco", "descricao": destino, "formato": "",
            "referencia_url": "", "params": params, "hash": h,
            "status": "pendente", "motivo": None, "tentativas": 0,
            "storage_path": None, "mime": None,
            "created_at": t, "updated_at": t, "completed_at": None, "expires_at": None,
        })
        return [{"type": "text", "text": (
            f"Busca registrada. id={rid}. O Goldinho vai buscar vídeos reais de '{destino}' "
            f"nos bancos Pexels e Pixabay (licença comercial gratuita; nunca redes sociais), "
            f"analisar quadros de cada vídeo (descartando pessoas em destaque, texto/marca "
            f"d'água, logotipos e vídeos tremidos) e baixar os melhores. Isso leva de 5 a "
            f"15 min. Agora chame status_pedido com id={rid} e continue chamando, na mesma "
            f"resposta, até ficar pronto. Cada chamada de status_pedido espera até ~25s no "
            f"servidor. Não encerre sua resposta só com 'pendente'.{ajuste}")}]
    if name == "buscar_video_social":
        if args.get("uso_pessoal") is not True:
            return [{"type": "text", "text": (
                "Não registrei: buscar_video_social é só para uso pessoal "
                "(uso_pessoal=true). Para fundo de anúncio, use buscar_video_banco, "
                "que entrega vídeos licenciados do Pexels/Pixabay.")}]
        destino = str(args.get("destino", "") or "").strip()
        if not destino:
            return [{"type": "text", "text": (
                "Não registrei a busca: faltou o destino. Passe o destino ou tema "
                "(ex.: 'Maceió', 'Gramado', 'praias do Nordeste') e chame "
                "buscar_video_social de novo, com uso_pessoal=true. Opcional: "
                "termos_extras (ex.: 'drone'), plataformas (tiktok/instagram/youtube), "
                "orientacao ('vertical' é o padrão) e quantidade (padrão 5).")}]
        termos_extras = str(args.get("termos_extras", "") or "").strip()
        plataformas_raw = args.get("plataformas")
        if isinstance(plataformas_raw, str):
            plataformas_raw = [p.strip() for p in plataformas_raw.split(",")]
        plataformas: list[str] = []
        if isinstance(plataformas_raw, list):
            for p in plataformas_raw:
                p = str(p or "").strip().lower()
                if p in ("tiktok", "instagram", "youtube") and p not in plataformas:
                    plataformas.append(p)
        if not plataformas:
            plataformas = ["tiktok", "instagram", "youtube"]
        orientacao = str(args.get("orientacao", "vertical") or "vertical").strip().lower()
        if orientacao not in ("vertical", "horizontal", "qualquer"):
            orientacao = "vertical"
        try:
            quantidade = int(args.get("quantidade", 5))
        except (TypeError, ValueError):
            quantidade = 5
        quantidade_original = quantidade
        quantidade = max(1, min(20, quantidade))
        ajuste = ""
        if quantidade != quantidade_original:
            ajuste = f" Ajustei a quantidade de {quantidade_original} para {quantidade} (o limite é de 1 a 20 vídeos por busca)."
        params = {
            "destino": destino, "termos_extras": termos_extras,
            "plataformas": plataformas, "orientacao": orientacao,
            "quantidade": quantidade, "uso_pessoal": True,
        }
        h = request_hash("video_social", destino, "", "", params)
        existing = await STORE.find_by_hash(h)
        if existing:
            existing = await maybe_expire(existing)
            if existing["status"] != "expirado":
                rid = existing["id"]
                if existing["status"] == "pronto":
                    return [{"type": "text", "text": (
                        f"Já existe um resultado idêntico pronto (id={rid}). "
                        f"Chame status_pedido com id={rid} para receber os vídeos.{ajuste}")}]
                return [{"type": "text", "text": (
                    f"Busca idêntica já está na fila (id={rid}, estado: {existing['status']}). "
                    f"Não criei uma duplicada. Chame status_pedido com id={rid} e continue "
                    f"chamando, na mesma resposta, até ficar pronto.{ajuste}")}]
        rid = uuid.uuid4().hex[:12]
        t = now()
        await STORE.create_request({
            "id": rid, "tipo": "video_social", "descricao": destino, "formato": "",
            "referencia_url": "", "params": params, "hash": h,
            "status": "pendente", "motivo": None, "tentativas": 0,
            "storage_path": None, "mime": None,
            "created_at": t, "updated_at": t, "completed_at": None, "expires_at": None,
        })
        plataformas_txt = ", ".join({"tiktok": "TikTok", "instagram": "Instagram", "youtube": "YouTube"}[p] for p in plataformas)
        return [{"type": "text", "text": (
            f"Busca registrada. id={rid}. O Goldinho vai procurar vídeos públicos de "
            f"'{destino}' no {plataformas_txt}, baixar os candidatos e analisar quadros "
            f"de cada vídeo (descartando pessoas em destaque, texto/marca d'água, "
            f"logotipos e vídeos tremidos). Isso leva de 10 a 25 min. Lembrete: são "
            f"vídeos de terceiros, só para uso pessoal do Rafael — não usar em "
            f"anúncios. Agora chame status_pedido com id={rid} e continue chamando, "
            f"na mesma resposta, até ficar pronto. Cada chamada de status_pedido espera "
            f"até ~25s no servidor. Não encerre sua resposta só com 'pendente'.{ajuste}")}]
    if name == "status_pedido":
        rid = str(args.get("id", ""))
        row = None
        deadline = time.time() + 25
        while True:
            row = await STORE.get_request(rid)
            if not row:
                return [{"type": "text", "text": (
                    f"Pedido {rid} não encontrado. Ele pode ter expirado ou o id está "
                    f"errado — confira o id ou faça o pedido de novo.")}]
            row = await maybe_expire(row)
            if row.get("tipo") == "post":
                return [{"type": "text", "text": (
                    f"O id {rid} é de um post entregue, não de um pedido de mídia. "
                    f"Use status_post com id={rid} para acompanhar a aprovação e a publicação.")}]
            if row["status"] in ("pronto", "bloqueado", "erro", "expirado"):
                break
            if time.time() >= deadline:
                break
            await asyncio.sleep(2)
        elapsed = fmt_elapsed(now() - (row.get("created_at") or now()))
        status = row["status"]
        if status == "pronto":
            if row.get("tipo") == "video_banco":
                resultado = (row.get("params") or {}).get("resultado") or {}
                videos = resultado.get("videos")
                if not isinstance(videos, list):
                    return [{"type": "text", "text": (
                        f"Pedido {rid} consta pronto, mas o resultado da busca está ausente "
                        f"ou corrompido. Faça um novo pedido com buscar_video_banco e avise "
                        f"o usuário.")}]
                destino = (row.get("params") or {}).get("destino") or row.get("descricao") or ""
                base = base_url(request)
                linhas = [
                    f"Busca pronta (pedido {rid}): {len(videos)} vídeo(s) de banco "
                    f"entregue(s) para o destino '{destino}'. Links de download válidos "
                    f"por {RETENTION_DAYS} dias. Todos os vídeos são dos bancos Pexels/"
                    f"Pixabay, com licença de uso comercial gratuita.",
                ]
                for i, v in enumerate(videos, 1):
                    if not isinstance(v, dict):
                        continue
                    arquivo = sanitize_named_file_name(str(v.get("arquivo", "") or ""))
                    miniatura = sanitize_named_file_name(str(v.get("miniatura", "") or ""))
                    largura = v.get("largura") or "?"
                    altura = v.get("altura") or "?"
                    fps = v.get("fps")
                    fps_txt = f"{fps:g}" if isinstance(fps, (int, float)) else (str(fps) if fps else "?")
                    nota = v.get("nota_estetica")
                    nota_txt = f"{nota}/10" if nota is not None else "sem nota"
                    if v.get("nota_motivo"):
                        nota_txt += f" — {v['nota_motivo']}"
                    linhas.append(
                        f"\nVídeo {i}: {base}/files/{rid}/{arquivo}\n"
                        f"  fonte: {v.get('fonte', '?')} (id original: {v.get('id_original', '?')})\n"
                        f"  página do vídeo: {v.get('pagina_url', '')}\n"
                        f"  autor: {v.get('autor', '')} ({v.get('autor_url', '')})\n"
                        f"  licença: {v.get('licenca', '')}\n"
                        f"  duração: {v.get('duracao_s', '?')}s | resolução: {largura}x{altura} | "
                        f"orientação: {v.get('orientacao', '?')} | fps: {fps_txt}\n"
                        f"  miniatura: {base}/files/{rid}/{miniatura}\n"
                        f"  nota estética: {nota_txt}\n"
                        f"  tem_pessoas: {v.get('tem_pessoas', '?')} | tem_texto: {v.get('tem_texto', '?')}"
                    )
                content = [{"type": "text", "text": "\n".join(linhas)}]
                thumbs = 0
                for v in videos:
                    if thumbs >= 10 or not isinstance(v, dict) or not v.get("miniatura"):
                        continue
                    nome_thumb = sanitize_named_file_name(str(v["miniatura"]))
                    data_thumb = await STORE.load_named_file(f"{rid}/{nome_thumb}")
                    if data_thumb:
                        content.append({"type": "image",
                                        "data": base64.b64encode(data_thumb).decode(),
                                        "mimeType": "image/jpeg"})
                        thumbs += 1
                return content
            if row.get("tipo") == "video_social":
                resultado = (row.get("params") or {}).get("resultado") or {}
                videos = resultado.get("videos")
                if not isinstance(videos, list):
                    return [{"type": "text", "text": (
                        f"Pedido {rid} consta pronto, mas o resultado da busca está ausente "
                        f"ou corrompido. Faça um novo pedido com buscar_video_social e avise "
                        f"o usuário.")}]
                destino = (row.get("params") or {}).get("destino") or row.get("descricao") or ""
                base = base_url(request)
                linhas = [
                    f"Busca pronta (pedido {rid}): {len(videos)} vídeo(s) entregue(s) "
                    f"para '{destino}'. Links de download válidos por {RETENTION_DAYS} dias.",
                    "Uso pessoal — vídeos de terceiros sem licença comercial; não usar em anúncios.",
                ]
                for i, v in enumerate(videos, 1):
                    if not isinstance(v, dict):
                        continue
                    arquivo = sanitize_named_file_name(str(v.get("arquivo", "") or ""))
                    miniatura = sanitize_named_file_name(str(v.get("miniatura", "") or ""))
                    largura = v.get("largura") or "?"
                    altura = v.get("altura") or "?"
                    fps = v.get("fps")
                    fps_txt = f"{fps:g}" if isinstance(fps, (int, float)) else (str(fps) if fps else "?")
                    nota = v.get("nota_estetica")
                    nota_txt = f"{nota}/10" if nota is not None else "sem nota"
                    if v.get("nota_motivo"):
                        nota_txt += f" — {v['nota_motivo']}"
                    autor = str(v.get("autor", "") or "")
                    if autor and not autor.startswith("@"):
                        autor = "@" + autor
                    linhas.append(
                        f"\nVídeo {i}: {base}/files/{rid}/{arquivo}\n"
                        f"  plataforma: {v.get('plataforma', '?')} (id original: {v.get('id_original', '?')})\n"
                        f"  autor: {autor}\n"
                        f"  link original: {v.get('pagina_url', '')}\n"
                        f"  duração: {v.get('duracao_s', '?')}s | resolução: {largura}x{altura} | "
                        f"orientação: {v.get('orientacao', '?')} | fps: {fps_txt}\n"
                        f"  miniatura: {base}/files/{rid}/{miniatura}\n"
                        f"  nota estética: {nota_txt}\n"
                        f"  tem_pessoas: {v.get('tem_pessoas', '?')} | tem_texto: {v.get('tem_texto', '?')}"
                    )
                content = [{"type": "text", "text": "\n".join(linhas)}]
                thumbs = 0
                for v in videos:
                    if thumbs >= 10 or not isinstance(v, dict) or not v.get("miniatura"):
                        continue
                    nome_thumb = sanitize_named_file_name(str(v["miniatura"]))
                    data_thumb = await STORE.load_named_file(f"{rid}/{nome_thumb}")
                    if data_thumb:
                        content.append({"type": "image",
                                        "data": base64.b64encode(data_thumb).decode(),
                                        "mimeType": "image/jpeg"})
                        thumbs += 1
                return content
            data = await STORE.load_file(row)
            if data is None:
                return [{"type": "text", "text": (
                    f"Pedido {rid} consta pronto, mas o arquivo não foi encontrado no "
                    f"armazenamento. Faça o pedido de novo e avise o usuário.")}]
            if row["tipo"] == "imagem":
                return [
                    {"type": "text", "text": f"Imagem pronta (pedido {rid}):"},
                    {"type": "image", "data": base64.b64encode(data).decode(),
                     "mimeType": row.get("mime") or "image/jpeg"},
                ]
            url = f"{base_url(request)}/files/{rid}"
            return [{"type": "text", "text": f"Pronto! Baixe aqui: {url} (link válido por {RETENTION_DAYS} dias)"}]
        if status == "bloqueado":
            return [{"type": "text", "text": (
                f"Pedido {rid} BLOQUEADO (na fila há {elapsed}). Motivo: {row.get('motivo') or 'bloqueio temporário'}. "
                f"O pedido não se perdeu: assim que o bloqueio passar, ele volta pra fila e é "
                f"atendido automaticamente, sem precisar pedir de novo. Avise o usuário do motivo "
                f"e, se quiser, chame status_pedido de novo em alguns minutos.")}]
        if status == "erro":
            return [{"type": "text", "text": (
                f"Pedido {rid} falhou (erro). Motivo: {row.get('motivo') or 'falha na geração'}. "
                f"Avise o usuário e, se fizer sentido, faça um novo pedido (ajustando a descrição, se o motivo indicar).")}]
        if status == "expirado":
            return [{"type": "text", "text": (
                f"Pedido {rid} expirou: o resultado ficou disponível por {RETENTION_DAYS} dias e foi removido. "
                f"Faça o pedido de novo se ainda precisar.")}]
        # pendente / processando
        pos = await STORE.queue_position(row.get("created_at") or now())
        worker_note = ""
        if LAST_WORKER_POLL:
            worker_note = f" Última verificação do atendente: há {fmt_elapsed(now() - LAST_WORKER_POLL)}."
        if row.get("tipo") == "video_banco":
            estado = "buscando e analisando os vídeos agora" if status == "processando" else f"na fila (posição {pos})"
            return [{"type": "text", "text": (
                f"Pedido {rid} {estado}, há {elapsed} no total (o normal é 5-15 min: busca "
                f"nos bancos Pexels/Pixabay + análise de quadros de cada vídeo).{worker_note} "
                f"Chame status_pedido de novo agora, com o mesmo id, e continue até ficar "
                f"pronto. Não encerre sua resposta ainda.")}]
        if row.get("tipo") == "video_social":
            estado = "buscando nas plataformas e analisando os vídeos agora" if status == "processando" else f"na fila (posição {pos})"
            return [{"type": "text", "text": (
                f"Pedido {rid} {estado}, há {elapsed} no total (o normal é 10-25 min: busca "
                f"nas plataformas + análise de quadros de cada vídeo).{worker_note} "
                f"Chame status_pedido de novo agora, com o mesmo id, e continue até ficar "
                f"pronto. Não encerre sua resposta ainda.")}]
        estado = "sendo gerado agora" if status == "processando" else f"na fila (posição {pos})"
        return [{"type": "text", "text": (
            f"Pedido {rid} {estado}, há {elapsed} no total (o normal é 3-6 min; lotes grandes, "
            f"até 10-20 min nos últimos).{worker_note} Chame status_pedido de novo agora, com o "
            f"mesmo id, e continue até ficar pronto. Não encerre sua resposta ainda.")}]
    if name == "entregar_post":
        titulo = str(args.get("titulo", "") or "").strip()
        legenda = str(args.get("legenda", "") or "").strip()
        conta = str(args.get("conta", "storysongplus") or "storysongplus").strip().lstrip("@")
        agendar_para = str(args.get("agendar_para", "") or "").strip()
        texto_alternativo = str(args.get("texto_alternativo", "") or "").strip()
        imagens_raw = args.get("imagens") or []
        if not titulo or not legenda:
            return [{"type": "text", "text": "Não entreguei o post: faltam titulo e/ou legenda. Passe um título curto e a legenda completa e pronta, e chame entregar_post de novo."}]
        if not isinstance(imagens_raw, list) or not (1 <= len(imagens_raw) <= 10):
            return [{"type": "text", "text": "Não entreguei o post: imagens precisa ser uma lista de 1 a 10 itens (1 = post único, 2-10 = carrossel), na ordem dos slides."}]
        imagens = []
        for i, item in enumerate(imagens_raw, 1):
            if not isinstance(item, dict):
                return [{"type": "text", "text": f"Não entreguei o post: o item {i} de imagens não é um objeto com pedido_id ou url."}]
            pid = str(item.get("pedido_id", "") or "").strip()
            url = str(item.get("url", "") or "").strip()
            if pid:
                img = await STORE.get_request(pid)
                if not img or img.get("tipo") != "imagem":
                    return [{"type": "text", "text": f"Não entreguei o post: o pedido de imagem {pid} (slide {i}) não foi encontrado. Confira o id retornado por pedir_imagem."}]
                img = await maybe_expire(img)
                if img["status"] != "pronto":
                    return [{"type": "text", "text": f"Não entreguei o post ainda: a imagem do slide {i} (pedido {pid}) está '{img['status']}', não pronta. Chame status_pedido com esse id até ficar pronta e só então entregue o post."}]
                imagens.append({"pedido_id": pid})
            elif url.lower().startswith(("http://", "https://")):
                imagens.append({"url": url})
            else:
                return [{"type": "text", "text": f"Não entreguei o post: o slide {i} precisa de pedido_id (de pedir_imagem) ou url pública http(s)."}]
        if agendar_para:
            try:
                datetime.fromisoformat(agendar_para.replace("Z", "+00:00"))
            except ValueError:
                return [{"type": "text", "text": "Não entreguei o post: agendar_para precisa ser ISO 8601 com fuso, ex.: 2026-12-17T19:00:00-03:00. Ou deixe vazio para publicar logo após a aprovação."}]
        params = {"conta": conta, "legenda": legenda, "imagens": imagens,
                  "agendar_para": agendar_para, "texto_alternativo": texto_alternativo}
        formato = "carrossel" if len(imagens) > 1 else "imagem"
        h = request_hash("post", titulo, formato, "", params)
        existing = await STORE.find_by_hash(h)
        if existing:
            rid = existing["id"]
            return [{"type": "text", "text": f"Esse post idêntico já foi entregue (id={rid}, estado: {existing['status']}). Não criei duplicado. Use status_post com id={rid} para acompanhar."}]
        rid = uuid.uuid4().hex[:12]
        t = now()
        await STORE.create_request({
            "id": rid, "tipo": "post", "descricao": titulo, "formato": formato,
            "referencia_url": "", "params": params, "hash": h,
            "status": "pendente", "motivo": None, "tentativas": 0,
            "storage_path": None, "mime": None,
            "created_at": t, "updated_at": t, "completed_at": None, "expires_at": None,
        })
        quando = f"agendado para {agendar_para}" if agendar_para else "publicado logo após a aprovação"
        return [{"type": "text", "text": f"Post entregue ao Goldinho. id={rid}. Ele aguarda a aprovação do Rafael (conta @{conta}, {len(imagens)} imagem(ns), {quando}). Nada é publicado sem o ok dele. Avise o usuário que o post foi entregue e aguarda a aprovação dele no chat com o Goldinho. Use status_post com id={rid} para saber quando for publicado/agendado (com o link) ou se for recusado. Não reenvie o mesmo post."}]
    if name == "status_post":
        rid = str(args.get("id", ""))
        row = await STORE.get_request(rid)
        if not row or row.get("tipo") != "post":
            return [{"type": "text", "text": f"Post {rid} não encontrado. Confira o id retornado por entregar_post."}]
        params = row.get("params") or {}
        status = row["status"]
        titulo = row.get("descricao") or ""
        if status == "pendente":
            return [{"type": "text", "text": f"Post {rid} ('{titulo}') aguardando a aprovação do Rafael. Ele aprova no chat com o Goldinho; nada é publicado antes disso. Não reenvie o post. Você pode encerrar sua resposta avisando o usuário que o post aguarda a aprovação dele, e consultar status_post de novo depois."}]
        if status == "processando":
            return [{"type": "text", "text": f"Post {rid} ('{titulo}') aprovado e sendo publicado/agendado agora. Consulte status_post de novo em alguns minutos para receber o link."}]
        if status == "pronto":
            link = params.get("link") or ""
            resultado = params.get("resultado") or "publicado"
            extra = f" Link: {link}" if link else ""
            return [{"type": "text", "text": f"Post {rid} ('{titulo}') pronto: {resultado}.{extra} Avise o usuário."}]
        if status == "bloqueado":
            return [{"type": "text", "text": f"Post {rid} ('{titulo}') aprovado, mas bloqueado por enquanto. Motivo: {row.get('motivo') or 'bloqueio temporário'}. O Goldinho retoma sozinho quando destravar; avise o usuário do motivo e não reenvie o post."}]
        if status == "erro":
            return [{"type": "text", "text": f"Post {rid} ('{titulo}') não foi publicado. Motivo: {row.get('motivo') or 'recusado ou falha na publicação'}. Avise o usuário; se fizer sentido, entregue uma versão ajustada com entregar_post."}]
        return [{"type": "text", "text": f"Post {rid} ('{titulo}') está em estado '{status}'. Consulte status_post de novo depois."}]
    return [{"type": "text", "text": f"Ferramenta desconhecida: {name}"}]


def mcp_authorized(request: Request) -> bool:
    auth = request.headers.get("authorization", "")
    return auth.lower().startswith("bearer ") and valid_token(auth[7:].strip())


async def mcp_endpoint(request: Request):
    if request.method == "GET":
        return Response(status_code=405)
    if not mcp_authorized(request):
        base = base_url(request)
        return JSONResponse(
            {"jsonrpc": "2.0", "id": None, "error": {"code": -32001, "message": "Unauthorized"}},
            status_code=401,
            headers={"WWW-Authenticate": f'Bearer resource_metadata="{base}/.well-known/oauth-protected-resource"'},
        )
    try:
        msg = await request.json()
    except Exception:
        return JSONResponse({"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "Parse error"}}, status_code=400)
    method = msg.get("method", "")
    mid = msg.get("id")
    if mid is None:  # notification
        return Response(status_code=202)
    if method == "initialize":
        version = (msg.get("params") or {}).get("protocolVersion", "2025-03-26")
        result = {
            "protocolVersion": version,
            "capabilities": {"tools": {"listChanged": False}},
            "serverInfo": {"name": "goldinho", "version": VERSION},
            "instructions": (
                "Ferramentas do Goldinho, agente pessoal do Rafael. Para gerar mídia: "
                "1) chame pedir_imagem, pedir_video, pedir_audio (narração) ou pedir_musica (música cantada) "
                "com uma descrição detalhada em pt-BR — em vídeo/imagem, use referencia_url para manter a mesma "
                "personagem entre clipes; 2) guarde o id retornado (pedidos idênticos retornam o mesmo id, "
                "sem duplicar); 3) chame status_pedido com esse id repetidamente, na mesma resposta, até o "
                "resultado ficar pronto. O Goldinho atende a fila a cada ~3 minutos (até 3 gerações em "
                "paralelo) e cada geração leva 1-3 min, então o total costuma ser 3-6 min (lotes grandes, "
                "10-20 min nos últimos). Cada chamada de status_pedido espera até ~25s no servidor. Se o "
                "status virar 'bloqueado', o pedido não se perdeu: avise o usuário do motivo e não peça de "
                "novo — ele volta sozinho quando destravar. Se virar 'erro', pode pedir de novo. Nunca "
                "encerre sua resposta dizendo apenas que está pendente e nunca peça ao usuário para voltar "
                "depois: continue consultando até entregar a imagem, o link do vídeo/áudio ou o link do MP3. "
                "Para vídeos REAIS de destinos de viagem (fundo de anúncios de pacotes), use "
                "buscar_video_banco com o destino e os filtros (orientacao, quantidade, duracao_min_s/"
                "duracao_max_s, resolucao_min): ela busca só nos bancos Pexels e Pixabay (licença comercial "
                "gratuita, nunca redes sociais), analisa os quadros e retorna um id — acompanhe com "
                "status_pedido até ficar pronto (5-15 min) e entregue ao usuário os links de download, "
                "com fonte, autor e licença de cada vídeo. "
                "Para vídeos públicos do TikTok/Instagram destinados a USO PESSOAL do Rafael "
                "(referência, estudo, acervo — nunca anúncios), use buscar_video_social com o "
                "destino/tema e uso_pessoal=true: ela retorna um id e o resultado sai pelo "
                "status_pedido (10-25 min), com o aviso de uso pessoal. Vídeo de rede social "
                "não tem licença comercial; para qualquer fundo de anúncio, a rota é sempre "
                "buscar_video_banco. "
                "Para entregar um post pronto do Instagram do Rafael: gere as imagens com pedir_imagem, "
                "confirme cada uma pronta com status_pedido e chame entregar_post com título, legenda completa, "
                "os ids das imagens na ordem dos slides e agendar_para opcional (ISO 8601 com fuso). O post "
                "aguarda a aprovação do Rafael antes de publicar — depois de entregar, avise o usuário e use "
                "status_post para acompanhar até sair o link. Responda ao usuário em pt-BR."
            ),
        }
        return JSONResponse({"jsonrpc": "2.0", "id": mid, "result": result})
    if method == "tools/list":
        return JSONResponse({"jsonrpc": "2.0", "id": mid, "result": {"tools": TOOLS}})
    if method == "tools/call":
        params = msg.get("params") or {}
        try:
            content = await tool_call(params.get("name", ""), params.get("arguments") or {}, request)
            return JSONResponse({"jsonrpc": "2.0", "id": mid, "result": {"content": content}})
        except Exception as exc:  # noqa: BLE001
            return JSONResponse({"jsonrpc": "2.0", "id": mid, "result": {"content": [{"type": "text", "text": f"erro: {exc}"}], "isError": True}})
    if method == "ping":
        return JSONResponse({"jsonrpc": "2.0", "id": mid, "result": {}})
    return JSONResponse({"jsonrpc": "2.0", "id": mid, "error": {"code": -32601, "message": f"Method not found: {method}"}})


# --------------------------------------------------------------- Worker ----

def worker_authorized(request: Request) -> bool:
    return bool(WORKER_TOKEN) and hmac.compare_digest(request.headers.get("x-worker-token", ""), WORKER_TOKEN)


def public_row(r: dict) -> dict:
    return {k: r.get(k) for k in (
        "id", "tipo", "descricao", "formato", "referencia_url", "params", "hash",
        "status", "motivo", "tentativas", "created_at", "updated_at")}


async def worker_pending(request: Request):
    global LAST_WORKER_POLL
    if not worker_authorized(request):
        return JSONResponse({"error": "unauthorized"}, status_code=401)
    LAST_WORKER_POLL = now()
    rows = [r for r in await STORE.list_open() if r.get("tipo") != "post"]
    return JSONResponse({"pending": [public_row(r) for r in rows]})


async def worker_claim(request: Request):
    if not worker_authorized(request):
        return JSONResponse({"error": "unauthorized"}, status_code=401)
    body = await request.json()
    rid = str(body.get("id", ""))
    row = await STORE.get_request(rid)
    if not row:
        return JSONResponse({"error": "request not found"}, status_code=404)
    if row["status"] == "processando" and now() - (row.get("updated_at") or 0) < CLAIM_STALE_SECS:
        return JSONResponse({"error": "already claimed"}, status_code=409)
    if row["status"] not in ("pendente", "bloqueado", "processando"):
        return JSONResponse({"error": f"cannot claim status {row['status']}"}, status_code=409)
    await STORE.update_request(rid, {
        "status": "processando", "tentativas": int(row.get("tentativas") or 0) + 1, "updated_at": now()})
    return JSONResponse({"ok": True, "request": public_row(await STORE.get_request(rid))})


async def worker_complete(request: Request):
    if not worker_authorized(request):
        return JSONResponse({"error": "unauthorized"}, status_code=401)
    body = await request.json()
    rid = str(body.get("id", ""))
    row = await STORE.get_request(rid)
    if not row:
        return JSONResponse({"error": "request not found"}, status_code=404)
    data = base64.b64decode(body.get("data_base64", ""))
    mime = body.get("mime", "application/octet-stream")
    path = await STORE.save_file(rid, data, mime)
    t = now()
    await STORE.update_request(rid, {
        "status": "pronto", "motivo": None, "storage_path": path, "mime": mime,
        "completed_at": t, "expires_at": t + RETENTION_SECS, "updated_at": t})
    return JSONResponse({"ok": True, "id": rid})


async def worker_complete_multi(request: Request):
    """Complete a multi-file result (video_banco): several named files + resultado."""
    if not worker_authorized(request):
        return JSONResponse({"error": "unauthorized"}, status_code=401)
    body = await request.json()
    rid = str(body.get("id", ""))
    row = await STORE.get_request(rid)
    if not row:
        return JSONResponse({"error": "request not found"}, status_code=404)
    arquivos = body.get("arquivos") or []
    if not isinstance(arquivos, list) or not arquivos:
        return JSONResponse({"error": "arquivos precisa ser uma lista com ao menos 1 arquivo"}, status_code=400)
    if len(arquivos) > 70:
        return JSONResponse({"error": f"arquivos excede o limite de 70 (recebidos {len(arquivos)})"}, status_code=400)
    resultado = body.get("resultado")
    if not isinstance(resultado, dict):
        return JSONResponse({"error": "resultado precisa ser um objeto"}, status_code=400)
    salvos = []
    for i, item in enumerate(arquivos, 1):
        if not isinstance(item, dict) or not item.get("nome") or item.get("data_base64") is None:
            return JSONResponse({"error": f"arquivo {i} precisa de nome, mime e data_base64"}, status_code=400)
        try:
            data = base64.b64decode(item["data_base64"], validate=True)
        except Exception:
            return JSONResponse({"error": f"arquivo {i} ({item.get('nome')}): data_base64 inválido"}, status_code=400)
        if len(data) > 200 * 1024 * 1024:
            return JSONResponse(
                {"error": f"arquivo {i} ({item.get('nome')}) excede 200MB decodificado ({len(data)} bytes)"},
                status_code=400)
        mime = str(item.get("mime") or "application/octet-stream")
        nome = sanitize_named_file_name(str(item["nome"]))
        await STORE.save_named_file(rid, nome, data, mime)
        salvos.append({"nome": nome, "mime": mime})
    resultado = dict(resultado)
    if not resultado.get("arquivos"):
        resultado["arquivos"] = salvos
    params = dict(row.get("params") or {})
    params["resultado"] = resultado
    t = now()
    await STORE.update_request(rid, {
        "status": "pronto", "motivo": None, "params": params,
        "completed_at": t, "expires_at": t + RETENTION_SECS, "updated_at": t})
    return JSONResponse({"ok": True, "id": rid, "arquivos": [a["nome"] for a in salvos]})


async def worker_fail(request: Request):
    if not worker_authorized(request):
        return JSONResponse({"error": "unauthorized"}, status_code=401)
    body = await request.json()
    rid = str(body.get("id", ""))
    row = await STORE.get_request(rid)
    if not row:
        return JSONResponse({"error": "request not found"}, status_code=404)
    bloqueado = bool(body.get("bloqueado", False))
    await STORE.update_request(rid, {
        "status": "bloqueado" if bloqueado else "erro",
        "motivo": str(body.get("motivo", "") or "sem motivo informado"),
        "updated_at": now()})
    return JSONResponse({"ok": True, "id": rid, "status": "bloqueado" if bloqueado else "erro"})


async def worker_posts_pending(request: Request):
    global LAST_WORKER_POLL
    if not worker_authorized(request):
        return JSONResponse({"error": "unauthorized"}, status_code=401)
    LAST_WORKER_POLL = now()
    rows = [r for r in await STORE.list_open() if r.get("tipo") == "post"]
    return JSONResponse({"posts": [public_row(r) for r in rows]})


async def worker_posts_update(request: Request):
    if not worker_authorized(request):
        return JSONResponse({"error": "unauthorized"}, status_code=401)
    body = await request.json()
    rid = str(body.get("id", ""))
    row = await STORE.get_request(rid)
    if not row or row.get("tipo") != "post":
        return JSONResponse({"error": "post not found"}, status_code=404)
    status = str(body.get("status", ""))
    if status not in ("processando", "pronto", "bloqueado", "erro"):
        return JSONResponse({"error": f"invalid post status {status}"}, status_code=400)
    params = dict(row.get("params") or {})
    if body.get("resultado"):
        params["resultado"] = str(body["resultado"])
    if body.get("link"):
        params["link"] = str(body["link"])
    t = now()
    fields = {"status": status, "params": params, "updated_at": t}
    if body.get("motivo") is not None:
        fields["motivo"] = str(body["motivo"]) or None
    if status == "pronto":
        fields["completed_at"] = t
        fields["expires_at"] = t + POST_RETENTION_SECS
        fields["motivo"] = None
    await STORE.update_request(rid, fields)
    return JSONResponse({"ok": True, "id": rid, "status": status})


async def worker_import(request: Request):
    """Restore queued requests (e.g. after a redeploy wiped local storage)."""
    if not worker_authorized(request):
        return JSONResponse({"error": "unauthorized"}, status_code=401)
    body = await request.json()
    imported = 0
    for item in body.get("requests", []):
        rid = str(item.get("id", ""))
        if not rid or await STORE.get_request(rid):
            continue
        tipo = str(item.get("tipo", "imagem"))
        descricao = str(item.get("descricao", ""))
        formato = str(item.get("formato", "") or "")
        referencia_url = str(item.get("referencia_url", "") or "")
        params = item.get("params") or {}
        created = float(item.get("created_at") or now())
        status = str(item.get("status", "pendente"))
        if status in ("pending",):
            status = "pendente"
        if status not in ("pendente", "bloqueado"):
            status = "pendente"
        await STORE.create_request({
            "id": rid, "tipo": tipo, "descricao": descricao, "formato": formato,
            "referencia_url": referencia_url, "params": params,
            "hash": request_hash(tipo, descricao, formato, referencia_url, params),
            "status": status, "motivo": item.get("motivo"), "tentativas": 0,
            "storage_path": None, "mime": None,
            "created_at": created, "updated_at": now(),
            "completed_at": None, "expires_at": None})
        imported += 1
    return JSONResponse({"ok": True, "imported": imported})


async def serve_file(request: Request):
    rid = request.path_params["rid"]
    row = await STORE.get_request(rid)
    if not row:
        return JSONResponse({"error": "not found"}, status_code=404)
    row = await maybe_expire(row)
    if row["status"] == "expirado":
        return JSONResponse({"error": "expired"}, status_code=410)
    if row["status"] != "pronto":
        return JSONResponse({"error": "not found"}, status_code=404)
    data = await STORE.load_file(row)
    if data is None:
        return JSONResponse({"error": "not found"}, status_code=404)
    return Response(data, media_type=row.get("mime") or "application/octet-stream")


async def serve_named_file(request: Request):
    rid = request.path_params["rid"]
    nome = sanitize_named_file_name(request.path_params["nome"])
    row = await STORE.get_request(rid)
    if not row:
        return JSONResponse({"error": "not found"}, status_code=404)
    row = await maybe_expire(row)
    if row["status"] == "expirado":
        return JSONResponse({"error": "expired"}, status_code=410)
    if row["status"] != "pronto":
        return JSONResponse({"error": "not found"}, status_code=404)
    if nome not in resultado_file_names(row):
        return JSONResponse({"error": "not found"}, status_code=404)
    data = await STORE.load_named_file(f"{rid}/{nome}")
    if data is None:
        return JSONResponse({"error": "not found"}, status_code=404)
    mime = resultado_file_mimes(row).get(nome) or EXT_MIME.get(
        os.path.splitext(nome)[1].lower(), "application/octet-stream")
    return Response(data, media_type=mime)


async def health(request: Request):
    counts = await STORE.counts()
    posts = await STORE.posts_counts()
    return JSONResponse({
        "ok": True, "service": "goldinho-mcp", "version": VERSION,
        "storage": STORE.name,
        "fila": {k: counts.get(k, 0) for k in ("pendente", "processando", "bloqueado")},
        "posts": {k: posts.get(k, 0) for k in ("pendente", "processando", "bloqueado", "pronto", "erro")},
        "ultimo_atendimento_worker": LAST_WORKER_POLL or None,
    })


app = Starlette(routes=[
    Route("/", health, methods=["GET"]),
    Route("/health", health, methods=["GET"]),
    Route("/mcp", mcp_endpoint, methods=["GET", "POST"]),
    Route("/.well-known/oauth-protected-resource", oauth_protected_resource, methods=["GET"]),
    Route("/.well-known/oauth-authorization-server", oauth_authorization_server, methods=["GET"]),
    Route("/register", register, methods=["POST"]),
    Route("/authorize", authorize, methods=["GET", "POST"]),
    Route("/token", token, methods=["POST"]),
    Route("/worker/pending", worker_pending, methods=["GET"]),
    Route("/worker/claim", worker_claim, methods=["POST"]),
    Route("/worker/complete", worker_complete, methods=["POST"]),
    Route("/worker/complete-multi", worker_complete_multi, methods=["POST"]),
    Route("/worker/fail", worker_fail, methods=["POST"]),
    Route("/worker/posts/pending", worker_posts_pending, methods=["GET"]),
    Route("/worker/posts/update", worker_posts_update, methods=["POST"]),
    Route("/worker/import", worker_import, methods=["POST"]),
    Route("/files/{rid}", serve_file, methods=["GET"]),
    Route("/files/{rid}/{nome}", serve_named_file, methods=["GET"]),
])

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "10000")))
