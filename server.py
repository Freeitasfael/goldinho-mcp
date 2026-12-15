#!/usr/bin/env python3
"""Goldinho remote MCP server (Streamable HTTP, stateless).

Lets Claude (claude.ai custom connector / Claude Code) request assets
(images, videos, audio) from Goldinho, the user's Muse agent.

Flow:
  1. Claude calls pedir_imagem/pedir_video/pedir_audio -> request is queued,
     returns a request id.
  2. Goldinho's worker polls GET /worker/pending (X-Worker-Token auth),
     generates the asset, uploads it via POST /worker/complete.
  3. Claude calls status_pedido(id) -> when ready, images are returned as
     MCP image content; video/audio return a download URL on this server.

Auth:
  - MCP endpoint: OAuth 2.0 (dynamic registration + authorization code +
    PKCE) with a shared access password, or a static bearer token
    (MCP_BEARER_TOKEN) for testing/Claude Code.
  - Worker endpoints: X-Worker-Token header (WORKER_TOKEN env).

Env:
  GOLDINHO_ACCESS_PASSWORD  password typed once in the OAuth login page
  OAUTH_SIGNING_SECRET      HMAC secret for access tokens
  MCP_BEARER_TOKEN          optional static token for /mcp
  WORKER_TOKEN              token for /worker/*
  PUBLIC_BASE_URL           e.g. https://goldinho-mcp.onrender.com (optional;
                            derived from request when unset)
  PORT                      listen port (Render sets this)
"""
import asyncio
import base64
import hashlib
import hmac
import html
import json
import os
import secrets
import sqlite3
import time
import uuid

from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import HTMLResponse, JSONResponse, RedirectResponse, Response
from starlette.routing import Route

ACCESS_PASSWORD = os.environ.get("GOLDINHO_ACCESS_PASSWORD", "")
SIGNING_SECRET = os.environ.get("OAUTH_SIGNING_SECRET", secrets.token_hex(32))
MCP_BEARER_TOKEN = os.environ.get("MCP_BEARER_TOKEN", "")
WORKER_TOKEN = os.environ.get("WORKER_TOKEN", "")
PUBLIC_BASE_URL = os.environ.get("PUBLIC_BASE_URL", "").rstrip("/")

DATA_DIR = os.environ.get("DATA_DIR", "/tmp/goldinho-mcp")
os.makedirs(DATA_DIR, exist_ok=True)
DB_PATH = os.path.join(DATA_DIR, "requests.db")
FILES_DIR = os.path.join(DATA_DIR, "files")
os.makedirs(FILES_DIR, exist_ok=True)


def db():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


with db() as conn:
    conn.execute(
        """CREATE TABLE IF NOT EXISTS requests (
            id TEXT PRIMARY KEY, tipo TEXT, descricao TEXT, formato TEXT,
            status TEXT DEFAULT 'pending', file_path TEXT, mime TEXT,
            created_at REAL, completed_at REAL)"""
    )
    conn.execute(
        """CREATE TABLE IF NOT EXISTS clients (
            client_id TEXT PRIMARY KEY, client_secret TEXT, redirect_uris TEXT)"""
    )
    conn.execute(
        """CREATE TABLE IF NOT EXISTS codes (
            code TEXT PRIMARY KEY, client_id TEXT, redirect_uri TEXT,
            code_challenge TEXT, expires_at REAL)"""
    )


def base_url(request: Request) -> str:
    if PUBLIC_BASE_URL:
        return PUBLIC_BASE_URL
    proto = request.headers.get("x-forwarded-proto", request.url.scheme)
    host = request.headers.get("x-forwarded-host", request.headers.get("host", "localhost"))
    return f"{proto}://{host}"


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
    with db() as conn:
        conn.execute("INSERT INTO clients VALUES (?,?,?)", (client_id, client_secret, json.dumps(uris)))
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
    with db() as conn:
        conn.execute(
            "INSERT INTO codes VALUES (?,?,?,?,?)",
            (code, params.get("client_id", ""), params.get("redirect_uri", ""),
             params.get("code_challenge", ""), time.time() + 600),
        )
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
    with db() as conn:
        row = conn.execute("SELECT * FROM codes WHERE code=?", (code,)).fetchone()
        if row:
            conn.execute("DELETE FROM codes WHERE code=?", (code,))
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
    "e a geração leva 1-2 min, então o total costuma ser 3-6 min (vídeo pode levar "
    "um pouco mais). Depois de pedir, chame status_pedido repetidamente, na mesma "
    "resposta, até o resultado ficar pronto ou passarem ~10 minutos. Cada chamada "
    "de status_pedido já espera até ~25s no servidor, então é só chamar de novo "
    "quando retornar 'pendente'. NÃO encerre sua resposta dizendo apenas que está "
    "pendente, e não peça ao usuário para esperar e voltar depois: continue "
    "consultando até entregar o resultado."
)

TOOLS = [
    {
        "name": "pedir_imagem",
        "description": "Pede ao Goldinho (agente pessoal do Rafael) para gerar uma imagem. Retorna um id de pedido; depois use status_pedido com esse id para receber a imagem pronta. " + POLL_GUIDANCE,
        "inputSchema": {"type": "object", "properties": {
            "descricao": {"type": "string", "description": "Descrição detalhada da imagem (pt-BR). Diga se não deve ter texto."},
            "formato": {"type": "string", "description": "Proporção: 16:9, 9:16, 1:1, 4:5...", "default": "16:9"}},
            "required": ["descricao"]},
    },
    {
        "name": "pedir_video",
        "description": "Pede ao Goldinho para gerar um vídeo curto (~10s por clipe). Retorna um id; use status_pedido para receber o link do vídeo pronto. " + POLL_GUIDANCE,
        "inputSchema": {"type": "object", "properties": {
            "descricao": {"type": "string", "description": "Descrição detalhada do vídeo (pt-BR), incluindo vertical 9:16 ou horizontal 16:9."}},
            "required": ["descricao"]},
    },
    {
        "name": "pedir_audio",
        "description": "Pede ao Goldinho para gerar um áudio (narração/voz). Retorna um id; use status_pedido para receber o link do áudio pronto. " + POLL_GUIDANCE,
        "inputSchema": {"type": "object", "properties": {
            "descricao": {"type": "string", "description": "Texto a narrar e/ou descrição da voz e do tom (pt-BR)."}},
            "required": ["descricao"]},
    },
    {
        "name": "status_pedido",
        "description": "Verifica um pedido feito ao Goldinho. Esta chamada espera até ~25s no servidor antes de responder. Se a imagem estiver pronta, ela é retornada aqui. Vídeo/áudio retornam o link de download. Se retornar 'pendente', chame status_pedido de novo imediatamente e continue até ficar pronto ou passarem ~10 minutos desde o pedido. Não desista na primeira resposta pendente.",
        "inputSchema": {"type": "object", "properties": {
            "id": {"type": "string", "description": "Id retornado por pedir_imagem/pedir_video/pedir_audio."}},
            "required": ["id"]},
    },
]

KIND = {"pedir_imagem": "imagem", "pedir_video": "video", "pedir_audio": "audio"}


async def tool_call(name, args, request):
    if name in KIND:
        rid = uuid.uuid4().hex[:12]
        with db() as conn:
            conn.execute(
                "INSERT INTO requests (id, tipo, descricao, formato, created_at) VALUES (?,?,?,?,?)",
                (rid, KIND[name], args.get("descricao", ""), args.get("formato", ""), time.time()),
            )
        return [{"type": "text", "text": (
            f"Pedido registrado. id={rid}. O Goldinho atende a fila a cada ~3 minutos "
            f"e a geração leva 1-2 min, então o resultado costuma chegar em 3-6 min. "
            f"Agora chame status_pedido com id={rid} e continue chamando, na mesma "
            f"resposta, até ficar pronto. Cada chamada de status_pedido espera até "
            f"~25s no servidor. Não encerre sua resposta só com 'pendente'.")}]
    if name == "status_pedido":
        rid = args.get("id", "")
        row = None
        # Long-poll: espera até ~25s (checando a cada 2s) para o Claude não
        # precisar disparar dezenas de chamadas rápidas nem desistir cedo.
        deadline = time.time() + 25
        while True:
            with db() as conn:
                row = conn.execute("SELECT * FROM requests WHERE id=?", (rid,)).fetchone()
            if not row:
                return [{"type": "text", "text": f"Pedido {rid} não encontrado. Ele pode ter se perdido num reinício do servidor — faça o pedido de novo."}]
            if row["status"] == "done" and row["file_path"] and os.path.isfile(row["file_path"]):
                break
            if time.time() >= deadline:
                break
            await asyncio.sleep(2)
        if row["status"] != "done" or not row["file_path"] or not os.path.isfile(row["file_path"]):
            elapsed = int(time.time() - (row["created_at"] or time.time()))
            if elapsed > 600:
                return [{"type": "text", "text": (
                    f"Pedido {rid} pendente há {elapsed}s (mais de 10 min). "
                    f"Provavelmente o servidor reiniciou e o pedido se perdeu. "
                    f"Faça o pedido de novo e avise o usuário do que aconteceu.")}]
            return [{"type": "text", "text": (
                f"Pedido {rid} ainda pendente (há {elapsed}s; o normal é 3-6 min no total). "
                f"Chame status_pedido de novo agora, com o mesmo id, e continue até ficar pronto. "
                f"Não encerre sua resposta ainda.")}]
        if row["tipo"] == "imagem":
            with open(row["file_path"], "rb") as fh:
                data = base64.b64encode(fh.read()).decode()
            return [
                {"type": "text", "text": f"Imagem pronta (pedido {rid}):"},
                {"type": "image", "data": data, "mimeType": row["mime"] or "image/jpeg"},
            ]
        url = f"{base_url(request)}/files/{rid}"
        return [{"type": "text", "text": f"Pronto! Baixe aqui: {url}"}]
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
            "serverInfo": {"name": "goldinho", "version": "1.1.0"},
            "instructions": (
                "Ferramentas do Goldinho, agente pessoal do Rafael. Para gerar mídia: "
                "1) chame pedir_imagem, pedir_video ou pedir_audio com uma descrição detalhada em pt-BR; "
                "2) guarde o id retornado; 3) chame status_pedido com esse id repetidamente, na mesma "
                "resposta, até o resultado ficar pronto. O Goldinho atende a fila a cada ~3 minutos e a "
                "geração leva 1-2 min, então o total costuma ser 3-6 min. Cada chamada de status_pedido "
                "espera até ~25s no servidor. Nunca encerre sua resposta dizendo apenas que está pendente "
                "e nunca peça ao usuário para voltar depois: continue consultando até entregar a imagem, "
                "o link do vídeo ou o link do áudio, ou até passarem ~10 minutos (nesse caso, peça de novo). "
                "Responda ao usuário em pt-BR."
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


async def worker_pending(request: Request):
    if not worker_authorized(request):
        return JSONResponse({"error": "unauthorized"}, status_code=401)
    with db() as conn:
        rows = conn.execute("SELECT id, tipo, descricao, formato, created_at FROM requests WHERE status='pending' ORDER BY created_at").fetchall()
    return JSONResponse({"pending": [dict(r) for r in rows]})


async def worker_complete(request: Request):
    if not worker_authorized(request):
        return JSONResponse({"error": "unauthorized"}, status_code=401)
    body = await request.json()
    rid = body.get("id", "")
    data = base64.b64decode(body.get("data_base64", ""))
    mime = body.get("mime", "application/octet-stream")
    ext = {"image/jpeg": ".jpg", "image/png": ".png", "image/webp": ".webp",
           "video/mp4": ".mp4", "audio/mpeg": ".mp3", "audio/wav": ".wav"}.get(mime, ".bin")
    path = os.path.join(FILES_DIR, rid + ext)
    with open(path, "wb") as fh:
        fh.write(data)
    with db() as conn:
        cur = conn.execute(
            "UPDATE requests SET status='done', file_path=?, mime=?, completed_at=? WHERE id=?",
            (path, mime, time.time(), rid),
        )
    if cur.rowcount == 0:
        return JSONResponse({"error": "request not found"}, status_code=404)
    return JSONResponse({"ok": True, "id": rid})


async def serve_file(request: Request):
    rid = request.path_params["rid"]
    with db() as conn:
        row = conn.execute("SELECT * FROM requests WHERE id=?", (rid,)).fetchone()
    if not row or row["status"] != "done" or not row["file_path"] or not os.path.isfile(row["file_path"]):
        return JSONResponse({"error": "not found"}, status_code=404)
    with open(row["file_path"], "rb") as fh:
        return Response(fh.read(), media_type=row["mime"] or "application/octet-stream")


async def health(request: Request):
    return JSONResponse({"ok": True, "service": "goldinho-mcp", "version": "1.1.0"})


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
    Route("/worker/complete", worker_complete, methods=["POST"]),
    Route("/files/{rid}", serve_file, methods=["GET"]),
])

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "10000")))
