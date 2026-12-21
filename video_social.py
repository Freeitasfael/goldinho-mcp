#!/usr/bin/env python3
"""Busca vídeos públicos do TikTok/Instagram para USO PESSOAL do Rafael.

Uso do worker do Goldinho para atender pedidos buscar_video_social do MCP.
Estes são vídeos de terceiros SEM licença comercial: servem como
referência, estudo e acervo pessoal — nunca para anúncios (para isso,
buscar_video_banco, com Pexels/Pixabay licenciados).

Regras:
- Só conteúdo público, sem login: nunca contorna login, captcha ou
  paywall. Bloqueio das plataformas vira aviso no resumo.
- Nunca remove marca d'água nem edita vídeo para apagar texto: a análise
  de quadros do worker descarta vídeos com texto/marca/pessoas.
- Sem chaves/segredos: a descoberta é por páginas públicas e o download
  usa yt-dlp (~/workspace/tools/yt-dlp).

Uso:
  video_social.py buscar --destino "Maceió" [--termos "drone"]
      [--plataformas tiktok,instagram]
      [--orientacao vertical|horizontal|qualquer] [--quantidade 5]
      --saida <dir> --registro <arquivo.json>
  video_social.py registrar --registro <arquivo.json> --destino "Maceió"
      --ids "tiktok:123,instagram:ABC"

buscar descobre candidatos nas páginas públicas de busca/tag, baixa até
min(20, quantidade*3) com yt-dlp, extrai 3 quadros de cada um (folha de
contato + miniatura) e escreve <saida>/candidatos.json. A análise
estética dos quadros e a seleção final são do worker.
Códigos de saída: 5 = SEM_CANDIDATOS (nenhuma plataforma respondeu com
candidatos); 6 = DOWNLOADS_FALHARAM (candidatos existiam, nenhum baixou).
"""
import argparse
import glob
import json
import os
import re
import shutil
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from video_banco import (  # noqa: E402
    UA_NAVEGADOR, _orientacao_ok, carregar_registro, extrair_quadro,
    ffprobe_info, montar_consultas, montar_folha, normalizar_destino,
    registrar_ids, salvar_registro, sem_acentos, traduzir_termos,
)

DURACAO_MIN_S = 3
DURACAO_MAX_S = 240  # vídeos sociais costumam ser mais longos; a nota decide
MAX_DOWNLOADS = 20
TIMEOUT_DOWNLOAD_S = 600  # YouTube 4K demora; 120s cortava no meio do merge
YTDLP_DIR = os.path.expanduser("~/workspace/tools/yt-dlp")


# ----------------------------------------------------------- descoberta ----

def _desescapar(html: str) -> str:
    return (html.replace("\\u002F", "/").replace("\\u002f", "/")
            .replace("\\/", "/").replace("&amp;", "&"))


def extrair_urls_tiktok(html: str) -> list[dict]:
    """Extrai candidatos /@handle/video/<id> de HTML/JSON público do TikTok."""
    texto = _desescapar(html or "")
    vistos: set[str] = set()
    candidatos = []
    for handle, vid in re.findall(r"/@([\w.\-]+)/video/(\d+)", texto):
        if vid in vistos:
            continue
        vistos.add(vid)
        candidatos.append({
            "plataforma": "tiktok", "id_original": vid, "autor": handle,
            "pagina_url": f"https://www.tiktok.com/@{handle}/video/{vid}",
        })
    return candidatos


def extrair_urls_instagram(html: str) -> list[dict]:
    """Extrai candidatos /reel/<code>/ e /p/<code>/ de HTML público do Instagram."""
    texto = _desescapar(html or "")
    vistos: set[str] = set()
    candidatos = []
    for tipo, code in re.findall(r"/(reel|p)/([A-Za-z0-9_\-]{5,})", texto):
        if code in vistos:
            continue
        vistos.add(code)
        candidatos.append({
            "plataforma": "instagram", "id_original": code, "autor": "",
            "pagina_url": f"https://www.instagram.com/{tipo}/{code}/",
        })
    return candidatos


def montar_hashtags(destino: str, termos_extras: str = "") -> list[str]:
    def colar(texto: str) -> str:
        return re.sub(r"[^a-z0-9]", "", sem_acentos(texto or "").lower())

    base = colar(destino)
    tags = [base]
    termos = (termos_extras or "").strip()
    if termos:
        tags.append(colar(destino + " " + termos))
        tags.append(colar(destino + " " + traduzir_termos(termos)))
    tags.append(base + "beach")
    tags.append(base + "praia")
    vistos: set[str] = set()
    resultado = []
    for t in tags:
        if t and t not in vistos:
            vistos.add(t)
            resultado.append(t)
    return resultado


def montar_urls_descoberta(destino: str, termos_extras: str = "") -> dict:
    consultas = montar_consultas(destino, termos_extras)
    hashtags = montar_hashtags(destino, termos_extras)
    tiktok = [f"https://www.tiktok.com/search?q={urllib.parse.quote(q)}"
              for q in consultas[:4]]
    tiktok += [f"https://www.tiktok.com/tag/{h}" for h in hashtags[:3]]
    instagram = [f"https://www.instagram.com/explore/tags/{h}/" for h in hashtags[:4]]
    return {"tiktok": tiktok, "instagram": instagram, "consultas": consultas,
            "hashtags": hashtags}


class PlataformaBloqueada(Exception):
    pass


def buscar_html(url: str) -> str:
    """GET público com UA de navegador. Bloqueios viram PlataformaBloqueada."""
    req = urllib.request.Request(url, headers={
        "User-Agent": UA_NAVEGADOR,
        "Accept": "text/html,application/xhtml+xml",
        "Accept-Language": "pt-BR,pt;q=0.9,en;q=0.8",
    })
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            final = resp.geturl()
            corpo = resp.read().decode("utf-8", "ignore")
    except urllib.error.HTTPError as e:
        raise PlataformaBloqueada(f"HTTP {e.code}") from None
    except Exception as e:  # rede/timeout
        raise PlataformaBloqueada(f"falha de rede ({type(e).__name__})") from None
    if "/accounts/login" in final:
        raise PlataformaBloqueada("redirecionou para login")
    baixo = corpo[:200000].lower()
    if "captcha" in baixo and "verify" in baixo:
        raise PlataformaBloqueada("captcha")
    return corpo


def descobrir_youtube(consultas: list[str], limite: int = 30) -> tuple[list[dict], list[str]]:
    """Descoberta no YouTube via yt-dlp ytsearch (sem login)."""
    candidatos: list[dict] = []
    avisos: list[str] = []
    vistos: set[str] = set()
    cmd_base, env = comando_ytdlp()
    proxy = env.get("https_proxy") or env.get("HTTPS_PROXY") or env.get("http_proxy")
    for consulta in consultas[:2]:
        cmd = cmd_base + ["--flat-playlist", "--no-warnings", "-J",
                          "--socket-timeout", "30"]
        if proxy:
            cmd += ["--proxy", proxy]
        cmd.append(f"ytsearch15:{consulta}")
        try:
            proc = subprocess.run(cmd, capture_output=True, text=True,
                                  timeout=120, env=env)
            dados = json.loads(proc.stdout or "{}")
        except Exception as e:
            avisos.append(f"youtube: busca falhou ({type(e).__name__})")
            continue
        for entrada in dados.get("entries") or []:
            vid = entrada.get("id") or ""
            if not vid or vid in vistos:
                continue
            vistos.add(vid)
            candidatos.append({
                "plataforma": "youtube", "id_original": vid,
                "autor": entrada.get("channel") or entrada.get("uploader") or "",
                "pagina_url": f"https://www.youtube.com/watch?v={vid}",
                "titulo": (entrada.get("title") or "")[:160],
            })
            if len(candidatos) >= limite:
                return candidatos, avisos
    if not candidatos:
        avisos.append("youtube: nenhuma busca retornou candidatos")
    return candidatos, avisos


def descobrir(plataforma: str, urls: list[str], limite: int = 40) -> tuple[list[dict], list[str]]:
    extrair = extrair_urls_tiktok if plataforma == "tiktok" else extrair_urls_instagram
    candidatos: list[dict] = []
    vistos: set[str] = set()
    avisos: list[str] = []
    bloqueios = 0
    for url in urls:
        if len(candidatos) >= limite:
            break
        try:
            html = buscar_html(url)
        except PlataformaBloqueada as e:
            bloqueios += 1
            avisos.append(f"{plataforma}: {url} bloqueada ({e})")
            continue
        achados = extrair(html)
        if not achados:
            baixo = html[:400000].lower()
            if "captcha" in baixo or "challenge" in baixo or "/accounts/login" in baixo:
                bloqueios += 1
                avisos.append(f"{plataforma}: {url} sem conteúdo público "
                              f"(página de login/desafio)")
                continue
        for c in achados:
            if c["id_original"] not in vistos:
                vistos.add(c["id_original"])
                candidatos.append(c)
    if not candidatos and bloqueios:
        avisos.append(f"{plataforma}: nenhuma página pública respondeu com candidatos "
                      f"({bloqueios} bloqueio(s))")
    return candidatos[:limite], avisos


# -------------------------------------------------------------- download ----

def comando_ytdlp() -> tuple[list[str], dict]:
    exe = shutil.which("yt-dlp")
    if exe:
        return [exe], dict(os.environ)
    env = dict(os.environ)
    env["PYTHONPATH"] = YTDLP_DIR + os.pathsep + env.get("PYTHONPATH", "")
    return [sys.executable, "-m", "yt_dlp"], env


def baixar_video(url: str, base: str) -> tuple[str, dict]:
    """Baixa com yt-dlp (mp4 até 1080p de altura). Retorna (mp4, info)."""
    cmd, env = comando_ytdlp()
    cmd += [
        "--no-playlist", "--no-warnings", "--no-progress",
        "--socket-timeout", "60", "--retries", "3",
        "-f", "bv*[height<=1920][vcodec^=avc1]+ba/bv*[height<=1920]+ba/b[height<=1920]",
        "--merge-output-format", "mp4",
        "--write-info-json",
        "-o", base + ".%(ext)s",
        url,
    ]
    proxy = env.get("https_proxy") or env.get("HTTPS_PROXY") or env.get("http_proxy")
    if proxy:
        cmd[-1:-1] = ["--proxy", proxy]  # antes da URL (último item)
    proc = subprocess.run(cmd, capture_output=True, text=True,
                          timeout=TIMEOUT_DOWNLOAD_S, env=env)
    info = {}
    info_path = base + ".info.json"
    if os.path.isfile(info_path):
        try:
            with open(info_path, encoding="utf-8") as fh:
                info = json.load(fh)
        except (OSError, json.JSONDecodeError):
            info = {}
    arquivos = [f for f in glob.glob(base + ".*") if not f.endswith(".info.json")]
    if not arquivos:
        detalhe = (proc.stderr or proc.stdout or "").strip().splitlines()
        raise RuntimeError("yt-dlp não baixou: " + (detalhe[-1][:200] if detalhe else "sem detalhe"))
    baixado = arquivos[0]
    mp4 = base + ".mp4"
    if os.path.abspath(baixado) != os.path.abspath(mp4):
        subprocess.run(["ffmpeg", "-y", "-v", "error", "-i", baixado, "-c", "copy", mp4],
                       capture_output=True, text=True, timeout=180)
        if not os.path.isfile(mp4) or os.path.getsize(mp4) == 0:
            subprocess.run(["ffmpeg", "-y", "-v", "error", "-i", baixado,
                            "-c:v", "libx264", "-preset", "veryfast", "-crf", "23",
                            "-c:a", "aac", mp4],
                           capture_output=True, text=True, timeout=600, check=True)
        os.remove(baixado)
    return mp4, info


def processar_candidato(c: dict, pasta: str, *, orientacao: str) -> dict:
    base = f"{c['plataforma']}-{c['id_original']}"
    resultado = dict(c)
    try:
        mp4, info = baixar_video(c["pagina_url"], os.path.join(pasta, base))
    except Exception as e:  # download falhou: registra e segue
        resultado.update({"status": "erro_download", "erro": str(e)[:200]})
        return resultado
    resultado["mp4"] = mp4
    resultado["bytes"] = os.path.getsize(mp4)
    autor = (info.get("uploader") or info.get("channel") or
             info.get("uploader_id") or resultado.get("autor") or "")
    if autor:
        resultado["autor"] = str(autor).lstrip("@")
    if info.get("id"):
        resultado["id_original"] = str(info["id"])
    try:
        probe = ffprobe_info(mp4)
        for campo in ("largura", "altura", "fps", "duracao_s"):
            if probe.get(campo) is not None:
                resultado[campo] = probe[campo]
    except Exception as e:
        resultado.update({"status": "erro_ffprobe", "erro": str(e)[:200]})
        return resultado
    duracao = resultado.get("duracao_s")
    if duracao is not None and not (DURACAO_MIN_S <= float(duracao) <= DURACAO_MAX_S):
        resultado["status"] = "fora_da_duracao"
        return resultado
    if not _orientacao_ok(resultado, orientacao):
        resultado["status"] = "fora_da_orientacao"
        return resultado
    try:
        dur = float(duracao or 10)
        quadros = []
        for rotulo, fracao in (("a", 0.10), ("b", 0.50), ("c", 0.90)):
            quadro = os.path.join(pasta, f"{base}-q{rotulo}.jpg")
            extrair_quadro(mp4, max(0.0, dur * fracao), 480, quadro)
            quadros.append(quadro)
        folha = os.path.join(pasta, base + ".jpg")
        montar_folha(quadros, folha)
        thumb = os.path.join(pasta, base + "-thumb.jpg")
        extrair_quadro(mp4, max(0.0, dur * 0.50), 720, thumb)
        resultado.update({"folha": folha, "thumb": thumb, "status": "ok"})
    except Exception as e:
        resultado.update({"status": "erro_quadros", "erro": str(e)[:200]})
    return resultado


# ------------------------------------------------------------- comandos ----

def cmd_buscar(args) -> int:
    plataformas = [p.strip().lower() for p in (args.plataformas or "").split(",")
                   if p.strip().lower() in ("tiktok", "instagram", "youtube")]
    if not plataformas:
        plataformas = ["tiktok", "instagram", "youtube"]
    urls = montar_urls_descoberta(args.destino, args.termos)
    registro = carregar_registro(args.registro)
    ja_baixados = set(registro.get(normalizar_destino(args.destino), []))

    descobertos: list[dict] = []
    avisos: list[str] = []
    por_plataforma = {}
    for plataforma in plataformas:
        if plataforma == "youtube":
            achados, avisos_p = descobrir_youtube(urls["consultas"])
        else:
            achados, avisos_p = descobrir(plataforma, urls[plataforma])
        por_plataforma[plataforma] = len(achados)
        avisos.extend(avisos_p)
        descobertos.extend(achados)

    if not descobertos:
        print("SEM_CANDIDATOS: nenhuma plataforma respondeu com candidatos públicos.",
              file=sys.stderr)
        print(json.dumps({"erro": "SEM_CANDIDATOS", "destino": args.destino,
                          "por_plataforma": por_plataforma, "avisos": avisos},
                         ensure_ascii=False))
        return 5

    novos = [c for c in descobertos
             if f"{c['plataforma']}:{c['id_original']}" not in ja_baixados]
    if len(novos) < len(descobertos):
        avisos.append(f"{len(descobertos) - len(novos)} candidato(s) já baixado(s) "
                      f"para este destino (registro de dedupe)")
    limite = min(MAX_DOWNLOADS, max(1, args.quantidade * 3))
    selecionados = novos[:limite]

    pasta = os.path.join(args.saida, "candidatos")
    os.makedirs(pasta, exist_ok=True)
    processados = [processar_candidato(c, pasta, orientacao=args.orientacao)
                   for c in selecionados]

    saida_json = os.path.join(args.saida, "candidatos.json")
    with open(saida_json, "w", encoding="utf-8") as fh:
        json.dump({
            "destino": args.destino, "termos_extras": args.termos,
            "plataformas": plataformas, "orientacao": args.orientacao,
            "quantidade": args.quantidade, "uso_pessoal": True,
            "consultas": urls["consultas"], "hashtags": urls["hashtags"],
            "candidatos": processados,
        }, fh, ensure_ascii=False, indent=2)

    baixados = sum(1 for c in processados if c.get("mp4"))
    resumo = {
        "destino": args.destino, "por_plataforma": por_plataforma,
        "candidatos_descobertos": len(descobertos),
        "candidatos_novos": len(novos), "candidatos_baixados": baixados,
        "candidatos_ok": sum(1 for c in processados if c.get("status") == "ok"),
        "arquivo_candidatos": saida_json, "avisos": avisos,
    }
    if baixados == 0:
        print("DOWNLOADS_FALHARAM: candidatos existiam, mas nenhum download concluiu.",
              file=sys.stderr)
        print(json.dumps({"erro": "DOWNLOADS_FALHARAM", **resumo}, ensure_ascii=False))
        return 6
    print(json.dumps(resumo, ensure_ascii=False))
    return 0


def _candidato_de_url(url: str, plataforma_hint: str = "", autor_hint: str = "") -> dict | None:
    url = url.strip()
    if not url.lower().startswith(("http://", "https://")):
        return None
    plataforma = plataforma_hint.strip().lower()
    if plataforma not in ("tiktok", "instagram", "youtube"):
        plataforma = "tiktok" if "tiktok.com" in url else (
            "instagram" if "instagram.com" in url else (
                "youtube" if ("youtube.com" in url or "youtu.be" in url) else ""))
    if not plataforma:
        return None
    if plataforma == "tiktok":
        m = re.search(r"/video/(\d+)", url)
    elif plataforma == "instagram":
        m = re.search(r"/(?:reel|p|tv)/([A-Za-z0-9_-]+)", url)
    else:
        m = re.search(r"(?:[?&]v=|/shorts/|youtu\.be/)([A-Za-z0-9_-]{6,})", url)
    autor = autor_hint.strip().lstrip("@")
    if plataforma == "tiktok" and not autor:
        ma = re.search(r"tiktok\.com/@([^/?#]+)", url)
        autor = ma.group(1) if ma else ""
    return {
        "plataforma": plataforma,
        "id_original": m.group(1) if m else re.sub(r"[^A-Za-z0-9]+", "-", url)[-40:],
        "pagina_url": url, "autor": autor,
    }


def cmd_baixar(args) -> int:
    """Baixa URLs diretas já descobertas (ex.: pelo navegador do worker)."""
    registro = carregar_registro(args.registro)
    ja_baixados = set(registro.get(normalizar_destino(args.destino), []))
    candidatos: list[dict] = []
    avisos: list[str] = []
    with open(args.urls, encoding="utf-8") as fh:
        for linha in fh:
            linha = linha.strip()
            if not linha or linha.startswith("#"):
                continue
            partes = [p.strip() for p in linha.split("|")]
            url = partes[0]
            hint_p = partes[1] if len(partes) > 1 else ""
            hint_a = partes[2] if len(partes) > 2 else ""
            c = _candidato_de_url(url, hint_p, hint_a)
            if c:
                candidatos.append(c)
            else:
                avisos.append(f"URL ignorada (fora de tiktok/instagram): {url[:80]}")
    if not candidatos:
        print("SEM_CANDIDATOS: nenhuma URL válida no arquivo.", file=sys.stderr)
        print(json.dumps({"erro": "SEM_CANDIDATOS", "destino": args.destino,
                          "avisos": avisos}, ensure_ascii=False))
        return 5
    novos = [c for c in candidatos
             if f"{c['plataforma']}:{c['id_original']}" not in ja_baixados]
    if len(novos) < len(candidatos):
        avisos.append(f"{len(candidatos) - len(novos)} URL(s) já baixada(s) "
                      f"para este destino (registro de dedupe)")
    limite = min(MAX_DOWNLOADS, max(1, args.quantidade * 3))
    selecionados = novos[:limite]
    pasta = os.path.join(args.saida, "candidatos")
    os.makedirs(pasta, exist_ok=True)
    processados = [processar_candidato(c, pasta, orientacao=args.orientacao)
                   for c in selecionados]
    saida_json = os.path.join(args.saida, "candidatos.json")
    with open(saida_json, "w", encoding="utf-8") as fh:
        json.dump({
            "destino": args.destino, "termos_extras": args.termos,
            "plataformas": sorted({c["plataforma"] for c in candidatos}),
            "orientacao": args.orientacao, "quantidade": args.quantidade,
            "uso_pessoal": True, "origem": "urls_diretas",
            "candidatos": processados,
        }, fh, ensure_ascii=False, indent=2)
    baixados = sum(1 for c in processados if c.get("mp4"))
    resumo = {
        "destino": args.destino, "urls_recebidas": len(candidatos),
        "candidatos_novos": len(novos), "candidatos_baixados": baixados,
        "candidatos_ok": sum(1 for c in processados if c.get("status") == "ok"),
        "arquivo_candidatos": saida_json, "avisos": avisos,
    }
    if baixados == 0:
        print("DOWNLOADS_FALHARAM: URLs existiam, mas nenhum download concluiu.",
              file=sys.stderr)
        print(json.dumps({"erro": "DOWNLOADS_FALHARAM", **resumo}, ensure_ascii=False))
        return 6
    print(json.dumps(resumo, ensure_ascii=False))
    return 0


def cmd_registrar(args) -> int:
    registro = carregar_registro(args.registro)
    ids = [i.strip() for i in (args.ids or "").split(",") if i.strip()]
    registrar_ids(registro, args.destino, ids)
    salvar_registro(args.registro, registro)
    chave = normalizar_destino(args.destino)
    print(json.dumps({"destino": chave, "registrados": registro.get(chave, [])},
                     ensure_ascii=False))
    return 0


def main():
    p = argparse.ArgumentParser(description="Busca vídeos públicos do TikTok/Instagram (uso pessoal)")
    sub = p.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("buscar")
    b.add_argument("--destino", required=True)
    b.add_argument("--termos", default="")
    b.add_argument("--plataformas", default="tiktok,instagram")
    b.add_argument("--orientacao", default="vertical",
                   choices=["vertical", "horizontal", "qualquer"])
    b.add_argument("--quantidade", type=int, default=5)
    b.add_argument("--saida", required=True)
    b.add_argument("--registro", required=True)
    bx = sub.add_parser("baixar")
    bx.add_argument("--urls", required=True,
                    help="arquivo com uma URL por linha (url ou url|plataforma|autor)")
    bx.add_argument("--destino", required=True)
    bx.add_argument("--termos", default="")
    bx.add_argument("--orientacao", default="vertical",
                    choices=["vertical", "horizontal", "qualquer"])
    bx.add_argument("--quantidade", type=int, default=5)
    bx.add_argument("--saida", required=True)
    bx.add_argument("--registro", required=True)
    r = sub.add_parser("registrar")
    r.add_argument("--registro", required=True)
    r.add_argument("--destino", required=True)
    r.add_argument("--ids", required=True)
    args = p.parse_args()
    if args.cmd == "buscar":
        return cmd_buscar(args)
    if args.cmd == "baixar":
        return cmd_baixar(args)
    return cmd_registrar(args)


if __name__ == "__main__":
    sys.exit(main())
