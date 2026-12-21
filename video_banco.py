#!/usr/bin/env python3
"""Busca vídeos reais de destinos em bancos gratuitos (Pexels e Pixabay).

Uso do worker do Goldinho para atender pedidos buscar_video_banco do MCP.
Só usa bancos com licença de uso comercial gratuita — nunca redes sociais.

Auth: credenciais registradas "custom.pexels" (header Authorization com a
chave crua) e "custom.pixabay" (query param key), injetadas pelo cofre via
surrogate — os valores nunca passam por este script, por arquivos ou por
logs. Sem credencial registrada, sai com código 3 (CREDENCIAL_AUSENTE).
HTTP 429 das APIs sai com código 4.

Uso:
  video_banco.py buscar --destino "Maceió" [--termos "praia drone"]
      [--orientacao vertical|horizontal|qualquer] [--quantidade 10]
      [--duracao-min 5] [--duracao-max 30] [--resolucao-min 1080|4k]
      --saida <dir> --registro <arquivo.json>
  video_banco.py registrar --registro <arquivo.json> --destino "Maceió"
      --ids "pexels:123,pixabay:456"

buscar baixa os candidatos para <saida>/candidatos/, extrai 3 quadros de
cada um (folha de contato + miniatura) e escreve <saida>/candidatos.json.
A análise estética dos quadros e a seleção final são do worker.
"""
import argparse
import json
import os
import re
import subprocess
import sys
import unicodedata
import urllib.error
import urllib.parse
import urllib.request

sys.path.insert(0, "/opt/muse/skills/custom-connector-setup/bin")
from dynamic_credentials import DynamicCredentialError, add_surrogate_to_request

PEXELS_SEARCH = "https://api.pexels.com/videos/search"
PIXABAY_SEARCH = "https://pixabay.com/api/videos/"
LICENCA_PEXELS = "Pexels License – uso comercial livre, sem atribuição obrigatória"
LICENCA_PIXABAY = "Pixabay Content License – uso comercial livre, sem atribuição obrigatória"
UA_NAVEGADOR = ("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
                "(KHTML, like Gecko) Chrome/126.0 Safari/537.36")
MAX_CANDIDATOS_BAIXADOS = 24

TRADUCOES = {
    "pôr do sol": "sunset", "por do sol": "sunset",
    "centro histórico": "historic center", "centro historico": "historic center",
    "praia": "beach", "drone": "aerial drone", "natureza": "nature",
    "montanha": "mountain", "cachoeira": "waterfall", "cidade": "city",
    "mar": "sea", "lago": "lake", "neve": "snow", "rua": "street",
    "arquitetura": "architecture",
}
PALAVRAS_PRIORITARIAS = ("drone", "aerial", "sunset", "beach", "nature",
                         "architecture", "sea", "mountain")


class CredencialAusente(Exception):
    def __init__(self, fonte):
        super().__init__(fonte)
        self.fonte = fonte


class LimiteTaxa(Exception):
    def __init__(self, fonte):
        super().__init__(fonte)
        self.fonte = fonte


# ------------------------------------------------------------ texto ----

def sem_acentos(texto: str) -> str:
    return "".join(c for c in unicodedata.normalize("NFKD", texto or "")
                   if not unicodedata.combining(c))


def normalizar_destino(destino: str) -> str:
    return re.sub(r"\s+", " ", sem_acentos(destino or "").strip().lower())


def traduzir_termos(termos: str) -> str:
    texto = " " + (termos or "").strip().lower() + " "
    for pt in sorted(TRADUCOES, key=len, reverse=True):
        texto = texto.replace(" " + pt + " ", " " + TRADUCOES[pt] + " ")
    return re.sub(r"\s+", " ", texto).strip()


def montar_consultas(destino: str, termos_extras: str = "") -> list[str]:
    destino = (destino or "").strip()
    sem_acento = sem_acentos(destino)
    termos = (termos_extras or "").strip()
    consultas = [destino, sem_acento]
    if termos:
        consultas.append(f"{destino} {termos}")
        consultas.append(f"{sem_acento} {traduzir_termos(termos)}")
    consultas.append(f"{sem_acento} beach")
    consultas.append(f"{sem_acento} aerial")
    vistas: set[str] = set()
    resultado = []
    for c in consultas:
        chave = c.strip().lower()
        if chave and chave not in vistas:
            vistas.add(chave)
            resultado.append(c.strip())
    return resultado


# ------------------------------------------------------------- APIs ----

def _get_json(url: str, credencial: str, host: str, fonte: str) -> dict:
    req = urllib.request.Request(url, headers={"User-Agent": UA_NAVEGADOR})
    try:
        add_surrogate_to_request(req, credencial, allowed_hosts=[host])
    except DynamicCredentialError:
        raise CredencialAusente(fonte) from None
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            return json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        if e.code == 429:
            raise LimiteTaxa(fonte) from None
        if e.code in (401, 403):
            raise CredencialAusente(fonte) from None
        raise RuntimeError(f"{fonte} respondeu HTTP {e.code} na busca") from None


def _melhor_arquivo(opcoes: list[dict]) -> dict | None:
    """Maior resolução com lado menor <= 2160; se todas passarem, a menor delas."""
    validas = [o for o in opcoes if o.get("url") and o.get("largura") and o.get("altura")]
    if not validas:
        return None
    def lado_menor(o):
        return min(int(o["largura"]), int(o["altura"]))
    dentro = [o for o in validas if lado_menor(o) <= 2160]
    if dentro:
        return max(dentro, key=lado_menor)
    return min(validas, key=lado_menor)


def normalizar_pexels(video: dict, consulta: str) -> dict | None:
    opcoes = []
    for f in video.get("video_files") or []:
        link = f.get("link") or ""
        if (f.get("file_type") or "").lower() != "video/mp4" and not link.lower().endswith(".mp4"):
            continue
        opcoes.append({"url": link, "largura": f.get("width"), "altura": f.get("height"),
                       "fps": f.get("fps")})
    melhor = _melhor_arquivo(opcoes)
    if not melhor:
        return None
    usuario = video.get("user") or {}
    return {
        "fonte": "pexels", "id_original": str(video.get("id")),
        "pagina_url": video.get("url") or "",
        "autor": usuario.get("name") or "", "autor_url": usuario.get("url") or "",
        "licenca": LICENCA_PEXELS,
        "duracao_s": video.get("duration"),
        "largura": melhor["largura"], "altura": melhor["altura"],
        "fps": melhor.get("fps"),
        "tags": consulta, "consulta": consulta,
        "arquivo_url": melhor["url"],
    }


def normalizar_pixabay(video: dict, consulta: str) -> dict | None:
    opcoes = []
    for variante in (video.get("videos") or {}).values():
        if isinstance(variante, dict) and variante.get("url"):
            opcoes.append({"url": variante["url"], "largura": variante.get("width"),
                           "altura": variante.get("height"), "fps": None})
    melhor = _melhor_arquivo(opcoes)
    if not melhor:
        return None
    autor = video.get("user") or ""
    autor_id = video.get("user_id")
    autor_url = f"https://pixabay.com/users/{autor}-{autor_id}/" if autor and autor_id else ""
    return {
        "fonte": "pixabay", "id_original": str(video.get("id")),
        "pagina_url": video.get("pageURL") or "",
        "autor": autor, "autor_url": autor_url,
        "licenca": LICENCA_PIXABAY,
        "duracao_s": video.get("duration"),
        "largura": melhor["largura"], "altura": melhor["altura"],
        "fps": None,
        "tags": video.get("tags") or consulta, "consulta": consulta,
        "arquivo_url": melhor["url"],
    }


def buscar_pexels(consulta: str, orientacao: str, resolucao_min: str) -> list[dict]:
    params = {"query": consulta, "per_page": 40,
              "size": "large" if resolucao_min == "4k" else "medium"}
    if orientacao == "vertical":
        params["orientation"] = "portrait"
    elif orientacao == "horizontal":
        params["orientation"] = "landscape"
    url = PEXELS_SEARCH + "?" + urllib.parse.urlencode(params)
    dados = _get_json(url, "custom.pexels", "api.pexels.com", "pexels")
    return [c for c in (normalizar_pexels(v, consulta) for v in dados.get("videos") or []) if c]


def buscar_pixabay(consulta: str) -> list[dict]:
    params = {"q": consulta, "per_page": 40, "video_type": "film", "safesearch": "true"}
    url = PIXABAY_SEARCH + "?" + urllib.parse.urlencode(params)
    dados = _get_json(url, "custom.pixabay", "pixabay.com", "pixabay")
    return [c for c in (normalizar_pixabay(v, consulta) for v in dados.get("hits") or []) if c]


# ----------------------------------------------------------- filtros ----

def _orientacao_ok(c: dict, orientacao: str) -> bool:
    largura, altura = c.get("largura"), c.get("altura")
    if not largura or not altura:
        return False
    if orientacao == "vertical":
        return altura > largura
    if orientacao == "horizontal":
        return largura > altura
    return True


def _resolucao_ok(c: dict, resolucao_min: str) -> bool:
    largura, altura = c.get("largura"), c.get("altura")
    if not largura or not altura:
        return False
    minimo = 2160 if resolucao_min == "4k" else 1080
    return min(int(largura), int(altura)) >= minimo


def filtrar_candidatos(candidatos: list[dict], *, orientacao: str, duracao_min: int,
                       duracao_max: int, resolucao_min: str, ja_baixados: set) -> list[dict]:
    resultado = []
    vistos: set[str] = set()
    for c in candidatos:
        chave = f"{c['fonte']}:{c['id_original']}"
        if chave in vistos or chave in ja_baixados:
            continue
        vistos.add(chave)
        duracao = c.get("duracao_s")
        if duracao is not None and not (duracao_min <= float(duracao) <= duracao_max):
            continue
        if not _orientacao_ok(c, orientacao):
            continue
        if not _resolucao_ok(c, resolucao_min):
            continue
        resultado.append(c)
    return resultado


def pontuar(c: dict, orientacao: str) -> float:
    pontos = 0.0
    largura, altura = int(c.get("largura") or 0), int(c.get("altura") or 0)
    if orientacao == "vertical" and altura > largura:
        pontos += 3
    elif orientacao == "horizontal" and largura > altura:
        pontos += 3
    elif orientacao == "qualquer":
        pontos += 1
    if largura and altura:
        pontos += min(min(largura, altura), 2160) / 2160 * 2
    texto = (sem_acentos(c.get("tags") or "") + " " + sem_acentos(c.get("consulta") or "")).lower()
    pontos += min(3, sum(1 for p in PALAVRAS_PRIORITARIAS if p in texto))
    duracao = c.get("duracao_s")
    if duracao is not None and 8 <= float(duracao) <= 25:
        pontos += 1
    return pontos


# ------------------------------------------------------ registro/dedupe ----

def carregar_registro(caminho: str) -> dict:
    if caminho and os.path.isfile(caminho):
        try:
            with open(caminho, encoding="utf-8") as fh:
                dados = json.load(fh)
            return dados if isinstance(dados, dict) else {}
        except (OSError, json.JSONDecodeError):
            return {}
    return {}


def salvar_registro(caminho: str, registro: dict):
    pasta = os.path.dirname(os.path.abspath(caminho))
    os.makedirs(pasta, exist_ok=True)
    with open(caminho, "w", encoding="utf-8") as fh:
        json.dump(registro, fh, ensure_ascii=False, indent=2)


def registrar_ids(registro: dict, destino: str, ids: list[str]) -> dict:
    chave = normalizar_destino(destino)
    atuais = registro.setdefault(chave, [])
    for i in ids:
        i = i.strip()
        if i and i not in atuais:
            atuais.append(i)
    return registro


# --------------------------------------------------- download/quadros ----

def baixar_mp4(url: str, destino: str) -> int:
    req = urllib.request.Request(url, headers={"User-Agent": UA_NAVEGADOR})
    with urllib.request.urlopen(req, timeout=300) as resp, open(destino, "wb") as fh:
        while True:
            bloco = resp.read(1024 * 1024)
            if not bloco:
                break
            fh.write(bloco)
    return os.path.getsize(destino)


def _fps(valor: str) -> float | None:
    try:
        if "/" in valor:
            num, den = valor.split("/", 1)
            den = float(den)
            return round(float(num) / den, 3) if den else None
        return round(float(valor), 3)
    except (TypeError, ValueError):
        return None


def ffprobe_info(caminho: str) -> dict:
    saida = subprocess.run(
        ["ffprobe", "-v", "error", "-select_streams", "v:0",
         "-show_entries", "stream=width,height,avg_frame_rate,r_frame_rate,duration",
         "-show_entries", "format=duration", "-of", "json", caminho],
        capture_output=True, text=True, timeout=120)
    dados = json.loads(saida.stdout or "{}")
    stream = (dados.get("streams") or [{}])[0]
    duracao = stream.get("duration") or (dados.get("format") or {}).get("duration")
    return {
        "largura": stream.get("width"), "altura": stream.get("height"),
        "fps": _fps(stream.get("avg_frame_rate") or stream.get("r_frame_rate") or ""),
        "duracao_s": round(float(duracao), 2) if duracao else None,
    }


def extrair_quadro(mp4: str, segundo: float, largura: int, destino: str):
    subprocess.run(
        ["ffmpeg", "-y", "-v", "error", "-ss", f"{segundo:.2f}", "-i", mp4,
         "-frames:v", "1", "-vf", f"scale={largura}:-2", "-q:v", "3", destino],
        capture_output=True, text=True, timeout=180, check=True)


def montar_folha(quadros: list[str], destino: str):
    from PIL import Image
    imagens = [Image.open(q).convert("RGB") for q in quadros]
    largura = sum(i.width for i in imagens)
    altura = max(i.height for i in imagens)
    folha = Image.new("RGB", (largura, altura), (0, 0, 0))
    x = 0
    for img in imagens:
        folha.paste(img, (x, 0))
        x += img.width
    folha.save(destino, "JPEG", quality=85)


def processar_candidato(c: dict, pasta: str, *, orientacao: str, duracao_min: int,
                        duracao_max: int, resolucao_min: str) -> dict:
    base = f"{c['fonte']}-{c['id_original']}"
    mp4 = os.path.join(pasta, base + ".mp4")
    resultado = dict(c)
    try:
        resultado["bytes"] = baixar_mp4(c["arquivo_url"], mp4)
    except Exception as e:  # download falhou: registra e segue
        resultado.update({"status": "erro_download", "erro": str(e)[:200]})
        return resultado
    resultado["mp4"] = mp4
    try:
        info = ffprobe_info(mp4)
        for campo in ("largura", "altura", "fps", "duracao_s"):
            if info.get(campo) is not None:
                resultado[campo] = info[campo]
    except Exception as e:
        resultado.update({"status": "erro_ffprobe", "erro": str(e)[:200]})
        return resultado
    duracao = resultado.get("duracao_s")
    if duracao is not None and not (duracao_min <= float(duracao) <= duracao_max):
        resultado["status"] = "fora_da_duracao_real"
        return resultado
    if not _orientacao_ok(resultado, orientacao) or not _resolucao_ok(resultado, resolucao_min):
        resultado["status"] = "fora_dos_filtros_reais"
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
    consultas = montar_consultas(args.destino, args.termos)
    registro = carregar_registro(args.registro)
    ja_baixados = set(registro.get(normalizar_destino(args.destino), []))

    brutos: list[dict] = []
    por_fonte = {"pexels": 0, "pixabay": 0}
    fontes_ok: list[str] = []
    avisos: list[str] = []
    ausentes: list[str] = []
    limites: list[str] = []

    for fonte, funcao in (("pexels", lambda q: buscar_pexels(q, args.orientacao, args.resolucao_min)),
                          ("pixabay", buscar_pixabay)):
        try:
            for consulta in consultas:
                achados = funcao(consulta)
                por_fonte[fonte] += len(achados)
                brutos.extend(achados)
            fontes_ok.append(fonte)
        except CredencialAusente:
            ausentes.append(fonte)
        except LimiteTaxa:
            limites.append(fonte)
        except RuntimeError as e:
            avisos.append(str(e))

    if not fontes_ok:
        if ausentes:
            print(f"CREDENCIAL_AUSENTE {ausentes[0]}", file=sys.stderr)
            print(json.dumps({"erro": "CREDENCIAL_AUSENTE", "fonte": ausentes[0],
                              "fontes_ausentes": ausentes}, ensure_ascii=False))
            return 3
        if limites:
            print(f"LIMITE_DE_TAXA {limites[0]}: a API respondeu 429; tente de novo em alguns minutos.",
                  file=sys.stderr)
            print(json.dumps({"erro": "LIMITE_DE_TAXA", "fonte": limites[0]}, ensure_ascii=False))
            return 4
        print(json.dumps({"erro": "BUSCA_FALHOU", "avisos": avisos}, ensure_ascii=False))
        return 1

    for fonte in ausentes:
        avisos.append(f"credencial ausente: {fonte} (fonte ignorada nesta busca)")
    for fonte in limites:
        avisos.append(f"limite de taxa (429): {fonte} (fonte ignorada nesta busca)")

    filtrados = filtrar_candidatos(
        brutos, orientacao=args.orientacao, duracao_min=args.duracao_min,
        duracao_max=args.duracao_max, resolucao_min=args.resolucao_min,
        ja_baixados=ja_baixados)
    filtrados.sort(key=lambda c: pontuar(c, args.orientacao), reverse=True)
    limite_download = min(MAX_CANDIDATOS_BAIXADOS, max(args.quantidade + 6, args.quantidade * 2))
    selecionados = filtrados[:limite_download]

    pasta = os.path.join(args.saida, "candidatos")
    os.makedirs(pasta, exist_ok=True)
    processados = [
        processar_candidato(c, pasta, orientacao=args.orientacao,
                            duracao_min=args.duracao_min, duracao_max=args.duracao_max,
                            resolucao_min=args.resolucao_min)
        for c in selecionados
    ]

    saida_json = os.path.join(args.saida, "candidatos.json")
    with open(saida_json, "w", encoding="utf-8") as fh:
        json.dump({
            "destino": args.destino, "termos_extras": args.termos,
            "orientacao": args.orientacao, "quantidade": args.quantidade,
            "duracao_min_s": args.duracao_min, "duracao_max_s": args.duracao_max,
            "resolucao_min": args.resolucao_min, "consultas": consultas,
            "candidatos": processados,
        }, fh, ensure_ascii=False, indent=2)

    baixados = sum(1 for c in processados if c.get("mp4"))
    print(json.dumps({
        "destino": args.destino, "consultas": consultas,
        "total_por_fonte": por_fonte, "total_brutos": len(brutos),
        "apos_filtros": len(filtrados), "candidatos_baixados": baixados,
        "candidatos_ok": sum(1 for c in processados if c.get("status") == "ok"),
        "arquivo_candidatos": saida_json, "avisos": avisos,
    }, ensure_ascii=False))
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
    p = argparse.ArgumentParser(description="Busca vídeos de destinos no Pexels/Pixabay")
    sub = p.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("buscar")
    b.add_argument("--destino", required=True)
    b.add_argument("--termos", default="")
    b.add_argument("--orientacao", default="vertical",
                   choices=["vertical", "horizontal", "qualquer"])
    b.add_argument("--quantidade", type=int, default=10)
    b.add_argument("--duracao-min", type=int, default=5)
    b.add_argument("--duracao-max", type=int, default=30)
    b.add_argument("--resolucao-min", default="1080", choices=["1080", "4k"])
    b.add_argument("--saida", required=True)
    b.add_argument("--registro", required=True)
    r = sub.add_parser("registrar")
    r.add_argument("--registro", required=True)
    r.add_argument("--destino", required=True)
    r.add_argument("--ids", required=True)
    args = p.parse_args()
    if args.cmd == "buscar":
        return cmd_buscar(args)
    return cmd_registrar(args)


if __name__ == "__main__":
    sys.exit(main())
