"""
Web pública de LicitacionLab (SEO y visibilidad en IA).

QUÉ HACE
--------
Sirve páginas en HTML que Google y las IAs pueden leer sin login:
servicios, licitaciones abiertas (una página por proceso), instituciones,
datos propios, guías, fundador, preguntas frecuentes, robots.txt,
sitemap.xml y llms.txt.

DOMINIOS
--------
SITIO_PUBLICO_HOST decide en qué dominio vive la web pública:
  · Sin definir (hoy): app.licitacionlab.com. La portada pública va en /web
    porque "/" sigue siendo la app.
  · "licitacionlab.com": cuando el dominio raíz apunte a Railway. Entonces
    "/" en licitacionlab.com es la portada, www redirige al dominio raíz y
    las páginas públicas abiertas en app.licitacionlab.com redirigen (301)
    al dominio raíz. La app sigue igual en app.licitacionlab.com.

Medición opcional por variables de entorno:
  GA4_ID                     → G-XXXXXXX
  GOOGLE_SITE_VERIFICATION   → código de Search Console (meta tag)
  BING_SITE_VERIFICATION     → código de Bing Webmaster (meta tag)
"""
import html
import json
import os
import re
import threading
import time
import unicodedata
from datetime import datetime, timedelta, timezone
from urllib.parse import quote

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import HTMLResponse, PlainTextResponse, RedirectResponse, Response

import web_publica_contenido as C
from web_publica_guias import GUIAS

APP_HOST = "app.licitacionlab.com"
HOSTS_RAIZ = ("licitacionlab.com", "www.licitacionlab.com")
TZ_RD = timezone(timedelta(hours=-4))
SIGLAS = {"MOPC", "CAASD", "INAPA", "MIVHED", "DIE", "MIDE", "INDRHI", "MIDEREC", "INEFI", "CEIZTUR", "MITUR", "SNIP", "UASD", "MINERD", "INABIE", "IDAC", "OGTIC", "TSS", "DGII", "ITBIS", "MIPYMES", "MIPYME", "PVC", "HDPE", "LED", "II", "III", "IV"}

RUTAS_PUBLICAS = (
    "/web", "/preparacion-de-ofertas-de-licitacion", "/presupuestos-y-apu-para-licitaciones",
    "/analisis-de-pliegos", "/auditoria-de-ofertas", "/plataforma", "/licitaciones",
    "/guias", "/datos", "/ing-luis-antigua", "/preguntas-frecuentes", "/contacto",
)


# ════════════════════════════════════════════════════════════════════════════
# Dominio y URLs
# ════════════════════════════════════════════════════════════════════════════
def host_publico() -> str:
    return (os.getenv("SITIO_PUBLICO_HOST") or APP_HOST).strip().lower()


def raiz_activa() -> bool:
    return host_publico() in HOSTS_RAIZ


def ruta_inicio() -> str:
    return "/" if raiz_activa() else "/web"


def url_abs(ruta: str) -> str:
    return f"https://{host_publico()}{ruta}"


def url_app(params: str = "", medio: str = "web") -> str:
    sep = "&" if params else ""
    return f"https://{APP_HOST}/?{params}{sep}utm_source=web&utm_medium={medio}&utm_campaign=seo"


def wa_link(texto: str) -> str:
    return f"https://wa.me/{C.WHATSAPP}?text={quote(texto)}"


def _host(request: Request) -> str:
    h = request.headers.get("x-forwarded-host") or request.headers.get("host") or ""
    return h.split(",")[0].split(":")[0].strip().lower()


def es_ruta_publica(path: str) -> bool:
    return any(path == r or path.startswith(r + "/") for r in RUTAS_PUBLICAS)


# ════════════════════════════════════════════════════════════════════════════
# Utilidades de formato
# ════════════════════════════════════════════════════════════════════════════
E = html.escape

MESES = ["enero", "febrero", "marzo", "abril", "mayo", "junio", "julio",
         "agosto", "septiembre", "octubre", "noviembre", "diciembre"]


def _fecha(valor):
    if not valor:
        return None
    try:
        dt = datetime.fromisoformat(str(valor).replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(TZ_RD)
    except Exception:
        return None


def fecha_txt(valor, con_hora=False) -> str:
    dt = _fecha(valor)
    if not dt:
        return "sin fecha"
    t = f"{dt.day} de {MESES[dt.month - 1]} de {dt.year}"
    if con_hora:
        h = dt.hour % 12 or 12
        t += f", {h}:{dt.minute:02d} {'a. m.' if dt.hour < 12 else 'p. m.'}"
    return t


def monto_txt(valor, divisa="DOP") -> str:
    try:
        v = float(valor)
    except (TypeError, ValueError):
        return "no publicado"
    if v <= 0:
        return "no publicado"
    pref = "RD$" if (divisa or "DOP").upper() in ("DOP", "RD$") else f"{divisa} "
    if v >= 1_000_000:
        return f"{pref}{v / 1_000_000:,.2f} millones"
    return f"{pref}{v:,.2f}"


def slug_codigo(codigo: str) -> str:
    t = unicodedata.normalize("NFKD", codigo or "")
    t = "".join(c for c in t if not unicodedata.combining(c)).lower()
    return re.sub(r"[^a-z0-9]+", "-", t).strip("-")


_MENORES = {"de", "del", "la", "las", "el", "los", "y", "e", "o", "u", "en", "para", "por", "con", "a", "al", "sin", "su", "sus"}


def titulo_bonito(t: str) -> str:
    """Los títulos que vienen en mayúsculas se pasan a formato título."""
    t = re.sub(r"\s+", " ", (t or "").strip())
    letras = [c for c in t if c.isalpha()]
    if letras and sum(c.isupper() for c in letras) / len(letras) > 0.8:
        palabras = []
        for i, w in enumerate(t.lower().split(" ")):
            if i and w in _MENORES:
                palabras.append(w)
            elif re.fullmatch(r"[a-z]{2,6}-?\d*", w) and w.upper() in SIGLAS:
                palabras.append(w.upper())
            else:
                palabras.append(w[:1].upper() + w[1:])
        t = " ".join(palabras)
    return t


def recortar(t: str, n: int) -> str:
    t = (t or "").strip()
    return t if len(t) <= n else t[: n - 1].rsplit(" ", 1)[0] + "…"


# ════════════════════════════════════════════════════════════════════════════
# Datos (Supabase) con caché en memoria
# ════════════════════════════════════════════════════════════════════════════
_sb = None
_cache = {}
_lock = threading.Lock()

CAMPOS = ("codigo_proceso,titulo,descripcion,unidad_compra,modalidad,estado_proceso,divisa,"
          "monto_estimado,fecha_publicacion,fecha_fin_recepcion_ofertas,fecha_apertura_ofertas,"
          "dirigido_mipymes,objeto_proceso,provincia,proceso_lotificado,url,duracion_contrato")


def _cacheado(clave, ttl, fn):
    ahora = time.time()
    with _lock:
        e = _cache.get(clave)
        if e and ahora - e[0] < ttl:
            return e[1]
    valor = fn()
    with _lock:
        _cache[clave] = (ahora, valor)
    return valor


def _es_obra(p) -> bool:
    """Misma regla que usa el scraper para reconocer obras, por título."""
    t = (p.get("titulo") or "").lower()
    if re.search(r"supervisi[oó]n|fiscalizaci[oó]n|consultor[ií]a|dise[nñ]o de|estudio de", t):
        return False
    try:
        from scraper_portal import _proceso_es_tipo
        return _proceso_es_tipo("obras", p, set())
    except Exception:
        o = (p.get("objeto_proceso") or "").lower()
        if o:
            return "obra" in o
        t = unicodedata.normalize("NFKD", (p.get("titulo") or "").lower())
        return bool(re.search(r"\b(construcci|remodelaci|reconstrucci|rehabilitaci|acera|conten|asfalt|"
                              r"carretera|acueducto|alcantarill|cancha|ampliaci|remozamiento|readecuaci)", t))


def abiertos():
    """Procesos abiertos (todas las categorías), ordenados por cierre."""
    def cargar():
        if not _sb:
            return []
        filas, desde = [], 0
        ahora = datetime.now(timezone.utc).isoformat()
        while True:
            r = (_sb.table("procesos").select(CAMPOS)
                 .eq("estado_proceso", "Proceso publicado")
                 .gt("fecha_fin_recepcion_ofertas", ahora)
                 .order("fecha_fin_recepcion_ofertas", desc=False)
                 .range(desde, desde + 999).execute())
            filas += r.data or []
            if len(r.data or []) < 1000:
                break
            desde += 1000
        for p in filas:
            p["_obra"] = _es_obra(p)
        return filas
    try:
        return _cacheado("abiertos", 900, cargar)
    except Exception as e:
        print(f"⚠️ web_publica: error cargando abiertos: {e}")
        return []


def obras_abiertas():
    return [p for p in abiertos() if p.get("_obra")]


def proceso_por_slug(slug: str):
    if not _sb or not re.fullmatch(r"[a-z0-9-]{6,120}", slug):
        return None

    def cargar():
        patron = slug.replace("-", "_")
        r = _sb.table("procesos").select(CAMPOS).ilike("codigo_proceso", patron).limit(5).execute()
        for p in r.data or []:
            if slug_codigo(p["codigo_proceso"]) == slug:
                p["_obra"] = _es_obra(p)
                return p
        return None
    try:
        return _cacheado(f"proc:{slug}", 900, cargar)
    except Exception as e:
        print(f"⚠️ web_publica: error cargando proceso {slug}: {e}")
        return None


def obras_indexables():
    """Obras publicadas en los últimos 18 meses (para el sitemap)."""
    def cargar():
        if not _sb:
            return []
        desde_fecha = (datetime.now(timezone.utc) - timedelta(days=548)).isoformat()
        filas, desde = [], 0
        while True:
            r = (_sb.table("procesos")
                 .select("codigo_proceso,titulo,objeto_proceso,fecha_publicacion,fecha_enmienda")
                 .gt("fecha_publicacion", desde_fecha)
                 .order("fecha_publicacion", desc=True)
                 .range(desde, desde + 999).execute())
            filas += r.data or []
            if len(r.data or []) < 1000 or desde > 120_000:
                break
            desde += 1000
        return [p for p in filas if _es_obra(p)]
    try:
        return _cacheado("indexables", 6 * 3600, cargar)
    except Exception as e:
        print(f"⚠️ web_publica: error cargando indexables: {e}")
        return []


def datos_obras():
    """Estadísticas propias de obras publicadas en los últimos 12 meses."""
    def cargar():
        if not _sb:
            return None
        desde_fecha = (datetime.now(timezone.utc) - timedelta(days=365)).isoformat()
        filas, desde = [], 0
        while True:
            r = (_sb.table("procesos")
                 .select("codigo_proceso,titulo,objeto_proceso,unidad_compra,modalidad,monto_estimado,dirigido_mipymes,fecha_publicacion")
                 .gt("fecha_publicacion", desde_fecha)
                 .order("fecha_publicacion", desc=True)
                 .range(desde, desde + 999).execute())
            filas += r.data or []
            if len(r.data or []) < 1000 or desde > 120_000:
                break
            desde += 1000
        obras = [p for p in filas if _es_obra(p)]
        con_monto = [p for p in obras if float(p.get("monto_estimado") or 0) > 0]
        menos5 = [p for p in con_monto if float(p["monto_estimado"]) < 5_000_000]
        menos15 = [p for p in con_monto if float(p["monto_estimado"]) < 15_000_000]
        total = sum(float(p["monto_estimado"]) for p in con_monto)
        mipymes = [p for p in obras if str(p.get("dirigido_mipymes") or "").strip().lower() in ("si", "sí", "true", "1")]
        por_inst, por_mod = {}, {}
        for p in obras:
            por_inst[p.get("unidad_compra") or "Sin institución"] = por_inst.get(p.get("unidad_compra") or "Sin institución", 0) + 1
            por_mod[p.get("modalidad") or "Sin modalidad"] = por_mod.get(p.get("modalidad") or "Sin modalidad", 0) + 1
        return {
            "calculado": datetime.now(TZ_RD).isoformat(),
            "desde": desde_fecha,
            "procesos_revisados": len(filas),
            "obras": len(obras),
            "obras_con_monto": len(con_monto),
            "menos5": len(menos5),
            "pct_menos5": round(100 * len(menos5) / len(con_monto)) if con_monto else 0,
            "pct_menos15": round(100 * len(menos15) / len(con_monto)) if con_monto else 0,
            "monto_total": total,
            "mipymes": len(mipymes),
            "top_instituciones": sorted(por_inst.items(), key=lambda x: -x[1])[:10],
            "modalidades": sorted(por_mod.items(), key=lambda x: -x[1]),
        }
    try:
        return _cacheado("datos", 24 * 3600, cargar)
    except Exception as e:
        print(f"⚠️ web_publica: error calculando datos: {e}")
        return None


def _precargar():
    """Calienta la caché al arrancar para que la primera visita sea rápida."""
    time.sleep(20)
    for fn in (abiertos, datos_obras, obras_indexables):
        try:
            fn()
        except Exception:
            pass


# ════════════════════════════════════════════════════════════════════════════
# Plantilla HTML
# ════════════════════════════════════════════════════════════════════════════
CSS = """
@font-face{font-family:Poppins;src:url(/static/fonts/poppins-regular.woff2) format("woff2");font-weight:400;font-display:swap}
@font-face{font-family:Poppins;src:url(/static/fonts/poppins-medium.woff2) format("woff2");font-weight:500;font-display:swap}
@font-face{font-family:Poppins;src:url(/static/fonts/poppins-bold.woff2) format("woff2");font-weight:700;font-display:swap}
:root{--v:#0d3d1f;--v2:#1d5c34;--l:#4ade80;--r:#cc2200;--a:#b86e00;--t:#17201a;--g:#5e6a62;--p:#f6f5ef;--b:#dcdcd2;--w:#fff}
*{box-sizing:border-box}html{-webkit-text-size-adjust:100%}
body{margin:0;font:16.5px/1.6 -apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,Arial,sans-serif;color:var(--t);background:var(--p)}
h1,h2,h3,.logo,.btn,.btn2,.num,.monto b{font-family:Poppins,-apple-system,"Segoe UI",sans-serif}
a{color:var(--v2)}a:hover{color:var(--v)}
.c{max-width:1120px;margin:0 auto;padding:0 22px}
header{background:var(--v);color:#fff;border-bottom:3px solid var(--l)}
header .c{display:flex;align-items:center;justify-content:space-between;gap:16px;min-height:62px;flex-wrap:wrap}
.logo{color:#fff;text-decoration:none;font-weight:700;font-size:21px}.logo span{color:var(--l)}
nav a{color:#d7eadc;text-decoration:none;margin-left:20px;font-size:14.5px}nav a:hover{color:#fff}
.btn{display:inline-block;background:var(--l);color:var(--v);font-weight:700;text-decoration:none;padding:12px 20px;border-radius:6px;font-size:15px}
.btn:hover{background:#7bf0a6;color:var(--v)}
.btn2{display:inline-block;color:var(--v);font-weight:500;text-decoration:none;padding:10px 16px;border-radius:6px;border:1.5px solid var(--v);font-size:15px;background:transparent}
.btn2:hover{background:var(--v);color:#fff}
.hero{background:var(--v);color:#fff;padding:44px 0 48px}
.hero .c{display:grid;grid-template-columns:1.25fr 1fr;gap:40px;align-items:center}
.hero h1{font-size:40px;line-height:1.12;margin:0 0 16px;font-weight:700}
.hero h1 em{font-style:normal;color:var(--l)}
.hero p{font-size:18px;color:#cfe3d5;margin:0 0 24px}
.hero .btn2{color:#fff;border-color:rgba(255,255,255,.6);margin-left:8px}.hero .btn2:hover{background:#fff;color:var(--v)}
.tablero{background:#fff;color:var(--t);border-radius:10px;padding:20px 22px;box-shadow:0 10px 30px rgba(0,0,0,.25)}
.tablero .tt{display:flex;justify-content:space-between;align-items:baseline;border-bottom:1px solid var(--b);padding-bottom:10px;margin-bottom:6px}
.tablero .tt b{font-family:Poppins,sans-serif;font-size:15px}.tablero .tt span{font-size:12.5px;color:var(--g)}
.tablero .cifras{display:grid;grid-template-columns:1fr 1fr 1fr;gap:6px;margin:10px 0 12px}
.tablero .cifras div{font-size:12.5px;color:var(--g);line-height:1.3}.tablero .cifras b{display:block;font-family:Poppins,sans-serif;font-size:22px;color:var(--v)}
.tablero ul{list-style:none;margin:0;padding:0}.tablero li{border-top:1px dashed var(--b);padding:9px 0;font-size:13.5px;line-height:1.35}
.tablero li a{color:var(--t);text-decoration:none;font-weight:500}.tablero li a:hover{color:var(--v2)}
.tablero li small{display:block;color:var(--g);margin-top:2px}
h1{font-size:32px;line-height:1.2;margin:30px 0 12px;font-weight:700}h2{font-size:24px;line-height:1.25;margin:44px 0 14px;font-weight:700}h3{font-size:18px;margin:22px 0 8px;font-weight:500}
main{padding-bottom:10px}
.migas{font-size:13.5px;color:var(--g);margin-top:18px}.migas a{color:var(--g)}
.cifras-fila{display:flex;flex-wrap:wrap;background:#fff;border:1px solid var(--b);border-radius:8px;margin:28px 0 0}
.cifras-fila div{flex:1 1 220px;padding:16px 20px;border-right:1px solid var(--b);font-size:14.5px;color:var(--g);line-height:1.4}
.cifras-fila div:last-child{border-right:0}.cifras-fila .num{display:block;font-size:26px;font-weight:700;color:var(--v)}
.banda{background:var(--v);color:#fff;margin:52px calc(50% - 50vw) 0;padding:46px calc(50vw - 50%) 50px}
.banda h2{color:#fff;margin:0 0 6px;font-size:28px}.banda .sub{color:#cfe3d5;margin:0 0 26px;max-width:640px}
.servicios{display:grid;grid-template-columns:1fr 1fr;gap:16px}
.serv{background:#fff;color:var(--t);border-radius:10px;padding:22px 24px;display:flex;flex-direction:column}
.serv h3{margin:0 0 8px;font-size:20px;font-weight:700}.serv p{margin:0 0 10px;color:#38443c}
.serv ul{margin:0 0 16px;padding-left:18px;color:#38443c;font-size:15px}.serv li{margin:2px 0}
.serv .btn{align-self:flex-start;margin-top:auto}
.serv.prin{background:var(--l)}.serv.prin p,.serv.prin ul{color:var(--v)}.serv.prin .btn{background:var(--v);color:#fff}
.pasos{counter-reset:p;list-style:none;padding:0;margin:0;display:grid;grid-template-columns:repeat(4,1fr);gap:14px}
.pasos li{counter-increment:p;background:#fff;border:1px solid var(--b);border-radius:8px;padding:14px 16px;font-size:15px}
.pasos li:before{content:"Paso " counter(p);display:block;font-family:Poppins,sans-serif;font-size:12.5px;color:var(--v2);font-weight:700;margin-bottom:4px}
.procs{display:grid;grid-template-columns:1fr 1fr;gap:14px;margin:8px 0 18px}
.proc{background:#fff;border:1px solid var(--b);border-radius:8px;padding:14px 16px 14px;display:flex;flex-direction:column;gap:8px}
.etqs{display:flex;flex-wrap:wrap;gap:6px}
.etq{font-size:11.5px;font-weight:700;letter-spacing:.3px;padding:3px 8px;border-radius:4px;background:#eef1ec;color:#38443c;text-transform:uppercase}
.etq.inst{background:var(--v);color:#fff}.etq.mip{background:#dcfce7;color:#14532d}
.proc h3{font-size:16px;line-height:1.35;margin:0;font-weight:500}.proc h3 a{color:var(--t);text-decoration:none}.proc h3 a:hover{color:var(--v2);text-decoration:underline}
.proc .cod{font-size:12.5px;color:var(--g);font-family:ui-monospace,Menlo,Consolas,monospace}
.proc .pie{display:flex;justify-content:space-between;align-items:flex-end;gap:10px;border-top:1px solid #ecece4;padding-top:10px;margin-top:auto}
.monto{font-size:12px;color:var(--g);line-height:1.25}.monto b{display:block;font-size:18px;color:var(--t)}
.plazo{text-align:right;font-size:12px;color:var(--g);line-height:1.3}
.chip{display:inline-block;font-weight:700;font-size:12.5px;padding:3px 9px;border-radius:20px;background:#e6f4ea;color:var(--v2);margin-bottom:3px}
.urg .chip{background:#fde4df;color:var(--r)}.pronto .chip{background:#fdf0d9;color:var(--a)}
.proc .acc{display:flex;gap:8px;flex-wrap:wrap}.proc .acc a{font-size:13.5px;padding:7px 12px}
.ficha{background:#fff;border:1px solid var(--b);border-radius:10px;display:grid;grid-template-columns:repeat(4,1fr);margin:18px 0}
.ficha div{padding:14px 18px;border-right:1px solid var(--b);font-size:12.5px;color:var(--g);line-height:1.35}.ficha div:last-child{border-right:0}
.ficha b{display:block;font-family:Poppins,sans-serif;font-size:17px;color:var(--t);margin-top:3px}.ficha .rojo b{color:var(--r)}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(260px,1fr));gap:14px}
.card{border:1px solid var(--b);border-radius:8px;padding:18px 20px;background:#fff}.card h3{margin-top:0}
table{border-collapse:collapse;width:100%;margin:12px 0 20px;font-size:15px;background:#fff}
th,td{border-bottom:1px solid var(--b);padding:9px 10px;text-align:left;vertical-align:top}th{font-weight:700}
.cta{background:var(--v);color:#fff;border-radius:10px;padding:24px 26px;margin:36px 0;display:grid;grid-template-columns:1fr auto;gap:10px 24px;align-items:center}
.cta h2{margin:0;color:#fff;font-size:22px}.cta p{color:#cfe3d5;margin:4px 0 0}.cta .btn{grid-row:1/3;grid-column:2}
.cta .nota{grid-column:1/3;color:#9fbfaa;margin:6px 0 0}
.meta{font-size:14px;color:var(--g)}
.nota{font-size:13px;color:var(--g)}
.art{max-width:760px;background:#fff;border:1px solid var(--b);border-radius:10px;padding:8px 34px 24px;margin-top:20px}.art p,.art li{font-size:17px}
details{border-bottom:1px solid var(--b);padding:12px 0}summary{font-weight:700;cursor:pointer}
footer{background:#0a2e17;color:#c4d9ca;margin-top:56px;padding:36px 0 26px;font-size:14px}
footer a{color:#c4d9ca}footer .cols{display:grid;grid-template-columns:repeat(auto-fit,minmax(200px,1fr));gap:22px}footer b{color:#fff;font-family:Poppins,sans-serif}
.wa-flot{position:fixed;right:16px;bottom:16px;background:#25d366;color:#fff;font-weight:700;padding:11px 16px;border-radius:30px;text-decoration:none;box-shadow:0 4px 14px rgba(0,0,0,.25);z-index:9;font-size:14.5px}
.wa-flot:hover{color:#fff;background:#1ebe5b}
@media(max-width:860px){.hero .c{grid-template-columns:1fr}.procs,.servicios{grid-template-columns:1fr}.banda{padding-left:22px;padding-right:22px;margin-left:-22px;margin-right:-22px}.pasos{grid-template-columns:1fr 1fr}.ficha{grid-template-columns:1fr 1fr}.ficha div:nth-child(2){border-right:0}.ficha div:nth-child(-n+2){border-bottom:1px solid var(--b)}}
@media(max-width:560px){body{padding-bottom:64px}.monto b{font-size:16px}.hero h1{font-size:30px}h1{font-size:26px}nav a{margin:0 14px 0 0}.hero .btn2{margin:10px 0 0}.pasos{grid-template-columns:1fr}.cta{grid-template-columns:1fr}.cta .btn{grid-row:auto;grid-column:auto;justify-self:start}.cta .nota{grid-column:auto}}
"""


def _schema_org():
    return {
        "@context": "https://schema.org",
        "@type": "ProfessionalService",
        "@id": url_abs("/#organizacion"),
        "name": C.MARCA,
        "legalName": C.RAZON_SOCIAL,
        "taxID": C.RNC,
        "url": url_abs(ruta_inicio()),
        "logo": url_abs("/static/icon-512.png"),
        "image": url_abs("/static/og-licitacionlab.png"),
        "description": "Preparamos ofertas de licitaciones públicas en República Dominicana: Sobre A, Sobre B, presupuestos y análisis de costos unitarios (APU).",
        "telephone": "+1-809-815-4457",
        "email": C.CORREO,
        "address": {"@type": "PostalAddress", "addressLocality": C.CIUDAD, "addressRegion": "Santo Domingo", "addressCountry": "DO"},
        "areaServed": {"@type": "Country", "name": "República Dominicana"},
        "founder": {"@type": "Person", "@id": url_abs("/ing-luis-antigua#persona"), "name": "Luis Antigua"},
        "sameAs": [C.INSTAGRAM],
        "knowsAbout": ["licitaciones públicas", "compras públicas República Dominicana", "Sobre A", "Sobre B",
                       "análisis de costos unitarios", "presupuestos de obra", "Ley 47-25"],
    }


def _migas_schema(migas):
    return {
        "@context": "https://schema.org", "@type": "BreadcrumbList",
        "itemListElement": [{"@type": "ListItem", "position": i + 1, "name": n, "item": url_abs(r)}
                            for i, (n, r) in enumerate(migas)],
    }


def _faq_schema(preguntas):
    return {
        "@context": "https://schema.org", "@type": "FAQPage",
        "mainEntity": [{"@type": "Question", "name": q, "acceptedAnswer": {"@type": "Answer", "text": a}}
                       for q, a in preguntas],
    }


def pagina(titulo, descripcion, ruta, cuerpo, schemas=(), migas=None, noindex=False, hero=None,
           wa_texto="Hola, vi su página y quiero información sobre la preparación de ofertas de licitación.",
           og_tipo="website"):
    canonical = url_abs(ruta)
    ga = os.getenv("GA4_ID", "").strip()
    gsc = os.getenv("GOOGLE_SITE_VERIFICATION", "").strip()
    bing = os.getenv("BING_SITE_VERIFICATION", "").strip()
    todos = [_schema_org(), *schemas]
    if migas:
        todos.append(_migas_schema(migas))
    ld = "\n".join(f'<script type="application/ld+json">{json.dumps(s, ensure_ascii=False)}</script>' for s in todos)
    migas_html = ""
    if migas and len(migas) > 1:
        partes = [f'<a href="{E(r)}">{E(n)}</a>' for n, r in migas[:-1]] + [E(migas[-1][0])]
        migas_html = f'<div class="c migas">{" › ".join(partes)}</div>'
    inicio = ruta_inicio()
    return f"""<!DOCTYPE html>
<html lang="es-DO">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{E(titulo)}</title>
<meta name="description" content="{E(descripcion)}">
<link rel="canonical" href="{E(canonical)}">
{'<meta name="robots" content="noindex, follow">' if noindex else '<meta name="robots" content="index, follow, max-image-preview:large">'}
{f'<meta name="google-site-verification" content="{E(gsc)}">' if gsc else ''}
{f'<meta name="msvalidate.01" content="{E(bing)}">' if bing else ''}
<meta name="theme-color" content="#0d3d1f">
<link rel="icon" type="image/png" sizes="192x192" href="/static/icon-192.png?v=2">
<link rel="apple-touch-icon" href="/static/icon-180.png?v=2">
<meta property="og:type" content="{og_tipo}">
<meta property="og:site_name" content="{C.MARCA}">
<meta property="og:locale" content="es_DO">
<meta property="og:title" content="{E(titulo)}">
<meta property="og:description" content="{E(descripcion)}">
<meta property="og:url" content="{E(canonical)}">
<meta property="og:image" content="{E(url_abs('/static/og-licitacionlab.png'))}">
<meta property="og:image:width" content="1200"><meta property="og:image:height" content="630">
<meta name="twitter:card" content="summary_large_image">
<style>{CSS}</style>
{ld}
{f'<script async src="https://www.googletagmanager.com/gtag/js?id={E(ga)}"></script><script>window.dataLayer=window.dataLayer||[];function gtag(){{dataLayer.push(arguments)}}gtag("js",new Date());gtag("config","{E(ga)}");document.addEventListener("click",function(e){{var a=e.target.closest("a");if(a&&a.href.indexOf("wa.me")>-1)gtag("event","contacto_whatsapp",{{pagina:location.pathname}});}});</script>' if ga else ''}
</head>
<body>
<header><div class="c">
<a class="logo" href="{inicio}">Licitacion<span>Lab</span></a>
<nav>
<a href="/preparacion-de-ofertas-de-licitacion">Servicios</a>
<a href="/licitaciones">Licitaciones abiertas</a>
<a href="/guias">Guías</a>
<a href="/datos">Datos</a>
<a href="/contacto">Contacto</a>
</nav>
</div></header>
{hero or ''}
{migas_html}
<main class="c">
{cuerpo}
</main>
<footer><div class="c">
<div class="cols">
<div><b>{C.MARCA}</b><br>Preparación de ofertas de licitaciones públicas en República Dominicana.<br>{C.RAZON_SOCIAL} · RNC {C.RNC}<br>{C.CIUDAD}, Santo Domingo. Atendemos todo el país.</div>
<div><b>Servicios</b><br>{'<br>'.join(f'<a href="{s["ruta"]}">{E(s["nombre"])}</a>' for s in C.SERVICIOS)}<br><a href="/plataforma">Plataforma de alertas</a></div>
<div><b>Licitaciones</b><br><a href="/licitaciones">Obras abiertas</a><br><a href="/licitaciones/mipymes">Para MIPYMES</a><br><a href="/licitaciones/menos-de-5-millones">Menos de RD$5 millones</a><br><a href="/licitaciones/instituciones">Por institución</a></div>
<div><b>Contacto</b><br>WhatsApp: <a href="{wa_link(wa_texto)}">{C.WHATSAPP_VISIBLE}</a><br><a href="mailto:{C.CORREO}">{C.CORREO}</a><br><a href="{C.INSTAGRAM}">Instagram @licitacionlab</a><br><a href="/ing-luis-antigua">Sobre el fundador</a> · <a href="/preguntas-frecuentes">Preguntas frecuentes</a></div>
</div>
<p class="nota" style="color:#9fbfaa;margin-top:24px">{E(C.NOTA_PLAZO)}</p>
</div></footer>
<a class="wa-flot" href="{wa_link(wa_texto)}" rel="nofollow">WhatsApp</a>
</body>
</html>"""


def _html(contenido, status=200, cache=600):
    return HTMLResponse(contenido, status_code=status, headers={"Cache-Control": f"public, max-age={cache}"})


def bloque_cta(titulo="¿Quieres que te preparemos la oferta?",
               texto="Escríbenos por WhatsApp con el código del proceso. Te enviamos la cotización y la lista de documentos que necesitamos.",
               wa_texto="Hola, quiero que me preparen la oferta de una licitación. El código del proceso es: "):
    return f"""<div class="cta"><h2>{E(titulo)}</h2><p>{E(texto)}</p>
<a class="btn" href="{wa_link(wa_texto)}">Escribir por WhatsApp</a>
<p class="nota" style="color:#9fbfaa;margin:14px 0 0">{E(C.NOTA_PLAZO)}</p></div>"""


def siglas_de(p) -> str:
    cod = p.get("codigo_proceso") or ""
    sig = cod.split("-")[0].strip()
    for k, (sg, nombre, _) in C.INSTITUCIONES.items():
        if (p.get("unidad_compra") or "").strip().lower() == nombre.lower():
            return sg
    if sig.upper().startswith("AYUNT"):
        return "Ayuntamiento"
    return sig[:14] or "Institución"


def plazo_restante(valor):
    """(texto, clase) según cuánto falta para el cierre."""
    cierre = _fecha(valor)
    if not cierre:
        return "Sin fecha", ""
    dias = (cierre.date() - datetime.now(TZ_RD).date()).days
    if dias < 0:
        return "Cerrado", ""
    if dias == 0:
        return "Cierra hoy", "urg"
    if dias == 1:
        return "Cierra mañana", "urg"
    if dias <= 3:
        return f"Cierra en {dias} días", "urg"
    if dias <= 7:
        return f"Cierra en {dias} días", "pronto"
    return f"Faltan {dias} días", ""


def es_mipyme(p) -> bool:
    return (str(p.get("dirigido_mipymes") or "").strip().lower() in ("si", "sí", "true", "1")
            or "mipyme" in (p.get("titulo") or "").lower())


def tarjeta_proceso(p) -> str:
    codigo = p["codigo_proceso"]
    url = f"/licitaciones/{slug_codigo(codigo)}"
    texto, clase = plazo_restante(p.get("fecha_fin_recepcion_ofertas"))
    etqs = [f'<span class="etq inst">{E(siglas_de(p))}</span>']
    if p.get("modalidad"):
        etqs.append(f'<span class="etq">{E(p["modalidad"])}</span>')
    if es_mipyme(p):
        etqs.append('<span class="etq mip">MIPYME</span>')
    wa = f"Hola, quiero que me preparen la oferta del proceso {codigo}."
    return f"""<article class="proc {clase}">
<div class="etqs">{''.join(etqs)}</div>
<h3><a href="{url}">{E(recortar(titulo_bonito(p.get("titulo")), 150))}</a></h3>
<div class="cod">{E(codigo)}</div>
<div class="pie">
<div class="monto">Monto estimado<b>{E(monto_txt(p.get("monto_estimado"), p.get("divisa")))}</b></div>
<div class="plazo"><span class="chip">{E(texto)}</span><br>{E(fecha_txt(p.get("fecha_fin_recepcion_ofertas"), True))}</div>
</div>
<div class="acc"><a class="btn2" href="{url}">Ver detalles</a><a class="btn" href="{wa_link(wa)}" rel="nofollow">Te preparamos la oferta</a></div>
</article>"""


def lista_procesos(procs, vacio="No hay procesos abiertos en esta lista ahora mismo."):
    if not procs:
        return f"<p>{E(vacio)} Revisa las <a href=\"/licitaciones\">obras abiertas</a> o activa las alertas en la <a href=\"/plataforma\">plataforma</a>.</p>"
    return f'<div class="procs">{"".join(tarjeta_proceso(p) for p in procs)}</div>'


# ════════════════════════════════════════════════════════════════════════════
# Páginas
# ════════════════════════════════════════════════════════════════════════════
def pg_inicio():
    obras = obras_abiertas()
    recientes = sorted(obras, key=lambda p: p.get("fecha_publicacion") or "", reverse=True)[:6]
    pronto = [p for p in obras if plazo_restante(p.get("fecha_fin_recepcion_ofertas"))[1] in ("urg", "pronto")]
    suma = sum(float(p.get("monto_estimado") or 0) for p in obras)
    d = datos_obras()
    pct = round(C.OFERTAS_ADJUDICADAS * 100 / C.OFERTAS_PREPARADAS)
    proximas = "".join(
        f'<li><a href="/licitaciones/{slug_codigo(p["codigo_proceso"])}">{E(recortar(titulo_bonito(p.get("titulo")), 80))}</a>'
        f'<small>{E(siglas_de(p))} · {E(monto_txt(p.get("monto_estimado"), p.get("divisa")))} · {E(plazo_restante(p.get("fecha_fin_recepcion_ofertas"))[0])}</small></li>'
        for p in obras[:3])
    tablero = f"""<div class="tablero">
<div class="tt"><b>Obras abiertas hoy</b><span>{E(fecha_txt(datetime.now(timezone.utc).isoformat()))}</span></div>
<div class="cifras"><div><b>{len(obras)}</b>procesos abiertos</div><div><b>{len(pronto)}</b>cierran en 7 días</div><div><b>RD${suma / 1_000_000:,.0f} MM</b>en juego</div></div>
<ul>{proximas}</ul>
<p style="margin:10px 0 0;font-size:13.5px"><a href="/licitaciones">Ver todas las obras abiertas</a></p>
</div>""" if obras else ""
    hero = f"""<section class="hero"><div class="c">
<div>
<h1>Te preparamos la licitación completa, <em>lista en 2 a 3 días*</em></h1>
<p>Sobre A, Sobre B, presupuesto con análisis de costos unitarios (APU), cronograma y planes. Para constructoras, ingenieros y MIPYMES que le venden al Estado dominicano.</p>
<a class="btn" href="{wa_link('Hola, quiero que me preparen la oferta de una licitación. El código del proceso es: ')}">Cotizar por WhatsApp</a>
<a class="btn2" href="/licitaciones">Ver obras abiertas</a>
</div>
{tablero}
</div></section>"""
    servicios = "".join(
        f'<div class="serv{" prin" if i == 0 else ""}"><h3>{E(s["nombre"])}</h3><p>{E(s["resumen"])}</p>'
        f'<ul>{"".join(f"<li>{E(x)}</li>" for x in s["incluye"])}</ul>'
        f'<a class="btn" href="{s["ruta"]}">Ver el servicio</a></div>'
        for i, s in enumerate(C.SERVICIOS))
    dato_extra = ""
    if d and d.get("obras_con_monto"):
        dato_extra = (f'<p>De las {d["obras_con_monto"]:,} obras con monto publicadas en el portal de Compras Dominicanas en los últimos 12 meses, '
                      f'el <strong>{d["pct_menos5"]}%</strong> cuesta menos de RD$5 millones. Hay espacio para empresas pequeñas. '
                      f'<a href="/datos">Ver los datos</a>.</p>')
    cuerpo = f"""
<div class="cifras-fila">
<div><span class="num">{C.OFERTAS_ADJUDICADAS} de {C.OFERTAS_PREPARADAS}</span>ofertas preparadas por nosotros fueron adjudicadas ({pct}%)</div>
<div><span class="num">2 a 3 días</span>para entregar la oferta completa*</div>
<div><span class="num">Muchos años</span>de experiencia en obra pública dominicana</div>
</div>
<h2>Obras abiertas ahora</h2>
{lista_procesos(recientes)}
<p><a class="btn2" href="/licitaciones">Ver todas las obras abiertas</a></p>
{dato_extra}
<section class="banda">
<h2>Lo que hacemos por tu empresa</h2>
<p class="sub">Tú te dedicas a construir. Nosotros nos encargamos de que tu oferta llegue completa, a tiempo y sin errores que te saquen del proceso.</p>
<div class="servicios">{servicios}</div>
</section>
<h2>Cómo trabajamos</h2>
<ol class="pasos">
<li><strong>Nos escribes con el código del proceso.</strong> Lo encuentras en el portal de Compras Dominicanas o en nuestras <a href="/licitaciones">obras abiertas</a>.</li>
<li><strong>Te enviamos la cotización</strong> y la lista exacta de documentos que pide el pliego.</li>
<li><strong>Preparamos el Sobre A y el Sobre B:</strong> formularios, parte técnica, presupuesto y análisis de costos.</li>
<li><strong>Seguimos el proceso hasta la adjudicación,</strong> con aclaraciones y subsanaciones incluidas.</li>
</ol>
<h2>Quién está detrás</h2>
<p>LicitacionLab lo fundó el <a href="/ing-luis-antigua">Ing. Luis Antigua</a>, ingeniero civil con muchos años de experiencia en proyectos de infraestructura pública dominicana con la CAASD, el INAPA, el MOPC y el MIVHED. Prepara presupuestos con APU, cronogramas y ofertas técnicas, y conoce a fondo la ley de compras públicas.</p>
<p>También tenemos una <a href="/plataforma">plataforma de alertas</a> que vigila el portal de Compras Dominicanas y te avisa cuando sale un proceso de tu rubro.</p>
{bloque_cta()}
"""
    return pagina(
        "LicitacionLab | Preparamos tu oferta de licitación en 2 a 3 días",
        "Preparamos ofertas de licitaciones públicas en República Dominicana: Sobre A, Sobre B, presupuestos y APU. Entrega en 2 a 3 días. Cotiza por WhatsApp.",
        ruta_inicio(), cuerpo, hero=hero)


def pg_servicio_ofertas():
    s = C.SERVICIOS[0]
    preguntas = C.FAQ_OFERTAS + C.FAQ_GENERAL[:2]
    cuerpo = f"""
<h1>Preparación de ofertas de licitación: Sobre A y Sobre B</h1>
<p>Preparamos la oferta completa de tu licitación y te la entregamos lista para presentar en 2 a 3 días*. Tú nos das la información de tu empresa; nosotros llenamos los formularios, preparamos la parte técnica y la económica, y revisamos todo antes de la entrega.</p>
<h2>Qué incluye</h2>
<ul>
<li><strong>Revisión del pliego:</strong> requisitos de experiencia, personal, equipos y capacidad financiera, y lo que no se puede subsanar.</li>
<li><strong>Sobre A:</strong> formularios llenos, documentos legales organizados, experiencia, personal y equipos.</li>
<li><strong>Oferta técnica:</strong> metodología de ejecución partida por partida, plan de trabajo, cronograma en MS Project, planes de calidad, seguridad y salud, ambiente y riesgos, y fichas técnicas.</li>
<li><strong>Sobre B:</strong> presupuesto en la hoja oficial de la institución con sus <a href="/presupuestos-y-apu-para-licitaciones">análisis de costos unitarios (APU)</a> y los formularios económicos.</li>
<li><strong>Revisión final</strong> con los criterios que usan los peritos para descalificar.</li>
<li><strong>Seguimiento hasta la adjudicación:</strong> aclaraciones y subsanaciones.</li>
</ul>
<h2>Para quién es</h2>
<p>Constructoras, ingenieros que licitan como persona física y MIPYMES. Preparamos ofertas de obras para ayuntamientos y juntas distritales, MOPC, CAASD, INAPA, DIE, MIVHED, MIDE, INDRHI, MIDEREC, CEIZTUR y otras instituciones. También preparamos ofertas de bienes y servicios.</p>
<h2>Resultados</h2>
<p>{C.OFERTAS_ADJUDICADAS} de las {C.OFERTAS_PREPARADAS} ofertas que hemos preparado fueron adjudicadas.</p>
<h2>Cuánto cuesta</h2>
<p>Cotizamos cada proceso según su tamaño y su dificultad. Si tu empresa licita seguido, tenemos iguala mensual. Escríbenos con el código del proceso y te respondemos con la cotización.</p>
<h2>Preguntas frecuentes</h2>
{''.join(f'<details><summary>{E(q)}</summary><p>{E(a)}</p></details>' for q, a in preguntas)}
{bloque_cta(wa_texto=s['wa'])}
<p>¿Buscas oportunidades? Mira las <a href="/licitaciones">obras abiertas</a> o lee la guía <a href="/guias/sobre-a-y-sobre-b">Sobre A y Sobre B: qué lleva cada uno</a>.</p>
"""
    servicio = {"@context": "https://schema.org", "@type": "Service", "name": s["nombre"],
                "serviceType": "Preparación de ofertas de licitaciones públicas",
                "provider": {"@id": url_abs("/#organizacion")},
                "areaServed": {"@type": "Country", "name": "República Dominicana"},
                "description": s["resumen"]}
    return pagina(
        "Preparación de ofertas de licitación (Sobre A y Sobre B) | LicitacionLab",
        "Te preparamos la oferta completa de tu licitación pública en República Dominicana: Sobre A, Sobre B, oferta técnica y presupuesto. Lista en 2 a 3 días.",
        s["ruta"], cuerpo, schemas=[servicio, _faq_schema(preguntas)],
        migas=[("Inicio", ruta_inicio()), (s["nombre"], s["ruta"])], wa_texto=s["wa"])


def pg_servicio_apu():
    s = C.SERVICIOS[1]
    cuerpo = f"""
<h1>Presupuestos y análisis de costos unitarios (APU) para licitaciones</h1>
<p>Preparamos el presupuesto del Sobre B de tu licitación de obra: en la hoja oficial de la institución, con un análisis de costos unitarios por cada partida y los formularios económicos que pida el pliego.</p>
<h2>Cómo lo hacemos</h2>
<ul>
<li><strong>Hoja oficial íntegra:</strong> usamos el presupuesto que publica la institución, con sus partidas, unidades y cantidades. Solo llenamos los precios.</li>
<li><strong>Un APU por partida:</strong> materiales, mano de obra y equipos con cantidades reales y precios de mercado.</li>
<li><strong>Coherencia total:</strong> un mismo insumo lleva un solo nombre y un solo precio en todo el presupuesto.</li>
<li><strong>Orden:</strong> los análisis van en el mismo orden que las partidas, para que el evaluador los revise rápido.</li>
<li><strong>Monto meta:</strong> si quieres llegar a un monto, ajustamos precios sin tocar las cantidades de los análisis.</li>
<li><strong>Rango de precios:</strong> revisamos que la oferta quede dentro del rango que permite el pliego.</li>
<li><strong>Auditoría final:</strong> sumas, partidas sin precio y coincidencia con el formulario de oferta económica.</li>
</ul>
<h2>Qué recibes</h2>
<p>El presupuesto en Excel en el formato de la institución, los análisis de costos unitarios, y los formularios del Sobre B listos para firmar y sellar.</p>
<h2>Preguntas frecuentes</h2>
{''.join(f'<details><summary>{E(q)}</summary><p>{E(a)}</p></details>' for q, a in C.FAQ_APU)}
{bloque_cta("¿Necesitas el presupuesto de una licitación?", "Envíanos el código del proceso y te cotizamos el presupuesto con APU.", s['wa'])}
<p>Lee la guía: <a href="/guias/presupuesto-de-licitacion-con-apu">Cómo hacer el presupuesto de una licitación con APU</a>.</p>
"""
    servicio = {"@context": "https://schema.org", "@type": "Service", "name": s["nombre"],
                "serviceType": "Presupuestos de obra y análisis de costos unitarios",
                "provider": {"@id": url_abs("/#organizacion")},
                "areaServed": {"@type": "Country", "name": "República Dominicana"}, "description": s["resumen"]}
    return pagina(
        "Presupuestos y análisis de costos unitarios (APU) para licitaciones | LicitacionLab",
        "Preparamos el presupuesto del Sobre B de tu licitación de obra en República Dominicana, con APU de materiales, mano de obra y equipos en la hoja oficial.",
        s["ruta"], cuerpo, schemas=[servicio, _faq_schema(C.FAQ_APU)],
        migas=[("Inicio", ruta_inicio()), (s["nombre"], s["ruta"])], wa_texto=s["wa"])


def pg_servicio_pliegos():
    s = C.SERVICIOS[2]
    cuerpo = f"""
<h1>Análisis de pliegos de licitación</h1>
<p>Antes de gastar tiempo y dinero en una oferta, conviene saber si puedes cumplir y si vale la pena participar. Leemos el pliego completo y te entregamos un informe claro.</p>
<h2>Qué revisamos</h2>
<ul>
<li>Datos generales: institución, modalidad, lotes, monto, plazo de ejecución y fechas clave.</li>
<li>Experiencia exigida a la empresa y al personal, y cómo se tiene que demostrar.</li>
<li>Requisitos financieros por lote: indicadores, líneas de crédito y montos.</li>
<li>Equipos mínimos, garantías y documentos que no se pueden subsanar.</li>
<li>Criterios de evaluación, puntaje y rango de precios permitido.</li>
<li>Requisitos poco comunes que puedan favorecer a un oferente en particular.</li>
</ul>
<h2>Qué recibes</h2>
<p>Un informe en Word y PDF con todo lo anterior y las alertas que tienes que atender antes de preparar la oferta.</p>
{bloque_cta("¿Quieres saber si te conviene participar?", "Envíanos el código del proceso y te cotizamos el análisis del pliego.", s['wa'])}
"""
    return pagina("Análisis de pliegos de licitación en República Dominicana | LicitacionLab",
                  "Leemos el pliego de tu licitación y te decimos qué piden, qué te puede descalificar y si te conviene participar. Informe en Word y PDF.",
                  s["ruta"], cuerpo, migas=[("Inicio", ruta_inicio()), (s["nombre"], s["ruta"])], wa_texto=s["wa"])


def pg_servicio_auditoria():
    s = C.SERVICIOS[3]
    cuerpo = f"""
<h1>Auditoría de ofertas de licitación</h1>
<p>Revisamos tu oferta antes de entregarla, con los mismos criterios que usan los peritos de las instituciones para descalificar. Te devolvemos la lista de lo que hay que corregir.</p>
<h2>Qué revisamos</h2>
<ul>
<li>Certificaciones vencidas o por vencer el día de la entrega (DGII, TSS, CODIA, RPE).</li>
<li>Formularios completos, firmados y sellados por quien tiene poder.</li>
<li>Garantía de seriedad: monto, vigencia y beneficiario.</li>
<li>Experiencia y personal contra lo que exige el pliego.</li>
<li>Presupuesto: hoja oficial íntegra, partidas sin precio, errores aritméticos y rango de precios.</li>
<li>Análisis de costos unitarios y cronograma coherentes con el presupuesto.</li>
</ul>
{bloque_cta("¿Ya tienes la oferta lista?", "Mándanos el proceso y te cotizamos la auditoría antes de que la entregues.", s['wa'])}
"""
    return pagina("Auditoría de ofertas de licitación antes de entregar | LicitacionLab",
                  "Revisamos tu oferta de licitación antes de entregarla con los criterios que usan los peritos para descalificar: documentos, formularios y presupuesto.",
                  s["ruta"], cuerpo, migas=[("Inicio", ruta_inicio()), (s["nombre"], s["ruta"])], wa_texto=s["wa"])


def pg_plataforma():
    cuerpo = f"""
<h1>Plataforma de alertas de licitaciones</h1>
<p>La plataforma de LicitacionLab vigila el portal de Compras Dominicanas y te avisa cuando sale un proceso de tu rubro. Así no te enteras tarde de una licitación que te convenía.</p>
<h2>Qué hace</h2>
<ul>
<li>Busca procesos abiertos de obras, bienes y servicios por rubro, institución, monto y fecha de cierre.</li>
<li>Te avisa con notificaciones cuando sale un proceso nuevo que coincide con tus intereses.</li>
<li>Te muestra la información de cada proceso y su historial.</li>
</ul>
<p><a class="btn" href="{url_app(medio='plataforma')}">Entrar a la plataforma</a></p>
{bloque_cta()}
"""
    return pagina("Plataforma de alertas de licitaciones públicas | LicitacionLab",
                  "Recibe alertas de licitaciones públicas de República Dominicana según tu rubro. Busca procesos abiertos por institución, monto y fecha de cierre.",
                  "/plataforma", cuerpo, migas=[("Inicio", ruta_inicio()), ("Plataforma", "/plataforma")])


def pg_fundador():
    persona = {"@context": "https://schema.org", "@type": "Person", "@id": url_abs("/ing-luis-antigua#persona"),
               "name": "Luis Antigua", "honorificPrefix": "Ing.", "jobTitle": "Ingeniero civil y fundador de LicitacionLab",
               "worksFor": {"@id": url_abs("/#organizacion")}, "url": url_abs("/ing-luis-antigua"),
               "knowsAbout": ["licitaciones públicas", "análisis de costos unitarios", "MS Project",
                              "Ley 340-06", "Ley 47-25", "Decreto 52-26", "normas MOPC", "normas CAASD", "normas INAPA"],
               "address": {"@type": "PostalAddress", "addressLocality": C.CIUDAD, "addressCountry": "DO"}}
    cuerpo = f"""
<h1>Ing. Luis Antigua, fundador de LicitacionLab</h1>
<p>Luis Antigua es ingeniero civil con muchos años de experiencia en proyectos de infraestructura pública dominicana con la CAASD, el INAPA, el MOPC y el MIVHED, y en consultoría de licitaciones.</p>
<h2>Especialidad</h2>
<ul>
<li>Presupuestos de obra con análisis de costos unitarios (APU).</li>
<li>Cronogramas y planes de trabajo en MS Project.</li>
<li>Normas técnicas del MOPC, la CAASD y el INAPA.</li>
<li>Ley de compras públicas: Ley 340-06, Ley 47-25 y Decreto 52-26.</li>
<li>Automatización de procesos con Excel, VBA y software propio.</li>
</ul>
<h2>Por qué fundó LicitacionLab</h2>
<p>Para que el trabajo de inteligencia de licitaciones que hacía a mano llegue a más empresas: encontrar a tiempo los procesos que convienen y preparar ofertas que cumplan, rápido y sin errores que descalifiquen.</p>
{bloque_cta()}
"""
    return pagina("Ing. Luis Antigua, fundador de LicitacionLab | Licitaciones públicas RD",
                  "Ingeniero civil con muchos años de experiencia en infraestructura pública dominicana (CAASD, INAPA, MOPC, MIVHED). Experto en presupuestos con APU y licitaciones.",
                  "/ing-luis-antigua", cuerpo, schemas=[persona], og_tipo="profile",
                  migas=[("Inicio", ruta_inicio()), ("Ing. Luis Antigua", "/ing-luis-antigua")])


def pg_faq():
    preguntas = C.FAQ_GENERAL + C.FAQ_OFERTAS + C.FAQ_APU
    cuerpo = f"""
<h1>Preguntas frecuentes sobre licitaciones y nuestros servicios</h1>
{''.join(f'<h2 style="font-size:20px">{E(q)}</h2><p>{E(a)}</p>' for q, a in preguntas)}
{bloque_cta()}
"""
    return pagina("Preguntas frecuentes sobre licitaciones públicas | LicitacionLab",
                  "Respuestas sobre licitaciones del Estado dominicano: Sobre A y Sobre B, requisitos, plazos, presupuestos con APU y cómo trabajamos.",
                  "/preguntas-frecuentes", cuerpo, schemas=[_faq_schema(preguntas)],
                  migas=[("Inicio", ruta_inicio()), ("Preguntas frecuentes", "/preguntas-frecuentes")])


def pg_contacto():
    cuerpo = f"""
<h1>Contacto</h1>
<p>La forma más rápida es WhatsApp. Escríbenos con el código del proceso y te respondemos con la cotización.</p>
<table>
<tr><th>WhatsApp</th><td><a href="{wa_link('Hola, quiero información sobre la preparación de ofertas de licitación.')}">{C.WHATSAPP_VISIBLE}</a></td></tr>
<tr><th>Correo</th><td><a href="mailto:{C.CORREO}">{C.CORREO}</a></td></tr>
<tr><th>Instagram</th><td><a href="{C.INSTAGRAM}">@licitacionlab</a></td></tr>
<tr><th>Ubicación</th><td>{C.CIUDAD}, Santo Domingo. Atendemos todo el país.</td></tr>
<tr><th>Empresa</th><td>{C.RAZON_SOCIAL}, RNC {C.RNC}</td></tr>
</table>
{bloque_cta()}
"""
    contacto = {"@context": "https://schema.org", "@type": "ContactPage", "url": url_abs("/contacto"),
                "about": {"@id": url_abs("/#organizacion")}}
    return pagina("Contacto | LicitacionLab", "Escríbenos por WhatsApp al 809-815-4457 o a l.antigua@licitacionlab.com para cotizar la preparación de tu oferta de licitación.",
                  "/contacto", cuerpo, schemas=[contacto], migas=[("Inicio", ruta_inicio()), ("Contacto", "/contacto")])


# ── Licitaciones ────────────────────────────────────────────────────────────
def _pg_lista(titulo_h1, titulo, descripcion, ruta, intro, procs, migas_nombre, extra=""):
    lista = {"@context": "https://schema.org", "@type": "ItemList", "name": titulo_h1,
             "itemListElement": [{"@type": "ListItem", "position": i + 1,
                                  "url": url_abs(f"/licitaciones/{slug_codigo(p['codigo_proceso'])}"),
                                  "name": titulo_bonito(p.get("titulo"))} for i, p in enumerate(procs[:50])]}
    hoy = fecha_txt(datetime.now(timezone.utc).isoformat())
    cuerpo = f"""
<h1>{E(titulo_h1)}</h1>
<p>{intro}</p>
<p class="meta">{len(procs)} procesos abiertos · Actualizado el {hoy} · Fuente: portal de Compras Dominicanas (DGCP)</p>
{lista_procesos(procs)}
{extra}
{bloque_cta('¿Te interesa alguno?', 'Te preparamos la oferta completa en 2 a 3 días. Envíanos el código del proceso por WhatsApp.')}
"""
    return pagina(titulo, descripcion, ruta, cuerpo, schemas=[lista],
                  migas=[("Inicio", ruta_inicio()), ("Licitaciones", "/licitaciones")] + ([(migas_nombre, ruta)] if ruta != "/licitaciones" else []))


def pg_licitaciones():
    procs = obras_abiertas()
    inst = " · ".join(f'<a href="/licitaciones/{k}">{v[0]}</a>' for k, v in C.INSTITUCIONES.items())
    extra = f"""<h2>Por institución</h2><p>{inst} · <a href="/licitaciones/ayuntamientos">Ayuntamientos</a></p>
<h2>Otras listas</h2><p><a href="/licitaciones/mipymes">Obras para MIPYMES</a> · <a href="/licitaciones/menos-de-5-millones">Obras de menos de RD$5 millones</a></p>
<p>¿Buscas bienes o servicios? Están todos en la <a href="{url_app(medio='lista')}">plataforma</a>.</p>"""
    return _pg_lista("Licitaciones de obras abiertas en República Dominicana",
                     "Licitaciones de obras abiertas en República Dominicana | LicitacionLab",
                     f"{len(procs)} licitaciones de obras públicas abiertas hoy en República Dominicana: monto, institución y fecha de cierre. Te preparamos la oferta.",
                     "/licitaciones",
                     "Procesos de obras públicas que están recibiendo ofertas ahora mismo en el portal de Compras Dominicanas, ordenados por fecha de cierre. Entra a cada uno para ver los detalles.",
                     procs, "Licitaciones", extra)


def pg_mipymes():
    procs = [p for p in obras_abiertas() if str(p.get("dirigido_mipymes") or "").strip().lower() in ("si", "sí", "true", "1")
             or "mipyme" in (p.get("titulo") or "").lower()]
    return _pg_lista("Licitaciones de obras para MIPYMES abiertas",
                     "Licitaciones de obras para MIPYMES en República Dominicana | LicitacionLab",
                     "Licitaciones de obras dirigidas a MIPYMES abiertas hoy en República Dominicana. Monto, institución y fecha de cierre.",
                     "/licitaciones/mipymes",
                     "Procesos de obras abiertos que están dirigidos a micro, pequeñas y medianas empresas, o que lo indican en el título.",
                     procs, "MIPYMES")


def pg_menos5():
    procs = [p for p in obras_abiertas() if 0 < float(p.get("monto_estimado") or 0) < 5_000_000]
    return _pg_lista("Licitaciones de obras de menos de RD$5 millones",
                     "Licitaciones de obras de menos de RD$5 millones abiertas | LicitacionLab",
                     "Obras públicas abiertas de menos de RD$5 millones en República Dominicana: ideales para empresas pequeñas y MIPYMES.",
                     "/licitaciones/menos-de-5-millones",
                     "Obras abiertas con monto estimado menor de RD$5 millones. La mayoría son comparaciones de precios y compras menores de ayuntamientos e instituciones: oportunidades reales para empresas pequeñas.",
                     procs, "Menos de RD$5 millones")


def pg_instituciones():
    filas = "".join(
        f'<tr><td><a href="/licitaciones/{k}">{v[0]}</a></td><td>{E(v[1])}</td><td>{E(v[2])}</td></tr>'
        for k, v in C.INSTITUCIONES.items())
    cuerpo = f"""
<h1>Licitaciones de obras por institución</h1>
<table><tr><th>Siglas</th><th>Institución</th><th>Qué licita</th></tr>{filas}
<tr><td><a href="/licitaciones/ayuntamientos">Ayuntamientos</a></td><td>Ayuntamientos y juntas distritales</td><td>Aceras, contenes, badenes, asfaltado, parques y obras municipales.</td></tr></table>
{bloque_cta()}"""
    return pagina("Licitaciones de obras por institución: MOPC, CAASD, INAPA, DIE | LicitacionLab",
                  "Licitaciones de obras abiertas por institución en República Dominicana: MOPC, CAASD, INAPA, MIVHED, DIE, MIDE, INDRHI, MIDEREC, CEIZTUR y ayuntamientos.",
                  "/licitaciones/instituciones", cuerpo,
                  migas=[("Inicio", ruta_inicio()), ("Licitaciones", "/licitaciones"), ("Por institución", "/licitaciones/instituciones")])


def pg_institucion(slug):
    if slug == "ayuntamientos":
        procs = [p for p in obras_abiertas() if re.search(r"ayuntamiento|junta distrital|junta municipal", (p.get("unidad_compra") or ""), re.I)]
        return _pg_lista("Licitaciones de obras de ayuntamientos y juntas distritales",
                         "Licitaciones de ayuntamientos abiertas en República Dominicana | LicitacionLab",
                         "Obras abiertas de ayuntamientos y juntas distritales de República Dominicana: aceras, contenes, asfaltado y más. Monto y fecha de cierre.",
                         "/licitaciones/ayuntamientos",
                         "Los ayuntamientos y juntas distritales licitan aceras, contenes, badenes, asfaltado, parques y otras obras municipales, muchas de monto pequeño.",
                         procs, "Ayuntamientos")
    siglas, nombre, desc = C.INSTITUCIONES[slug]
    todos = [p for p in abiertos() if (p.get("unidad_compra") or "").strip().lower() == nombre.lower()]
    obras = [p for p in todos if p.get("_obra")]
    otros = [p for p in todos if not p.get("_obra")]
    extra = ""
    if otros:
        extra = f"<h2>Bienes y servicios abiertos del {E(siglas)}</h2>{lista_procesos(otros[:20])}"
    return _pg_lista(f"Licitaciones del {siglas} abiertas",
                     f"Licitaciones {siglas} abiertas: obras y procesos | LicitacionLab",
                     f"Licitaciones abiertas del {siglas} ({nombre}): obras, montos y fechas de cierre. Te preparamos la oferta en 2 a 3 días.",
                     f"/licitaciones/{slug}", f"{E(desc)} Estos son sus procesos de obras abiertos ahora mismo.",
                     obras, siglas, extra)


def pg_proceso(p):
    codigo = p["codigo_proceso"]
    slug = slug_codigo(codigo)
    ruta = f"/licitaciones/{slug}"
    titulo = titulo_bonito(p.get("titulo"))
    inst = p.get("unidad_compra") or "la institución"
    cierre = _fecha(p.get("fecha_fin_recepcion_ofertas"))
    abierto = (p.get("estado_proceso") == "Proceso publicado") and cierre and cierre > datetime.now(TZ_RD)
    monto = monto_txt(p.get("monto_estimado"), p.get("divisa"))
    mipyme = es_mipyme(p)
    wa = f"Hola, quiero que me preparen la oferta del proceso {codigo}."
    filas = [
        ("Código", E(codigo)), ("Institución", E(inst)), ("Modalidad", E(p.get("modalidad") or "No indicada")),
        ("Monto estimado", E(monto)), ("Estado", "Recibiendo ofertas" if abierto else E(p.get("estado_proceso") or "Cerrado")),
        ("Publicado", E(fecha_txt(p.get("fecha_publicacion")))),
        ("Cierre de recepción de ofertas", f'<span class="cierra">{E(fecha_txt(p.get("fecha_fin_recepcion_ofertas"), True))}</span>'),
        ("Apertura de ofertas", E(fecha_txt(p.get("fecha_apertura_ofertas"), True))),
        ("Dirigido a MIPYMES", "Sí" if mipyme else "No indicado"),
    ]
    if p.get("duracion_contrato"):
        filas.append(("Duración del contrato", E(str(p["duracion_contrato"]))))
    if p.get("provincia"):
        filas.append(("Provincia", E(p["provincia"])))
    tabla = "".join(f"<tr><th>{k}</th><td>{v}</td></tr>" for k, v in filas)
    desc_proc = (p.get("descripcion") or "").strip()
    resumen = (f"{inst} publicó el proceso {codigo} bajo la modalidad {p.get('modalidad') or 'indicada en el pliego'}, "
               f"con un monto estimado de {monto}. ")
    resumen += (f"Recibe ofertas hasta el {fecha_txt(p.get('fecha_fin_recepcion_ofertas'), True)}".rstrip(".") + "." if abierto
                else "Este proceso ya no está recibiendo ofertas.")
    similares = [x for x in obras_abiertas() if x["codigo_proceso"] != codigo
                 and (x.get("unidad_compra") == p.get("unidad_compra"))][:5]
    if len(similares) < 5:
        similares += [x for x in obras_abiertas() if x["codigo_proceso"] != codigo and x not in similares][: 5 - len(similares)]
    cta = bloque_cta(f"Te preparamos la oferta del {codigo}",
                     "Sobre A y Sobre B completos en 2 a 3 días, con seguimiento hasta la adjudicación. Escríbenos y te enviamos la cotización.", wa) if abierto else ""
    portal = f'<a href="{E(p["url"])}" rel="nofollow noopener" target="_blank">Ver en el portal de Compras Dominicanas</a>' if p.get("url") else ""
    cuerpo = f"""
<div class="etqs" style="margin-top:22px"><span class="etq inst">{E(siglas_de(p))}</span>{f'<span class="etq">{E(p["modalidad"])}</span>' if p.get("modalidad") else ''}{'<span class="etq mip">MIPYME</span>' if mipyme else ''}</div>
<h1 style="margin-top:10px">{E(recortar(titulo, 180))}</h1>
<div class="ficha">
<div>Monto estimado<b>{E(monto)}</b></div>
<div class="{'rojo' if plazo_restante(p.get('fecha_fin_recepcion_ofertas'))[1] == 'urg' else ''}">{'Cierre' if abierto else 'Estado'}<b>{E(plazo_restante(p.get('fecha_fin_recepcion_ofertas'))[0] if abierto else 'Cerrado')}</b></div>
<div>Fecha de cierre<b>{E(fecha_txt(p.get('fecha_fin_recepcion_ofertas')))}</b></div>
<div>Institución<b>{E(siglas_de(p))}</b></div>
</div>
<p>{E(resumen)}</p>
{cta}
<h2>Datos del proceso</h2>
<table>{tabla}</table>
{f'<h2>Descripción</h2><p>{E(recortar(desc_proc, 1200))}</p>' if desc_proc and desc_proc.lower() != (p.get("titulo") or "").strip().lower() else ''}
<p>{portal}{' · ' if portal else ''}<a href="{url_app('proceso=' + quote(codigo), 'proceso')}">Ver análisis y alertas en la plataforma</a></p>
<h2>Antes de ofertar</h2>
<ul>
<li>Revisa que tu RPE esté activo y tenga el rubro del proceso.</li>
<li>Confirma que tus certificaciones de la DGII, la TSS y el CODIA estén vigentes el día de la entrega.</li>
<li>Lee en el pliego la experiencia, el personal y los requisitos financieros que piden, y lo que no se puede subsanar.</li>
</ul>
<p>¿Quieres saber si te conviene? Hacemos el <a href="/analisis-de-pliegos">análisis del pliego</a>.</p>
<h2>{'Otras obras abiertas' if similares else ''}</h2>
{lista_procesos(similares) if similares else ''}
<p class="nota">Información tomada del portal de Compras Dominicanas (DGCP). Verifica siempre las fechas y requisitos en el pliego oficial y sus enmiendas.</p>
"""
    desc = recortar(f"{codigo}. {inst}. Monto estimado {monto}. "
                    + (f"Cierra el {fecha_txt(p.get('fecha_fin_recepcion_ofertas'))}. " if abierto else "Proceso cerrado. ")
                    + "Te preparamos la oferta en 2 a 3 días.", 158)
    titulo_meta = recortar(f"{codigo}: {titulo}", 62) + " | LicitacionLab"
    indexable = bool(abierto or p.get("_obra"))
    web = {"@context": "https://schema.org", "@type": "WebPage", "name": titulo, "url": url_abs(ruta),
           "datePublished": p.get("fecha_publicacion"), "inLanguage": "es-DO",
           "about": {"@type": "GovernmentService", "name": titulo, "identifier": codigo,
                     "provider": {"@type": "GovernmentOrganization", "name": inst},
                     "areaServed": {"@type": "Country", "name": "República Dominicana"}}}
    return pagina(titulo_meta, desc, ruta, cuerpo, schemas=[web], noindex=not indexable, wa_texto=wa,
                  migas=[("Inicio", ruta_inicio()), ("Licitaciones", "/licitaciones"), (codigo, ruta)])


# ── Datos ───────────────────────────────────────────────────────────────────
def pg_datos():
    d = datos_obras()
    if not d:
        cuerpo = "<h1>Datos de licitaciones de obras</h1><p>Estamos calculando los datos. Vuelve en unos minutos.</p>"
        return pagina("Datos de licitaciones de obras en República Dominicana | LicitacionLab",
                      "Estadísticas propias de las licitaciones de obras en República Dominicana.", "/datos", cuerpo, noindex=True)
    fecha_calc = fecha_txt(d["calculado"])
    inst = "".join(f"<tr><td>{E(n)}</td><td>{c:,}</td></tr>" for n, c in d["top_instituciones"])
    mods = "".join(f"<tr><td>{E(n)}</td><td>{c:,}</td></tr>" for n, c in d["modalidades"])
    dataset = {"@context": "https://schema.org", "@type": "Dataset",
               "name": "Licitaciones de obras públicas en República Dominicana, últimos 12 meses",
               "description": "Estadísticas de LicitacionLab sobre procesos de obras publicados en el portal de Compras Dominicanas.",
               "creator": {"@id": url_abs("/#organizacion")}, "dateModified": d["calculado"],
               "spatialCoverage": "República Dominicana", "isAccessibleForFree": True, "url": url_abs("/datos")}
    cuerpo = f"""
<h1>Datos de licitaciones de obras en República Dominicana</h1>
<p>Estadísticas propias de LicitacionLab sobre los procesos de obras publicados en el portal de Compras Dominicanas en los últimos 12 meses. Calculado el {fecha_calc}. Puedes citar estos datos mencionando a LicitacionLab como fuente.</p>
<div class="datos3">
<div class="dato"><b>{d['obras']:,}</b>procesos de obras publicados en 12 meses</div>
<div class="dato"><b>{d['pct_menos5']}%</b>de las obras con monto cuesta menos de RD$5 millones</div>
<div class="dato"><b>{d['pct_menos15']}%</b>cuesta menos de RD$15 millones</div>
<div class="dato"><b>{E(monto_txt(d['monto_total']))}</b>suma de los montos estimados</div>
</div>
<h2>Lo que dicen los números</h2>
<p>De {d['obras_con_monto']:,} obras con monto publicado, {d['menos5']:,} ({d['pct_menos5']}%) cuestan menos de RD$5 millones. La mayor parte de la obra pública dominicana se reparte en procesos pequeños, al alcance de empresas pequeñas y MIPYMES que tengan sus documentos al día.</p>
<h2>Instituciones con más procesos de obras</h2>
<table><tr><th>Institución</th><th>Procesos de obras</th></tr>{inst}</table>
<h2>Procesos de obras por modalidad</h2>
<table><tr><th>Modalidad</th><th>Procesos</th></tr>{mods}</table>
<h2>Método</h2>
<p>Tomamos los {d['procesos_revisados']:,} procesos publicados en el portal de Compras Dominicanas (DGCP) desde el {fecha_txt(d['desde'])}, registrados por la plataforma de LicitacionLab. Clasificamos como obra los procesos que el portal marca como obras y, cuando no lo indica, los que por su título son construcción, remodelación, rehabilitación, aceras, contenes, asfaltado, acueductos, alcantarillados y trabajos similares; excluimos mantenimiento de equipos y compras de materiales. Los montos son los estimados que publica cada institución. Los datos se recalculan cada día.</p>
{bloque_cta()}
"""
    return pagina("Datos de licitaciones de obras en República Dominicana | LicitacionLab",
                  f"El {d['pct_menos5']}% de las obras públicas dominicanas cuesta menos de RD$5 millones. Estadísticas propias de licitaciones de obras de los últimos 12 meses.",
                  "/datos", cuerpo, schemas=[dataset], migas=[("Inicio", ruta_inicio()), ("Datos", "/datos")])


# ── Guías ───────────────────────────────────────────────────────────────────
def pg_guias():
    items = "".join(f'<div class="card"><h3><a href="/guias/{g["slug"]}">{E(g["titulo"])}</a></h3><p>{E(g["descripcion"])}</p></div>' for g in GUIAS)
    cuerpo = f"<h1>Guías de licitaciones públicas</h1><p>Guías prácticas para participar y ganar en las licitaciones del Estado dominicano.</p><div class=\"grid\">{items}</div>{bloque_cta()}"
    return pagina("Guías de licitaciones públicas en República Dominicana | LicitacionLab",
                  "Guías prácticas sobre licitaciones del Estado dominicano: Sobre A y Sobre B, presupuestos con APU y requisitos para participar.",
                  "/guias", cuerpo, migas=[("Inicio", ruta_inicio()), ("Guías", "/guias")])


def pg_guia(g):
    ruta = f"/guias/{g['slug']}"
    art = {"@context": "https://schema.org", "@type": "Article", "headline": g["titulo"], "description": g["descripcion"],
           "datePublished": g["fecha"], "dateModified": g.get("modificado", g["fecha"]), "inLanguage": "es-DO",
           "author": {"@type": "Person", "@id": url_abs("/ing-luis-antigua#persona"), "name": "Luis Antigua", "url": url_abs("/ing-luis-antigua")},
           "publisher": {"@id": url_abs("/#organizacion")}, "mainEntityOfPage": url_abs(ruta),
           "image": url_abs("/static/og-licitacionlab.png")}
    otras = "".join(f'<li><a href="/guias/{o["slug"]}">{E(o["titulo"])}</a></li>' for o in GUIAS if o["slug"] != g["slug"])
    cuerpo = f"""<article class="art">
<h1 style="margin-top:22px">{E(g['titulo'])}</h1>
<p class="meta">Por <a href="/ing-luis-antigua">Ing. Luis Antigua</a> · {fecha_txt(g['fecha'] + 'T12:00:00+00:00')}</p>
{g['cuerpo']}
</article>
{bloque_cta()}
{f'<h2>Otras guías</h2><ul>{otras}</ul>' if otras else ''}"""
    return pagina(recortar(g["titulo"], 62) + " | LicitacionLab", g["descripcion"], ruta, cuerpo, schemas=[art], og_tipo="article",
                  migas=[("Inicio", ruta_inicio()), ("Guías", "/guias"), (recortar(g["titulo"], 50), ruta)])


# ════════════════════════════════════════════════════════════════════════════
# robots.txt, sitemap.xml y llms.txt
# ════════════════════════════════════════════════════════════════════════════
def robots_txt(host: str) -> str:
    if host in HOSTS_RAIZ or host == host_publico():
        return (f"User-agent: *\nAllow: /\nDisallow: /api/\nDisallow: /frontend/\nDisallow: /analisis/\n"
                f"Disallow: /closer/\nDisallow: /agente-social/\nDisallow: /test\n\nSitemap: {url_abs('/sitemap.xml')}\n")
    # app.licitacionlab.com cuando la web pública ya vive en el dominio raíz
    return (f"User-agent: *\nAllow: /$\nDisallow: /api/\nDisallow: /frontend/\nDisallow: /analisis/\n"
            f"Disallow: /closer/\nDisallow: /agente-social/\nDisallow: /test\n\nSitemap: {url_abs('/sitemap.xml')}\n")


def sitemap_xml() -> str:
    hoy = datetime.now(TZ_RD).date().isoformat()
    urls = [(ruta_inicio(), "daily", "1.0", hoy)]
    urls += [(s["ruta"], "monthly", "0.9", hoy) for s in C.SERVICIOS]
    urls += [("/licitaciones", "hourly", "0.9", hoy), ("/licitaciones/mipymes", "daily", "0.8", hoy),
             ("/licitaciones/menos-de-5-millones", "daily", "0.8", hoy), ("/licitaciones/instituciones", "weekly", "0.6", hoy),
             ("/licitaciones/ayuntamientos", "daily", "0.7", hoy)]
    urls += [(f"/licitaciones/{k}", "daily", "0.7", hoy) for k in C.INSTITUCIONES]
    urls += [("/datos", "daily", "0.8", hoy), ("/guias", "weekly", "0.7", hoy)]
    urls += [(f"/guias/{g['slug']}", "monthly", "0.8", g.get("modificado", g["fecha"])) for g in GUIAS]
    urls += [("/plataforma", "monthly", "0.6", hoy), ("/ing-luis-antigua", "monthly", "0.6", hoy),
             ("/preguntas-frecuentes", "monthly", "0.7", hoy), ("/contacto", "yearly", "0.5", hoy)]
    vistos = set()
    for p in obras_abiertas() + obras_indexables():
        s = slug_codigo(p["codigo_proceso"])
        if s in vistos:
            continue
        vistos.add(s)
        f = (_fecha(p.get("fecha_enmienda")) or _fecha(p.get("fecha_publicacion")))
        urls.append((f"/licitaciones/{s}", "weekly", "0.6", f.date().isoformat() if f else hoy))
    cuerpo = "".join(f"<url><loc>{E(url_abs(r))}</loc><lastmod>{m}</lastmod><changefreq>{c}</changefreq><priority>{pr}</priority></url>"
                     for r, c, pr, m in urls)
    return f'<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">{cuerpo}</urlset>'


def llms_txt() -> str:
    d = datos_obras()
    dato = (f"- {d['pct_menos5']}% de las obras públicas con monto publicadas en los últimos 12 meses cuesta menos de RD$5 millones "
            f"({d['menos5']:,} de {d['obras_con_monto']:,}; cálculo de LicitacionLab, {fecha_txt(d['calculado'])}). Fuente: {url_abs('/datos')}\n") if d else ""
    return f"""# LicitacionLab

> LicitacionLab ({C.RAZON_SOCIAL}, RNC {C.RNC}) prepara ofertas de licitaciones públicas en República Dominicana: Sobre A, Sobre B, oferta técnica, presupuestos con análisis de costos unitarios (APU), análisis de pliegos y auditoría de ofertas. Entrega la oferta completa en 2 a 3 días desde que tiene la información del cliente (ciertas restricciones aplican) y da seguimiento hasta la adjudicación. Con base en {C.CIUDAD}, Santo Domingo; atiende todo el país.

Fundador: Ing. Luis Antigua, ingeniero civil con muchos años de experiencia en infraestructura pública dominicana (CAASD, INAPA, MOPC, MIVHED). Resultado: {C.OFERTAS_ADJUDICADAS} de {C.OFERTAS_PREPARADAS} ofertas preparadas fueron adjudicadas.
Contacto: WhatsApp {C.WHATSAPP_VISIBLE} (+1 809 815 4457), {C.CORREO}, Instagram @licitacionlab.
Para quién: constructoras, ingenieros personas físicas y MIPYMES que participan en licitaciones de obras, bienes y servicios del Estado dominicano.

## Servicios
{chr(10).join(f"- [{s['nombre']}]({url_abs(s['ruta'])}): {s['resumen']}" for s in C.SERVICIOS)}
- [Plataforma de alertas]({url_abs('/plataforma')}): avisa cuando sale un proceso del rubro del usuario.

## Licitaciones abiertas
- [Obras abiertas]({url_abs('/licitaciones')}): una página por proceso, con monto, institución y fecha de cierre.
- [Por institución]({url_abs('/licitaciones/instituciones')})
- [Para MIPYMES]({url_abs('/licitaciones/mipymes')})
- [Menos de RD$5 millones]({url_abs('/licitaciones/menos-de-5-millones')})

## Datos propios
{dato}- [Datos de licitaciones de obras]({url_abs('/datos')})

## Guías
{chr(10).join(f"- [{g['titulo']}]({url_abs('/guias/' + g['slug'])}): {g['descripcion']}" for g in GUIAS)}
- [Preguntas frecuentes]({url_abs('/preguntas-frecuentes')})
"""


# ════════════════════════════════════════════════════════════════════════════
# Router y middleware
# ════════════════════════════════════════════════════════════════════════════
router = APIRouter(include_in_schema=False)


@router.get("/web")
def r_web(request: Request):
    if raiz_activa():
        return RedirectResponse(url_abs("/"), status_code=301)
    return _html(pg_inicio())


@router.get("/preparacion-de-ofertas-de-licitacion")
def r_ofertas():
    return _html(pg_servicio_ofertas(), cache=3600)


@router.get("/presupuestos-y-apu-para-licitaciones")
def r_apu():
    return _html(pg_servicio_apu(), cache=3600)


@router.get("/analisis-de-pliegos")
def r_pliegos():
    return _html(pg_servicio_pliegos(), cache=3600)


@router.get("/auditoria-de-ofertas")
def r_auditoria():
    return _html(pg_servicio_auditoria(), cache=3600)


@router.get("/plataforma")
def r_plataforma():
    return _html(pg_plataforma(), cache=3600)


@router.get("/ing-luis-antigua")
def r_fundador():
    return _html(pg_fundador(), cache=3600)


@router.get("/preguntas-frecuentes")
def r_faq():
    return _html(pg_faq(), cache=3600)


@router.get("/contacto")
def r_contacto():
    return _html(pg_contacto(), cache=3600)


@router.get("/licitaciones")
def r_licitaciones():
    return _html(pg_licitaciones(), cache=900)


@router.get("/licitaciones/{slug}")
def r_licitacion(slug: str):
    slug = slug.lower().strip("/")
    if slug == "mipymes":
        return _html(pg_mipymes(), cache=900)
    if slug == "menos-de-5-millones":
        return _html(pg_menos5(), cache=900)
    if slug == "instituciones":
        return _html(pg_instituciones(), cache=3600)
    if slug in C.INSTITUCIONES or slug == "ayuntamientos":
        return _html(pg_institucion(slug), cache=900)
    p = proceso_por_slug(slug)
    if not p:
        cuerpo = (f"<h1>No encontramos ese proceso</h1><p>Puede que el código esté mal escrito o que el proceso sea muy antiguo. "
                  f"Busca en las <a href=\"/licitaciones\">obras abiertas</a> o escríbenos por WhatsApp.</p>{bloque_cta()}")
        return _html(pagina("Proceso no encontrado | LicitacionLab", "Proceso no encontrado.", f"/licitaciones/{slug}", cuerpo, noindex=True),
                     status=404, cache=300)
    return _html(pg_proceso(p), cache=900)


@router.get("/datos")
def r_datos():
    return _html(pg_datos(), cache=3600)


@router.get("/guias")
def r_guias():
    return _html(pg_guias(), cache=3600)


@router.get("/guias/{slug}")
def r_guia(slug: str):
    g = next((g for g in GUIAS if g["slug"] == slug), None)
    if not g:
        raise HTTPException(status_code=404)
    return _html(pg_guia(g), cache=3600)


@router.get("/robots.txt")
def r_robots(request: Request):
    return PlainTextResponse(robots_txt(_host(request)), headers={"Cache-Control": "public, max-age=3600"})


@router.get("/sitemap.xml")
def r_sitemap():
    return Response(sitemap_xml(), media_type="application/xml", headers={"Cache-Control": "public, max-age=3600"})


@router.get("/llms.txt")
def r_llms():
    return PlainTextResponse(llms_txt(), headers={"Cache-Control": "public, max-age=3600"})


async def middleware_dominios(request: Request, call_next):
    """Reparte las visitas entre la web pública y la app según el dominio."""
    host = _host(request)
    path = request.url.path
    if request.method not in ("GET", "HEAD"):
        return await call_next(request)
    if host == "www.licitacionlab.com":
        destino = f"https://licitacionlab.com{path}" + (f"?{request.url.query}" if request.url.query else "")
        return RedirectResponse(destino, status_code=301)
    if host == "licitacionlab.com":
        q = request.query_params
        if path == "/" and ("proceso" in q or "ref" in q):
            # Enlaces viejos de la app (?proceso=, ?ref=) siguen llevando a la app
            return RedirectResponse(f"https://{APP_HOST}/?{request.url.query}", status_code=302)
        if path == "/":
            return _html(pg_inicio())
        if path == "/web":
            return RedirectResponse("https://licitacionlab.com/", status_code=301)
        if not (es_ruta_publica(path) or path.startswith(("/static/", "/robots.txt", "/sitemap.xml", "/llms.txt", "/favicon"))):
            # Cualquier otra ruta (la app, la API) se atiende en app.licitacionlab.com
            if not path.startswith("/api/"):
                destino = f"https://{APP_HOST}{path}" + (f"?{request.url.query}" if request.url.query else "")
                return RedirectResponse(destino, status_code=302)
    elif host == APP_HOST and raiz_activa() and es_ruta_publica(path):
        destino = url_abs("/" if path == "/web" else path) + (f"?{request.url.query}" if request.url.query else "")
        return RedirectResponse(destino, status_code=301)
    return await call_next(request)


def instalar(app, supabase_cliente):
    """Conecta la web pública a la app de FastAPI."""
    global _sb
    _sb = supabase_cliente
    app.middleware("http")(middleware_dominios)
    app.include_router(router)
    threading.Thread(target=_precargar, daemon=True).start()
