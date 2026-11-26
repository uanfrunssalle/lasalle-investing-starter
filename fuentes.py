"""Descarga de fuentes complementarias a carpetas raw nuevas e inmutables.

Fuentes (detalle, límites y condiciones en docs/fuentes.md):
- alphavantage: precios diarios (TIME_SERIES_DAILY, segunda fuente para validar Yahoo) o
  histórico de fechas de resultados (EARNINGS, con el ADR de las europeas).
- finnhub: calendario de resultados (futuro y último mes) y noticias por empresa (EE. UU.).
- marketaux: noticias de las acciones europeas (incluye sentimiento por entidad).
- gdelt: ficheros diarios v1 de eventos geopolíticos (sin clave), comprobados con el md5 publicado.

Mismas garantías que download.py:
- Se escribe en lake/raw/<fuente>/.tmp-<run>/ y solo se renombra a <run>/ cuando todo ha ido
  bien y el manifest.json está completo. Si algo falla, la carpeta va a _fallidas/<run>/ con
  manifest_fallido.json y el proceso termina con código 1. Nunca queda raw sin manifest.
- La respuesta se guarda literal (bytes) con URL, fecha, SHA-256, proveedor y parámetros.
- Las claves se leen de .env o del entorno y NUNCA se escriben: en el manifest la URL lleva
  el parámetro secreto enmascarado (***) y los mensajes de error se sanean.

Uso (desde la raíz del repo):
    uv run python fuentes.py alphavantage                      # precios diarios
    uv run python fuentes.py alphavantage --funcion EARNINGS --tickers SAP.DE ASML.AS
    uv run python fuentes.py finnhub resultados
    uv run python fuentes.py finnhub noticias
    uv run python fuentes.py marketaux
    uv run python fuentes.py gdelt --dias 7
"""
import argparse
import hashlib
import io
import json
import os
import re
import shutil
import sys
import time as time_module
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from common import ROOT, save_json, utc_now

USER_AGENT = "LaSalleCourse/1.0 (proyecto academico)"
PARAMETROS_SECRETOS = ("apikey", "api_token", "token")
VARIABLES_SECRETAS = ("ALPHAVANTAGE_API_KEY", "FINNHUB_API_KEY", "MARKETAUX_API_TOKEN")
REINTENTOS = 4
ESPERA_BASE = 2  # 2 s, 4 s, 8 s
PROVEEDORES = {"alphavantage": "Alpha Vantage", "finnhub": "Finnhub", "marketaux": "Marketaux",
               "gdelt": "GDELT Project"}
AV_URL = "https://www.alphavantage.co/query"
FINNHUB_URL = "https://finnhub.io/api/v1/"
MARKETAUX_URL = "https://api.marketaux.com/v1/news/all"
TOPE_FINNHUB_NOTICIAS = 240  # cerca del máximo (~250) que devuelve company-news: posible truncado


class FuenteError(RuntimeError):
    """Error de descarga de una fuente."""


class NoReintentable(FuenteError):
    """Respuesta definitiva (símbolo sin datos, función premium...): reintentar no sirve."""


class CuotaAgotada(NoReintentable):
    """El proveedor indica que se ha agotado la cuota: se para para no gastar más llamadas."""


# --------------------------------------------------------------------------- secretos

def cargar_env(path=ROOT / ".env"):
    """Carga KEY=VALOR de .env sin pisar variables ya definidas (sin dependencias nuevas)."""
    path = Path(path)
    if not path.exists():
        return
    for linea in path.read_text(encoding="utf-8").splitlines():
        linea = linea.strip()
        if not linea or linea.startswith("#") or "=" not in linea:
            continue
        nombre, valor = linea.split("=", 1)
        valor = valor.strip().strip('"').strip("'")
        if valor:
            os.environ.setdefault(nombre.strip(), valor)


def clave(nombre):
    valor = os.environ.get(nombre, "").strip()
    if not valor:
        raise FuenteError(f"Falta la variable {nombre} (defínela en .env o en el entorno).")
    return valor


def enmascarar(url):
    """Sustituye el valor de los parámetros secretos de la URL por ***."""
    partes = urllib.parse.urlsplit(url)
    pares = urllib.parse.parse_qsl(partes.query, keep_blank_values=True)
    limpios = [(k, "***" if k.lower() in PARAMETROS_SECRETOS else v) for k, v in pares]
    return urllib.parse.urlunsplit(partes._replace(query=urllib.parse.urlencode(limpios, safe="*")))


def sanear(texto):
    """Quita de un texto cualquier valor secreto conocido (para errores y avisos)."""
    texto = str(texto)
    for nombre in VARIABLES_SECRETAS:
        valor = os.environ.get(nombre)
        if valor and len(valor) >= 4:
            texto = texto.replace(valor, "***")
    return re.sub(r"(?i)((?:apikey|api_token|token)=)[^&\s'\"]+", r"\1***", texto)


# --------------------------------------------------------------------------- red

def obtener(url, cabeceras=None, validar=None, reintentos=REINTENTOS, espera=ESPERA_BASE,
            dormir=time_module.sleep, timeout=60):
    """GET con reintentos. Devuelve (bytes, intentos, cabeceras_respuesta).

    ``validar(body)`` puede lanzar NoReintentable/CuotaAgotada (se propaga sin reintentar) o
    ValueError (se reintenta). Los 4xx que no son 429 no se reintentan.
    """
    ultimo = None
    for intento in range(1, reintentos + 1):
        try:
            peticion = urllib.request.Request(url, headers=dict({"User-Agent": USER_AGENT}, **(cabeceras or {})))
            with urllib.request.urlopen(peticion, timeout=timeout) as respuesta:
                cuerpo = respuesta.read()
                cabeceras_resp = {k.lower(): v for k, v in respuesta.headers.items()}
            if validar is not None:
                validar(cuerpo)
            return cuerpo, intento, cabeceras_resp
        except NoReintentable:
            raise
        except urllib.error.HTTPError as error:
            ultimo = NoReintentable(f"HTTP {error.code}") if error.code in (401, 403) else error
            if error.code in (401, 403):
                raise ultimo
            if 400 <= error.code < 500 and error.code != 429:
                break
        except (urllib.error.URLError, TimeoutError, ConnectionError, ValueError) as error:
            ultimo = error
        if intento < reintentos:
            dormir(espera * 2 ** (intento - 1))
    raise ultimo


# --------------------------------------------------------------------------- raw atómico

def renombrar(origen, destino, intentos=10, dormir=time_module.sleep):
    """Rename atómico. En Windows el antivirus puede bloquear un momento los ficheros recién
    escritos (PermissionError): se reintenta con espera creciente."""
    for intento in range(1, intentos + 1):
        try:
            return Path(origen).rename(destino)
        except PermissionError:
            if intento == intentos:
                raise
            dormir(0.5 * intento)


class EjecucionRaw:
    """Carpeta raw atómica: .tmp-<run> -> <run> (completa) o _fallidas/<run> (con fallos)."""

    def __init__(self, fuente, dataset, parametros=None, salida=None):
        self.fuente, self.dataset = fuente, dataset
        self.proveedor = PROVEEDORES.get(fuente, fuente)
        self.base = Path(salida) if salida else ROOT / "lake" / "raw" / fuente
        self.run = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
        self.temporal = self.base / f".tmp-{self.run}"  # mismo disco: el rename final es atómico
        self.parametros = parametros or {}
        self.entradas, self.fallos, self.avisos, self.omitidos = [], [], [], []

    def __enter__(self):
        self.temporal.mkdir(parents=True, exist_ok=False)
        return self

    def __exit__(self, *exc):
        if self.temporal.exists():  # error inesperado: no dejar carpetas a medias
            shutil.rmtree(self.temporal, ignore_errors=True)
        return False

    def guardar(self, nombre, cuerpo, url, **extra):
        ruta = self.temporal / nombre
        ruta.write_bytes(cuerpo)  # respuesta literal, antes de transformar
        entrada = {"file": nombre, "url": enmascarar(url), "provider": self.proveedor,
                   "downloaded_at": utc_now(), "sha256": hashlib.sha256(cuerpo).hexdigest(),
                   "bytes": len(cuerpo)}
        entrada.update(extra)
        self.entradas.append(entrada)
        return entrada

    def fallo(self, url, error, **extra):
        registro = {"url": enmascarar(url) if url else None, "error": sanear(f"{type(error).__name__}: {error}")}
        registro.update(extra)
        self.fallos.append(registro)

    def cerrar(self, **resumen):
        documento = {"source": self.proveedor, "fuente": self.fuente, "dataset": self.dataset, "run": self.run,
                     "created_at": utc_now(), "parametros": self.parametros, "files": self.entradas,
                     "omitidos": self.omitidos, "avisos": [sanear(a) for a in self.avisos],
                     "total_bytes": sum(e["bytes"] for e in self.entradas)}
        documento.update(resumen)
        if self.fallos:
            documento.update(status="fallido", failures=self.fallos)
            fallida = self.base / "_fallidas" / self.run  # fuera del patrón */manifest.json
            fallida.parent.mkdir(parents=True, exist_ok=True)
            save_json(self.temporal / "manifest_fallido.json", documento)
            renombrar(self.temporal, fallida)
            raise FuenteError(f"Descarga incompleta de {self.fuente} ({len(self.fallos)} fallos); detalle en {fallida}")
        documento["status"] = "completo"
        save_json(self.temporal / "manifest.json", documento)
        destino = self.base / self.run
        renombrar(self.temporal, destino)
        return destino / "manifest.json"


def cargar_config(path=ROOT / "config_fuentes.toml"):
    import tomllib

    return tomllib.loads(Path(path).read_text(encoding="utf-8"))


def hoy_utc():
    return datetime.now(timezone.utc).date()


def _json(cuerpo):
    try:
        return json.loads(cuerpo)
    except ValueError as error:
        raise ValueError(f"respuesta no es JSON: {error}")


# --------------------------------------------------------------------------- Alpha Vantage

def validar_alphavantage(funcion):
    def validar(cuerpo):
        datos = _json(cuerpo)
        aviso = datos.get("Information") or datos.get("Note") if isinstance(datos, dict) else None
        if aviso:
            texto = aviso.lower()
            if "sparingly" in texto or "per second" in texto:  # ráfaga (1 llamada/s): se reintenta con espera
                raise ValueError(sanear(aviso))
            if "per day" in texto:  # "...standard API rate limit is 25 requests per day..."
                raise CuotaAgotada(sanear(aviso))
            if "premium" in texto:  # función o parámetro de pago
                raise NoReintentable(sanear(aviso))
            raise ValueError(sanear(aviso))  # p. ej. "1 request per second": se reintenta con espera
        if isinstance(datos, dict) and datos.get("Error Message"):
            raise NoReintentable(sanear(datos["Error Message"]))
        clave_datos = "Time Series (Daily)" if funcion == "TIME_SERIES_DAILY" else "quarterlyEarnings"
        if not isinstance(datos, dict) or not datos.get(clave_datos):
            raise NoReintentable(f"respuesta sin '{clave_datos}' (símbolo sin datos)")
    return validar


def describir_alphavantage(funcion, datos):
    if funcion == "TIME_SERIES_DAILY":
        fechas = sorted(datos["Time Series (Daily)"])
        meta = datos.get("Meta Data", {})
        return {"first_session": fechas[0], "last_session": fechas[-1], "sessions": len(fechas),
                "time_zone": meta.get("5. Time Zone"), "last_refreshed": meta.get("3. Last Refreshed")}
    trimestres = datos["quarterlyEarnings"]
    fechas = sorted(t.get("reportedDate") for t in trimestres if t.get("reportedDate"))
    return {"quarters": len(trimestres), "first_report": fechas[0] if fechas else None,
            "last_report": fechas[-1] if fechas else None}


def descargar_alphavantage(tickers, config, funcion="TIME_SERIES_DAILY", salida=None, obtener_fn=obtener,
                           dormir=time_module.sleep):
    if funcion not in ("TIME_SERIES_DAILY", "EARNINGS"):
        raise ValueError("funcion debe ser TIME_SERIES_DAILY o EARNINGS")
    seccion = config["alphavantage"]
    api = clave("ALPHAVANTAGE_API_KEY")
    if funcion == "TIME_SERIES_DAILY":
        mapa, sin_cobertura = seccion["simbolos"], seccion.get("sin_cobertura", {})
    else:  # las fechas de resultados son las mismas en el ADR
        sin_cobertura = seccion.get("earnings_sin_cobertura", {})
        mapa = {t: config.get("adr", {}).get(t, t) for t in tickers if t not in sin_cobertura}
    parametros = {"function": funcion, "tickers": list(tickers)}
    if funcion == "TIME_SERIES_DAILY":
        parametros["outputsize"] = seccion.get("outputsize", "compact")
    with EjecucionRaw("alphavantage", funcion, parametros, salida) as ejecucion:
        pendientes, llamadas = list(tickers), 0
        while pendientes:
            ticker = pendientes.pop(0)
            simbolo = mapa.get(ticker)
            if not simbolo:
                ejecucion.omitidos.append({"ticker": ticker, "motivo": sin_cobertura.get(ticker, "sin símbolo configurado")})
                continue
            consulta = {"function": funcion, "symbol": simbolo, "apikey": api}
            if funcion == "TIME_SERIES_DAILY":
                consulta["outputsize"] = parametros["outputsize"]
            url = AV_URL + "?" + urllib.parse.urlencode(consulta)
            if llamadas:
                dormir(seccion.get("pausa_segundos", 1.5))  # también tras un fallo: límite de 1 llamada/s
            llamadas += 1
            try:
                cuerpo, intentos, _ = obtener_fn(url, validar=validar_alphavantage(funcion), dormir=dormir)
            except CuotaAgotada as error:
                ejecucion.fallo(url, error, ticker=ticker, simbolo_proveedor=simbolo)
                for resto in pendientes:  # no se gastan más llamadas
                    ejecucion.fallo(None, FuenteError("no intentado: cuota agotada"), ticker=resto)
                break
            except Exception as error:
                ejecucion.fallo(url, error, ticker=ticker, simbolo_proveedor=simbolo)
                continue
            ejecucion.guardar(f"{ticker}.json", cuerpo, url, ticker=ticker, simbolo_proveedor=simbolo,
                              parametros={k: v for k, v in consulta.items() if k != "apikey"}, attempts=intentos,
                              **describir_alphavantage(funcion, json.loads(cuerpo)))
        return ejecucion.cerrar()


# --------------------------------------------------------------------------- Finnhub

def validar_finnhub(dataset):
    def validar(cuerpo):
        datos = _json(cuerpo)
        if isinstance(datos, dict) and datos.get("error"):
            raise NoReintentable(sanear(datos["error"]))
        if dataset == "noticias" and not isinstance(datos, list):
            raise ValueError("company-news debe devolver una lista")
        if dataset == "resultados" and not isinstance((datos or {}).get("earningsCalendar"), list):
            raise ValueError("respuesta sin earningsCalendar")
    return validar


def descargar_finnhub(dataset, config, hoy=None, salida=None, obtener_fn=obtener, dormir=time_module.sleep):
    if dataset not in ("resultados", "noticias"):
        raise ValueError("dataset debe ser resultados o noticias")
    seccion, adr = config["finnhub"], config.get("adr", {})
    cabeceras = {"X-Finnhub-Token": clave("FINNHUB_API_KEY")}  # en cabecera: no aparece en la URL
    hoy = hoy or hoy_utc()
    pausa = seccion.get("pausa_segundos", 1.1)
    if dataset == "resultados":
        desde = hoy - timedelta(days=seccion.get("resultados_dias_atras", 365))
        hasta = hoy + timedelta(days=seccion.get("resultados_dias_adelante", 180))
        tickers = seccion["tickers_resultados"]
        peticiones = [(t, adr.get(t, t), desde, hasta, f"{t}.json") for t in tickers]
        ruta = "calendar/earnings"
    else:
        dias = seccion.get("dias_noticias", 30)
        desde, hasta = hoy - timedelta(days=dias), hoy - timedelta(days=1)  # días completos
        tickers = seccion["tickers_noticias"]
        peticiones = [(t, adr.get(t, t), d, d, f"{t}_{d.isoformat()}.json")
                      for t in tickers for d in (desde + timedelta(days=i) for i in range(dias))]
        ruta = "company-news"
    parametros = {"endpoint": ruta, "from": desde.isoformat(), "to": hasta.isoformat(), "tickers": list(tickers),
                  "adr": {t: adr[t] for t in tickers if t in adr}}
    with EjecucionRaw("finnhub", dataset, parametros, salida) as ejecucion:
        for numero, (ticker, simbolo, inicio, fin, nombre) in enumerate(peticiones):
            consulta = {"symbol": simbolo, "from": inicio.isoformat(), "to": fin.isoformat()}
            url = FINNHUB_URL + ruta + "?" + urllib.parse.urlencode(consulta)
            try:
                cuerpo, intentos, _ = obtener_fn(url, cabeceras=cabeceras, validar=validar_finnhub(dataset), dormir=dormir)
            except Exception as error:
                ejecucion.fallo(url, error, ticker=ticker, simbolo_proveedor=simbolo)
                continue
            datos = json.loads(cuerpo)
            extra = {"ticker": ticker, "simbolo_proveedor": simbolo, "parametros": consulta, "attempts": intentos}
            if dataset == "noticias":
                extra["n_registros"] = len(datos)
                if len(datos) >= TOPE_FINNHUB_NOTICIAS:
                    ejecucion.avisos.append(f"{ticker} {inicio}: {len(datos)} noticias, posible truncado del proveedor")
            else:
                eventos = datos["earningsCalendar"]
                extra["n_registros"] = len(eventos)
                extra["fechas"] = sorted(e.get("date") for e in eventos if e.get("date"))
            ejecucion.guardar(nombre, cuerpo, url, **extra)
            if numero < len(peticiones) - 1:
                dormir(pausa)
        return ejecucion.cerrar(n_registros=sum(e["n_registros"] for e in ejecucion.entradas))


# --------------------------------------------------------------------------- Marketaux

def validar_marketaux(cuerpo):
    datos = _json(cuerpo)
    if isinstance(datos, dict) and datos.get("error"):
        error = datos["error"]
        codigo = error.get("code", "") if isinstance(error, dict) else str(error)
        if "limit" in str(codigo).lower():
            raise CuotaAgotada(sanear(error))
        raise NoReintentable(sanear(error))
    if not isinstance(datos, dict) or not isinstance(datos.get("data"), list) or "meta" not in datos:
        raise ValueError("respuesta sin data/meta")


def descargar_marketaux(config, hoy=None, salida=None, obtener_fn=obtener, dormir=time_module.sleep):
    seccion = config["marketaux"]
    token = clave("MARKETAUX_API_TOKEN")
    hoy = hoy or hoy_utc()
    desde = hoy - timedelta(days=seccion.get("dias", 30))
    max_paginas, reserva = seccion.get("max_paginas_por_ticker", 12), seccion.get("reserva_llamadas", 10)
    parametros = {"endpoint": "news/all", "published_after": f"{desde.isoformat()}T00:00:00",
                  "published_before": f"{hoy.isoformat()}T00:00:00", "language": seccion.get("idioma", "en"),
                  "filter_entities": "true", "tickers": list(seccion["tickers"]), "max_paginas_por_ticker": max_paginas,
                  "simbolos": {t: seccion.get("simbolos", {}).get(t, [t]) for t in seccion["tickers"]}}
    with EjecucionRaw("marketaux", "noticias", parametros, salida) as ejecucion:
        parar = False
        for ticker in seccion["tickers"]:
            if parar:
                ejecucion.omitidos.append({"ticker": ticker, "motivo": "reserva de llamadas diaria alcanzada"})
                continue
            simbolos = ",".join(seccion.get("simbolos", {}).get(ticker, [ticker]))
            pagina = 1
            while pagina <= max_paginas:
                consulta = {"symbols": simbolos, "filter_entities": "true", "language": parametros["language"],
                            "published_after": parametros["published_after"],
                            "published_before": parametros["published_before"], "page": pagina, "api_token": token}
                url = MARKETAUX_URL + "?" + urllib.parse.urlencode(consulta)
                try:
                    cuerpo, intentos, cabeceras = obtener_fn(url, validar=validar_marketaux, dormir=dormir)
                except CuotaAgotada as error:
                    ejecucion.fallo(url, error, ticker=ticker, page=pagina)
                    parar = True
                    break
                except Exception as error:
                    ejecucion.fallo(url, error, ticker=ticker, page=pagina)
                    break
                meta = json.loads(cuerpo)["meta"]
                ejecucion.guardar(f"{ticker}_p{pagina:02d}.json", cuerpo, url, ticker=ticker, simbolo_proveedor=simbolos,
                                  page=pagina, attempts=intentos, n_registros=meta.get("returned"),
                                  found=meta.get("found"), limit=meta.get("limit"),
                                  parametros={k: v for k, v in consulta.items() if k != "api_token"},
                                  usage_remaining=cabeceras.get("x-usagelimit-remaining"))
                restantes = cabeceras.get("x-usagelimit-remaining")
                if restantes is not None and int(restantes) <= reserva:
                    ejecucion.avisos.append(f"Quedan {restantes} llamadas hoy (reserva {reserva}): se para la paginación.")
                    parar = True
                    break
                devueltos, limite, total = meta.get("returned") or 0, meta.get("limit") or 0, meta.get("found") or 0
                if devueltos < limite or pagina * max(limite, 1) >= total:
                    break
                if pagina == max_paginas:
                    ejecucion.avisos.append(f"{ticker}: {total} noticias encontradas, solo se piden {max_paginas} páginas.")
                pagina += 1
                dormir(seccion.get("pausa_segundos", 1.0))
            dormir(seccion.get("pausa_segundos", 1.0))
        return ejecucion.cerrar(n_registros=sum(e["n_registros"] or 0 for e in ejecucion.entradas))


# --------------------------------------------------------------------------- GDELT

def leer_md5sums(texto):
    """Fichero md5sums de GDELT: '<md5>  <nombre>' por línea."""
    resultado = {}
    for linea in texto.splitlines():
        partes = linea.split()
        if len(partes) == 2:
            resultado[partes[1]] = partes[0].lower()
    return resultado


def contar_zip(cuerpo):
    """Comprueba el ZIP y cuenta filas y bytes descomprimidos de su único CSV."""
    with zipfile.ZipFile(io.BytesIO(cuerpo)) as archivo:
        nombres = archivo.namelist()
        if len(nombres) != 1:
            raise ValueError(f"se esperaba un CSV dentro del zip y hay {len(nombres)}")
        filas = columnas = 0
        with archivo.open(nombres[0]) as csv:
            for linea in csv:
                filas += 1
                if filas == 1:
                    columnas = linea.count(b"\t") + 1
        return {"csv": nombres[0], "filas": filas, "columnas": columnas,
                "bytes_descomprimidos": archivo.getinfo(nombres[0]).file_size}


def descargar_gdelt(config, dias=None, hoy=None, salida=None, obtener_fn=obtener, dormir=time_module.sleep):
    seccion = config["gdelt"]
    base = seccion.get("base_url", "https://data.gdeltproject.org/events/")
    dias = dias or seccion.get("dias", 7)
    hoy = hoy or hoy_utc()
    fechas = [hoy - timedelta(days=i) for i in range(dias, 0, -1)]  # días completos hasta ayer
    parametros = {"dataset": "events v1 diario", "desde": fechas[0].isoformat(), "hasta": fechas[-1].isoformat(),
                  "dias": dias}
    with EjecucionRaw("gdelt", "events_v1_diario", parametros, salida) as ejecucion:
        url_md5 = base + "md5sums"
        try:
            cuerpo_md5, intentos, _ = obtener_fn(url_md5, dormir=dormir)
            ejecucion.guardar("md5sums", cuerpo_md5, url_md5, attempts=intentos, tipo="md5sums")
            md5s = leer_md5sums(cuerpo_md5.decode("utf-8", errors="replace"))
        except Exception as error:
            ejecucion.fallo(url_md5, error)
            md5s = {}
        for fecha in fechas:
            nombre = f"{fecha:%Y%m%d}.export.CSV.zip"
            url = base + nombre

            def validar(cuerpo, nombre=nombre):
                esperado = md5s.get(nombre)
                if esperado and hashlib.md5(cuerpo).hexdigest() != esperado:
                    raise ValueError("md5 distinto del publicado por GDELT (descarga corrupta)")
                contar_zip(cuerpo)

            try:
                cuerpo, intentos, _ = obtener_fn(url, validar=validar, dormir=dormir)
            except Exception as error:
                ejecucion.fallo(url, error, fecha=fecha.isoformat())
                continue
            ejecucion.guardar(nombre, cuerpo, url, tipo="events", fecha=fecha.isoformat(), attempts=intentos,
                              md5_publicado=md5s.get(nombre), md5_ok=bool(md5s.get(nombre)), **contar_zip(cuerpo))
        eventos = [e for e in ejecucion.entradas if e.get("tipo") == "events"]
        return ejecucion.cerrar(n_registros=sum(e["filas"] for e in eventos),
                                bytes_descomprimidos=sum(e["bytes_descomprimidos"] for e in eventos))


# --------------------------------------------------------------------------- CLI

def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--config", type=Path, default=ROOT / "config_fuentes.toml")
    sub = parser.add_subparsers(dest="fuente", required=True)
    av = sub.add_parser("alphavantage", help="Precios diarios o fechas de resultados de Alpha Vantage")
    av.add_argument("--funcion", choices=("TIME_SERIES_DAILY", "EARNINGS"), default="TIME_SERIES_DAILY")
    av.add_argument("--tickers", nargs="+", help="Tickers Yahoo (por defecto, los de config_fuentes.toml)")
    fh = sub.add_parser("finnhub", help="Calendario de resultados o noticias por empresa")
    fh.add_argument("dataset", choices=("resultados", "noticias"))
    sub.add_parser("marketaux", help="Noticias de las acciones europeas")
    gd = sub.add_parser("gdelt", help="Ficheros diarios de eventos GDELT v1")
    gd.add_argument("--dias", type=int, help="Días completos hasta ayer (por defecto, config_fuentes.toml)")
    return parser.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    cargar_env()
    config = cargar_config(args.config)
    try:
        if args.fuente == "alphavantage":
            por_defecto = (list(config["alphavantage"]["simbolos"]) + list(config["alphavantage"].get("sin_cobertura", {}))
                           if args.funcion == "TIME_SERIES_DAILY" else config["finnhub"]["tickers_resultados"])
            manifest = descargar_alphavantage(args.tickers or por_defecto, config, args.funcion)
        elif args.fuente == "finnhub":
            manifest = descargar_finnhub(args.dataset, config)
        elif args.fuente == "marketaux":
            manifest = descargar_marketaux(config)
        else:
            manifest = descargar_gdelt(config, args.dias)
    except FuenteError as error:
        print(f"ERROR: {sanear(error)}", file=sys.stderr)
        return 1
    documento = json.loads(Path(manifest).read_text(encoding="utf-8"))
    print(f"Raw conservado en {manifest.parent} ({len(documento['files'])} ficheros, "
          f"{documento['total_bytes']} bytes, omitidos: {len(documento['omitidos'])}, avisos: {len(documento['avisos'])})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
