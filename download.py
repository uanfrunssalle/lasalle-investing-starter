"""Descarga de precios diarios de Yahoo Finance a una carpeta raw nueva e inmutable.

Garantías:
- Se escribe primero en una carpeta temporal y solo se renombra a lake/raw/yahoo/<run>/
  cuando todos los tickers se han descargado y el manifest está completo. Nunca queda una
  carpeta raw sin manifest.
- Cada ticker tiene reintentos con espera exponencial. Si alguno falla definitivamente, no
  se publica un universo incompleto: la carpeta se mueve a _fallidas/<run>/ con un
  manifest_fallido.json que registra el error, y el proceso termina con código de error.
- La respuesta se guarda literal (bytes). Los campos extra del manifest se leen del meta
  del JSON sin modificar el raw.
- --end nunca puede ser hoy ni una fecha futura, para no capturar una barra intradía parcial.
"""
import argparse
import hashlib
import json
import re
import shutil
import sys
import time as time_module
import urllib.error
import urllib.parse
import urllib.request
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path

from common import ROOT, save_json, settings, utc_now

PROVIDER = "Yahoo Finance chart"
BASE_URL = "https://query1.finance.yahoo.com/v8/finance/chart/"
USER_AGENT = "Mozilla/5.0 LaSalleCourse"
RETRIES = 4          # intentos totales por ticker
BACKOFF_SECONDS = 2  # espera base: 2 s, 4 s, 8 s...


class DownloadError(RuntimeError):
    """Algún ticker no se ha podido descargar tras los reintentos."""


def today_utc():
    return datetime.now(timezone.utc).date()


def default_end():
    """Ayer en UTC: el último día que seguro no tiene una sesión en curso."""
    return today_utc() - timedelta(days=1)


def validate_range(start, end):
    if end >= today_utc():
        raise ValueError(f"end ({end}) debe ser anterior a hoy ({today_utc()}) para evitar barras intradía parciales.")
    if start >= end:
        raise ValueError("start debe ser anterior a end.")


def build_url(ticker, start, end):
    parameters = {"interval": "1d",
                  "period1": int(datetime.combine(start, time(), timezone.utc).timestamp()),
                  "period2": int(datetime.combine(end + timedelta(days=1), time(), timezone.utc).timestamp())}
    return BASE_URL + urllib.parse.quote(ticker, safe="") + "?" + urllib.parse.urlencode(parameters)


def fetch(url, retries=RETRIES, backoff=BACKOFF_SECONDS, sleep=time_module.sleep):
    """Devuelve (bytes, json) o lanza la última excepción tras agotar los reintentos."""
    last_error = None
    for attempt in range(1, retries + 1):
        try:
            request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
            with urllib.request.urlopen(request, timeout=30) as response:
                body = response.read()
            parsed = json.loads(body)
            chart = parsed.get("chart") or {}
            if chart.get("error") or not chart.get("result") or not chart["result"][0].get("timestamp"):
                raise ValueError(f"respuesta sin precios: {chart.get('error')}")
            return body, parsed, attempt
        except urllib.error.HTTPError as error:
            last_error = error
            if 400 <= error.code < 500 and error.code != 429:
                break  # error del cliente (p. ej. símbolo inexistente): reintentar no sirve
        except (urllib.error.URLError, TimeoutError, ConnectionError, ValueError) as error:
            last_error = error
        if attempt < retries:
            sleep(backoff * 2 ** (attempt - 1))
    raise last_error


def describe(parsed, downloaded_at):
    """Campos informativos sacados del meta y de los timestamps (el raw no se toca)."""
    result = parsed["chart"]["result"][0]
    meta = result.get("meta", {})
    stamps = result["timestamp"]
    as_date = lambda ts: datetime.fromtimestamp(ts, timezone.utc).date().isoformat()  # igual que prepare.py
    info = {"currency": meta.get("currency"), "exchangeName": meta.get("exchangeName"),
            "exchangeTimezoneName": meta.get("exchangeTimezoneName"), "instrumentType": meta.get("instrumentType"),
            "first_session": as_date(stamps[0]), "last_session": as_date(stamps[-1]), "sessions": len(stamps),
            "warnings": []}
    regular = (meta.get("currentTradingPeriod") or {}).get("regular") or {}
    now = datetime.fromisoformat(downloaded_at).timestamp()
    if regular.get("start") and regular.get("end") and stamps[-1] >= regular["start"] and now < regular["end"]:
        # Solo se avisa: el raw no se edita; el ETL debe descartar esa barra.
        info["warnings"].append(f"La última barra ({info['last_session']}) corresponde a una sesión abierta; descartarla en el ETL.")
    return info


def download(start, end, tickers=None, output=ROOT / "lake/raw/yahoo", retries=RETRIES, backoff=BACKOFF_SECONDS,
             sleep=time_module.sleep):
    validate_range(start, end)
    if tickers is None:
        _, tickers = settings()
    output = Path(output)
    run = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    destination = output / run
    temporary = output / f".tmp-{run}"  # mismo disco: el rename final es atómico
    temporary.mkdir(parents=True, exist_ok=False)
    entries, failures = [], []
    try:
        for ticker in tickers:
            url = build_url(ticker, start, end)
            try:
                body, parsed, attempts = fetch(url, retries, backoff, sleep)
            except Exception as error:  # se registra y se sigue para informar de todos los fallos
                failures.append({"ticker": ticker, "url": url, "error": f"{type(error).__name__}: {error}"})
                continue
            downloaded_at = utc_now()
            path = temporary / f"{ticker}.json"
            path.write_bytes(body)  # Respuesta literal, antes de transformar.
            entries.append({"ticker": ticker, "file": path.name, "url": url, "provider": PROVIDER,
                            "downloaded_at": downloaded_at, "sha256": hashlib.sha256(body).hexdigest(),
                            "requested_start": start.isoformat(), "requested_end": end.isoformat(),
                            "attempts": attempts, **describe(parsed, downloaded_at)})
        document = {"source": PROVIDER, "run": run, "requested_start": start.isoformat(),
                    "requested_end": end.isoformat(), "tickers": list(tickers), "files": entries,
                    "note": "Snapshot de barras diarias; acceso web no oficial, sujeto a disponibilidad del proveedor."}
        if failures:
            document.update(status="fallido", failures=failures)
            failed = output / "_fallidas" / run  # fuera del patrón */manifest.json que leen prepare y el ETL
            failed.parent.mkdir(parents=True, exist_ok=True)
            save_json(temporary / "manifest_fallido.json", document)
            temporary.rename(failed)
            names = ", ".join(item["ticker"] for item in failures)
            raise DownloadError(f"Descarga incompleta ({names}); no se publica el universo. Detalle en {failed}")
        document["status"] = "completo"
        save_json(temporary / "manifest.json", document)
        temporary.rename(destination)
    finally:
        if temporary.exists():  # error inesperado: no dejar carpetas a medias
            shutil.rmtree(temporary, ignore_errors=True)
    print(f"Raw conservado en {destination}")
    return destination / "manifest.json"


def parse_tickers(text):
    """'lmt, GLD' -> ['LMT', 'GLD']. Mismo formato de símbolo que common.settings; sin vacíos ni repetidos."""
    tickers = [item.strip().upper() for item in text.split(",") if item.strip()]
    if not tickers:
        raise argparse.ArgumentTypeError("--tickers no puede estar vacío.")
    if len(set(tickers)) != len(tickers):
        raise argparse.ArgumentTypeError("--tickers contiene símbolos repetidos.")
    invalid = [t for t in tickers if not re.fullmatch(r"[A-Z][A-Z0-9.-]{0,9}", t)]
    if invalid:
        raise argparse.ArgumentTypeError(f"símbolos no válidos en --tickers: {', '.join(invalid)}")
    return tickers


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--start", type=date.fromisoformat, help="Primer día (AAAA-MM-DD).")
    parser.add_argument("--years", type=int, help="Alternativa a --start: años de histórico hasta --end.")
    parser.add_argument("--end", type=date.fromisoformat, default=None, help="Último día incluido (por defecto, ayer UTC).")
    parser.add_argument("--tickers", type=parse_tickers, default=None,
                        help="Lista separada por comas que sustituye a los tickers de config.toml (p. ej. LMT,GLD). "
                             "Útil para estudios puntuales sin cambiar el universo.")
    parser.add_argument("--output", type=Path, default=ROOT / "lake/raw/yahoo",
                        help="Carpeta raw de destino (por defecto lake/raw/yahoo, la que lee el ETL).")
    args = parser.parse_args(argv)
    args.end = args.end or default_end()
    if (args.start is None) == (args.years is None):
        parser.error("indica --start o --years (solo uno).")
    if args.years is not None:
        if args.years < 1:
            parser.error("--years debe ser >= 1.")
        args.start = args.end - timedelta(days=round(365.25 * args.years))
    try:
        validate_range(args.start, args.end)
    except ValueError as error:
        parser.error(str(error))
    return args


if __name__ == "__main__":
    arguments = parse_args()
    try:
        download(arguments.start, arguments.end, tickers=arguments.tickers, output=arguments.output)
    except DownloadError as error:
        print(f"ERROR: {error}", file=sys.stderr)
        sys.exit(1)
