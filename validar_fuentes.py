"""Validación cruzada de precios: Yahoo (fuente principal) frente a Alpha Vantage.

Compara el cierre NO ajustado de las dos fuentes por (ticker, fecha de sesión) y marca las
diferencias relativas mayores que el umbral (1 % por defecto). Solo lee raw (verificando el
SHA-256 de cada fichero con su manifest) y escribe reports/validacion_fuentes.json.

- Yahoo: para cada ticker se usa la descarga completa más reciente de lake/raw/yahoo/*/.
  La fecha de sesión es la fecha local del mercado (timestamp + gmtoffset del meta).
- Alpha Vantage: descarga TIME_SERIES_DAILY más reciente de lake/raw/alphavantage/*/.
  Se ignoran las sesiones del día de la descarga o posteriores (podrían ser barras parciales).
- Tickers sin la misma bolsa en Alpha Vantage: se listan como "sin_cobertura" (no se validan).

Es un informe de control: no modifica datos ni bloquea el ETL. Un desajuste puede deberse a
un split o a una corrección del proveedor; la acción propuesta es MARCAR (docs/fuentes.md).
Python puro y compatible con 3.8.

Uso: uv run python validar_fuentes.py [--umbral 0.01]
"""
import argparse
import hashlib
import json
import sys
from datetime import date, datetime, timezone
from pathlib import Path

from common import ROOT, save_json, utc_now

UMBRAL = 0.01


def _manifiestos(carpeta):
    """Manifiestos completos ordenados del más antiguo al más reciente (_fallidas y .tmp-* fuera)."""
    salida = []
    for path in sorted(Path(carpeta).glob("*/manifest.json")):
        if path.parent.name.startswith((".", "_")):
            continue
        documento = json.loads(path.read_text(encoding="utf-8"))
        if documento.get("status", "completo") != "completo":
            continue
        salida.append((path, documento))
    return salida


def _leer_verificado(path, sha256):
    cuerpo = Path(path).read_bytes()
    if hashlib.sha256(cuerpo).hexdigest() != sha256:
        raise ValueError(f"SHA-256 distinto del manifest en {path}")
    return cuerpo


def cierres_yahoo(raw_root):
    """{ticker: {"fechas": {fecha: close}, "manifest": ..., "file": ...}} con la descarga más reciente."""
    resultado = {}
    for manifest, documento in _manifiestos(raw_root):
        for entrada in documento.get("files", []):
            path = manifest.parent / entrada["file"]
            datos = json.loads(_leer_verificado(path, entrada["sha256"]))
            serie = datos["chart"]["result"][0]
            offset = serie.get("meta", {}).get("gmtoffset") or 0
            closes = serie["indicators"]["quote"][0].get("close") or []
            fechas = {}
            for ts, close in zip(serie.get("timestamp") or [], closes):
                if close is not None:
                    fechas[datetime.fromtimestamp(ts + offset, timezone.utc).date().isoformat()] = float(close)
            resultado[entrada["ticker"]] = {"fechas": fechas, "currency": serie.get("meta", {}).get("currency"),
                                            "manifest": _relativa(manifest), "sha256": entrada["sha256"]}
    return resultado


def cierres_alphavantage(raw_root):
    resultado, omitidos = {}, {}
    for manifest, documento in _manifiestos(raw_root):
        if documento.get("dataset") != "TIME_SERIES_DAILY":
            continue
        for omitido in documento.get("omitidos", []):
            omitidos[omitido["ticker"]] = omitido.get("motivo")
        for entrada in documento.get("files", []):
            datos = json.loads(_leer_verificado(manifest.parent / entrada["file"], entrada["sha256"]))
            limite = entrada["downloaded_at"][:10]  # sesiones del día de descarga: posible barra parcial
            fechas = {d: float(v["4. close"]) for d, v in datos["Time Series (Daily)"].items() if d < limite}
            resultado[entrada["ticker"]] = {"fechas": fechas, "simbolo": entrada.get("simbolo_proveedor"),
                                            "manifest": _relativa(manifest), "sha256": entrada["sha256"]}
            omitidos.pop(entrada["ticker"], None)
    return resultado, omitidos


def _relativa(path):
    try:
        return Path(path).resolve().relative_to(ROOT).as_posix()
    except ValueError:
        return Path(path).as_posix()


def comparar(yahoo, alpha, umbral=UMBRAL):
    por_ticker, discrepancias = {}, []
    for ticker in sorted(alpha):
        if ticker not in yahoo:
            por_ticker[ticker] = {"estado": "sin_yahoo"}
            continue
        y, a = yahoo[ticker]["fechas"], alpha[ticker]["fechas"]
        comunes = sorted(set(y) & set(a))
        diferencias = []
        for fecha in comunes:
            diff = a[fecha] / y[fecha] - 1 if y[fecha] else float("inf")
            diferencias.append(abs(diff))
            if abs(diff) > umbral:
                discrepancias.append({"ticker": ticker, "date": fecha, "close_yahoo": round(y[fecha], 6),
                                      "close_alphavantage": a[fecha], "diff_pct": round(diff * 100, 4)})
        rango = (min(a), max(a)) if a else (None, None)
        solo_yahoo = [f for f in y if rango[0] and rango[0] <= f <= rango[1] and f not in a]
        n_disc = sum(1 for d in diferencias if d > umbral)
        por_ticker[ticker] = {
            "simbolo_alphavantage": alpha[ticker]["simbolo"], "currency_yahoo": yahoo[ticker].get("currency"),
            "sesiones_comparadas": len(comunes), "primera": comunes[0] if comunes else None,
            "ultima": comunes[-1] if comunes else None,
            "max_diff_pct": round(max(diferencias) * 100, 4) if diferencias else None,
            "media_diff_pct": round(sum(diferencias) / len(diferencias) * 100, 4) if diferencias else None,
            "discrepancias": n_disc,
            "solo_en_alphavantage": sorted(f for f in a if f not in y and f <= max(y, default="")),
            "solo_en_yahoo": sorted(solo_yahoo),
            "estado": "ok" if comunes and not n_disc else ("discrepancia" if n_disc else "sin_solape"),
            "yahoo_manifest": yahoo[ticker]["manifest"], "alphavantage_manifest": alpha[ticker]["manifest"]}
    return por_ticker, discrepancias


def validar(yahoo_root=ROOT / "lake/raw/yahoo", av_root=ROOT / "lake/raw/alphavantage", umbral=UMBRAL,
            salida=ROOT / "reports/validacion_fuentes.json"):
    yahoo = cierres_yahoo(yahoo_root)
    alpha, sin_cobertura = cierres_alphavantage(av_root)
    if not alpha:
        raise SystemExit("No hay descargas TIME_SERIES_DAILY de Alpha Vantage en " + str(av_root))
    por_ticker, discrepancias = comparar(yahoo, alpha, umbral)
    informe = {
        "generated_at": utc_now(), "umbral_pct": umbral * 100, "precio_comparado": "close no ajustado",
        "fuente_principal": "Yahoo Finance chart", "fuente_validacion": "Alpha Vantage TIME_SERIES_DAILY",
        "accion_propuesta": "MARCAR (no rechazar): una discrepancia indica split, corrección o error de una fuente",
        "resumen": {"tickers_validados": sum(1 for v in por_ticker.values() if v.get("sesiones_comparadas")),
                    "sesiones_comparadas": sum(v.get("sesiones_comparadas", 0) for v in por_ticker.values()),
                    "discrepancias": len(discrepancias),
                    "tickers_con_discrepancia": sorted({d["ticker"] for d in discrepancias}),
                    "sin_cobertura": sorted(sin_cobertura)},
        "por_ticker": por_ticker, "discrepancias": discrepancias,
        "sin_cobertura": [{"ticker": t, "motivo": m} for t, m in sorted(sin_cobertura.items())]}
    if salida:
        save_json(salida, informe)
    return informe


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--umbral", type=float, default=UMBRAL, help="Diferencia relativa (0.01 = 1 %%)")
    parser.add_argument("--salida", type=Path, default=ROOT / "reports/validacion_fuentes.json")
    args = parser.parse_args(argv)
    informe = validar(umbral=args.umbral, salida=args.salida)
    resumen = informe["resumen"]
    print(f"Validados {resumen['tickers_validados']} tickers, {resumen['sesiones_comparadas']} sesiones, "
          f"{resumen['discrepancias']} discrepancias > {args.umbral:.2%}; sin cobertura: {resumen['sin_cobertura']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
