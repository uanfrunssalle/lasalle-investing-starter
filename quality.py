"""Calidad de datos de RA1: controles con acción, cuarentena y reports/quality.json.

Cada control tiene una acción explícita:

* RECHAZAR: la fila va a cuarentena con una columna ``reason`` (un solo motivo por fila:
  el primero que falla en el orden de ``REASONS``).
* MARCAR: la fila se queda en clean con ``quality_flags`` o se emite un aviso (``warnings``).
  ``discrepancia_fuentes`` marca las (ticker, fecha) en las que el close de Yahoo y el de
  Alpha Vantage difieren más del 1 % según reports/validacion_fuentes.json (validar_fuentes.py);
  sin ese fichero el control queda desactivado y lo dice ``source_validation`` del resumen.
* DEDUPLICAR: dentro de una misma descarga, por (ticker, date) se conserva la barra con el
  ``ts_utc`` más reciente (y después la de mayor ``row_index``, si existe); las demás se
  rechazan con ``duplicate_key``. La sustitución ENTRE descargas la hace el ETL después.
* DETENER: ``stop_reasons`` no vacío => ``result = "blocked"``: no se escriben clean,
  curated ni features.csv y se conserva el último artefacto publicado.

Diseño: las reglas viven en Python puro (sin dependencias, compatible con Python 3.8 de la
imagen apache/spark:3.5.6) y se aplican de dos formas equivalentes:

* ``apply_checks_rows(rows, ctx)``: referencia en Python sobre listas de dicts (tests sin Java).
* ``apply_checks(df, ctx)``: envoltorio Spark con expresiones nativas (``F.when``, ventanas),
  sin UDF. Un test en Docker comprueba que ambos dan el mismo resumen y las mismas filas.

Los controles por ticker y de ejecución (cobertura, huecos, calendario, retraso, moneda) se
calculan en el driver con ``evaluate_tickers`` sobre una fila por (ticker, fecha): son unos
pocos miles de valores y así hay una sola implementación.

Calendario de sesiones (festivos)
---------------------------------
No se mantiene una lista de festivos a mano. El calendario de cada mercado es EMPÍRICO: la
unión de las fechas en las que el proveedor publicó una barra (válida o rechazada por su
valor: nulo, no finito, <= 0) para cualquier ticker que comparta zona horaria de bolsa
(``exchange_timezone``; NYSE y Nasdaq comparten festivos, igual que los valores de Xetra
entre sí). Un día que ningún ticker del mercado tiene es festivo de ese mercado y no cuenta
como hueco; un día del calendario sin fila válida del ticker es un hueco. Como las barras
rechazadas cuentan como evidencia de sesión, un cierre nulo deja un hueco visible aunque el
mercado tenga un solo ticker (p. ej. Copenhague). Limitación honesta: si el proveedor omite
una sesión entera de un mercado con un solo ticker, no se distingue de un festivo; para eso
hay un segundo control: más de ``max_closure_weekdays`` laborables seguidos sin sesión en un
mercado se marca (ningún mercado del universo cierra más de 3 seguidos: Semana Santa danesa).
Alternativa descartada: una tabla de festivos por bolsa (exchange_calendars no está en la
imagen de Spark y una lista a mano caduca cada año).

Integración en etl_spark.py (para el ETL)
-----------------------------------------
::

    import quality

    # en procesar(), en lugar de aplicar_controles(filas, universo):
    ctx = {"tickers": universo, "run_date": run_started_at.date()}   # fecha UTC de la ejecución
    ok, rechazadas, resumen = quality.apply_checks(filas, ctx)       # filas = extraer(...) + ingested_at
    if resumen["stop_reasons"]:
        raise EtlBloqueado(...)    # result = blocked: NO se escribe clean, curated ni features.csv
    prices, dedupe = deduplicar(ok)                                  # sustitución ENTRE descargas
    # COLUMNAS_CLEAN debe incluir "quality_flags" (array<string>) para conservar las marcas.

    # en escribir(), antes de clean (después de saber que no hay bloqueo):
    informe["quarantine_reread"] = quality.write_quarantine(rechazadas, lake)
    #   -> <lake>/quarantine/prices/ (Parquet, partición download_id, overwrite completo);
    #      lake puede ser una carpeta o una URI (s3a://<bucket> en R2, file:///...)

    # en run(): guardar ``resumen`` (o None si se paró antes, p. ej. SHA-256) y en el finally
    # sustituir save_json(...) por:
    report = quality.build_quality_report(resumen, etl=informe, error=error_inesperado)
    quality.write_quality_report(report, output_root / "reports/quality.json")

``informe`` puede traer sus propios ``stop_reasons`` (texto de EtlBloqueado), ``checks``,
``clean``, ``superseded_rows``, ``deduplication`` y ``outputs``: se fusionan. Si el ETL no
pasa ``error``, ``build_quality_report`` decide ``result`` (ok / warning / blocked) y
comprueba el balance final ``read = clean + rejected + sustituidas`` (counts_balance_final).
Con ``blocked`` o ``error`` el ETL no debe haber escrito clean/curated/features.csv (se
comprueba antes de escribir). ``publish.py`` puede usar ``check_publishable``.
"""
import hashlib
import json
import math
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

SCHEMA_VERSION = 2

# Orden de evaluación por fila: el primer motivo que falla es el que cuenta.
REASONS = (
    "null_close",          # close nulo: es el precio que usa la estrategia
    "invalid_type",        # valor no numérico, booleano, NaN/inf, volumen negativo, sin fecha/ticker
    "non_positive_price",  # open/high/low/close/adj_close <= 0
    "future_date",         # fecha posterior a la ejecución o a la fecha local de descarga
    "non_session_date",    # sábado o domingo en la fecha local de la bolsa
    "out_of_range",        # fuera de [requested_start, requested_end] del manifiesto
    "incomplete_session",  # barra del mismo día de la descarga, descargada antes del cierre
    "duplicate_key",       # (ticker, download_id, date) repetida: pierde la barra más antigua
)
FLAGS = ("ohlc_inconsistent", "partial_ohlc", "no_volume", "extreme_move", "discrepancia_fuentes")
PRICE_COLUMNS = ("open", "high", "low", "close", "adj_close")
NUMERIC_COLUMNS = PRICE_COLUMNS + ("volume",)

# Columnas que espera apply_checks. Las opcionales, si faltan, se añaden nulas y el control
# que depende de ellas queda desactivado (se avisa con "control_disabled").
REQUIRED_COLUMNS = ("ticker", "date", "close", "currency", "download_id")
OPTIONAL_COLUMNS = {
    "open": "double", "high": "double", "low": "double", "adj_close": "double", "volume": "bigint",
    "exchange_timezone": "string", "ts_utc": "timestamp", "downloaded_at": "timestamp",
    "requested_start": "string", "requested_end": "string",
}
COLUMNAS_ENTRADA = REQUIRED_COLUMNS + tuple(OPTIONAL_COLUMNS)

THRESHOLDS = {
    "extreme_move": 0.25,             # |close/close_ant - 1|: se marca, no se rechaza (hay saltos reales > 25 %)
    "min_sessions": 61,               # return_60 necesita 61 cierres
    "gap_window": 61,                 # ventana de sesiones esperadas donde se cuentan huecos
    "max_gaps_window": 3,             # > 3 huecos (~5 %) en las últimas 61 => detener
    "max_lag_sessions": 2,            # 1-2 sesiones de retraso frente a su mercado => marcar; más => detener
    "max_lag_days": 5,                # días naturales frente al ticker más reciente (mismo valor que el ETL)
    "snapshot_stale_sessions": 5,     # laborables entre la última sesión y la ejecución => marcar
    "ohlc_tolerance": 1e-6,           # absorbe el redondeo float32 del proveedor
    "session_close_local_hour": 18,   # todas las bolsas del universo cierran antes de las 18:00 locales
    "max_closure_weekdays": 4,        # > 4 laborables seguidos sin sesión en un mercado => marcar
    "revised_tolerance": 1e-9,        # duplicados con close distinto => conflicto contado
}
SUBUNIT_CURRENCIES = ("GBp", "GBX", "ZAc", "ILA")

ACTIONS = {
    "raw_missing": "DETENER", "raw_sha_mismatch": "DETENER", "raw_structure": "DETENER",
    "null_close": "RECHAZAR", "invalid_type": "RECHAZAR", "non_positive_price": "RECHAZAR",
    "future_date": "RECHAZAR", "non_session_date": "RECHAZAR", "out_of_range": "RECHAZAR",
    "incomplete_session": "RECHAZAR", "duplicate_key": "DEDUPLICAR",
    "ohlc_inconsistent": "MARCAR", "partial_ohlc": "MARCAR", "no_volume": "MARCAR",
    "extreme_move": "MARCAR", "discrepancia_fuentes": "MARCAR", "gaps": "MARCAR", "market_closure_long": "MARCAR",
    "ticker_lagging": "MARCAR", "snapshot_stale": "MARCAR (DETENER con strict_freshness)",
    "currency_subunit": "MARCAR", "timezone_mismatch": "MARCAR", "control_disabled": "MARCAR",
    "ticker_missing": "DETENER", "insufficient_history": "DETENER", "too_many_gaps": "DETENER",
    "stale_ticker": "DETENER", "currency_missing": "DETENER", "currency_mismatch": "DETENER",
    "counts_unbalanced": "DETENER",
}
SAMPLE_SIZE = 20
EXTREME_SAMPLE_SIZE = 50


class QualityStop(Exception):
    """Los datos no permiten continuar. ``reasons`` = [{"code": ..., "detail": ...}]."""

    def __init__(self, reasons):
        self.reasons = [_issue(r) for r in (reasons if isinstance(reasons, (list, tuple)) else [reasons])]
        super().__init__("; ".join(r["detail"] for r in self.reasons))


# ---------------------------------------------------------------------------
# Utilidades
# ---------------------------------------------------------------------------

def _issue(value, code="etl_blocked"):
    if isinstance(value, dict):
        out = dict(value)
        out.setdefault("code", code)
        out.setdefault("detail", out["code"])
        return out
    return {"code": code, "detail": str(value)}


def _as_date(value):
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value)[:10])


def _as_utc(value):
    """datetime aware o naive (se asume UTC, como la sesión Spark) o ISO string -> aware UTC."""
    if value is None:
        return None
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _zone(name):
    if not name:
        return None
    try:
        from zoneinfo import ZoneInfo  # Python >= 3.9
    except ImportError:
        return None
    try:
        return ZoneInfo(name)
    except Exception:
        return None


def _is_number(value):
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _bad_number(value):
    """True si el valor está presente pero no es un número finito."""
    if value is None:
        return False
    return not _is_number(value) or not math.isfinite(value)


def _weekdays_between(start, end):
    """Laborables (lun-vie) estrictamente entre start y end."""
    n, d = 0, start + timedelta(days=1)
    while d < end:
        if d.weekday() < 5:
            n += 1
        d += timedelta(days=1)
    return n


def make_context(ctx=None, **overrides):
    """Normaliza el contexto. Claves: tickers (universo esperado), run_date (date de la
    ejecución; por defecto hoy en UTC), cut_date (opcional; por defecto el corte común =
    mínimo de las últimas sesiones), thresholds (sobrescribe THRESHOLDS), strict_freshness
    (snapshot antiguo => detener), calendar_groups ({ticker: clave de mercado}) y
    source_validation (ruta de reports/validacion_fuentes.json; sin ella o si el fichero no
    existe, el control discrepancia_fuentes queda desactivado y así consta en el resumen)."""
    ctx = dict(ctx or {})
    ctx.update(overrides)
    thresholds = dict(THRESHOLDS)
    thresholds.update(ctx.get("thresholds") or {})
    tickers = ctx.get("tickers")
    return {
        "source_validation": load_source_validation(ctx.get("source_validation")),
        "tickers": [str(t).strip().upper() for t in tickers] if tickers else None,
        "run_date": _as_date(ctx.get("run_date")) or datetime.now(timezone.utc).date(),
        "cut_date": _as_date(ctx.get("cut_date")),
        "thresholds": thresholds,
        "strict_freshness": bool(ctx.get("strict_freshness", False)),
        "calendar_groups": dict(ctx.get("calendar_groups") or {}),
    }


def load_source_validation(source):
    """Control ``discrepancia_fuentes`` (MARCAR): lee reports/validacion_fuentes.json, el
    informe de validar_fuentes.py que compara el close NO ajustado de Yahoo con el de Alpha
    Vantage, y devuelve las claves (ticker, fecha de sesión) cuya diferencia supera el umbral
    del informe (1 %). Esas filas se quedan en clean con la marca ``discrepancia_fuentes``: una
    diferencia puede ser un split, una corrección o un error de cualquiera de las dos fuentes
    y no se sabe cuál tiene razón, así que no se rechaza.

    ``source``: None, ruta del JSON o un resultado anterior de esta función. Sin ruta o sin
    fichero, el control queda desactivado (``enabled: False`` con el motivo). Un fichero que
    no se puede interpretar también lo desactiva y además genera un aviso ``control_disabled``.
    Las claves internas (``_keys``, ``_error``) no se escriben en quality.json."""
    if isinstance(source, dict) and "enabled" in source:
        return source
    info = {"enabled": False, "file": None, "action": ACTIONS["discrepancia_fuentes"]}
    if source is None:
        info["detail"] = "sin fichero de validación cruzada: control desactivado"
        return info
    path = Path(source)
    info["file"] = _display_path(path)
    if not path.is_file():
        info["detail"] = f"no existe {path.name} (validar_fuentes.py no se ha ejecutado): control desactivado"
        return info
    try:
        doc = json.loads(path.read_text(encoding="utf-8"))
        keys = sorted({(str(d["ticker"]).strip().upper(), _as_date(d["date"]).isoformat())
                       for d in doc.get("discrepancias", [])})
        resumen = doc.get("resumen") or {}
        info.update(
            enabled=True, generated_at=doc.get("generated_at"), threshold_pct=doc.get("umbral_pct"),
            price_compared=doc.get("precio_comparado"), tickers_validated=resumen.get("tickers_validados"),
            sessions_compared=resumen.get("sesiones_comparadas"), discrepancies=len(keys),
            without_coverage=list(resumen.get("sin_cobertura") or []),
            yahoo_manifests=sorted({v.get("yahoo_manifest") for v in (doc.get("por_ticker") or {}).values()
                                    if isinstance(v, dict) and v.get("yahoo_manifest")}),
            detail=f"{len(keys)} (ticker, fecha) con diferencia de close Yahoo/Alpha Vantage "
                   f"> {doc.get('umbral_pct')} %")
        info["_keys"] = keys
    except (ValueError, KeyError, TypeError, AttributeError) as error:
        info.update(enabled=False, detail=f"{path.name} no se puede interpretar ({type(error).__name__}): "
                                          "control desactivado")
        info["_error"] = True
    return info


def _display_path(path):
    """Ruta relativa al repo si está dentro (quality.json no guarda rutas absolutas locales)."""
    try:
        return Path(path).resolve().relative_to(Path(__file__).resolve().parent).as_posix()
    except ValueError:
        return Path(path).as_posix()


def _source_keys(ctx):
    """Claves 'TICKER|AAAA-MM-DD' con discrepancia entre fuentes (vacío si el control está desactivado)."""
    validation = ctx.get("source_validation") or {}
    return ["{}|{}".format(t, d) for t, d in validation.get("_keys", [])] if validation.get("enabled") else []


# ---------------------------------------------------------------------------
# Reglas por fila (Python puro)
# ---------------------------------------------------------------------------

def local_download(row):
    """(fecha, hora decimal) de downloaded_at en la zona de la bolsa, o (None, None)."""
    moment = _as_utc(row.get("downloaded_at"))
    if moment is None:
        return None, None
    zone = _zone(row.get("exchange_timezone"))
    if zone is not None:
        moment = moment.astimezone(zone)
    elif row.get("gmtoffset") is not None:
        # Sin base de zonas (Windows sin tzdata, Python 3.8): desfase del proveedor.
        moment = moment + timedelta(seconds=row["gmtoffset"])
    return moment.date(), moment.hour + moment.minute / 60.0


def row_reason(row, ctx):
    """Primer motivo de rechazo de una fila, o None si la fila es válida."""
    th = ctx["thresholds"]
    if row.get("close") is None:
        return "null_close"
    if (not row.get("ticker") or row.get("date") is None
            or any(_bad_number(row.get(c)) for c in NUMERIC_COLUMNS)
            or (row.get("volume") is not None and row["volume"] < 0)):
        return "invalid_type"
    if any(row.get(c) is not None and row[c] <= 0 for c in PRICE_COLUMNS):
        return "non_positive_price"
    day = _as_date(row["date"])
    dl_date, dl_hour = local_download(row)
    if day > ctx["run_date"] or (dl_date is not None and day > dl_date):
        return "future_date"
    if day.weekday() >= 5:
        return "non_session_date"
    start, end = _as_date(row.get("requested_start")), _as_date(row.get("requested_end"))
    if (start is not None and day < start) or (end is not None and day > end):
        return "out_of_range"
    if dl_date is not None and day == dl_date and dl_hour < th["session_close_local_hour"]:
        return "incomplete_session"
    return None


def row_flags(row, ctx, source_keys=frozenset()):
    """Marcas de una fila válida (sin extreme_move, que depende de la sesión anterior).
    ``source_keys``: claves de _source_keys (control discrepancia_fuentes)."""
    tol = ctx["thresholds"]["ohlc_tolerance"]
    o, h, l, c = row.get("open"), row.get("high"), row.get("low"), row["close"]
    flags = []
    if h is not None and l is not None:
        lo, hi = l * (1 - tol), h * (1 + tol)
        if h < l or c < lo or c > hi or (o is not None and (o < lo or o > hi)):
            flags.append("ohlc_inconsistent")
    if any(row.get(k) is None for k in ("open", "high", "low", "adj_close")):
        flags.append("partial_ohlc")
    if not row.get("volume"):
        flags.append("no_volume")
    if source_keys and "{}|{}".format(row.get("ticker"), _as_date(row["date"]).isoformat()) in source_keys:
        flags.append("discrepancia_fuentes")
    return flags


def apply_checks_rows(rows, ctx=None):
    """Referencia en Python. rows: lista de dicts con COLUMNAS_ENTRADA.
    Devuelve (ok, rejected, summary): ok con ``quality_flags`` y rejected con ``reason``."""
    ctx = make_context(ctx)
    th = ctx["thresholds"]
    annotated = []
    for position, row in enumerate(rows):
        annotated.append((dict(row), row_reason(row, ctx), position))

    # DEDUPLICAR dentro de cada descarga: gana ts_utc más reciente, después row_index/posición.
    def rank_key(item):
        row, _, position = item
        ts = _as_utc(row.get("ts_utc"))
        return (ts.timestamp() if ts is not None else float("-inf"),
                row.get("row_index") if row.get("row_index") is not None else -1, position)

    groups = {}
    for item in annotated:
        if item[1] is None:
            key = (item[0]["ticker"], item[0].get("download_id"), _as_date(item[0]["date"]))
            groups.setdefault(key, []).append(item)
    final_reason = {item[2]: item[1] for item in annotated}
    conflicts = 0
    for items in groups.values():
        if len(items) > 1:
            items.sort(key=rank_key, reverse=True)
            winner = items[0][0]["close"]
            for row, _, position in items[1:]:
                final_reason[position] = "duplicate_key"
                if abs(row["close"] / winner - 1) > th["revised_tolerance"]:
                    conflicts += 1

    ok, rejected = [], []
    source_keys = frozenset(_source_keys(ctx))
    for row, _, position in annotated:
        reason = final_reason[position]
        if reason is None:
            row["quality_flags"] = row_flags(row, ctx, source_keys)
            ok.append(row)
        else:
            row["reason"] = reason
            rejected.append(row)

    # extreme_move por serie (ticker, descarga), sobre las filas válidas en orden de fecha.
    series = {}
    for row in ok:
        series.setdefault((row["ticker"], row.get("download_id")), []).append(row)
    extremes = []
    for items in series.values():
        items.sort(key=lambda r: _as_date(r["date"]))
        for prev, cur in zip(items, items[1:]):
            move = cur["close"] / prev["close"] - 1
            if abs(move) > th["extreme_move"]:
                cur["quality_flags"].append("extreme_move")
                extremes.append((cur["ticker"], _as_date(cur["date"]), move))

    stats = {}
    for row in rows:
        ticker = row.get("ticker")
        s = stats.setdefault(ticker, _empty_stats())
        s["currencies"].add(row.get("currency") or None)
        if row.get("exchange_timezone"):
            s["timezones"].add(row["exchange_timezone"])
    for row in ok:
        s = stats[row["ticker"]]
        s["dates"].add(_as_date(row["date"]))
        if row["quality_flags"]:
            s["flagged"] += 1
    for row in rejected:
        stats[row.get("ticker")]["rejected"] += 1
        if row["reason"] in SESSION_EVIDENCE and row.get("ticker") and row.get("date") is not None:
            stats[row["ticker"]]["session_dates"].add(_as_date(row["date"]))

    reason_counts, flag_counts = {}, {}
    for row in rejected:
        reason_counts[row["reason"]] = reason_counts.get(row["reason"], 0) + 1
    for row in ok:
        for flag in row["quality_flags"]:
            flag_counts[flag] = flag_counts.get(flag, 0) + 1
    sample = [_sample_row(r) for r in sorted(rejected, key=_sample_key)[:SAMPLE_SIZE]]
    disabled = _disabled_controls(set().union(*[set(r) for r in rows]) if rows else set())
    summary = build_summary(
        ctx, read=len(rows), passed=len(ok), rejected=len(rejected), reason_counts=reason_counts,
        flag_counts=flag_counts, flagged_rows=sum(1 for r in ok if r["quality_flags"]),
        duplicate_conflicts=conflicts, extremes=extremes, stats=stats, rejected_sample=sample,
        disabled=disabled, engine="python")
    return ok, rejected, summary


# Una fila rechazada por su VALOR sigue demostrando que el mercado abrió ese día (el
# proveedor publicó la barra): su fecha entra en el calendario del mercado y, como no hay
# fila válida, cuenta como hueco del ticker. Así se detectan huecos también en mercados
# con un solo ticker. Las fechas futuras, de fin de semana, fuera de rango o incompletas no.
SESSION_EVIDENCE = (None, "null_close", "invalid_type", "non_positive_price", "duplicate_key")


def _empty_stats():
    return {"dates": set(), "session_dates": set(), "currencies": set(), "timezones": set(),
            "rejected": 0, "flagged": 0}


def _sample_key(row):
    return (REASONS.index(row["reason"]), str(row.get("ticker")), str(row.get("date")),
            str(row.get("download_id")))


def _sample_row(row):
    day = row.get("date")
    return {"ticker": row.get("ticker"), "date": _as_date(day).isoformat() if day is not None else None,
            "reason": row["reason"], "download_id": row.get("download_id"),
            "close": row.get("close") if _is_number(row.get("close")) and math.isfinite(row["close"]) else None}


def _disabled_controls(columns):
    needs = {"downloaded_at": "future_date/incomplete_session (fecha de descarga)",
             "requested_start": "out_of_range (inicio pedido)", "requested_end": "out_of_range (fin pedido)",
             "exchange_timezone": "calendario por mercado y hora local de descarga",
             "ts_utc": "desempate de duplicados por ts_utc"}
    return [needs[c] for c in sorted(needs) if c not in columns]


# ---------------------------------------------------------------------------
# Controles por ticker y de ejecución (Python puro, en el driver)
# ---------------------------------------------------------------------------

def _calendar_key(ticker, stats, ctx):
    if ticker in ctx["calendar_groups"]:
        return ctx["calendar_groups"][ticker]
    zones = sorted(stats["timezones"])
    return zones[0] if zones else "sin_zona"


def evaluate_tickers(stats, ctx):
    """stats: {ticker: {"dates": set(date) válidas, "session_dates": set(date) de filas
    rechazadas por su valor (evidencia de sesión), "currencies": set, "timezones": set,
    "rejected": int, "flagged": int}}. Devuelve un dict con tickers, calendars, warnings,
    stop_reasons, cut_date, newest_date, snapshot_age_sessions y currencies."""
    th = ctx["thresholds"]
    stops, warnings = [], []
    expected = ctx["tickers"] or sorted(t for t in stats if t)

    for ticker in sorted(t for t in stats if t):
        currencies = stats[ticker]["currencies"]
        if None in currencies or not currencies:
            stops.append({"code": "currency_missing", "ticker": ticker,
                          "detail": f"{ticker}: hay filas sin moneda"})
        elif len(currencies) > 1:
            stops.append({"code": "currency_mismatch", "ticker": ticker,
                          "detail": f"{ticker}: monedas distintas en el mismo ticker ({', '.join(sorted(currencies))})"})
        elif next(iter(currencies)) in SUBUNIT_CURRENCIES:
            warnings.append({"code": "currency_subunit", "ticker": ticker,
                             "detail": f"{ticker}: precios en subunidad ({next(iter(currencies))})"})
        if len(stats[ticker]["timezones"]) > 1:
            warnings.append({"code": "timezone_mismatch", "ticker": ticker,
                             "detail": f"{ticker}: varias zonas horarias ({', '.join(sorted(stats[ticker]['timezones']))})"})

    present = {t: sorted(s["dates"]) for t, s in stats.items() if t and s["dates"]}
    for ticker in expected:
        if ticker not in present:
            stops.append({"code": "ticker_missing", "ticker": ticker,
                          "detail": f"{ticker}: ticker configurado sin ninguna fila válida"})
    result = {"tickers": [], "calendars": {}, "warnings": warnings, "stop_reasons": stops,
              "cut_date": None, "newest_date": None, "snapshot_age_sessions": None,
              "currencies": sorted({c for s in stats.values() for c in s["currencies"] if c})}
    if not present:
        return result

    last = {t: d[-1] for t, d in present.items()}
    newest = max(last.values())
    # Corte común (misma política que el ETL): la última fecha que ya tienen todos los tickers.
    cut = ctx["cut_date"]
    if cut is None:
        cut = min([last[t] for t in expected if t in last] or list(last.values()))
    result["cut_date"], result["newest_date"] = cut.isoformat(), newest.isoformat()

    groups = {}
    for ticker in present:
        groups.setdefault(_calendar_key(ticker, stats[ticker], ctx), []).append(ticker)
    calendars = {}
    for key, members in sorted(groups.items()):
        days = sorted(set().union(*[set(present[t]) | stats[t]["session_dates"] for t in members]))
        longest, where = 0, None
        for prev, cur in zip(days, days[1:]):
            closed = _weekdays_between(prev, cur)
            if closed > longest:
                longest, where = closed, (prev, cur)
        calendars[key] = {"tickers": sorted(members), "sessions": len(days), "first": days[0].isoformat(),
                          "last": days[-1].isoformat(), "longest_closure_weekdays": longest,
                          "source": "mercado ({} tickers)".format(len(members)) if len(members) > 1
                          else "propio (único ticker del mercado: huecos solo por barras rechazadas)"}
        if longest > th["max_closure_weekdays"]:
            warnings.append({"code": "market_closure_long", "calendar": key,
                             "detail": f"{key}: {longest} laborables seguidos sin sesión entre "
                                       f"{where[0].isoformat()} y {where[1].isoformat()}"})
        calendars[key]["_days"] = days
    result["calendars"] = calendars

    for ticker in sorted(present, key=lambda t: (t not in expected, t)):
        own = present[ticker]
        own_set = set(own)
        key = _calendar_key(ticker, stats[ticker], ctx)
        cal = [d for d in calendars[key]["_days"] if d >= own[0]]
        missing = [d for d in cal if d <= own[-1] and d not in own_set]
        lag_sessions = sum(1 for d in cal if d > own[-1])
        lag_days = (newest - own[-1]).days
        window = [d for d in cal if d <= cut][-th["gap_window"]:]
        gaps_window = sum(1 for d in window if d not in own_set)
        sessions_to_cut = sum(1 for d in own if d <= cut)
        status = "ok"
        if sessions_to_cut < th["min_sessions"]:
            stops.append({"code": "insufficient_history", "ticker": ticker,
                          "detail": f"{ticker}: {sessions_to_cut} sesiones hasta el corte {cut.isoformat()}; "
                                    f"se necesitan {th['min_sessions']}"})
            status = "insufficient_history"
        if gaps_window > th["max_gaps_window"]:
            stops.append({"code": "too_many_gaps", "ticker": ticker,
                          "detail": f"{ticker}: {gaps_window} huecos en las últimas {len(window)} sesiones "
                                    f"del mercado (máximo {th['max_gaps_window']})"})
            status = "too_many_gaps"
        elif missing:
            warnings.append({"code": "gaps", "ticker": ticker,
                             "detail": f"{ticker}: {len(missing)} sesiones del mercado sin fila válida "
                                       f"({', '.join(d.isoformat() for d in missing[:10])}"
                                       f"{', ...' if len(missing) > 10 else ''})"})
            status = "warning" if status == "ok" else status
        if lag_sessions > th["max_lag_sessions"] or lag_days > th["max_lag_days"]:
            stops.append({"code": "stale_ticker", "ticker": ticker,
                          "detail": f"{ticker}: última sesión {own[-1].isoformat()}, {lag_sessions} sesiones de "
                                    f"retraso frente a su mercado y {lag_days} días frente a {newest.isoformat()}"})
            status = "stale"
        elif lag_sessions > 0:
            warnings.append({"code": "ticker_lagging", "ticker": ticker,
                             "detail": f"{ticker}: {lag_sessions} sesión(es) de retraso frente a su mercado"})
            status = "warning" if status == "ok" else status
        result["tickers"].append({
            "ticker": ticker, "in_universe": ticker in expected,
            "currency": ", ".join(sorted(c for c in stats[ticker]["currencies"] if c)) or None,
            "calendar": key, "first_date": own[0].isoformat(), "last_date": own[-1].isoformat(),
            "sessions_clean": len(own), "sessions_expected": sum(1 for d in cal if d <= own[-1]),
            "sessions_to_cut": sessions_to_cut, "missing_sessions": [d.isoformat() for d in missing],
            "gaps_last61": gaps_window, "lag_sessions": lag_sessions, "lag_days": lag_days,
            "rejected": stats[ticker]["rejected"], "flagged": stats[ticker]["flagged"], "status": status,
        })
    for entry in result["tickers"]:
        own_stops = [s["code"] for s in stops if s.get("ticker") == entry["ticker"]]
        if own_stops and entry["status"] in ("ok", "warning"):
            entry["status"] = own_stops[0]
    for ticker in expected:
        if ticker not in present:
            result["tickers"].append({"ticker": ticker, "in_universe": True, "status": "missing",
                                      "rejected": stats.get(ticker, _empty_stats())["rejected"]})
    for cal in calendars.values():
        cal.pop("_days")

    age = _weekdays_between(newest, ctx["run_date"])
    result["snapshot_age_sessions"] = age
    if age > th["snapshot_stale_sessions"]:
        item = {"code": "snapshot_stale",
                "detail": f"{age} laborables entre la última sesión {newest.isoformat()} y la ejecución "
                          f"{ctx['run_date'].isoformat()}"}
        (stops if ctx["strict_freshness"] else warnings).append(item)
    return result


def build_summary(ctx, read, passed, rejected, reason_counts, flag_counts, flagged_rows,
                  duplicate_conflicts, extremes, stats, rejected_sample, disabled, engine):
    """Resumen común a Python y Spark (mismas claves y mismo orden)."""
    th = ctx["thresholds"]
    coverage = evaluate_tickers(stats, ctx)
    warnings = [{"code": "control_disabled", "detail": f"falta la columna para: {d}"} for d in disabled]
    extremes = sorted(extremes, key=lambda e: (e[0], e[1]))
    if extremes:
        warnings.append({"code": "extreme_move",
                         "detail": f"{len(extremes)} saltos diarios mayores del {th['extreme_move']:.0%} "
                                   f"(se conservan marcados; ver extreme_moves)"})
    validation = dict(ctx.get("source_validation") or load_source_validation(None))
    if validation.pop("_error", False):
        warnings.append({"code": "control_disabled", "detail": f"discrepancia_fuentes: {validation['detail']}"})
    validation.pop("_keys", None)
    if validation["enabled"]:
        validation["flagged_rows"] = int(flag_counts.get("discrepancia_fuentes", 0))
        if validation["flagged_rows"]:
            warnings.append({"code": "discrepancia_fuentes",
                             "detail": f"{validation['flagged_rows']} filas con el close de Yahoo y el de Alpha "
                                       f"Vantage separados más del {validation['threshold_pct']} % (se conservan "
                                       f"marcadas; ver reports/validacion_fuentes.json)"})
    warnings.extend(coverage["warnings"])
    stops = list(coverage["stop_reasons"])
    balance = read == passed + rejected and rejected == sum(reason_counts.values())
    if not balance:
        stops.append({"code": "counts_unbalanced",
                      "detail": f"leídas {read} != válidas {passed} + rechazadas {rejected}"})
    for item in stops + warnings:
        item.setdefault("action", ACTIONS.get(item["code"], "DETENER" if item in stops else "MARCAR"))
    summary = {
        "schema_version": SCHEMA_VERSION,
        "quality_engine": engine,
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "run_date": ctx["run_date"].isoformat(),
        "thresholds": dict(th),
        "policy": {"row_reasons_in_order": list(REASONS), "flags": list(FLAGS), "actions": dict(ACTIONS)},
        "read": read,
        "passed": passed,
        "rejected": rejected,
        "rejected_by_reason": {r: int(reason_counts.get(r, 0)) for r in REASONS},
        "rejected_null_close": int(reason_counts.get("null_close", 0)),
        "deduplicated": int(reason_counts.get("duplicate_key", 0)),
        "duplicate_conflicts": int(duplicate_conflicts),
        "flagged_rows": int(flagged_rows),
        "flagged_by_reason": {f: int(flag_counts.get(f, 0)) for f in FLAGS},
        "checks": {"counts_balance": balance},
        "cut_date": coverage["cut_date"],
        "newest_date": coverage["newest_date"],
        "snapshot_age_sessions": coverage["snapshot_age_sessions"],
        "currencies": coverage["currencies"],
        "calendars": coverage["calendars"],
        "tickers": coverage["tickers"],
        "source_validation": validation,
        "extreme_moves": [{"ticker": t, "date": d.isoformat(), "move": round(m, 6)}
                          for t, d, m in extremes[:EXTREME_SAMPLE_SIZE]],
        "rejected_sample": rejected_sample,
        "warnings": warnings,
        "stop_reasons": stops,
    }
    summary["result"] = _result(stops, warnings)
    return summary


def _result(stops, warnings, error=None):
    if error is not None:
        return "error"
    if stops:
        return "blocked"
    return "warning" if warnings else "ok"


# ---------------------------------------------------------------------------
# Envoltorio Spark (pyspark se importa dentro: este módulo se usa también sin Spark)
# ---------------------------------------------------------------------------

def apply_checks(df, ctx=None):
    """Aplica la política a un DataFrame de Spark con las columnas de COLUMNAS_ENTRADA.

    Devuelve (df_ok, df_rejected, summary):
      * df_ok: columnas de entrada + ``quality_flags`` (array<string>), cacheado.
      * df_rejected: columnas de entrada + ``reason`` (string, un motivo por fila), cacheado.
      * summary: dict JSON (mismo formato que apply_checks_rows). No escribe nada a disco.
    Comprueba ``read == ok + rejected`` con recuentos reales de Spark antes de devolver.
    """
    from functools import reduce

    from pyspark.sql import Window, functions as F

    ctx = make_context(ctx)
    th = ctx["thresholds"]
    missing = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"Faltan columnas obligatorias para la calidad: {', '.join(missing)}")
    columns = list(df.columns)
    disabled = _disabled_controls(set(columns))
    for name, kind in OPTIONAL_COLUMNS.items():
        if name not in df.columns:
            df = df.withColumn(name, F.lit(None).cast(kind))

    def any_of(conditions):
        return reduce(lambda a, b: a | b, conditions)

    def bad(name):
        value = F.col(name).cast("double")
        return F.col(name).isNotNull() & (F.isnan(value) | (F.abs(value) == F.lit(float("inf"))))

    day = F.col("date")
    zone = F.col("exchange_timezone")
    dl_local = F.when(zone.isNotNull(), F.from_utc_timestamp("downloaded_at", zone)).otherwise(F.col("downloaded_at"))
    dl_date = F.to_date(dl_local)
    dl_hour = F.hour(dl_local) + F.minute(dl_local) / F.lit(60.0)
    invalid = (F.col("ticker").isNull() | day.isNull() | any_of([bad(c) for c in NUMERIC_COLUMNS])
               | (F.col("volume") < 0))
    non_positive = any_of([F.col(c) <= 0 for c in PRICE_COLUMNS])
    future = (day > F.lit(ctx["run_date"])) | (dl_date.isNotNull() & (day > dl_date))
    weekend = F.dayofweek(day).isin(1, 7)
    out_of_range = ((F.col("requested_start").isNotNull() & (day < F.to_date("requested_start")))
                    | (F.col("requested_end").isNotNull() & (day > F.to_date("requested_end"))))
    incomplete = dl_date.isNotNull() & (day == dl_date) & (dl_hour < F.lit(float(th["session_close_local_hour"])))
    reason = (F.when(F.col("close").isNull(), "null_close").when(invalid, "invalid_type")
              .when(non_positive, "non_positive_price").when(future, "future_date")
              .when(weekend, "non_session_date").when(out_of_range, "out_of_range")
              .when(incomplete, "incomplete_session").otherwise(F.lit(None).cast("string")))

    base = df.withColumn("_reason", reason).withColumn("_valid", F.col("_reason").isNull())
    order = [F.col("ts_utc").desc_nulls_last()]
    if "row_index" in df.columns:
        order.append(F.col("row_index").desc_nulls_last())
    dup_window = Window.partitionBy("ticker", "download_id", "date", "_valid").orderBy(*order)
    base = (base.withColumn("_rn", F.row_number().over(dup_window))
            .withColumn("_close_win", F.first("close").over(dup_window)))
    base = base.withColumn("reason", F.when(F.col("_valid") & (F.col("_rn") > 1), F.lit("duplicate_key"))
                           .otherwise(F.col("_reason")))
    base = base.withColumn("_conflict", (F.col("reason") == "duplicate_key")
                           & (F.abs(F.col("close") / F.col("_close_win") - 1) > th["revised_tolerance"])).cache()

    tol = th["ohlc_tolerance"]
    o, h, l, c = F.col("open"), F.col("high"), F.col("low"), F.col("close")
    lo, hi = l * (1 - tol), h * (1 + tol)
    ohlc = (h.isNotNull() & l.isNotNull()
            & ((h < l) | (c < lo) | (c > hi) | (o.isNotNull() & ((o < lo) | (o > hi)))))
    partial = any_of([F.col(k).isNull() for k in ("open", "high", "low", "adj_close")])
    no_volume = F.col("volume").isNull() | (F.col("volume") == 0)
    # discrepancia_fuentes: (ticker, fecha) presentes en reports/validacion_fuentes.json.
    source_keys = _source_keys(ctx)
    discrepancy = (F.concat_ws("|", F.col("ticker"), F.date_format("date", "yyyy-MM-dd")).isin(*source_keys)
                   if source_keys else F.lit(False))
    series = Window.partitionBy("ticker", "download_id").orderBy("date")
    valid = base.filter(F.col("reason").isNull()).withColumn("_move", c / F.lag("close").over(series) - 1)
    flags = F.array_compact(F.array(
        F.when(ohlc, F.lit("ohlc_inconsistent")), F.when(partial, F.lit("partial_ohlc")),
        F.when(no_volume, F.lit("no_volume")),
        F.when(F.abs(F.col("_move")) > th["extreme_move"], F.lit("extreme_move")),
        F.when(discrepancy, F.lit("discrepancia_fuentes"))))
    valid = valid.withColumn("quality_flags", flags).cache()

    df_ok = valid.select(*columns, "quality_flags").cache()
    df_rejected = base.filter(F.col("reason").isNotNull()).select(*columns, "reason").cache()

    read = df.count()
    passed, rejected = df_ok.count(), df_rejected.count()
    reason_counts = {r["reason"]: int(r["count"]) for r in df_rejected.groupBy("reason").count().collect()}
    flag_counts = {r["f"]: int(r["count"]) for r in
                   df_ok.select(F.explode("quality_flags").alias("f")).groupBy("f").count().collect()}
    flagged_rows = df_ok.filter(F.size("quality_flags") > 0).count()
    conflicts = base.filter(F.col("_conflict")).count()
    extremes = [(r["ticker"], r["date"], float(r["_move"])) for r in
                valid.filter(F.array_contains("quality_flags", "extreme_move"))
                .select("ticker", "date", "_move").collect()]

    stats = {}
    for r in df.groupBy("ticker").agg(F.collect_set("currency").alias("cur"),
                                      F.sum(F.col("currency").isNull().cast("int")).alias("cur_null"),
                                      F.collect_set("exchange_timezone").alias("tz")).collect():
        s = stats.setdefault(r["ticker"], _empty_stats())
        s["currencies"].update(x or None for x in r["cur"])
        if r["cur_null"]:
            s["currencies"].add(None)
        s["timezones"].update(x for x in r["tz"] if x)
    for r in df_ok.select("ticker", "date").distinct().collect():
        stats[r["ticker"]]["dates"].add(r["date"])
    for r in df_rejected.groupBy("ticker").count().collect():
        stats.setdefault(r["ticker"], _empty_stats())["rejected"] = int(r["count"])
    evidence = [x for x in SESSION_EVIDENCE if x is not None]
    for r in (df_rejected.filter(F.col("reason").isin(*evidence) & F.col("ticker").isNotNull()
                                 & F.col("date").isNotNull()).select("ticker", "date").distinct().collect()):
        stats[r["ticker"]]["session_dates"].add(r["date"])
    for r in df_ok.filter(F.size("quality_flags") > 0).groupBy("ticker").count().collect():
        stats[r["ticker"]]["flagged"] = int(r["count"])

    sample_rows = (df_rejected.select("ticker", "date", "reason", "download_id", "close")
                   .withColumn("_o", F.coalesce(*[F.when(F.col("reason") == r, F.lit(i)) for i, r in enumerate(REASONS)]))
                   .orderBy("_o", "ticker", "date", "download_id").limit(SAMPLE_SIZE).collect())
    sample = [_sample_row(r.asDict()) for r in sample_rows]
    summary = build_summary(
        ctx, read=read, passed=passed, rejected=rejected, reason_counts=reason_counts,
        flag_counts=flag_counts, flagged_rows=flagged_rows, duplicate_conflicts=conflicts,
        extremes=extremes, stats=stats, rejected_sample=sample, disabled=disabled, engine="pyspark")
    base.unpersist()
    return df_ok, df_rejected, summary


def lake_path(lake, *parts):
    """``<lake>/<parts...>`` para una carpeta local o una URI (``s3a://``, ``file://``...).
    Con una URI no se usa pathlib: ``Path("s3a://b")`` colapsaría la doble barra."""
    if "://" in str(lake):
        return "/".join([str(lake).rstrip("/")] + [p.strip("/") for p in parts])
    return str(Path(lake).joinpath(*parts))


def write_quarantine(df_rejected, lake_dir):
    """Escribe la cuarentena en ``<lake>/quarantine/prices/`` (Parquet, partición download_id)
    con sobrescritura completa (la cuarentena es la de este reproceso de todo el raw, igual
    que clean: repetir la ejecución no duplica nada). Relee y devuelve el recuento; si no
    coincide, lanza ValueError. Se escribe aunque esté vacía (0 rechazadas es demostrable).
    ``lake_dir``: carpeta local o URI de Hadoop (``s3a://<bucket>`` en R2, ``file:///...``)."""
    path = lake_path(lake_dir, "quarantine", "prices")
    expected = df_rejected.count()
    df_rejected.write.mode("overwrite").partitionBy("download_id").parquet(path)
    spark = df_rejected.sparkSession
    reread = spark.read.schema(df_rejected.schema).parquet(path).count()
    if reread != expected:
        raise ValueError(f"La cuarentena releída tiene {reread} filas; se esperaban {expected}.")
    return int(reread)


# ---------------------------------------------------------------------------
# Lectura del raw en Python (referencia para tests y mediciones; el ETL usa Spark)
# ---------------------------------------------------------------------------

def find_manifests(raw_root):
    """Manifiestos de raw_root/yahoo/<descarga>/ (se ignoran carpetas que empiezan por _ o .)."""
    base = Path(raw_root) / "yahoo"
    if not base.exists():
        return []
    return [p / "manifest.json" for p in sorted(base.iterdir())
            if p.is_dir() and not p.name.startswith(("_", ".")) and (p / "manifest.json").exists()]


def verify_manifest(manifest_path, tickers=None):
    """Comprueba que existan los ficheros y que su SHA-256 coincida (DETENER si no).
    Devuelve las entradas del manifiesto (filtradas por universo) con la ruta absoluta."""
    manifest_path = Path(manifest_path)
    if not manifest_path.is_file():
        raise QualityStop({"code": "raw_missing", "detail": f"No existe el manifiesto {manifest_path.as_posix()}"})
    doc = json.loads(manifest_path.read_text(encoding="utf-8"))
    entries, problems = [], []
    universe = set(tickers) if tickers else None
    for entry in doc.get("files", []):
        ticker = str(entry["ticker"]).strip().upper()
        if universe is not None and ticker not in universe:
            continue
        path = manifest_path.parent / entry["file"]
        name = f"{manifest_path.parent.name}/{entry['file']}"
        if not path.is_file():
            problems.append({"code": "raw_missing", "detail": f"Falta el fichero raw {name}"})
            continue
        if hashlib.sha256(path.read_bytes()).hexdigest() != entry.get("sha256"):
            problems.append({"code": "raw_sha_mismatch",
                             "detail": f"El raw ha cambiado: {name} no coincide con el SHA-256 del manifiesto"})
            continue
        item = dict(entry)
        item.update(ticker=ticker, path=path, download_id=manifest_path.parent.name,
                    requested_start=entry.get("requested_start") or doc.get("requested_start"),
                    requested_end=entry.get("requested_end") or doc.get("requested_end"))
        entries.append(item)
    if problems:
        raise QualityStop(problems)
    return entries


def read_raw_rows(manifests, tickers=None):
    """Filas (una por posición de los arrays) de los JSON de Yahoo, con las mismas columnas
    que produce el ETL. La fecha de sesión es la fecha local de la bolsa (zoneinfo; si no
    existe, gmtoffset). Estructura rota (longitudes o símbolo) => QualityStop."""
    rows = []
    for manifest in manifests:
        for entry in verify_manifest(manifest, tickers):
            chart = json.loads(Path(entry["path"]).read_text(encoding="utf-8"))["chart"]
            name = f"{entry['download_id']}/{entry['file']}"
            if chart.get("error") or not chart.get("result"):
                raise QualityStop({"code": "raw_structure", "detail": f"{name}: error del proveedor"})
            result = chart["result"][0]
            meta = result.get("meta", {})
            stamps = result.get("timestamp") or []
            quote = result["indicators"]["quote"][0]
            adj = (result["indicators"].get("adjclose") or [{}])[0].get("adjclose") or [None] * len(stamps)
            series = {k: quote.get(k) or [] for k in ("open", "high", "low", "close", "volume")}
            if (str(meta.get("symbol", "")).upper() != entry["ticker"]
                    or any(len(v) != len(stamps) for v in list(series.values()) + [adj])):
                raise QualityStop({"code": "raw_structure",
                                   "detail": f"{name}: símbolo o longitudes de las series no válidos"})
            zone = _zone(meta.get("exchangeTimezoneName"))
            offset = timedelta(seconds=meta.get("gmtoffset") or 0)
            for i, stamp in enumerate(stamps):
                moment = datetime.fromtimestamp(stamp, timezone.utc)
                local = moment.astimezone(zone) if zone is not None else moment + offset
                rows.append({
                    "ticker": entry["ticker"], "date": local.date(),
                    "open": series["open"][i], "high": series["high"][i], "low": series["low"][i],
                    "close": series["close"][i], "adj_close": adj[i], "volume": series["volume"][i],
                    "currency": meta.get("currency"), "exchange": meta.get("exchangeName"),
                    "exchange_timezone": meta.get("exchangeTimezoneName"), "gmtoffset": meta.get("gmtoffset"),
                    "ts_utc": moment,
                    "source": entry.get("provider"), "download_id": entry["download_id"],
                    "source_file": entry["file"], "downloaded_at": _as_utc(entry.get("downloaded_at")),
                    "requested_start": entry["requested_start"], "requested_end": entry["requested_end"],
                    "row_index": i,
                })
    return rows


# ---------------------------------------------------------------------------
# reports/quality.json
# ---------------------------------------------------------------------------

def build_quality_report(summary=None, etl=None, stop_reasons=None, error=None, generated_at=None):
    """Construye reports/quality.json (schema_version 2).

    * summary: resultado de apply_checks/apply_checks_rows, o None si la ejecución se paró
      antes (p. ej. SHA-256 alterado).
    * etl: campos que aporta el ETL (engine, source_manifests, superseded_rows,
      superseded_rescaled, deduplication, clean, parquet_reread, quarantine_reread,
      snapshot_date, companies, outputs...). Sus ``stop_reasons`` y ``checks`` se fusionan.
    * stop_reasons: motivos de bloqueo adicionales (str o dict con code/detail), p. ej. el
      mensaje de EtlBloqueado o QualityStop.reasons.
    * error: excepción inesperada => result = "error".

    result: "error" si hay error; "blocked" si hay algún motivo de bloqueo; "warning" si hay
    avisos; si no, "ok". Si el ETL aporta ``clean``, se comprueba el balance final
    read = clean + rejected + sustituidas entre descargas (counts_balance_final).
    """
    etl = dict(etl or {})
    report = {"schema_version": SCHEMA_VERSION}
    etl_stops = etl.pop("stop_reasons", None) or []
    etl_warnings = etl.pop("warnings", None) or []
    etl_checks = etl.pop("checks", None) or {}
    etl.pop("result", None)
    report.update(etl)
    stops, warnings, checks = [], [_issue(w, "etl_warning") for w in etl_warnings], dict(etl_checks)
    if summary:
        for key, value in summary.items():
            if key not in ("stop_reasons", "warnings", "checks", "result"):
                report[key] = value
        stops.extend(dict(s) for s in summary["stop_reasons"])
        warnings.extend(dict(w) for w in summary["warnings"])
        checks.update(summary["checks"])
    for item in list(etl_stops) + list(stop_reasons or []):
        issue = _issue(item)
        if issue not in stops:
            stops.append(issue)
    if summary and report.get("clean") is not None:
        dedupe = report.get("deduplication") or {}
        superseded = (int(report.get("superseded_rows") or 0) + int(report.get("superseded_rescaled")
                      or dedupe.get("superseded_rescaled") or 0) + int(dedupe.get("duplicates_within_download") or 0))
        final = summary["read"] == int(report["clean"]) + summary["rejected"] + superseded
        checks["counts_balance_final"] = final
        report["superseded_total"] = superseded
        if not final:
            stops.append({"code": "counts_unbalanced",
                          "detail": f"leídas {summary['read']} != limpias {report['clean']} + rechazadas "
                                    f"{summary['rejected']} + sustituidas {superseded}"})
    if error is not None:
        stops.append({"code": "error", "detail": f"{type(error).__name__}: {error}"
                      if isinstance(error, BaseException) else str(error)})
    for item in stops:
        item.setdefault("action", "DETENER")
    report["checks"] = checks
    report["warnings"] = warnings
    report["stop_reasons"] = stops
    report["result"] = _result(stops, warnings, error)
    report["generated_at"] = generated_at or datetime.now(timezone.utc).isoformat()
    return report


def write_quality_report(report, path):
    """Escritura atómica (fichero temporal + replace), sin NaN, con fechas en ISO."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False, default=_json_default),
                         encoding="utf-8")
    temporary.replace(path)
    return path


def _json_default(value):
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, (set, tuple)):
        return sorted(value)
    if isinstance(value, Path):
        return value.as_posix()
    raise TypeError(f"No serializable: {type(value).__name__}")


def check_publishable(report, features_csv=None):
    """Para publish.py: lanza QualityStop si el informe no permite publicar (result distinto
    de ok/warning) o si features.csv no es el que generó esta ejecución (SHA-256)."""
    if not isinstance(report, dict):
        report = json.loads(Path(report).read_text(encoding="utf-8"))
    if report.get("result") not in ("ok", "warning"):
        detail = "; ".join(s.get("detail", "") for s in report.get("stop_reasons", [])) or "sin motivo"
        raise QualityStop({"code": "not_publishable",
                           "detail": f"quality.json result={report.get('result')}: {detail}"})
    expected = (report.get("outputs") or {}).get("features_csv_sha256")
    if features_csv is not None:
        if not expected:
            raise QualityStop({"code": "not_publishable", "detail": "quality.json no tiene features_csv_sha256"})
        actual = hashlib.sha256(Path(features_csv).read_bytes()).hexdigest()
        if actual != expected:
            raise QualityStop({"code": "not_publishable",
                               "detail": "features.csv no coincide con el de la última ejecución del ETL"})
    return report
