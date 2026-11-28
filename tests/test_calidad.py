"""Tests del módulo de calidad en Python puro (sin Spark ni Java).

Los fixtures de tests/fixtures/ se generan con tests/fixtures/build_fixtures.py.
raw_corrupto tiene exactamente un defecto de cada motivo de rechazo en FIXB, un hueco en
FIXB y otro en FIXF, un ticker con 40 sesiones (FIXC) y otro con dos monedas (FIXD).
"""
import json
import shutil
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest

import quality as q

FIXTURES = Path(__file__).resolve().parent / "fixtures"
RUN_DATE = date(2026, 3, 4)
UNIVERSO_CORRUPTO = ["FIXA", "FIXB", "FIXC", "FIXD", "FIXE", "FIXF"]
UNIVERSO_OK = ["FIXA", "FIXB", "FIXE"]
SNAPSHOT_REAL = Path(__file__).resolve().parents[1] / "lake/raw/yahoo/20261126T150351205100Z/manifest.json"


def ctx(**extra):
    base = {"run_date": RUN_DATE}
    base.update(extra)
    return q.make_context(base)


def fila(day, close=100.0, ticker="AAA", **extra):
    """Barra válida por defecto (Nueva York, descargada el 2026-03-03 a las 18:00 locales)."""
    day = date.fromisoformat(day) if isinstance(day, str) else day
    p = close if isinstance(close, float) and close == close and close > 0 else 100.0
    row = {"ticker": ticker, "date": day, "open": p, "high": p * 1.01, "low": p * 0.99,
           "close": close, "adj_close": p, "volume": 1000, "currency": "USD",
           "exchange_timezone": "America/New_York", "gmtoffset": -18000,
           "ts_utc": datetime(day.year, day.month, day.day, 14, 30, tzinfo=timezone.utc),
           "download_id": "D1", "downloaded_at": datetime(2026, 3, 3, 23, 0, tzinfo=timezone.utc),
           "requested_start": "2025-01-01", "requested_end": "2026-03-03"}
    row.update(extra)
    return row


def laborables(start, n, skip=()):
    days, d = [], date.fromisoformat(start)
    while len(days) < n:
        if d.weekday() < 5 and d.isoformat() not in skip:
            days.append(d)
        d += timedelta(days=1)
    return days


def serie(ticker, days, **extra):
    return [fila(d, 100.0 + i * 0.1, ticker=ticker, **extra) for i, d in enumerate(days)]


def corrupto():
    rows = q.read_raw_rows(q.find_manifests(FIXTURES / "raw_corrupto"))
    return q.apply_checks_rows(rows, {"tickers": UNIVERSO_CORRUPTO, "run_date": RUN_DATE})


# --- Reglas por fila ---------------------------------------------------------

def test_cierre_nulo_se_rechaza():
    assert q.row_reason(fila("2026-03-02", close=None), ctx()) == "null_close"


@pytest.mark.parametrize("campo, valor", [("close", "abc"), ("close", True), ("close", float("nan")),
                                          ("high", float("inf")), ("volume", -1), ("open", "1.5")])
def test_tipo_no_numerico_o_no_finito_se_rechaza(campo, valor):
    assert q.row_reason(fila("2026-03-02", **{campo: valor}), ctx()) == "invalid_type"


@pytest.mark.parametrize("campo", ["close", "open", "low", "adj_close"])
def test_precio_no_positivo_se_rechaza(campo):
    assert q.row_reason(fila("2026-03-02", **{campo: 0.0 if campo != "close" else -5.0}), ctx()) == "non_positive_price"


def test_fecha_futura_fin_de_semana_y_fuera_de_rango_se_rechazan():
    c = ctx()
    assert q.row_reason(fila("2026-03-04"), c) == "future_date"            # posterior a la descarga
    assert q.row_reason(fila("2026-03-05", downloaded_at=None), c) == "future_date"  # posterior a la ejecución
    assert q.row_reason(fila("2026-02-28"), c) == "non_session_date"       # sábado
    assert q.row_reason(fila("2024-12-31"), c) == "out_of_range"           # antes de requested_start
    assert q.row_reason(fila("2026-03-02"), c) is None


def test_sesion_incompleta_se_rechaza_y_completa_se_acepta():
    c = ctx()
    antes_del_cierre = datetime(2026, 3, 3, 20, 0, tzinfo=timezone.utc)    # 15:00 en Nueva York
    despues_del_cierre = datetime(2026, 3, 3, 23, 30, tzinfo=timezone.utc)  # 18:30 en Nueva York
    assert q.row_reason(fila("2026-03-03", downloaded_at=antes_del_cierre), c) == "incomplete_session"
    assert q.row_reason(fila("2026-03-03", downloaded_at=despues_del_cierre), c) is None


def test_duplicado_conserva_la_barra_mas_reciente_y_cuenta():
    vieja = fila("2026-03-02", close=10.0)
    nueva = fila("2026-03-02", close=10.5, ts_utc=vieja["ts_utc"] + timedelta(hours=1))
    ok, rejected, s = q.apply_checks_rows([nueva, vieja], ctx())
    assert [r["close"] for r in ok] == [10.5]
    assert [(r["close"], r["reason"]) for r in rejected] == [(10.0, "duplicate_key")]
    assert s["deduplicated"] == 1 and s["duplicate_conflicts"] == 1


def test_misma_fecha_en_descargas_distintas_no_es_duplicado_de_calidad():
    """La sustitución entre descargas la hace el ETL (deduplicar), no la calidad."""
    a, b = fila("2026-03-02", download_id="D1"), fila("2026-03-02", download_id="D2")
    ok, rejected, _ = q.apply_checks_rows([a, b], ctx())
    assert len(ok) == 2 and not rejected


def test_ohlc_incoherente_se_marca_sin_rechazar():
    c = ctx()
    assert q.row_flags(fila("2026-03-02", high=99.0, low=101.0), c) == ["ohlc_inconsistent"]
    assert q.row_flags(fila("2026-03-02", close=100.00005, high=100.0), c) == []   # dentro de la tolerancia 1e-6
    assert q.row_flags(fila("2026-03-02", close=100.01, high=100.0), c) == ["ohlc_inconsistent"]
    assert q.row_flags(fila("2026-03-02", open=None, volume=0), c) == ["partial_ohlc", "no_volume"]
    ok, rejected, _ = q.apply_checks_rows([fila("2026-03-02", high=99.0, low=101.0)], c)
    assert len(ok) == 1 and not rejected


def test_salto_extremo_se_marca_con_umbral_25():
    days = laborables("2026-02-02", 3)
    rows = [fila(days[0], 100.0), fila(days[1], 124.0), fila(days[2], 124.0 * 1.26)]
    ok, rejected, s = q.apply_checks_rows(rows, ctx())
    assert [("extreme_move" in r["quality_flags"]) for r in ok] == [False, False, True]
    assert not rejected and s["flagged_by_reason"]["extreme_move"] == 1


def test_fecha_de_sesion_usa_zona_de_la_bolsa(tmp_path):
    """Barra de Sídney a las 23:00 UTC => la sesión local es del día siguiente."""
    ts = int(datetime(2026, 2, 2, 23, 0, tzinfo=timezone.utc).timestamp())
    contenido = json.dumps({"chart": {"error": None, "result": [{
        "meta": {"symbol": "BHP.AX", "currency": "AUD", "exchangeTimezoneName": "Australia/Sydney",
                 "gmtoffset": 39600},
        "timestamp": [ts],
        "indicators": {"quote": [{"open": [1.0], "high": [1.0], "low": [1.0], "close": [1.0], "volume": [1]}],
                       "adjclose": [{"adjclose": [1.0]}]}}]}}).encode()
    carpeta = tmp_path / "yahoo" / "D1"
    carpeta.mkdir(parents=True)
    (carpeta / "BHP.AX.json").write_bytes(contenido)
    import hashlib
    (carpeta / "manifest.json").write_text(json.dumps({"files": [{
        "ticker": "BHP.AX", "file": "BHP.AX.json", "sha256": hashlib.sha256(contenido).hexdigest()}]}))
    rows = q.read_raw_rows(q.find_manifests(tmp_path))
    assert rows[0]["date"] == date(2026, 2, 3)


# --- Controles por ticker y calendario ----------------------------------------

def test_festivo_del_mercado_no_es_hueco_y_calendario_por_mercado():
    ok, _, s = corrupto()
    tickers = {t["ticker"]: t for t in s["tickers"]}
    # 2026-01-19 (festivo sintético de Nueva York) no es hueco para FIXA...
    assert tickers["FIXA"]["missing_sessions"] == []
    # ...pero Madrid sí abre ese día: el calendario es por mercado.
    assert any(r["ticker"] == "FIXE" and r["date"] == date(2026, 1, 19) for r in ok)
    assert tickers["FIXF"]["missing_sessions"] == ["2026-02-20"]
    assert s["calendars"]["America/New_York"]["tickers"] == ["FIXA", "FIXB", "FIXC", "FIXD"]


def test_cierre_nulo_deja_hueco_aunque_el_mercado_tenga_un_solo_ticker():
    days = laborables("2025-11-03", 70)
    rows = serie("SOLO", days)
    rows[30]["close"] = None
    _, _, s = q.apply_checks_rows(rows, ctx(tickers=["SOLO"]))
    assert s["tickers"][0]["missing_sessions"] == [days[30].isoformat()]
    assert s["calendars"]["America/New_York"]["source"].startswith("propio")


def test_mas_de_tres_huecos_en_61_sesiones_detiene_y_tres_solo_marca():
    days = laborables("2025-11-03", 80)
    for huecos, esperado in ((3, "warning"), (4, "blocked")):
        quitar = set(days[-huecos - 1:-1])
        rows = serie("AAA", days) + serie("BBB", [d for d in days if d not in quitar])
        _, _, s = q.apply_checks_rows(rows, ctx(tickers=["AAA", "BBB"]))
        bbb = [t for t in s["tickers"] if t["ticker"] == "BBB"][0]
        assert bbb["gaps_last61"] == huecos and s["result"] == esperado
        if esperado == "blocked":
            assert [x["code"] for x in s["stop_reasons"]] == ["too_many_gaps"]


def test_ticker_sin_datos_o_con_menos_de_61_sesiones_detiene():
    days = laborables("2025-11-03", 70)
    rows = serie("AAA", days) + serie("BBB", days[-60:])
    _, _, s = q.apply_checks_rows(rows, ctx(tickers=["AAA", "BBB", "CCC"]))
    codes = {(x["code"], x["ticker"]) for x in s["stop_reasons"]}
    assert codes == {("ticker_missing", "CCC"), ("insufficient_history", "BBB")}
    assert s["result"] == "blocked"
    assert {t["ticker"]: t["status"] for t in s["tickers"]}["CCC"] == "missing"


def test_retraso_marca_y_luego_detiene():
    days = laborables("2025-11-03", 80)
    for retraso, esperado in ((2, "warning"), (3, "blocked")):
        rows = serie("AAA", days) + serie("BBB", days[:-retraso])
        _, _, s = q.apply_checks_rows(rows, ctx(tickers=["AAA", "BBB"]))
        assert s["result"] == esperado
        bbb = [t for t in s["tickers"] if t["ticker"] == "BBB"][0]
        assert bbb["lag_sessions"] == retraso


def test_moneda_distinta_en_un_ticker_detiene():
    days = laborables("2025-11-03", 70)
    rows = serie("AAA", days)
    rows[-1]["currency"] = "EUR"
    _, _, s = q.apply_checks_rows(rows, ctx(tickers=["AAA"]))
    assert [x["code"] for x in s["stop_reasons"]] == ["currency_mismatch"]


def test_snapshot_antiguo_marca_y_con_modo_estricto_detiene():
    days = laborables("2025-11-03", 70)
    rows = serie("AAA", days)
    tarde = days[-1] + timedelta(days=14)
    _, _, s = q.apply_checks_rows(rows, ctx(tickers=["AAA"], run_date=tarde))
    assert s["result"] == "warning" and s["snapshot_age_sessions"] == 9
    _, _, s = q.apply_checks_rows(rows, ctx(tickers=["AAA"], run_date=tarde, strict_freshness=True))
    assert [x["code"] for x in s["stop_reasons"]] == ["snapshot_stale"]


# --- Fixtures: SHA, recuentos, informe y reproceso ------------------------------

def test_sha_alterado_detiene_y_escribe_informe_bloqueado(tmp_path):
    with pytest.raises(q.QualityStop) as stop:
        q.read_raw_rows(q.find_manifests(FIXTURES / "raw_sha_alterado"))
    assert [r["code"] for r in stop.value.reasons] == ["raw_sha_mismatch"]
    report = q.build_quality_report(None, etl={"engine": "pyspark"}, stop_reasons=stop.value.reasons)
    path = q.write_quality_report(report, tmp_path / "reports/quality.json")
    leido = json.loads(path.read_text(encoding="utf-8"))
    assert leido["result"] == "blocked" and leido["stop_reasons"][0]["code"] == "raw_sha_mismatch"


def test_sha_alterado_en_copia_del_raw_bueno(tmp_path):
    copia = tmp_path / "raw"
    shutil.copytree(FIXTURES / "raw_ok", copia)
    fichero = next((copia / "yahoo").glob("*/FIXA.json"))
    fichero.write_bytes(fichero.read_bytes() + b" ")
    with pytest.raises(q.QualityStop, match="FIXA.json"):
        q.read_raw_rows(q.find_manifests(copia))


def test_raw_bueno_pasa_sin_rechazos():
    rows = q.read_raw_rows(q.find_manifests(FIXTURES / "raw_ok"))
    ok, rejected, s = q.apply_checks_rows(rows, {"tickers": UNIVERSO_OK, "run_date": RUN_DATE})
    assert s["result"] == "ok" and s["read"] == len(ok) == 246 and not rejected
    assert s["cut_date"] == "2026-03-02"


def test_recuentos_cuadran_en_fixture_corrupto():
    ok, rejected, s = corrupto()
    assert s["read"] == 493 and s["passed"] == len(ok) == 485 and s["rejected"] == len(rejected) == 8
    assert s["read"] == s["passed"] + sum(s["rejected_by_reason"].values())
    assert s["rejected_by_reason"] == {r: 1 for r in q.REASONS}
    assert {r["reason"]: r["date"].isoformat() for r in rejected} == {
        "null_close": "2025-11-10", "invalid_type": "2025-11-11", "non_positive_price": "2025-11-12",
        "out_of_range": "2025-10-31", "non_session_date": "2025-11-15", "incomplete_session": "2026-03-03",
        "future_date": "2026-03-04", "duplicate_key": "2026-01-15"}
    assert all(r["ticker"] == "FIXB" for r in rejected)
    assert s["deduplicated"] == 1 and s["duplicate_conflicts"] == 1
    assert s["flagged_by_reason"] == {"ohlc_inconsistent": 1, "partial_ohlc": 0, "no_volume": 0, "extreme_move": 2,
                                   "discrepancia_fuentes": 0}
    assert s["checks"]["counts_balance"] is True
    assert {(x["code"], x.get("ticker")) for x in s["stop_reasons"]} == {
        ("insufficient_history", "FIXC"), ("currency_mismatch", "FIXD")}
    fixb = [t for t in s["tickers"] if t["ticker"] == "FIXB"][0]
    assert fixb["missing_sessions"] == ["2025-11-10", "2025-11-11", "2025-11-12", "2026-02-10"]
    assert fixb["gaps_last61"] == 1
    assert s["result"] == "blocked"


def test_informe_resultado_y_balance_final():
    _, _, s = q.apply_checks_rows(q.read_raw_rows(q.find_manifests(FIXTURES / "raw_ok")),
                                  {"tickers": UNIVERSO_OK, "run_date": RUN_DATE})
    etl = {"engine": "pyspark", "clean": 240, "superseded_rows": 6, "checks": {"parquet_reread_matches": True},
           "outputs": {"features_csv_sha256": "x"}}
    report = q.build_quality_report(s, etl=etl)
    assert report["result"] == "ok" and report["checks"]["counts_balance_final"] is True
    assert report["checks"]["parquet_reread_matches"] is True and report["engine"] == "pyspark"
    malo = q.build_quality_report(s, etl=dict(etl, clean=239))
    assert malo["result"] == "blocked" and malo["stop_reasons"][-1]["code"] == "counts_unbalanced"
    fallo = q.build_quality_report(s, etl=etl, error=RuntimeError("disco lleno"))
    assert fallo["result"] == "error" and "disco lleno" in fallo["stop_reasons"][-1]["detail"]
    bloqueo = q.build_quality_report(s, etl=etl, stop_reasons=["Faltan datos de XYZ."])
    assert bloqueo["result"] == "blocked" and bloqueo["stop_reasons"][0]["code"] == "etl_blocked"
    json.dumps(report, allow_nan=False)


def test_check_publishable(tmp_path):
    csv = tmp_path / "features.csv"
    csv.write_text("ticker\nAAA\n", encoding="utf-8")
    import hashlib
    bueno = {"result": "warning", "outputs": {"features_csv_sha256": hashlib.sha256(csv.read_bytes()).hexdigest()}}
    assert q.check_publishable(bueno, csv) is bueno
    with pytest.raises(q.QualityStop, match="result=blocked"):
        q.check_publishable({"result": "blocked", "stop_reasons": [{"detail": "SHA"}]}, csv)
    csv.write_text("ticker\nBBB\n", encoding="utf-8")
    with pytest.raises(q.QualityStop, match="no coincide"):
        q.check_publishable(bueno, csv)


def test_reproceso_idempotente_en_fixture():
    sha_antes = {p.name: p.read_bytes() for p in (FIXTURES / "raw_corrupto").rglob("*.json")}
    _, rej1, s1 = corrupto()
    _, rej2, s2 = corrupto()
    s1.pop("checked_at"), s2.pop("checked_at")
    assert s1 == s2 and [r["reason"] for r in rej1] == [r["reason"] for r in rej2]
    assert {p.name: p.read_bytes() for p in (FIXTURES / "raw_corrupto").rglob("*.json")} == sha_antes


def test_columnas_opcionales_ausentes_desactivan_control_con_aviso():
    row = {k: v for k, v in fila("2026-03-02").items() if k not in ("downloaded_at", "requested_start")}
    _, _, s = q.apply_checks_rows([row], ctx())
    assert any(w["code"] == "control_disabled" for w in s["warnings"])


@pytest.mark.skipif(not SNAPSHOT_REAL.exists(), reason="snapshot real 20261126 no disponible")
def test_snapshot_real_solo_rechaza_el_cierre_nulo_conocido():
    manifest = json.loads(SNAPSHOT_REAL.read_text(encoding="utf-8"))
    rows = q.read_raw_rows([SNAPSHOT_REAL], manifest["tickers"])
    _, rejected, s = q.apply_checks_rows(rows, {"tickers": manifest["tickers"], "run_date": date(2026, 11, 26)})
    assert s["read"] == 19395 and s["passed"] == 19394
    assert [(r["ticker"], r["date"].isoformat(), r["reason"]) for r in rejected] == [
        ("NOVO-B.CO", "2026-03-23", "null_close")]
    assert not s["stop_reasons"] and s["result"] == "warning"
    assert [t["ticker"] for t in s["tickers"] if t["missing_sessions"]] == ["NOVO-B.CO"]


# --- discrepancia_fuentes (Yahoo frente a Alpha Vantage) -------------------------

def validacion(tmp_path, discrepancias, umbral=1.0):
    """reports/validacion_fuentes.json mínimo con el formato de validar_fuentes.py."""
    path = tmp_path / "validacion_fuentes.json"
    path.write_text(json.dumps({
        "generated_at": "2026-03-04T10:00:00+00:00", "umbral_pct": umbral, "precio_comparado": "close no ajustado",
        "resumen": {"tickers_validados": 1, "sesiones_comparadas": 10, "discrepancias": len(discrepancias),
                    "sin_cobertura": ["ZZZ"]},
        "por_ticker": {"AAA": {"yahoo_manifest": "lake/raw/yahoo/D1/manifest.json"}},
        "discrepancias": [{"ticker": t, "date": d, "close_yahoo": 100.0, "close_alphavantage": 102.0,
                           "diff_pct": 2.0} for t, d in discrepancias]}), encoding="utf-8")
    return path


def test_discrepancia_entre_fuentes_marca_sin_rechazar(tmp_path):
    dias = laborables("2026-01-01", 5)
    path = validacion(tmp_path, [("AAA", dias[2].isoformat()), ("BBB", dias[0].isoformat())])
    ok, rejected, s = q.apply_checks_rows(serie("AAA", dias), ctx(source_validation=path))
    assert len(ok) == 5 and not rejected
    marcadas = [r["date"] for r in ok if "discrepancia_fuentes" in r["quality_flags"]]
    assert marcadas == [dias[2]]                     # BBB no está en los datos: no marca nada
    assert s["flagged_by_reason"]["discrepancia_fuentes"] == 1
    v = s["source_validation"]
    assert v["enabled"] is True and v["discrepancies"] == 2 and v["flagged_rows"] == 1
    assert v["threshold_pct"] == 1.0 and v["action"] == "MARCAR" and v["without_coverage"] == ["ZZZ"]
    assert v["yahoo_manifests"] == ["lake/raw/yahoo/D1/manifest.json"] and "_keys" not in v
    aviso = [w for w in s["warnings"] if w["code"] == "discrepancia_fuentes"]
    assert len(aviso) == 1 and aviso[0]["action"] == "MARCAR"
    json.dumps(q.build_quality_report(s), allow_nan=False)


def test_validacion_sin_discrepancias_no_avisa(tmp_path):
    _, _, s = q.apply_checks_rows(serie("AAA", laborables("2026-01-01", 5)),
                                  ctx(source_validation=validacion(tmp_path, [])))
    assert s["source_validation"]["enabled"] is True and s["source_validation"]["flagged_rows"] == 0
    assert not any(w["code"] in ("discrepancia_fuentes", "control_disabled") for w in s["warnings"])


def test_sin_fichero_de_validacion_el_control_queda_desactivado(tmp_path):
    for fuente in (None, tmp_path / "no_existe.json"):
        _, _, s = q.apply_checks_rows(serie("AAA", laborables("2026-01-01", 5)), ctx(source_validation=fuente))
        v = s["source_validation"]
        assert v["enabled"] is False and "desactivado" in v["detail"]
        assert s["flagged_by_reason"]["discrepancia_fuentes"] == 0
        assert not any(w["code"] in ("discrepancia_fuentes", "control_disabled") for w in s["warnings"])


def test_fichero_de_validacion_ilegible_desactiva_con_aviso(tmp_path):
    path = tmp_path / "validacion_fuentes.json"
    path.write_text("{no es json", encoding="utf-8")
    _, _, s = q.apply_checks_rows(serie("AAA", laborables("2026-01-01", 5)), ctx(source_validation=path))
    assert s["source_validation"]["enabled"] is False and "_error" not in s["source_validation"]
    assert any(w["code"] == "control_disabled" and "discrepancia_fuentes" in w["detail"] for w in s["warnings"])


VALIDACION_REAL = Path(__file__).resolve().parents[1] / "reports/validacion_fuentes.json"


@pytest.mark.skipif(not VALIDACION_REAL.exists(), reason="reports/validacion_fuentes.json no disponible")
def test_validacion_real_se_interpreta():
    v = q.load_source_validation(VALIDACION_REAL)
    documento = json.loads(VALIDACION_REAL.read_text(encoding="utf-8"))
    assert v["enabled"] is True and v["file"] == "reports/validacion_fuentes.json"
    assert v["discrepancies"] == len(documento["discrepancias"]) and v["threshold_pct"] == documento["umbral_pct"]


# --- Rutas del lake (carpeta o URI) -------------------------------------------

def test_lake_path_acepta_carpeta_y_uri(tmp_path):
    assert q.lake_path("s3a://lasalle-market-lake", "quarantine", "prices") == "s3a://lasalle-market-lake/quarantine/prices"
    assert q.lake_path("s3a://bucket/pref/", "quarantine/prices") == "s3a://bucket/pref/quarantine/prices"
    assert q.lake_path("file:///tmp/lake", "quarantine", "prices") == "file:///tmp/lake/quarantine/prices"
    assert Path(q.lake_path(tmp_path, "quarantine", "prices")) == tmp_path / "quarantine" / "prices"
