"""Tests del ETL PySpark con un raw sintético pequeño en tmp_path (nunca se toca lake/raw).

Los tests de extracción y transformación no escriben a disco con Spark y se ejecutan en local
con Java. Los que escriben las tablas Delta necesitan Linux (o winutils) y el paquete de Delta:
docker compose run --rm tests.
Compatible con Python 3.8 (imagen apache/spark:3.5.6).
"""
import csv
import hashlib
import json
import shutil
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path

import pytest

import quality

pytestmark = pytest.mark.spark

etl = pytest.importorskip("etl_spark", reason="pyspark no instalado (uv sync --group dev)")
from pyspark.sql import functions as F  # noqa: E402  (pyspark ya está garantizado por importorskip)

NY = ("America/New_York", "USD", "NMS", time(14, 30))
MADRID = ("Europe/Madrid", "EUR", "MCE", time(8, 0))
INICIO = date(2026, 1, 5)


def sesiones(n, inicio=INICIO):
    """n días laborables consecutivos desde ``inicio``."""
    dias, dia = [], inicio
    while len(dias) < n:
        if dia.weekday() < 5:
            dias.append(dia)
        dia += timedelta(days=1)
    return dias


def epoch(dia, hora):
    return int(datetime.combine(dia, hora, tzinfo=timezone.utc).timestamp())


def serie(fechas, cierres=None, mercado=NY, adj=True, timestamps=None, simbolo=None):
    """Descripción de un fichero raw sintético: precios 100, 101, 102... por defecto."""
    cierres = list(cierres) if cierres is not None else [100.0 + i for i in range(len(fechas))]
    return {"fechas": list(fechas), "cierres": cierres, "mercado": mercado, "adj": adj,
            "timestamps": timestamps, "simbolo": simbolo}


def escribir_descarga(raw_root, download_id, ficheros, downloaded_at):
    """Escribe lake/raw/yahoo/<download_id>/ con un JSON por ticker y su manifest.json."""
    carpeta = raw_root / "yahoo" / download_id
    carpeta.mkdir(parents=True)
    entradas = []
    for ticker, s in ficheros.items():
        zona, moneda, bolsa, hora = s["mercado"]
        cierres = s["cierres"]
        indicadores = {"quote": [{
            "open": cierres, "high": [None if c is None else c + 1 for c in cierres],
            "low": [None if c is None else c - 1 for c in cierres], "close": cierres,
            "volume": [1000 + i for i in range(len(cierres))]}]}
        if s["adj"]:
            # adj_close distinto de close para poder comprobar qué precio usan las señales.
            indicadores["adjclose"] = [{"adjclose": [None if c is None else c * 0.5 for c in cierres]}]
        cuerpo = {"chart": {"error": None, "result": [{
            "meta": {"symbol": s["simbolo"] or ticker, "currency": moneda, "exchangeName": bolsa,
                     "instrumentType": "EQUITY", "exchangeTimezoneName": zona, "gmtoffset": 0},
            "timestamp": s["timestamps"] or [epoch(d, hora) for d in s["fechas"]],
            "indicators": indicadores}]}}
        datos = json.dumps(cuerpo).encode("utf-8")
        (carpeta / f"{ticker}.json").write_bytes(datos)
        entradas.append({"ticker": ticker, "file": f"{ticker}.json", "provider": "Yahoo Finance chart",
                         "downloaded_at": downloaded_at, "sha256": hashlib.sha256(datos).hexdigest()})
    (carpeta / "manifest.json").write_text(json.dumps({"source": "Yahoo Finance chart", "files": entradas}))
    return carpeta


def procesar(spark, raw_root, universo, max_retraso=etl.MAX_RETRASO_DIAS):
    informe = {}
    prices, features, filas = etl.procesar(spark, raw_root, universo, datetime.now(timezone.utc),
                                           informe, base=raw_root.parent, max_retraso=max_retraso)
    return prices, {r.ticker: r for r in filas}, informe


@pytest.fixture
def raw(tmp_path):
    return tmp_path / "lake" / "raw"


def test_sha_alterado_detiene_antes_de_leer(spark, raw):
    carpeta = escribir_descarga(raw, "20260101T000000Z", {"AAA": serie(sesiones(70))}, "2026-06-01T00:00:00+00:00")
    fichero = carpeta / "AAA.json"
    fichero.write_bytes(fichero.read_bytes() + b" ")
    with pytest.raises(etl.EtlBloqueado, match="raw ha cambiado") as excinfo:
        procesar(spark, raw, ["AAA"])
    assert excinfo.value.codigo == "raw_sha_mismatch" and not excinfo.value.registrado


def test_fichero_sin_adjclose_no_se_pierde(spark, raw):
    dias = sesiones(70)
    escribir_descarga(raw, "20260101T000000Z", {"AAA": serie(dias), "BBB": serie(dias, adj=False)},
                      "2026-06-01T00:00:00+00:00")
    prices, features, informe = procesar(spark, raw, ["AAA", "BBB"])
    bbb = prices.filter("ticker = 'BBB'")
    assert bbb.count() == 70
    assert bbb.filter("adj_close IS NOT NULL").count() == 0
    assert informe["read"] == informe["clean_expected"] == 140
    # Sin adj_close se usa close en toda la serie; con adj_close, el precio ajustado.
    assert features["BBB"].price_basis == "close"
    assert features["AAA"].price_basis == "adj_close"
    assert features["BBB"].return_5 == pytest.approx(169.0 / 164.0 - 1)
    assert features["AAA"].return_5 == pytest.approx((169.0 * 0.5) / (164.0 * 0.5) - 1)
    assert features["AAA"].last_close == 169.0


def test_fecha_de_sesion_en_zona_del_mercado_europa(spark, raw):
    # 23:30 UTC en invierno (CET, +1) y 22:30 UTC en verano (CEST, +2) ya son el día siguiente en Madrid.
    instantes = [datetime(2026, 2, 2, 23, 30, tzinfo=timezone.utc), datetime(2026, 7, 1, 22, 30, tzinfo=timezone.utc),
                 datetime(2026, 7, 2, 7, 0, tzinfo=timezone.utc)]
    s = serie([i.date() for i in instantes], mercado=MADRID, timestamps=[int(i.timestamp()) for i in instantes])
    escribir_descarga(raw, "20260101T000000Z", {"SAN.MC": s}, "2026-07-03T00:00:00+00:00")
    manifiestos, _ = etl.buscar_manifiestos(raw)
    entradas, _ = etl.verificar_manifiestos(manifiestos, {"SAN.MC"}, raw.parent)
    filas = etl.extraer(spark, entradas).orderBy("ts_utc").collect()
    assert [f.date for f in filas] == [date(2026, 2, 3), date(2026, 7, 2), date(2026, 7, 2)]
    assert {f.date_source for f in filas} == {"exchange_tz"}
    assert {f.currency for f in filas} == {"EUR"}
    assert {f.exchange for f in filas} == {"MCE"}


def test_dedupe_entre_descargas_gana_la_mas_reciente(spark, raw):
    dias = sesiones(80)
    antiguos = [100.0 + i for i in range(70)]
    nuevos = [100.0 + i for i in range(10, 80)]
    nuevos[50 - 10] = 999.0      # valor revisado en la descarga nueva
    nuevos[30 - 10] = None       # cierre nulo en la nueva: se conserva el válido de la antigua
    escribir_descarga(raw, "20260301T000000Z", {"AAA": serie(dias[:70], antiguos)}, "2026-05-15T00:00:00+00:00")
    escribir_descarga(raw, "20260401T000000Z", {"AAA": serie(dias[10:], nuevos)}, "2026-06-01T00:00:00+00:00")
    prices, _, informe = procesar(spark, raw, ["AAA"])
    filas = {r.date: r for r in prices.collect()}
    assert len(filas) == 80 and prices.count() == 80
    assert filas[dias[50]].close == 999.0 and filas[dias[50]].download_id == "20260401T000000Z"
    assert filas[dias[30]].close == 130.0 and filas[dias[30]].download_id == "20260301T000000Z"
    assert filas[dias[5]].download_id == "20260301T000000Z"
    d = informe["deduplication"]
    assert informe["read"] == 140 and informe["rejected_null_close"] == 1
    assert d["superseded_rows"] == 59 and d["superseded_by_download"] == {"20260301T000000Z": 59}
    assert d["revised_values"] == 1 and d["superseded_rescaled"] == 0
    assert informe["checks"]["counts_balance_etl"]


def test_descarga_antigua_reescalada_no_se_mezcla(spark, raw):
    dias = sesiones(80)
    # La descarga antigua tiene precios x10 (p. ej. antes de un split): sus fechas exclusivas se descartan.
    escribir_descarga(raw, "20260301T000000Z", {"AAA": serie(dias[:20], [1000.0 + 10 * i for i in range(20)])},
                      "2026-05-15T00:00:00+00:00")
    escribir_descarga(raw, "20260401T000000Z", {"AAA": serie(dias[10:], [110.0 + i for i in range(70)])},
                      "2026-06-01T00:00:00+00:00")
    prices, _, informe = procesar(spark, raw, ["AAA"])
    assert prices.count() == 70
    assert {r.download_id for r in prices.collect()} == {"20260401T000000Z"}
    assert informe["deduplication"]["superseded_rescaled"] == 10
    assert informe["deduplication"]["rescaled_series"] == ["AAA@20260301T000000Z"]
    assert informe["checks"]["counts_balance_etl"]


def test_corte_comun_para_mercados_con_ultima_sesion_distinta(spark, raw):
    dias = sesiones(80)
    a_dias = [d for d in dias if d != dias[-2]]     # AAA cerrado el penúltimo día (festivo local)
    b_dias = dias[:-1]                              # BBB todavía no tiene el último día
    escribir_descarga(raw, "20260401T000000Z", {"AAA": serie(a_dias), "BBB": serie(b_dias, mercado=MADRID),
                                                "CCC": serie(dias)}, "2026-06-01T00:00:00+00:00")
    _, features, informe = procesar(spark, raw, ["AAA", "BBB", "CCC"])
    corte = dias[-2]
    assert informe["snapshot_date"] == corte.isoformat()
    assert {f.snapshot_date for f in features.values()} == {corte}
    assert features["AAA"].last_session_date == dias[-3]
    assert features["BBB"].last_session_date == corte
    assert features["CCC"].last_session_date == corte
    assert features["CCC"].observations == 79       # la última sesión de CCC queda fuera del corte
    assert features["AAA"].observations == 78
    assert informe["last_available_by_ticker"]["CCC"] == dias[-1].isoformat()


def test_ticker_retrasado_bloquea(spark, raw):
    dias = sesiones(80)
    escribir_descarga(raw, "20260401T000000Z", {"AAA": serie(dias), "BBB": serie(dias[:-8])},
                      "2026-06-01T00:00:00+00:00")
    estado = {}
    with pytest.raises(etl.EtlBloqueado, match="BBB: última sesión .* retraso"):
        etl.procesar(spark, raw, ["AAA", "BBB"], datetime.now(timezone.utc), {}, base=raw.parent, estado=estado)
    assert [m["code"] for m in estado["resumen"]["stop_reasons"]] == ["stale_ticker"]


def test_universo_filtra_tickers_y_carpetas_no_validas(spark, raw):
    dias = sesiones(70)
    escribir_descarga(raw, "20260401T000000Z", {"AAA": serie(dias), "ZZZ": serie(dias)}, "2026-06-01T00:00:00+00:00")
    (raw / "yahoo" / "_fallidas" / "20260402T000000Z").mkdir(parents=True)
    (raw / "yahoo" / ".tmp-20260403T000000Z").mkdir()
    (raw / "yahoo" / ".tmp-20260403T000000Z" / "manifest.json").write_text("{}")
    prices, features, informe = procesar(spark, raw, ["AAA"])
    assert set(features) == {"AAA"}
    assert informe["files_excluded_by_universe"] == 1
    assert informe["raw_dirs_ignored"] == [".tmp-20260403T000000Z", "_fallidas"]
    assert informe["manifests_read"] == 1


def test_ticker_sin_datos_bloquea(spark, raw):
    escribir_descarga(raw, "20260401T000000Z", {"AAA": serie(sesiones(70))}, "2026-06-01T00:00:00+00:00")
    with pytest.raises(etl.EtlBloqueado, match="BBB: ticker configurado sin ninguna fila"):
        procesar(spark, raw, ["AAA", "BBB"])


def test_tickers_de_toml_sin_tomllib():
    texto = ('student = "Ana # B"\n# comentario ["XX"]\ntickers = [\n  # EE. UU.\n  "nvda", "SAP.DE",  # Europa\n'
             "  'NOVO-B.CO',\n]\n")
    assert etl.tickers_de_toml(texto) == ["NVDA", "SAP.DE", "NOVO-B.CO"]
    with pytest.raises(ValueError, match="formato"):
        etl.tickers_de_toml('tickers = ["AAA", "BBB", "^GSPC"]')


# --------------------------- Escritura (Docker o winutils) ---------------------------

def leer_csv(path):
    with path.open(encoding="utf-8", newline="") as stream:
        return list(csv.DictReader(stream))


def test_run_escribe_relee_y_conserva_historial(spark, requiere_delta, tmp_path, raw):
    from publish import build

    dias = sesiones(81)
    escribir_descarga(raw, "20260401T000000Z", {t: serie(dias[:80]) for t in ("AAA", "BBB", "CCC")},
                      "2026-06-01T00:00:00+00:00")
    salida = tmp_path / "salida"
    informe = etl.run(raw_root=raw, output_root=salida, universo=["AAA", "BBB", "CCC"], spark=spark)
    # Datos sintéticos de 2026: el único aviso posible es la antigüedad respecto a hoy.
    assert informe["result"] in ("ok", "warning") and informe["stop_reasons"] == []
    assert {w["code"] for w in informe["warnings"]} <= {"snapshot_stale"}
    assert informe["clean"] == informe["parquet_reread"] == 240 and informe["features_reread"] == 3
    assert informe["quarantine_reread"] == informe["rejected"] == 0
    assert informe["checks"]["counts_balance_final"] and informe["checks"]["cut_date_matches_quality"]
    assert (salida / "lake/clean/prices/year=2026/month=1").is_dir()
    assert (salida / "lake/clean/prices/_delta_log").is_dir() and (salida / "lake/curated/features/_delta_log").is_dir()
    assert etl.leer_delta(spark, str(salida / "lake/clean/prices")).columns[:len(etl.COLUMNAS_CLEAN)] == list(etl.COLUMNAS_CLEAN)
    assert informe["outputs"]["table_format"] == "delta" and informe["lake_uri"] == "lake"
    assert informe["delta"]["clean"]["version"] == 0 and informe["delta"]["clean"]["operation"] == "WRITE"
    csv_path = salida / "lake/curated/features.csv"
    with csv_path.open(encoding="utf-8") as stream:
        assert stream.readline().strip().split(",") == list(etl.COLUMNAS_CSV)
    payload, report = build("Test", ["AAA", "BBB", "CCC"], leer_csv(csv_path))
    assert len(payload["predictions"]) == 9 and report["snapshot_date"] == dias[79].isoformat()
    calidad = json.loads((salida / "reports/quality.json").read_text(encoding="utf-8"))
    for campo in ("engine", "generated_at", "read", "rejected_null_close", "clean", "companies",
                  "snapshot_date", "source_manifest", "source_manifests", "parquet_reread", "result"):
        assert campo in calidad
    assert calidad["schema_version"] == 2
    assert calidad["outputs"]["features_csv_sha256"] == hashlib.sha256(csv_path.read_bytes()).hexdigest()
    # clean/prices.csv: una fila por fila de la tabla Delta, ordenada, con el linaje hasta el raw.
    precios = leer_csv(salida / "lake/clean/prices.csv")
    assert len(precios) == 240 == calidad["outputs"]["clean_csv_rows"]
    assert list(precios[0]) == list(etl.COLUMNAS_CLEAN_CSV)
    assert [(p["ticker"], p["date"]) for p in precios] == sorted((p["ticker"], p["date"]) for p in precios)
    assert precios[0]["download_id"] == "20260401T000000Z" and precios[0]["source_file"] == "AAA.json"
    assert precios[0]["row_index"] == "0" and precios[0]["date"] == dias[0].isoformat()

    # Reproceso idempotente: mismos recuentos y una sola fotografía. clean no tiene diferencias:
    # no hay commit (sigue en la versión 0); features sustituye su fotografía (versión 1).
    primero = csv_path.read_text(encoding="utf-8")
    informe = etl.run(raw_root=raw, output_root=salida, universo=["AAA", "BBB", "CCC"], spark=spark)
    assert informe["clean"] == 240 and informe["features_history_snapshots"] == [dias[79].isoformat()]
    assert csv_path.read_text(encoding="utf-8") == primero
    assert informe["delta"]["clean"]["version"] == 0
    assert informe["delta"]["clean"]["this_run"] == {"rows_upserted": 0, "rows_deleted": 0, "committed": False}
    assert informe["delta"]["features"]["version"] == 1

    # Una descarga nueva con un día más añade una fotografía sin borrar la anterior.
    escribir_descarga(raw, "20260501T000000Z", {t: serie(dias[1:], [101.0 + i for i in range(80)])
                                                for t in ("AAA", "BBB", "CCC")},
                      "2026-07-01T00:00:00+00:00")
    informe = etl.run(raw_root=raw, output_root=salida, universo=["AAA", "BBB", "CCC"], spark=spark)
    assert informe["features_history_snapshots"] == [dias[79].isoformat(), dias[80].isoformat()]
    assert informe["clean"] == 243 and informe["superseded_rows"] == 237
    assert informe["deduplication"]["revised_values"] == 0 and informe["deduplication"]["superseded_rescaled"] == 0
    historial = etl.leer_delta(spark, str(salida / "lake/curated/features"))
    assert historial.count() == 6
    assert {r["snapshot_date"] for r in leer_csv(csv_path)} == {dias[80].isoformat()}
    # MERGE: inserta el día nuevo (3 filas) y actualiza el linaje de las 237 que ahora vienen de
    # la descarga más reciente; las 3 del primer día siguen igual y no se tocan.
    assert informe["delta"]["clean"]["version"] == 1 and informe["delta"]["clean"]["operation"] == "MERGE"
    metricas = informe["delta"]["clean"]["metrics"]
    assert metricas["numTargetRowsInserted"] == 3 and metricas["numTargetRowsUpdated"] == 237
    assert metricas["numTargetRowsDeleted"] == 0

    # Time travel: la versión 0 sigue siendo la de la primera ejecución.
    clean_path = str(salida / "lake/clean/prices")
    assert etl.leer_delta(spark, clean_path, version=0).count() == 240
    assert etl.leer_delta(spark, clean_path).count() == 243
    assert [h["operation"] for h in etl.historial_delta(spark, clean_path)] == ["MERGE", "WRITE"]
    assert etl.leer_delta(spark, str(salida / "lake/curated/features"), version=0).count() == 3


def test_bloqueo_escribe_quality_y_no_publica(spark, requiere_escritura_spark, tmp_path, raw):
    carpeta = escribir_descarga(raw, "20260401T000000Z", {"AAA": serie(sesiones(70))}, "2026-06-01T00:00:00+00:00")
    (carpeta / "AAA.json").write_bytes(b"{}")
    salida = tmp_path / "salida"
    with pytest.raises(etl.EtlBloqueado):
        etl.run(raw_root=raw, output_root=salida, universo=["AAA"], spark=spark)
    calidad = json.loads((salida / "reports/quality.json").read_text(encoding="utf-8"))
    assert calidad["result"] == "blocked" and calidad["stop_reasons"][0]["code"] == "raw_sha_mismatch"
    assert "raw ha cambiado" in calidad["stop_reasons"][0]["detail"]
    assert not (salida / "lake/curated/features.csv").exists()
    assert not (salida / "lake/clean/prices.csv").exists()
    assert not (salida / "lake/clean/prices").exists()


def test_run_rechazos_van_a_cuarentena_y_clean_lleva_marcas(spark, requiere_delta, tmp_path, raw):
    dias = sesiones(80)
    cierres = [100.0 + i for i in range(80)]
    cierres[40] = None                           # null_close -> cuarentena
    escribir_descarga(raw, "20260401T000000Z", {"AAA": serie(dias, cierres), "BBB": serie(dias),
                                                "CCC": serie(dias, adj=False)}, "2026-06-01T00:00:00+00:00")
    salida = tmp_path / "salida"
    for _ in range(2):                           # reproceso: la cuarentena no se duplica
        informe = etl.run(raw_root=raw, output_root=salida, universo=["AAA", "BBB", "CCC"], spark=spark)
        assert informe["rejected_by_reason"]["null_close"] == 1 and informe["quarantine_reread"] == 1
        assert informe["clean"] == 239
    cuarentena = spark.read.parquet(str(salida / "lake/quarantine/prices")).collect()
    assert [(r.ticker, r.date, r.reason, r.row_index) for r in cuarentena] == [("AAA", dias[40], "null_close", 40)]
    clean = etl.leer_delta(spark, str(salida / "lake/clean/prices"))
    marcas = {r.ticker: set(r.flags) for r in clean.groupBy("ticker").agg(
        F.array_distinct(F.flatten(F.collect_list("quality_flags"))).alias("flags")).collect()}
    assert marcas["CCC"] == {"partial_ohlc"} and marcas["BBB"] == set()
    # row_index = posición en el array raw: único por (descarga, ticker).
    assert clean.select("download_id", "ticker", "row_index").distinct().count() == clean.count()


# ------------------- Fallada controlada con los fixtures de calidad -------------------
# No se escribe nada con Spark (se bloquea antes): se ejecutan también en Windows sin winutils.

FIXTURES = Path(__file__).resolve().parent / "fixtures"


def test_fixture_corrupto_bloquea_sin_escribir_salidas(spark, tmp_path):
    raw_copia = tmp_path / "raw_corrupto"
    shutil.copytree(FIXTURES / "raw_corrupto", raw_copia)       # nunca se ejecuta sobre el original
    salida = tmp_path / "salida"
    with pytest.raises(etl.EtlBloqueado) as excinfo:
        etl.run(raw_root=raw_copia, output_root=salida, universo=["FIXA", "FIXB", "FIXC", "FIXD", "FIXE", "FIXF"],
                spark=spark)
    assert excinfo.value.registrado
    calidad = json.loads((salida / "reports/quality.json").read_text(encoding="utf-8"))
    assert calidad["result"] == "blocked" and calidad["read"] == 493
    assert calidad["rejected_by_reason"] == {motivo: 1 for motivo in quality.REASONS}
    codigos = {m["code"] for m in calidad["stop_reasons"]}
    assert {"insufficient_history", "currency_mismatch"} <= codigos
    assert "snapshot_date" not in calidad and "outputs" not in calidad
    assert not (salida / "lake").exists()                       # ni clean, ni cuarentena, ni curated, ni features.csv


def test_fixture_sha_alterado_bloquea_antes_de_leer(spark, tmp_path):
    salida = tmp_path / "salida"
    with pytest.raises(etl.EtlBloqueado, match="raw ha cambiado"):
        etl.run(raw_root=FIXTURES / "raw_sha_alterado", output_root=salida, universo=["FIXA", "FIXB", "FIXE"],
                spark=spark)
    calidad = json.loads((salida / "reports/quality.json").read_text(encoding="utf-8"))
    assert calidad["result"] == "blocked"
    assert [m["code"] for m in calidad["stop_reasons"]] == ["raw_sha_mismatch"]
    assert "FIXB.json" in calidad["stop_reasons"][0]["detail"]
    assert "read" not in calidad and "files_read" not in calidad   # Spark no ha llegado a leer
    assert not (salida / "lake").exists()
