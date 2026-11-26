"""Tests del envoltorio Spark de quality.py (expresiones nativas, sin UDF).

Se comprueba que Spark y la referencia en Python dan el mismo resumen y las mismas filas
rechazadas. Requieren pyspark y Java; la escritura de Parquet, además, Linux o winutils:

    docker compose run --rm tests
"""
from datetime import date
from pathlib import Path

import pytest

import quality as q

pytestmark = pytest.mark.spark

FIXTURES = Path(__file__).resolve().parent / "fixtures"
RUN_DATE = date(2026, 3, 4)
COLUMNAS = ("ticker", "date", "open", "high", "low", "close", "adj_close", "volume", "currency",
            "exchange_timezone", "ts_utc", "download_id", "downloaded_at", "requested_start",
            "requested_end", "row_index")
ESQUEMA = ("ticker string, date date, open double, high double, low double, close double, adj_close double, "
           "volume bigint, currency string, exchange_timezone string, ts_utc timestamp, download_id string, "
           "downloaded_at timestamp, requested_start string, requested_end string, row_index int")
IGNORAR = ("checked_at", "quality_engine")


def _df(spark, rows, columnas=COLUMNAS, esquema=ESQUEMA):
    return spark.createDataFrame([[r.get(c) for c in columnas] for r in rows], esquema)


def _comparar(spark, fixture, tickers):
    rows = q.read_raw_rows(q.find_manifests(FIXTURES / fixture))
    ctx = {"tickers": tickers, "run_date": RUN_DATE}
    ok_py, rej_py, s_py = q.apply_checks_rows(rows, ctx)
    ok_sp, rej_sp, s_sp = q.apply_checks(_df(spark, rows), ctx)
    assert {k: v for k, v in s_sp.items() if k not in IGNORAR} == {k: v for k, v in s_py.items() if k not in IGNORAR}
    clave = lambda r: (r["ticker"], r["download_id"], r["date"], r["row_index"])  # noqa: E731
    assert sorted((clave(r), r["reason"]) for r in rej_sp.collect()) == sorted((clave(r), r["reason"]) for r in rej_py)
    assert (sorted((clave(r), tuple(r["quality_flags"])) for r in ok_sp.collect())
            == sorted((clave(r), tuple(r["quality_flags"])) for r in ok_py))
    return s_sp


def test_spark_equivale_a_python_en_fixture_corrupto(spark):
    s = _comparar(spark, "raw_corrupto", ["FIXA", "FIXB", "FIXC", "FIXD", "FIXE", "FIXF"])
    assert s["quality_engine"] == "pyspark" and s["result"] == "blocked"
    assert s["rejected_by_reason"] == {r: 1 for r in q.REASONS}
    assert s["read"] == s["passed"] + s["rejected"] == 493


def test_spark_equivale_a_python_en_raw_ok(spark):
    s = _comparar(spark, "raw_ok", ["FIXA", "FIXB", "FIXE"])
    assert s["result"] == "ok" and s["rejected"] == 0


def test_spark_lee_el_nan_del_fixture_como_double(spark):
    """El JSON del fixture lleva NaN: el lector JSON de Spark lo acepta (allowNonNumericNumbers)."""
    path = str(next((FIXTURES / "raw_corrupto" / "yahoo").glob("20260303*/FIXB.json")))
    esquema = "chart struct<result: array<struct<indicators: struct<quote: array<struct<close: array<double>>>>>>>"
    df = spark.read.schema(esquema).option("multiLine", True).option("mode", "FAILFAST").json(path)
    closes = df.selectExpr("explode(chart.result[0].indicators.quote[0].close) AS close").collect()
    assert sum(1 for r in closes if r.close is not None and r.close != r.close) == 1
    assert sum(1 for r in closes if r.close is None) == 1


def test_spark_columnas_opcionales_ausentes(spark):
    rows = q.read_raw_rows(q.find_manifests(FIXTURES / "raw_ok"))
    columnas = ("ticker", "date", "close", "currency", "download_id")
    df = _df(spark, rows, columnas, "ticker string, date date, close double, currency string, download_id string")
    ok, rejected, s = q.apply_checks(df, {"run_date": RUN_DATE})
    assert ok.count() == 246 and rejected.count() == 0
    assert any(w["code"] == "control_disabled" for w in s["warnings"])
    assert ok.columns == list(columnas) + ["quality_flags"]


def test_spark_cuarentena_parquet_idempotente(spark, requiere_escritura_spark, tmp_path):
    rows = q.read_raw_rows(q.find_manifests(FIXTURES / "raw_corrupto"))
    _, rejected, s = q.apply_checks(_df(spark, rows), {"run_date": RUN_DATE})
    lake = tmp_path / "lake"
    assert q.write_quarantine(rejected, lake) == s["rejected"] == 8
    assert q.write_quarantine(rejected, lake) == 8          # reproceso: no duplica
    leido = spark.read.parquet(str(lake / "quarantine/prices"))
    assert sorted(r.reason for r in leido.select("reason").collect()) == sorted(q.REASONS)
    vacia = rejected.limit(0)
    assert q.write_quarantine(vacia, tmp_path / "vacio") == 0
