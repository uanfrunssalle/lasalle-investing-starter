"""Tests de humo de la infraestructura Spark (sesión y Parquet)."""

import datetime as dt

import pytest

pytestmark = pytest.mark.spark


def test_sesion_local_configurada(spark):
    assert spark.conf.get("spark.sql.session.timeZone") == "UTC"
    assert spark.conf.get("spark.sql.shuffle.partitions") == "1"
    assert spark.range(5).count() == 5


def test_parquet_ida_y_vuelta(spark, requiere_escritura_spark, tmp_path):
    filas = [("AAA", dt.date(2026, 1, 2), 10.5), ("BBB", dt.date(2026, 1, 2), 20.0)]
    df = spark.createDataFrame(filas, "ticker string, date date, close double")
    destino = str(tmp_path / "prices")
    df.write.mode("overwrite").partitionBy("ticker").parquet(destino)

    leido = spark.read.parquet(destino)
    assert leido.count() == len(filas)
    assert sorted(r.ticker for r in leido.collect()) == ["AAA", "BBB"]
