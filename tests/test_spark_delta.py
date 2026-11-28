"""Tests de Delta Lake (clean/prices y curated/features) y de la configuración del lake (LAKE_URI).

* Configuración del lake: Python puro, sin Spark ni red (se ejecutan también con uv en local).
* Escritura Delta: necesitan el paquete de Delta (servicio tests de Docker). En local sin
  SPARK_JARS_PACKAGES se omiten con un mensaje (fixture ``requiere_delta``).
Compatible con Python 3.8 (imagen apache/spark:3.5.6).
"""
from datetime import date, datetime, timezone
from pathlib import Path

import pytest

pytestmark = pytest.mark.spark

etl = pytest.importorskip("etl_spark", reason="pyspark no instalado (uv sync --group dev)")

CUENTA = "0123456789abcdef0123456789abcdef"
CLAVE = "clave-de-prueba-AKIA"
SECRETO = "secreto-de-prueba-no-debe-salir"


# ------------------------------ LAKE_URI (sin red) ------------------------------

def test_lake_local_por_defecto(tmp_path):
    uri, conf, paquetes = etl.configuracion_lake({}, local=tmp_path / "lake")
    assert uri == str(tmp_path / "lake") and conf == {}
    assert paquetes == (etl.DELTA_PAQUETE,)
    assert etl.configuracion_lake({"LAKE_URI": "  "}, local=tmp_path)[1] == {}


def test_lake_r2_construye_conf_s3a_sin_secretos():
    entorno = {"LAKE_URI": "s3a://lasalle-lake/lake/", "R2_ACCOUNT_ID": CUENTA,
               "R2_ACCESS_KEY_ID": CLAVE, "R2_SECRET_ACCESS_KEY": SECRETO}
    uri, conf, paquetes = etl.configuracion_lake(entorno)
    assert uri == "s3a://lasalle-lake/lake"
    assert conf["spark.hadoop.fs.s3a.endpoint"] == f"https://{CUENTA}.r2.cloudflarestorage.com"
    assert conf["spark.hadoop.fs.s3a.path.style.access"] == "true"
    assert conf["spark.hadoop.fs.s3a.endpoint.region"] == "auto"
    assert conf["spark.hadoop.fs.s3a.aws.credentials.provider"].endswith("EnvironmentVariableCredentialsProvider")
    # Las claves no entran en la configuración de Spark (no salen en logs ni en la UI).
    assert CLAVE not in repr(conf) and SECRETO not in repr(conf)
    assert paquetes == (etl.DELTA_PAQUETE, "org.apache.hadoop:hadoop-aws:3.3.4",
                        "com.amazonaws:aws-java-sdk-bundle:1.12.262")
    assert etl.ruta_lake(uri, "clean/prices") == "s3a://lasalle-lake/lake/clean/prices"
    # compose.yaml pasa las claves como AWS_*: también valen.
    entorno_aws = {"LAKE_URI": "s3a://lasalle-lake", "R2_ACCOUNT_ID": CUENTA,
                   "AWS_ACCESS_KEY_ID": CLAVE, "AWS_SECRET_ACCESS_KEY": SECRETO}
    assert etl.configuracion_lake(entorno_aws)[0] == "s3a://lasalle-lake"


def test_lake_r2_incompleto_nombra_variables_sin_valores():
    with pytest.raises(ValueError) as excinfo:
        etl.configuracion_lake({"LAKE_URI": "s3a://lasalle-lake", "R2_ACCESS_KEY_ID": CLAVE,
                                "R2_SECRET_ACCESS_KEY": ""})
    mensaje = str(excinfo.value)
    assert "R2_ACCOUNT_ID" in mensaje and "R2_SECRET_ACCESS_KEY" in mensaje and CLAVE not in mensaje
    with pytest.raises(ValueError, match="identificador de cuenta"):
        etl.configuracion_lake({"LAKE_URI": "s3a://lasalle-lake", "R2_ACCOUNT_ID": "x",
                                "R2_ACCESS_KEY_ID": CLAVE, "R2_SECRET_ACCESS_KEY": SECRETO})
    for uri in ("s3://lasalle-lake", "abfss://c@cuenta.dfs.core.windows.net", "s3a:///lake"):
        with pytest.raises(ValueError, match="LAKE_URI"):
            etl.configuracion_lake({"LAKE_URI": uri, "R2_ACCOUNT_ID": CUENTA,
                                    "R2_ACCESS_KEY_ID": CLAVE, "R2_SECRET_ACCESS_KEY": SECRETO})


def test_compose_usa_los_mismos_paquetes():
    compose = (Path(__file__).resolve().parents[1] / "compose.yaml").read_text(encoding="utf-8")
    assert compose.count(etl.DELTA_PAQUETE) >= 3          # etl, etl-r2 y tests
    assert ",".join(etl.S3A_PAQUETES) in compose
    assert "spark.jars.ivy=/workspace/.work/ivy" in compose


# ------------------------------ Delta Lake (Docker) ------------------------------

COLUMNAS = ", ".join(f"{c} {t}" for c, t in (
    ("ticker", "string"), ("date", "date"), ("open", "double"), ("high", "double"), ("low", "double"),
    ("close", "double"), ("adj_close", "double"), ("volume", "bigint"), ("currency", "string"),
    ("exchange", "string"), ("exchange_timezone", "string"), ("instrument_type", "string"),
    ("date_source", "string"), ("ts_utc", "timestamp"), ("source", "string"), ("download_id", "string"),
    ("source_manifest", "string"), ("source_file", "string"), ("row_index", "int"), ("raw_sha256", "string"),
    ("downloaded_at", "timestamp"), ("requested_start", "string"), ("requested_end", "string"),
    ("ingested_at", "timestamp"), ("quality_flags", "array<string>")))


def precios(spark, filas, ingesta):
    """filas: [(ticker, date, close, download_id)] con el esquema de clean (COLUMNAS_CLEAN)."""
    ts = datetime(2026, 1, 1, tzinfo=timezone.utc)
    datos = [(t, d, c, c, c, c, c, 1000, "USD", "NMS", "America/New_York", "EQUITY", "exchange_tz", ts,
              "Yahoo", dl, "m.json", t + ".json", i, "sha", ts, None, None, ingesta, [])
             for i, (t, d, c, dl) in enumerate(filas)]
    return spark.createDataFrame(datos, COLUMNAS)


def test_merge_clean_idempotente_y_time_travel(spark, requiere_delta, tmp_path):
    ruta = str(tmp_path / "clean")
    v0 = [("AAA", date(2026, 1, 2), 10.0, "d1"), ("AAA", date(2026, 2, 2), 11.0, "d1"),
          ("BBB", date(2026, 1, 2), 20.0, "d1")]
    primera = etl.escribir_clean_delta(spark, precios(spark, v0, datetime(2026, 3, 1, tzinfo=timezone.utc)), ruta)
    assert primera == {"rows_upserted": 3, "rows_deleted": 0, "committed": True}
    # Mismo contenido con otra hora de ingesta: nada que cambiar, no hay commit (sigue la versión 0).
    reproceso = etl.escribir_clean_delta(spark, precios(spark, v0, datetime(2026, 3, 2, tzinfo=timezone.utc)), ruta)
    assert reproceso == {"rows_upserted": 0, "rows_deleted": 0, "committed": False}
    assert [h["version"] for h in etl.historial_delta(spark, ruta)] == [0]
    # Revisión: AAA 2026-02-02 cambia, BBB desaparece del raw y llega un día nuevo.
    v2 = [("AAA", date(2026, 1, 2), 10.0, "d1"), ("AAA", date(2026, 2, 2), 11.5, "d2"),
          ("AAA", date(2026, 2, 3), 12.0, "d2")]
    cambio = etl.escribir_clean_delta(spark, precios(spark, v2, datetime(2026, 3, 3, tzinfo=timezone.utc)), ruta)
    assert cambio == {"rows_upserted": 2, "rows_deleted": 1, "committed": True}

    historial = etl.historial_delta(spark, ruta)
    assert [(h["version"], h["operation"]) for h in historial] == [(1, "MERGE"), (0, "WRITE")]
    m = historial[0]["metrics"]
    assert (m["numTargetRowsInserted"], m["numTargetRowsUpdated"], m["numTargetRowsDeleted"]) == (1, 1, 1)

    actual = {(r.ticker, r.date): r.close for r in etl.leer_delta(spark, ruta).collect()}
    assert actual == {("AAA", date(2026, 1, 2)): 10.0, ("AAA", date(2026, 2, 2)): 11.5,
                      ("AAA", date(2026, 2, 3)): 12.0}
    # Time travel: la versión 0 conserva el estado anterior (BBB y el cierre sin revisar).
    v0_leida = {(r.ticker, r.date): r.close for r in etl.leer_delta(spark, ruta, version=0).collect()}
    assert v0_leida == {(t, d): c for t, d, c, _ in v0}
    # La fila que no cambió conserva la ingesta de la primera ejecución.
    fila = etl.leer_delta(spark, ruta).filter("ticker = 'AAA' AND date = DATE'2026-01-02'").first()
    assert fila.ingested_at.date() == date(2026, 3, 1)
    assert (tmp_path / "clean/year=2026/month=2").is_dir()


def test_features_replacewhere_conserva_otras_fotografias(spark, requiere_delta, tmp_path):
    ruta = str(tmp_path / "features")

    def fotos(snapshot, valor):
        return spark.createDataFrame([(t, snapshot, valor) for t in ("AAA", "BBB")],
                                     "ticker string, snapshot_date date, return_5 double")

    etl.escribir_features_delta(spark, fotos(date(2026, 1, 9), 0.1), ruta, "2026-01-09")
    etl.escribir_features_delta(spark, fotos(date(2026, 1, 16), 0.2), ruta, "2026-01-16")
    etl.escribir_features_delta(spark, fotos(date(2026, 1, 16), 0.3), ruta, "2026-01-16")   # reproceso
    actual = etl.leer_delta(spark, ruta)
    assert actual.count() == 4
    assert {(r.snapshot_date.isoformat(), r.return_5) for r in actual.collect()} == {
        ("2026-01-09", 0.1), ("2026-01-16", 0.3)}
    assert etl.leer_delta(spark, ruta, version=1).filter("snapshot_date = DATE'2026-01-16'").first().return_5 == 0.2
    assert [h["operation"] for h in etl.historial_delta(spark, ruta)] == ["WRITE", "WRITE", "WRITE"]
    assert etl.historial_delta(spark, ruta)[0]["parameters"]["mode"] == "Overwrite"


def test_parquet_heredado_se_convierte_sin_huerfanos(spark, requiere_delta, tmp_path):
    ruta = str(tmp_path / "clean")
    filas = [("AAA", date(2026, 1, 2), 10.0, "d1"), ("BBB", date(2026, 1, 2), 20.0, "d1")]
    df = precios(spark, filas, datetime(2026, 3, 1, tzinfo=timezone.utc))
    (df.withColumn("year", df.date.substr(1, 4).cast("int")).withColumn("month", df.date.substr(6, 2).cast("int"))
     .write.partitionBy("year", "month").parquet(ruta))            # lake de antes de Delta
    assert not etl.es_delta(spark, ruta)
    # Se convierte en sitio (versión 0) y, como el contenido es el mismo, el MERGE no hace commit.
    assert etl.escribir_clean_delta(spark, df, ruta)["committed"] is False
    assert etl.es_delta(spark, ruta)
    assert [h["operation"] for h in etl.historial_delta(spark, ruta)] == ["CONVERT"]
    assert etl.leer_delta(spark, ruta).count() == etl.leer_delta(spark, ruta, version=0).count() == 2


# ------------------------------ VACUUM (política: 30 días, nunca automático) ------------------------------

def test_vacuum_rechaza_retenciones_menores_de_7_dias():
    with pytest.raises(ValueError, match="time travel"):
        etl.vacuum_delta(None, "lake/clean/prices", horas=24)
    assert etl.VACUUM_RETENCION_HORAS == 720 and etl.VACUUM_MINIMO_HORAS == 168


def test_cli_vacuum_es_opcional_y_valida_horas(capsys):
    with pytest.raises(SystemExit) as salida:
        etl.main(["--vacuum", "--vacuum-horas", "48"])
    assert salida.value.code == 2 and "--vacuum-horas" in capsys.readouterr().err


def test_vacuum_30_dias_no_rompe_el_time_travel_reciente(spark, requiere_delta, tmp_path):
    ruta = str(tmp_path / "clean")
    v0 = [("AAA", date(2026, 1, 2), 10.0, "d1"), ("BBB", date(2026, 1, 2), 20.0, "d1")]
    etl.escribir_clean_delta(spark, precios(spark, v0, datetime(2026, 3, 1, tzinfo=timezone.utc)), ruta)
    v1 = [("AAA", date(2026, 1, 2), 10.5, "d2")]          # MERGE: reescribe y retira ficheros de la v0
    etl.escribir_clean_delta(spark, precios(spark, v1, datetime(2026, 3, 2, tzinfo=timezone.utc)), ruta)
    ficheros = sorted(p.name for p in Path(ruta).rglob("*.parquet"))
    prueba = etl.vacuum_delta(spark, ruta, dry_run=True)
    assert prueba == {"retain_hours": 720, "dry_run": True, "files_to_delete": 0, "sample": []}
    real = etl.vacuum_delta(spark, ruta)
    assert real == {"retain_hours": 720, "dry_run": False, "files_deleted": 0, "sample": []}
    # Los ficheros retirados hace menos de 30 días siguen ahí: la versión 0 se puede leer.
    assert sorted(p.name for p in Path(ruta).rglob("*.parquet")) == ficheros
    assert {(r.ticker, r.close) for r in etl.leer_delta(spark, ruta, version=0).collect()} == {("AAA", 10.0), ("BBB", 20.0)}
    # Sin nada que borrar no se ejecuta el VACUUM real: el historial no cambia.
    assert [h["operation"] for h in etl.historial_delta(spark, ruta)] == ["MERGE", "WRITE"]
    with pytest.raises(ValueError, match="No es una tabla Delta"):
        etl.vacuum_delta(spark, str(tmp_path / "no_delta"))
