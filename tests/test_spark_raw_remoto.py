"""El ETL con el raw y el lake en una URI de Hadoop (como s3a://<bucket> en R2), sin red.

Se usa una URI file:// sobre tmp_path: pasa por el mismo código que el bucket (RawHadoop:
listado con el FileSystem de Hadoop, SHA-256 con binaryFile; cuarentena y Delta en la URI)
pero sin credenciales ni conexión. El conector s3a y R2 se prueban con el ETL real
(docs/evidencias/2026-11-27_r2/).
Necesitan Linux (o winutils) para el FileSystem local de Hadoop: docker compose run --rm tests.
Compatible con Python 3.8 (imagen apache/spark:3.5.6).
"""
import hashlib
import json
from datetime import datetime, timezone

import pytest

pytestmark = pytest.mark.spark

etl = pytest.importorskip("etl_spark", reason="pyspark no instalado (uv sync --group dev)")
from test_spark_etl import escribir_descarga, serie, sesiones  # noqa: E402

UNIVERSO = ["AAA", "BBB", "CCC"]


def _uri(path):
    return path.resolve().as_uri()


def _sin_ingesta(df):
    return df.drop("ingested_at")


def test_raw_por_uri_igual_que_carpeta(spark, requiere_escritura_spark, tmp_path):
    raw = tmp_path / "lake" / "raw"
    dias = sesiones(70)
    escribir_descarga(raw, "20260101T000000Z", {t: serie(dias) for t in UNIVERSO}, "2026-06-01T00:00:00+00:00")
    (raw / "yahoo" / "_fallidas").mkdir()
    ahora = datetime.now(timezone.utc)
    local, remoto = {}, {}
    p_local, _, f_local = etl.procesar(spark, raw, UNIVERSO, ahora, local, base=tmp_path)
    p_remoto, _, f_remoto = etl.procesar(spark, _uri(raw), UNIVERSO, ahora, remoto, base=tmp_path)
    # Mismo linaje lógico (lake/raw/...) venga el raw del disco o de la URI.
    assert remoto["source_manifests"] == local["source_manifests"] == ["lake/raw/yahoo/20260101T000000Z/manifest.json"]
    assert remoto["raw_dirs_ignored"] == local["raw_dirs_ignored"] == ["_fallidas"]
    assert remoto["read"] == local["read"] == 210 and remoto["files_read"] == 3
    assert _sin_ingesta(p_local).exceptAll(_sin_ingesta(p_remoto)).count() == 0
    assert _sin_ingesta(p_remoto).exceptAll(_sin_ingesta(p_local)).count() == 0
    assert [tuple(r) for r in f_local] == [tuple(r) for r in f_remoto]


def test_raw_por_uri_verifica_sha_y_ficheros(spark, requiere_escritura_spark, tmp_path):
    raw = tmp_path / "lake" / "raw"
    carpeta = escribir_descarga(raw, "20260101T000000Z", {"AAA": serie(sesiones(70))}, "2026-06-01T00:00:00+00:00")
    fichero = carpeta / "AAA.json"
    fichero.write_bytes(fichero.read_bytes() + b" ")
    with pytest.raises(etl.EtlBloqueado, match="lake/raw/yahoo/20260101T000000Z/AAA.json") as excinfo:
        etl.procesar(spark, _uri(raw), ["AAA"], datetime.now(timezone.utc), {}, base=tmp_path)
    assert excinfo.value.codigo == "raw_sha_mismatch"
    fichero.unlink()
    with pytest.raises(etl.EtlBloqueado) as excinfo:
        etl.procesar(spark, _uri(raw), ["AAA"], datetime.now(timezone.utc), {}, base=tmp_path)
    assert excinfo.value.codigo == "raw_missing"


def test_run_con_lake_remoto_lee_el_raw_del_lake(spark, requiere_delta, tmp_path):
    """Con un lake URI y sin raw_root, el raw se lee de <lake>/raw; Delta y cuarentena van al
    lake y features.csv y quality.json quedan en local (los lee publish.py)."""
    lake = tmp_path / "bucket"
    dias = sesiones(70)
    ficheros = {t: serie(dias) for t in UNIVERSO}
    ficheros["CCC"] = serie(dias, [None if i == 40 else 100.0 + i for i in range(70)])   # 1 fila a cuarentena
    escribir_descarga(lake / "raw", "20260101T000000Z", ficheros, "2026-06-01T00:00:00+00:00")
    salida = tmp_path / "salida"
    informe = etl.run(output_root=salida, universo=UNIVERSO, spark=spark, lake_uri=_uri(lake))
    assert informe["result"] in ("ok", "warning")
    assert informe["raw_uri"] == _uri(lake) + "/raw" and informe["lake_uri"] == _uri(lake)
    assert informe["source_manifests"] == ["lake/raw/yahoo/20260101T000000Z/manifest.json"]
    assert informe["rejected"] == informe["quarantine_reread"] == 1
    assert informe["outputs"]["quarantine_path"] == _uri(lake) + "/quarantine/prices"
    assert (lake / "quarantine/prices").is_dir() and (lake / "clean/prices/_delta_log").is_dir()
    assert (lake / "curated/features/_delta_log").is_dir()
    # En local solo quedan los CSV ligeros (como features.csv); la tabla Delta clean vive en el lake.
    assert not (salida / "lake/clean/prices").exists() and (salida / "lake/clean/prices.csv").is_file()
    csv_path = salida / "lake/curated/features.csv"
    calidad = json.loads((salida / "reports/quality.json").read_text(encoding="utf-8"))
    assert calidad["outputs"]["features_csv_sha256"] == hashlib.sha256(csv_path.read_bytes()).hexdigest()


def test_run_con_vacuum_y_sin_validacion_de_fuentes(spark, requiere_delta, tmp_path):
    """--vacuum (30 días) tras escribir en el lake URI: no borra nada reciente y queda en
    quality.json. Sin reports/validacion_fuentes.json el control discrepancia_fuentes consta
    como desactivado y no cambia el resultado."""
    lake = tmp_path / "bucket"
    escribir_descarga(lake / "raw", "20260101T000000Z", {t: serie(sesiones(70)) for t in UNIVERSO},
                      "2026-06-01T00:00:00+00:00")
    salida = tmp_path / "salida"
    for _ in range(2):
        informe = etl.run(output_root=salida, universo=UNIVERSO, spark=spark, lake_uri=_uri(lake),
                          vacuum={"horas": etl.VACUUM_RETENCION_HORAS})
    assert informe["vacuum"]["clean"] == {"retain_hours": 720, "dry_run": False, "files_deleted": 0, "sample": []}
    assert informe["vacuum"]["features"]["files_deleted"] == 0
    v = informe["source_validation"]
    assert v["enabled"] is False and "desactivado" in v["detail"]
    assert not any(w["code"] == "discrepancia_fuentes" for w in informe["warnings"])
    calidad = json.loads((salida / "reports/quality.json").read_text(encoding="utf-8"))
    assert calidad["vacuum"] == informe["vacuum"]
