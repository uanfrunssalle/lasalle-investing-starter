"""Huella del lake para demostrar que el reproceso es idempotente.

Se ejecuta dentro de la imagen de Spark (Python 3.8), igual que el ETL:

    docker compose run --rm etl --master "local[1]" /workspace/scripts/huella_lake.py \
        --salida /workspace/.work/huella.json

Escribe un JSON con:
* raw: SHA-256 de cada fichero de lake/raw y si coincide con su manifiesto;
* clean: filas, claves (ticker, date) distintas, duplicados y un hash del CONTENIDO ordenado
  (sin ingested_at, que es la hora de la ejecución; los nombres part-*.parquet cambian en
  cada escritura, por eso no se comparan bytes de Parquet);
* quarantine: filas, claves (ticker, download_id, date, row_index) distintas y motivos;
* features: filas por snapshot_date y hash del contenido (sin etl_run_at), SHA de features.csv;
* quality: los recuentos de reports/quality.json (sin marcas de tiempo).
Dos ejecuciones seguidas del ETL sobre el mismo raw deben dar exactamente la misma huella.
"""
import argparse
import hashlib
import json
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

CAMPOS_QUALITY = ("result", "read", "passed", "rejected", "rejected_by_reason", "flagged_by_reason",
                  "deduplicated", "superseded_rows", "superseded_total", "clean", "parquet_reread",
                  "quarantine_reread", "features_reread", "companies", "snapshot_date", "cut_date",
                  "source_manifests", "checks", "stop_reasons", "features_history_snapshots")


def sha256_fichero(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def huella_raw(root):
    raw = root / "lake" / "raw"
    ficheros = {p.relative_to(root).as_posix(): sha256_fichero(p) for p in sorted(raw.rglob("*")) if p.is_file()}
    distintos = []
    for manifiesto in sorted(raw.glob("*/*/manifest.json")):
        for entrada in json.loads(manifiesto.read_text(encoding="utf-8")).get("files", []):
            nombre = (manifiesto.parent / entrada["file"]).relative_to(root).as_posix()
            if ficheros.get(nombre) != entrada.get("sha256"):
                distintos.append(nombre)
    return {"ficheros": len(ficheros), "sha256": ficheros, "coinciden_con_manifiesto": not distintos,
            "distintos_del_manifiesto": distintos}


def hash_contenido(df, excluir, orden):
    columnas = sorted(c for c in df.columns if c not in excluir)
    h = hashlib.sha256()
    for fila in df.select(*columnas).orderBy(*orden).collect():
        h.update(repr(tuple(fila)).encode("utf-8"))
        h.update(b"\n")
    return {"columnas": columnas, "sha256": h.hexdigest()}


def huella_clean(spark, path):
    df = spark.read.parquet(str(path))
    filas, claves = df.agg(F.count(F.lit(1)), F.countDistinct("ticker", "date")).first()
    return {"filas": int(filas), "claves_ticker_date_distintas": int(claves), "duplicados": int(filas - claves),
            "filas_por_ticker": {r["ticker"]: int(r["count"]) for r in df.groupBy("ticker").count().collect()},
            "contenido": hash_contenido(df, ("ingested_at",), ("ticker", "date", "download_id"))}


def huella_cuarentena(spark, path):
    if not path.exists():
        return None
    df = spark.read.parquet(str(path))
    clave = ("ticker", "download_id", "date", "row_index")
    filas, claves = df.agg(F.count(F.lit(1)), F.countDistinct(*clave)).first()
    return {"filas": int(filas), "claves_distintas": int(claves), "duplicados": int(filas - claves),
            "motivos": {r["reason"]: int(r["count"]) for r in df.groupBy("reason").count().collect()},
            "contenido": hash_contenido(df, ("ingested_at",), clave)}


def huella_features(spark, root):
    df = spark.read.option("mergeSchema", True).parquet(str(root / "lake/curated/features"))
    por_foto = {str(r["snapshot_date"]): int(r["count"]) for r in df.groupBy("snapshot_date").count().collect()}
    csv_path = root / "lake/curated/features.csv"
    return {"filas_por_snapshot_date": por_foto,
            "contenido_historial": hash_contenido(df, ("etl_run_at",), ("snapshot_date", "ticker")),
            "features_csv_sha256": sha256_fichero(csv_path) if csv_path.exists() else None}


def huella_quality(root):
    path = root / "reports/quality.json"
    if not path.exists():
        return None
    datos = json.loads(path.read_text(encoding="utf-8"))
    salida = {c: datos.get(c) for c in CAMPOS_QUALITY}
    salida["warnings"] = [w.get("code") for w in datos.get("warnings", [])]
    salida["features_csv_sha256"] = (datos.get("outputs") or {}).get("features_csv_sha256")
    return salida


def main():
    parser = argparse.ArgumentParser(description="Huella del lake (reproceso idempotente).")
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--salida", type=Path, required=True)
    args = parser.parse_args()
    spark = (SparkSession.builder.master("local[1]").appName("huella-lake")
             .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "1")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        huella = {"raw": huella_raw(args.root),
                  "clean": huella_clean(spark, args.root / "lake/clean/prices"),
                  "quarantine": huella_cuarentena(spark, args.root / "lake/quarantine/prices"),
                  "features": huella_features(spark, args.root),
                  "quality": huella_quality(args.root)}
    finally:
        spark.stop()
    args.salida.parent.mkdir(parents=True, exist_ok=True)
    args.salida.write_text(json.dumps(huella, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
