"""Historial y time travel de las tablas Delta del lake (clean/prices y curated/features).

Se ejecuta dentro de la imagen de Spark (Python 3.8), con el paquete de Delta del servicio etl:

    docker compose run --rm -T etl --master "local[1]" /workspace/scripts/delta_historial.py \\
        --salida /workspace/docs/evidencias/<fecha>_delta/historial.json

Para cada tabla muestra:
* DESCRIBE HISTORY: versión, fecha, operación (CONVERT / WRITE / MERGE), parámetros y métricas
  (filas insertadas, actualizadas, borradas; ficheros añadidos y eliminados);
* por cada versión, leída con versionAsOf (time travel): filas, claves distintas y duplicados;
* versión 0 frente a la última: filas que solo están en una de las dos (sin las columnas de
  hora de ejecución, ingested_at / etl_run_at). 0 y 0 => el reproceso no ha cambiado el contenido.
Solo lee: no escribe en el lake.
"""
import argparse
import json
import sys
from pathlib import Path

from pyspark.sql import functions as F

import etl_spark

TABLAS = (
    ("clean/prices", ("ticker", "date"), ("ingested_at",)),
    ("curated/features", ("snapshot_date", "ticker"), ("etl_run_at",)),
)


def resumen_version(spark, ruta, version, clave):
    df = etl_spark.leer_delta(spark, ruta, version=version)
    filas, claves = df.agg(F.count(F.lit(1)), F.countDistinct(*clave)).first()
    return {"version": version, "filas": int(filas), "claves_distintas": int(claves),
            "duplicados": int(filas - claves)}


def comparar(spark, ruta, v_a, v_b, excluir):
    a = etl_spark.leer_delta(spark, ruta, version=v_a)
    b = etl_spark.leer_delta(spark, ruta, version=v_b)
    columnas = sorted(set(a.columns) & set(b.columns) - set(excluir))
    a, b = a.select(*columnas), b.select(*columnas)
    return {"versiones": [v_a, v_b], "columnas_comparadas": len(columnas), "excluidas": list(excluir),
            "solo_en_v{}".format(v_a): a.exceptAll(b).count(), "solo_en_v{}".format(v_b): b.exceptAll(a).count()}


def informe_tabla(spark, lake, relativa, clave, excluir):
    ruta = etl_spark.ruta_lake(lake, relativa)
    if not etl_spark.es_delta(spark, ruta):
        return {"tabla": relativa, "delta": False}
    historial = etl_spark.historial_delta(spark, ruta)
    versiones = sorted(h["version"] for h in historial)
    salida = {"tabla": relativa, "delta": True, "clave": list(clave), "historial": historial,
              "versiones": [resumen_version(spark, ruta, v, clave) for v in versiones]}
    salida["v0_frente_a_ultima"] = comparar(spark, ruta, versiones[0], versiones[-1], excluir)
    if len(versiones) > 2:
        salida["penultima_frente_a_ultima"] = comparar(spark, ruta, versiones[-2], versiones[-1], excluir)
    return salida


def imprimir(tabla):
    print("=" * 78)
    print("Tabla Delta: lake/{}".format(tabla["tabla"]))
    if not tabla["delta"]:
        print("  (no es una tabla Delta)")
        return
    print("DESCRIBE HISTORY")
    for h in tabla["historial"]:
        parametros = {k: v for k, v in h["parameters"].items() if k in ("mode", "partitionBy", "predicate")}
        print("  v{:<3} {}  {:<8} {}".format(h["version"], h["timestamp"], h["operation"],
                                              json.dumps(parametros, ensure_ascii=False)))
        print("        métricas: {}".format(json.dumps(h["metrics"], sort_keys=True)))
    print("Time travel (versionAsOf): filas / claves distintas / duplicados")
    for v in tabla["versiones"]:
        print("  v{:<3} {:>7} / {:>7} / {}".format(v["version"], v["filas"], v["claves_distintas"], v["duplicados"]))
    for nombre in ("v0_frente_a_ultima", "penultima_frente_a_ultima"):
        if nombre in tabla:
            c = tabla[nombre]
            a, b = c["versiones"]
            print("Contenido v{} frente a v{} (sin {}): solo en v{} = {}, solo en v{} = {}".format(
                a, b, ", ".join(c["excluidas"]), a, c["solo_en_v{}".format(a)], b, c["solo_en_v{}".format(b)]))


def main():
    parser = argparse.ArgumentParser(description="DESCRIBE HISTORY y time travel de las tablas Delta del lake.")
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--salida", type=Path, help="JSON con el resultado (opcional)")
    args = parser.parse_args()
    lake_uri, conf_lake, _ = etl_spark.configuracion_lake(local=args.root / "lake")
    spark = etl_spark.crear_sesion(conf_lake, nombre="delta-historial", master="local[1]")
    spark.sparkContext.setLogLevel("ERROR")
    try:
        etl_spark.exigir_delta(spark)
        tablas = [informe_tabla(spark, lake_uri, *t) for t in TABLAS]
    finally:
        spark.stop()
    for tabla in tablas:
        imprimir(tabla)
    if args.salida:
        args.salida.parent.mkdir(parents=True, exist_ok=True)
        args.salida.write_text(json.dumps({"lake": "lake" if not etl_spark.es_remoto(lake_uri) else lake_uri,
                                           "tablas": tablas}, ensure_ascii=False, indent=2) + "\n",
                               encoding="utf-8")
    sin_duplicados = all(v["duplicados"] == 0 for t in tablas if t["delta"] for v in t["versiones"])
    return 0 if sin_duplicados else 1


if __name__ == "__main__":
    sys.exit(main())
