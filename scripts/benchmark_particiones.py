"""Comparativa de particionados con tiempos medidos (ampliación del apartado 7 del enunciado).

Se ejecuta dentro de la imagen de Spark (Python 3.8), igual que el ETL:

    docker compose run --rm etl --master "local[2]" /workspace/scripts/benchmark_particiones.py

(en Git Bash de Windows, anteponer MSYS_NO_PATHCONV=1 para que no reescriba las rutas).

Qué hace:
1. Precios (~19.400 filas): toma el clean actual de lake/clean/prices. Si es Parquet, lo lee
   tal cual. Si ya es Delta (_delta_log) lo lee como Delta (versión actual; el servicio etl de
   compose.yaml carga delta-spark con --packages); si el paquete no está cargado, NO lee los
   Parquet sueltos (en Delta pueden quedar ficheros de versiones anteriores) sino que regenera
   la tabla en memoria desde el raw con el mismo código del ETL (etl_spark.procesar: SHA-256,
   extracción, calidad y deduplicación) sin escribir nada en lake/. Con --desde-raw se fuerza
   esta segunda vía.
2. GDELT (~714.000 eventos de 7 días): para que el tamaño pese algo más que el overhead de
   Spark, descomprime los ZIP del raw de GDELT (verificados contra su manifest con
   etl_eventos.buscar_entradas) en .work/benchmark/_gdelt_csv y tipa TODOS los eventos (no solo
   los de conflicto que guarda clean/geo_events). Si no hay raw de GDELT local, se omite.
3. Escribe cada tabla en varias variantes en .work/benchmark/ (ignorado por Git) y relee cada
   variante para comprobar que tiene las mismas filas que el origen.
4. Mide consultas típicas: cada medición crea el DataFrame desde cero (spark.read: incluye el
   listado de ficheros y la poda de particiones) y lo materializa con collect(). Se hace
   --calentamiento rondas sin contar y --repeticiones rondas medidas, intercalando variantes en
   cada ronda (así la caché del sistema operativo y la JIT de la JVM afectan a todas por igual).
   Se informa mediana, mínimo y máximo, y los ficheros y bytes que Spark ha leído de verdad
   (métricas numFiles/filesSize del FileSourceScanExec; AQE desactivado para que el plan
   físico sea estable y las métricas sean accesibles).
   Todo se mide en dos ubicaciones: la carpeta del repo montada en el contenedor (donde
   trabaja el ETL) y el disco interno del contenedor (/tmp), para separar el coste propio del
   particionado del coste de cada operación de fichero sobre el montaje de Windows.
5. Guarda reports/benchmark_particiones.json y un resumen en reports/benchmark_particiones.md.

Este fichero debe seguir siendo compatible con Python 3.8.
"""
import argparse
import json
import os
import platform
import shutil
import statistics
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

RAIZ = Path(__file__).resolve().parent.parent
if str(RAIZ) not in sys.path:
    sys.path.insert(0, str(RAIZ))

# Variantes: nombre -> columnas de partición (lista vacía = sin particionar, un único fichero).
VARIANTES_PRECIOS = (
    ("sin_particion", []),
    ("year_month", ["year", "month"]),   # la del lake actual (clean/prices)
    ("ticker", ["ticker"]),
    ("year", ["year"]),
)
VARIANTES_GDELT = (
    ("sin_particion", []),
    ("date_added", ["date_added"]),      # la del lake actual (clean/geo_events)
    ("actor1_country", ["actor1_country"]),  # partición de cardinalidad alta: muchos ficheros pequeños
)

MES_CONSULTA = (2025, 6)
TICKER_CONSULTA = "NVDA"
SESIONES_ULTIMAS = 60
DIA_GDELT = "2026-11-22"
PAIS_GDELT = "IRN"
PAISES_CONFLICTO = ("IRN", "ISR", "USA", "RUS", "UKR", "CHN")


# ---------------------------------------------------------------------------
# Consultas (cada una recibe el DataFrame recién leído y devuelve otro DataFrame)
# ---------------------------------------------------------------------------

def consultas_precios():
    anio, mes = MES_CONSULTA
    return (
        ("a_mes_todos_tickers",
         "Un mes concreto ({}-{:02d}) de todos los tickers: filas y cierre medio por ticker".format(anio, mes),
         lambda df: df.where((F.col("year") == anio) & (F.col("month") == mes))
         .groupBy("ticker").agg(F.count(F.lit(1)).alias("n"), F.avg("close").alias("close_medio"))),
        ("b_ticker_historico",
         "Todo el histórico de un ticker ({}): fecha, cierre y cierre ajustado".format(TICKER_CONSULTA),
         lambda df: df.where(F.col("ticker") == TICKER_CONSULTA).select("date", "close", "adj_close")),
        ("c_ultimas_60_sesiones",
         "Últimas {} sesiones de un ticker ({})".format(SESIONES_ULTIMAS, TICKER_CONSULTA),
         lambda df: df.where(F.col("ticker") == TICKER_CONSULTA).select("date", "adj_close")
         .orderBy(F.col("date").desc()).limit(SESIONES_ULTIMAS)),
        ("d_recuento_total", "Recuento total de filas",
         lambda df: df.agg(F.count(F.lit(1)).alias("n"))),
    )


def consultas_gdelt():
    return (
        ("a_un_dia", "Eventos añadidos un día ({}): recuento y Goldstein medio".format(DIA_GDELT),
         lambda df: df.where(F.col("date_added") == F.lit(DIA_GDELT).cast("date"))
         .agg(F.count(F.lit(1)).alias("n"), F.avg("goldstein_scale").alias("goldstein_medio"))),
        ("b_un_pais", "Eventos con actor1 de un país ({}) por código raíz CAMEO".format(PAIS_GDELT),
         lambda df: df.where(F.col("actor1_country") == PAIS_GDELT)
         .groupBy("event_root_code").agg(F.count(F.lit(1)).alias("n"))),
        ("c_filtro_conflicto", "Filtro real de geo_events: CAMEO 18-20 entre países distintos de la lista",
         lambda df: df.where(F.col("event_root_code").isin("18", "19", "20")
                             & (F.col("actor1_country") != F.col("actor2_country"))
                             & (F.col("actor1_country").isin(*PAISES_CONFLICTO)
                                | F.col("actor2_country").isin(*PAISES_CONFLICTO)))
         .groupBy("date_added").agg(F.count(F.lit(1)).alias("n"), F.sum("num_mentions").alias("menciones"))),
        ("d_recuento_total", "Recuento total de filas",
         lambda df: df.agg(F.count(F.lit(1)).alias("n"))),
    )


# ---------------------------------------------------------------------------
# Origen de los datos
# ---------------------------------------------------------------------------

def precios_desde_raw(spark, lake):
    """Regenera clean/prices en memoria con el código del ETL (sin escribir en lake/)."""
    import etl_spark
    universo = etl_spark.leer_universo(RAIZ / "config.toml")
    informe = {}
    prices, _, _ = etl_spark.procesar(spark, Path(lake) / "raw", universo, datetime.now(timezone.utc),
                                      informe, base=RAIZ)
    return prices, {"origen": "raw regenerado con etl_spark.procesar (mismo código de extracción, "
                              "calidad y deduplicación que el ETL)",
                    "source_manifests": informe.get("source_manifests")}


def leer_precios(spark, lake, desde_raw=False):
    clean = Path(lake) / "clean" / "prices"
    if desde_raw or not clean.exists():
        return precios_desde_raw(spark, lake)
    if (clean / "_delta_log").exists():
        try:
            return (spark.read.format("delta").load(str(clean)),
                    {"origen": "lake/clean/prices (Delta, versión actual)"})
        except Exception as error:  # paquete delta-spark no cargado en esta sesión
            print("Aviso: no se puede leer Delta ({}); se regenera desde el raw.".format(
                type(error).__name__), file=sys.stderr)
            return precios_desde_raw(spark, lake)
    return spark.read.parquet(str(clean)), {"origen": "lake/clean/prices (Parquet)"}


def leer_gdelt(spark, lake, trabajo):
    """Todos los eventos GDELT del raw local, tipados (None si no hay raw de GDELT)."""
    import etl_eventos
    entradas, manifiestos = etl_eventos.buscar_entradas(Path(lake) / "raw", "gdelt", ("events_v1_diario",), base=RAIZ)
    entradas = [e for e in entradas if e.get("tipo") == "events"]
    if not entradas:
        return None, {"origen": "sin raw de GDELT local (se regenera con fuentes.py)"}
    if trabajo.exists():
        shutil.rmtree(str(trabajo))
    extraidos = etl_eventos.extraer_gdelt(entradas, trabajo)
    df = etl_eventos.leer_gdelt(spark, extraidos)
    tipado = df.select(
        F.col("GLOBALEVENTID").cast("long").alias("event_id"),
        F.to_date("SQLDATE", "yyyyMMdd").alias("event_date"),
        F.to_date(F.substring("DATEADDED", 1, 8), "yyyyMMdd").alias("date_added"),
        F.col("Actor1CountryCode").alias("actor1_country"),
        F.col("Actor2CountryCode").alias("actor2_country"),
        F.col("EventCode").alias("event_code"),
        F.col("EventRootCode").alias("event_root_code"),
        F.col("GoldsteinScale").cast("double").alias("goldstein_scale"),
        F.col("NumMentions").cast("int").alias("num_mentions"),
        F.col("AvgTone").cast("double").alias("avg_tone"),
        F.col("ActionGeo_CountryCode").alias("action_geo_country"),
        F.col("SOURCEURL").alias("source_url"))
    return tipado, {"origen": "lake/raw/gdelt (ZIP verificados con SHA-256 y descomprimidos en .work)",
                    "manifiestos": [m["manifest"] for m in manifiestos],
                    "ficheros": [e["raw_file"] for e in entradas]}


# ---------------------------------------------------------------------------
# Escritura de variantes y medición
# ---------------------------------------------------------------------------

def _ruta(path):
    try:
        return Path(path).resolve().relative_to(RAIZ).as_posix()
    except ValueError:
        return Path(path).as_posix()


def ficheros_parquet(path):
    return [p for p in Path(path).rglob("*.parquet") if p.is_file()]


def escribir_variantes(spark, df, base, variantes, filas_origen):
    info = {}
    for nombre, particion in variantes:
        destino = Path(base) / nombre
        if particion:
            escritor = df.repartition(*particion).write.mode("overwrite").partitionBy(*particion)
        else:
            escritor = df.coalesce(1).write.mode("overwrite")
        inicio = time.perf_counter()
        escritor.parquet(str(destino))
        segundos = time.perf_counter() - inicio
        releidas = spark.read.parquet(str(destino)).count()
        if releidas != filas_origen:
            raise ValueError("La variante {} tiene {} filas; se esperaban {}.".format(nombre, releidas, filas_origen))
        ficheros = ficheros_parquet(destino)
        tamanos = [p.stat().st_size for p in ficheros]
        info[nombre] = {
            "particion": particion, "path": _ruta(destino), "filas": releidas,
            "ficheros_parquet": len(ficheros), "bytes_total": sum(tamanos),
            "bytes_fichero_mediana": int(statistics.median(tamanos)) if tamanos else 0,
            "bytes_fichero_min": min(tamanos) if tamanos else 0,
            "particiones": len({p.parent for p in ficheros}) if particion else 0,
            "segundos_escritura": round(segundos, 3),
        }
    return info


def metricas_scan(df):
    """Ficheros y bytes que el FileSourceScanExec ha seleccionado tras la poda de particiones."""
    plan = df._jdf.queryExecution().executedPlan()
    hojas = plan.collectLeaves().iterator()
    total = {"ficheros_leidos": 0, "bytes_leidos": 0}
    while hojas.hasNext():
        nodo = hojas.next()
        metricas = nodo.metrics()
        for clave, destino in (("numFiles", "ficheros_leidos"), ("filesSize", "bytes_leidos")):
            opcion = metricas.get(clave)
            if opcion.isDefined():
                total[destino] += int(opcion.get().value())
    return total


def _normalizar(valor):
    """Las sumas en coma flotante dependen del orden en que se leen las filas: se comparan
    los resultados con 9 cifras significativas."""
    return "{:.9g}".format(valor) if isinstance(valor, float) else str(valor)


def medir(spark, base, variantes, consultas, repeticiones, calentamiento):
    tiempos = {(v, q[0]): [] for v, _ in variantes for q in consultas}
    resultados, metricas = {}, {}
    nombres = [v for v, _ in variantes]
    for ronda in range(calentamiento + repeticiones):
        # Se rota el orden de las variantes en cada ronda para no favorecer a ninguna.
        orden = nombres[ronda % len(nombres):] + nombres[:ronda % len(nombres)]
        for variante in orden:
            path = str(Path(base) / variante)
            for clave, _, consulta in consultas:
                inicio = time.perf_counter()
                df = consulta(spark.read.parquet(path))
                filas = df.collect()
                segundos = time.perf_counter() - inicio
                if ronda >= calentamiento:
                    tiempos[(variante, clave)].append(segundos)
                if ronda == 0:
                    metricas[(variante, clave)] = metricas_scan(df)
                    resultados[(variante, clave)] = sorted(tuple(_normalizar(x) for x in r) for r in filas)
    salida = {}
    for clave, descripcion, _ in consultas:
        referencia = resultados[(nombres[0], clave)]
        salida[clave] = {"descripcion": descripcion, "filas_resultado": len(referencia), "variantes": {}}
        for variante in nombres:
            # Todas las variantes deben devolver exactamente el mismo resultado.
            if resultados[(variante, clave)] != referencia:
                raise ValueError("La consulta {} da otro resultado en {}.".format(clave, variante))
            serie = tiempos[(variante, clave)]
            salida[clave]["variantes"][variante] = dict(
                metricas[(variante, clave)],
                mediana_ms=round(statistics.median(serie) * 1000, 1),
                min_ms=round(min(serie) * 1000, 1), max_ms=round(max(serie) * 1000, 1),
                tiempos_ms=[round(s * 1000, 1) for s in serie])
    return salida


# ---------------------------------------------------------------------------
# Resumen
# ---------------------------------------------------------------------------

def tabla_markdown(titulo, tabla):
    variantes = list(tabla["variantes"])
    lineas = ["### " + titulo, "",
              "| Variante | Partición | Ficheros | Tamaño total | Fichero mediano | " +
              " | ".join(tabla["consultas"]) + " |",
              "|---|---|---:|---:|---:|" + "---:|" * len(tabla["consultas"])]
    for v in variantes:
        info = tabla["variantes"][v]
        celdas = []
        for clave in tabla["consultas"]:
            m = tabla["mediciones"][clave]["variantes"][v]
            celdas.append("{:.0f} ms ({} fich.)".format(m["mediana_ms"], m["ficheros_leidos"]))
        lineas.append("| {} | {} | {} | {:.1f} KB | {:.1f} KB | {} |".format(
            v, ", ".join(info["particion"]) or "—", info["ficheros_parquet"], info["bytes_total"] / 1024,
            info["bytes_fichero_mediana"] / 1024, " | ".join(celdas)))
    lineas.append("")
    for clave in tabla["consultas"]:
        lineas.append("- `{}`: {}".format(clave, tabla["mediciones"][clave]["descripcion"]))
    lineas.append("")
    return lineas


def escribir_resumen(informe, path):
    lineas = ["# Comparativa de particionados (generado por scripts/benchmark_particiones.py)", "",
              "Fecha: {} · Spark {} · master {} · {} repeticiones medidas (+{} de calentamiento) · mediana en ms "
              "y, entre paréntesis, ficheros Parquet que Spark ha leído tras la poda.".format(
                  informe["generado"], informe["entorno"]["spark"], informe["entorno"]["master"],
                  informe["parametros"]["repeticiones"], informe["parametros"]["calentamiento"]), ""]
    for nombre, descripcion in informe["escenarios"].items():
        lineas.append("- Escenario `{}`: {}".format(nombre, descripcion))
    lineas.append("")
    for clave, titulo in (("precios", "Precios (clean/prices)"), ("gdelt", "GDELT (todos los eventos de 7 días)")):
        tabla = informe.get(clave)
        if tabla and tabla.get("escenarios"):
            lineas += ["## {} · {} filas".format(titulo, tabla["filas"]), "", "Origen: " + tabla["origen"]["origen"], ""]
            for escenario, datos in tabla["escenarios"].items():
                lineas += tabla_markdown("Escenario `{}`".format(escenario), dict(datos, consultas=tabla["consultas"]))
        elif tabla:
            lineas += ["## " + titulo, "", "Omitido: " + tabla["origen"]["origen"], ""]
    Path(path).write_text("\n".join(lineas), encoding="utf-8")


def ejecutar_tabla(spark, df, origen, escenarios, tabla, variantes, consultas, args):
    """Escribe las variantes en cada escenario de almacenamiento y mide las consultas."""
    df = df.cache()
    filas = df.count()
    print("Origen {}: {} filas".format(origen["origen"], filas), flush=True)
    resultado = {"origen": origen, "filas": filas, "consultas": [c[0] for c in consultas], "escenarios": {}}
    for nombre, base in escenarios:
        base = Path(base) / tabla
        info = escribir_variantes(spark, df, base, variantes, filas)
        mediciones = medir(spark, base, variantes, consultas, args.repeticiones, args.calentamiento)
        resultado["escenarios"][nombre] = {"variantes": info, "mediciones": mediciones}
        print("  {} / {}: medido".format(tabla, nombre), flush=True)
    df.unpersist()
    return resultado


def main(argv=None):
    parser = argparse.ArgumentParser(description="Comparativa de particionados con tiempos medidos.")
    parser.add_argument("--lake", type=Path, default=RAIZ / "lake")
    parser.add_argument("--trabajo", type=Path, default=RAIZ / ".work" / "benchmark")
    parser.add_argument("--informe", type=Path, default=RAIZ / "reports" / "benchmark_particiones.json")
    parser.add_argument("--trabajo-contenedor", default="/tmp/benchmark_particiones",
                        help="segunda ubicación, en el disco interno del contenedor ('' para omitirla)")
    parser.add_argument("--repeticiones", type=int, default=5)
    parser.add_argument("--calentamiento", type=int, default=1)
    parser.add_argument("--desde-raw", action="store_true", help="regenerar los precios desde el raw")
    parser.add_argument("--sin-gdelt", action="store_true")
    args = parser.parse_args(argv)

    import etl_spark
    constructor = (SparkSession.builder.appName("LaSalle-RA1-benchmark")
                   .config("spark.sql.session.timeZone", "UTC")
                   .config("spark.sql.shuffle.partitions", "2")
                   .config("spark.sql.adaptive.enabled", "false")
                   .config("spark.ui.enabled", "false"))
    # Extensión y catálogo de Delta (los mismos que el ETL). Si el jar no está cargado, Spark
    # solo avisa y leer_precios cae a la regeneración desde el raw.
    for clave, valor in getattr(etl_spark, "DELTA_CONF", {}).items():
        constructor = constructor.config(clave, valor)
    spark = constructor.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    inicio = time.perf_counter()
    try:
        informe = {
            "generado": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "entorno": {"spark": spark.version, "master": spark.sparkContext.master,
                        "nucleos": spark.sparkContext.defaultParallelism, "python": platform.python_version(),
                        "so": platform.platform(), "cpus_contenedor": os.cpu_count()},
            "parametros": {"repeticiones": args.repeticiones, "calentamiento": args.calentamiento,
                           "aqe": False, "mes": "{}-{:02d}".format(*MES_CONSULTA), "ticker": TICKER_CONSULTA,
                           "dia_gdelt": DIA_GDELT, "pais_gdelt": PAIS_GDELT},
            "escenarios": {
                "montaje_windows": ("variantes en .work/benchmark, dentro de la carpeta del repo montada en el "
                                    "contenedor (Windows -> Docker Desktop/WSL2): es donde trabaja el ETL; "
                                    "cada operación sobre un fichero o carpeta cruza el montaje"),
            },
            "metodo": ("Cada medición = spark.read.parquet (listado y poda) + consulta + collect(). Rondas "
                       "intercaladas con orden de variantes rotado; la primera ronda es de calentamiento y "
                       "no cuenta. ficheros_leidos/bytes_leidos = métricas numFiles/filesSize del scan."),
        }
        escenarios = [("montaje_windows", args.trabajo)]
        if args.trabajo_contenedor:
            escenarios.append(("disco_contenedor", Path(args.trabajo_contenedor)))
            informe["escenarios"]["disco_contenedor"] = (
                "variantes en {} (disco interno del contenedor, ext4 de WSL2): mismo código, sin la "
                "latencia del montaje; se borra al terminar".format(args.trabajo_contenedor))
        precios, origen = leer_precios(spark, args.lake, args.desde_raw)
        precios = (precios.withColumn("year", F.year("date")) if "year" not in precios.columns else precios)
        precios = (precios.withColumn("month", F.month("date")) if "month" not in precios.columns else precios)
        informe["precios"] = ejecutar_tabla(spark, precios, origen, escenarios, "precios",
                                            VARIANTES_PRECIOS, consultas_precios(), args)
        if not args.sin_gdelt:
            gdelt, origen_g = leer_gdelt(spark, args.lake, args.trabajo / "_gdelt_csv")
            if gdelt is None:
                informe["gdelt"] = {"origen": origen_g}
            else:
                informe["gdelt"] = ejecutar_tabla(spark, gdelt, origen_g, escenarios, "gdelt",
                                                  VARIANTES_GDELT, consultas_gdelt(), args)
                shutil.rmtree(str(args.trabajo / "_gdelt_csv"), ignore_errors=True)
        if args.trabajo_contenedor:
            shutil.rmtree(args.trabajo_contenedor, ignore_errors=True)
        informe["segundos_totales"] = round(time.perf_counter() - inicio, 1)
        args.informe.parent.mkdir(parents=True, exist_ok=True)
        args.informe.write_text(json.dumps(informe, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
        escribir_resumen(informe, args.informe.with_suffix(".md"))
        print(args.informe.with_suffix(".md").read_text(encoding="utf-8"))
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    sys.exit(main())
