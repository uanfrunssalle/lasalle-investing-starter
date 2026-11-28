"""ETL PySpark de eventos: noticias, resultados y geopolítica -> clean -> curated/event_features.

Se ejecuta dentro del servicio eventos de Docker (imagen apache/spark:3.5.6, Python 3.8):

    docker compose run --rm eventos

Entradas (solo descargas completas: se ignoran _fallidas y .tmp-*; el SHA-256 de cada fichero
se verifica contra su manifest ANTES de leerlo, si no coincide el ETL se detiene sin escribir):
- lake/raw/finnhub/<run>/  dataset "noticias" (company-news) y "resultados" (calendar/earnings)
- lake/raw/marketaux/<run>/  dataset "noticias" (con sentimiento por entidad)
- lake/raw/alphavantage/<run>/  dataset "EARNINGS" (histórico de fechas de resultados)
- lake/raw/gdelt/<run>/  ficheros diarios v1 de eventos (ZIP con un TSV de 58 columnas)

Salidas (Parquet, sobrescritas en cada ejecución a partir de TODO el raw: reproceso idempotente):
- lake/clean/news/        ticker, published_at (UTC), source, publisher, headline, url, sentiment...
- lake/clean/earnings/    ticker, report_date, hour, eps_estimate, eps_actual, source...
- lake/clean/geo_events/  conflictos entre países (CAMEO 18-20) en los que participa IRN, ISR,
                          USA, RUS, UKR o CHN; partición por date_added
- lake/curated/event_features/  señal simple por (ticker, fecha): días hasta/desde resultados,
                          noticias en 7 días y actividad de conflicto en 7 días. NO se usa en la
                          estrategia ni en la publicación: se validará antes con el backtest.
- reports/quality_eventos.json  leídas, rechazadas por motivo, duplicadas, escritas y releídas.

Ubicación del lake: igual que etl_spark.py, la variable LAKE_URI (por defecto, la carpeta
local lake/). Con LAKE_URI=s3a://<bucket> (servicio eventos-r2 de compose.yaml) el raw se lee
DEL BUCKET (<bucket>/raw/<fuente>/..., listado con el FileSystem de Hadoop y SHA-256 calculado
por Spark con binaryFile, como etl_spark.RawHadoop) y clean/curated de eventos se escriben en
el bucket. Los ZIP de GDELT se descargan a la carpeta de trabajo local (.work/etl_eventos),
se vuelve a comprobar su SHA-256 y se descomprimen allí, porque Spark no lee ZIP.
reports/quality_eventos.json es siempre local.

Este fichero debe seguir siendo compatible con Python 3.8.
"""
import argparse
import hashlib
import io
import json
import shutil
import sys
import zipfile
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import (ArrayType, DoubleType, LongType, StringType, StructField,
                               StructType)

from common import ROOT, save_json, utc_now
from etl_spark import RawLocal, almacen_raw, configuracion_lake, es_remoto, ruta_lake

PAISES_CONFLICTO = ("IRN", "ISR", "USA", "RUS", "UKR", "CHN")
CODIGOS_RAIZ_CONFLICTO = ("18", "19", "20")   # CAMEO: agredir, luchar, violencia masiva
VENTANA_DIAS = 7
DIAS_FEATURES = 30
TOLERANCIA_VENTANA_DIAS = 1  # margen por zona horaria del proveedor al filtrar fechas de noticias

COLUMNAS_GDELT_V1 = (
    "GLOBALEVENTID", "SQLDATE", "MonthYear", "Year", "FractionDate",
    "Actor1Code", "Actor1Name", "Actor1CountryCode", "Actor1KnownGroupCode", "Actor1EthnicCode",
    "Actor1Religion1Code", "Actor1Religion2Code", "Actor1Type1Code", "Actor1Type2Code", "Actor1Type3Code",
    "Actor2Code", "Actor2Name", "Actor2CountryCode", "Actor2KnownGroupCode", "Actor2EthnicCode",
    "Actor2Religion1Code", "Actor2Religion2Code", "Actor2Type1Code", "Actor2Type2Code", "Actor2Type3Code",
    "IsRootEvent", "EventCode", "EventBaseCode", "EventRootCode", "QuadClass", "GoldsteinScale",
    "NumMentions", "NumSources", "NumArticles", "AvgTone",
    "Actor1Geo_Type", "Actor1Geo_FullName", "Actor1Geo_CountryCode", "Actor1Geo_ADM1Code",
    "Actor1Geo_Lat", "Actor1Geo_Long", "Actor1Geo_FeatureID",
    "Actor2Geo_Type", "Actor2Geo_FullName", "Actor2Geo_CountryCode", "Actor2Geo_ADM1Code",
    "Actor2Geo_Lat", "Actor2Geo_Long", "Actor2Geo_FeatureID",
    "ActionGeo_Type", "ActionGeo_FullName", "ActionGeo_CountryCode", "ActionGeo_ADM1Code",
    "ActionGeo_Lat", "ActionGeo_Long", "ActionGeo_FeatureID", "DATEADDED", "SOURCEURL")
CORRUPTA = "_corrupt_record"
SCHEMA_GDELT = StructType([StructField(c, StringType()) for c in COLUMNAS_GDELT_V1]
                          + [StructField(CORRUPTA, StringType())])

SCHEMA_FINNHUB_NOTICIA = StructType([
    StructField("id", LongType()), StructField("datetime", LongType()), StructField("headline", StringType()),
    StructField("source", StringType()), StructField("url", StringType()), StructField("related", StringType()),
    StructField("category", StringType())])
SCHEMA_MARKETAUX = StructType([StructField("data", ArrayType(StructType([
    StructField("uuid", StringType()), StructField("title", StringType()), StructField("url", StringType()),
    StructField("published_at", StringType()), StructField("source", StringType()),
    StructField("entities", ArrayType(StructType([
        StructField("symbol", StringType()), StructField("sentiment_score", DoubleType()),
        StructField("match_score", DoubleType())])))])))])
SCHEMA_FINNHUB_RESULTADOS = StructType([StructField("earningsCalendar", ArrayType(StructType([
    StructField("date", StringType()), StructField("hour", StringType()), StructField("symbol", StringType()),
    StructField("quarter", LongType()), StructField("year", LongType()),
    StructField("epsEstimate", DoubleType()), StructField("epsActual", DoubleType())])))])
SCHEMA_AV_EARNINGS = StructType([StructField("symbol", StringType()), StructField("quarterlyEarnings", ArrayType(
    StructType([StructField("fiscalDateEnding", StringType()), StructField("reportedDate", StringType()),
                StructField("reportedEPS", StringType()), StructField("estimatedEPS", StringType()),
                StructField("reportTime", StringType())])))])

COLUMNAS_NEWS = ("ticker", "published_at", "published_date", "source", "publisher", "headline", "url",
                 "sentiment", "provider_id", "provider_symbol", "download_id", "raw_file", "raw_sha256",
                 "downloaded_at")
COLUMNAS_EARNINGS = ("ticker", "report_date", "hour", "eps_estimate", "eps_actual", "fiscal_period", "source",
                     "provider_symbol", "download_id", "raw_file", "raw_sha256", "downloaded_at")
SCHEMA_ENTRADAS = StructType([StructField(c, StringType()) for c in (
    "clave", "ticker", "provider_symbol", "download_id", "raw_file", "raw_sha256", "downloaded_at",
    "ventana_desde", "ventana_hasta")])


class EtlEventosBloqueado(RuntimeError):
    """Un raw no supera la verificación: no se escribe nada."""


# ---------------------------------------------------------------------------
# Manifiestos (driver)
# ---------------------------------------------------------------------------

def _relativa(path, base):
    try:
        return Path(path).resolve().relative_to(Path(base).resolve()).as_posix()
    except ValueError:
        return Path(path).as_posix()


def buscar_entradas(raw_root, fuente, datasets, base=ROOT, almacen=None):
    """Entradas de los manifiestos completos de una fuente, con el SHA-256 ya verificado.

    ``almacen``: etl_spark.RawLocal (carpeta; por defecto) o etl_spark.RawHadoop (URI s3a://
    del bucket). ``raw_file`` es el linaje lógico (lake/raw/...) en los dos casos, así que
    clean es idéntico venga el raw del disco o del bucket."""
    almacen = almacen or RawLocal(raw_root, base)
    candidatos, manifiestos = [], []
    for carpeta in almacen.carpetas(fuente):
        manifest = almacen.ruta(fuente, carpeta, "manifest.json")
        if carpeta.startswith((".", "_")) or not almacen.existe(manifest):
            continue
        documento = json.loads(almacen.leer(manifest).decode("utf-8"))
        if documento.get("status") != "completo" or documento.get("dataset") not in datasets:
            continue
        manifiestos.append({"manifest": almacen.nombre(manifest), "dataset": documento["dataset"],
                            "ficheros": len(documento.get("files", []))})
        for entrada in documento.get("files", []):
            path = almacen.junto_a(manifest, entrada["file"])
            if not almacen.existe(path):
                raise EtlEventosBloqueado("Falta el fichero raw {}".format(almacen.nombre(path)))
            candidatos.append((carpeta, documento, entrada, path))
    # SHA-256 de todos los ficheros de una vez (en el bucket lo calcula Spark sin copia local).
    entradas = []
    for (carpeta, documento, entrada, path), suma in zip(candidatos, almacen.sha256([c[3] for c in candidatos])):
        if suma != entrada["sha256"]:
            raise EtlEventosBloqueado("SHA-256 distinto del manifest en {}".format(almacen.nombre(path)))
        parametros = documento.get("parametros", {})
        consulta = entrada.get("parametros") or {}
        entradas.append({
            "path": almacen.para_spark(path), "clave": "{}/{}".format(carpeta, entrada["file"]),
            "dataset": documento["dataset"], "ticker": entrada.get("ticker"),
            "provider_symbol": entrada.get("simbolo_proveedor"), "download_id": documento.get("run"),
            "raw_file": almacen.nombre(path), "raw_sha256": entrada["sha256"],
            "downloaded_at": entrada.get("downloaded_at"), "tipo": entrada.get("tipo"),
            "fecha": entrada.get("fecha"),
            "ventana_desde": consulta.get("from") or (consulta.get("published_after") or "")[:10]
            or parametros.get("from"),
            "ventana_hasta": consulta.get("to") or (consulta.get("published_before") or "")[:10]
            or parametros.get("to")})
    return entradas, manifiestos


def _df_entradas(spark, entradas):
    filas = [tuple(e.get(c) for c in SCHEMA_ENTRADAS.fieldNames()) for e in entradas]
    return F.broadcast(spark.createDataFrame(filas, SCHEMA_ENTRADAS))


def _clave_fichero():
    """'<run>/<fichero>' a partir de input_file_name(): une cada fila con su entrada del manifest."""
    return F.regexp_extract(F.input_file_name(), r"([^/]+/[^/]+)$", 1)


def _leer_json(spark, entradas, schema):
    if not entradas:
        return None
    return (spark.read.schema(schema).option("multiLine", True).json([e["path"] for e in entradas])
            .withColumn("clave", _clave_fichero()))


def _vacio(spark, columnas):
    tipos = {"published_at": "timestamp", "published_date": "date", "sentiment": "double", "report_date": "date",
             "eps_estimate": "double", "eps_actual": "double"}
    return spark.createDataFrame([], ", ".join("{} {}".format(c, tipos.get(c, "string")) for c in columnas))


# ---------------------------------------------------------------------------
# Noticias
# ---------------------------------------------------------------------------

def noticias_finnhub(spark, entradas):
    df = _leer_json(spark, entradas, SCHEMA_FINNHUB_NOTICIA)
    if df is None:
        return None
    return (df.join(_df_entradas(spark, entradas), "clave", "inner")
            .select("ticker", F.col("datetime").cast("timestamp").alias("published_at"),
                    F.lit("finnhub").alias("source"), F.col("source").alias("publisher"), "headline", "url",
                    F.lit(None).cast("double").alias("sentiment"), F.col("id").cast("string").alias("provider_id"),
                    "provider_symbol", "download_id", "raw_file", "raw_sha256", "downloaded_at",
                    "ventana_desde", "ventana_hasta"))


def noticias_marketaux(spark, entradas):
    df = _leer_json(spark, entradas, SCHEMA_MARKETAUX)
    if df is None:
        return None
    articulos = (df.join(_df_entradas(spark, entradas), "clave", "inner")
                 .select("*", F.explode_outer("data").alias("a")).where(F.col("a").isNotNull()))
    # Sentimiento del proveedor: media de sentiment_score de las entidades pedidas (acción local y ADR).
    puntuaciones = F.expr("transform(filter(a.entities, e -> array_contains(split(provider_symbol, ','), e.symbol)"
                          " AND e.sentiment_score IS NOT NULL), e -> e.sentiment_score)")
    return (articulos.withColumn("puntuaciones", puntuaciones)
            .select("ticker", F.col("a.published_at").cast("timestamp").alias("published_at"),
                    F.lit("marketaux").alias("source"), F.col("a.source").alias("publisher"),
                    F.col("a.title").alias("headline"), F.col("a.url").alias("url"),
                    F.when(F.size("puntuaciones") > 0,
                           F.expr("aggregate(puntuaciones, 0D, (acc, x) -> acc + x) / size(puntuaciones)"))
                    .alias("sentiment"),
                    F.col("a.uuid").alias("provider_id"), "provider_symbol", "download_id", "raw_file",
                    "raw_sha256", "downloaded_at", "ventana_desde", "ventana_hasta"))


def limpiar_noticias(df, universo):
    """Rechazo por motivo y deduplicación por (ticker, url). Devuelve (limpias, rechazadas, n_duplicadas)."""
    desde = F.date_sub(F.to_date("ventana_desde"), TOLERANCIA_VENTANA_DIAS)
    hasta = F.date_add(F.to_date("ventana_hasta"), TOLERANCIA_VENTANA_DIAS)
    fecha = F.to_date("published_at")
    motivo = (F.when(F.col("ticker").isNull() | ~F.col("ticker").isin(list(universo)), "ticker_fuera_de_universo")
              .when(F.col("headline").isNull() | (F.trim("headline") == ""), "sin_titular")
              .when(F.col("url").isNull() | ~F.col("url").rlike(r"^https?://"), "url_invalida")
              .when(F.col("published_at").isNull(), "fecha_invalida")
              .when(F.col("ventana_desde").isNotNull() & ((fecha < desde) | (fecha > hasta)), "fuera_de_ventana"))
    marcado = df.withColumn("motivo", motivo).cache()
    rechazadas = marcado.where(F.col("motivo").isNotNull())
    validas = marcado.where(F.col("motivo").isNull()).withColumn("url", F.trim("url"))
    # La misma noticia puede llegar por dos fuentes o en dos descargas: se queda una por (ticker, url),
    # con preferencia por la que trae sentimiento y, después, por la descarga más reciente.
    orden = Window.partitionBy("ticker", "url").orderBy(
        F.col("sentiment").isNull().asc(), F.col("downloaded_at").desc(), F.col("provider_id").asc())
    ranqueadas = validas.withColumn("_n", F.row_number().over(orden))
    limpias = (ranqueadas.where("_n = 1").withColumn("published_date", F.to_date("published_at"))
               .select(*COLUMNAS_NEWS))
    duplicadas = ranqueadas.where("_n > 1").count()
    return limpias, rechazadas, duplicadas


# ---------------------------------------------------------------------------
# Resultados
# ---------------------------------------------------------------------------

def resultados_finnhub(spark, entradas):
    df = _leer_json(spark, entradas, SCHEMA_FINNHUB_RESULTADOS)
    if df is None:
        return None
    return (df.join(_df_entradas(spark, entradas), "clave", "inner")
            .select("*", F.explode_outer("earningsCalendar").alias("e")).where(F.col("e").isNotNull())
            .select("ticker", F.col("e.date").alias("fecha_txt"), F.lower(F.trim("e.hour")).alias("hour"),
                    F.col("e.epsEstimate").alias("eps_estimate"), F.col("e.epsActual").alias("eps_actual"),
                    F.concat_ws("Q", F.col("e.year").cast("string"), F.col("e.quarter").cast("string"))
                    .alias("fiscal_period"),
                    F.lit("finnhub").alias("source"), "provider_symbol", "download_id", "raw_file", "raw_sha256",
                    "downloaded_at"))


def resultados_alphavantage(spark, entradas):
    df = _leer_json(spark, entradas, SCHEMA_AV_EARNINGS)
    if df is None:
        return None
    eps = lambda c: F.when(F.col(c).rlike(r"^-?[0-9.]+$"), F.col(c).cast("double"))  # "None" -> null
    hora = (F.when(F.col("e.reportTime") == "pre-market", "bmo")
            .when(F.col("e.reportTime") == "post-market", "amc").otherwise(F.lower("e.reportTime")))
    return (df.join(_df_entradas(spark, entradas), "clave", "inner")
            .select("*", F.explode_outer("quarterlyEarnings").alias("e")).where(F.col("e").isNotNull())
            .select("ticker", F.col("e.reportedDate").alias("fecha_txt"), hora.alias("hour"),
                    eps("e.estimatedEPS").alias("eps_estimate"), eps("e.reportedEPS").alias("eps_actual"),
                    F.col("e.fiscalDateEnding").alias("fiscal_period"), F.lit("alphavantage").alias("source"),
                    "provider_symbol", "download_id", "raw_file", "raw_sha256", "downloaded_at"))


def limpiar_resultados(df, universo):
    df = df.withColumn("report_date", F.to_date("fecha_txt", "yyyy-MM-dd"))
    motivo = (F.when(F.col("ticker").isNull() | ~F.col("ticker").isin(list(universo)), "ticker_fuera_de_universo")
              .when(F.col("report_date").isNull(), "fecha_invalida"))
    marcado = df.withColumn("motivo", motivo).cache()
    rechazadas = marcado.where(F.col("motivo").isNotNull())
    validas = marcado.where(F.col("motivo").isNull()).withColumn(
        "hour", F.when(F.col("hour").isin("bmo", "amc", "dmh"), F.col("hour")))  # "" o desconocido -> null
    orden = Window.partitionBy("ticker", "report_date", "source").orderBy(F.col("downloaded_at").desc())
    ranqueadas = validas.withColumn("_n", F.row_number().over(orden))
    return (ranqueadas.where("_n = 1").select(*COLUMNAS_EARNINGS), rechazadas,
            ranqueadas.where("_n > 1").count())


# ---------------------------------------------------------------------------
# GDELT
# ---------------------------------------------------------------------------

def extraer_gdelt(entradas, trabajo, almacen=None):
    """Descomprime cada ZIP (ya verificado) en la carpeta de trabajo local; Spark no lee ZIP.
    Con el raw en el bucket, los bytes se leen con ``almacen`` (binaryFile) y se vuelve a
    comprobar el SHA-256 antes de abrir el ZIP."""
    extraidos = []
    for entrada in entradas:
        destino = Path(trabajo) / entrada["download_id"]
        destino.mkdir(parents=True, exist_ok=True)
        if almacen is not None and es_remoto(entrada["path"]):
            contenido = almacen.leer(entrada["path"])
            if hashlib.sha256(contenido).hexdigest() != entrada["raw_sha256"]:
                raise EtlEventosBloqueado("SHA-256 distinto del manifest en {}".format(entrada["raw_file"]))
            origen = io.BytesIO(contenido)
        else:
            origen = entrada["path"]
        with zipfile.ZipFile(origen) as archivo:
            nombres = archivo.namelist()
            if len(nombres) != 1:
                raise EtlEventosBloqueado("ZIP de GDELT inesperado: {}".format(entrada["raw_file"]))
            archivo.extract(nombres[0], str(destino))
        extraidos.append(dict(entrada, clave="{}/{}".format(entrada["download_id"], nombres[0]),
                              path_csv=str(destino / nombres[0])))
    return extraidos


def leer_gdelt(spark, extraidos):
    df = (spark.read.schema(SCHEMA_GDELT).option("sep", "\t").option("header", False)
          .option("mode", "PERMISSIVE").option("columnNameOfCorruptRecord", CORRUPTA)
          .csv([e["path_csv"] for e in extraidos]).withColumn("clave", _clave_fichero()))
    return df.join(_df_entradas(spark, extraidos), "clave", "inner")


def limpiar_gdelt(df):
    """Devuelve (eventos_relevantes, rechazadas, n_no_relevantes, n_duplicadas)."""
    tipado = (df.select(
        F.col("GLOBALEVENTID").cast("long").alias("event_id"),
        F.to_date("SQLDATE", "yyyyMMdd").alias("event_date"),
        F.to_date(F.substring("DATEADDED", 1, 8), "yyyyMMdd").alias("date_added"),
        F.col("Actor1Code").alias("actor1_code"), F.col("Actor1Name").alias("actor1_name"),
        F.col("Actor1CountryCode").alias("actor1_country"),
        F.col("Actor2Code").alias("actor2_code"), F.col("Actor2Name").alias("actor2_name"),
        F.col("Actor2CountryCode").alias("actor2_country"),
        F.col("EventCode").alias("event_code"), F.col("EventBaseCode").alias("event_base_code"),
        F.col("EventRootCode").alias("event_root_code"), F.col("QuadClass").cast("int").alias("quad_class"),
        F.col("GoldsteinScale").cast("double").alias("goldstein_scale"),
        F.col("NumMentions").cast("int").alias("num_mentions"), F.col("NumSources").cast("int").alias("num_sources"),
        F.col("NumArticles").cast("int").alias("num_articles"), F.col("AvgTone").cast("double").alias("avg_tone"),
        F.col("ActionGeo_CountryCode").alias("action_geo_country"),
        F.col("ActionGeo_FullName").alias("action_geo_fullname"), F.col("SOURCEURL").alias("source_url"),
        CORRUPTA, "download_id", "raw_file", "raw_sha256"))
    motivo = (F.when(F.col(CORRUPTA).isNotNull(), "fila_malformada")
              .when(F.col("event_id").isNull(), "sin_id")
              .when(F.col("event_date").isNull() | F.col("date_added").isNull(), "fecha_invalida")
              .when(F.col("goldstein_scale").isNull() | (F.abs("goldstein_scale") > 10), "goldstein_fuera_de_rango")
              .when(F.col("num_mentions").isNull() | (F.col("num_mentions") < 0), "menciones_invalidas"))
    marcado = tipado.withColumn("motivo", motivo).cache()  # cache: Spark exige materializar antes de filtrar por _corrupt_record
    rechazadas = marcado.where(F.col("motivo").isNotNull())
    validas = marcado.where(F.col("motivo").isNull())
    paises = list(PAISES_CONFLICTO)
    relevante = (F.col("event_root_code").isin(list(CODIGOS_RAIZ_CONFLICTO))
                 & F.col("actor1_country").isNotNull() & F.col("actor2_country").isNotNull()
                 & (F.col("actor1_country") != F.col("actor2_country"))
                 & (F.col("actor1_country").isin(paises) | F.col("actor2_country").isin(paises)))
    relevantes = validas.where(relevante)
    no_relevantes = validas.where(~relevante).count()
    orden = Window.partitionBy("event_id").orderBy(F.col("date_added").desc(), F.col("download_id").desc())
    ranqueadas = relevantes.withColumn("_n", F.row_number().over(orden))
    eventos = ranqueadas.where("_n = 1").drop("_n", CORRUPTA, "motivo")
    return eventos, rechazadas, no_relevantes, ranqueadas.where("_n > 1").count()


# ---------------------------------------------------------------------------
# Señal derivada
# ---------------------------------------------------------------------------

def calcular_features(spark, universo, news, earnings, geo, dias_gdelt, snapshot, dias=DIAS_FEATURES,
                      ventana=VENTANA_DIAS):
    """Una fila por (ticker, fecha natural) en los ``dias`` anteriores a ``snapshot`` (incluido)."""
    fechas = [snapshot - timedelta(days=i) for i in range(dias - 1, -1, -1)]
    rejilla = spark.createDataFrame([(t, f) for t in universo for f in fechas], "ticker string, date date")
    dia = lambda c: F.datediff(F.col(c), F.lit("1970-01-01").cast("date"))
    w = Window.partitionBy("ticker").orderBy(dia("date")).rangeBetween(-(ventana - 1), 0)

    diarias = news.groupBy("ticker", F.col("published_date").alias("date")).agg(
        F.count("*").alias("n"), F.sum("sentiment").alias("s_sum"), F.count("sentiment").alias("s_n"))
    con_noticias = (rejilla.join(diarias, ["ticker", "date"], "left").na.fill(0, ["n", "s_n"])
                    .withColumn("news_count_7d", F.sum("n").over(w))
                    .withColumn("_s_sum", F.sum("s_sum").over(w)).withColumn("_s_n", F.sum("s_n").over(w))
                    .withColumn("news_sentiment_7d", F.when(F.col("_s_n") > 0, F.col("_s_sum") / F.col("_s_n")))
                    .select("ticker", "date", F.col("news_count_7d").cast("int"), "news_sentiment_7d"))

    fechas_res = earnings.select("ticker", "report_date").distinct()
    resultados = (rejilla.join(fechas_res, "ticker", "left").groupBy("ticker", "date").agg(
        F.min(F.when(F.col("report_date") >= F.col("date"), F.datediff("report_date", "date")))
        .alias("days_to_next_earnings"),
        F.min(F.when(F.col("report_date") < F.col("date"), F.datediff("date", "report_date")))
        .alias("days_since_last_earnings")))

    geo_diario = geo.groupBy(F.col("date_added").alias("date")).agg(
        F.count("*").alias("ev"), F.sum("num_mentions").alias("men"))
    cobertura = spark.createDataFrame([(d,) for d in sorted(dias_gdelt)] or [(None,)], "date date") \
        .where(F.col("date").isNotNull()).withColumn("cubierto", F.lit(1))
    wg = Window.orderBy(dia("date")).rangeBetween(-(ventana - 1), 0)
    calendario = spark.createDataFrame([(f,) for f in fechas], "date date")
    geo_7d = (calendario.join(geo_diario, "date", "left").join(cobertura, "date", "left")
              .na.fill(0, ["ev", "men", "cubierto"])
              .select("date", F.sum("ev").over(wg).cast("long").alias("geo_conflict_events_7d"),
                      F.sum("men").over(wg).cast("long").alias("geo_conflict_intensity_7d"),
                      F.sum("cubierto").over(wg).cast("int").alias("geo_days_covered_7d")))

    return (con_noticias.join(resultados, ["ticker", "date"], "left").join(geo_7d, "date", "left")
            .withColumn("earnings_next_7d", F.coalesce(F.col("days_to_next_earnings") <= ventana, F.lit(False)))
            .withColumn("snapshot_date", F.lit(snapshot.isoformat()).cast("date"))
            .select("ticker", "date", "days_to_next_earnings", "days_since_last_earnings", "earnings_next_7d",
                    "news_count_7d", "news_sentiment_7d", "geo_conflict_events_7d", "geo_conflict_intensity_7d",
                    "geo_days_covered_7d", "snapshot_date"))


# ---------------------------------------------------------------------------
# Orquestación
# ---------------------------------------------------------------------------

def _motivos(rechazadas):
    return {fila["motivo"]: fila["count"] for fila in rechazadas.groupBy("motivo").count().collect()}


def _union(partes, spark, columnas):
    partes = [p for p in partes if p is not None]
    if not partes:
        return None
    resultado = partes[0]
    for parte in partes[1:]:
        resultado = resultado.unionByName(parte)
    return resultado


def _escribir(df, path, particion=None):
    escritor = df.write.mode("overwrite")
    if particion:
        escritor = escritor.partitionBy(particion)
    escritor.parquet(str(path))


def run(raw_root=None, lake=None, informe_path=None, universo=None, snapshot=None, spark=None, config=None,
        trabajo=None, conf_lake=None):
    """``lake``: carpeta o URI (s3a://<bucket>, file:///...). Sin ``raw_root``, con un lake
    remoto el raw se lee de <lake>/raw; con el local, de lake/raw del repo (como etl_spark.run)."""
    lake = str(lake) if lake else str(ROOT / "lake")
    if not raw_root:
        raw_root = ruta_lake(lake, "raw") if es_remoto(lake) else ROOT / "lake/raw"
    raw_root = str(raw_root).rstrip("/") if es_remoto(raw_root) else Path(raw_root)
    informe_path = Path(informe_path or ROOT / "reports/quality_eventos.json")
    trabajo = Path(trabajo or ROOT / ".work/etl_eventos")
    if universo is None:
        from etl_spark import leer_universo
        universo = leer_universo(config or ROOT / "config.toml")
    snapshot = snapshot or (datetime.now(timezone.utc).date() - timedelta(days=1))
    informe = {"generated_at": utc_now(), "result": "error", "snapshot_date": snapshot.isoformat(),
               "universo": list(universo), "entradas": {}, "news": {}, "earnings": {}, "geo_events": {},
               "event_features": {},
               "filtro_geo": {"paises": list(PAISES_CONFLICTO), "codigos_raiz_cameo": list(CODIGOS_RAIZ_CONFLICTO),
                              "regla": "EventRootCode en 18-20, actores de países distintos y al menos uno de la lista"},
               "lake_uri": lake if es_remoto(lake) else "lake"}
    if es_remoto(raw_root):
        informe["raw_uri"] = raw_root      # ubicación física del raw leído (sin credenciales)
    propia = spark is None
    spark = spark or crear_sesion(conf_lake)
    try:
        almacen = almacen_raw(spark, raw_root, ROOT)       # carpeta local o bucket (s3a://)
        fh_news, m1 = buscar_entradas(raw_root, "finnhub", ("noticias",), almacen=almacen)
        mx_news, m2 = buscar_entradas(raw_root, "marketaux", ("noticias",), almacen=almacen)
        fh_res, m3 = buscar_entradas(raw_root, "finnhub", ("resultados",), almacen=almacen)
        av_res, m4 = buscar_entradas(raw_root, "alphavantage", ("EARNINGS",), almacen=almacen)
        gdelt, m5 = buscar_entradas(raw_root, "gdelt", ("events_v1_diario",), almacen=almacen)
        gdelt = [e for e in gdelt if e.get("tipo") == "events"]
        informe["entradas"] = {"manifiestos": m1 + m2 + m3 + m4 + m5, "ficheros_verificados": {
            "finnhub_noticias": len(fh_news), "marketaux_noticias": len(mx_news), "finnhub_resultados": len(fh_res),
            "alphavantage_earnings": len(av_res), "gdelt_events": len(gdelt)}}

        # Noticias
        bruto = _union([noticias_finnhub(spark, fh_news), noticias_marketaux(spark, mx_news)], spark, None)
        if bruto is None:
            news, rech, dup, leidas = _vacio(spark, COLUMNAS_NEWS), None, 0, 0
        else:
            bruto = bruto.cache()
            leidas = bruto.count()
            news, rech, dup = limpiar_noticias(bruto, universo)
        news = news.cache()
        informe["news"] = {"leidas": leidas, "rechazadas": _motivos(rech) if rech is not None else {},
                           "duplicadas_url": dup, "escritas": news.count(),
                           "por_fuente": {r["source"]: r["count"] for r in news.groupBy("source").count().collect()}}

        # Resultados
        bruto = _union([resultados_finnhub(spark, fh_res), resultados_alphavantage(spark, av_res)], spark, None)
        if bruto is None:
            earnings, rech, dup, leidas = _vacio(spark, COLUMNAS_EARNINGS), None, 0, 0
        else:
            bruto = bruto.cache()
            leidas = bruto.count()
            earnings, rech, dup = limpiar_resultados(bruto, universo)
        earnings = earnings.cache()
        informe["earnings"] = {"leidas": leidas, "rechazadas": _motivos(rech) if rech is not None else {},
                               "duplicadas": dup, "escritas": earnings.count(),
                               "por_fuente": {r["source"]: r["count"]
                                              for r in earnings.groupBy("source").count().collect()}}

        # GDELT
        if trabajo.exists():
            shutil.rmtree(str(trabajo))
        dias_gdelt = set()
        if gdelt:
            extraidos = extraer_gdelt(gdelt, trabajo, almacen)
            dias_gdelt = {date.fromisoformat(e["fecha"]) for e in gdelt if e.get("fecha")}
            bruto = leer_gdelt(spark, extraidos).cache()
            leidas = bruto.count()
            geo, rech, no_relevantes, dup = limpiar_gdelt(bruto)
            geo = geo.cache()
            informe["geo_events"] = {"leidas": leidas, "rechazadas": _motivos(rech), "no_relevantes": no_relevantes,
                                     "duplicadas_id": dup, "escritas": geo.count(),
                                     "dias_con_fichero": sorted(d.isoformat() for d in dias_gdelt)}
        else:
            geo = spark.createDataFrame([], "date_added date, num_mentions int, event_id long")
            informe["geo_events"] = {"leidas": 0, "escritas": 0}

        features = calcular_features(spark, universo, news, earnings, geo, dias_gdelt, snapshot).cache()
        n_features = features.count()

        # Escritura y relectura
        destinos = {"news": (news, ruta_lake(lake, "clean/news"), "source", ("ticker", "url")),
                    "earnings": (earnings, ruta_lake(lake, "clean/earnings"), None, ("ticker", "report_date", "source")),
                    "event_features": (features, ruta_lake(lake, "curated/event_features"), None, ("ticker", "date"))}
        if gdelt:
            destinos["geo_events"] = (geo, ruta_lake(lake, "clean/geo_events"), "date_added", ("event_id",))
        for nombre, (df, path, particion, claves) in destinos.items():
            _escribir(df, path, particion)
            releido = spark.read.parquet(str(path))
            n = releido.count()
            duplicados = n - releido.select(*claves).distinct().count()
            esperado = informe[nombre]["escritas"] if nombre != "event_features" else n_features
            informe[nombre].update(path=path if es_remoto(path) else _relativa(path, ROOT), releidas=n,
                                   duplicados_en_salida=duplicados)
            if n != esperado or duplicados:
                raise RuntimeError("Relectura de {} no cuadra: {} filas (esperadas {}), {} duplicados".format(
                    nombre, n, esperado, duplicados))
        informe["event_features"].update(filas=n_features, tickers=len(universo),
                                         desde=(snapshot - timedelta(days=DIAS_FEATURES - 1)).isoformat(),
                                         hasta=snapshot.isoformat(), uso="solo análisis; pendiente de validar en backtest")
        informe["result"] = "ok"
        return informe
    except EtlEventosBloqueado as error:
        informe.update(result="blocked", error=str(error))
        raise
    except Exception as error:
        informe["error"] = "{}: {}".format(type(error).__name__, error)
        raise
    finally:
        informe["finished_at"] = utc_now()
        save_json(informe_path, informe)
        if trabajo.exists():
            shutil.rmtree(str(trabajo), ignore_errors=True)
        if propia:
            spark.stop()


def crear_sesion(conf_lake=None):
    """``conf_lake``: conf del conector s3a (etl_spark.configuracion_lake) si el lake es R2."""
    builder = (SparkSession.builder.master("local[2]").appName("LaSalle-RA1-eventos")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "4")
               .config("spark.driver.memory", "2g"))
    for clave, valor in sorted((conf_lake or {}).items()):
        builder = builder.config(clave, valor)
    return builder.getOrCreate()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--fecha", type=date.fromisoformat, help="Último día de event_features (por defecto, ayer UTC)")
    parser.add_argument("--raw-root", help="carpeta raw o URI s3a://... (por defecto lake/raw; con "
                                           "LAKE_URI=s3a://<bucket>, el raw del bucket: <LAKE_URI>/raw)")
    parser.add_argument("--lake", help="carpeta o URI del lake (por defecto LAKE_URI o la carpeta lake/)")
    parser.add_argument("--informe", type=Path)
    args = parser.parse_args(argv)
    try:
        lake_uri, conf_lake, _ = configuracion_lake()
        lake = args.lake or (lake_uri if es_remoto(lake_uri) else None)
        informe = run(raw_root=args.raw_root, lake=lake, informe_path=args.informe, snapshot=args.fecha,
                      conf_lake=conf_lake)
    except EtlEventosBloqueado as error:
        print("BLOQUEADO: {}".format(error), file=sys.stderr)
        return 2
    except Exception as error:
        print("ERROR: {}: {}".format(type(error).__name__, error), file=sys.stderr)
        return 1
    print(json.dumps({k: informe.get(k) for k in ("result", "lake_uri", "raw_uri", "news", "earnings", "geo_events",
                                                  "event_features")},
                     ensure_ascii=False, indent=2, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
