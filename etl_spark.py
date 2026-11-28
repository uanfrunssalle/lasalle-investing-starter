"""ETL PySpark de RA1: raw (JSON de Yahoo) -> clean/prices -> curated/features.

Se ejecuta dentro del servicio etl de Docker (imagen apache/spark:3.5.6, Python 3.8):

    docker compose run --rm etl

Fases:
1. Extracción: se buscan TODOS los manifiestos lake/raw/yahoo/*/manifest.json (se ignoran
   _fallidas y .tmp-*), se verifica el SHA-256 de cada fichero ANTES de leerlo y Spark lee
   los JSON con un esquema explícito. Las series se despliegan con arrays_zip + posexplode
   (row_index = posición de la barra en el fichero raw).
2. Transformación: fecha de sesión en la zona horaria de la bolsa, controles de calidad
   (quality.apply_checks: rechazar, marcar, deduplicar dentro de una descarga o detener),
   deduplicación entre descargas (gana la más reciente), corte común para todos los
   mercados y cálculo de las señales.
3. Escritura (solo si nada pide detener): cuarentena en <lake>/quarantine/prices (Parquet,
   quality.write_quarantine, también sobre la URI del bucket), clean/prices como tabla Delta Lake particionada por (year, month)
   y actualizada con MERGE por (ticker, date), curated/features como tabla Delta particionada
   por snapshot_date (replaceWhere de la fotografía de esta ejecución) y features.csv para el
   publicador. Todo se relee (desde Delta) y se comprueba.

Delta Lake (io.delta:delta-spark_2.12, ver DELTA_PAQUETE) se carga con --packages en
compose.yaml; la primera ejecución necesita red para descargarlo (caché Ivy en .work/ivy).
Cada escritura es una versión nueva del _delta_log: DESCRIBE HISTORY y versionAsOf
(time travel) se muestran con scripts/delta_historial.py. VACUUM nunca es automático: solo
con --vacuum y conservando 30 días (VACUUM_RETENCION_HORAS; docs/data_lake.md).

Ubicación del lake: variable LAKE_URI (por defecto, la carpeta local lake/). Con
LAKE_URI=s3a://<bucket> se configura el conector s3a para Cloudflare R2 (ver
configuracion_lake): el raw se lee DEL BUCKET (<bucket>/raw/yahoo/..., subido con
storage.py; RawHadoop lista con el FileSystem de Hadoop y verifica el SHA-256 con binaryFile)
y clean, curated y quarantine se escriben en el bucket. reports/quality.json y
lake/curated/features.csv siguen siendo locales porque los lee publish.py.

reports/quality.json (quality.build_quality_report) se escribe siempre, también si la
ejecución se bloquea o falla: result = ok / warning / blocked / error.
Códigos de salida de la CLI: 0 = ok o warning, 1 = error inesperado, 2 = bloqueado.
Este fichero debe seguir siendo compatible con Python 3.8 (sin "X | Y", match ni list[int]).
"""
import argparse
import hashlib
import json
import math
import os
import re
import sys
from datetime import date, datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import (ArrayType, DoubleType, LongType, StringType, StructField,
                               StructType)

import quality
from common import ROOT
from prepare import write_csv

DELTA_PAQUETE = "io.delta:delta-spark_2.12:3.3.3"   # Delta 3.3.3 está compilado contra Spark 3.5.6
S3A_PAQUETES = ("org.apache.hadoop:hadoop-aws:3.3.4",    # misma versión que el Hadoop de Spark 3.5.6
                "com.amazonaws:aws-java-sdk-bundle:1.12.262")
DELTA_CONF = {"spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
              "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog"}
MAX_RETRASO_DIAS = 5          # días naturales que un ticker puede ir por detrás del resto
MIN_SESIONES = 61             # return_60 necesita 61 cierres
UMBRAL_REESCALADO = 0.005     # mediana de close_antiguo / close_nuevo fuera de 1 ± 0,5 % => serie reescalada
UMBRAL_REVISION = 1e-9        # diferencia relativa a partir de la cual un valor se considera revisado
COLUMNAS_CONTRATO = ("ticker", "snapshot_date", "observations",
                     "return_5", "return_20", "return_60", "volatility_20")
COLUMNAS_CSV = COLUMNAS_CONTRATO + ("last_session_date", "last_close", "currency")
# lake/clean/prices.csv: vista ligera de clean/prices con el linaje hasta el raw.
COLUMNAS_CLEAN_CSV = ("ticker", "date", "close", "adj_close", "currency", "download_id", "source_file", "row_index")
COLUMNAS_CLEAN = ("ticker", "date", "open", "high", "low", "close", "adj_close", "volume",
                  "currency", "exchange", "exchange_timezone", "instrument_type", "date_source",
                  "ts_utc", "source", "download_id", "source_manifest", "source_file", "row_index",
                  "raw_sha256", "downloaded_at", "requested_start", "requested_end", "ingested_at",
                  "quality_flags")
TICKER_VALIDO = r"[A-Z][A-Z0-9.\-]{0,9}"   # mismo formato que common.settings

SCHEMA_YAHOO = StructType([StructField("chart", StructType([
    StructField("error", StringType()),
    StructField("result", ArrayType(StructType([
        StructField("meta", StructType([
            StructField("symbol", StringType()),
            StructField("currency", StringType()),
            StructField("exchangeName", StringType()),
            StructField("instrumentType", StringType()),
            StructField("exchangeTimezoneName", StringType()),
            StructField("gmtoffset", LongType()),
        ])),
        StructField("timestamp", ArrayType(LongType())),
        StructField("indicators", StructType([
            StructField("quote", ArrayType(StructType([
                StructField("open", ArrayType(DoubleType())),
                StructField("high", ArrayType(DoubleType())),
                StructField("low", ArrayType(DoubleType())),
                StructField("close", ArrayType(DoubleType())),
                StructField("volume", ArrayType(LongType())),
            ]))),
            StructField("adjclose", ArrayType(StructType([
                StructField("adjclose", ArrayType(DoubleType())),
            ]))),
        ])),
    ]))),
]))])

LINAJE_SCHEMA = StructType([StructField(nombre, StringType()) for nombre in (
    "ticker", "download_id", "source_file", "raw_sha256", "downloaded_at", "source",
    "source_manifest", "requested_start", "requested_end")])


class EtlBloqueado(ValueError):
    """Los datos no permiten publicar (raw alterado, ticker sin datos o retrasado...).

    ``codigo`` es el código del motivo en quality.json. ``registrado`` = True si el motivo ya
    está en el resumen de calidad (apply_checks) y no hay que añadirlo otra vez."""

    def __init__(self, mensaje, codigo="etl_blocked", registrado=False):
        super().__init__(mensaje)
        self.codigo = codigo
        self.registrado = registrado


# ---------------------------------------------------------------------------
# Universo y manifiestos (Python, en el driver)
# ---------------------------------------------------------------------------

def leer_universo(config):
    """Tickers de config.toml. Con Python >= 3.11 se usa common.settings (tomllib);
    en la imagen de Spark (Python 3.8) se lee solo la lista ``tickers`` con las mismas reglas."""
    try:
        import tomllib  # noqa: F401
    except ImportError:
        tomllib = None
    if tomllib is not None:
        from common import settings
        return settings(config)[1]
    return tickers_de_toml(Path(config).read_text(encoding="utf-8"))


def tickers_de_toml(texto):
    """Lee la lista ``tickers`` de un config.toml sin tomllib (Python 3.8)."""
    inicio = re.search(r"^tickers\s*=", texto, re.MULTILINE)
    # Los tickers no contienen "#": se quitan los comentarios de cada línea antes de buscar la lista.
    resto = "\n".join(linea.split("#", 1)[0] for linea in texto[inicio.end():].splitlines()) if inicio else ""
    bloque = re.match(r"\s*\[(.*?)\]", resto, re.DOTALL)
    if not bloque:
        raise ValueError("Configura los tickers en config.toml.")
    tickers = [(doble or simple).strip().upper()
               for doble, simple in re.findall(r"\"([^\"]*)\"|'([^']*)'", bloque.group(1))]
    if len(tickers) < 3 or len(set(tickers)) != len(tickers):
        raise ValueError("Configura al menos tres acciones distintas.")
    if any(not re.fullmatch(TICKER_VALIDO, ticker) for ticker in tickers):
        raise ValueError("Un ticker no cumple el formato del contrato.")
    return tickers


def _relativa(path, base):
    path = Path(path).resolve()
    try:
        return path.relative_to(Path(base).resolve()).as_posix()
    except ValueError:
        return path.as_posix()


class RawLocal(object):
    """Raw en una carpeta local: pathlib + hashlib en el driver (no necesita Spark)."""

    def __init__(self, raiz, base=ROOT):
        self.raiz, self.base = Path(raiz), Path(base)

    def carpetas(self, fuente):
        carpeta = self.raiz / fuente
        return sorted(p.name for p in carpeta.iterdir() if p.is_dir()) if carpeta.exists() else []

    def ruta(self, *partes):
        return self.raiz.joinpath(*partes)

    def junto_a(self, ruta, nombre):
        return Path(ruta).parent / nombre

    def descarga(self, ruta):
        return Path(ruta).parent.name

    def existe(self, ruta):
        return Path(ruta).is_file()

    def leer(self, ruta):
        return Path(ruta).read_bytes()

    def sha256(self, rutas):
        return [hashlib.sha256(Path(r).read_bytes()).hexdigest() for r in rutas]

    def nombre(self, ruta):
        return _relativa(ruta, self.base)

    def para_spark(self, ruta):
        return str(Path(ruta).resolve())


class RawHadoop(object):
    """Raw en un bucket (``s3a://<bucket>/raw``) o en cualquier URI de Hadoop: las carpetas se
    listan con el FileSystem de Hadoop y los bytes los lee Spark (binaryFile) directamente del
    bucket, sin copia local. El SHA-256 de cada fichero lo calcula Spark (sha2 sobre content)
    y se compara con el manifiesto ANTES de parsear ningún JSON.

    ``nombre`` da el linaje lógico (``lake/raw/yahoo/<descarga>/manifest.json``), el mismo que
    con el lake local: clean es idéntico venga el raw del disco o del bucket. La ubicación
    física queda en quality.json (``raw_uri``)."""

    def __init__(self, spark, raiz, nombre_logico="lake/raw"):
        self.spark, self.raiz, self.logico = spark, str(raiz).rstrip("/"), nombre_logico
        self.fs = self._path(self.raiz).getFileSystem(spark._jsc.hadoopConfiguration())

    def _path(self, ruta):
        return self.spark._jvm.org.apache.hadoop.fs.Path(ruta)

    def carpetas(self, fuente):
        carpeta = self._path(self.ruta(fuente))
        if not self.fs.exists(carpeta):
            return []
        return sorted(str(e.getPath().getName()) for e in self.fs.listStatus(carpeta) if e.isDirectory())

    def ruta(self, *partes):
        return "/".join((self.raiz,) + tuple(partes))

    def junto_a(self, ruta, nombre):
        return ruta.rsplit("/", 1)[0] + "/" + nombre

    def descarga(self, ruta):
        return ruta.rstrip("/").split("/")[-2]

    def existe(self, ruta):
        path = self._path(ruta)
        return bool(self.fs.exists(path) and self.fs.getFileStatus(path).isFile())

    def _binarios(self, rutas):
        return self.spark.read.format("binaryFile").load(list(rutas))

    def leer(self, ruta):
        return bytes(self._binarios([ruta]).select("content").first()["content"])

    def sha256(self, rutas):
        if not rutas:
            return []
        filas = self._binarios(rutas).select("path", F.sha2("content", 256).alias("sha")).collect()
        por_ruta = {f["path"]: f["sha"] for f in filas}
        return [por_ruta.get(str(self.fs.makeQualified(self._path(r)).toString())) for r in rutas]

    def nombre(self, ruta):
        return self.logico + ruta[len(self.raiz):]

    def para_spark(self, ruta):
        return ruta


def almacen_raw(spark, raw_root, base=ROOT):
    """RawHadoop si ``raw_root`` es una URI (s3a://...), RawLocal si es una carpeta."""
    return RawHadoop(spark, raw_root) if es_remoto(raw_root) else RawLocal(raw_root, base)


def buscar_manifiestos(raw_root, almacen=None):
    """Manifiestos de todas las descargas de Yahoo. Las carpetas que empiezan por '_'
    (p. ej. _fallidas) o '.' (p. ej. .tmp-<run> a medio escribir) no son descargas válidas."""
    almacen = almacen or RawLocal(raw_root)
    manifiestos, ignoradas = [], []
    for nombre in almacen.carpetas("yahoo"):
        manifiesto = almacen.ruta("yahoo", nombre, "manifest.json")
        if nombre.startswith(("_", ".")) or not almacen.existe(manifiesto):
            ignoradas.append(nombre)
        else:
            manifiestos.append(manifiesto)
    return manifiestos, ignoradas


def verificar_manifiestos(manifiestos, universo, base, almacen=None):
    """Comprueba el SHA-256 de cada fichero del universo ANTES de que Spark lo parsee.
    Devuelve (entradas con linaje, ficheros excluidos por no estar en el universo)."""
    almacen = almacen or RawLocal(base, base)
    candidatos, excluidos = [], 0
    for manifiesto in manifiestos:
        doc = json.loads(almacen.leer(manifiesto).decode("utf-8"))
        for entry in doc.get("files", []):
            ticker = str(entry["ticker"]).strip().upper()
            if ticker not in universo:
                excluidos += 1
                continue
            path = almacen.junto_a(manifiesto, entry["file"])
            if not almacen.existe(path):
                raise EtlBloqueado(f"Falta el fichero raw {almacen.nombre(path)} declarado en el manifiesto.",
                                   "raw_missing")
            candidatos.append((manifiesto, doc, entry, ticker, path))
    entradas = []
    for (manifiesto, doc, entry, ticker, path), suma in zip(candidatos, almacen.sha256([c[4] for c in candidatos])):
        if suma != entry.get("sha256"):
            raise EtlBloqueado(f"El raw ha cambiado: {almacen.nombre(path)} no coincide con el SHA-256 "
                               "del manifiesto.", "raw_sha_mismatch")
        entradas.append({
            "ticker": ticker,
            "download_id": almacen.descarga(manifiesto),
            "source_file": entry["file"],
            "raw_sha256": entry["sha256"],
            "downloaded_at": entry.get("downloaded_at"),
            "source": entry.get("provider") or doc.get("source"),
            "source_manifest": almacen.nombre(manifiesto),
            "requested_start": entry.get("requested_start") or doc.get("requested_start"),
            "requested_end": entry.get("requested_end") or doc.get("requested_end"),
            "path": almacen.para_spark(path),
        })
    return entradas, excluidos


# ---------------------------------------------------------------------------
# Extracción con Spark
# ---------------------------------------------------------------------------

def extraer(spark, entradas):
    """Lee los JSON verificados y devuelve una fila por (fichero, posición del array)."""
    linaje = spark.createDataFrame([[e[c] for c in LINAJE_SCHEMA.names] for e in entradas], LINAJE_SCHEMA)
    raw = (spark.read.schema(SCHEMA_YAHOO).option("multiLine", True).option("mode", "FAILFAST")
           .json([e["path"] for e in entradas]))
    fichero = F.input_file_name()
    r = F.col("chart.result").getItem(0)
    q = r["indicators"]["quote"].getItem(0)
    plano = raw.select(
        F.regexp_extract(fichero, r"([^/\\]+)[/\\][^/\\]+$", 1).alias("download_id"),
        F.regexp_extract(fichero, r"([^/\\]+)$", 1).alias("source_file"),
        F.col("chart.error").alias("provider_error"),
        r["meta"]["symbol"].alias("symbol"),
        r["meta"]["currency"].alias("currency"),
        r["meta"]["exchangeName"].alias("exchange"),
        r["meta"]["instrumentType"].alias("instrument_type"),
        r["meta"]["exchangeTimezoneName"].alias("exchange_timezone"),
        r["meta"]["gmtoffset"].alias("gmtoffset"),
        r["timestamp"].alias("a_ts"),
        q["open"].alias("a_open"), q["high"].alias("a_high"), q["low"].alias("a_low"),
        q["close"].alias("a_close"), q["volume"].alias("a_volume"),
        r["indicators"]["adjclose"].getItem(0)["adjclose"].alias("a_adj"),
    ).join(linaje, ["download_id", "source_file"], "inner")
    # Sin adjclose, arrays_zip devolvería null y explode perdería el fichero entero:
    # se sustituye por un array de nulos del mismo tamaño que timestamp.
    plano = plano.withColumn("a_adj", F.coalesce(
        "a_adj", F.array_repeat(F.lit(None).cast("double"), F.size("a_ts")))).cache()

    ficheros = plano.select("ticker", "download_id", "source_file", "provider_error", "symbol",
                            F.size("a_ts").alias("n"),
                            *[F.size(c).alias(c) for c in ("a_open", "a_high", "a_low", "a_close", "a_volume", "a_adj")]
                            ).collect()
    if len(ficheros) != len(entradas):
        raise ValueError(f"Spark ha leído {len(ficheros)} ficheros de {len(entradas)} verificados.")
    errores = []
    for f in ficheros:
        nombre = f"{f.download_id}/{f.source_file}"
        if f.provider_error is not None:
            errores.append(f"{nombre}: error del proveedor {f.provider_error}")
        elif (f.symbol or "").upper() != f.ticker:
            errores.append(f"{nombre}: el símbolo {f.symbol} no coincide con {f.ticker}")
        elif f.n <= 0 or any(f[c] != f.n for c in ("a_open", "a_high", "a_low", "a_close", "a_volume", "a_adj")):
            errores.append(f"{nombre}: las series no tienen la misma longitud que timestamp")
    if errores:
        raise EtlBloqueado("Estructura raw inválida: " + "; ".join(errores), "raw_structure")

    # posexplode conserva la posición en el array (row_index): linaje exacto de cada barra y
    # desempate determinista de duplicados dentro de una descarga (quality.apply_checks).
    z = F.posexplode(F.arrays_zip("a_ts", "a_open", "a_high", "a_low", "a_close", "a_volume", "a_adj")
                     ).alias("row_index", "z")
    filas = plano.select("ticker", "currency", "exchange", "instrument_type", "exchange_timezone",
                         "gmtoffset", "source", "download_id", "source_manifest", "source_file",
                         "raw_sha256", "downloaded_at", "requested_start", "requested_end", z)
    ts_utc = F.timestamp_seconds(F.col("z.a_ts"))
    # Fecha de sesión = fecha local de la bolsa (con su horario de verano histórico).
    # Requiere spark.sql.session.timeZone=UTC. Sin zona, se usa gmtoffset (offset actual).
    fecha = (F.when(F.col("exchange_timezone").isNotNull(),
                    F.to_date(F.from_utc_timestamp(ts_utc, F.col("exchange_timezone"))))
             .otherwise(F.to_date(F.timestamp_seconds(F.col("z.a_ts") + F.coalesce("gmtoffset", F.lit(0))))))
    return filas.select(
        "ticker", fecha.alias("date"),
        F.col("z.a_open").alias("open"), F.col("z.a_high").alias("high"), F.col("z.a_low").alias("low"),
        F.col("z.a_close").alias("close"), F.col("z.a_adj").alias("adj_close"),
        F.col("z.a_volume").alias("volume"),
        "currency", "exchange", "exchange_timezone", "instrument_type",
        F.when(F.col("exchange_timezone").isNotNull(), F.lit("exchange_tz")).otherwise(F.lit("gmtoffset")).alias("date_source"),
        ts_utc.alias("ts_utc"), "source", "download_id", "source_manifest", "source_file",
        F.col("row_index").cast("int").alias("row_index"), "raw_sha256",
        F.to_timestamp("downloaded_at").alias("downloaded_at"), "requested_start", "requested_end")


# ---------------------------------------------------------------------------
# Transformación
# ---------------------------------------------------------------------------

def deduplicar(ok):
    """Una fila por (ticker, date): gana la descarga más reciente (downloaded_at y, a igualdad,
    download_id). Si una descarga antigua cuyos cierres no cuadran con la nueva (split o
    reescalado) aporta fechas que la nueva no tiene, esas fechas se descartan."""
    orden = Window.partitionBy("ticker", "date").orderBy(F.col("downloaded_at").desc_nulls_last(),
                                                        F.col("download_id").desc())
    ranking = ok.withColumn("_rank", F.row_number().over(orden))
    ganadoras = ranking.filter("_rank = 1").drop("_rank")
    perdedoras = ranking.filter("_rank > 1").drop("_rank")
    cruce = (perdedoras.select("ticker", "date", "download_id", "close")
             .join(ganadoras.select("ticker", "date", F.col("download_id").alias("_gana"),
                                    F.col("close").alias("_close_gana")), ["ticker", "date"]))
    detalle = (cruce.groupBy("ticker", "download_id", (F.col("download_id") == F.col("_gana")).alias("misma"))
               .agg(F.count(F.lit(1)).alias("filas"),
                    F.sum((F.abs(F.col("close") / F.col("_close_gana") - 1) > UMBRAL_REVISION).cast("int")).alias("revisadas"),
                    F.percentile_approx(F.col("close") / F.col("_close_gana"), 0.5).alias("ratio"))
               .orderBy("ticker", "download_id").collect())
    por_descarga = {}
    reescaladas = []
    dentro = revisadas = 0
    for d in detalle:
        revisadas += int(d.revisadas or 0)
        if d.misma:
            dentro += int(d.filas)
            continue
        por_descarga[d.download_id] = por_descarga.get(d.download_id, 0) + int(d.filas)
        if d.ratio is not None and abs(d.ratio - 1) > UMBRAL_REESCALADO:
            reescaladas.append((d.ticker, d.download_id))
    descartadas_reescalado = 0
    if reescaladas:
        malas = ok.sparkSession.createDataFrame(reescaladas, "ticker string, download_id string")
        descartadas_reescalado = ganadoras.join(malas, ["ticker", "download_id"], "left_semi").count()
        ganadoras = ganadoras.join(malas, ["ticker", "download_id"], "left_anti")
    resumen = {
        "rule": "por (ticker, date) se conserva la descarga más reciente (downloaded_at, después download_id)",
        "superseded_rows": sum(por_descarga.values()),
        "superseded_by_download": por_descarga,
        "duplicates_within_download": dentro,
        "revised_values": revisadas,
        "rescaled_series": [f"{t}@{d}" for t, d in reescaladas],
        "superseded_rescaled": descartadas_reescalado,
    }
    return ganadoras, resumen


def corte_comun(prices, universo, max_retraso=MAX_RETRASO_DIAS):
    """snapshot_date = la fecha más reciente que ya tienen TODOS los tickers (mínimo de sus
    últimas sesiones). Si un ticker falta o va más de max_retraso días naturales por detrás
    del más reciente, se bloquea la publicación en lugar de retrasar todo el universo."""
    ultimas = {r.ticker: r.ultima for r in prices.groupBy("ticker").agg(F.max("date").alias("ultima")).collect()}
    faltan = sorted(set(universo) - set(ultimas))
    if faltan:
        raise EtlBloqueado(f"Faltan datos de {', '.join(faltan)}.", "ticker_missing")
    mas_reciente = max(ultimas.values())
    retrasados = {t: (mas_reciente - d).days for t, d in ultimas.items() if (mas_reciente - d).days > max_retraso}
    if retrasados:
        detalle = ", ".join(f"{t} ({n} días)" for t, n in sorted(retrasados.items()))
        raise EtlBloqueado(f"Tickers retrasados más de {max_retraso} días respecto a {mas_reciente.isoformat()}: "
                           f"{detalle}.", "stale_ticker")
    return min(ultimas.values()), ultimas


def calcular_features(prices, snapshot_date, run_started_at):
    """Señales por ticker con las sesiones <= snapshot_date. Se usa adj_close (ajustado por
    splits y dividendos, el mismo precio con el que la plataforma resuelve los aciertos); si a
    un ticker le falta adj_close en alguna sesión, se usa close en toda su serie."""
    orden = Window.partitionBy("ticker").orderBy("date")
    por_ticker = Window.partitionBy("ticker")
    hist = prices.filter(F.col("date") <= F.lit(snapshot_date))
    hist = hist.withColumn("_adj_nulos", F.sum(F.col("adj_close").isNull().cast("int")).over(por_ticker))
    hist = (hist.withColumn("price_basis", F.when(F.col("_adj_nulos") == 0, F.lit("adj_close")).otherwise(F.lit("close")))
            .withColumn("_p", F.when(F.col("_adj_nulos") == 0, F.col("adj_close")).otherwise(F.col("close"))))
    frame = hist.withColumn("_ret", F.col("_p") / F.lag("_p", 1).over(orden) - 1)
    frame = frame.withColumn("volatility_20", F.stddev_pop("_ret").over(orden.rowsBetween(-19, 0)))
    for sesiones in (5, 20, 60):
        frame = frame.withColumn(f"return_{sesiones}", F.col("_p") / F.lag("_p", sesiones).over(orden) - 1)
    frame = frame.withColumn("observations", F.count("_p").over(por_ticker))
    ultima = Window.partitionBy("ticker").orderBy(F.col("date").desc())
    return (frame.withColumn("_pos", F.row_number().over(ultima)).filter("_pos = 1")
            .select("ticker", F.lit(snapshot_date).cast("date").alias("snapshot_date"),
                    F.col("observations").cast("int").alias("observations"),
                    "return_5", "return_20", "return_60", "volatility_20",
                    F.col("date").alias("last_session_date"), F.col("close").alias("last_close"),
                    "currency", "exchange", "price_basis",
                    F.lit(run_started_at).cast("timestamp").alias("etl_run_at")))


def procesar(spark, raw_root, universo, run_started_at, informe, base=ROOT, max_retraso=MAX_RETRASO_DIAS,
             estado=None, validacion_fuentes=None):
    """Extracción + transformación sin escribir nada. Rellena ``informe`` paso a paso para
    que quality.json tenga los recuentos aunque la ejecución se detenga a medias, y deja en
    ``estado`` el resumen de calidad ("resumen") y las filas rechazadas ("rechazadas").
    ``validacion_fuentes``: reports/validacion_fuentes.json para el control
    discrepancia_fuentes (MARCAR); None o un fichero que no existe => control desactivado."""
    estado = {} if estado is None else estado
    almacen = almacen_raw(spark, raw_root, base)       # carpeta local o bucket (s3a://)
    manifiestos, ignoradas = buscar_manifiestos(raw_root, almacen)
    informe["raw_dirs_ignored"] = ignoradas
    if not manifiestos:
        raise EtlBloqueado("No hay ningún manifiesto raw en " + almacen.nombre(almacen.ruta("yahoo")),
                           "raw_missing")
    informe["source_manifests"] = [almacen.nombre(m) for m in manifiestos]
    informe["source_manifest"] = informe["source_manifests"][-1]
    informe["manifests_read"] = len(manifiestos)
    entradas, excluidos = verificar_manifiestos(manifiestos, set(universo), base, almacen)
    informe["files_read"] = len(entradas)
    informe["files_excluded_by_universe"] = excluidos
    if not entradas:
        raise EtlBloqueado("Ningún fichero raw corresponde a los tickers de config.toml.", "raw_missing")

    filas = extraer(spark, entradas).withColumn("ingested_at", F.lit(run_started_at).cast("timestamp")).cache()
    # Controles de calidad (quality.py): una acción por control. Las rechazadas irán a la
    # cuarentena; si algo pide DETENER, no se escribe nada (ni clean, ni curated, ni features.csv).
    contexto = {"tickers": list(universo), "run_date": run_started_at.date(),
                "thresholds": {"max_lag_days": max_retraso, "min_sessions": MIN_SESIONES},
                "source_validation": validacion_fuentes}
    ok, rechazadas, resumen = quality.apply_checks(filas, contexto)
    estado["resumen"], estado["rechazadas"] = resumen, rechazadas
    informe["read"] = resumen["read"]
    informe["rejected"] = resumen["rejected"]
    informe["rejected_null_close"] = resumen["rejected_null_close"]
    if resumen["stop_reasons"]:
        raise EtlBloqueado("; ".join(m["detail"] for m in resumen["stop_reasons"]), "quality_stop", registrado=True)

    prices, dedupe = deduplicar(ok)
    prices = prices.select(*COLUMNAS_CLEAN).cache()
    informe["deduplication"] = dedupe
    informe["superseded_rows"] = dedupe["superseded_rows"]
    informe["clean_expected"] = prices.count()
    # Mismo balance que quality.build_quality_report (counts_balance_final), pero comprobado
    # ANTES de escribir: leídas = limpias + rechazadas + sustituidas entre descargas.
    informe["checks"] = {"counts_balance_etl": informe["read"] == informe["clean_expected"] + resumen["rejected"]
                         + dedupe["superseded_rows"] + dedupe["duplicates_within_download"] + dedupe["superseded_rescaled"]}
    if not informe["checks"]["counts_balance_etl"]:
        raise ValueError("Los recuentos no cuadran: leídas != limpias + rechazadas + sustituidas.")

    snapshot, ultimas = corte_comun(prices, universo, max_retraso)
    informe["snapshot_date"] = snapshot.isoformat()
    # El corte del ETL (tras sustituir entre descargas) y el de la calidad deben coincidir.
    informe["checks"]["cut_date_matches_quality"] = informe["snapshot_date"] == resumen["cut_date"]
    informe["cutoff_policy"] = (f"corte común: última fecha que tienen todos los tickers; "
                                f"bloqueo si alguno va más de {max_retraso} días naturales por detrás")
    informe["last_available_by_ticker"] = {t: d.isoformat() for t, d in sorted(ultimas.items())}

    features = calcular_features(prices, snapshot, run_started_at).cache()
    filas_f = features.orderBy("ticker").collect()
    cortos = [r.ticker for r in filas_f if r.observations < MIN_SESIONES or r.return_60 is None]
    if cortos:
        raise EtlBloqueado(f"Faltan al menos {MIN_SESIONES} sesiones para {', '.join(cortos)}.",
                           "insufficient_history")
    no_finitos = [r.ticker for r in filas_f
                  if any(not math.isfinite(r[c]) for c in ("return_5", "return_20", "return_60", "volatility_20"))]
    if no_finitos:
        raise EtlBloqueado(f"Señales no finitas para {', '.join(no_finitos)}.", "features_not_finite")
    informe["last_session_by_ticker"] = {r.ticker: r.last_session_date.isoformat() for r in filas_f}
    informe["price_basis_by_ticker"] = {r.ticker: r.price_basis for r in filas_f}
    informe["currencies"] = sorted({r.currency for r in filas_f if r.currency})
    informe["companies"] = len(filas_f)
    return prices, features, filas_f


# ---------------------------------------------------------------------------
# Ubicación del lake (local o bucket S3/R2) y Delta Lake
# ---------------------------------------------------------------------------

def configuracion_lake(entorno=None, local=None):
    """Devuelve (lake_uri, conf_spark, paquetes) a partir de las variables de entorno.

    * Sin LAKE_URI: la carpeta local ``local`` (por defecto <repo>/lake), sin conf extra.
    * LAKE_URI=s3a://<bucket>[/prefijo]: Cloudflare R2 con el conector s3a de Hadoop.
      Endpoint https://<R2_ACCOUNT_ID>.r2.cloudflarestorage.com, path-style y región "auto".
      Las claves NO van a la configuración de Spark: s3a las lee de AWS_ACCESS_KEY_ID /
      AWS_SECRET_ACCESS_KEY (EnvironmentVariableCredentialsProvider), que compose.yaml rellena
      desde R2_ACCESS_KEY_ID / R2_SECRET_ACCESS_KEY. Los mensajes de error solo nombran las
      variables, nunca su valor.
    No abre conexiones: se comprueba sin red (tests/test_spark_delta.py)."""
    entorno = os.environ if entorno is None else entorno
    uri = (entorno.get("LAKE_URI") or "").strip().rstrip("/")
    if not uri:
        return str(Path(local) if local else ROOT / "lake"), {}, (DELTA_PAQUETE,)
    if not uri.startswith("s3a://"):
        raise ValueError("LAKE_URI debe estar vacío (carpeta lake/ local) o ser s3a://<bucket>[/prefijo].")
    if not re.fullmatch(r"s3a://[a-z0-9][a-z0-9.\-]{1,61}[a-z0-9](/[\w.\-/]*)?", uri):
        raise ValueError("LAKE_URI no es un bucket s3a válido (s3a://<bucket>[/prefijo]).")
    cuenta = (entorno.get("R2_ACCOUNT_ID") or "").strip()
    claves = (("AWS_ACCESS_KEY_ID", "R2_ACCESS_KEY_ID"), ("AWS_SECRET_ACCESS_KEY", "R2_SECRET_ACCESS_KEY"))
    faltan = ([] if cuenta else ["R2_ACCOUNT_ID"]) + [r2 for aws, r2 in claves
                                                       if not (entorno.get(aws) or entorno.get(r2))]
    if faltan:
        raise ValueError("LAKE_URI apunta a un bucket, pero faltan las variables de entorno: "
                         + ", ".join(faltan) + " (ver .env.example).")
    if not re.fullmatch(r"[0-9a-fA-F]{32}", cuenta):
        raise ValueError("R2_ACCOUNT_ID debe ser el identificador de cuenta de Cloudflare (32 caracteres hexadecimales).")
    conf = {
        "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "spark.hadoop.fs.s3a.endpoint": "https://{}.r2.cloudflarestorage.com".format(cuenta.lower()),
        "spark.hadoop.fs.s3a.endpoint.region": "auto",
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.connection.ssl.enabled": "true",
        "spark.hadoop.fs.s3a.aws.credentials.provider": "com.amazonaws.auth.EnvironmentVariableCredentialsProvider",
    }
    return uri, conf, (DELTA_PAQUETE,) + S3A_PAQUETES


def es_remoto(lake):
    return "://" in str(lake)


def ruta_lake(lake, relativa):
    """<lake>/<relativa> sin pasar por pathlib cuando es una URI (Path colapsaría 's3a://')."""
    if es_remoto(lake):
        return str(lake).rstrip("/") + "/" + relativa
    return str(Path(lake) / relativa)


def _existe(spark, ruta):
    """Existencia de una ruta con el FileSystem de Hadoop (sirve para disco local y s3a)."""
    path = spark._jvm.org.apache.hadoop.fs.Path(ruta)
    return bool(path.getFileSystem(spark._jsc.hadoopConfiguration()).exists(path))


def delta_disponible(spark):
    """True si el jar de Delta está cargado en la JVM y la sesión tiene su extensión SQL."""
    try:
        clase = spark._jvm.io.delta.tables.DeltaTable
    except Exception:
        return False
    return (type(clase).__name__ == "JavaClass"
            and "DeltaSparkSessionExtension" in (spark.conf.get("spark.sql.extensions", "") or ""))


def exigir_delta(spark):
    if not delta_disponible(spark):
        raise RuntimeError("Delta Lake no está cargado en la sesión de Spark: ejecuta el ETL con "
                           "'docker compose run --rm etl' (--packages " + DELTA_PAQUETE + ").")


def es_delta(spark, ruta):
    return _existe(spark, ruta_lake(ruta, "_delta_log"))


def leer_delta(spark, ruta, version=None):
    """Lee la versión actual de una tabla Delta o, con ``version``, la de ese commit (time travel)."""
    lector = spark.read.format("delta")
    if version is not None:
        lector = lector.option("versionAsOf", int(version))
    return lector.load(ruta)


METRICAS_DELTA = ("numTargetRowsInserted", "numTargetRowsUpdated", "numTargetRowsDeleted",
                  "numTargetRowsCopied", "numOutputRows", "numAddedFiles", "numRemovedFiles",
                  "numFiles", "numTargetFilesAdded", "numTargetFilesRemoved", "numConvertedFiles")


def historial_delta(spark, ruta, limite=None):
    """DESCRIBE HISTORY resumido: versión, fecha, operación, parámetros y métricas de filas/ficheros."""
    consulta = "DESCRIBE HISTORY delta.`{}`".format(ruta) + (" LIMIT {}".format(int(limite)) if limite else "")
    salida = []
    for fila in spark.sql(consulta).collect():
        salida.append({
            "version": int(fila["version"]),
            "timestamp": fila["timestamp"].isoformat() if fila["timestamp"] else None,
            "operation": fila["operation"],
            "parameters": dict(fila["operationParameters"] or {}),
            "metrics": {k: int(v) for k, v in sorted((fila["operationMetrics"] or {}).items()) if k in METRICAS_DELTA},
        })
    return salida


def ultima_operacion(spark, ruta):
    """Versión, operación y métricas de la última escritura (para quality.json)."""
    ultima = historial_delta(spark, ruta, limite=1)[0]
    return {"version": ultima["version"], "operation": ultima["operation"], "metrics": ultima["metrics"]}


# Política de VACUUM (docs/data_lake.md, apartado "VACUUM"): nunca automática. Solo con
# --vacuum y conservando 30 días, el mismo periodo que delta.logRetentionDuration (el
# historial del _delta_log que Delta guarda por defecto): VACUUM no acorta el time travel que
# el propio log ya ofrece. Menos de 7 días (el mínimo de la comprobación de Delta,
# deletedFileRetentionDuration) se rechaza aquí: rompería el time travel de la última semana.
VACUUM_RETENCION_HORAS = 30 * 24
VACUUM_MINIMO_HORAS = 7 * 24


def vacuum_delta(spark, ruta, horas=VACUUM_RETENCION_HORAS, dry_run=False):
    """VACUUM de una tabla Delta que conserva los ficheros retirados hace menos de ``horas``.

    Primero se ejecuta VACUUM ... DRY RUN para saber qué ficheros se borrarían; si no hay
    ninguno (o ``dry_run``), no se borra nada. Así se puede enseñar el efecto antes de
    aplicarlo. Devuelve {"retain_hours", "dry_run", "files_deleted" o "files_to_delete",
    "sample"}; ``sample`` son hasta 5 nombres de fichero (sin la ruta del bucket)."""
    horas = int(horas)
    if horas < VACUUM_MINIMO_HORAS:
        raise ValueError("VACUUM con menos de {} horas rompería el time travel de la última semana; "
                         "la política del proyecto es {} horas (30 días).".format(VACUUM_MINIMO_HORAS,
                                                                                VACUUM_RETENCION_HORAS))
    exigir_delta(spark)
    if not es_delta(spark, ruta):
        raise ValueError("No es una tabla Delta: {}".format(ruta))
    consulta = "VACUUM delta.`{}` RETAIN {} HOURS".format(ruta, horas)
    candidatos = sorted(str(f[0]) for f in spark.sql(consulta + " DRY RUN").collect())
    if candidatos and not dry_run:
        spark.sql(consulta)
    clave = "files_to_delete" if dry_run else "files_deleted"
    return {"retain_hours": horas, "dry_run": bool(dry_run), clave: len(candidatos),
            "sample": [c.rsplit("/", 1)[-1] for c in candidatos[:5]]}


def convertir_parquet_heredado(spark, ruta, particiones):
    """Migración única: si ``ruta`` tiene el Parquet de antes de Delta (sin _delta_log), se
    convierte en sitio con CONVERT TO DELTA (no reescribe los datos; queda como versión 0 del
    historial). Así ningún part-*.parquet antiguo queda huérfano dentro de la tabla."""
    if _existe(spark, ruta) and not es_delta(spark, ruta):
        spark.sql("CONVERT TO DELTA parquet.`{}` PARTITIONED BY ({})".format(ruta, particiones))
        return True
    return False


def cambios_clean(spark, nuevo, ruta):
    """Diferencia entre clean recalculado (``nuevo``) y la versión actual de la tabla:
    filas nuevas o con algún valor distinto (sin contar ingested_at) con _borrar = false, y
    claves (ticker, date) que ya no salen del raw con _borrar = true."""
    actual = leer_delta(spark, ruta)
    comparables = [c for c in COLUMNAS_CLEAN if c != "ingested_at"]
    distintas = nuevo.select(*comparables).exceptAll(actual.select(*comparables)).select("ticker", "date")
    upserts = nuevo.join(distintas, ["ticker", "date"], "left_semi").withColumn("_borrar", F.lit(False))
    borradas = (actual.select("ticker", "date").join(nuevo.select("ticker", "date"), ["ticker", "date"], "left_anti")
                .withColumn("_borrar", F.lit(True)))
    return upserts.unionByName(borradas, allowMissingColumns=True)


def escribir_clean_delta(spark, prices, ruta):
    """clean/prices como tabla Delta, particionada por (year, month), con MERGE por (ticker, date).

    El ETL reconstruye clean desde TODO el raw en cada ejecución; antes del MERGE se calcula
    la diferencia con la versión actual (cambios_clean) y solo esa diferencia entra en la
    transacción:
    * filas nuevas -> INSERT; filas con algún valor distinto (revisión del proveedor, descarga
      más reciente...) -> UPDATE; claves que ya no salen del raw -> DELETE;
    * una fila igual (sin contar ingested_at, la hora de la ejecución) no se toca. Si no hay
      ninguna diferencia (reproceso del mismo raw) no se hace commit: la tabla se queda en la
      misma versión, sin duplicados ni ficheros reescritos. ingested_at es la ejecución que
      escribió la fila por última vez.
    Se calcula la diferencia aparte porque un MERGE con todo clean como origen reescribe todos
    los ficheros que tienen alguna clave coincidente aunque ningún valor cambie.
    Devuelve lo que ha hecho esta ejecución: {"rows_upserted", "rows_deleted", "committed"}."""
    df = prices.withColumn("year", F.year("date")).withColumn("month", F.month("date"))
    convertir_parquet_heredado(spark, ruta, "year INT, month INT")
    if not es_delta(spark, ruta):
        df.repartition("year", "month").write.format("delta").partitionBy("year", "month").save(ruta)
        return {"rows_upserted": df.count(), "rows_deleted": 0, "committed": True}
    cambios = cambios_clean(spark, df, ruta).cache()
    borrar, total = cambios.agg(F.sum(F.col("_borrar").cast("int")), F.count(F.lit(1))).first()
    resultado = {"rows_upserted": int(total - (borrar or 0)), "rows_deleted": int(borrar or 0),
                 "committed": bool(total)}
    if not total:
        cambios.unpersist()
        return resultado
    vista = "_clean_cambios"
    cambios.createOrReplaceTempView(vista)
    columnas = list(COLUMNAS_CLEAN) + ["year", "month"]
    asignaciones = ", ".join("t.`{0}` = s.`{0}`".format(c) for c in columnas)
    try:
        spark.sql(
            "MERGE INTO delta.`{ruta}` AS t USING {vista} AS s "
            "ON t.ticker = s.ticker AND t.date = s.date "
            "WHEN MATCHED AND s._borrar THEN DELETE "
            "WHEN MATCHED THEN UPDATE SET {asignaciones} "
            "WHEN NOT MATCHED AND NOT s._borrar THEN INSERT ({destino}) VALUES ({origen})".format(
                ruta=ruta, vista=vista, asignaciones=asignaciones,
                destino=", ".join("`{}`".format(c) for c in columnas),
                origen=", ".join("s.`{}`".format(c) for c in columnas)))
    finally:
        spark.catalog.dropTempView(vista)
        cambios.unpersist()
    return resultado


def escribir_features_delta(spark, features, ruta, snapshot):
    """curated/features como tabla Delta particionada por snapshot_date: replaceWhere sustituye
    SOLO la fotografía de esta ejecución (las demás fechas se conservan) en una transacción."""
    convertir_parquet_heredado(spark, ruta, "snapshot_date DATE")
    escritor = features.coalesce(1).write.format("delta").partitionBy("snapshot_date")
    if es_delta(spark, ruta):
        escritor = escritor.mode("overwrite").option("replaceWhere", "snapshot_date = DATE'{}'".format(snapshot))
    escritor.save(ruta)


# ---------------------------------------------------------------------------
# Escritura
# ---------------------------------------------------------------------------

def escribir(spark, prices, features, filas_f, rechazadas, lake, informe, salida_local=None):
    """``lake``: carpeta o URI de las tablas Delta. ``salida_local``: carpeta lake/ local donde
    va features.csv (lo lee publish.py); por defecto, la misma que ``lake``."""
    salida_local = Path(salida_local) if salida_local else Path(lake)
    exigir_delta(spark)
    clean_path = ruta_lake(lake, "clean/prices")
    features_path = ruta_lake(lake, "curated/features")
    # Cuarentena: filas rechazadas con su motivo (Parquet, sobrescritura completa: el reproceso
    # de todo el raw no duplica nada), en el mismo lake que clean (carpeta o URI del bucket), y releída.
    informe["quarantine_reread"] = quality.write_quarantine(rechazadas, lake)
    informe["checks"]["quarantine_reread_matches"] = informe["quarantine_reread"] == informe["rejected"]
    if not informe["checks"]["quarantine_reread_matches"]:
        raise ValueError(f"La cuarentena releída tiene {informe['quarantine_reread']} filas; "
                         f"se esperaban {informe['rejected']}.")

    esta_ejecucion = escribir_clean_delta(spark, prices, clean_path)
    releido = leer_delta(spark, clean_path)
    n_clean, n_claves = releido.agg(F.count(F.lit(1)), F.countDistinct("ticker", "date")).first()
    # "parquet_reread" se conserva por compatibilidad con quality.json: es la relectura de la
    # versión actual de la tabla Delta (sus ficheros de datos son Parquet).
    informe["clean"] = informe["parquet_reread"] = int(n_clean)
    informe["checks"]["parquet_reread_matches"] = n_clean == informe["clean_expected"]
    informe["checks"]["unique_keys"] = n_clean == n_claves
    if not informe["checks"]["parquet_reread_matches"] or not informe["checks"]["unique_keys"]:
        raise ValueError(f"La tabla Delta releída tiene {n_clean} filas y {n_claves} claves; "
                         f"se esperaban {informe['clean_expected']}.")

    # Historial de fotografías: solo se sustituye la partición snapshot_date de esta ejecución.
    escribir_features_delta(spark, features, features_path, informe["snapshot_date"])
    historial = leer_delta(spark, features_path)
    snapshot = date.fromisoformat(informe["snapshot_date"])
    n_features = historial.filter(F.col("snapshot_date") == F.lit(snapshot)).count()
    informe["features_reread"] = int(n_features)
    informe["features_history_snapshots"] = sorted(
        r.snapshot_date.isoformat() for r in historial.select("snapshot_date").distinct().collect())
    informe["checks"]["features_reread_matches"] = n_features == len(filas_f)
    if not informe["checks"]["features_reread_matches"]:
        raise ValueError("Las features releídas no coinciden con las calculadas.")
    # Última versión de cada tabla (DESCRIBE HISTORY) y lo que ha cambiado esta ejecución en clean.
    informe["delta"] = {"clean": dict(ultima_operacion(spark, clean_path), this_run=esta_ejecucion),
                        "features": ultima_operacion(spark, features_path)}

    salida = []
    for r in filas_f:
        fila = {c: r[c] for c in COLUMNAS_CSV}
        fila["snapshot_date"] = fila["snapshot_date"].isoformat()
        fila["last_session_date"] = fila["last_session_date"].isoformat()
        salida.append(fila)
    csv_path = salida_local / "curated/features.csv"
    write_csv(csv_path, salida)
    # Vista ligera de clean para inspeccionarla sin Spark (apartado 4.3 del enunciado: localizar en
    # clean las filas derivadas de un JSON raw). Sale de la versión de la tabla Delta recién
    # releída, así que siempre coincide con ella; download_id + source_file + row_index llevan a
    # la posición exacta en lake/raw/yahoo/<download_id>/<source_file>.
    precios = [{"ticker": r.ticker, "date": r.date.isoformat(), "close": repr(r.close),
                "adj_close": repr(r.adj_close) if r.adj_close is not None else "",
                "currency": r.currency, "download_id": r.download_id, "source_file": r.source_file,
                "row_index": r.row_index}
               for r in releido.select(*COLUMNAS_CLEAN_CSV).orderBy("ticker", "date").collect()]
    write_csv(salida_local / "clean/prices.csv", precios)
    if len(precios) != n_clean:
        raise ValueError(f"clean/prices.csv tiene {len(precios)} filas; la tabla Delta, {n_clean}.")
    remoto = es_remoto(lake)
    informe["outputs"] = {"table_format": "delta",
                          "clean_path": clean_path if remoto else "lake/clean/prices",
                          "quarantine_path": ruta_lake(lake, "quarantine/prices") if remoto else "lake/quarantine/prices",
                          "features_path": features_path if remoto else "lake/curated/features",
                          "clean_csv": "lake/clean/prices.csv",
                          "clean_csv_rows": len(precios),
                          "features_csv": "lake/curated/features.csv",
                          "features_csv_sha256": hashlib.sha256(csv_path.read_bytes()).hexdigest()}


# ---------------------------------------------------------------------------
# Orquestación
# ---------------------------------------------------------------------------

def configurar_delta(builder, conf_lake=None):
    """Añade al builder la extensión SQL y el catálogo de Delta y la conf del lake (s3a).
    El jar llega con --packages (spark-submit) o con spark.jars.packages (tests)."""
    for clave, valor in list(DELTA_CONF.items()) + sorted((conf_lake or {}).items()):
        builder = builder.config(clave, valor)
    return builder


def crear_sesion(conf_lake=None, nombre="LaSalle-RA1", master="local[2]"):
    builder = (SparkSession.builder.master(master).appName(nombre)
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "2"))
    return configurar_delta(builder, conf_lake).getOrCreate()


def run(raw_root=None, output_root=None, config=None, universo=None, spark=None, max_retraso=MAX_RETRASO_DIAS,
        lake_uri=None, conf_lake=None, validacion_fuentes=None, vacuum=None):
    """Ejecuta el ETL completo y devuelve el informe escrito en reports/quality.json.

    ``validacion_fuentes``: JSON de validar_fuentes.py para el control discrepancia_fuentes
    (por defecto <output_root>/reports/validacion_fuentes.json; si no existe, desactivado).
    ``vacuum``: None (por defecto: no se hace VACUUM) o {"horas": int, "dry_run": bool}; se
    aplica a clean/prices y curated/features solo si la escritura ha ido bien.

    ``lake_uri``: dónde van las tablas Delta (por defecto <output_root>/lake; main() lo toma
    de LAKE_URI). reports/quality.json se escribe SIEMPRE con quality.build_quality_report,
    también si la ejecución se bloquea (EtlBloqueado, result=blocked) o falla (se relanza,
    result=error).

    ``raw_root``: carpeta raw o URI. Por defecto, con un lake remoto se lee el raw DEL BUCKET
    (<lake_uri>/raw); con el lake local, la carpeta lake/raw del repo."""
    output_root = Path(output_root) if output_root else ROOT
    lake = str(lake_uri) if lake_uri else str(output_root / "lake")
    if not raw_root:
        raw_root = ruta_lake(lake, "raw") if es_remoto(lake) else ROOT / "lake/raw"
    raw_root = str(raw_root).rstrip("/") if es_remoto(raw_root) else Path(raw_root)
    run_started_at = datetime.now(timezone.utc)  # con zona: PySpark lo convierte sin depender de la hora local
    informe = {"engine": "pyspark", "stop_reasons": [], "run_started_at": run_started_at.isoformat(),
               "max_lag_days": max_retraso, "min_sessions": MIN_SESIONES,
               "lake_uri": lake if es_remoto(lake) else "lake"}
    if es_remoto(raw_root):
        informe["raw_uri"] = raw_root      # ubicación física del raw leído (sin credenciales)
    estado = {}           # resumen de calidad y filas rechazadas (None si se para antes, p. ej. SHA-256)
    error_inesperado = None
    propia = spark is None
    try:
        if universo is None:
            universo = leer_universo(config or ROOT / "config.toml")
        informe["universe"] = list(universo)
        if propia:
            spark = crear_sesion(conf_lake)
            spark.sparkContext.setLogLevel("ERROR")
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        if validacion_fuentes is None:
            validacion_fuentes = output_root / "reports/validacion_fuentes.json"
        prices, features, filas_f = procesar(spark, raw_root, universo, run_started_at, informe,
                                             base=output_root, max_retraso=max_retraso, estado=estado,
                                             validacion_fuentes=validacion_fuentes)
        escribir(spark, prices, features, filas_f, estado["rechazadas"], lake, informe,
                 salida_local=output_root / "lake")
        if vacuum:
            horas = vacuum.get("horas", VACUUM_RETENCION_HORAS)
            informe["vacuum"] = {nombre: vacuum_delta(spark, ruta_lake(lake, relativa), horas,
                                                      dry_run=vacuum.get("dry_run", False))
                                 for nombre, relativa in (("clean", "clean/prices"),
                                                          ("features", "curated/features"))}
    except EtlBloqueado as error:
        if not error.registrado:
            informe["stop_reasons"].append({"code": error.codigo, "detail": str(error)})
        raise
    except Exception as error:
        error_inesperado = error
        raise
    finally:
        final = quality.build_quality_report(estado.get("resumen"), etl=informe, error=error_inesperado)
        quality.write_quality_report(final, output_root / "reports/quality.json")
        if propia and spark is not None:
            spark.stop()
    if final["result"] not in ("ok", "warning"):
        # Solo si falla el balance final tras escribir (el ETL ya lo comprueba antes de escribir).
        raise EtlBloqueado("; ".join(m["detail"] for m in final["stop_reasons"]), "quality_stop", registrado=True)
    return final


def main(argv=None):
    parser = argparse.ArgumentParser(description="ETL PySpark: raw -> clean/prices -> curated/features.")
    parser.add_argument("--raw-root", help="carpeta raw o URI s3a://... (por defecto lake/raw; "
                                           "con LAKE_URI=s3a://<bucket>, el raw del bucket: <LAKE_URI>/raw)")
    parser.add_argument("--output-root", type=Path, help="raíz de salida para lake/ y reports/ (por defecto el repo)")
    parser.add_argument("--config", type=Path, help="config.toml con el universo")
    parser.add_argument("--validacion-fuentes", type=Path, default=ROOT / "reports/validacion_fuentes.json",
                        help="JSON de validar_fuentes.py para el control discrepancia_fuentes "
                             "(por defecto reports/validacion_fuentes.json; si no existe, el control se desactiva)")
    parser.add_argument("--vacuum", action="store_true",
                        help="después de escribir, VACUUM de clean/prices y curated/features conservando "
                             "--vacuum-horas (no se hace nunca sin esta opción)")
    parser.add_argument("--vacuum-horas", type=int, default=VACUUM_RETENCION_HORAS,
                        help=f"retención del VACUUM en horas (por defecto {VACUUM_RETENCION_HORAS} = 30 días; "
                             f"mínimo {VACUUM_MINIMO_HORAS})")
    parser.add_argument("--vacuum-dry-run", action="store_true",
                        help="con --vacuum: solo cuenta los ficheros que se borrarían")
    args = parser.parse_args(argv)
    if args.vacuum_horas < VACUUM_MINIMO_HORAS:
        parser.error(f"--vacuum-horas debe ser al menos {VACUUM_MINIMO_HORAS} (7 días)")
    vacuum = {"horas": args.vacuum_horas, "dry_run": args.vacuum_dry_run} if args.vacuum else None
    try:
        lake_uri, conf_lake, _ = configuracion_lake()
        remoto = lake_uri if es_remoto(lake_uri) else None   # sin LAKE_URI: <output_root>/lake
        informe = run(args.raw_root, args.output_root, args.config, lake_uri=remoto, conf_lake=conf_lake,
                      validacion_fuentes=args.validacion_fuentes, vacuum=vacuum)
    except EtlBloqueado as error:
        print(f"ETL bloqueado (result=blocked; no se escribe clean, curated ni features.csv): {error}",
              file=sys.stderr)
        return 2
    except Exception as error:
        print(f"ETL detenido ({type(error).__name__}): {error}", file=sys.stderr)
        return 1
    resumen = {k: informe.get(k) for k in (
        "result", "read", "passed", "rejected", "rejected_by_reason", "flagged_by_reason", "superseded_rows",
        "clean", "parquet_reread", "quarantine_reread", "companies", "snapshot_date", "features_reread",
        "features_history_snapshots", "delta", "vacuum")}
    resumen["source_validation"] = {k: (informe.get("source_validation") or {}).get(k)
                                    for k in ("enabled", "discrepancies", "flagged_rows", "detail")}
    resumen["warnings"] = [w["code"] for w in informe.get("warnings", [])]
    print(json.dumps(resumen, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    sys.exit(main())
