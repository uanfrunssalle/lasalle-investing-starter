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
3. Escritura (solo si nada pide detener): cuarentena en lake/quarantine/prices, clean/prices
   en Parquet particionado por (year, month), curated/features en Parquet particionado por
   snapshot_date con sobrescritura dinámica (historial de fotografías) y features.csv para
   el publicador. Todo se relee y se comprueba.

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

MAX_RETRASO_DIAS = 5          # días naturales que un ticker puede ir por detrás del resto
MIN_SESIONES = 61             # return_60 necesita 61 cierres
UMBRAL_REESCALADO = 0.005     # mediana de close_antiguo / close_nuevo fuera de 1 ± 0,5 % => serie reescalada
UMBRAL_REVISION = 1e-9        # diferencia relativa a partir de la cual un valor se considera revisado
COLUMNAS_CONTRATO = ("ticker", "snapshot_date", "observations",
                     "return_5", "return_20", "return_60", "volatility_20")
COLUMNAS_CSV = COLUMNAS_CONTRATO + ("last_session_date", "last_close", "currency")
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


def buscar_manifiestos(raw_root):
    """Manifiestos de todas las descargas de Yahoo. Las carpetas que empiezan por '_'
    (p. ej. _fallidas) o '.' (p. ej. .tmp-<run> a medio escribir) no son descargas válidas."""
    base = Path(raw_root) / "yahoo"
    manifiestos, ignoradas = [], []
    for carpeta in sorted(p for p in base.iterdir() if p.is_dir()) if base.exists() else []:
        if carpeta.name.startswith(("_", ".")) or not (carpeta / "manifest.json").exists():
            ignoradas.append(carpeta.name)
        else:
            manifiestos.append(carpeta / "manifest.json")
    return manifiestos, ignoradas


def verificar_manifiestos(manifiestos, universo, base):
    """Comprueba el SHA-256 de cada fichero del universo ANTES de que Spark lo lea.
    Devuelve (entradas con linaje, ficheros excluidos por no estar en el universo)."""
    entradas, excluidos = [], 0
    for manifiesto in manifiestos:
        doc = json.loads(manifiesto.read_text(encoding="utf-8"))
        for entry in doc.get("files", []):
            ticker = str(entry["ticker"]).strip().upper()
            if ticker not in universo:
                excluidos += 1
                continue
            path = manifiesto.parent / entry["file"]
            if not path.is_file():
                raise EtlBloqueado(f"Falta el fichero raw {_relativa(path, base)} declarado en el manifiesto.",
                                   "raw_missing")
            if hashlib.sha256(path.read_bytes()).hexdigest() != entry.get("sha256"):
                raise EtlBloqueado(f"El raw ha cambiado: {_relativa(path, base)} no coincide con el SHA-256 "
                                   "del manifiesto.", "raw_sha_mismatch")
            entradas.append({
                "ticker": ticker,
                "download_id": manifiesto.parent.name,
                "source_file": entry["file"],
                "raw_sha256": entry["sha256"],
                "downloaded_at": entry.get("downloaded_at"),
                "source": entry.get("provider") or doc.get("source"),
                "source_manifest": _relativa(manifiesto, base),
                "requested_start": entry.get("requested_start") or doc.get("requested_start"),
                "requested_end": entry.get("requested_end") or doc.get("requested_end"),
                "path": str(path.resolve()),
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
             estado=None):
    """Extracción + transformación sin escribir nada. Rellena ``informe`` paso a paso para
    que quality.json tenga los recuentos aunque la ejecución se detenga a medias, y deja en
    ``estado`` el resumen de calidad ("resumen") y las filas rechazadas ("rechazadas")."""
    estado = {} if estado is None else estado
    manifiestos, ignoradas = buscar_manifiestos(raw_root)
    informe["raw_dirs_ignored"] = ignoradas
    if not manifiestos:
        raise EtlBloqueado("No hay ningún manifiesto raw en " + _relativa(Path(raw_root) / "yahoo", base),
                           "raw_missing")
    informe["source_manifests"] = [_relativa(m, base) for m in manifiestos]
    informe["source_manifest"] = informe["source_manifests"][-1]
    informe["manifests_read"] = len(manifiestos)
    entradas, excluidos = verificar_manifiestos(manifiestos, set(universo), base)
    informe["files_read"] = len(entradas)
    informe["files_excluded_by_universe"] = excluidos
    if not entradas:
        raise EtlBloqueado("Ningún fichero raw corresponde a los tickers de config.toml.", "raw_missing")

    filas = extraer(spark, entradas).withColumn("ingested_at", F.lit(run_started_at).cast("timestamp")).cache()
    # Controles de calidad (quality.py): una acción por control. Las rechazadas irán a la
    # cuarentena; si algo pide DETENER, no se escribe nada (ni clean, ni curated, ni features.csv).
    contexto = {"tickers": list(universo), "run_date": run_started_at.date(),
                "thresholds": {"max_lag_days": max_retraso, "min_sessions": MIN_SESIONES}}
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
# Escritura
# ---------------------------------------------------------------------------

def escribir(spark, prices, features, filas_f, rechazadas, lake, informe):
    clean_path = str(Path(lake) / "clean/prices")
    features_path = str(Path(lake) / "curated/features")
    # Cuarentena: filas rechazadas con su motivo. Sobrescritura completa, como clean: el
    # reproceso de todo el raw no duplica nada. quality.write_quarantine la relee.
    informe["quarantine_reread"] = quality.write_quarantine(rechazadas, lake)
    informe["checks"]["quarantine_reread_matches"] = informe["quarantine_reread"] == informe["rejected"]
    if not informe["checks"]["quarantine_reread_matches"]:
        raise ValueError(f"La cuarentena releída tiene {informe['quarantine_reread']} filas; "
                         f"se esperaban {informe['rejected']}.")
    # clean se reconstruye entero desde todo el raw: sobrescritura completa (idempotente).
    (prices.withColumn("year", F.year("date")).withColumn("month", F.month("date"))
     .repartition("year", "month")
     .write.mode("overwrite").partitionBy("year", "month").parquet(clean_path))
    releido = spark.read.parquet(clean_path)
    n_clean, n_claves = releido.agg(F.count(F.lit(1)), F.countDistinct("ticker", "date")).first()
    informe["clean"] = informe["parquet_reread"] = int(n_clean)
    informe["checks"]["parquet_reread_matches"] = n_clean == informe["clean_expected"]
    informe["checks"]["unique_keys"] = n_clean == n_claves
    if not informe["checks"]["parquet_reread_matches"] or not informe["checks"]["unique_keys"]:
        raise ValueError(f"El Parquet releído tiene {n_clean} filas y {n_claves} claves; se esperaban {informe['clean_expected']}.")

    # Historial de fotografías: solo se sustituye la partición snapshot_date de esta ejecución.
    (features.coalesce(1).write.mode("overwrite").option("partitionOverwriteMode", "dynamic")
     .partitionBy("snapshot_date").parquet(features_path))
    historial = spark.read.option("mergeSchema", True).parquet(features_path)
    snapshot = date.fromisoformat(informe["snapshot_date"])
    n_features = historial.filter(F.col("snapshot_date") == F.lit(snapshot)).count()
    informe["features_reread"] = int(n_features)
    informe["features_history_snapshots"] = sorted(
        r.snapshot_date.isoformat() for r in historial.select("snapshot_date").distinct().collect())
    informe["checks"]["features_reread_matches"] = n_features == len(filas_f)
    if not informe["checks"]["features_reread_matches"]:
        raise ValueError("Las features releídas no coinciden con las calculadas.")

    salida = []
    for r in filas_f:
        fila = {c: r[c] for c in COLUMNAS_CSV}
        fila["snapshot_date"] = fila["snapshot_date"].isoformat()
        fila["last_session_date"] = fila["last_session_date"].isoformat()
        salida.append(fila)
    csv_path = Path(lake) / "curated/features.csv"
    write_csv(csv_path, salida)
    informe["outputs"] = {"clean_path": "lake/clean/prices", "quarantine_path": "lake/quarantine/prices",
                          "features_path": "lake/curated/features", "features_csv": "lake/curated/features.csv",
                          "features_csv_sha256": hashlib.sha256(csv_path.read_bytes()).hexdigest()}


# ---------------------------------------------------------------------------
# Orquestación
# ---------------------------------------------------------------------------

def crear_sesion():
    return (SparkSession.builder.master("local[2]").appName("LaSalle-RA1")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "2").getOrCreate())


def run(raw_root=None, output_root=None, config=None, universo=None, spark=None, max_retraso=MAX_RETRASO_DIAS):
    """Ejecuta el ETL completo y devuelve el informe escrito en reports/quality.json.

    reports/quality.json se escribe SIEMPRE con quality.build_quality_report, también si la
    ejecución se bloquea (EtlBloqueado, result=blocked) o falla (se relanza, result=error)."""
    raw_root = Path(raw_root) if raw_root else ROOT / "lake/raw"
    output_root = Path(output_root) if output_root else ROOT
    run_started_at = datetime.now(timezone.utc)  # con zona: PySpark lo convierte sin depender de la hora local
    informe = {"engine": "pyspark", "stop_reasons": [], "run_started_at": run_started_at.isoformat(),
               "max_lag_days": max_retraso, "min_sessions": MIN_SESIONES}
    estado = {}           # resumen de calidad y filas rechazadas (None si se para antes, p. ej. SHA-256)
    error_inesperado = None
    propia = spark is None
    try:
        if universo is None:
            universo = leer_universo(config or ROOT / "config.toml")
        informe["universe"] = list(universo)
        if propia:
            spark = crear_sesion()
            spark.sparkContext.setLogLevel("ERROR")
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        prices, features, filas_f = procesar(spark, raw_root, universo, run_started_at, informe,
                                             base=output_root, max_retraso=max_retraso, estado=estado)
        escribir(spark, prices, features, filas_f, estado["rechazadas"], output_root / "lake", informe)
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
    parser.add_argument("--raw-root", type=Path, help="carpeta raw (por defecto lake/raw)")
    parser.add_argument("--output-root", type=Path, help="raíz de salida para lake/ y reports/ (por defecto el repo)")
    parser.add_argument("--config", type=Path, help="config.toml con el universo")
    args = parser.parse_args(argv)
    try:
        informe = run(args.raw_root, args.output_root, args.config)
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
        "features_history_snapshots")}
    resumen["warnings"] = [w["code"] for w in informe.get("warnings", [])]
    print(json.dumps(resumen, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    sys.exit(main())
