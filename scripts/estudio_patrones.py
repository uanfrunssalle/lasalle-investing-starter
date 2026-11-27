"""Estudio de patrones con Spark: qué situaciones han precedido a subidas de +10 % al
vencimiento (criterio de la plataforma) en el universo y en algunos candidatos.

Son reglas simples y descriptivas: no hay modelo, ni entrenamiento, ni predicción.

    # Docker (misma imagen que el ETL, Python 3.8):
    docker compose run --rm etl --master local[2] /workspace/scripts/estudio_patrones.py
    # Local (requiere Java 17 en JAVA_HOME):
    uv run python scripts/estudio_patrones.py

Bloques:
A. Eventos geopolíticos: invasión de Ucrania (2022), ataque de Hamás (2023), ataques a Irán
   (junio de 2025) e inicio de la guerra de Irán (2026). Rendimiento a 1W, 1M y 3M.
B. Caídas fuertes de la tecnología: cada vez que QQQ o SMH caen un 10 % o un 20 % desde máximos,
   ¿rebote o continuación? ¿Cuántos valores del universo llegan a +10 %? Incluye la situación
   de noviembre de 2026.
C. Patrones por acción (rebote, momentum y saltos de un día), comparados con la frecuencia base.
D. Reacción a los resultados trimestrales (fechas de Alpha Vantage EARNINGS si hay raw).
E. Contexto de mercado: SPY por encima o por debajo de su media de 200 sesiones.

Datos (aquí no se descarga nada):
* Universo: lake/clean/prices (Parquet del ETL), columna adj_close.
* Candidatos y referencia (LMT, NOC, RTX, ITA, XLE, XOM, GLD, SPY): raw propio en
  lake/raw/estudio/yahoo/<run>/ (``download.py --tickers ... --output lake/raw/estudio/yahoo``),
  leído con las funciones de extracción del ETL (SHA-256 verificado antes de leer).
* Resultados: lake/raw/alphavantage/<run>/ con dataset EARNINGS (SHA-256 verificado). Con
  ``--resultados <carpeta>`` se puede indicar otra carpeta con su manifiesto.

Definiciones comunes:
* Rendimiento a h = adj_close[t + h] / adj_close[t] - 1, con h = 5, 20 y 63 sesiones del
  mercado del instrumento. "Alcanza +10 %" = rendimiento AL VENCIMIENTO >= 0,10 (no el máximo).
* Frecuencia base = porcentaje de TODAS las sesiones (2021-2026) con rendimiento a h >= +10 %.
* Las ventanas de días consecutivos se solapan. Por eso se informa también de los "episodios"
  (primer día en que se cumple la condición), que son casos casi independientes.

Salidas: reports/estudio_patrones.json y los CSV reports/estudio_patrones_*.csv.
Compatible con Python 3.8.
"""
import argparse
import csv
import hashlib
import json
import sys
from datetime import date, datetime, timezone
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from pyspark.sql import SparkSession, Window, functions as F  # noqa: E402

HORIZONTES = (("1W", 5), ("1M", 20), ("3M", 63))
SESIONES_PREVIAS = 20
UMBRAL = 0.10
REFERENCIA = "SPY"
UMBRALES_CAIDA = (0.10, 0.20)
INDICES_TECNOLOGIA = ("QQQ", "SMH")
VIGILADOS_NOVIEMBRE = ("QQQ", "SMH", "NVDA", "AMD", "PLTR", "AAPL", "ASML.AS", "SAP.DE")
MEDIA_LARGA = 200

# Fecha del evento (UTC). Fuentes: Wikipedia ("2026 Iran war", "Twelve-Day War",
# "Russian invasion of Ukraine", "October 7 attacks"), consultadas el 2026-11-26.
EVENTOS = (
    {"id": "ucrania_2022", "nombre": "Invasión rusa de Ucrania", "fecha_evento": "2022-02-24",
     "nota": "Jueves; los ataques empiezan hacia las 03:00 UTC, antes de la apertura europea."},
    {"id": "hamas_2023", "nombre": "Ataque de Hamás a Israel", "fecha_evento": "2023-10-07",
     "nota": "Sábado; primera sesión el lunes 9 de octubre."},
    {"id": "israel_iran_2025", "nombre": "Ataques de Israel a Irán (guerra de los 12 días)",
     "fecha_evento": "2025-06-13",
     "nota": "Viernes de madrugada en Irán (noche del jueves en EE. UU., tras el cierre)."},
    {"id": "eeuu_iran_2025", "nombre": "Bombardeo de EE. UU. a instalaciones nucleares de Irán",
     "fecha_evento": "2025-06-22",
     "nota": "Domingo; solapa con el evento del 13 de junio (no es independiente)."},
    {"id": "guerra_iran_2026", "nombre": "Inicio de la guerra de EE. UU. e Israel contra Irán",
     "fecha_evento": "2026-02-28",
     "nota": "Sábado (primeros ataques hacia las 06:15 UTC); primera sesión el lunes 2 de marzo."},
)

SECTORES = {
    "tecnologia": ("NVDA", "AMD", "PLTR", "AAPL", "SMH", "QQQ", "SAP.DE", "ASML.AS"),
    "defensa": ("LMT", "NOC", "RTX", "ITA", "RHM.DE"),
    "energia": ("XLE", "XOM"),
    "oro": ("GLD",),
    "mercado": ("SPY",),
    "otros": ("TSLA", "SAN.MC", "ITX.MC", "NOVO-B.CO"),
}
SECTOR_DE = {t: s for s, ts in SECTORES.items() for t in ts}

# Bloques C y E: condiciones observables al cierre del día t (sin mirar el futuro).
CONDICIONES = (
    ("base", "todas las sesiones (referencia incondicional)"),
    ("caida_20s_15", "rendimiento de las últimas 20 sesiones <= -15 % (posible rebote)"),
    ("caida_5s_10", "rendimiento de las últimas 5 sesiones <= -10 %"),
    ("subida_20s_15", "rendimiento de las últimas 20 sesiones >= +15 % (momentum)"),
    ("subida_5s_10", "rendimiento de las últimas 5 sesiones >= +10 %"),
    ("salto_bajista_1d_8", "caída de un día <= -8 % (suele ser resultados o noticia)"),
    ("salto_alcista_1d_8", "subida de un día >= +8 % (suele ser resultados o noticia)"),
    ("spy_bajo_mm200", "SPY cierra por debajo de su media de 200 sesiones (mercado bajista)"),
    ("spy_sobre_mm200", "SPY cierra por encima de su media de 200 sesiones"),
)


def expresion(nombre):
    c = F.col
    return {
        "base": F.lit(True),
        "caida_20s_15": c("ret_20b") <= -0.15,
        "caida_5s_10": c("ret_5b") <= -0.10,
        "subida_20s_15": c("ret_20b") >= 0.15,
        "subida_5s_10": c("ret_5b") >= 0.10,
        "salto_bajista_1d_8": c("ret_1d") <= -0.08,
        "salto_alcista_1d_8": c("ret_1d") >= 0.08,
        "spy_bajo_mm200": c("spy_bajo"),
        "spy_sobre_mm200": ~c("spy_bajo"),
    }[nombre]


# ---------------------------------------------------------------------------
# Carga
# ---------------------------------------------------------------------------

def crear_spark():
    return (SparkSession.builder.master("local[2]").appName("LaSalle-estudio-patrones")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.ui.enabled", "false").getOrCreate())


def precios_universo(spark, clean_dir):
    # clean/prices es una tabla Delta: leerla como Parquet incluiría ficheros de versiones
    # anteriores (sin VACUUM) y duplicaría filas. Requiere el paquete Delta (servicio etl).
    clean_dir = Path(clean_dir)
    lector = (spark.read.format("delta") if (clean_dir / "_delta_log").exists()
              else spark.read.format("parquet"))
    return (lector.load(str(clean_dir))
            .select("ticker", "date", "adj_close", "currency")
            .withColumn("origen", F.lit("lake/clean/prices")))


def precios_candidatos(spark, raw_root, excluir):
    """Candidatos desde el raw propio del estudio, con la extracción verificada del ETL."""
    import etl_spark
    manifiestos, _ = etl_spark.buscar_manifiestos(raw_root)
    if not manifiestos:
        raise SystemExit(f"No hay descargas en {Path(raw_root) / 'yahoo'}; ejecuta download.py --tickers ...")
    tickers = set()
    for m in manifiestos:
        tickers.update(e["ticker"].upper() for e in json.loads(m.read_text(encoding="utf-8"))["files"])
    tickers -= set(excluir)  # si un ticker está en el universo, manda el clean del ETL
    entradas, _ = etl_spark.verificar_manifiestos(manifiestos, tickers, REPO)
    filas = etl_spark.extraer(spark, entradas).filter(F.col("adj_close").isNotNull() & (F.col("adj_close") > 0))
    ultima = Window.partitionBy("ticker", "date").orderBy(F.col("downloaded_at").desc(), F.col("download_id").desc())
    return (filas.withColumn("_r", F.row_number().over(ultima)).filter("_r = 1")
            .select("ticker", "date", "adj_close", "currency", F.lit("lake/raw/estudio").alias("origen")))


def fechas_resultados(carpetas):
    """Fechas de resultados de Alpha Vantage EARNINGS. Solo se usan ficheros cuyo SHA-256
    coincide con el manifiesto. Devuelve (filas, fuentes) con filas = (ticker, fecha, hora)."""
    filas, fuentes = [], []
    for carpeta in carpetas:
        carpeta = Path(carpeta)
        manifiesto = next((carpeta / n for n in ("manifest.json", "manifest_fallido.json")
                           if (carpeta / n).exists()), None)
        if manifiesto is None:
            continue
        doc = json.loads(manifiesto.read_text(encoding="utf-8"))
        if doc.get("dataset") != "EARNINGS":
            continue
        for entrada in doc.get("files", []):
            path = carpeta / entrada["file"]
            if not path.is_file() or hashlib.sha256(path.read_bytes()).hexdigest() != entrada.get("sha256"):
                raise SystemExit(f"El raw de resultados {path} no coincide con su manifiesto.")
            datos = json.loads(path.read_text(encoding="utf-8"))
            for q in datos.get("quarterlyEarnings", []):
                if q.get("reportedDate"):
                    filas.append((entrada["ticker"], q["reportedDate"], q.get("reportTime")))
            fuentes.append({"ticker": entrada["ticker"], "simbolo": entrada.get("simbolo_proveedor"),
                            "fichero": path.relative_to(REPO).as_posix() if REPO in path.resolve().parents
                            else str(path), "sha256": entrada["sha256"], "estado_descarga": doc.get("status")})
    return filas, fuentes


def carpetas_resultados(raw_root):
    base = Path(raw_root) / "alphavantage"
    return sorted(p for p in base.iterdir() if p.is_dir() and not p.name.startswith(("_", "."))) \
        if base.exists() else []


# ---------------------------------------------------------------------------
# Señales (Spark): una fila por (ticker, sesión) con pasado, futuro, drawdown y régimen
# ---------------------------------------------------------------------------

def senales(precios, horizontes=HORIZONTES, referencia=REFERENCIA, media=MEDIA_LARGA):
    w = Window.partitionBy("ticker").orderBy("date")
    adj = F.col("adj_close")
    s = (precios.withColumn("idx", F.row_number().over(w) - 1)
         .withColumn("ret_1d", adj / F.lag(adj, 1).over(w) - 1)
         .withColumn("ret_5b", adj / F.lag(adj, 5).over(w) - 1)
         .withColumn("ret_20b", adj / F.lag(adj, 20).over(w) - 1)
         .withColumn("dd", adj / F.max(adj).over(w.rowsBetween(Window.unboundedPreceding, 0)) - 1))
    for nombre, n in horizontes:
        s = s.withColumn("fwd_" + nombre, F.lead(adj, n).over(w) / adj - 1)
    largo = horizontes[-1][1]
    s = s.withColumn("min_fwd", F.when(F.lead(adj, largo).over(w).isNotNull(),
                                       F.min(adj).over(w.rowsBetween(1, largo)) / adj - 1))
    regimen = (precios.filter(F.col("ticker") == referencia)
               .withColumn("_mm", F.avg("adj_close").over(Window.orderBy("date").rowsBetween(-(media - 1), 0)))
               .withColumn("_n", F.count("adj_close").over(Window.orderBy("date").rowsBetween(-(media - 1), 0)))
               .filter(F.col("_n") >= media)
               .select("date", (F.col("adj_close") < F.col("_mm")).alias("spy_bajo")))
    return s.join(regimen, ["date"], "left")


def frecuencias_condicionadas(s, condiciones=CONDICIONES, horizontes=HORIZONTES, umbral=UMBRAL):
    """Por (condición, ticker): sesiones y episodios que la cumplen y aciertos de +10 % por horizonte."""
    w = Window.partitionBy("ticker").orderBy("date")
    partes = []
    for nombre, _ in condiciones:
        c = (s.withColumn("_c", expresion(nombre)).withColumn("_prev", F.lag("_c", 1).over(w))
             .filter(F.col("_c"))
             .withColumn("inicio", F.col("_prev").isNull() | ~F.col("_prev")))
        partes.append(c.select(F.lit(nombre).alias("patron"), "ticker", "inicio",
                               *["fwd_" + h for h, _ in horizontes]))
    largo = partes[0]
    for parte in partes[1:]:
        largo = largo.unionByName(parte)
    agregados = [F.count(F.lit(1)).alias("dias"), F.sum(F.col("inicio").cast("int")).alias("episodios")]
    for h, _ in horizontes:
        fwd = F.col("fwd_" + h)
        agregados += [F.count(fwd).alias("n_" + h),
                      F.sum((fwd >= umbral).cast("int")).alias("a_" + h),
                      F.sum((fwd <= -umbral).cast("int")).alias("b_" + h),
                      F.sum(F.when(F.col("inicio") & fwd.isNotNull(), 1).otherwise(0)).alias("ne_" + h),
                      F.sum(F.when(F.col("inicio") & (fwd >= umbral), 1).otherwise(0)).alias("ae_" + h),
                      F.avg(fwd).alias("media_" + h)]
    return [r.asDict() for r in largo.groupBy("patron", "ticker").agg(*agregados).collect()]


def reaccion_resultados(spark, s, filas_resultados, horizontes=HORIZONTES):
    """Para cada publicación: base = cierre de la sesión anterior a reportedDate. Así la ventana
    de 1W recoge la reacción tanto si se publicó antes de la apertura como tras el cierre."""
    if not filas_resultados:
        return []
    ev = (spark.createDataFrame(filas_resultados, "ticker string, fecha string, hora string")
          .withColumn("fecha_resultado", F.to_date("fecha")).drop("fecha"))
    base = (s.select("ticker", "date", "idx").join(ev, ["ticker"])
            .filter(F.col("date") < F.col("fecha_resultado"))
            .groupBy("ticker", "fecha_resultado", "hora").agg(F.max("idx").alias("idx")))
    # Solo publicaciones dentro del histórico de precios: base a <= 7 días de la publicación
    # (descarta las anteriores a 2021) y con la semana posterior ya cerrada.
    cols = ["ticker", "fecha_resultado", "hora", F.col("date").alias("fecha_base")] + \
        ["fwd_" + h for h, _ in horizontes]
    return [r.asDict() for r in base.join(s, ["ticker", "idx"])
            .filter(F.col("fwd_" + horizontes[0][0]).isNotNull())
            .filter(F.datediff("fecha_resultado", "date") <= 7).select(*cols).collect()]


def calcular(spark, precios, eventos=EVENTOS, horizontes=HORIZONTES, previas=SESIONES_PREVIAS):
    """Bloque A. Devuelve un DataFrame con una fila por (evento, ticker, horizonte)."""
    orden = Window.partitionBy("ticker").orderBy("date")
    p = precios.withColumn("idx", F.row_number().over(orden) - 1).cache()
    ev = spark.createDataFrame([(e["id"], e["fecha_evento"]) for e in eventos], "evento string, fecha string") \
        .withColumn("fecha_evento", F.to_date("fecha")).drop("fecha")
    cruce = p.crossJoin(ev)
    base = (cruce.filter(F.col("date") < F.col("fecha_evento")).groupBy("evento", "ticker")
            .agg(F.max("idx").alias("idx_base")))
    primera = (cruce.filter(F.col("date") >= F.col("fecha_evento")).groupBy("evento", "ticker")
               .agg(F.min("date").alias("primera_sesion")))
    hz = spark.createDataFrame(list(horizontes), "horizonte string, sesiones int")
    precio_en = lambda sufijo: p.select("ticker", F.col("idx").alias("idx_" + sufijo),
                                        F.col("date").alias("fecha_" + sufijo),
                                        F.col("adj_close").alias("precio_" + sufijo))
    r = (base.join(primera, ["evento", "ticker"]).crossJoin(hz)
         .withColumn("idx_fin", F.col("idx_base") + F.col("sesiones"))
         .withColumn("idx_previo", F.col("idx_base") - previas)
         .join(precio_en("base"), ["ticker", "idx_base"])
         .join(precio_en("fin"), ["ticker", "idx_fin"], "left")
         .join(precio_en("previo"), ["ticker", "idx_previo"], "left")
         .join(p.select("ticker", "currency", "origen").distinct(), ["ticker"]))
    return r.select(
        "evento", "ticker", "currency", "origen", "horizonte", "sesiones", "fecha_base", "primera_sesion",
        "fecha_fin", "precio_base", "precio_fin",
        (F.col("precio_fin") / F.col("precio_base") - 1).alias("rendimiento"),
        (F.col("precio_base") / F.col("precio_previo") - 1).alias("previo_1m"))


# ---------------------------------------------------------------------------
# Agregación (Python puro, sobre resultados pequeños ya calculados por Spark)
# ---------------------------------------------------------------------------

def _r(x):
    return None if x is None else round(float(x), 6)


def _media(valores):
    valores = [v for v in valores if v is not None]
    return sum(valores) / len(valores) if valores else None


def _frac(a, n):
    return a / n if n else None


def enriquecer(filas, referencia=REFERENCIA, umbral=UMBRAL):
    """Añade sector, relativo vs referencia y alcanza_10 (al vencimiento)."""
    ref = {(f["evento"], f["horizonte"]): f["rendimiento"] for f in filas if f["ticker"] == referencia}
    salida = []
    for f in filas:
        g = dict(f)
        g["sector"] = SECTOR_DE.get(f["ticker"], "otros")
        spy = ref.get((f["evento"], f["horizonte"]))
        g["relativo_spy"] = None if f["rendimiento"] is None or spy is None else f["rendimiento"] - spy
        g["alcanza_10"] = None if f["rendimiento"] is None else f["rendimiento"] >= umbral
        salida.append(g)
    return sorted(salida, key=lambda g: (g["evento"], g["sector"], g["ticker"], g["sesiones"]))


def agregar_sectores(filas):
    grupos = {}
    for f in filas:
        grupos.setdefault((f["evento"], f["sector"], f["horizonte"], f["sesiones"]), []).append(f)
    salida = []
    for (evento, sector, horizonte, sesiones), fs in sorted(grupos.items()):
        salida.append({"evento": evento, "sector": sector, "horizonte": horizonte, "sesiones": sesiones,
                       "instrumentos": len(fs), "rendimiento_medio": _media([f["rendimiento"] for f in fs]),
                       "relativo_spy_medio": _media([f["relativo_spy"] for f in fs]),
                       "alcanzan_10": sum(1 for f in fs if f["alcanza_10"]),
                       "suben": sum(1 for f in fs if (f["rendimiento"] or 0) > 0)})
    return salida


def resumen_instrumentos(filas, base=None):
    """Bloque A por instrumento. base: {(ticker, horizonte): frecuencia base de +10 %}."""
    por = {}
    for f in filas:
        por.setdefault((f["ticker"], f["horizonte"], f["sesiones"]), []).append(f)
    salida = []
    for (ticker, horizonte, sesiones), fs in sorted(por.items(), key=lambda kv: (kv[0][0], kv[0][2])):
        validos = [f for f in fs if f["rendimiento"] is not None]
        salida.append({"ticker": ticker, "sector": SECTOR_DE.get(ticker, "otros"), "horizonte": horizonte,
                       "eventos": len(validos), "suben": sum(1 for f in validos if f["rendimiento"] > 0),
                       "baten_spy": sum(1 for f in validos if (f["relativo_spy"] or 0) > 0),
                       "alcanzan_10": sum(1 for f in validos if f["alcanza_10"]),
                       "rendimiento_medio": _media([f["rendimiento"] for f in validos]),
                       "relativo_spy_medio": _media([f["relativo_spy"] for f in validos]),
                       "frecuencia_base_10": (base or {}).get((ticker, horizonte))})
    return salida


def tabla_patrones(conteos, universo, horizontes=HORIZONTES):
    """Bloque C/E: por patrón y grupo (cada ticker, cada sector y el universo completo), frecuencia
    de +10 % tras la condición frente a la frecuencia base del MISMO grupo."""
    grupos = {}
    for c in conteos:
        claves = [("ticker", c["ticker"]), ("sector", SECTOR_DE.get(c["ticker"], "otros"))]
        if c["ticker"] in universo:
            claves.append(("universo", "universo"))
        for clave in claves:
            acumulado = grupos.setdefault((c["patron"], clave), {})
            for k, v in c.items():
                if k not in ("patron", "ticker") and not k.startswith("media_"):
                    acumulado[k] = acumulado.get(k, 0) + (v or 0)
    salida = []
    for (patron, (tipo, grupo)), a in sorted(grupos.items()):
        base = grupos.get(("base", (tipo, grupo)), {})
        for h, _ in horizontes:
            f = _frac(a["a_" + h], a["n_" + h])
            fb = _frac(base.get("a_" + h, 0), base.get("n_" + h, 0))
            es_base = patron == "base"  # la referencia no tiene episodios: es todo el histórico
            salida.append({"patron": patron, "tipo": tipo, "grupo": grupo, "horizonte": h,
                           "dias": a["n_" + h], "episodios": None if es_base else a["ne_" + h],
                           "frecuencia_10": f,
                           "frecuencia_10_episodios": None if es_base else _frac(a["ae_" + h], a["ne_" + h]),
                           "frecuencia_base_10": fb,
                           "ratio_vs_base": (f / fb) if f is not None and fb else None,
                           # Si también sube la frecuencia de -10 %, la condición solo indica más
                           # volatilidad, no una dirección.
                           "frecuencia_menos_10": _frac(a["b_" + h], a["n_" + h]),
                           "frecuencia_base_menos_10": _frac(base.get("b_" + h, 0), base.get("n_" + h, 0))})
    return salida


def caidas_tecnologicas(series, universo, umbrales=UMBRALES_CAIDA, indices=INDICES_TECNOLOGIA,
                        horizontes=HORIZONTES, umbral=UMBRAL):
    """Bloque B. series: {ticker: [fila ordenada por fecha con date, adj_close, dd, fwd_*, min_fwd]}.
    Un episodio empieza el primer cierre con drawdown <= -umbral y no vuelve a contar hasta que el
    índice marca un máximo nuevo (dd == 0)."""
    episodios = []
    for indice in indices:
        for u in umbrales:
            armado = True
            for fila in series.get(indice, []):
                if fila["dd"] >= 0:
                    armado = True
                elif armado and fila["dd"] <= -u:
                    armado = False
                    episodios.append(_episodio(indice, u, fila, series, universo, horizontes, umbral))
    return episodios


def _episodio(indice, u, fila, series, universo, horizontes, umbral):
    fecha = fila["date"]
    e = {"indice": indice, "umbral_caida": u, "fecha": fecha.isoformat(), "drawdown": fila["dd"],
         "caida_adicional_max_3m": fila.get("min_fwd")}
    for h, _ in horizontes:
        e["indice_" + h] = fila["fwd_" + h]
        n = a = 0
        for t in universo:
            siguiente = next((x for x in series.get(t, []) if x["date"] >= fecha), None)
            if siguiente is not None and siguiente["fwd_" + h] is not None:
                n += 1
                a += int(siguiente["fwd_" + h] >= umbral)
        e["universo_n_" + h], e["universo_10_" + h] = n, a
    return e


def situacion_actual(series, tickers=VIGILADOS_NOVIEMBRE, desde=date(2026, 11, 1)):
    """Drawdown desde máximos al último cierre y rendimiento en lo que va de noviembre de 2026."""
    salida = []
    for t in tickers:
        filas = series.get(t, [])
        if not filas:
            continue
        ultima = filas[-1]
        pico = max(filas, key=lambda x: x["adj_close"])
        previa = [x for x in filas if x["date"] < desde]
        minimo_mes = min((x for x in filas if x["date"] >= desde), key=lambda x: x["adj_close"], default=None)
        salida.append({"ticker": t, "ultima_sesion": ultima["date"].isoformat(), "drawdown": ultima["dd"],
                       "maximo": pico["date"].isoformat(),
                       "noviembre": (ultima["adj_close"] / previa[-1]["adj_close"] - 1) if previa else None,
                       "minimo_noviembre": minimo_mes["date"].isoformat() if minimo_mes else None,
                       "caida_hasta_minimo_noviembre": (minimo_mes["adj_close"] / previa[-1]["adj_close"] - 1)
                       if previa and minimo_mes else None})
    return salida


def resumen_resultados(reacciones, base_abs, base_10, horizontes=HORIZONTES, umbral=UMBRAL):
    """Bloque D por ticker: |movimiento| >= 10 % y +10 % en la semana de resultados frente a la base."""
    por = {}
    for r in reacciones:
        por.setdefault(r["ticker"], []).append(r)
    salida = []
    for t, rs in sorted(por.items()):
        h0 = horizontes[0][0]
        fila = {"ticker": t, "publicaciones": len(rs),
                "desde": min(r["fecha_resultado"] for r in rs).isoformat(),
                "hasta": max(r["fecha_resultado"] for r in rs).isoformat(),
                "frecuencia_abs_10_" + h0: _frac(sum(1 for r in rs if abs(r["fwd_" + h0]) >= umbral), len(rs)),
                "frecuencia_base_abs_10_" + h0: base_abs.get(t)}
        for h, _ in horizontes:
            validos = [r for r in rs if r["fwd_" + h] is not None]
            fila["frecuencia_10_" + h] = _frac(sum(1 for r in validos if r["fwd_" + h] >= umbral), len(validos))
            fila["frecuencia_base_10_" + h] = base_10.get((t, h))
        salida.append(fila)
    return salida


def redondear(filas):
    def valor(v):
        if isinstance(v, float):
            return _r(v)
        if isinstance(v, (date, datetime)):
            return v.isoformat()
        return v
    return [{k: valor(v) for k, v in f.items()} for f in filas]


def escribir_csv(path, filas):
    if not filas:
        return
    with open(path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(filas[0]))
        writer.writeheader()
        writer.writerows(filas)


# ---------------------------------------------------------------------------
# Ejecución
# ---------------------------------------------------------------------------

def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--clean", type=Path, default=REPO / "lake/clean/prices")
    parser.add_argument("--raw-estudio", type=Path, default=REPO / "lake/raw/estudio")
    parser.add_argument("--raw", type=Path, default=REPO / "lake/raw")
    parser.add_argument("--resultados", type=Path, action="append", default=None,
                        help="Carpeta raw de Alpha Vantage EARNINGS (repetible). Por defecto, las descargas "
                             "completas de lake/raw/alphavantage.")
    parser.add_argument("--salida", type=Path, default=REPO / "reports")
    args = parser.parse_args(argv)

    spark = crear_spark()
    spark.sparkContext.setLogLevel("ERROR")
    universo_df = precios_universo(spark, args.clean)
    universo = sorted(r.ticker for r in universo_df.select("ticker").distinct().collect())
    precios = universo_df.unionByName(precios_candidatos(spark, args.raw_estudio, universo)).cache()

    # A. Eventos
    filas = []
    for row in calcular(spark, precios).collect():
        filas.append(row.asDict())
    # Señales para B, C, D y E
    s = senales(precios).cache()
    conteos = frecuencias_condicionadas(s)
    columnas = ["ticker", "date", "adj_close", "dd", "min_fwd"] + ["fwd_" + h for h, _ in HORIZONTES]
    series = {}
    for r in s.select(*columnas).orderBy("ticker", "date").collect():
        series.setdefault(r.ticker, []).append(r.asDict())
    base_abs = {r.ticker: r.f for r in s.filter(F.col("fwd_1W").isNotNull()).groupBy("ticker")
                .agg(F.avg((F.abs("fwd_1W") >= UMBRAL).cast("double")).alias("f")).collect()}
    carpetas = args.resultados or carpetas_resultados(args.raw)
    filas_res, fuentes_res = fechas_resultados(carpetas)
    reacciones = reaccion_resultados(spark, s, filas_res)
    spark.stop()

    base_10 = {}
    for c in conteos:
        if c["patron"] == "base":
            for h, _ in HORIZONTES:
                base_10[(c["ticker"], h)] = _frac(c["a_" + h], c["n_" + h])
    filas = enriquecer(filas)
    sectores = agregar_sectores(filas)
    instrumentos = resumen_instrumentos(filas, base_10)
    primeras = {}
    for f in filas:
        primeras.setdefault(f["evento"], set()).add(f["primera_sesion"].isoformat())
    eventos = [dict(e, primeras_sesiones=sorted(primeras.get(e["id"], ()))) for e in EVENTOS]
    patrones = tabla_patrones(conteos, set(universo))
    caidas = caidas_tecnologicas(series, universo)
    universo_base = {h: _frac(sum(c["a_" + h] for c in conteos if c["patron"] == "base" and c["ticker"] in universo),
                              sum(c["n_" + h] for c in conteos if c["patron"] == "base" and c["ticker"] in universo))
                     for h, _ in HORIZONTES}
    resultados = resumen_resultados(reacciones, base_abs, base_10)

    documento = {
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "metodo": {"precio": "adj_close", "horizontes": {h: n for h, n in HORIZONTES}, "umbral": UMBRAL,
                   "criterio_umbral": "rendimiento al vencimiento >= umbral (no el máximo intermedio)",
                   "referencia": REFERENCIA, "aviso": "Estudio descriptivo con reglas simples; sin modelos. "
                   "Muestras pequeñas y ventanas solapadas: no permite inferencia estadística ni garantiza "
                   "resultados futuros."},
        "fuentes": {"universo": "lake/clean/prices", "candidatos": "lake/raw/estudio/yahoo",
                    "resultados": fuentes_res},
        "universo": universo, "sectores": SECTORES,
        "eventos": {"definicion": eventos, "resultados": redondear(filas), "por_sector": redondear(sectores),
                    "por_instrumento": redondear(instrumentos)},
        "caidas_tecnologia": {"episodios": redondear(caidas), "frecuencia_base_universo": universo_base,
                              "situacion_noviembre_2026": redondear(situacion_actual(series))},
        "patrones": {"condiciones": dict(CONDICIONES), "tabla": redondear(patrones)},
        "resultados_trimestrales": {"por_ticker": redondear(resultados), "publicaciones": len(reacciones),
                                    "detalle": redondear(sorted(reacciones, key=lambda r: (r["ticker"],
                                                                                         r["fecha_resultado"])))},
        "contexto_macro": {"spy_mm200": "ver patrones spy_bajo_mm200 / spy_sobre_mm200",
                           "fed": "No incluido: no hay calendario de la Fed en el lake y la tarea no añade fuentes."},
    }
    args.salida.mkdir(parents=True, exist_ok=True)
    (args.salida / "estudio_patrones.json").write_text(json.dumps(documento, ensure_ascii=False, indent=2) + "\n",
                                                      encoding="utf-8")
    escribir_csv(args.salida / "estudio_patrones_eventos.csv", redondear(filas))
    escribir_csv(args.salida / "estudio_patrones_eventos_sector.csv", redondear(sectores))
    escribir_csv(args.salida / "estudio_patrones_eventos_instrumento.csv", redondear(instrumentos))
    escribir_csv(args.salida / "estudio_patrones_caidas.csv", redondear(caidas))
    escribir_csv(args.salida / "estudio_patrones_reglas.csv", redondear(patrones))
    escribir_csv(args.salida / "estudio_patrones_resultados.csv", redondear(resultados))

    print("Eventos: {} filas; caídas tecnológicas: {} episodios; patrones: {} filas; resultados: {} "
          "publicaciones de {} tickers".format(len(filas), len(caidas), len(patrones), len(reacciones),
                                               len(resultados)))
    print("Escrito en {}".format(args.salida / "estudio_patrones.json"))


if __name__ == "__main__":
    main()
