"""Backtest semanal "point-in-time" de reglas simples de selección (sin modelos ni ML).

Pregunta (decisión D5): ¿la regla común de strategy.py es la mejor opción sencilla para acertar
el +10 % de la plataforma, o hay una regla simple que acierte más en años no usados para elegirla?

    # Docker (misma imagen que el ETL, Python 3.8, Delta con --packages):
    docker compose run --rm etl --master local[2] /workspace/scripts/backtest.py \
        --resultados /workspace/lake/raw/alphavantage/_fallidas/20261128T112456932971Z

Simulación (igual que resuelve la plataforma):
* Cada domingo D desde que los 13 valores tienen >= 61 sesiones: las señales se calculan SOLO con
  las sesiones <= D (la última sesión <= D de cada valor, normalmente el viernes). Todas las
  ventanas de Spark miran hacia atrás (lag, filas -19..0, máximo acumulado), así que una sesión
  posterior a D no puede cambiar la foto del domingo (lo comprueba un test).
* Para cada regla y horizonte se elige el Top 3 con el mismo orden que publish.build
  (puntuación descendente y, en empate, ticker).
* Resolución: rendimiento = precio de la última sesión <= D + 7/28/91 días frente al de la última
  sesión <= D; acierto si >= +10 %. Precio = adj_close (o close en toda la serie si al valor le
  falta adj_close, como el ETL). Solo cuentan los domingos cuyo vencimiento ya está en el lake.
* Validación: los parámetros se eligen SOLO con 2021-2024 (domingos cuyo vencimiento es
  <= 31/12/2024, para que ningún precio de 2025 entre en el ajuste) y se evalúan una vez en
  2025-2026 (fuera de muestra).

Datos: lake/clean/prices (tabla Delta, leída con format("delta")) y, para la regla de resultados,
las fechas de Alpha Vantage EARNINGS (SHA-256 verificado con el manifiesto).
Salidas: reports/backtest.json y reports/backtest_{resumen,rejilla,selecciones}.csv.
Compatible con Python 3.8.
"""
import argparse
import csv
import json
import math
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
for _ruta in (REPO, REPO / "scripts"):
    if str(_ruta) not in sys.path:
        sys.path.insert(0, str(_ruta))

from strategy import score_comun  # noqa: E402  (regla común R0, conservada en strategy.py)

# (horizonte, días naturales hasta el vencimiento, sesiones de la señal de strategy.py)
HORIZONTES = (("1W", 7, 5), ("1M", 28, 20), ("3M", 91, 60))
DIAS = {h: d for h, d, _ in HORIZONTES}
SESIONES = {h: s for h, _, s in HORIZONTES}
SENAL = {"1W": "return_5", "1M": "return_20", "3M": "return_60"}
UMBRAL = 0.10
TOP = 3
MIN_SESIONES = 61               # return_60 necesita 61 cierres (igual que el ETL)
VENTANA_ASOF = 10               # días naturales hacia atrás para buscar la última sesión (como la plataforma)
FIN_TRAIN = date(2024, 12, 31)  # el vencimiento de una semana de ajuste debe ser <= esta fecha
INICIO_TEST = date(2025, 1, 1)
INDICES_TECNOLOGIA = ("QQQ", "SMH")
PRIORIDAD = 10.0                # suma que pone por delante a los valores que cumplen una condición
Z_CLARO = 1.64                  # z unilateral del 95 % (diferencia frente a R0, ajustada por solape)
MEJORA_MINIMA = 0.05            # 5 puntos de tasa de acierto, dentro y fuera de muestra


# ---------------------------------------------------------------------------
# Reglas: misma firma que strategy.score(row, horizon); los parámetros van con nombre
# ---------------------------------------------------------------------------

def r0_comun(row, horizon):
    """R0: regla común actual (strategy.score)."""
    return score_comun(row, horizon)


def r1_rebote(row, horizon, umbral=0.10):
    """R1: a 1W, primero los valores que han caído >= umbral en 5 sesiones (los más caídos
    antes); el resto y los otros horizontes, como R0."""
    if horizon == "1W" and float(row["return_5"]) <= -umbral:
        return PRIORIDAD - float(row["return_5"])
    return r0_comun(row, horizon)


def r2_momentum(row, horizon):
    """R2: momentum puro, la señal de R0 sin la penalización por volatilidad."""
    return float(row[SENAL[horizon]])


def r3_volatilidad(row, horizon, k=1.0):
    """R3: premia la volatilidad. Señal + k * volatilidad diaria escalada al horizonte
    (volatility_20 * raíz de las sesiones de la señal). Para llegar a +10 % hace falta moverse."""
    return float(row[SENAL[horizon]]) + k * float(row["volatility_20"]) * math.sqrt(SESIONES[horizon])


def r4_regimen(row, horizon, umbral=0.20):
    """R4: si QQQ o SMH están >= umbral por debajo de su máximo, primero los más castigados del
    último mes (return_20 más negativo); si no, R0."""
    if float(row["tech_dd"]) <= -umbral:
        return -float(row["return_20"])
    return r0_comun(row, horizon)


def r5_resultados(row, horizon):
    """R5: a 1W y 1M, primero los valores que presentan resultados antes del vencimiento; el
    orden dentro de cada grupo, como R0. A 3M casi todos presentan: es R0."""
    if horizon in ("1W", "1M") and row.get("resultados_" + horizon):
        return PRIORIDAD + r0_comun(row, horizon)
    return r0_comun(row, horizon)


def r6_rebote_volatilidad(row, horizon, umbral=0.10, k=1.0):
    """R6 (combinación de R1 y R3): a 1W, primero el rebote; el resto y los otros horizontes,
    con la señal que premia la volatilidad."""
    if horizon == "1W" and float(row["return_5"]) <= -umbral:
        return PRIORIDAD - float(row["return_5"])
    return r3_volatilidad(row, horizon, k)


def base_volatiles(row, horizon):
    """Referencia: los 3 más volátiles (volatility_20), sin mirar la dirección."""
    return float(row["volatility_20"])


# Rejilla pequeña alrededor de los valores del estudio de patrones (docs/estudio_patrones.md):
# umbrales de caída de 5/10/15 % (el estudio usó 10 %), régimen de -10/-15/-20 % (el estudio
# midió -10 y -20) y 3 pesos de volatilidad (de "algo" a "domina la señal").
REJILLA_R1 = [{"umbral": u} for u in (0.05, 0.10, 0.15)]
REJILLA_R3 = [{"k": k} for k in (0.5, 1.0, 2.0)]
REJILLA_R4 = [{"umbral": u} for u in (0.10, 0.15, 0.20)]
REGLAS = (
    # (id, nombre, función, rejilla, es_referencia)
    ("R0", "Regla común (strategy.py)", r0_comun, [{}], False),
    ("R1", "Rebote 1W (caída en 5 sesiones)", r1_rebote, REJILLA_R1, False),
    ("R2", "Momentum puro", r2_momentum, [{}], False),
    ("R3", "Premiar la volatilidad", r3_volatilidad, REJILLA_R3, False),
    ("R4", "Régimen: caída de QQQ/SMH -> más castigados", r4_regimen, REJILLA_R4, False),
    ("R5", "Semana/mes de resultados primero", r5_resultados, [{}], False),
    ("R6", "Rebote 1W + volatilidad", r6_rebote_volatilidad,
     [{"umbral": a["umbral"], "k": b["k"]} for a in REJILLA_R1 for b in REJILLA_R3], False),
    ("VOL3", "Referencia: los 3 más volátiles", base_volatiles, [{}], True),
)


# ---------------------------------------------------------------------------
# Lógica del backtest (Python puro, sobre la tabla pequeña que calcula Spark)
# ---------------------------------------------------------------------------

def domingos(desde, hasta):
    """Domingos d con desde <= d <= hasta."""
    d = desde + timedelta(days=(6 - desde.weekday()) % 7)
    salida = []
    while d <= hasta:
        salida.append(d)
        d += timedelta(days=7)
    return salida


def top(filas, horizon, regla, params=None):
    """Top 3 con el mismo orden que publish.build: puntuación descendente y, en empate, ticker."""
    params = params or {}
    puntuadas = sorted(((regla(f, horizon, **params), f["ticker"], f) for f in filas),
                       key=lambda x: (-x[0], x[1]))
    return [f for _, _, f in puntuadas[:TOP]]


def periodo(domingo, horizon):
    """'train' si el vencimiento es <= FIN_TRAIN; 'test' si el domingo es >= INICIO_TEST; None
    en la franja intermedia (domingos de finales de 2024 que vencen en 2025: se descartan)."""
    if domingo + timedelta(days=DIAS[horizon]) <= FIN_TRAIN:
        return "train"
    if domingo >= INICIO_TEST:
        return "test"
    return None


def semanas_validas(semanas, horizon, universo):
    """Domingos en los que todos los valores tienen foto y rendimiento resuelto en el horizonte."""
    clave = "ret_" + horizon
    return {d: fs for d, fs in semanas.items()
            if len(fs) == len(universo) and all(f.get(clave) is not None for f in fs)}


def simular(semanas, horizon, regla, params=None):
    """Una fila por (domingo, puesto) con el valor elegido, su rendimiento y si acierta."""
    clave = "ret_" + horizon
    salida = []
    for d in sorted(semanas):
        for rank, f in enumerate(top(semanas[d], horizon, regla, params), 1):
            salida.append({"domingo": d, "rank": rank, "ticker": f["ticker"], "rendimiento": f[clave],
                           "acierto": f[clave] >= UMBRAL})
    return salida


def wilson(aciertos, n, z=1.96):
    """Intervalo de confianza de Wilson (95 %) para una proporción binomial."""
    if n <= 0:
        return None, None
    p = aciertos / n
    centro = (p + z * z / (2 * n)) / (1 + z * z / n)
    margen = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / (1 + z * z / n)
    return max(0.0, centro - margen), min(1.0, centro + margen)


def solape(horizon):
    """Semanas que comparte cada selección con la siguiente: 1, 4 y 13. Con 1M y 3M las
    selecciones de domingos consecutivos se solapan y no son independientes."""
    return max(1, DIAS[horizon] // 7)


def base_azar(semanas, horizon):
    """Tasa de acierto esperada eligiendo al azar: media por semana del % de valores con +10 %."""
    clave = "ret_" + horizon
    tasas = [sum(f[clave] >= UMBRAL for f in fs) / len(fs) for fs in semanas.values()]
    return sum(tasas) / len(tasas) if tasas else None


def aciertos_por_semana(selecciones):
    por = {}
    for s in selecciones:
        por[s["domingo"]] = por.get(s["domingo"], 0) + int(s["acierto"])
    return por


def comparar(sel_a, sel_b, horizon):
    """Diferencia media de tasa por semana (a - b) y z con n efectivo = semanas / solape."""
    a, b = aciertos_por_semana(sel_a), aciertos_por_semana(sel_b)
    comunes = sorted(set(a) & set(b))
    if len(comunes) < 2:
        return None, None
    dif = [(a[d] - b[d]) / TOP for d in comunes]
    media = sum(dif) / len(dif)
    var = sum((x - media) ** 2 for x in dif) / (len(dif) - 1)
    n_ef = len(dif) / solape(horizon)
    if var == 0:
        return media, None
    return media, media / math.sqrt(var / n_ef)


def metricas(selecciones, horizon):
    n = len(selecciones)
    aciertos = sum(s["acierto"] for s in selecciones)
    semanas = sorted({s["domingo"] for s in selecciones})
    lo, hi = wilson(aciertos, n)
    n_ef = max(1, int(round(n / solape(horizon))))
    lo_aj, hi_aj = wilson(aciertos * n_ef / n, n_ef) if n else (None, None)
    peores = {}
    for s in selecciones:
        peores[s["domingo"]] = min(peores.get(s["domingo"], s["rendimiento"]), s["rendimiento"])
    return {
        "semanas": len(semanas), "selecciones": n, "aciertos": aciertos,
        "tasa": aciertos / n if n else None, "ic95_inf": lo, "ic95_sup": hi,
        "ic95_solape_inf": lo_aj, "ic95_solape_sup": hi_aj,
        "rendimiento_medio": sum(s["rendimiento"] for s in selecciones) / n if n else None,
        "peor_medio": sum(peores.values()) / len(peores) if peores else None,
        "desde": semanas[0].isoformat() if semanas else None,
        "hasta": semanas[-1].isoformat() if semanas else None,
    }


def ajustar(semanas_train, horizon, regla, rejilla):
    """Elige los parámetros con la tasa de acierto de train (desempate: rendimiento medio y,
    después, el orden de la rejilla). Nunca mira el periodo de test."""
    mejor = None
    for i, params in enumerate(rejilla):
        m = metricas(simular(semanas_train, horizon, regla, params), horizon)
        clave = (m["tasa"] or 0.0, m["rendimiento_medio"] or 0.0, -i)
        if mejor is None or clave > mejor[0]:
            mejor = (clave, params)
    return mejor[1]


def particionar(semanas, horizon):
    train, test = {}, {}
    for d, fs in semanas.items():
        p = periodo(d, horizon)
        if p == "train":
            train[d] = fs
        elif p == "test":
            test[d] = fs
    return train, test


def evaluar(semanas, universo, reglas=REGLAS):
    """Ajusta en train, evalúa en train y test. Devuelve (resumen, rejilla, selecciones, elegidos)."""
    resumen, rejilla_filas, selecciones, elegidos = [], [], [], {}
    for horizon, _, _ in HORIZONTES:
        validas = semanas_validas(semanas, horizon, universo)
        train, test = particionar(validas, horizon)
        sel_r0 = {}
        for rid, nombre, regla, rejilla, referencia in reglas:
            for params in rejilla:  # la rejilla completa se guarda para transparencia
                for nombre_p, sem in (("train", train), ("test", test)):
                    m = metricas(simular(sem, horizon, regla, params), horizon)
                    rejilla_filas.append(dict({"regla": rid, "horizonte": horizon, "periodo": nombre_p,
                                               "parametros": json.dumps(params, sort_keys=True)}, **m))
            params = ajustar(train, horizon, regla, rejilla)
            elegidos[(rid, horizon)] = params
            for nombre_p, sem in (("train", train), ("test", test)):
                sel = simular(sem, horizon, regla, params)
                if rid == "R0":
                    sel_r0[nombre_p] = sel
                dif, z = comparar(sel, sel_r0[nombre_p], horizon) if rid != "R0" else (0.0, None)
                azar = base_azar(sem, horizon)
                m = metricas(sel, horizon)
                resumen.append(dict({"regla": rid, "nombre": nombre, "referencia": referencia,
                                     "horizonte": horizon, "periodo": nombre_p,
                                     "parametros": json.dumps(params, sort_keys=True),
                                     "base_azar": azar,
                                     "vs_azar": None if m["tasa"] is None else m["tasa"] - azar,
                                     "vs_r0": dif, "z_vs_r0": z}, **m))
                selecciones.extend(dict(s, regla=rid, horizonte=horizon, periodo=nombre_p) for s in sel)
        resumen.append({"regla": "AZAR", "nombre": "Referencia: elegir al azar", "referencia": True,
                        "horizonte": horizon, "periodo": "train", "base_azar": base_azar(train, horizon),
                        "tasa": base_azar(train, horizon), "semanas": len(train)})
        resumen.append({"regla": "AZAR", "nombre": "Referencia: elegir al azar", "referencia": True,
                        "horizonte": horizon, "periodo": "test", "base_azar": base_azar(test, horizon),
                        "tasa": base_azar(test, horizon), "semanas": len(test)})
    return resumen, rejilla_filas, selecciones, elegidos


def robustez(rejilla, selecciones, regla, horizon):
    """Para la defensa: cuántas variantes de la rejilla de ``regla`` superan a R0 en train y en
    test a la vez, y en cuántos años naturales la regla elegida supera a R0."""
    tasa = {(f["regla"], f["periodo"], f["parametros"]): f["tasa"] for f in rejilla if f["horizonte"] == horizon}
    r0 = {p: tasa[("R0", p, "{}")] for p in ("train", "test")}
    variantes = sorted({p for (r, _, p) in tasa if r == regla})
    mejoran = [p for p in variantes if all((tasa[(regla, per, p)] or 0) > r0[per] for per in ("train", "test"))]
    por_anio = {}
    for s in selecciones:
        if s["horizonte"] == horizon and s["regla"] in (regla, "R0"):
            c = por_anio.setdefault(s["domingo"].year, {regla: [0, 0], "R0": [0, 0]})[s["regla"]]
            c[0] += int(s["acierto"])
            c[1] += 1
    anios = {a: {k: v[0] / v[1] for k, v in c.items() if v[1]} for a, c in sorted(por_anio.items())}
    return {"variantes": len(variantes), "variantes_mejoran_en_train_y_test": len(mejoran),
            "anios": len(anios), "anios_mejora": sum(1 for c in anios.values() if c.get(regla, 0) > c.get("R0", 0)),
            "tasa_por_anio": {str(a): c for a, c in anios.items()}}


def recomendar(resumen, rejilla=None, selecciones=None):
    """Por horizonte: la mejor regla en TRAIN (sin referencias) se adopta solo si mejora a R0 en
    >= 5 puntos en train Y en test, y en test z >= 1,64 (ajustado por solape). Si no, R0.
    Con la rejilla y las selecciones se añade un resumen de robustez (no cambia la decisión)."""
    fila = {(r["regla"], r["horizonte"], r["periodo"]): r for r in resumen}
    salida = {}
    for horizon, _, _ in HORIZONTES:
        candidatas = [r for r in resumen if r["horizonte"] == horizon and r["periodo"] == "train"
                      and not r["referencia"] and r["regla"] != "R0"]
        mejor = max(candidatas, key=lambda r: (r["tasa"], r["rendimiento_medio"]))
        r0_tr, r0_te = fila[("R0", horizon, "train")], fila[("R0", horizon, "test")]
        te = fila[(mejor["regla"], horizon, "test")]
        mejora_tr = mejor["tasa"] - r0_tr["tasa"]
        mejora_te = te["tasa"] - r0_te["tasa"]
        claro = (mejora_tr >= MEJORA_MINIMA and mejora_te >= MEJORA_MINIMA
                 and te["z_vs_r0"] is not None and te["z_vs_r0"] >= Z_CLARO)
        salida[horizon] = {"mejor_en_train": mejor["regla"], "parametros": mejor["parametros"],
                           "mejora_train": mejora_tr, "mejora_test": mejora_te, "z_test": te["z_vs_r0"],
                           "adoptar": claro, "regla_recomendada": mejor["regla"] if claro else "R0"}
        if rejilla is not None and selecciones is not None:
            salida[horizon]["robustez"] = robustez(rejilla, selecciones, mejor["regla"], horizon)
    return salida


def anotar_contexto(semanas, resultados=None):
    """Añade a cada fila tech_dd (mínimo drawdown de QQQ/SMH ese domingo) y si el valor presenta
    resultados entre el lunes siguiente y el vencimiento de 1W y 1M (resultados_1W/1M)."""
    resultados = resultados or {}
    for d, fs in semanas.items():
        dds = [f["dd_max"] for f in fs if f["ticker"] in INDICES_TECNOLOGIA and f.get("dd_max") is not None]
        tech = min(dds) if dds else 0.0
        for f in fs:
            f["tech_dd"] = tech
            fechas = resultados.get(f["ticker"], ())
            for horizon in ("1W", "1M", "3M"):
                fin = d + timedelta(days=DIAS[horizon])
                f["resultados_" + horizon] = any(d < x <= fin for x in fechas)
    return semanas


# ---------------------------------------------------------------------------
# Spark: precios, señales diarias, foto de cada domingo y resolución
# ---------------------------------------------------------------------------

def precios_universo(spark, ruta, universo):
    """clean/prices (Delta) del universo con el precio de la plataforma: adj_close o, si a un
    valor le falta alguna vez, close en toda su serie (misma regla que etl_spark.calcular_features)."""
    from pyspark.sql import Window, functions as F
    df = spark.read.format("delta").load(str(ruta)).filter(F.col("ticker").isin(list(universo)))
    por = Window.partitionBy("ticker")
    df = df.withColumn("_nulos", F.sum(F.col("adj_close").isNull().cast("int")).over(por))
    return df.select("ticker", "date", F.when(F.col("_nulos") == 0, F.col("adj_close"))
                     .otherwise(F.col("close")).alias("precio"))


def senales_diarias(precios):
    """Una fila por (ticker, sesión) con señales que SOLO usan esa sesión y las anteriores."""
    from pyspark.sql import Window, functions as F
    w = Window.partitionBy("ticker").orderBy("date")
    p = F.col("precio")
    s = (precios.withColumn("sesiones", F.row_number().over(w))
         .withColumn("ret_1d", p / F.lag(p, 1).over(w) - 1))
    for n in (5, 20, 60):
        s = s.withColumn("return_{}".format(n), p / F.lag(p, n).over(w) - 1)
    return (s.withColumn("volatility_20", F.stddev_pop("ret_1d").over(w.rowsBetween(-19, 0)))
            .withColumn("dd_max", p / F.max(p).over(w.rowsBetween(Window.unboundedPreceding, 0)) - 1))


def ultima_sesion(spark, tabla, fechas, columna):
    """As-of join: para cada fecha de corte y ticker, la última fila con date <= fecha (y a menos
    de VENTANA_ASOF días). ``fechas`` es una lista de tuplas cuyo primer campo es la fecha."""
    from pyspark.sql import Window, functions as F
    cortes = spark.createDataFrame([(f,) for f in sorted(set(fechas))], "{} date".format(columna))
    cruce = tabla.join(F.broadcast(cortes), (F.col("date") <= F.col(columna))
                       & (F.col("date") > F.date_sub(F.col(columna), VENTANA_ASOF)))
    orden = Window.partitionBy(columna, "ticker").orderBy(F.col("date").desc())
    return cruce.withColumn("_r", F.row_number().over(orden)).filter("_r = 1").drop("_r")


def construir_semanas(spark, precios, universo, cortes=None):
    """Devuelve (semanas, ultima_comun): semanas[domingo] = lista de filas (dict) por ticker con la
    foto del domingo y el rendimiento resuelto ret_1W/1M/3M (None si aún no ha vencido)."""
    from pyspark.sql import functions as F
    s = senales_diarias(precios).cache()
    ultimas = {r.ticker: r.u for r in s.groupBy("ticker").agg(F.max("date").alias("u")).collect()}
    primeras = {r.ticker: r.p for r in s.filter(F.col("sesiones") >= MIN_SESIONES)
                .groupBy("ticker").agg(F.min("date").alias("p")).collect()}
    faltan = sorted(set(universo) - set(primeras))
    if faltan:
        raise SystemExit("Sin historia suficiente para: " + ", ".join(faltan))
    ultima_comun = min(ultimas[t] for t in universo)
    if cortes is None:
        cortes = domingos(max(primeras[t] for t in universo), ultima_comun)
    columnas = ["ticker", "date", "precio", "sesiones", "ret_1d", "return_5", "return_20", "return_60",
                "volatility_20", "dd_max"]
    fotos = ultima_sesion(spark, s.select(*columnas), cortes, "corte").collect()
    objetivos = [c + timedelta(days=DIAS[h]) for c in cortes for h, _, _ in HORIZONTES]
    salidas = {(r.corte, r.ticker): (r.date, r.precio)
               for r in ultima_sesion(spark, s.select("ticker", "date", "precio"), objetivos, "corte").collect()}
    s.unpersist()
    semanas = {}
    for r in fotos:
        if r.sesiones < MIN_SESIONES or r.return_60 is None:
            continue
        fila = {k: r[k] for k in columnas}
        fila["fecha_sesion"] = fila.pop("date")
        for horizon, dias, _ in HORIZONTES:
            objetivo = r.corte + timedelta(days=dias)
            salida = salidas.get((objetivo, r.ticker))
            resuelto = objetivo <= ultima_comun and salida is not None and salida[0] > r.date
            fila["ret_" + horizon] = salida[1] / r.precio - 1 if resuelto else None
        semanas.setdefault(r.corte, []).append(fila)
    return semanas, ultima_comun


# ---------------------------------------------------------------------------
# Resultados trimestrales, comprobación y salida
# ---------------------------------------------------------------------------

def cargar_resultados(carpetas):
    """{ticker: [fechas]} desde Alpha Vantage EARNINGS (SHA-256 verificado por estudio_patrones)."""
    from estudio_patrones import fechas_resultados
    filas, fuentes = fechas_resultados(carpetas)
    salida = {}
    for ticker, fecha, _ in filas:
        salida.setdefault(ticker, set()).add(date.fromisoformat(fecha))
    return {t: sorted(v) for t, v in salida.items()}, fuentes


def comparar_features(fila_por_ticker, ruta_csv):
    """Diferencia máxima entre las señales recalculadas aquí y lake/curated/features.csv."""
    if not Path(ruta_csv).is_file():
        return None
    with open(str(ruta_csv), encoding="utf-8", newline="") as fh:
        oficiales = {r["ticker"]: r for r in csv.DictReader(fh)}
    dif = 0.0
    for t, f in fila_por_ticker.items():
        for c in ("return_5", "return_20", "return_60", "volatility_20"):
            if t in oficiales:
                dif = max(dif, abs(float(oficiales[t][c]) - float(f[c])))
    return {"snapshot_csv": sorted({r["snapshot_date"] for r in oficiales.values()}),
            "tickers_comparados": len(set(oficiales) & set(fila_por_ticker)), "max_diferencia_absoluta": dif}


def _valor(v):
    if isinstance(v, float):
        return round(v, 6)
    if isinstance(v, date):
        return v.isoformat()
    return v


def escribir_csv(path, filas, campos):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(str(path), "w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=campos, extrasaction="ignore", lineterminator="\n")
        w.writeheader()
        for f in filas:
            w.writerow({k: _valor(f.get(k)) for k in campos})


def top3_actual(filas, elegidos, reglas=REGLAS):
    """Top 3 de cada regla (con sus parámetros de train) sobre la foto más reciente."""
    salida = {}
    for rid, _, regla, _, _ in reglas:
        salida[rid] = {h: [f["ticker"] for f in top(filas, h, regla, elegidos[(rid, h)])]
                       for h, _, _ in HORIZONTES}
    return salida


CAMPOS_RESUMEN = ["regla", "nombre", "horizonte", "periodo", "parametros", "semanas", "selecciones", "aciertos",
                  "tasa", "ic95_inf", "ic95_sup", "ic95_solape_inf", "ic95_solape_sup", "base_azar", "vs_azar",
                  "vs_r0", "z_vs_r0", "rendimiento_medio", "peor_medio", "desde", "hasta"]
CAMPOS_REJILLA = ["regla", "horizonte", "periodo", "parametros", "semanas", "selecciones", "aciertos", "tasa",
                  "rendimiento_medio", "peor_medio"]
CAMPOS_SELECCIONES = ["regla", "horizonte", "periodo", "domingo", "rank", "ticker", "rendimiento", "acierto"]


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--clean", type=Path, default=REPO / "lake/clean/prices")
    parser.add_argument("--config", type=Path, default=REPO / "config.toml")
    parser.add_argument("--features", type=Path, default=REPO / "lake/curated/features.csv")
    parser.add_argument("--resultados", type=Path, action="append", default=None,
                        help="Carpeta raw de Alpha Vantage EARNINGS con su manifiesto (repetible).")
    parser.add_argument("--salida", type=Path, default=REPO / "reports")
    args = parser.parse_args(argv)

    import etl_spark
    universo = etl_spark.leer_universo(args.config)
    if not (Path(args.clean) / "_delta_log").exists():
        raise SystemExit("{} no es una tabla Delta: ejecuta antes el ETL.".format(args.clean))
    spark = etl_spark.crear_sesion(nombre="LaSalle-backtest")
    spark.sparkContext.setLogLevel("ERROR")
    precios = precios_universo(spark, args.clean, universo).cache()
    duplicados = precios.groupBy("ticker", "date").count().filter("count > 1").count()
    if duplicados:
        raise SystemExit("clean/prices tiene {} (ticker, date) repetidos.".format(duplicados))
    semanas, ultima_comun = construir_semanas(spark, precios, universo)
    foto, _ = construir_semanas(spark, precios, universo, cortes=[ultima_comun])
    spark.stop()

    resultados, fuentes = cargar_resultados(args.resultados or [])
    anotar_contexto(semanas, resultados)
    anotar_contexto(foto, resultados)
    resumen, rejilla, selecciones, elegidos = evaluar(semanas, universo)
    recomendacion = recomendar(resumen, rejilla, selecciones)
    filas_foto = foto[ultima_comun]
    actual = top3_actual(filas_foto, elegidos)
    import strategy_candidata  # regla propuesta (no se publica): mismo Top 3 que publish.build
    actual["CANDIDATA"] = {h: [f["ticker"] for f in top(filas_foto, h, strategy_candidata.score)]
                           for h, _, _ in HORIZONTES}

    args.salida.mkdir(parents=True, exist_ok=True)
    escribir_csv(args.salida / "backtest_resumen.csv", resumen, CAMPOS_RESUMEN)
    escribir_csv(args.salida / "backtest_rejilla.csv", rejilla, CAMPOS_REJILLA)
    escribir_csv(args.salida / "backtest_selecciones.csv", selecciones, CAMPOS_SELECCIONES)
    informe = {
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "metodo": {
            "universo": universo, "precio": "adj_close (close si al valor le falta adj_close)",
            "fuente_precios": "lake/clean/prices (Delta)", "ultima_sesion_comun": ultima_comun.isoformat(),
            "corte": "domingo; señales con la última sesión <= domingo (ventanas de Spark solo hacia atrás)",
            "resolucion": "última sesión <= domingo + 7/28/91 días frente a la última <= domingo; acierto >= +10 %",
            "train": "domingos con vencimiento <= {}".format(FIN_TRAIN.isoformat()),
            "test": "domingos >= {} ya vencidos".format(INICIO_TEST.isoformat()),
            "criterio_cambio": "mejora >= {:.0f} puntos frente a R0 en train y en test, y z >= {} en test "
                               "(n efectivo = semanas / solape)".format(MEJORA_MINIMA * 100, Z_CLARO),
            "rejillas": {rid: rej for rid, _, _, rej, _ in REGLAS},
            "resultados_trimestrales": {"tickers": sorted(resultados), "fuentes": fuentes},
        },
        "parametros_elegidos_en_train": {"{}|{}".format(r, h): p for (r, h), p in elegidos.items()},
        "resumen": [{k: _valor(v) for k, v in r.items()} for r in resumen],
        "recomendacion": {h: {k: _valor(v) for k, v in r.items()} for h, r in recomendacion.items()},
        "top3_actual": {"fecha": ultima_comun.isoformat(), "por_regla": actual,
                        "contexto": {f["ticker"]: {k: _valor(f[k]) for k in
                                                   ("fecha_sesion", "return_5", "return_20", "return_60",
                                                    "volatility_20", "dd_max", "tech_dd")}
                                     for f in filas_foto}},
        "comprobacion_features_csv": comparar_features({f["ticker"]: f for f in filas_foto}, args.features),
        "advertencias": [
            "Muestra pequeña: unas 190 semanas de ajuste y 95 de prueba (menos a 3M).",
            "A 1M y 3M las selecciones de domingos consecutivos se solapan (4 y 13 semanas): no son "
            "independientes; el IC 'solape' usa n efectivo = selecciones / solape.",
            "Los 3 valores de una misma semana están correlacionados (mismo mercado).",
            "adj_close se recalcula retroactivamente con cada dividendo: pequeño sesgo respecto a lo que "
            "se veía ese día.",
            "Sesgo de supervivencia: el universo se ha elegido hoy, sabiendo qué valores se han movido.",
            "Las fechas de resultados son las reales (reportedDate): se suponen conocidas de antemano "
            "por el calendario; ITX.MC no tiene datos en Alpha Vantage y RHM.DE no se descargó.",
            "Comparaciones múltiples: se prueban 7 reglas y varias rejillas; por eso se decide fuera de muestra.",
        ],
    }
    from common import save_json
    save_json(args.salida / "backtest.json", informe)
    for h, r in recomendacion.items():
        rb = r["robustez"]
        print("{}: mejor en train {} {} (mejora train {:+.1%}, test {:+.1%}, z {}; variantes que mejoran "
              "{}/{}; años {}/{}) -> criterio estricto: {}".format(
                  h, r["mejor_en_train"], r["parametros"], r["mejora_train"], r["mejora_test"],
                  "n/d" if r["z_test"] is None else "{:.2f}".format(r["z_test"]),
                  rb["variantes_mejoran_en_train_y_test"], rb["variantes"], rb["anios_mejora"], rb["anios"],
                  r["regla_recomendada"]))
    print("Semanas: {}; última sesión común {}; escrito en {}".format(
        len(semanas), ultima_comun.isoformat(), args.salida / "backtest.json"))


if __name__ == "__main__":
    main()
