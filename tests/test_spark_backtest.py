"""Tests del backtest (scripts/backtest.py) con datos sintéticos de resultado conocido, sin red.

Los tests de lógica son Python puro; los marcados ``spark`` comprueban la foto de cada domingo
(sin mirar al futuro) y la resolución con una SparkSession local (no escriben a disco).
"""
import datetime as dt
import importlib.util
import math
from pathlib import Path

import pytest

RUTA = Path(__file__).resolve().parents[1] / "scripts" / "backtest.py"


@pytest.fixture(scope="module")
def bt():
    spec = importlib.util.spec_from_file_location("backtest", str(RUTA))
    modulo = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(modulo)
    return modulo


def fila(ticker, **kw):
    base = {"ticker": ticker, "return_5": 0.0, "return_20": 0.0, "return_60": 0.0, "volatility_20": 0.02,
            "tech_dd": 0.0, "dd_max": 0.0, "resultados_1W": False, "resultados_1M": False,
            "ret_1W": 0.0, "ret_1M": 0.0, "ret_3M": 0.0}
    base.update(kw)
    return base


def unir(*semanas):
    salida = {}
    for s in semanas:
        salida.update(s)
    return salida


# ---------------------------------------------------------------------------
# Lógica pura
# ---------------------------------------------------------------------------

def test_top_mismo_orden_que_publish(bt):
    from publish import build
    filas = [fila("AAA", return_5=0.05), fila("BBB", return_5=0.05), fila("CCC", return_5=0.01),
             fila("DDD", return_5=-0.02)]
    for f, d in zip(filas, ("2026-11-20",) * 4):
        f["snapshot_date"] = d
    elegidos = [f["ticker"] for f in bt.top(filas, "1W", bt.r0_comun)]
    assert elegidos == ["AAA", "BBB", "CCC"]  # empate AAA/BBB -> orden por ticker
    payload, _ = build("x", [f["ticker"] for f in filas], [dict(f) for f in filas])
    assert [p["ticker"] for p in payload["predictions"] if p["horizon"] == "1W"] == elegidos


def test_periodo_purga_entre_train_y_test(bt):
    assert bt.periodo(dt.date(2024, 12, 22), "1W") == "train"   # vence el 29/12/2024
    assert bt.periodo(dt.date(2024, 12, 29), "1W") is None      # vence en 2025: fuera de los dos
    assert bt.periodo(dt.date(2024, 10, 6), "3M") is None       # vence el 05/01/2025
    assert bt.periodo(dt.date(2024, 9, 29), "3M") == "train"    # vence el 29/12/2024
    assert bt.periodo(dt.date(2025, 1, 5), "3M") == "test"


def test_domingos_y_wilson(bt):
    assert bt.domingos(dt.date(2026, 11, 2), dt.date(2026, 11, 22)) == [
        dt.date(2026, 11, 8), dt.date(2026, 11, 15), dt.date(2026, 11, 22)]
    lo, hi = bt.wilson(5, 10)
    assert lo == pytest.approx(0.2366, abs=1e-3) and hi == pytest.approx(0.7634, abs=1e-3)
    assert bt.wilson(0, 10)[0] == 0.0
    assert bt.solape("1W") == 1 and bt.solape("1M") == 4 and bt.solape("3M") == 13


def test_simular_y_metricas_resultado_conocido(bt):
    d1, d2 = dt.date(2026, 1, 4), dt.date(2026, 1, 11)
    semanas = {
        d1: [fila("A", return_5=0.3, ret_1W=0.10), fila("B", return_5=0.2, ret_1W=0.0999),
             fila("C", return_5=0.1, ret_1W=-0.05), fila("D", return_5=0.0, ret_1W=0.5)],
        d2: [fila("A", return_5=0.0, ret_1W=0.20), fila("B", return_5=0.1, ret_1W=0.15),
             fila("C", return_5=0.2, ret_1W=0.12), fila("D", return_5=0.3, ret_1W=-0.20)],
    }
    sel = bt.simular(semanas, "1W", bt.r2_momentum)
    assert [s["ticker"] for s in sel] == ["A", "B", "C", "D", "C", "B"]
    assert [s["acierto"] for s in sel] == [True, False, False, False, True, True]  # 9,99 % no llega
    m = bt.metricas(sel, "1W")
    assert (m["semanas"], m["selecciones"], m["aciertos"]) == (2, 6, 3)
    assert m["tasa"] == pytest.approx(0.5)
    assert m["peor_medio"] == pytest.approx((-0.05 + -0.20) / 2)
    # Al azar: 2 de 4 la primera semana (A y D) y 3 de 4 la segunda.
    assert bt.base_azar(semanas, "1W") == pytest.approx((0.5 + 0.75) / 2)


def test_ajuste_solo_con_train(bt):
    """En train acierta el umbral 0,05 (entra X, que rebota) y en test el 0,15 (entra W): se
    elige el de train y la elección no cambia aunque se altere todo el periodo de test."""
    def semana(ret_x, ret_w):
        # X ha caído un 12 % e Y un 6 %; Z y W no han caído y tienen más momentum.
        # umbral 0,05 -> X, Y, Z (rebote primero); umbral 0,15 -> Z, W, Y (como R0).
        return [fila("X", return_5=-0.12, ret_1W=ret_x), fila("Y", return_5=-0.06, ret_1W=0.0),
                fila("Z", return_5=0.05, ret_1W=0.0), fila("W", return_5=0.04, ret_1W=ret_w)]
    train = {dt.date(2023, 1, 1) + dt.timedelta(days=7 * i): semana(0.2, 0.0) for i in range(4)}
    test = {dt.date(2025, 1, 5) + dt.timedelta(days=7 * i): semana(0.0, 0.3) for i in range(4)}
    rejilla = [{"umbral": 0.05}, {"umbral": 0.15}]
    assert [s["ticker"] for s in bt.simular(train, "1W", bt.r1_rebote, {"umbral": 0.05})][:3] == ["X", "Y", "Z"]
    assert [s["ticker"] for s in bt.simular(train, "1W", bt.r1_rebote, {"umbral": 0.15})][:3] == ["Z", "W", "Y"]
    assert bt.ajustar(train, "1W", bt.r1_rebote, rejilla) == {"umbral": 0.05}
    assert bt.ajustar(test, "1W", bt.r1_rebote, rejilla) == {"umbral": 0.15}
    universo = ["X", "Y", "Z", "W"]
    reglas = [("R0", "comun", bt.r0_comun, [{}], False), ("R1", "rebote", bt.r1_rebote, rejilla, False)]
    resumen, _, _, elegidos = bt.evaluar(unir(train, test), universo, reglas)
    assert elegidos[("R1", "1W")] == {"umbral": 0.05}
    por = {(r["regla"], r["periodo"]): r for r in resumen if r["horizonte"] == "1W"}
    assert por[("R1", "train")]["tasa"] == pytest.approx(1 / 3) and por[("R1", "test")]["tasa"] == 0.0
    assert por[("R0", "test")]["tasa"] == pytest.approx(1 / 3)
    assert por[("R1", "test")]["vs_r0"] == pytest.approx(-1 / 3)
    test_alterado = {d: semana(0.9, 0.9) for d in test}
    _, _, _, elegidos2 = bt.evaluar(unir(train, test_alterado), universo, reglas)
    assert elegidos2[("R1", "1W")] == {"umbral": 0.05}


def test_contexto_resultados_y_regimen(bt):
    domingo = dt.date(2026, 11, 1)
    semanas = {domingo: [fila("QQQ", dd_max=-0.12), fila("SMH", dd_max=-0.25), fila("NVDA")]}
    resultados = {"NVDA": [domingo, dt.date(2026, 11, 2)]}
    bt.anotar_contexto(semanas, resultados)
    filas = {f["ticker"]: f for f in semanas[domingo]}
    assert filas["NVDA"]["tech_dd"] == pytest.approx(-0.25)
    assert filas["NVDA"]["resultados_1W"] is True     # lunes siguiente: dentro de la semana
    assert filas["QQQ"]["resultados_1W"] is False
    solo_domingo = {domingo: [fila("NVDA")]}
    bt.anotar_contexto(solo_domingo, {"NVDA": [domingo, dt.date(2026, 11, 9)]})
    assert solo_domingo[domingo][0]["resultados_1W"] is False  # el propio domingo ya es pasado; el 9 queda fuera
    assert solo_domingo[domingo][0]["resultados_1M"] is True


def test_reglas_y_candidata(bt):
    import strategy_candidata
    caido = fila("A", return_5=-0.15, volatility_20=0.01)
    volatil = fila("B", return_5=0.01, volatility_20=0.08)
    tranquilo = fila("C", return_5=0.03, volatility_20=0.01)
    assert bt.r1_rebote(caido, "1W") > bt.r1_rebote(tranquilo, "1W")
    assert bt.r3_volatilidad(volatil, "1W", k=2.0) > bt.r3_volatilidad(tranquilo, "1W", k=2.0)
    assert bt.r0_comun(volatil, "1W") < bt.r0_comun(tranquilo, "1W")
    assert bt.r4_regimen(fila("A", return_20=-0.3, tech_dd=-0.25), "1M") == pytest.approx(0.3)
    for f in (caido, volatil, tranquilo):
        assert strategy_candidata.score(f, "1W") == pytest.approx(bt.r6_rebote_volatilidad(f, "1W", 0.10, 2.0))
        for h in ("1M", "3M"):
            assert strategy_candidata.score(f, h) == pytest.approx(bt.r0_comun(f, h))
    assert math.isfinite(strategy_candidata.score(volatil, "1W"))


# ---------------------------------------------------------------------------
# Spark: foto del domingo y resolución
# ---------------------------------------------------------------------------

def sesiones(inicio, n):
    dias, d = [], inicio
    while len(dias) < n:
        if d.weekday() < 5:
            dias.append(d)
        d += dt.timedelta(days=1)
    return dias


def precios_df(spark, datos):
    return spark.createDataFrame(datos, "ticker string, date date, precio double")


@pytest.mark.spark
def test_foto_del_domingo_y_resolucion(bt, spark):
    dias = sesiones(dt.date(2026, 1, 1), 130)
    precio = {d: 100.0 * (1.01 ** i) for i, d in enumerate(dias)}   # +1 % por sesión
    datos = [(t, d, p) for t in ("AAA", "BBB") for d, p in precio.items()]
    datos = [x for x in datos if not (x[0] == "BBB" and x[1] == dt.date(2026, 4, 3))]  # festivo de BBB
    semanas, ultima = bt.construir_semanas(spark, precios_df(spark, datos), ["AAA", "BBB"])
    assert ultima == dias[-1]
    domingo = dt.date(2026, 4, 5)
    filas = {f["ticker"]: f for f in semanas[domingo]}
    assert filas["AAA"]["fecha_sesion"] == dt.date(2026, 4, 3)       # viernes
    assert filas["BBB"]["fecha_sesion"] == dt.date(2026, 4, 2)       # jueves (sin viernes)
    assert filas["AAA"]["return_5"] == pytest.approx(1.01 ** 5 - 1)
    assert filas["AAA"]["volatility_20"] == pytest.approx(0.0, abs=1e-12)
    # 1W: viernes 10/04 frente a viernes 03/04 = 5 sesiones; BBB entra el jueves: 6 sesiones.
    assert filas["AAA"]["ret_1W"] == pytest.approx(1.01 ** 5 - 1)
    assert filas["BBB"]["ret_1W"] == pytest.approx(1.01 ** 6 - 1)
    # Sin vencimiento en los datos: sin resolver.
    ultimo_domingo = max(semanas)
    assert all(f["ret_3M"] is None for f in semanas[ultimo_domingo])
    # Primer domingo: ya con >= 61 sesiones.
    assert all(f["sesiones"] >= bt.MIN_SESIONES for f in semanas[min(semanas)])
    assert min(semanas) == bt.domingos(dias[60], dias[-1])[0]


@pytest.mark.spark
def test_sin_mirada_al_futuro(bt, spark):
    """Cambiar todos los precios posteriores a un domingo no cambia la foto de ese domingo."""
    dias = sesiones(dt.date(2026, 1, 1), 130)
    base = [("AAA", d, 100.0 + 3 * math.sin(i)) for i, d in enumerate(dias)]
    domingo = dt.date(2026, 4, 12)
    alterado = [(t, d, p * (3.0 if d > domingo else 1.0)) for t, d, p in base]
    s1, _ = bt.construir_semanas(spark, precios_df(spark, base), ["AAA"])
    s2, _ = bt.construir_semanas(spark, precios_df(spark, alterado), ["AAA"])
    claves = ("fecha_sesion", "precio", "sesiones", "ret_1d", "return_5", "return_20", "return_60",
              "volatility_20", "dd_max")
    for d in s1:
        if d <= domingo:
            assert {k: s1[d][0][k] for k in claves} == {k: s2[d][0][k] for k in claves}
    assert s1[domingo][0]["ret_1W"] != s2[domingo][0]["ret_1W"]  # el futuro solo entra en el resultado
