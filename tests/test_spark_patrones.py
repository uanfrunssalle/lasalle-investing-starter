"""Tests del estudio de patrones (scripts/estudio_patrones.py) con datos sintéticos, sin red."""
import datetime as dt
import importlib.util
from pathlib import Path

import pytest

RUTA = Path(__file__).resolve().parents[1] / "scripts" / "estudio_patrones.py"


@pytest.fixture(scope="module")
def estudio():
    pytest.importorskip("pyspark", reason="pyspark no instalado (uv sync --group dev)")
    spec = importlib.util.spec_from_file_location("estudio_patrones", str(RUTA))
    modulo = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(modulo)
    return modulo


def sesiones(inicio, n):
    """n días laborables desde inicio (sin festivos)."""
    dias, d = [], inicio
    while len(dias) < n:
        if d.weekday() < 5:
            dias.append(d)
        d += dt.timedelta(days=1)
    return dias


def fila(**kw):
    base = {"evento": "e", "ticker": "AAA", "horizonte": "1W", "sesiones": 5, "rendimiento": 0.0}
    base.update(kw)
    return base


def test_enriquecer_relativo_y_umbral_al_vencimiento(estudio):
    filas = estudio.enriquecer([fila(ticker="SPY", rendimiento=0.02), fila(ticker="LMT", rendimiento=0.12),
                                fila(ticker="NVDA", rendimiento=0.0999), fila(ticker="XLE", rendimiento=None)])
    por = {f["ticker"]: f for f in filas}
    assert por["LMT"]["sector"] == "defensa" and por["LMT"]["alcanza_10"] is True
    assert por["LMT"]["relativo_spy"] == pytest.approx(0.10)
    assert por["NVDA"]["alcanza_10"] is False  # 9,99 % no llega
    assert por["XLE"]["alcanza_10"] is None and por["XLE"]["relativo_spy"] is None
    sectores = {s["sector"]: s for s in estudio.agregar_sectores(filas)}
    assert sectores["defensa"]["alcanzan_10"] == 1 and sectores["energia"]["rendimiento_medio"] is None


@pytest.mark.spark
def test_calcular_base_primera_sesion_y_horizontes(estudio, spark):
    dias = sesiones(dt.date(2026, 1, 1), 120)
    # Precio = 100 + índice: el rendimiento esperado se calcula a mano.
    datos = [("AAA", d, 100.0 + i, "USD", "test") for i, d in enumerate(dias)]
    precios = spark.createDataFrame(datos, "ticker string, date date, adj_close double, currency string, origen string")
    sabado = dt.date(2026, 2, 28)
    eventos = [{"id": "fin_de_semana", "fecha_evento": sabado.isoformat()}]
    filas = {r.horizonte: r for r in estudio.calcular(spark, precios, eventos=eventos).collect()}
    i_base = max(i for i, d in enumerate(dias) if d < sabado)
    assert dias[i_base] == dt.date(2026, 2, 27)  # viernes
    assert filas["1W"].primera_sesion == dt.date(2026, 3, 2)  # lunes
    for horizonte, n in estudio.HORIZONTES:
        r = filas[horizonte]
        assert r.fecha_base == dt.date(2026, 2, 27) and r.fecha_fin == dias[i_base + n]
        assert r.rendimiento == pytest.approx((100.0 + i_base + n) / (100.0 + i_base) - 1)
        assert r.previo_1m == pytest.approx((100.0 + i_base) / (100.0 + i_base - 20) - 1)
    # Sin datos suficientes para +63 sesiones: el horizonte queda vacío, no se inventa.
    corto = precios.filter(precios.date <= dias[i_base + 30])
    filas = {r.horizonte: r for r in estudio.calcular(spark, corto, eventos=eventos).collect()}
    assert filas["3M"].rendimiento is None and filas["1M"].rendimiento is not None


@pytest.mark.spark
def test_senales_y_frecuencias_condicionadas(estudio, spark):
    dias = sesiones(dt.date(2026, 1, 1), 100)
    # BBB cae un 20 % en la sesión 30 y luego sube un 1 % diario: rebote medible.
    precios_b = []
    p = 100.0
    for i, d in enumerate(dias):
        p = p * 0.8 if i == 30 else (p * 1.01 if i > 30 else p)
        precios_b.append(("BBB", d, p, "USD", "test"))
    spy = [("SPY", d, 100.0, "USD", "test") for d in dias]
    df = spark.createDataFrame(precios_b + spy, "ticker string, date date, adj_close double, currency string, origen string")
    s = estudio.senales(df, media=10).cache()
    fila = {r.date: r for r in s.filter("ticker = 'BBB'").collect()}
    d30 = dias[30]
    assert fila[d30].ret_1d == pytest.approx(-0.2) and fila[d30].dd == pytest.approx(-0.2)
    assert fila[d30].fwd_1W == pytest.approx(1.01 ** 5 - 1)
    assert fila[dias[5]].min_fwd == pytest.approx(-0.2)  # la caída está dentro de los 63 días siguientes
    assert fila[dias[60]].fwd_3M is None and fila[dias[60]].min_fwd is None  # sin futuro, no se inventa
    assert fila[dias[20]].spy_bajo is False and fila[dias[3]].spy_bajo is None  # media sin 10 sesiones
    conteos = {(c["patron"], c["ticker"]): c for c in estudio.frecuencias_condicionadas(s)}
    salto = conteos[("salto_bajista_1d_8", "BBB")]
    assert salto["dias"] == 1 and salto["episodios"] == 1 and salto["a_1M"] == 1  # 1,01^20 - 1 = 22 %
    caida = conteos[("caida_5s_10", "BBB")]
    assert caida["dias"] == 5 and caida["episodios"] == 1  # 5 días seguidos = un solo episodio
    tabla = estudio.tabla_patrones(list(conteos.values()), {"BBB"})
    fila_u = next(t for t in tabla if t["patron"] == "salto_bajista_1d_8" and t["tipo"] == "universo"
                  and t["horizonte"] == "1M")
    assert fila_u["frecuencia_10"] == 1.0 and fila_u["frecuencia_base_10"] < 1.0
    assert next(t for t in tabla if t["patron"] == "base")["episodios"] is None


def test_caidas_tecnologicas_cuenta_un_episodio_hasta_nuevo_maximo(estudio):
    d = [dt.date(2026, 1, 1) + dt.timedelta(days=i) for i in range(6)]
    fwd = {"fwd_1W": 0.12, "fwd_1M": 0.0, "fwd_3M": None, "min_fwd": None}
    serie = [dict(fwd, date=d[i], adj_close=1.0, dd=dd) for i, dd in enumerate([0.0, -0.11, -0.15, -0.05, 0.0, -0.12])]
    series = {"QQQ": serie, "AAA": [dict(fwd, date=x, adj_close=1.0, dd=0.0) for x in d]}
    eps = estudio.caidas_tecnologicas(series, ["AAA"], umbrales=(0.10,), indices=("QQQ",))
    assert [e["fecha"] for e in eps] == [d[1].isoformat(), d[5].isoformat()]  # -15 % no repite; tras máximo, sí
    assert eps[0]["universo_10_1W"] == 1 and eps[0]["universo_n_3M"] == 0


def test_fechas_resultados_verifica_sha(estudio, tmp_path):
    import hashlib
    import json
    cuerpo = json.dumps({"quarterlyEarnings": [{"reportedDate": "2026-10-21", "reportTime": "post-market"}]}).encode()
    (tmp_path / "SAP.DE.json").write_bytes(cuerpo)
    manifiesto = {"dataset": "EARNINGS", "status": "completo",
                  "files": [{"file": "SAP.DE.json", "ticker": "SAP.DE", "sha256": hashlib.sha256(cuerpo).hexdigest()}]}
    (tmp_path / "manifest.json").write_text(json.dumps(manifiesto), encoding="utf-8")
    filas, fuentes = estudio.fechas_resultados([tmp_path])
    assert filas == [("SAP.DE", "2026-10-21", "post-market")] and fuentes[0]["ticker"] == "SAP.DE"
    (tmp_path / "SAP.DE.json").write_bytes(cuerpo + b" ")
    with pytest.raises(SystemExit):
        estudio.fechas_resultados([tmp_path])
