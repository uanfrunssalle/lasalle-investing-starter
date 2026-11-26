"""Tests sin red de los adaptadores de fuentes complementarias (fuentes.py) y de la
validación cruzada de precios (validar_fuentes.py). Las respuestas son fixtures pequeñas en memoria."""
import hashlib
import io
import json
import urllib.error
import zipfile
from datetime import date, datetime, timezone

import pytest

import fuentes
import validar_fuentes

SECRETO_AV, SECRETO_FH, SECRETO_MX = "AVSECRETO123", "FHSECRETO456", "MXSECRETO789"
CONFIG = {
    "adr": {"SAP.DE": "SAP", "NOVO-B.CO": "NVO"},
    "alphavantage": {"pausa_segundos": 0, "outputsize": "compact",
                     "simbolos": {"NVDA": "NVDA", "SAP.DE": "SAP.DEX"},
                     "sin_cobertura": {"SAN.MC": "sin BME"}},
    "finnhub": {"pausa_segundos": 0, "dias_noticias": 3, "tickers_noticias": ["NVDA"],
                "tickers_resultados": ["NVDA", "SAP.DE"], "resultados_dias_atras": 30, "resultados_dias_adelante": 90},
    "marketaux": {"pausa_segundos": 0, "dias": 30, "idioma": "en", "tickers": ["SAP.DE", "NOVO-B.CO"],
                  "max_paginas_por_ticker": 5, "reserva_llamadas": 10,
                  "simbolos": {"NOVO-B.CO": ["NOVO-B.CO", "NVO"]}},
    "gdelt": {"base_url": "https://gdelt.test/events/", "dias": 2},
}
HOY = date(2026, 11, 26)


@pytest.fixture(autouse=True)
def claves(monkeypatch):
    monkeypatch.setenv("ALPHAVANTAGE_API_KEY", SECRETO_AV)
    monkeypatch.setenv("FINNHUB_API_KEY", SECRETO_FH)
    monkeypatch.setenv("MARKETAUX_API_TOKEN", SECRETO_MX)


def sin_secretos(carpeta):
    """Ningún fichero escrito (raw, manifest) contiene una clave."""
    for path in carpeta.rglob("*"):
        if path.is_file():
            contenido = path.read_bytes()
            for secreto in (SECRETO_AV, SECRETO_FH, SECRETO_MX):
                assert secreto.encode() not in contenido, path


def av_diario(fechas_cierres):
    return json.dumps({"Meta Data": {"3. Last Refreshed": max(fechas_cierres), "5. Time Zone": "US/Eastern"},
                       "Time Series (Daily)": {d: {"4. close": str(c)} for d, c in fechas_cierres.items()}}).encode()


class FalsoObtener:
    """Sustituye a fuentes.obtener: responde por orden y registra las llamadas (sin red)."""

    def __init__(self, respuestas):
        self.respuestas, self.llamadas = list(respuestas), []

    def __call__(self, url, cabeceras=None, validar=None, dormir=None, **_):
        self.llamadas.append({"url": url, "cabeceras": cabeceras})
        respuesta = self.respuestas.pop(0)
        if isinstance(respuesta, Exception):
            raise respuesta
        cuerpo, cabeceras_resp = respuesta if isinstance(respuesta, tuple) else (respuesta, {})
        if validar:
            validar(cuerpo)
        return cuerpo, 1, cabeceras_resp


# ---------------------------------------------------------------- secretos

def test_enmascarar_oculta_parametros_secretos():
    url = "https://x.test/q?function=EARNINGS&symbol=SAP&apikey=ABC&api_token=DEF"
    limpia = fuentes.enmascarar(url)
    assert "ABC" not in limpia and "DEF" not in limpia
    assert "apikey=***" in limpia and "api_token=***" in limpia and "symbol=SAP" in limpia


def test_sanear_quita_claves_de_mensajes():
    texto = fuentes.sanear(f"We have detected your API key as {SECRETO_AV} and ... token={SECRETO_MX}")
    assert SECRETO_AV not in texto and SECRETO_MX not in texto and "***" in texto


def test_cargar_env_no_pisa_el_entorno(tmp_path, monkeypatch):
    env = tmp_path / ".env"
    env.write_text("# comentario\nFINNHUB_API_KEY=otra\nNUEVA_VAR_TEST='valor'\n", encoding="utf-8")
    monkeypatch.delenv("NUEVA_VAR_TEST", raising=False)
    fuentes.cargar_env(env)
    import os
    assert os.environ["FINNHUB_API_KEY"] == SECRETO_FH and os.environ["NUEVA_VAR_TEST"] == "valor"


# ---------------------------------------------------------------- red

class RespuestaFalsa(io.BytesIO):
    headers = {"X-Test": "1"}

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def test_obtener_reintenta_5xx_y_no_reintenta_403(monkeypatch):
    llamadas = []

    def urlopen(peticion, timeout):
        llamadas.append(peticion.full_url)
        if len(llamadas) == 1:
            raise urllib.error.HTTPError(peticion.full_url, 503, "caído", {}, None)
        return RespuestaFalsa(b"{}")

    monkeypatch.setattr(fuentes.urllib.request, "urlopen", urlopen)
    cuerpo, intentos, cabeceras = fuentes.obtener("https://x.test/a", dormir=lambda s: None)
    assert (cuerpo, intentos, cabeceras["x-test"]) == (b"{}", 2, "1")

    def prohibido(peticion, timeout):
        llamadas.append(peticion.full_url)
        raise urllib.error.HTTPError(peticion.full_url, 403, "premium", {}, None)

    llamadas.clear()
    monkeypatch.setattr(fuentes.urllib.request, "urlopen", prohibido)
    with pytest.raises(fuentes.NoReintentable):
        fuentes.obtener("https://x.test/b", dormir=lambda s: None)
    assert len(llamadas) == 1


@pytest.mark.parametrize("cuerpo, error", [
    ({"Information": "our standard API rate limit is 25 requests per day."}, fuentes.CuotaAgotada),
    ({"Information": "Please consider spreading out your free API requests more sparingly (1 request per second). "
                     "... (25 requests per day)"}, ValueError),
    ({"Information": "This is a premium endpoint."}, fuentes.NoReintentable),
    ({"Error Message": "Invalid API call."}, fuentes.NoReintentable),
    ({}, fuentes.NoReintentable),
])
def test_validar_alphavantage_clasifica_respuestas(cuerpo, error):
    with pytest.raises(error):
        fuentes.validar_alphavantage("TIME_SERIES_DAILY")(json.dumps(cuerpo).encode())


# ---------------------------------------------------------------- raw atómico

def test_ejecucion_completa_publica_con_manifest(tmp_path):
    with fuentes.EjecucionRaw("prueba", "ds", {"a": 1}, salida=tmp_path) as ejecucion:
        ejecucion.guardar("x.json", b'{"ok":1}', "https://x.test/?apikey=SECRETO&s=1", ticker="X")
        manifest = ejecucion.cerrar()
    documento = json.loads(manifest.read_text(encoding="utf-8"))
    entrada = documento["files"][0]
    assert documento["status"] == "completo" and documento["dataset"] == "ds"
    assert entrada["sha256"] == hashlib.sha256(b'{"ok":1}').hexdigest()
    assert entrada["url"] == "https://x.test/?apikey=***&s=1"
    assert [p.name for p in tmp_path.iterdir()] == [manifest.parent.name]


def test_ejecucion_con_fallos_va_a_fallidas(tmp_path):
    with pytest.raises(fuentes.FuenteError):
        with fuentes.EjecucionRaw("prueba", "ds", salida=tmp_path) as ejecucion:
            ejecucion.guardar("x.json", b"{}", "https://x.test/")
            ejecucion.fallo("https://x.test/?token=SECRETO", RuntimeError("boom"), ticker="Y")
            ejecucion.cerrar()
    fallidas = list((tmp_path / "_fallidas").iterdir())
    assert len(fallidas) == 1 and not list(tmp_path.glob("*/manifest.json"))
    documento = json.loads((fallidas[0] / "manifest_fallido.json").read_text(encoding="utf-8"))
    assert documento["status"] == "fallido" and "SECRETO" not in json.dumps(documento)


def test_ejecucion_con_excepcion_no_deja_carpetas(tmp_path):
    with pytest.raises(KeyError):
        with fuentes.EjecucionRaw("prueba", "ds", salida=tmp_path) as ejecucion:
            ejecucion.guardar("x.json", b"{}", "https://x.test/")
            raise KeyError("inesperado")
    assert list(tmp_path.iterdir()) == []


# ---------------------------------------------------------------- Alpha Vantage

def test_alphavantage_diario_omite_sin_cobertura_y_no_guarda_la_clave(tmp_path):
    falso = FalsoObtener([av_diario({"2026-11-24": 10.0, "2026-11-25": 11.0}),
                          av_diario({"2026-11-25": 200.0})])
    manifest = fuentes.descargar_alphavantage(["NVDA", "SAN.MC", "SAP.DE"], CONFIG, salida=tmp_path,
                                              obtener_fn=falso, dormir=lambda s: None)
    documento = json.loads(manifest.read_text(encoding="utf-8"))
    assert [e["ticker"] for e in documento["files"]] == ["NVDA", "SAP.DE"]
    assert documento["files"][1]["simbolo_proveedor"] == "SAP.DEX" and documento["files"][0]["sessions"] == 2
    assert documento["omitidos"] == [{"ticker": "SAN.MC", "motivo": "sin BME"}]
    assert SECRETO_AV in falso.llamadas[0]["url"]  # la clave solo viaja en la petición
    sin_secretos(tmp_path)


def test_alphavantage_cuota_agotada_para_y_no_publica(tmp_path):
    limite = json.dumps({"Information": f"API key as {SECRETO_AV}: rate limit is 25 requests per day"}).encode()
    falso = FalsoObtener([av_diario({"2026-11-25": 1.0}), limite])
    with pytest.raises(fuentes.FuenteError):
        fuentes.descargar_alphavantage(["NVDA", "SAP.DE", "NVDA"], CONFIG, salida=tmp_path, obtener_fn=falso,
                                       dormir=lambda s: None)
    assert len(falso.llamadas) == 2  # el tercero no se intenta
    documento = json.loads(next(tmp_path.glob("_fallidas/*/manifest_fallido.json")).read_text(encoding="utf-8"))
    assert [f["ticker"] for f in documento["failures"]] == ["SAP.DE", "NVDA"]
    sin_secretos(tmp_path)


# ---------------------------------------------------------------- Finnhub

def test_finnhub_noticias_dia_a_dia_con_token_en_cabecera(tmp_path):
    noticias = [json.dumps([{"id": i, "headline": "h", "url": "https://n.test/%d" % i}]).encode() for i in range(2)]
    noticias.append(json.dumps([{"id": 9}] * fuentes.TOPE_FINNHUB_NOTICIAS).encode())
    falso = FalsoObtener(noticias)
    manifest = fuentes.descargar_finnhub("noticias", CONFIG, hoy=HOY, salida=tmp_path, obtener_fn=falso,
                                         dormir=lambda s: None)
    documento = json.loads(manifest.read_text(encoding="utf-8"))
    assert [e["file"] for e in documento["files"]] == ["NVDA_2026-11-23.json", "NVDA_2026-11-24.json",
                                                       "NVDA_2026-11-25.json"]
    assert all(SECRETO_FH not in l["url"] and l["cabeceras"]["X-Finnhub-Token"] == SECRETO_FH for l in falso.llamadas)
    assert len(documento["avisos"]) == 1 and "truncado" in documento["avisos"][0]
    sin_secretos(tmp_path)


def test_finnhub_resultados_usa_el_adr(tmp_path):
    respuesta = json.dumps({"earningsCalendar": [{"date": "2027-01-28", "hour": "amc"}]}).encode()
    falso = FalsoObtener([respuesta, respuesta])
    manifest = fuentes.descargar_finnhub("resultados", CONFIG, hoy=HOY, salida=tmp_path, obtener_fn=falso,
                                         dormir=lambda s: None)
    documento = json.loads(manifest.read_text(encoding="utf-8"))
    assert "symbol=SAP&" in falso.llamadas[1]["url"] and documento["files"][1]["ticker"] == "SAP.DE"
    assert documento["files"][1]["fechas"] == ["2027-01-28"]


# ---------------------------------------------------------------- Marketaux

def pagina_mx(devueltos, encontrados, restantes):
    cuerpo = json.dumps({"meta": {"found": encontrados, "returned": devueltos, "limit": 3, "page": 1},
                         "data": [{"uuid": str(i)} for i in range(devueltos)]}).encode()
    return cuerpo, {"x-usagelimit-remaining": str(restantes)}


def test_marketaux_pagina_hasta_completar(tmp_path):
    falso = FalsoObtener([pagina_mx(3, 7, 90), pagina_mx(3, 7, 89), pagina_mx(1, 7, 88), pagina_mx(0, 0, 87)])
    manifest = fuentes.descargar_marketaux(CONFIG, hoy=HOY, salida=tmp_path, obtener_fn=falso, dormir=lambda s: None)
    documento = json.loads(manifest.read_text(encoding="utf-8"))
    assert [e["file"] for e in documento["files"]] == ["SAP.DE_p01.json", "SAP.DE_p02.json", "SAP.DE_p03.json",
                                                       "NOVO-B.CO_p01.json"]
    assert "symbols=NOVO-B.CO%2CNVO" in falso.llamadas[3]["url"]  # acción local + ADR
    assert documento["n_registros"] == 7
    sin_secretos(tmp_path)


def test_marketaux_respeta_la_reserva_diaria(tmp_path):
    falso = FalsoObtener([pagina_mx(3, 30, 10)])
    manifest = fuentes.descargar_marketaux(CONFIG, hoy=HOY, salida=tmp_path, obtener_fn=falso, dormir=lambda s: None)
    documento = json.loads(manifest.read_text(encoding="utf-8"))
    assert len(falso.llamadas) == 1 and documento["omitidos"][0]["ticker"] == "NOVO-B.CO"
    assert documento["avisos"]


# ---------------------------------------------------------------- GDELT

def zip_gdelt(filas, nombre="x.export.CSV"):
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archivo:
        archivo.writestr(nombre, "".join("\t".join(["1"] * 58) + "\n" for _ in range(filas)))
    return buffer.getvalue()


def test_gdelt_verifica_md5_y_cuenta_filas(tmp_path):
    z1, z2 = zip_gdelt(3), zip_gdelt(5)
    md5 = "{}  20261124.export.CSV.zip\n{}  20261125.export.CSV.zip\n".format(
        hashlib.md5(z1).hexdigest(), hashlib.md5(z2).hexdigest()).encode()
    manifest = fuentes.descargar_gdelt(CONFIG, hoy=HOY, salida=tmp_path, obtener_fn=FalsoObtener([md5, z1, z2]),
                                       dormir=lambda s: None)
    documento = json.loads(manifest.read_text(encoding="utf-8"))
    eventos = [e for e in documento["files"] if e.get("tipo") == "events"]
    assert [(e["fecha"], e["filas"], e["columnas"], e["md5_ok"]) for e in eventos] == [
        ("2026-11-24", 3, 58, True), ("2026-11-25", 5, 58, True)]
    assert documento["n_registros"] == 8


def test_gdelt_md5_distinto_no_publica(tmp_path):
    md5 = "{}  20261124.export.CSV.zip\n".format("0" * 32).encode()
    with pytest.raises(fuentes.FuenteError):
        fuentes.descargar_gdelt(CONFIG, hoy=HOY, salida=tmp_path, obtener_fn=FalsoObtener([md5, zip_gdelt(1), zip_gdelt(1)]),
                                dormir=lambda s: None)
    assert not list(tmp_path.glob("*/manifest.json")) and list(tmp_path.glob("_fallidas/*/manifest_fallido.json"))


# ---------------------------------------------------------------- validación cruzada

def escribir_run(carpeta, documento, ficheros):
    carpeta.mkdir(parents=True)
    for entrada in documento["files"]:
        cuerpo = ficheros[entrada["file"]]
        (carpeta / entrada["file"]).write_bytes(cuerpo)
        entrada["sha256"] = hashlib.sha256(cuerpo).hexdigest()
    (carpeta / "manifest.json").write_text(json.dumps(documento), encoding="utf-8")


def yahoo_json(fechas_cierres, gmtoffset=-18000):
    stamps = [int(datetime.fromisoformat(d + "T14:30:00+00:00").timestamp()) for d in fechas_cierres]
    return json.dumps({"chart": {"result": [{"meta": {"currency": "USD", "gmtoffset": gmtoffset}, "timestamp": stamps,
                                             "indicators": {"quote": [{"close": list(fechas_cierres.values())}]}}]}}).encode()


def test_validacion_cruzada_marca_diferencias_mayores_del_umbral(tmp_path):
    yahoo, alpha = tmp_path / "yahoo", tmp_path / "alphavantage"
    escribir_run(yahoo / "20261126T000000Z", {"status": "completo", "files": [{"ticker": "NVDA", "file": "NVDA.json"}]},
                 {"NVDA.json": yahoo_json({"2026-11-23": 100.0, "2026-11-24": 100.0, "2026-11-25": 100.0})})
    escribir_run(alpha / "20261126T000001Z", {
        "status": "completo", "dataset": "TIME_SERIES_DAILY",
        "omitidos": [{"ticker": "SAN.MC", "motivo": "sin BME"}],
        "files": [{"ticker": "NVDA", "file": "NVDA.json", "simbolo_proveedor": "NVDA",
                   "downloaded_at": "2026-11-25T20:00:00+00:00"}]},
        {"NVDA.json": av_diario({"2026-11-23": 100.5, "2026-11-24": 102.0, "2026-11-25": 999.0})})
    informe = validar_fuentes.validar(yahoo, alpha, umbral=0.01, salida=tmp_path / "informe.json")
    nvda = informe["por_ticker"]["NVDA"]
    # 2026-11-25 se descarta (barra del día de la descarga); 2026-11-24 difiere un 2 %.
    assert nvda["sesiones_comparadas"] == 2 and nvda["discrepancias"] == 1 and nvda["estado"] == "discrepancia"
    assert informe["discrepancias"] == [{"ticker": "NVDA", "date": "2026-11-24", "close_yahoo": 100.0,
                                         "close_alphavantage": 102.0, "diff_pct": 2.0}]
    assert informe["resumen"]["sin_cobertura"] == ["SAN.MC"]
    assert json.loads((tmp_path / "informe.json").read_text(encoding="utf-8"))["umbral_pct"] == 1.0


def test_validacion_cruzada_detecta_raw_alterado(tmp_path):
    yahoo = tmp_path / "yahoo"
    escribir_run(yahoo / "r1", {"status": "completo", "files": [{"ticker": "NVDA", "file": "NVDA.json"}]},
                 {"NVDA.json": yahoo_json({"2026-11-24": 1.0})})
    (yahoo / "r1" / "NVDA.json").write_bytes(b"alterado")
    with pytest.raises(ValueError, match="SHA-256"):
        validar_fuentes.cierres_yahoo(yahoo)
