"""Tests del ETL de eventos (etl_eventos.py) con un raw sintético pequeño, sin red.

Se ejecutan en Docker (docker compose run --rm tests); en Windows sin winutils se omiten los
que escriben Parquet. Compatible con Python 3.8 (imagen de Spark)."""
import hashlib
import io
import json
import zipfile
from datetime import date

import pytest

pytestmark = pytest.mark.spark

UNIVERSO = ["NVDA", "SAP.DE"]
SNAPSHOT = date(2026, 11, 25)


def escribir_run(raw, fuente, run, dataset, ficheros, parametros=None):
    """ficheros: lista de (nombre, bytes, extra_entrada). Escribe el run con su manifest."""
    carpeta = raw / fuente / run
    carpeta.mkdir(parents=True)
    entradas = []
    for nombre, cuerpo, extra in ficheros:
        (carpeta / nombre).write_bytes(cuerpo)
        entrada = {"file": nombre, "sha256": hashlib.sha256(cuerpo).hexdigest(),
                   "downloaded_at": "2026-11-26T10:00:00+00:00"}
        entrada.update(extra)
        entradas.append(entrada)
    documento = {"status": "completo", "dataset": dataset, "run": run, "files": entradas,
                 "parametros": parametros or {}}
    (carpeta / "manifest.json").write_text(json.dumps(documento), encoding="utf-8")
    return carpeta


def fila_gdelt(event_id, sqldate, a1, a2, raiz, goldstein="-10", menciones="4", added="20261125"):
    columnas = [""] * 58
    columnas[0], columnas[1] = event_id, sqldate
    columnas[7], columnas[17] = a1, a2
    columnas[26], columnas[27], columnas[28] = raiz + "0", raiz + "0", raiz
    columnas[29], columnas[30], columnas[31], columnas[32], columnas[33] = "4", goldstein, menciones, "1", "1"
    columnas[34], columnas[56], columnas[57] = "-5.5", added, "https://ejemplo.test/" + event_id
    return "\t".join(columnas)


def zip_bytes(nombre, lineas):
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archivo:
        archivo.writestr(nombre, "\n".join(lineas) + "\n")
    return buffer.getvalue()


@pytest.fixture
def raw(tmp_path):
    raw = tmp_path / "raw"
    noticia = lambda i, ts, titular="Titular", url=None: {
        "id": i, "datetime": ts, "headline": titular, "source": "Medio", "url": url or "https://n.test/%d" % i,
        "related": "NVDA", "category": "company"}
    ts = 1795478400  # 2026-11-24 00:00 UTC
    finnhub_dia = [noticia(1, ts + 3600), noticia(2, ts + 7200),
                   noticia(3, ts + 7300, url="https://n.test/1"),        # duplicada por url
                   noticia(4, ts + 7400, titular=" "),                     # sin titular
                   noticia(5, ts + 7500, url="ftp://n.test/5"),            # url inválida
                   noticia(6, ts - 10 * 86400)]                            # fuera de ventana
    escribir_run(raw, "finnhub", "20261126T100000Z", "noticias", [
        ("NVDA_2026-11-24.json", json.dumps(finnhub_dia).encode(),
         {"ticker": "NVDA", "simbolo_proveedor": "NVDA", "parametros": {"from": "2026-11-24", "to": "2026-11-24"}}),
        ("AAPL_2026-11-24.json", json.dumps([noticia(7, ts + 100)]).encode(),  # fuera del universo
         {"ticker": "AAPL", "simbolo_proveedor": "AAPL", "parametros": {"from": "2026-11-24", "to": "2026-11-24"}})])
    marketaux = {"meta": {"found": 2, "returned": 2, "limit": 3}, "data": [
        {"uuid": "u1", "title": "SAP sube", "url": "https://m.test/1", "published_at": "2026-11-23T14:13:17.000000Z",
         "source": "medio.test", "entities": [{"symbol": "SAP.DE", "sentiment_score": 0.5},
                                              {"symbol": "SAP", "sentiment_score": 0.1},
                                              {"symbol": "MSFT", "sentiment_score": -0.9}]},
        {"uuid": "u2", "title": "Sin entidades", "url": "https://m.test/2", "published_at": "2026-11-24T08:00:00.000000Z",
         "source": "medio.test", "entities": []}]}
    escribir_run(raw, "marketaux", "20261126T100001Z", "noticias", [
        ("SAP.DE_p01.json", json.dumps(marketaux).encode(),
         {"ticker": "SAP.DE", "simbolo_proveedor": "SAP.DE,SAP",
          "parametros": {"published_after": "2026-10-27T00:00:00", "published_before": "2026-11-26T00:00:00"}})])
    calendario = {"earningsCalendar": [
        {"date": "2026-11-17", "hour": "amc", "symbol": "NVDA", "quarter": 3, "year": 2027, "epsEstimate": 2.5, "epsActual": 2.68},
        {"date": "2027-02-23", "hour": "", "symbol": "NVDA", "quarter": 4, "year": 2027, "epsEstimate": 2.9, "epsActual": None},
        {"date": None, "hour": "amc", "symbol": "NVDA", "quarter": 1, "year": 2028}]}
    escribir_run(raw, "finnhub", "20261126T100002Z", "resultados", [
        ("NVDA.json", json.dumps(calendario).encode(), {"ticker": "NVDA", "simbolo_proveedor": "NVDA"})])
    av = {"symbol": "SAP", "quarterlyEarnings": [
        {"fiscalDateEnding": "2026-09-30", "reportedDate": "2026-10-21", "reportedEPS": "2.18",
         "estimatedEPS": "2.03", "reportTime": "post-market"},
        {"fiscalDateEnding": "2026-12-31", "reportedDate": "2027-01-28", "reportedEPS": "None",
         "estimatedEPS": "2.01", "reportTime": "pre-market"}]}
    escribir_run(raw, "alphavantage", "20261126T100003Z", "EARNINGS", [
        ("SAP.DE.json", json.dumps(av).encode(), {"ticker": "SAP.DE", "simbolo_proveedor": "SAP"})])
    lineas = [fila_gdelt("1", "20261125", "RUS", "UKR", "19"),         # relevante
              fila_gdelt("1", "20261125", "RUS", "UKR", "19"),         # duplicado por id
              fila_gdelt("2", "20261124", "USA", "IRN", "18", menciones="10"),  # relevante
              fila_gdelt("3", "20261125", "USA", "USA", "18"),         # mismo país: no relevante
              fila_gdelt("4", "20261125", "FRA", "DEU", "19"),         # países fuera de la lista
              fila_gdelt("5", "20261125", "CHN", "USA", "04"),         # no es conflicto
              fila_gdelt("6", "20261125", "RUS", "UKR", "19", goldstein="15"),  # goldstein imposible
              fila_gdelt("x", "20261125", "RUS", "UKR", "19"),         # sin id numérico
              "7\t20261125\tcorta"]                                     # fila malformada
    escribir_run(raw, "gdelt", "20261126T100004Z", "events_v1_diario", [
        ("20261125.export.CSV.zip", zip_bytes("20261125.export.CSV", lineas),
         {"tipo": "events", "fecha": "2026-11-25"})])
    # Una descarga fallida no se lee nunca.
    escribir_run(raw, "finnhub", "_fallidas", "noticias", [])
    return raw


def ejecutar(spark, raw, tmp_path):
    import etl_eventos

    return etl_eventos.run(raw_root=raw, lake=tmp_path / "lake", informe_path=tmp_path / "quality_eventos.json",
                           universo=UNIVERSO, snapshot=SNAPSHOT, spark=spark, trabajo=tmp_path / "trabajo")


def test_etl_eventos_limpia_deduplica_y_escribe(spark, requiere_escritura_spark, raw, tmp_path):
    informe = ejecutar(spark, raw, tmp_path)
    assert informe["result"] == "ok"
    assert informe["news"]["leidas"] == 9
    assert informe["news"]["rechazadas"] == {"ticker_fuera_de_universo": 1, "sin_titular": 1, "url_invalida": 1,
                                             "fuera_de_ventana": 1}
    assert informe["news"]["duplicadas_url"] == 1 and informe["news"]["escritas"] == 4
    assert informe["earnings"]["rechazadas"] == {"fecha_invalida": 1} and informe["earnings"]["escritas"] == 4
    geo = informe["geo_events"]
    assert geo["leidas"] == 9 and geo["duplicadas_id"] == 1 and geo["escritas"] == 2 and geo["no_relevantes"] == 3
    assert geo["rechazadas"] == {"goldstein_fuera_de_rango": 1, "sin_id": 1, "fila_malformada": 1}
    for nombre in ("news", "earnings", "geo_events", "event_features"):
        assert informe[nombre]["releidas"] == informe[nombre].get("escritas", informe[nombre].get("filas"))
        assert informe[nombre]["duplicados_en_salida"] == 0
    assert json.loads((tmp_path / "quality_eventos.json").read_text(encoding="utf-8"))["result"] == "ok"

    news = spark.read.parquet(str(tmp_path / "lake/clean/news"))
    sap = news.where("ticker = 'SAP.DE'").orderBy("published_at").collect()
    # Sentimiento = media de las entidades pedidas (SAP.DE y SAP), no de MSFT.
    assert abs(sap[0]["sentiment"] - 0.3) < 1e-9 and sap[1]["sentiment"] is None
    assert str(sap[0]["published_at"]) == "2026-11-23 14:13:17"

    earnings = {(r["ticker"], str(r["report_date"])): r
                for r in spark.read.parquet(str(tmp_path / "lake/clean/earnings")).collect()}
    assert earnings[("SAP.DE", "2026-10-21")]["hour"] == "amc"
    assert earnings[("SAP.DE", "2027-01-28")]["eps_actual"] is None
    assert earnings[("NVDA", "2027-02-23")]["hour"] is None

    features = {(r["ticker"], str(r["date"])): r
                for r in spark.read.parquet(str(tmp_path / "lake/curated/event_features")).collect()}
    assert len(features) == 2 * 30
    nvda = features[("NVDA", "2026-11-25")]
    assert nvda["days_to_next_earnings"] == 90 and nvda["days_since_last_earnings"] == 8
    assert nvda["news_count_7d"] == 2 and nvda["earnings_next_7d"] is False
    assert nvda["geo_conflict_events_7d"] == 2 and nvda["geo_conflict_intensity_7d"] == 14
    assert nvda["geo_days_covered_7d"] == 1
    assert features[("SAP.DE", "2026-11-24")]["news_count_7d"] == 2
    assert abs(features[("SAP.DE", "2026-11-24")]["news_sentiment_7d"] - 0.3) < 1e-9


def test_etl_eventos_es_idempotente(spark, requiere_escritura_spark, raw, tmp_path):
    primero = ejecutar(spark, raw, tmp_path)
    segundo = ejecutar(spark, raw, tmp_path)
    for nombre in ("news", "earnings", "geo_events", "event_features"):
        assert primero[nombre]["releidas"] == segundo[nombre]["releidas"]


def test_etl_eventos_se_detiene_si_el_raw_esta_alterado(spark, raw, tmp_path):
    import etl_eventos

    (raw / "finnhub" / "20261126T100000Z" / "NVDA_2026-11-24.json").write_bytes(b"[]")
    with pytest.raises(etl_eventos.EtlEventosBloqueado, match="SHA-256"):
        ejecutar(spark, raw, tmp_path)
    assert not (tmp_path / "lake").exists()
    assert json.loads((tmp_path / "quality_eventos.json").read_text(encoding="utf-8"))["result"] == "blocked"


def test_etl_eventos_con_lake_en_uri_igual_que_en_carpeta(spark, requiere_escritura_spark, raw, tmp_path):
    """Con el lake en una URI de Hadoop (file:// aquí, s3a://<bucket> en R2) y sin raw_root, el
    raw se lee de <lake>/raw con RawHadoop (SHA-256 con binaryFile, ZIP de GDELT bajado y
    verificado) y las tablas se escriben en la URI. Mismos recuentos y mismas filas que en local."""
    import shutil

    import etl_eventos

    local = ejecutar(spark, raw, tmp_path)
    bucket = tmp_path / "bucket"
    shutil.copytree(str(raw), str(bucket / "raw"))
    uri = bucket.resolve().as_uri()
    remoto = etl_eventos.run(lake=uri, informe_path=tmp_path / "quality_eventos_r2.json", universo=UNIVERSO,
                             snapshot=SNAPSHOT, spark=spark, trabajo=tmp_path / "trabajo_r2")
    assert remoto["result"] == "ok" and remoto["lake_uri"] == uri and remoto["raw_uri"] == uri + "/raw"
    assert local["lake_uri"] == "lake" and "raw_uri" not in local
    assert remoto["entradas"]["ficheros_verificados"] == local["entradas"]["ficheros_verificados"]
    assert all(m["manifest"].startswith("lake/raw/") for m in remoto["entradas"]["manifiestos"])
    rutas = {"news": "clean/news", "earnings": "clean/earnings", "geo_events": "clean/geo_events",
             "event_features": "curated/event_features"}
    for nombre, relativa in rutas.items():
        for clave in ("leidas", "rechazadas", "escritas", "releidas", "duplicados_en_salida", "filas"):
            assert remoto[nombre].get(clave) == local[nombre].get(clave), (nombre, clave)
        assert remoto[nombre]["path"] == uri + "/" + relativa and (bucket / relativa).is_dir()
        # Mismas filas (raw_file es el linaje lógico lake/raw/... en el bucket; aquí el local está fuera del repo).
        a = spark.read.parquet(str(tmp_path / "lake" / relativa))
        b = spark.read.parquet(uri + "/" + relativa)
        columnas = [c for c in a.columns if c != "raw_file"]
        assert a.select(*columnas).exceptAll(b.select(*columnas)).count() == 0
        assert b.select(*columnas).exceptAll(a.select(*columnas)).count() == 0
    assert not (tmp_path / "trabajo_r2").exists()            # la copia local de los ZIP se borra al final
