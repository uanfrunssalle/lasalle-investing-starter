"""Tests de storage.py (copia del lake en R2) sin red.

* ``S3Falso``: bucket en memoria con la misma forma de respuesta que boto3 (list_objects_v2
  paginado, head_object, put_object con Content-MD5, get_object con Metadata y Body).
* Stubber de botocore: el cliente real de crear_cliente con respuestas simuladas, para
  comprobar endpoint, región y que un 404 de HEAD llega como ClientError.
Nunca se usa el .env real: las credenciales son valores de prueba.
"""
import base64
import hashlib
import io
import json
from pathlib import Path

import pytest

import storage

CUENTA = "0123456789abcdef0123456789abcdef"
CLAVE = "AKIA-clave-de-prueba"
SECRETO = "secreto-de-prueba-no-debe-salir"
ENTORNO = {"R2_ACCOUNT_ID": CUENTA, "R2_ACCESS_KEY_ID": CLAVE, "R2_SECRET_ACCESS_KEY": SECRETO,
           "R2_BUCKET": "bucket-de-prueba"}


class S3Falso:
    """Bucket S3 en memoria (solo lo que usa storage.py)."""

    def __init__(self, pagina=2):
        self.objetos, self.pagina, self.puts = {}, pagina, []

    def list_objects_v2(self, Bucket, Prefix="", ContinuationToken=None):
        claves = sorted(k for k in self.objetos if k.startswith(Prefix))
        inicio = int(ContinuationToken or 0)
        trozo = claves[inicio:inicio + self.pagina]
        respuesta = {"Contents": [{"Key": k, "Size": len(self.objetos[k]["body"]), "ETag": '"x"',
                                   "LastModified": None} for k in trozo],
                     "IsTruncated": inicio + self.pagina < len(claves)}
        if respuesta["IsTruncated"]:
            respuesta["NextContinuationToken"] = str(inicio + self.pagina)
        return respuesta

    def put_object(self, Bucket, Key, Body, ContentMD5, ContentType, Metadata):
        datos = Body.read()
        assert base64.b64encode(hashlib.md5(datos).digest()).decode() == ContentMD5
        self.objetos[Key] = {"body": datos, "meta": dict(Metadata)}
        self.puts.append(Key)
        return {"ETag": '"{}"'.format(hashlib.md5(datos).hexdigest())}

    def head_object(self, Bucket, Key):
        o = self.objetos[Key]
        return {"ContentLength": len(o["body"]), "Metadata": dict(o["meta"])}

    def get_object(self, Bucket, Key):
        o = self.objetos[Key]
        return {"Body": io.BytesIO(o["body"]), "Metadata": dict(o["meta"])}


def _sha(datos):
    return hashlib.sha256(datos).hexdigest()


def crear_raw(raiz):
    """lake/raw mínimo: dos fuentes, una carpeta _fallidas y una .tmp-* (que no se sube)."""
    ficheros = {
        "yahoo/20260101T000000Z/AAA.json": b'{"chart": 1}',
        "yahoo/20260101T000000Z/BBB.json": b'{"chart": 2}',
        "finnhub/20260102T000000Z/AAA_2026-01-01.json": b"[]",
        "alphavantage/_fallidas/20260103T000000Z/X.json": b'{"Note": "cuota"}',
    }
    for relativa, datos in ficheros.items():
        path = raiz / relativa
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(datos)
    carpetas = {}
    for relativa, datos in ficheros.items():
        carpeta, nombre = relativa.rsplit("/", 1)
        carpetas.setdefault(carpeta, []).append({"file": nombre, "sha256": _sha(datos)})
    for carpeta, entradas in carpetas.items():
        nombre = "manifest_fallido.json" if "_fallidas" in carpeta else "manifest.json"
        (raiz / carpeta / nombre).write_text(json.dumps({"files": entradas}), encoding="utf-8")
    tmp = raiz / "yahoo" / ".tmp-20260104T000000Z"
    tmp.mkdir(parents=True)
    (tmp / "CCC.json").write_bytes(b"a medio escribir")
    return ficheros


def test_subir_verifica_y_es_idempotente(tmp_path):
    raw = tmp_path / "lake" / "raw"
    ficheros = crear_raw(raw)
    s3 = S3Falso()
    primero = storage.subir(s3, "b", raw, hilos=1)
    assert primero["ok"] and primero["estados"] == {"subido": 7}          # 4 datos + 3 manifiestos
    assert primero["ficheros_verificados_contra_manifiesto"] == 4 and primero["manifiestos"] == 3
    assert not any(".tmp-" in k for k in s3.objetos)
    clave = "raw/yahoo/20260101T000000Z/AAA.json"
    assert s3.objetos[clave]["meta"] == {"sha256": _sha(ficheros["yahoo/20260101T000000Z/AAA.json"])}
    # Segunda vez: nada se vuelve a subir (paginación de 2 en 2 incluida).
    segundo = storage.subir(s3, "b", raw, hilos=4)
    assert segundo["estados"] == {"ya_estaba": 7} and len(s3.puts) == 7
    assert segundo["huella_raw"] == primero["huella_raw"]


def test_subir_no_sube_nada_si_el_raw_local_no_cuadra(tmp_path):
    raw = tmp_path / "raw"
    crear_raw(raw)
    (raw / "yahoo/20260101T000000Z/BBB.json").write_bytes(b"alterado")
    s3 = S3Falso()
    with pytest.raises(storage.ErrorAlmacen, match="SHA-256 distinto"):
        storage.subir(s3, "b", raw, hilos=1)
    assert s3.puts == []


def test_subir_no_sobrescribe_un_objeto_distinto(tmp_path):
    raw = tmp_path / "raw"
    crear_raw(raw)
    s3 = S3Falso()
    s3.objetos["raw/yahoo/20260101T000000Z/AAA.json"] = {"body": b"otro", "meta": {"sha256": _sha(b"otro")}}
    resumen = storage.subir(s3, "b", raw, hilos=1)
    assert not resumen["ok"] and resumen["estados"]["conflicto"] == 1
    assert s3.objetos["raw/yahoo/20260101T000000Z/AAA.json"]["body"] == b"otro"


def test_restaurar_reproduce_el_raw_y_verifica(tmp_path):
    raw = tmp_path / "lake" / "raw"
    ficheros = crear_raw(raw)
    s3 = S3Falso()
    subida = storage.subir(s3, "b", raw, hilos=1)
    destino = tmp_path / "recuperado"
    resumen = storage.restaurar(s3, "b", destino, hilos=3)
    assert resumen["ok"] and resumen["estados"] == {"restaurado": 7}
    assert resumen["huella_raw"] == subida["huella_raw"]
    for relativa, datos in ficheros.items():
        assert (destino / "raw" / relativa).read_bytes() == datos
    assert not list(destino.rglob("*" + storage.SUFIJO_TEMPORAL))
    # Idempotente: lo que ya está con el mismo SHA-256 no se descarga otra vez.
    otra = storage.restaurar(s3, "b", destino, hilos=1)
    assert otra["estados"] == {"ya_estaba": 7} and otra["huella_raw"] == subida["huella_raw"]


def test_restaurar_rechaza_un_objeto_corrupto(tmp_path):
    raw = tmp_path / "raw"
    crear_raw(raw)
    s3 = S3Falso()
    storage.subir(s3, "b", raw, hilos=1)
    clave = "raw/yahoo/20260101T000000Z/BBB.json"
    s3.objetos[clave]["body"] = b"corrupto en el bucket"
    destino = tmp_path / "rec"
    resumen = storage.restaurar(s3, "b", destino, hilos=1)
    assert not resumen["ok"]
    assert [i["key"] for i in resumen["incidencias"]] == [clave]
    assert not (destino / "raw/yahoo/20260101T000000Z/BBB.json").exists()
    assert not list(destino.rglob("*" + storage.SUFIJO_TEMPORAL))


def test_restaurar_no_pisa_un_fichero_distinto(tmp_path):
    raw = tmp_path / "raw"
    crear_raw(raw)
    s3 = S3Falso()
    storage.subir(s3, "b", raw, hilos=1)
    destino = tmp_path / "rec"
    existente = destino / "raw/finnhub/20260102T000000Z/AAA_2026-01-01.json"
    existente.parent.mkdir(parents=True)
    existente.write_bytes(b"local distinto")
    resumen = storage.restaurar(s3, "b", destino, hilos=1)
    assert resumen["estados"]["conflicto"] == 1 and existente.read_bytes() == b"local distinto"


def test_reemplazar_reintenta_si_el_antivirus_bloquea(tmp_path, monkeypatch):
    origen, destino = tmp_path / "a.part", tmp_path / "a"
    origen.write_bytes(b"x")
    real, llamadas, esperas = storage.os.replace, [], []

    def replace_bloqueado(a, b):
        llamadas.append(1)
        if len(llamadas) < 3:
            raise PermissionError("en uso")
        real(a, b)

    monkeypatch.setattr(storage.os, "replace", replace_bloqueado)
    storage.reemplazar(origen, destino, dormir=esperas.append)
    assert destino.read_bytes() == b"x" and len(llamadas) == 3 and esperas == [0.5, 1.0]


def test_configuracion_nombra_variables_sin_valores():
    with pytest.raises(storage.ErrorAlmacen) as excinfo:
        storage.configuracion({"R2_ACCESS_KEY_ID": CLAVE, "R2_BUCKET": "b-ok"})
    mensaje = str(excinfo.value)
    assert "R2_ACCOUNT_ID" in mensaje and "R2_SECRET_ACCESS_KEY" in mensaje and CLAVE not in mensaje
    with pytest.raises(storage.ErrorAlmacen, match="32 caracteres"):
        storage.configuracion(dict(ENTORNO, R2_ACCOUNT_ID="corto"))
    texto = "fallo en https://{}.r2.cloudflarestorage.com con {} / {}".format(CUENTA, CLAVE, SECRETO)
    saneado = storage.sanear(texto, ENTORNO)
    assert CUENTA not in saneado and CLAVE not in saneado and SECRETO not in saneado


def test_cliente_real_con_stubber_endpoint_y_404():
    pytest.importorskip("boto3")
    from botocore.exceptions import ClientError
    from botocore.stub import Stubber

    cliente, bucket = storage.crear_cliente(ENTORNO)
    assert bucket == "bucket-de-prueba"
    assert cliente.meta.endpoint_url == "https://{}.r2.cloudflarestorage.com".format(CUENTA)
    assert cliente.meta.region_name == "auto"
    with Stubber(cliente) as stub:
        stub.add_response("list_objects_v2", {"Contents": [{"Key": "raw/a.json", "Size": 3}], "IsTruncated": True,
                                              "NextContinuationToken": "t"},
                          {"Bucket": bucket, "Prefix": "raw/"})
        stub.add_response("list_objects_v2", {"Contents": [{"Key": "raw/b.json", "Size": 4}], "IsTruncated": False},
                          {"Bucket": bucket, "Prefix": "raw/", "ContinuationToken": "t"})
        stub.add_client_error("head_object", service_error_code="404", http_status_code=404)
        objetos = storage.listar_objetos(cliente, bucket, "raw/")
        assert [o["key"] for o in objetos] == ["raw/a.json", "raw/b.json"]
        with pytest.raises(ClientError):
            cliente.head_object(Bucket=bucket, Key="raw/no-existe.json")
        stub.assert_no_pending_responses()


def test_por_prefijo_y_huella():
    objetos = [{"key": "raw/yahoo/x/a.json", "size": 3}, {"key": "raw/yahoo/y/b.json", "size": 2},
               {"key": "clean/prices/_delta_log/0.json", "size": 5}, {"key": "suelto", "size": 1}]
    assert storage.por_prefijo(objetos) == {"(raíz)": {"objetos": 1, "bytes": 1},
                                            "clean/prices/": {"objetos": 1, "bytes": 5},
                                            "raw/yahoo/": {"objetos": 2, "bytes": 5}}
    assert storage.huella({"b": "2", "a": "1"}) == storage.huella({"a": "1", "b": "2"})
    assert storage.huella({"a": "1"}) != storage.huella({"a": "2"})


def test_main_sin_credenciales_sale_con_1_y_sin_secretos(monkeypatch, capsys):
    for nombre in storage.VARIABLES:
        monkeypatch.delenv(nombre, raising=False)
    monkeypatch.setattr(storage, "cargar_env", lambda: None)
    assert storage.main(["listar"]) == 1
    assert "Faltan variables de entorno" in capsys.readouterr().err
