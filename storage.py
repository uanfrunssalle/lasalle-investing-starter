"""Copia del lake en Cloudflare R2 (almacenamiento de objetos compatible con S3) con boto3.

El bucket reproduce la carpeta lake/ local: lake/raw/<fuente>/<descarga>/<fichero> se guarda
con la clave raw/<fuente>/<descarga>/<fichero> (y el ETL con LAKE_URI=s3a://<bucket> escribe
clean/, curated/ y quarantine/ al lado). Incluye el raw de Finnhub, Marketaux, GDELT y Alpha
Vantage, que no se versiona en Git porque sus condiciones no permiten redistribuirlo: el bucket
es privado y es la copia de seguridad de ese raw.

Órdenes (se ejecutan en local con uv; ver docs/recuperacion.md):

    uv run python storage.py subir                      # lake/raw/** -> raw/** (idempotente)
    uv run python storage.py listar [--prefijo raw/]    # objetos, tamaños y resumen por prefijo
    uv run python storage.py restaurar --destino DIR    # raw/** del bucket -> DIR/raw/**

Integridad:
* subir: antes de subir nada se comprueba el SHA-256 de cada fichero local contra su
  manifiesto; si alguno no coincide, no se sube ninguno. Cada objeto lleva su SHA-256 en los
  metadatos (x-amz-meta-sha256) y se envía con Content-MD5: R2 rechaza el PUT si los bytes no
  llegan íntegros. Después se comprueba (HEAD) que el objeto tiene el tamaño y el SHA-256
  esperados. Un objeto que ya está con el mismo SHA-256 no se vuelve a subir; uno que está con
  otro SHA-256 NO se sobrescribe (el raw solo se añade) y se informa como conflicto.
* restaurar: se descargan primero los manifiestos y después cada fichero, calculando su
  SHA-256 mientras se descarga; se compara con el manifiesto (o, para los propios manifiestos,
  con x-amz-meta-sha256). Solo si coincide se mueve a su sitio (fichero temporal + rename,
  con reintentos por el antivirus de Windows). Un fichero que ya existe en el destino con el
  mismo SHA-256 no se descarga; si existe con otro, no se sobrescribe.
* huella_raw: SHA-256 de la lista ordenada "<clave> <sha256>" de todos los ficheros. Si la
  huella de subir (lake/raw local) y la de restaurar coinciden, el raw recuperado es idéntico.

Variables (en .env o en el entorno; nunca se imprimen ni se escriben sus valores):
R2_ACCOUNT_ID, R2_ACCESS_KEY_ID, R2_SECRET_ACCESS_KEY y R2_BUCKET.
Compatible con Python 3.8.
"""
import argparse
import base64
import hashlib
import json
import os
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent
VARIABLES = ("R2_ACCOUNT_ID", "R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY", "R2_BUCKET")
SECRETAS = ("R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY", "R2_ACCOUNT_ID")
PREFIJO_RAW = "raw"
META_SHA = "sha256"               # boto3 lo envía como cabecera x-amz-meta-sha256
TROZO = 1024 * 1024
HILOS = 8
SUFIJO_TEMPORAL = ".part-restaurar"
TIPOS = {".json": "application/json", ".zip": "application/zip", ".csv": "text/csv"}


class ErrorAlmacen(RuntimeError):
    """Error de configuración o de integridad (el mensaje nunca contiene credenciales)."""


# --------------------------------------------------------------------------- configuración

def cargar_env(path=ROOT / ".env"):
    """Carga KEY=VALOR de .env sin pisar las variables ya definidas en el entorno."""
    path = Path(path)
    if not path.exists():
        return
    for linea in path.read_text(encoding="utf-8").splitlines():
        linea = linea.strip()
        if not linea or linea.startswith("#") or "=" not in linea:
            continue
        nombre, valor = linea.split("=", 1)
        valor = valor.strip().strip('"').strip("'")
        if valor:
            os.environ.setdefault(nombre.strip(), valor)


def configuracion(entorno=None):
    """Devuelve (endpoint, bucket, access_key, secret) desde el entorno. Si falta algo, el
    error solo nombra las variables, nunca su valor."""
    entorno = os.environ if entorno is None else entorno
    valores = {n: (entorno.get(n) or "").strip() for n in VARIABLES}
    faltan = [n for n in VARIABLES if not valores[n]]
    if faltan:
        raise ErrorAlmacen("Faltan variables de entorno: " + ", ".join(faltan) + " (ver .env.example).")
    if not re.fullmatch(r"[0-9a-fA-F]{32}", valores["R2_ACCOUNT_ID"]):
        raise ErrorAlmacen("R2_ACCOUNT_ID debe ser el identificador de cuenta de Cloudflare (32 caracteres hexadecimales).")
    if not re.fullmatch(r"[a-z0-9][a-z0-9.\-]{1,61}[a-z0-9]", valores["R2_BUCKET"]):
        raise ErrorAlmacen("R2_BUCKET no es un nombre de bucket válido.")
    endpoint = "https://{}.r2.cloudflarestorage.com".format(valores["R2_ACCOUNT_ID"].lower())
    return endpoint, valores["R2_BUCKET"], valores["R2_ACCESS_KEY_ID"], valores["R2_SECRET_ACCESS_KEY"]


def crear_cliente(entorno=None):
    """Cliente S3 de boto3 apuntando a R2 (región "auto", firma v4). No abre conexiones.
    Los checksums automáticos de boto3 >= 1.36 se limitan a "when_required" por
    compatibilidad con servicios S3 no AWS; la integridad se comprueba con Content-MD5 y SHA-256."""
    import boto3
    from botocore.config import Config

    endpoint, bucket, clave, secreto = configuracion(entorno)
    cliente = boto3.client(
        "s3", endpoint_url=endpoint, region_name="auto",
        aws_access_key_id=clave, aws_secret_access_key=secreto,
        config=Config(signature_version="s3v4", retries={"max_attempts": 5, "mode": "standard"},
                      request_checksum_calculation="when_required",
                      response_checksum_validation="when_required"))
    return cliente, bucket


def sanear(texto, entorno=None):
    """Quita de un mensaje cualquier valor de las variables secretas (y el endpoint)."""
    entorno = os.environ if entorno is None else entorno
    texto = str(texto)
    for nombre in SECRETAS:
        valor = (entorno.get(nombre) or "").strip()
        if len(valor) >= 4:
            texto = texto.replace(valor, "***").replace(valor.lower(), "***")
    return re.sub(r"https://[0-9a-fA-F]{32}\.r2\.cloudflarestorage\.com", "https://***.r2.cloudflarestorage.com", texto)


# --------------------------------------------------------------------------- utilidades

def sumas(path):
    """(sha256, md5, bytes) de un fichero, leyendo por trozos."""
    sha, md5, total = hashlib.sha256(), hashlib.md5(), 0
    with open(path, "rb") as fichero:
        for trozo in iter(lambda: fichero.read(TROZO), b""):
            sha.update(trozo)
            md5.update(trozo)
            total += len(trozo)
    return sha.hexdigest(), md5.hexdigest(), total


def huella(pares):
    """SHA-256 de las líneas "<clave> <sha256>" ordenadas: resume un conjunto de ficheros."""
    h = hashlib.sha256()
    for clave, valor in sorted(pares.items()):
        h.update("{} {}\n".format(clave, valor).encode("utf-8"))
    return h.hexdigest()


def es_manifiesto(nombre):
    base = nombre.rsplit("/", 1)[-1]
    return base.startswith("manifest") and base.endswith(".json")


def esperados(manifiestos):
    """{ruta relativa del fichero: sha256} declarado en los manifiestos.
    ``manifiestos``: {ruta relativa del manifiesto (con '/'): bytes}."""
    salida = {}
    for nombre, contenido in sorted(manifiestos.items()):
        carpeta = nombre.rsplit("/", 1)[0] if "/" in nombre else ""
        documento = json.loads(contenido.decode("utf-8"))
        for entrada in documento.get("files", []):
            ruta = (carpeta + "/" if carpeta else "") + entrada["file"]
            sha = entrada.get("sha256")
            if not sha:
                raise ErrorAlmacen("El manifiesto {} no declara el SHA-256 de {}.".format(nombre, entrada["file"]))
            if salida.get(ruta, sha) != sha:
                raise ErrorAlmacen("Dos manifiestos declaran SHA-256 distintos para {}.".format(ruta))
            salida[ruta] = sha
    return salida


def reemplazar(origen, destino, intentos=10, dormir=time.sleep):
    """os.replace con reintentos: en Windows el antivirus puede bloquear un momento el
    fichero recién escrito (PermissionError)."""
    for intento in range(1, intentos + 1):
        try:
            os.replace(str(origen), str(destino))
            return
        except PermissionError:
            if intento == intentos:
                raise
            dormir(0.5 * intento)


def listar_objetos(cliente, bucket, prefijo=""):
    """Todos los objetos bajo ``prefijo`` (ListObjectsV2 paginado): [{key, size, etag, last_modified}]."""
    objetos, token = [], None
    while True:
        argumentos = {"Bucket": bucket, "Prefix": prefijo}
        if token:
            argumentos["ContinuationToken"] = token
        respuesta = cliente.list_objects_v2(**argumentos)
        for o in respuesta.get("Contents", []):
            fecha = o.get("LastModified")
            objetos.append({"key": o["Key"], "size": int(o["Size"]), "etag": str(o.get("ETag", "")).strip('"'),
                            "last_modified": fecha.isoformat() if hasattr(fecha, "isoformat") else fecha})
        if not respuesta.get("IsTruncated"):
            return objetos
        token = respuesta["NextContinuationToken"]


def por_prefijo(objetos, niveles=2):
    """Número de objetos y bytes por los primeros ``niveles`` segmentos de la clave."""
    resumen = {}
    for o in objetos:
        partes = o["key"].split("/")
        clave = "/".join(partes[:min(niveles, len(partes) - 1)]) + "/" if len(partes) > 1 else "(raíz)"
        actual = resumen.setdefault(clave, {"objetos": 0, "bytes": 0})
        actual["objetos"] += 1
        actual["bytes"] += o["size"]
    return dict(sorted(resumen.items()))


def _paralelo(funcion, elementos, hilos=HILOS):
    if hilos <= 1 or len(elementos) <= 1:
        return [funcion(e) for e in elementos]
    with ThreadPoolExecutor(max_workers=hilos) as pool:
        return list(pool.map(funcion, elementos))


def _codigo_error(error):
    respuesta = getattr(error, "response", None) or {}
    return str((respuesta.get("Error") or {}).get("Code", ""))


# --------------------------------------------------------------------------- subir

def ficheros_locales(origen):
    """Ficheros de ``origen`` (rutas relativas con '/'), sin carpetas ocultas como .tmp-<run>
    (descargas a medio escribir)."""
    origen = Path(origen)
    salida = {}
    for path in sorted(origen.rglob("*")):
        relativa = path.relative_to(origen).as_posix()
        if path.is_file() and not any(p.startswith(".") for p in relativa.split("/")):
            salida[relativa] = path
    return salida


def subir(cliente, bucket, origen=ROOT / "lake" / "raw", prefijo=PREFIJO_RAW, hilos=HILOS):
    """Sube ``origen`` a ``<prefijo>/...`` verificando el SHA-256 contra los manifiestos.
    Devuelve un resumen (sin credenciales)."""
    inicio = time.monotonic()
    locales = ficheros_locales(origen)
    if not locales:
        raise ErrorAlmacen("No hay ficheros en {}.".format(origen))
    declarados = esperados({r: p.read_bytes() for r, p in locales.items() if es_manifiesto(r)})
    faltan = sorted(set(declarados) - set(locales))
    sin_manifiesto = sorted(r for r in locales if r not in declarados and not es_manifiesto(r))
    calculadas = {r: sumas(p) for r, p in locales.items()}
    distintos = sorted(r for r, sha in declarados.items() if r in calculadas and calculadas[r][0] != sha)
    if faltan or sin_manifiesto or distintos:
        # Raw local incompleto o alterado: no se sube nada.
        raise ErrorAlmacen("El raw local no coincide con sus manifiestos (no se sube nada). "
                           "Faltan: {}; sin manifiesto: {}; SHA-256 distinto: {}.".format(
                               faltan[:5] or "-", sin_manifiesto[:5] or "-", distintos[:5] or "-"))
    prefijo = prefijo.strip("/")
    existentes = {o["key"]: o for o in listar_objetos(cliente, bucket, prefijo + "/")}

    def procesar(relativa):
        sha, md5, tamano = calculadas[relativa]
        clave = prefijo + "/" + relativa
        if clave in existentes:
            meta = cliente.head_object(Bucket=bucket, Key=clave)
            remoto = (meta.get("Metadata") or {}).get(META_SHA)
            if remoto == sha and int(meta["ContentLength"]) == tamano:
                return {"key": clave, "estado": "ya_estaba", "bytes": tamano, "sha256": sha}
            return {"key": clave, "estado": "conflicto", "bytes": tamano, "sha256": sha,
                    "detalle": "existe con otro SHA-256 o tamaño; no se sobrescribe"}
        with open(locales[relativa], "rb") as cuerpo:
            respuesta = cliente.put_object(
                Bucket=bucket, Key=clave, Body=cuerpo,
                ContentMD5=base64.b64encode(bytes.fromhex(md5)).decode("ascii"),
                ContentType=TIPOS.get(Path(relativa).suffix.lower(), "application/octet-stream"),
                Metadata={META_SHA: sha})
        meta = cliente.head_object(Bucket=bucket, Key=clave)
        etag = str(respuesta.get("ETag", "")).strip('"')
        correcto = ((meta.get("Metadata") or {}).get(META_SHA) == sha and int(meta["ContentLength"]) == tamano
                    and (not etag or etag == md5))
        return {"key": clave, "estado": "subido" if correcto else "error", "bytes": tamano, "sha256": sha,
                **({} if correcto else {"detalle": "el objeto subido no tiene el tamaño/SHA-256/MD5 esperado"})}

    resultados = _paralelo(procesar, sorted(locales), hilos)
    return _resumen("subir", bucket, prefijo, resultados, inicio,
                    huella_raw=huella({r: calculadas[r][0] for r in locales}),
                    origen=_mostrar(origen), manifiestos=sum(1 for r in locales if es_manifiesto(r)),
                    ficheros_verificados_contra_manifiesto=len(declarados))


# --------------------------------------------------------------------------- restaurar

def _descargar(cliente, bucket, clave, destino):
    """Descarga ``clave`` a ``destino`` + SUFIJO_TEMPORAL. Devuelve (sha256, bytes, sha de metadatos)."""
    destino.parent.mkdir(parents=True, exist_ok=True)
    temporal = destino.with_name(destino.name + SUFIJO_TEMPORAL)
    respuesta = cliente.get_object(Bucket=bucket, Key=clave)
    sha, total = hashlib.sha256(), 0
    cuerpo = respuesta["Body"]
    try:
        with open(temporal, "wb") as salida:
            for trozo in iter(lambda: cuerpo.read(TROZO), b""):
                sha.update(trozo)
                total += len(trozo)
                salida.write(trozo)
    finally:
        cuerpo.close()
    return temporal, sha.hexdigest(), total, (respuesta.get("Metadata") or {}).get(META_SHA)


def restaurar(cliente, bucket, destino, prefijo=PREFIJO_RAW, hilos=HILOS):
    """Descarga ``<prefijo>/**`` a ``destino/<prefijo>/**`` verificando cada fichero contra su
    manifiesto. ``destino`` hace de carpeta lake/ (raw/ queda dentro)."""
    inicio = time.monotonic()
    destino = Path(destino)
    prefijo = prefijo.strip("/")
    objetos = [o for o in listar_objetos(cliente, bucket, prefijo + "/") if not o["key"].endswith("/")]
    if not objetos:
        raise ErrorAlmacen("El bucket no tiene objetos bajo {}/.".format(prefijo))
    relativa = {o["key"]: o["key"][len(prefijo) + 1:] for o in objetos}

    # 1) Manifiestos: a memoria, verificados con su x-amz-meta-sha256.
    manifiestos, errores = {}, []
    for o in objetos:
        if es_manifiesto(o["key"]):
            respuesta = cliente.get_object(Bucket=bucket, Key=o["key"])
            contenido = respuesta["Body"].read()
            sha = hashlib.sha256(contenido).hexdigest()
            if sha != (respuesta.get("Metadata") or {}).get(META_SHA):
                errores.append(o["key"])
            manifiestos[relativa[o["key"]]] = contenido
    if errores:
        raise ErrorAlmacen("Manifiestos con SHA-256 distinto de sus metadatos: {}.".format(errores[:5]))
    declarados = esperados(manifiestos)
    sin_manifiesto = sorted(r for r in relativa.values() if r not in declarados and not es_manifiesto(r))
    faltan = sorted(set(declarados) - set(relativa.values()))
    if sin_manifiesto or faltan:
        raise ErrorAlmacen("El bucket no coincide con los manifiestos. Sin manifiesto: {}; faltan: {}.".format(
            sin_manifiesto[:5] or "-", faltan[:5] or "-"))

    def procesar(objeto):
        clave = objeto["key"]
        rel = relativa[clave]
        final = destino / prefijo / Path(*rel.split("/"))
        if rel in manifiestos:
            esperado = hashlib.sha256(manifiestos[rel]).hexdigest()
        else:
            esperado = declarados[rel]
        if final.exists():
            actual = sumas(final)[0]
            if actual == esperado:
                return {"key": clave, "estado": "ya_estaba", "bytes": objeto["size"], "sha256": actual}
            return {"key": clave, "estado": "conflicto", "bytes": objeto["size"], "sha256": actual,
                    "detalle": "existe en el destino con otro SHA-256; no se sobrescribe"}
        temporal, sha, total, sha_meta = _descargar(cliente, bucket, clave, final)
        if sha != esperado or (sha_meta and sha_meta != sha):
            temporal.unlink()
            return {"key": clave, "estado": "error", "bytes": total, "sha256": sha,
                    "detalle": "SHA-256 descargado distinto del manifiesto/metadatos"}
        reemplazar(temporal, final)
        return {"key": clave, "estado": "restaurado", "bytes": total, "sha256": sha}

    resultados = _paralelo(procesar, objetos, hilos)
    pares = {relativa[r["key"]]: r["sha256"] for r in resultados}
    return _resumen("restaurar", bucket, prefijo, resultados, inicio, huella_raw=huella(pares),
                    destino=_mostrar(destino), manifiestos=len(manifiestos),
                    ficheros_verificados_contra_manifiesto=len(declarados))


# --------------------------------------------------------------------------- informes

def _mostrar(path):
    path = Path(path).resolve()
    try:
        return path.relative_to(ROOT).as_posix()
    except ValueError:
        return path.as_posix()


def _resumen(orden, bucket, prefijo, resultados, inicio, **extra):
    estados = {}
    for r in resultados:
        estados[r["estado"]] = estados.get(r["estado"], 0) + 1
    resumen = {"orden": orden, "bucket": bucket, "prefijo": prefijo + "/",
               "fecha": datetime.now(timezone.utc).isoformat(timespec="seconds"),
               "objetos": len(resultados), "bytes": sum(r["bytes"] for r in resultados),
               "estados": dict(sorted(estados.items())),
               "segundos": round(time.monotonic() - inicio, 2)}
    resumen.update(extra)
    resumen["incidencias"] = [r for r in resultados if r["estado"] in ("conflicto", "error")]
    resumen["ok"] = not resumen["incidencias"]
    resumen["detalle"] = sorted(resultados, key=lambda r: r["key"])
    return resumen


def listado(cliente, bucket, prefijo=""):
    objetos = listar_objetos(cliente, bucket, prefijo)
    return {"bucket": bucket, "prefijo": prefijo or "(todo)",
            "fecha": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "objetos": len(objetos), "bytes": sum(o["size"] for o in objetos),
            "por_prefijo": por_prefijo(objetos), "detalle": objetos}


def imprimir(resumen, detalle=False):
    """Resumen legible en la consola (sin credenciales)."""
    copia = {k: v for k, v in resumen.items() if k != "detalle" or detalle}
    print(json.dumps(copia, ensure_ascii=False, indent=2))


def guardar(resumen, path):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(resumen, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def main(argv=None):
    parser = argparse.ArgumentParser(description="Copia del lake en Cloudflare R2 (subir, listar, restaurar).")
    sub = parser.add_subparsers(dest="orden", required=True)
    p_subir = sub.add_parser("subir", help="sube lake/raw/** a raw/** verificando SHA-256 (idempotente)")
    p_subir.add_argument("--origen", type=Path, default=ROOT / "lake" / "raw")
    p_listar = sub.add_parser("listar", help="lista los objetos del bucket")
    p_listar.add_argument("--prefijo", default="")
    p_listar.add_argument("--detalle", action="store_true", help="muestra también cada objeto")
    p_rest = sub.add_parser("restaurar", help="descarga raw/** a <destino>/raw/** verificando SHA-256")
    p_rest.add_argument("--destino", type=Path, required=True, help="carpeta que hace de lake/ (p. ej. .work/recuperacion/lake)")
    for p in (p_subir, p_listar, p_rest):
        p.add_argument("--json", type=Path, help="guarda el resumen completo en este fichero")
    args = parser.parse_args(argv)
    cargar_env()
    try:
        cliente, bucket = crear_cliente()
        if args.orden == "subir":
            resumen = subir(cliente, bucket, args.origen)
        elif args.orden == "restaurar":
            resumen = restaurar(cliente, bucket, args.destino)
        else:
            resumen = listado(cliente, bucket, args.prefijo)
    except Exception as error:   # botocore incluye a veces la URL del endpoint: se sanea
        print("storage.py {}: {}: {}".format(args.orden, type(error).__name__, sanear(error)), file=sys.stderr)
        return 1
    if args.json:
        guardar(resumen, args.json)
    imprimir(resumen, detalle=getattr(args, "detalle", False))
    return 0 if resumen.get("ok", True) else 1


if __name__ == "__main__":
    sys.exit(main())
