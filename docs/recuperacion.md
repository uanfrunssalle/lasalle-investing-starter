# Lake en Cloudflare R2: ubicación, escritura, lectura desde el ETL y recuperación

Ampliación de RA1 (almacenamiento en la nube). El lake local (`lake/`) sigue siendo la base del
proyecto; el bucket es una **copia completa y privada** que el ETL puede leer y escribir
directamente y desde la que se reconstruye todo si se pierde la copia local.

## 1. Ubicación

| Qué | Dónde |
|---|---|
| Servicio | Cloudflare R2 (almacenamiento de objetos compatible con S3; 10 GB-mes gratis, sin coste de salida) |
| Bucket | `lasalle-market-lake` (privado; nombre en la variable `R2_BUCKET`) |
| Raw (copia byte a byte de `lake/raw/`) | `raw/<fuente>/<descarga>/<fichero>` y su `manifest.json` (yahoo, estudio/yahoo, alphavantage, finnhub, marketaux, gdelt) |
| Clean (tabla Delta) | `clean/prices/` (particiones `year=/month=` + `_delta_log/`) |
| Curated (tabla Delta) | `curated/features/` (particiones `snapshot_date=` + `_delta_log/`) |
| Cuarentena (Parquet) | `quarantine/prices/` (particiones `download_id=`) |
| URI para Spark | `s3a://lasalle-market-lake` (`LAKE_URI`); el raw es `s3a://lasalle-market-lake/raw` |

El bucket reproduce la carpeta `lake/`: la misma ruta relativa en disco y en el bucket.

El raw de Finnhub, Marketaux, GDELT y Alpha Vantage **no se versiona en Git** (las condiciones
de esos proveedores no permiten redistribuirlo; en Git solo están sus manifiestos con URL,
fecha y SHA-256). El bucket privado es su copia de seguridad: sin él, esas descargas solo se
podrían repetir contra las API (y GDELT o las noticias de un día concreto podrían no ser
iguales).

## 2. Qué hace falta

1. Python con [uv](https://docs.astral.sh/uv/) (`uv sync`, incluye `boto3` en el grupo `dev`) y Docker.
2. Un fichero `.env` en la raíz del repo (nunca se sube a Git; plantilla en `.env.example`) con:

   | Variable | Contenido |
   |---|---|
   | `R2_ACCOUNT_ID` | ID de la cuenta de Cloudflare (32 caracteres hexadecimales) |
   | `R2_ACCESS_KEY_ID` | Access Key ID de un token de API de R2 con permiso *Object Read & Write* sobre el bucket |
   | `R2_SECRET_ACCESS_KEY` | Secret Access Key de ese token (Cloudflare solo la muestra una vez) |
   | `R2_BUCKET` | `lasalle-market-lake` |

   El endpoint se construye solo: `https://<R2_ACCOUNT_ID>.r2.cloudflarestorage.com`, región
   `auto`. Basta un token limitado al bucket: no necesita listar los buckets de la cuenta.
3. Red para la primera ejecución de Spark con R2: descarga `hadoop-aws 3.3.4` y
   `aws-java-sdk-bundle 1.12.262` de Maven Central a la caché `.work/ivy`.

Las claves nunca se imprimen ni se escriben en logs, evidencias o `quality.json`: `storage.py`
sanea los mensajes de error y Spark las lee de `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`
(`EnvironmentVariableCredentialsProvider`), que `compose.yaml` rellena desde las variables R2_*;
no entran en la configuración de Spark.

## 3. Escritura: subir el raw al bucket

```bash
uv run python storage.py subir          # lake/raw/** -> raw/**
uv run python storage.py listar         # objetos y bytes por prefijo
```

`subir` comprueba **antes de subir nada** que cada fichero local coincide con el SHA-256 de su
manifiesto (si uno no coincide, no sube ninguno). Cada objeto se envía con `Content-MD5` (R2
rechaza el PUT si los bytes llegan dañados) y con su SHA-256 en los metadatos
(`x-amz-meta-sha256`); después se comprueba con HEAD. Es idempotente: lo que ya está con el
mismo SHA-256 no se vuelve a subir, y un objeto con otro contenido **no se sobrescribe** (el
raw solo se añade). Las carpetas ocultas `.tmp-*` (descargas a medio escribir) no se suben.

## 4. Lectura desde el ETL: el ETL contra el bucket

```bash
# Git Bash en Windows: export MSYS_NO_PATHCONV=1
docker compose run --rm etl-r2 --master "local[2]" /workspace/etl_spark.py --output-root /workspace/.work/r2/etl
```

Con `LAKE_URI=s3a://<R2_BUCKET>` (lo pone el servicio `etl-r2`):

- el raw se lee **del bucket**: Spark lista `s3a://…/raw/yahoo/` con el FileSystem de Hadoop,
  calcula el SHA-256 de cada fichero con `binaryFile` + `sha2` y lo compara con el manifiesto
  antes de parsear el JSON (si no coincide: `raw_sha_mismatch`, no se escribe nada);
- clean y curated se escriben como tablas Delta en `s3a://…/clean/prices` y
  `s3a://…/curated/features`, y la cuarentena en `s3a://…/quarantine/prices`;
- `features.csv` y `reports/quality.json` se escriben en local (en `--output-root`), porque los
  lee `publish.py`. `quality.json` indica `lake_uri`, `raw_uri` y las rutas `s3a://` escritas.

Sin `--output-root` escribe el `features.csv` y el `quality.json` del repo, igual que el
servicio `etl`.

## 5. Recuperación (pérdida de la copia local)

El raw es la fuente de verdad: clean, curated y `features.csv` se regeneran con el ETL. Pasos:

```bash
# 1. Restaurar el raw del bucket a una carpeta vacía que hace de lake/ (verifica SHA-256)
uv run python storage.py restaurar --destino .work/recuperacion/lake

# 2. Regenerar clean, curated, cuarentena, features.csv y quality.json con el ETL
docker compose run --rm etl --master "local[2]" /workspace/etl_spark.py \
    --raw-root /workspace/.work/recuperacion/lake/raw --output-root /workspace/.work/recuperacion

# 3. Comprobar que es lo mismo: SHA-256 de features.csv y huella del lake
sha256sum .work/recuperacion/lake/curated/features.csv lake/curated/features.csv
docker compose run --rm -T etl --master "local[1]" /workspace/scripts/huella_lake.py \
    --root /workspace/.work/recuperacion --salida /workspace/.work/recuperacion/huella.json
```

`restaurar` descarga primero los manifiestos y después cada fichero, calcula su SHA-256 mientras
lo descarga y solo lo mueve a su sitio si coincide con el manifiesto (los propios manifiestos se
comprueban con `x-amz-meta-sha256`). La escritura es fichero temporal + rename, con reintentos
si el antivirus de Windows bloquea el fichero un momento. Es idempotente y no pisa un fichero
existente que sea distinto. Al final imprime la `huella_raw` (SHA-256 de la lista ordenada
`<fichero> <sha256>`), que debe ser la misma que dio `subir`.

**Para recuperar el lake del repo** (no solo una carpeta de prueba): restaurar con
`--destino lake` (solo añade los ficheros que falten y verifica los que ya estén) y ejecutar
`docker compose run --rm etl`. También se pueden leer las tablas Delta directamente del bucket
(`etl-r2`) sin restaurar nada.

La prueba de recuperación real (con tiempos y SHA-256) está en
[`docs/evidencias/2026-11-27_r2/`](evidencias/2026-11-27_r2/).
