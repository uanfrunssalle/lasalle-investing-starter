# Data Lake

Este documento explica cómo está organizado el Data Lake del proyecto: zonas, árbol real, formatos, particiones (con tiempos medidos), manifiestos y linaje, cuarentena, convenciones de carpetas, qué se versiona en Git y dónde vive el lake (local y nube). El detalle columna a columna está en [diccionario_datos.md](diccionario_datos.md).

## 1. Zonas

| Zona | Carpeta | Qué contiene | Quién escribe | Regla |
|---|---|---|---|---|
| **raw** | `lake/raw/<fuente>/<run>/` | Respuesta **literal** del proveedor (JSON, ZIP) + `manifest.json` (URL, fecha, SHA-256) | `download.py`, `fuentes.py` | Inmutable: solo se añaden carpetas nuevas. Nunca se edita ni se borra un fichero. |
| **clean** | `lake/clean/<tabla>/` | Datos tipados, validados y deduplicados, con linaje hasta el raw | `etl_spark.py` (precios), `etl_eventos.py` (eventos) | Se reconstruye desde **todo** el raw: reprocesar no duplica. |
| **quarantine** | `lake/quarantine/prices/` | Filas de precios rechazadas por calidad, con su motivo (`reason`) | `quality.write_quarantine` (desde `etl_spark.py`) | Sobrescritura completa en cada ejecución. |
| **curated** | `lake/curated/<tabla>/` y `lake/curated/features.csv` | Señales listas para usar: `features` (historial por fotografía), `features.csv` (entrada del publicador), `event_features` | `etl_spark.py`, `etl_eventos.py` | `features` conserva las fotografías anteriores; el CSV solo la actual. |

Fuera del lake, pero parte del recorrido: `reports/quality.json` y `reports/quality_eventos.json` (recuentos y controles de cada ejecución) y `artifacts/predictions.json` (lo genera solo `publish.py`).

Los errores del proveedor **nunca** se corrigen en raw: se corrigen en la transformación (rechazo a cuarentena, marca en `quality_flags` o sustitución por una descarga más reciente) y el resultado se escribe en clean/curated.

## 2. Árbol real (27/11/2026)

```text
lake/
├── raw/
│   ├── yahoo/                                   precios (fuente principal)
│   │   ├── 20261023T182525773928Z/              10 JSON + manifest.json (snapshot del enunciado)
│   │   └── 20261126T150351205100Z/              13 JSON + manifest.json (universo propio, 2021-01 → 2026-11)
│   ├── estudio/yahoo/20261126T163113523367Z/    8 JSON + manifest.json (instrumentos del estudio de patrones)
│   ├── alphavantage/
│   │   ├── 20261126T163546377453Z/              10 JSON + manifest.json (validación cruzada de precios)
│   │   └── _fallidas/<run>/                     2 intentos fallidos (cuota agotada) con manifest_fallido.json
│   ├── finnhub/
│   │   ├── 20261126T163709945993Z/              11 JSON + manifest.json (calendario de resultados)
│   │   └── 20261126T163735417596Z/              210 JSON + manifest.json (noticias, un fichero por ticker y día)
│   ├── marketaux/20261126T163735442987Z/ y 20261126T163817873234Z/   noticias de Europa
│   └── gdelt/20261126T163923541656Z/            7 ZIP diarios + md5sums + manifest.json (~43 MB)
├── clean/
│   ├── prices/            year=AAAA/month=M/     Delta Lake (ver apartado 9)
│   ├── news/              source=finnhub|marketaux/
│   ├── earnings/          (sin partición)
│   ├── geo_events/        date_added=AAAA-MM-DD/
│   └── prices.csv         vista ligera de clean/prices que exporta el ETL (cierre, moneda y linaje al raw)
├── quarantine/
│   └── prices/            download_id=<run>/
└── curated/
    ├── features/          snapshot_date=AAAA-MM-DD/   Delta Lake (ver apartado 9)
    ├── event_features/    (sin partición)
    └── features.csv       fotografía actual: entrada de publish.py
```

Tamaños y recuentos actuales:

| Tabla | Filas | Ficheros Parquet | Carpetas de partición | Tamaño |
|---|---:|---:|---:|---:|
| `clean/prices` | 19.394 | 71 en la versión actual | 71 (`year`/`month`, 2021-01 → 2026-11) | 1,4 MB (versión actual) |
| `quarantine/prices` | 1 | 1 | 1 | 18 KB |
| `curated/features` | 13 (1 fotografía: 2026-11-25) | 1 en la versión actual | 1 por `snapshot_date` | 4 KB (versión actual) |
| `clean/news` | 13.720 | 8 | 2 | 1,9 MB |
| `clean/earnings` | 28 | 4 | — | 41 KB |
| `clean/geo_events` | 7.232 | 28 | 7 | 0,9 MB |
| `curated/event_features` | 390 | 4 | — | 41 KB |

(Filas, ficheros y tamaños leídos con Spark el 27/11/2026: `DESCRIBE DETAIL` en las tablas Delta e `inputFiles()` en las Parquet; las filas coinciden con `reports/quality.json` y `reports/quality_eventos.json`. En una tabla Delta la carpeta guarda también los ficheros de versiones anteriores hasta que se ejecuta `VACUUM`: por eso en disco hay más `part-*.parquet` que los de la versión actual.)

## 3. Formatos y por qué

| Dónde | Formato | Por qué |
|---|---|---|
| raw | El del proveedor, **sin tocar** (JSON de Yahoo/Finnhub/Marketaux/Alpha Vantage, ZIP con TSV de GDELT) | Es la fuente de verdad: con los bytes originales y su SHA-256 se puede repetir cualquier transformación y demostrar que nada se ha alterado. |
| raw · manifiesto | JSON (`manifest.json`) | Legible por personas y por el ETL; registra URL (con la clave enmascarada `***`), fecha de descarga, SHA-256, parámetros pedidos y avisos. |
| clean / curated / quarantine | **Parquet** (columnar, comprimido con Snappy, con esquema) | Spark lee solo las columnas que necesita y salta grupos de filas con las estadísticas min/max; los tipos (`date`, `double`, `array<string>`) se conservan; ocupa mucho menos que el JSON. Es el formato estándar de un lake. |
| clean/prices y curated/features | **Delta Lake** (Parquet + `_delta_log/`) | Añade transacciones ACID, `MERGE` por clave e historial con *time travel* (ampliación del apartado 7 del enunciado). Ver apartado 9. |
| curated/features.csv | CSV (UTF-8, `,`, cabecera) | Es el contrato con `publish.py`: pequeño (13 filas), legible y verificable con su SHA-256 en `quality.json`. |

Se ha descartado guardar clean en CSV o JSON: no tienen tipos (las fechas y los nulos se interpretan al leer), ocupan más y obligan a leer todas las columnas.

## 4. Particiones y por qué (con tiempos medidos)

### 4.1 Criterio

Una partición es una carpeta `columna=valor/`. Cuando una consulta filtra por esa columna, Spark **no abre** las carpetas que no coinciden (poda de particiones). A cambio, cada partición es al menos un fichero más: más ficheros pequeños, más metadatos que listar y más cabeceras Parquet que leer. La regla práctica es particionar por la columna por la que más se filtra **y** que deja ficheros de un tamaño razonable (en sistemas grandes, de decenas o cientos de MB).

| Tabla | Partición | Motivo |
|---|---|---|
| `clean/prices` | `year`, `month` | El uso natural es temporal: recalcular un periodo, revisar un mes concreto, añadir sesiones nuevas cada semana sin tocar el histórico. Con Delta, el `MERGE` semanal solo reescribe los ficheros del mes que cambia. |
| `quarantine/prices` | `download_id` | La pregunta típica es «¿qué se rechazó de esta descarga?»: cada carpeta corresponde a un raw. |
| `curated/features` | `snapshot_date` | Cada ejecución escribe una fotografía; Delta con `replaceWhere` sustituye solo la suya y conserva el historial. |
| `clean/news` | `source` | Separa los proveedores (Finnhub con 13.675 noticias, Marketaux con 45), que tienen columnas con distinto significado (`sentiment` solo en Marketaux). |
| `clean/geo_events` | `date_added` | Un fichero GDELT por día: cada partición es una descarga diaria y la señal usa ventanas de 7 días. |
| `clean/earnings`, `curated/event_features` | ninguna | 28 y 390 filas: particionar solo añadiría ficheros. |

### 4.2 Comparativa medida

Se ha medido con `scripts/benchmark_particiones.py` (resultado completo en [`reports/benchmark_particiones.json`](../reports/benchmark_particiones.json) y tabla generada en [`reports/benchmark_particiones.md`](../reports/benchmark_particiones.md)):

```bash
# Git Bash en Windows: MSYS_NO_PATHCONV=1 delante
docker compose run --rm etl --master "local[2]" --driver-memory 2g /workspace/scripts/benchmark_particiones.py
```

**Método.**

- **Datos:** (1) `clean/prices` tal como está en el lake (tabla Delta, versión actual): 19.394 filas. (2) Para tener un volumen en el que el tamaño pese algo, **todos** los eventos GDELT de los 7 ZIP del raw (no solo los 7.232 de conflicto que guarda `clean/geo_events`): 713.859 filas, 12 columnas.
- **Variantes** (Parquet, escritas en `.work/benchmark/`, ignorada por Git): sin particionar (1 fichero), por `year`/`month` (la actual), por `ticker` y por `year`; en GDELT, sin particionar, por `date_added` (la actual) y por `actor1_country` (columna de cardinalidad alta).
- **Consultas típicas:** (a) un mes de todos los tickers (2025-06), (b) todo el histórico de un ticker (NVDA), (c) sus últimas 60 sesiones, (d) recuento total. En GDELT: un día, un país, el filtro real de conflicto y el recuento.
- **Medición:** cada repetición crea el DataFrame desde cero (`spark.read.parquet`, que incluye listar ficheros y podar particiones), ejecuta la consulta y la materializa con `collect()`. 1 ronda de calentamiento + **5 medidas**, con las variantes intercaladas y en orden rotado; se da la **mediana**. Se comprueba que todas las variantes devuelven el mismo resultado y que tienen las mismas filas que el origen. Los ficheros leídos salen de las métricas del plan físico de Spark (`numFiles` del scan), no de una estimación.
- **Dos ubicaciones:** la carpeta del repositorio montada en el contenedor (**así trabaja el ETL** en Windows con Docker Desktop) y el disco interno del contenedor (`/tmp`, ext4), para separar el efecto del particionado del coste de cada operación de fichero en el montaje.
- **Entorno:** Spark 3.5.6, `local[2]`, Python 3.8.10, Docker Desktop sobre WSL2, 27/11/2026. Duración total: 11 minutos.

**Precios (`clean/prices`, 19.394 filas): mediana en ms (ficheros leídos)**

| Variante | Ficheros | Tamaño | (a) un mes | (b) un ticker | (c) últimas 60 | (d) recuento |
|---|---:|---:|---:|---:|---:|---:|
| *Disco del contenedor* | | | | | | |
| sin partición | 1 | 786 KB | 125 (1) | 106 (1) | 116 (1) | 96 (1) |
| `year`, `month` (actual) | 71 | 1.432 KB | 138 (1) | 199 (71) | 193 (71) | 150 (71) |
| `ticker` | 13 | 1.013 KB | 128 (13) | 91 (1) | 95 (1) | 98 (13) |
| `year` | 6 | 820 KB | 127 (1) | 102 (6) | 105 (6) | 103 (6) |
| *Carpeta del repo montada (donde trabaja el ETL)* | | | | | | |
| sin partición | 1 | 786 KB | 331 (1) | 272 (1) | 274 (1) | 280 (1) |
| `year`, `month` (actual) | 71 | 1.432 KB | 4.223 (1) | 7.212 (71) | 7.238 (71) | 7.174 (71) |
| `ticker` | 13 | 1.013 KB | 1.255 (13) | 841 (1) | 829 (1) | 1.202 (13) |
| `year` | 6 | 820 KB | 573 (1) | 623 (6) | 626 (6) | 612 (6) |

**GDELT (713.859 eventos): mediana en ms (ficheros leídos)**

| Variante | Ficheros | Tamaño | (a) un día | (b) un país | (c) filtro de conflicto | (d) recuento |
|---|---:|---:|---:|---:|---:|---:|
| *Disco del contenedor* | | | | | | |
| sin partición | 1 | 26,1 MB | 93 (1) | 116 (1) | 184 (1) | 92 (1) |
| `date_added` (actual) | 7 | 23,3 MB | 105 (1) | 133 (7) | 216 (7) | 92 (7) |
| `actor1_country` | 214 | 28,6 MB | 815 (214) | 670 (1) | 858 (213) | 740 (214) |
| *Carpeta del repo montada* | | | | | | |
| sin partición | 1 | 26,1 MB | 236 (1) | 244 (1) | 347 (1) | 215 (1) |
| `date_added` (actual) | 7 | 23,3 MB | 589 (1) | 803 (7) | 881 (7) | 733 (7) |
| `actor1_country` | 214 | 28,6 MB | 12.435 (214) | 4.994 (1) | 13.033 (213) | 12.398 (214) |

(Dispersión: en el disco del contenedor, el mínimo y el máximo de las 5 medidas quedan a unas decenas de ms de la mediana; en el montaje, hasta 1-3 s en las variantes de muchos ficheros. Todos los valores, con mínimo, máximo y las 5 medidas, están en el JSON.)

**Lectura honesta de los resultados.**

1. **Con este volumen, particionar no acelera las lecturas.** En el disco del contenedor, todas las consultas de precios tardan entre 90 y 200 ms con cualquier variante: el tiempo es el coste fijo de Spark (planificar, lanzar tareas, leer cabeceras), no la lectura de datos. La poda funciona (la consulta de un mes lee 1 fichero de 20 KB en vez de 786 KB), pero no se nota. Incluso con 714.000 filas, leer 1 de los 7 días de GDELT (1,7 MB en lugar de 26 MB) tarda lo mismo que leer el fichero entero (105 frente a 93 ms): Parquet ya lee solo las columnas que pide la consulta.
2. **Lo que sí se mide es el coste de tener muchos ficheros pequeños.** Particionar por `year`/`month` deja 71 ficheros de unos 20 KB y casi duplica el tamaño (1,43 MB frente a 0,79 MB: cada fichero repite cabecera, esquema y diccionarios). Las consultas que no filtran por fecha leen los 71 y son las más lentas (unas 2 veces la variante sin particionar). Por `actor1_country`, 214 ficheros de 17 KB hacen GDELT de 6 a 9 veces más lento.
3. **En el montaje de Windows ese coste se multiplica.** Cada fichero o carpeta que Spark lista o abre cruza el montaje entre Windows y el contenedor: la variante `year`/`month` pasa a 4-7 s, y la consulta de un mes tarda 4,2 s **aunque solo lee 1 fichero**, porque Spark lista las 71 carpetas para saber qué particiones existen. En un almacenamiento de objetos (R2/S3) cada listado y cada apertura es una petición HTTP, así que es de esperar un efecto del mismo tipo (no se ha medido).
4. **Particionar por la columna equivocada es lo peor:** `ticker` gana unos milisegundos en las consultas de un ticker y pierde en las demás; `actor1_country` dispara el número de ficheros.

**Decisión.**

- Se mantiene **`year`/`month` en `clean/prices`** por motivos operativos, no de velocidad de lectura: la carga semanal añade sesiones del mes en curso y, con Delta, el `MERGE` solo reescribe los ficheros de los meses que cambian; además, el lake está pensado para crecer (más años, más tickers, más fuentes) y para tener una copia en la nube, donde la poda por fecha evita leer todo el histórico. El precio, medido, es el de los ficheros pequeños: con 19.394 filas, unos 50-100 ms más en las consultas sin filtro de fecha en disco local y varios segundos en el montaje de Windows.
- **Alternativa medida:** particionar solo por `year` (6 ficheros) da el mismo tiempo que sin particionar en el disco del contenedor, es entre 7 y 12 veces más rápida que `year`/`month` en el montaje y conserva la poda por año. Es la opción a valorar mientras el volumen siga siendo pequeño.
- **`clean/geo_events` por `date_added`** es adecuado: ficheros de varios MB (3,9 MB de mediana en el benchmark con todos los eventos) y una partición por cada fichero diario de GDELT.
- **No se particiona por `ticker` ni por país:** no se filtra siempre por ellas y, en el caso del país, la cardinalidad es alta.
- Regla general que confirman los datos: particionar compensa cuando cada partición tiene ficheros grandes (decenas o cientos de MB); por debajo, domina el coste de los ficheros pequeños.

## 5. Manifiesto y linaje raw → clean

Cada descarga crea una carpeta nueva `lake/raw/<fuente>/<run>/`, donde `<run>` es la marca de tiempo UTC del inicio (`20261126T150351205100Z`). Su `manifest.json` contiene, para la descarga y para cada fichero:

- `source`/`provider`, `run`, `requested_start`/`requested_end` (o `parametros` en las fuentes de eventos);
- por fichero: `ticker`, `file`, `url` (con la clave enmascarada), `downloaded_at`, `sha256`, `attempts` y, en Yahoo, `currency`, `exchangeName`, `exchangeTimezoneName`, `instrumentType`, `first_session`, `last_session`, `sessions` y `warnings`.

**Antes de leer**, el ETL recalcula el SHA-256 de cada fichero y lo compara con el manifiesto. Si uno no coincide, se detiene sin escribir nada (`result = blocked`, código `raw_sha_mismatch` en `reports/quality.json`).

**Cada fila de clean lleva su linaje** (columnas de `clean/prices`):

| Columna | Qué identifica |
|---|---|
| `download_id` | La carpeta de la descarga (`<run>`) |
| `source_manifest` | La ruta del `manifest.json` |
| `source_file` | El fichero JSON exacto (`NVDA.json`) |
| `row_index` | La posición de la barra dentro de las listas del JSON |
| `raw_sha256` | La huella del fichero, igual a la del manifiesto |
| `downloaded_at` | Cuándo se descargó (decide qué descarga gana si hay solapamiento) |
| `ingested_at` | Qué ejecución del ETL la escribió |

Así, de cualquier fila se llega al byte original:

```python
fila = spark.read.format("delta").load("lake/clean/prices") \
    .where("ticker = 'NVDA' AND date = '2026-11-25'") \
    .select("download_id", "source_manifest", "source_file", "row_index", "raw_sha256").first()
# lake/raw/yahoo/<download_id>/<source_file>  ->  chart.result[0].timestamp[row_index],
#                                                 indicators.quote[0].close[row_index] ...
```

Y al revés: el manifiesto dice qué ficheros existen, y `reports/quality.json` cuántas filas se leyeron (`read`), cuántas pasaron, cuántas se rechazaron y cuántas fueron sustituidas por una descarga más reciente (`superseded_rows`). El balance `read = clean + rejected + sustituidas` se comprueba en cada ejecución (`counts_balance_final`).

Las tablas de eventos usan el mismo esquema de linaje con `download_id` (= `run` del manifiesto), `raw_file` (ruta del fichero) y `raw_sha256`.

**Varias descargas del mismo dato.** Si una sesión aparece en dos descargas de Yahoo (p. ej. AAPL, NVDA y TSLA del snapshot del enunciado y de la descarga propia), en clean queda la de `downloaded_at` más reciente; las demás se cuentan en `superseded_rows` (426 el 26/11/2026). Si una descarga antigua tiene la serie reescalada (split), sus fechas exclusivas se descartan.

## 6. Cuarentena

- **Qué entra:** las filas de precios que un control de `quality.py` decide **RECHAZAR**, con un único motivo en `reason` (el primero que falla en el orden `null_close`, `invalid_type`, `non_positive_price`, `future_date`, `non_session_date`, `out_of_range`, `incomplete_session`, `duplicate_key`).
- **Qué no entra:** las filas **MARCADAS** (`ohlc_inconsistent`, `partial_ohlc`, `no_volume`, `extreme_move`, `discrepancia_fuentes`) siguen en clean con la marca en `quality_flags`; los problemas de lote (**DETENER**: raw alterado, ticker sin datos o retrasado, historial insuficiente) no escriben nada y quedan en `stop_reasons` de `reports/quality.json`.
- **Formato:** Parquet en `<lake>/quarantine/prices/download_id=<run>/` (`lake/` local o `s3a://<R2_BUCKET>/` en R2: `quality.write_quarantine` acepta una carpeta o una URI), mismas columnas que clean más `reason`. Sobrescritura completa en cada ejecución (es la cuarentena del reproceso de todo el raw: repetir no duplica) y relectura obligatoria (`quarantine_reread == rejected`).
- **Ejemplo real (26/11/2026):** 1 fila, `NOVO-B.CO` con `close` nulo (`null_close`).
- **Uso:** revisar los rechazos sin perder el dato; si un rechazo resulta injusto, se cambia la regla en `quality.py` y se reprocesa (el raw sigue intacto).
- **Discrepancia entre fuentes (`discrepancia_fuentes`, MARCAR):** si existe `reports/validacion_fuentes.json` (lo genera `validar_fuentes.py`), las (ticker, fecha) cuyo `close` no ajustado difiere más del 1 % entre Yahoo y Alpha Vantage se quedan en clean con esa marca y un aviso en `reports/quality.json`. No se rechazan: la diferencia puede ser un split, una corrección o un error de cualquiera de las dos fuentes y no se sabe cuál acierta. Sin el fichero, el control queda desactivado y lo dice `source_validation` de `quality.json`. Con la validación del 26/11/2026: 1.000 sesiones comparadas en 10 tickers, 0 discrepancias.

## 7. Convenciones de carpetas

| Nombre | Significado | ¿Lo lee el ETL? |
|---|---|---|
| `<run>` (`AAAAMMDDTHHMMSSffffffZ`) | Descarga completa y verificada, con `manifest.json` | Sí |
| `.tmp-<run>` | Descarga en curso. Se escribe aquí y solo al final se renombra a `<run>` (renombrado atómico en el mismo disco): nunca queda una carpeta `<run>` a medias | No (empieza por `.`) |
| `_fallidas/<run>` | Descarga que ha fallado (cuota agotada, error del proveedor). Se mueve aquí con `manifest_fallido.json` (`status: fallido` y la lista de fallos) para dejar constancia sin publicar un universo incompleto | No (empieza por `_` y no tiene `manifest.json`) |
| `_delta_log/` | Registro de transacciones de una tabla Delta | Sí (lo usa Delta) |
| `_SUCCESS`, `.*.crc` | Marcas que deja Spark/Hadoop al terminar de escribir | No son datos |
| `columna=valor/` | Partición | Sí (Spark reconstruye la columna) |

`etl_spark.buscar_manifiestos` y `etl_eventos.buscar_entradas` ignoran explícitamente las carpetas que empiezan por `_` o `.`.

## 8. Qué se versiona en Git y por qué

| Ruta | ¿En Git? | Motivo |
|---|---|---|
| `lake/raw/yahoo/**` (JSON + manifiestos) y `lake/raw/estudio/**` | **Sí** | Pocos MB; es lo que permite que cualquiera clone el repositorio y reproduzca el ETL y la publicación byte a byte. `.gitattributes` evita conversiones de fin de línea que cambiarían el SHA-256. |
| `lake/raw/{alphavantage,finnhub,marketaux,gdelt}/**/manifest*.json` | **Sí** (solo manifiestos) | El manifiesto documenta qué se descargó, cuándo y con qué huella. |
| Contenido raw de Alpha Vantage, Finnhub, Marketaux y GDELT | No | Las condiciones de Finnhub (y, por prudencia, Alpha Vantage y Marketaux) no permiten redistribuir sus datos; GDELT ocupa ~44 MB por semana. Se regenera con `fuentes.py` (las URL están en los manifiestos). |
| `lake/clean/**` (Parquet/Delta), `lake/quarantine/**`, `lake/curated/features/`, `lake/curated/event_features/` | No | Son derivados: se regeneran con `docker compose run --rm etl` y `docker compose run --rm eventos`. Versionar binarios que cambian en cada ejecución solo engordaría el historial. |
| `lake/curated/features.csv` | **Sí** | Es la entrada del publicador y del despliegue: la API y `publish.py` no necesitan Spark. |
| `lake/clean/prices.csv` | Sí | Vista ligera de `clean/prices` que el ETL exporta en cada ejecución desde la versión releída de la tabla Delta: `ticker, date, close, adj_close, currency` y el linaje `download_id, source_file, row_index` (posición exacta en el JSON raw). Sirve para seguir una fila del raw al clean sin Spark. |
| `reports/*.json` | Sí | Evidencias de cada ejecución (calidad, validación de fuentes, esta comparativa). |
| `.work/` | No | Carpeta de trabajo temporal (benchmark, extracción de ZIP, caché Ivy de Spark). |
| `.env` | **Nunca** | Claves de API y de R2. En Git solo está `.env.example` con los **nombres** de las variables. |

## 9. Delta Lake

`clean/prices` y `curated/features` son tablas **Delta Lake** (`io.delta:delta-spark_2.12:3.3.3`, compilado contra Spark 3.5.6). Delta guarda los datos en Parquet y añade `_delta_log/`, un registro de transacciones: cada escritura es una versión nueva y atómica (o se ve entera o no se ve).

- **Carga:** el servicio `etl` de `compose.yaml` añade el paquete con `--packages` (la primera ejecución lo descarga de Maven Central; después usa la caché Ivy de `.work/ivy`, que no se versiona). La sesión se configura con `spark.sql.extensions = io.delta.sql.DeltaSparkSessionExtension` y `spark.sql.catalog.spark_catalog = org.apache.spark.sql.delta.catalog.DeltaCatalog` (`etl_spark.DELTA_CONF`).
- **Versión 0:** el Parquet que había antes se convirtió en sitio con `CONVERT TO DELTA` (sin reescribir los datos).
- **`clean/prices`:** `MERGE` por (`ticker`, `date`). Antes del `MERGE` se calcula la diferencia entre el clean recalculado y la versión actual (filas nuevas, filas con algún valor distinto sin contar `ingested_at`, claves que ya no salen del raw). Si no hay ninguna diferencia (reproceso del mismo raw), **no se hace commit** y la tabla se queda en la misma versión.
- **`curated/features`:** sobrescritura con `replaceWhere = "snapshot_date = DATE'<fecha>'"`: solo se sustituye la fotografía de la ejecución y se conservan las demás.
- **Historial y *time travel*:** `scripts/delta_historial.py` muestra `DESCRIBE HISTORY` (versión, operación, métricas de filas y ficheros) y relee cada versión con `versionAsOf`. Evidencias en `docs/evidencias/2026-11-27_delta/` (`historial.json`, tres ejecuciones del ETL, huella del lake y SHA-256 del raw antes y después).
- **Estado leído con Spark el 27/11/2026 (en mitad de esta documentación):** `clean/prices` versión 1 (`CONVERT` → `MERGE`), 71 ficheros vigentes, 1.466.710 bytes; `curated/features` versión 3 (`CONVERT` y tres `WRITE`), 1 fichero vigente. El historial completo y actualizado está en las evidencias.
- **Cómo leerlas:** siempre con `spark.read.format("delta").load("lake/clean/prices")` (o `versionAsOf` para una versión anterior), ejecutando con el servicio `etl`, que lleva el paquete. **No** con `spark.read.parquet(...)`: la carpeta conserva los ficheros de versiones anteriores hasta que se ejecuta `VACUUM` (en `clean/prices` hay 142 `part-*.parquet` en disco y solo 71 vigentes), y leerlos sueltos duplicaría filas.
- **Siguen en Parquet:** `quarantine/prices`, `clean/news`, `clean/earnings`, `clean/geo_events` y `curated/event_features` (comprobado: no tienen `_delta_log/`).

### 9.1 Política de `VACUUM`

`VACUUM` borra del disco (o del bucket) los ficheros Parquet que ya no forman parte de la versión actual y que se retiraron hace más de la retención indicada. Ahorra espacio, pero **las versiones que necesitan esos ficheros dejan de poder leerse con *time travel***. Por eso:

- **Nunca es automático.** El ETL solo lo ejecuta con la opción explícita `--vacuum`; ni `docker compose run --rm etl` ni la actualización semanal lo hacen.
- **Retención: 30 días** (`etl_spark.VACUUM_RETENCION_HORAS = 720`). Es el mismo plazo que Delta conserva el historial del `_delta_log` por defecto (`delta.logRetentionDuration = 30 days`): `VACUUM` no acorta el *time travel* que el propio log ya ofrece. Con una ejecución por semana, se pueden leer como mínimo las últimas 4 versiones semanales.
- **Mínimo: 7 días.** Con `--vacuum-horas` menor de 168 el ETL se niega (igual que la comprobación de Delta `deletedFileRetentionDuration`); nunca se desactiva `spark.databricks.delta.retentionDurationCheck.enabled`.
- **Se puede ver antes de borrar:** `vacuum_delta` ejecuta primero `VACUUM ... DRY RUN` y, si no hay nada que borrar, no lanza el `VACUUM` real (el historial no cambia). `--vacuum-dry-run` solo cuenta los ficheros. El resultado queda en `reports/quality.json` (clave `vacuum`).
- **Por qué no se ejecuta ahora:** todas las versiones actuales son de noviembre de 2026 (menos de 30 días), así que no borraría nada. El tamaño tampoco lo justifica: `clean/prices` ocupa unos 4 MB en disco contando las versiones anteriores (143 `part-*.parquet`).

```bash
# Git Bash en Windows: MSYS_NO_PATHCONV=1 delante
docker compose run --rm etl --master "local[2]" /workspace/etl_spark.py --vacuum --vacuum-dry-run   # solo cuenta
docker compose run --rm etl --master "local[2]" /workspace/etl_spark.py --vacuum                    # 30 días
```

## 10. Ubicación: local y nube

- **Local (base obligatoria):** carpeta `lake/` dentro del repositorio. Docker monta el repositorio en `/workspace`, de modo que el ETL lee y escribe `/workspace/lake/...`. Todo el proyecto funciona sin nube.
- **Nube (ampliación con puntos extra): Cloudflare R2**, almacenamiento de objetos compatible con S3, con cuota gratuita mensual permanente (10 GB) y sin coste de salida. Spark accede con el conector estándar `s3a` de Hadoop (`hadoop-aws 3.3.4`, la versión de Hadoop de Spark 3.5.6); solo cambia la ruta raíz del lake, no la lógica del ETL.
  - Bucket: el indicado en la variable `R2_BUCKET`. Credenciales en `.env` (`R2_ACCOUNT_ID`, `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY`), nunca en Git.
  - Prefijos (el bucket reproduce la carpeta `lake/` **en su raíz**: `LAKE_URI=s3a://<R2_BUCKET>`, sin prefijo `lake/`):

    ```text
    s3a://<R2_BUCKET>/raw/<fuente>/<run>/...              copia byte a byte del raw local (mismo SHA-256)
    s3a://<R2_BUCKET>/clean/prices/...                    tabla Delta
    s3a://<R2_BUCKET>/clean/{news,earnings,geo_events}/   Parquet (etl_eventos.py)
    s3a://<R2_BUCKET>/quarantine/prices/
    s3a://<R2_BUCKET>/curated/features/                   tabla Delta
    s3a://<R2_BUCKET>/curated/event_features/             Parquet (etl_eventos.py)
    ```

  - En raw del bucket solo se añaden objetos; no se sobrescribe ni se borra ninguno.
  - `lake/curated/features.csv` y `reports/quality.json` se escriben siempre en **local** (así lo indica la documentación de `etl_spark.py`), para que la API y `publish.py` no dependan de la nube.
  - **Estado: hecho.** El raw se sube con `uv run python storage.py subir` (verifica el SHA-256 de cada fichero contra su manifiesto antes y después de subirlo); `docker compose run --rm etl-r2` lee el raw **del bucket** y escribe allí las tablas Delta y la cuarentena; `docker compose run --rm eventos-r2` hace lo mismo con el ETL de eventos. La recuperación (bajar el raw del bucket y reproducir el ETL) está en `docs/recuperacion.md`. Evidencias: `docs/evidencias/2026-11-27_r2/` (precios) y `docs/evidencias/2026-11-28_eventos_r2/` (eventos).
  - **Mismo resultado que en local:** el ETL de precios desde R2 da los mismos recuentos (19.821 leídas, 1 rechazada, 19.394 en clean) y el mismo SHA-256 de `features.csv` que en local.
  - **Tiempos medidos (27/11/2026, Docker en Windows, `local[2]`):**

    | Ejecución | Tiempo |
    |---|---|
    | ETL de precios con el lake local (`etl`) | ~60 s |
    | ETL de precios desde R2 (`etl-r2`), primera vez (incluye bajar el conector s3a) | 257 s |
    | ETL de precios desde R2 (`etl-r2`), segunda vez | 220 s |
    | ETL de eventos con el lake local (`eventos`, 28/11/2026) | 75 s |
    | ETL de eventos desde R2 (`eventos-r2`, 28/11/2026; mismos recuentos que en local) | 363 s |

    R2 es unas 4 veces más lento que el disco: cada listado, cada `HEAD` y cada lectura de un objeto es una petición HTTP, y Delta hace muchas (lee el `_delta_log`, lista particiones y escribe con commits atómicos). Para un ETL semanal de unos minutos no es un problema; por eso el lake local sigue siendo el modo por defecto y R2 es la copia en la nube con lectura real desde el ETL.
