# Diccionario de datos

Este documento describe, columna a columna, las tablas que el proyecto escribe en el Data Lake: tipo, origen exacto en el raw (o en la fuente) y transformación aplicada. Complementa a [data_lake.md](data_lake.md), que explica las zonas, las particiones y el manifiesto.

- Los nombres y tipos se han comprobado leyendo el código (`etl_spark.py`, `quality.py`, `etl_eventos.py`) y el esquema real de los Parquet del lake con Spark (`spark.read.parquet(...).schema`) el 27/11/2026.
- Tipos en notación de Spark SQL: `string`, `date`, `timestamp` (UTC: la sesión de Spark usa `spark.sql.session.timeZone=UTC`), `double`, `bigint` (entero de 64 bits), `int`, `boolean`, `array<string>`.
- Las columnas de **partición** no están dentro de los ficheros Parquet: Spark las reconstruye a partir del nombre de la carpeta (`year=2026/month=11/`).
- En el raw de Yahoo, `r` = `chart.result[0]` y `q` = `r.indicators.quote[0]`; las series son listas paralelas a `r.timestamp` y la posición `i` de cada lista es una barra (sesión).
- Moneda y unidades: se conservan las del proveedor (no se convierte nada a euros).

> **Formato de tabla.** `clean/prices` y `curated/features` son tablas **Delta Lake** (Parquet + registro de transacciones `_delta_log/`; ver [data_lake.md, apartado 9](data_lake.md#9-delta-lake)); se leen con `spark.read.format("delta")`. El resto de tablas son Parquet. Delta no cambia las columnas: el esquema de este documento es el leído de la versión actual de cada tabla.

## Índice

1. [clean/prices](#1-cleanprices) · precios diarios limpios
2. [quarantine/prices](#2-quarantineprices) · filas rechazadas por calidad
3. [curated/features](#3-curatedfeatures) · historial de señales por fotografía
4. [curated/features.csv](#4-curatedfeaturescsv) · señales de la fotografía actual (entrada del publicador)
5. [clean/news](#5-cleannews) · noticias por empresa
6. [clean/earnings](#6-cleanearnings) · fechas de resultados
7. [clean/geo_events](#7-cleangeo_events) · eventos de conflicto de GDELT
8. [curated/event_features](#8-curatedevent_features) · señal de eventos por (ticker, día)

---

## 1. clean/prices

- **Ruta:** `lake/clean/prices/year=YYYY/month=M/part-*.parquet`
- **Grano:** una fila por (`ticker`, `date`). Clave única comprobada al releer (`unique_keys` en `reports/quality.json`).
- **Escribe:** `etl_spark.py` (`escribir_clean_delta`), tabla Delta: se recalcula desde todo el raw en cada ejecución y solo la diferencia con la versión actual entra en un `MERGE` por (`ticker`, `date`); sin diferencias no hay commit.
- **Origen:** `lake/raw/yahoo/<download_id>/<TICKER>.json` (respuesta literal del endpoint chart de Yahoo) y su `manifest.json`.
- **Transformación general:** verificación del SHA-256 contra el manifiesto antes de leer; lectura con esquema explícito; `arrays_zip` + `posexplode` (una fila por barra); fecha de sesión en la zona de la bolsa; controles de `quality.apply_checks` (las rechazadas van a la cuarentena, las marcadas se quedan con `quality_flags`); sustitución entre descargas (por `(ticker, date)` gana la descarga más reciente).

| Columna | Tipo | Origen en el raw / manifiesto | Transformación |
|---|---|---|---|
| `ticker` | string | `manifest.files[].ticker` | En mayúsculas. Se comprueba que coincide con `r.meta.symbol`; si no, se detiene (`raw_structure`). Solo tickers de `config.toml`. |
| `date` | date | `r.timestamp[i]` (segundos UTC de la apertura) | `to_date(from_utc_timestamp(ts, r.meta.exchangeTimezoneName))`: fecha local de la bolsa, con horario de verano histórico. Sin zona, se usa `r.meta.gmtoffset`. |
| `open` | double | `q.open[i]` | Sin cambios (moneda del proveedor). |
| `high` | double | `q.high[i]` | Sin cambios. |
| `low` | double | `q.low[i]` | Sin cambios. |
| `close` | double | `q.close[i]` | Sin cambios. Nulo → fila rechazada (`null_close`). |
| `adj_close` | double | `r.indicators.adjclose[0].adjclose[i]` | Sin cambios. Si el fichero no trae `adjclose`, se rellena con nulos del mismo tamaño (si no, `explode` perdería el fichero entero). |
| `volume` | bigint | `q.volume[i]` | Sin cambios. |
| `currency` | string | `r.meta.currency` | Sin cambios (USD, EUR, DKK...). |
| `exchange` | string | `r.meta.exchangeName` | Sin cambios (NMS, NYQ, GER, AMS, MCE, CPH...). |
| `exchange_timezone` | string | `r.meta.exchangeTimezoneName` | Sin cambios (p. ej. `Europe/Madrid`). |
| `instrument_type` | string | `r.meta.instrumentType` | Sin cambios (`EQUITY`, `ETF`). |
| `date_source` | string | — | `exchange_tz` si la fecha se ha calculado con la zona de la bolsa; `gmtoffset` si se ha usado el desfase. |
| `ts_utc` | timestamp | `r.timestamp[i]` | `timestamp_seconds(ts)`: instante exacto de la barra en UTC. |
| `source` | string | `manifest.files[].provider` (o `manifest.source`) | Sin cambios (`Yahoo Finance chart`). |
| `download_id` | string | Nombre de la carpeta de la descarga (`<run>`, p. ej. `20261126T150351205100Z`) | Se extrae de la ruta del fichero con `input_file_name()`. Enlaza la fila con su descarga. |
| `source_manifest` | string | Ruta del manifiesto | Relativa a la raíz del repo, p. ej. `lake/raw/yahoo/20261126T150351205100Z/manifest.json`. |
| `source_file` | string | `manifest.files[].file` | Nombre del JSON raw (p. ej. `NVDA.json`). |
| `row_index` | int | Posición `i` de la barra en las listas del JSON | Sale de `posexplode`. Linaje exacto y desempate determinista de duplicados dentro de una descarga. |
| `raw_sha256` | string | `manifest.files[].sha256` | Sin cambios; ya verificado contra los bytes del fichero. |
| `downloaded_at` | timestamp | `manifest.files[].downloaded_at` | Texto ISO 8601 con zona → `timestamp` (UTC). Decide qué descarga gana en la sustitución. |
| `requested_start` | string | `manifest.files[].requested_start` (o del manifiesto) | Sin cambios (`AAAA-MM-DD`). Sirve para el control `out_of_range`. |
| `requested_end` | string | `manifest.files[].requested_end` (o del manifiesto) | Sin cambios. |
| `ingested_at` | timestamp | — | Hora UTC de inicio de la ejecución del ETL (igual en todas las filas de una ejecución). |
| `quality_flags` | array<string> | — | Marcas de `quality.py` que no rechazan la fila: `ohlc_inconsistent`, `partial_ohlc`, `no_volume`, `extreme_move` (variación del cierre > 25 %). Lista vacía si no hay ninguna. |
| `year` | int | — | **Partición.** `year(date)`. |
| `month` | int | — | **Partición.** `month(date)` (1-12, sin cero a la izquierda en la carpeta: `month=6`). |

## 2. quarantine/prices

- **Ruta:** `lake/quarantine/prices/download_id=<run>/part-*.parquet`
- **Grano:** una fila por barra rechazada (puede haber varias para la misma clave si se rechazan en descargas distintas).
- **Escribe:** `quality.write_quarantine` (llamado desde `etl_spark.escribir`), sobrescritura completa y relectura (`quarantine_reread` debe coincidir con `rejected`). Se escribe aunque esté vacía.
- **Columnas:** las mismas que `clean/prices` hasta `ingested_at` (mismo origen y transformación; **sin** `quality_flags`, `year` ni `month`), más:

| Columna | Tipo | Origen | Transformación |
|---|---|---|---|
| `reason` | string | `quality.apply_checks` | Un único motivo por fila, el primero que falla en este orden: `null_close`, `invalid_type`, `non_positive_price`, `future_date`, `non_session_date`, `out_of_range`, `incomplete_session`, `duplicate_key`. |
| `download_id` | string | Carpeta de la descarga | **Partición** (en la cuarentena se particiona por descarga para localizar enseguida de qué raw viene cada rechazo). |

Ejemplo real (ejecución del 26/11/2026): 1 fila, `NOVO-B.CO`, `reason = null_close`.

## 3. curated/features

- **Ruta:** `lake/curated/features/snapshot_date=AAAA-MM-DD/part-*.parquet`
- **Grano:** una fila por (`ticker`, `snapshot_date`). Tabla Delta: cada ejecución sustituye solo su fotografía (`replaceWhere` por `snapshot_date`) y el resto se conservan (historial).
- **Escribe:** `etl_spark.py` (`calcular_features` + `escribir`).
- **Origen:** `clean/prices` (en memoria, la misma ejecución), sesiones con `date <= snapshot_date`.
- **Precio de cálculo `p`:** `adj_close` si el ticker no tiene ningún `adj_close` nulo hasta el corte; si no, `close` en **toda** su serie (no se mezclan bases).

| Columna | Tipo | Origen | Transformación |
|---|---|---|---|
| `ticker` | string | `clean/prices.ticker` | — |
| `observations` | int | `clean/prices` | Número de sesiones con precio hasta `snapshot_date`. Debe ser ≥ 61. |
| `return_5` | double | `p` | `p(t) / p(t-5 sesiones) - 1` en la última sesión. |
| `return_20` | double | `p` | `p(t) / p(t-20) - 1`. |
| `return_60` | double | `p` | `p(t) / p(t-60) - 1`. |
| `volatility_20` | double | `p` | Desviación típica poblacional (`stddev_pop`) de los 20 últimos rendimientos diarios `p(t)/p(t-1) - 1`. |
| `last_session_date` | date | `clean/prices.date` | Última sesión real del ticker usada (≤ `snapshot_date`). |
| `last_close` | double | `clean/prices.close` | Cierre **sin ajustar** de `last_session_date`, en la moneda del proveedor. |
| `currency` | string | `clean/prices.currency` | — |
| `exchange` | string | `clean/prices.exchange` | — |
| `price_basis` | string | — | `adj_close` o `close`: precio con el que se han calculado las señales. |
| `etl_run_at` | timestamp | — | Hora UTC de la ejecución que escribió la fotografía. |
| `snapshot_date` | date | `clean/prices.date` | **Partición.** Corte común: la última fecha que tienen **todos** los tickers del universo (mínimo de sus últimas sesiones). |

## 4. curated/features.csv

- **Ruta:** `lake/curated/features.csv` (versionado en Git: es la entrada de `publish.py`).
- **Grano:** una fila por ticker, solo la fotografía actual. Separador `,`, UTF-8, fin de línea `\n`, con cabecera.
- **Escribe:** `etl_spark.escribir` con `prepare.write_csv` (fichero temporal + renombrado). Su SHA-256 queda en `reports/quality.json` (`outputs.features_csv_sha256`) y `publish.py` lo comprueba antes de publicar.
- **Columnas** (mismo origen y transformación que en `curated/features`): primero las 7 del contrato, en este orden, y después 3 informativas.

| # | Columna | Formato en el CSV |
|---|---|---|
| 1 | `ticker` | texto |
| 2 | `snapshot_date` | `AAAA-MM-DD` |
| 3 | `observations` | entero |
| 4 | `return_5` | decimal con punto |
| 5 | `return_20` | decimal |
| 6 | `return_60` | decimal |
| 7 | `volatility_20` | decimal |
| 8 | `last_session_date` | `AAAA-MM-DD` |
| 9 | `last_close` | decimal, moneda del proveedor |
| 10 | `currency` | código ISO (USD, EUR, DKK) |

## 5. clean/news

- **Ruta:** `lake/clean/news/source=<finnhub|marketaux>/part-*.parquet`
- **Grano:** una fila por (`ticker`, `url`): la misma noticia que llega por dos fuentes o en dos descargas se queda una vez (preferencia: la que tiene sentimiento, después la descarga más reciente).
- **Escribe:** `etl_eventos.py`, sobrescritura completa desde todo el raw. Rechazos por motivo en `reports/quality_eventos.json` (`ticker_fuera_de_universo`, `sin_titular`, `url_invalida`, `fecha_invalida`, `fuera_de_ventana`).
- **Origen:** Finnhub `company-news` → `lake/raw/finnhub/<run>/<TICKER>_<fecha>.json` (lista JSON de noticias); Marketaux `news/all` → `lake/raw/marketaux/<run>/*.json` (objeto con `data[]`).

| Columna | Tipo | Origen Finnhub | Origen Marketaux | Transformación |
|---|---|---|---|---|
| `ticker` | string | `manifest.files[].ticker` | `manifest.files[].ticker` | Ticker de Yahoo del universo (no el símbolo del proveedor). |
| `published_at` | timestamp | `datetime` (segundos Unix) | `data[].published_at` (ISO 8601) | Conversión a `timestamp` UTC. |
| `published_date` | date | — | — | `to_date(published_at)` en UTC. |
| `headline` | string | `headline` | `data[].title` | Sin cambios (no vacío). |
| `url` | string | `url` | `data[].url` | Recortada (`trim`); debe empezar por `http(s)://`. |
| `publisher` | string | `source` (p. ej. `Yahoo`) | `data[].source` (dominio) | Sin cambios. |
| `sentiment` | double | — (nulo) | `data[].entities[].sentiment_score` | Media de los `sentiment_score` de las entidades cuyo `symbol` está entre los símbolos pedidos (acción local y ADR). Nulo si no hay ninguno. Es el sentimiento del proveedor, no un modelo propio. |
| `provider_id` | string | `id` (numérico, a texto) | `data[].uuid` | Identificador del proveedor. |
| `provider_symbol` | string | `manifest.files[].simbolo_proveedor` | `manifest.files[].simbolo_proveedor` | Símbolo consultado (ADR o lista separada por comas). |
| `download_id` | string | `manifest.run` | `manifest.run` | Descarga de origen. |
| `raw_file` | string | Ruta del JSON | Ruta del JSON | Relativa a la raíz del repo. |
| `raw_sha256` | string | `manifest.files[].sha256` | `manifest.files[].sha256` | Verificado antes de leer. |
| `downloaded_at` | string | `manifest.files[].downloaded_at` | `manifest.files[].downloaded_at` | Se conserva el texto ISO 8601 del manifiesto. |
| `source` | string | literal `finnhub` | literal `marketaux` | **Partición.** Proveedor. |

## 6. clean/earnings

- **Ruta:** `lake/clean/earnings/part-*.parquet` (sin partición: 28 filas).
- **Grano:** una fila por (`ticker`, `report_date`, `source`); si se repite entre descargas gana la más reciente.
- **Escribe:** `etl_eventos.py`. Rechazos: `ticker_fuera_de_universo`, `fecha_invalida`.
- **Origen:** Finnhub `calendar/earnings` → `lake/raw/finnhub/<run>/<TICKER>.json` (`earningsCalendar[]`); Alpha Vantage `EARNINGS` → `lake/raw/alphavantage/<run>/*.json` (`quarterlyEarnings[]`; a 26/11/2026 no hay ninguna descarga completa de este dataset, solo intentos en `_fallidas`).

| Columna | Tipo | Origen Finnhub | Origen Alpha Vantage | Transformación |
|---|---|---|---|---|
| `ticker` | string | `manifest.files[].ticker` | `manifest.files[].ticker` | Ticker de Yahoo (las europeas se consultan por su ADR). |
| `report_date` | date | `earningsCalendar[].date` | `quarterlyEarnings[].reportedDate` | `to_date(..., 'yyyy-MM-dd')`; inválida → rechazo. |
| `hour` | string | `earningsCalendar[].hour` | `quarterlyEarnings[].reportTime` | En minúsculas. AV: `pre-market` → `bmo`, `post-market` → `amc`. Solo se admiten `bmo`, `amc`, `dmh`; el resto (también `""`) → nulo. |
| `eps_estimate` | double | `epsEstimate` | `estimatedEPS` (texto) | AV: texto numérico → `double`; `"None"` → nulo. |
| `eps_actual` | double | `epsActual` | `reportedEPS` (texto) | Igual. Nulo si los resultados aún no se han publicado. |
| `fiscal_period` | string | `year` + `quarter` | `fiscalDateEnding` | Finnhub: `concat_ws("Q", year, quarter)` → p. ej. `2027Q1`. AV: fecha de cierre fiscal. |
| `source` | string | literal `finnhub` | literal `alphavantage` | Proveedor. |
| `provider_symbol` | string | `manifest.files[].simbolo_proveedor` | igual | Símbolo consultado (p. ej. `NVO` para `NOVO-B.CO`). |
| `download_id` | string | `manifest.run` | igual | — |
| `raw_file` | string | Ruta del JSON | igual | — |
| `raw_sha256` | string | `manifest.files[].sha256` | igual | — |
| `downloaded_at` | string | `manifest.files[].downloaded_at` | igual | Texto ISO 8601. |

## 7. clean/geo_events

- **Ruta:** `lake/clean/geo_events/date_added=AAAA-MM-DD/part-*.parquet`
- **Grano:** una fila por `event_id` (si un evento aparece en dos ficheros, gana el `date_added` más reciente).
- **Escribe:** `etl_eventos.py`. Rechazos: `fila_malformada`, `sin_id`, `fecha_invalida`, `goldstein_fuera_de_rango`, `menciones_invalidas`.
- **Filtro:** solo eventos de conflicto, `EventRootCode` en 18, 19 o 20 (CAMEO: agredir, luchar, violencia masiva), entre actores de **países distintos** y con al menos uno de IRN, ISR, USA, RUS, UKR o CHN. De 713.859 eventos leídos quedan 7.232 (26/11/2026).
- **Origen:** GDELT 1.0 events diario → `lake/raw/gdelt/<run>/AAAAMMDD.export.CSV.zip` (un TSV de 58 columnas sin cabecera). Se descomprime en `.work/etl_eventos` (Spark no lee ZIP) y se lee con esquema explícito, todo como texto.

| Columna | Tipo | Columna GDELT v1 | Transformación |
|---|---|---|---|
| `event_id` | bigint | `GLOBALEVENTID` | `cast long`. |
| `event_date` | date | `SQLDATE` | `to_date(..., 'yyyyMMdd')`: fecha del hecho. |
| `actor1_code` | string | `Actor1Code` | Sin cambios. |
| `actor1_name` | string | `Actor1Name` | Sin cambios. |
| `actor1_country` | string | `Actor1CountryCode` | Código CAMEO de 3 letras (p. ej. `IRN`). |
| `actor2_code` | string | `Actor2Code` | Sin cambios. |
| `actor2_name` | string | `Actor2Name` | Sin cambios. |
| `actor2_country` | string | `Actor2CountryCode` | Código CAMEO de 3 letras. |
| `event_code` | string | `EventCode` | Código CAMEO completo (texto: conserva ceros a la izquierda). |
| `event_base_code` | string | `EventBaseCode` | Sin cambios. |
| `event_root_code` | string | `EventRootCode` | Sin cambios (`18`, `19`, `20` tras el filtro). |
| `quad_class` | int | `QuadClass` | `cast int` (4 = conflicto material). |
| `goldstein_scale` | double | `GoldsteinScale` | `cast double`; fuera de [-10, 10] → rechazo. |
| `num_mentions` | int | `NumMentions` | `cast int`; negativo o nulo → rechazo. |
| `num_sources` | int | `NumSources` | `cast int`. |
| `num_articles` | int | `NumArticles` | `cast int`. |
| `avg_tone` | double | `AvgTone` | `cast double`. |
| `action_geo_country` | string | `ActionGeo_CountryCode` | Código **FIPS** de 2 letras (distinto del de los actores). |
| `action_geo_fullname` | string | `ActionGeo_FullName` | Sin cambios. |
| `source_url` | string | `SOURCEURL` | Sin cambios. |
| `download_id` | string | `manifest.run` | — |
| `raw_file` | string | Ruta del ZIP | Relativa a la raíz del repo. |
| `raw_sha256` | string | `manifest.files[].sha256` | Del ZIP (además se comprobó su MD5 publicado al descargar). |
| `date_added` | date | `DATEADDED` | **Partición.** `to_date(substring(DATEADDED, 1, 8), 'yyyyMMdd')`: día en que GDELT añadió el evento (= día del fichero). |

## 8. curated/event_features

- **Ruta:** `lake/curated/event_features/part-*.parquet` (sin partición: 390 filas = 13 tickers × 30 días).
- **Grano:** una fila por (`ticker`, `date`), días **naturales**, de los 30 días hasta `snapshot_date` incluido.
- **Escribe:** `etl_eventos.calcular_features`. **No** se usa en la estrategia ni en la publicación: es una señal de análisis pendiente de validar en el backtest.

| Columna | Tipo | Origen | Transformación |
|---|---|---|---|
| `ticker` | string | Universo de `config.toml` | Rejilla ticker × día. |
| `date` | date | — | Día natural de la rejilla. |
| `days_to_next_earnings` | int | `clean/earnings.report_date` | Días hasta los próximos resultados (`report_date >= date`); nulo si no hay. |
| `days_since_last_earnings` | int | `clean/earnings.report_date` | Días desde los últimos resultados (`report_date < date`); nulo si no hay. |
| `earnings_next_7d` | boolean | — | `days_to_next_earnings <= 7` (falso si es nulo). |
| `news_count_7d` | int | `clean/news` | Noticias del ticker con `published_date` en los 7 días que acaban en `date` (incluido). |
| `news_sentiment_7d` | double | `clean/news.sentiment` | Media del sentimiento de esas noticias; nulo si ninguna tiene sentimiento (todas las de Finnhub). |
| `geo_conflict_events_7d` | bigint | `clean/geo_events` | Eventos de conflicto con `date_added` en los 7 días. Igual para todos los tickers. |
| `geo_conflict_intensity_7d` | bigint | `clean/geo_events.num_mentions` | Suma de menciones de esos eventos. |
| `geo_days_covered_7d` | int | Manifiesto de GDELT (`files[].fecha`) | Cuántos de esos 7 días tienen fichero GDELT descargado (si es < 7, un 0 de eventos puede ser falta de datos). |
| `snapshot_date` | date | Argumento `--fecha` (por defecto, ayer UTC) | Fecha de corte de la ejecución. Columna normal (no partición). |
