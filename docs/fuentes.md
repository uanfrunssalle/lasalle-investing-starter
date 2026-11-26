# Fuentes de datos

Este documento resume qué fuentes se han investigado, cuáles se integran, qué se descarga de cada una y qué limitaciones se han **verificado con peticiones reales**. Fechas de las comprobaciones: 17/11/2026 (comparativa) y 26/11/2026 (integración).

## 1. Comparativa de fuentes de precios (17/11/2026)

Leyenda de la evidencia: **V** = verificado con una petición real; **W** = leído en la web oficial; **S** = fuente secundaria, sin confirmar.

| Fuente | Cobertura (EE. UU. / Europa / ETF) | Datos | Histórico gratuito | Autenticación y cuota | Observaciones | Evidencia |
|---|---|---|---|---|---|---|
| **Yahoo Finance chart** (fuente principal) | Sí / Sí / Sí | OHLCV diario, `adjclose`, moneda, bolsa y zona horaria | Décadas | Sin clave; cuota no publicada | Mismos símbolos que la plataforma (`SAN.MC`, `NOVO-B.CO`). Acceso no oficial y para uso personal. Con el mercado abierto devuelve la barra del día en curso | V |
| **Alpha Vantage** | Sí / parcial / Sí | OHLCV diario; el ajustado es premium | `compact` = 100 sesiones; `full` es premium | Clave gratuita; **25 llamadas/día** y 1 por segundo | Símbolos propios (`SAP.DEX`). Devuelve los errores con HTTP 200 | V |
| **Finnhub** | Solo EE. UU. en el plan gratuito | Cotizaciones, noticias, calendario de resultados; velas históricas premium | — | Clave; 60 llamadas/minuto | Útil para eventos, no para precios | V (26/11) |
| **Financial Modeling Prep** | Solo EE. UU. (gratuito) | EOD, estados financieros | 5 años | Clave; 250/día | Página de precios no legible (403) | S |
| **Twelve Data** | EE. UU.; UE de pago | OHLCV | No especificado | Clave; 8/min, 800/día | Incluye la barra parcial del día | V (clave demo) |
| **Tiingo** | EE. UU. y ETF; sin Europa | EOD ajustado | 30+ años | Clave; 1.000/día | Uso personal | W |
| **EODHD** | Global | EOD con `adjusted_close` | 1 año | Clave; 20/día | La clave demo no da `SAN.MC` | V (clave demo) |
| **Stooq** | EE. UU. / Europa / ETF | CSV diario | Largo | Ahora exige `apikey` con captcha | No automatizable sin navegador | V |
| **SEC EDGAR** | Emisores de EE. UU. | Filings y XBRL (sin precios) | Completo | Sin clave; 10 peticiones/s y User-Agent declarado | Útil para fundamentales | V |

**Conclusión.** Yahoo sigue como fuente principal: es la única gratuita y sin clave que cubre EE. UU., Europa y ETF con los mismos símbolos que usa la plataforma. Alpha Vantage se integra como **segunda fuente de validación** (está en la lista del enunciado y tiene clave gratuita).

## 2. Qué se integra de cada fuente

Todas las descargas siguen el mismo patrón que `download.py`: carpeta nueva `lake/raw/<fuente>/<run>/`, respuesta **literal**, `manifest.json` con URL (con la clave enmascarada como `***`), fecha, SHA-256, proveedor y parámetros, y escritura atómica (`.tmp-<run>` → `<run>`; si algo falla → `_fallidas/<run>/manifest_fallido.json` y código de salida 1). Las claves se leen de `.env` (`ALPHAVANTAGE_API_KEY`, `FINNHUB_API_KEY`, `MARKETAUX_API_TOKEN`) y nunca se escriben en el raw, el manifest ni los mensajes de error.

| Fuente | Qué se descarga | Comando | Uso |
|---|---|---|---|
| Alpha Vantage | `TIME_SERIES_DAILY` (`compact`) de 10 tickers | `uv run python fuentes.py alphavantage` | Validación cruzada de precios (`validar_fuentes.py`) |
| Alpha Vantage | `EARNINGS` con el ADR (histórico de fechas de resultados) | `uv run python fuentes.py alphavantage --funcion EARNINGS --tickers SAP.DE ...` | Fechas pasadas de resultados para el backtest |
| Finnhub | `calendar/earnings` de 11 empresas (las europeas, con su ADR) | `uv run python fuentes.py finnhub resultados` | Próximos resultados |
| Finnhub | `company-news` de los 7 tickers de EE. UU., día a día, últimos 30 días | `uv run python fuentes.py finnhub noticias` | Volumen de noticias |
| Marketaux | `news/all` de las 6 europeas (acción local + ADR), en inglés, últimos 30 días | `uv run python fuentes.py marketaux` | Noticias de Europa con sentimiento del proveedor |
| GDELT | Ficheros diarios v1 de eventos de los últimos 7 días completos + `md5sums` | `uv run python fuentes.py gdelt --dias 7` | Actividad de conflicto geopolítico |

La correspondencia de símbolos (ticker Yahoo → ADR, → símbolo de Alpha Vantage, → símbolos de Marketaux) está en `config_fuentes.toml`. El universo sigue definido solo en `config.toml`.

### Procesado

- `validar_fuentes.py` (Python puro): compara el cierre no ajustado de Yahoo y de Alpha Vantage por (ticker, fecha) y escribe `reports/validacion_fuentes.json` con las diferencias mayores del 1 %. Verifica el SHA-256 de cada raw y descarta las sesiones del día de la descarga (posible barra parcial). Acción propuesta para una discrepancia: **marcar** (puede ser un split o una corrección del proveedor), no rechazar.
- `etl_eventos.py` (PySpark, `docker compose run --rm eventos`): lee todo el raw de eventos (verificando el SHA-256 antes de leer) y escribe:
  - `lake/clean/news/`: `ticker, published_at` (UTC)`, source, publisher, headline, url, sentiment` (solo Marketaux), con linaje (`download_id, raw_file, raw_sha256`). Rechaza por motivo (`ticker_fuera_de_universo`, `sin_titular`, `url_invalida`, `fecha_invalida`, `fuera_de_ventana`) y deduplica por `(ticker, url)`.
  - `lake/clean/earnings/`: `ticker, report_date, hour` (`bmo`/`amc`/`dmh`)`, eps_estimate, eps_actual, fiscal_period, source`. Deduplica por `(ticker, report_date, source)`.
  - `lake/clean/geo_events/`: eventos con código raíz CAMEO 18-20 (agredir, luchar, violencia masiva) entre actores de **países distintos** cuando al menos uno es IRN, ISR, USA, RUS, UKR o CHN. Columnas: fechas, actores y países, códigos CAMEO, `goldstein_scale`, `num_mentions`, `avg_tone`, `source_url`. Rechaza filas malformadas, sin id, con fecha inválida o con Goldstein fuera de [-10, 10], y deduplica por `GLOBALEVENTID`.
  - `lake/curated/event_features/`: una fila por (ticker, día natural) de los 30 días hasta la fecha de corte, con `days_to_next_earnings`, `days_since_last_earnings`, `earnings_next_7d`, `news_count_7d`, `news_sentiment_7d`, `geo_conflict_events_7d`, `geo_conflict_intensity_7d` (suma de menciones) y `geo_days_covered_7d` (días de la ventana con fichero GDELT, para que una ventana incompleta se vea).
  - `reports/quality_eventos.json`: leídas, rechazadas por motivo, duplicadas, escritas y releídas por cada salida.

  La señal **no** se usa en la estrategia ni en la publicación: es una regla simple que solo se adoptará si el backtest la valida. No hay modelos de sentimiento propios: el sentimiento, cuando existe, es el que da el proveedor.

## 3. Volumen descargado y resultados (26/11/2026)

| Fuente | Run | Ficheros | Tamaño | Registros |
|---|---|---|---|---|
| Alpha Vantage `TIME_SERIES_DAILY` | `20261126T163546377453Z` | 10 | 214 KB | 100 sesiones por ticker (08/07 o 09/07 → 25/11/2026) |
| Finnhub resultados | `20261126T163709945993Z` | 11 | 4,9 KB | 28 fechas de resultados |
| Finnhub noticias | `20261126T163735417596Z` | 210 | 7,6 MB | 13.677 noticias |
| Marketaux | `20261126T163735442987Z` y `20261126T163817873234Z` | 10 + 17 | 29 KB + 70 KB | 21 + 45 artículos |
| GDELT events v1 | `20261126T163923541656Z` | 7 ZIP + md5sums | 44,2 MB (279,6 MB descomprimido) | 713.859 eventos (58 columnas), md5 correcto en los 7 |

**Validación cruzada:** 10 tickers y 1.000 sesiones comparadas, **0 diferencias mayores del 1 %**. Máxima diferencia: 0,0014 % (AAPL). Ninguna sesión falta en una fuente y no en la otra.

**ETL de eventos (Docker, corte 25/11/2026):** noticias 13.743 leídas → 23 duplicadas → 13.720 escritas (13.675 de Finnhub, 45 de Marketaux); resultados 28; GDELT 713.859 leídas → 706.627 no relevantes → 7.232 eventos de conflicto escritos (los pares más frecuentes: RUS-UKR, ISR-PSE, USA-IRN, ISR-IRN); `event_features` 390 filas (13 tickers × 30 días). Ninguna fila rechazada en los datos reales; los motivos de rechazo se prueban con fixtures en `tests/test_spark_etl_eventos.py`.

## 4. Limitaciones verificadas

- **Alpha Vantage**
  - 25 llamadas al día en total (incluidas `SYMBOL_SEARCH` y pruebas). El 26/11 la cuota se agotó y la descarga de `EARNINGS` quedó en `_fallidas` (completar otro día).
  - Hay que esperar 1 segundo entre llamadas: si no, responde con un aviso de "ráfaga" que el adaptador reintenta.
  - Cubre Xetra (`SAP.DEX`, `RHM.DEX`) y Euronext Ámsterdam (`ASML.AMS`). **No cubre** BME (Madrid: `SAN.MC`, `ITX.MC`) ni Nasdaq Copenhague (`NOVO-B.CO`): solo existen otras líneas (Londres, Fráncfort) o el ADR, con otro precio. Estas tres no se validan.
  - `outputsize=full`, el precio ajustado y `NEWS_SENTIMENT` son premium.
  - `EARNINGS` con ADR: SAP 117 trimestres (desde 1997), ASML 109, SAN 85, NVO 92. `RNMBY` (Rheinmetall) devuelve una respuesta vacía.
- **Finnhub**
  - Los símbolos europeos dan 403 en el plan gratuito, así que se usan los ADR (misma empresa y misma fecha de resultados). El campo `hour` del ADR puede no corresponder al anuncio en la bolsa local.
  - El calendario solo devuelve el futuro y aproximadamente el último mes: la fecha más antigua devuelta fue el 28/10/2026, aunque se pidió desde el 26/11/2025. Para el histórico hace falta Alpha Vantage `EARNINGS`.
  - `company-news` devuelve como máximo unas 250 noticias por petición. Por eso se pide día a día, pero NVDA llega a ese tope en 12 de los 30 días: su recuento es un mínimo. El manifest lo registra en `avisos`.
  - Los ETF (SMH, QQQ) tienen noticias, pero no resultados.
- **Marketaux**
  - 100 llamadas al día y **3 artículos por llamada** (`meta.limit = 3`). El consumo se ve en las cabeceras `x-usagelimit-remaining`. El adaptador deja una reserva de 10 llamadas.
  - Etiqueta cada artículo con el símbolo de una sola cotización. Con el símbolo local, ITX.MC y NOVO-B.CO devolvían 0 artículos, así que se pide la acción local y su ADR a la vez.
  - La cobertura es escasa: en 30 días, SAP 9, ASML 12, Rheinmetall 2, Santander 2, Inditex 0 y Novo 20 artículos.
- **GDELT**
  - La API DOC devuelve 429 de forma persistente, pero los ficheros masivos funcionan sin clave.
  - Se usan los diarios v1 (58 columnas, uno por día, ~6 MB comprimidos) en lugar de los v2 de 15 minutos (61 columnas, 96 ficheros por día). Para una señal de 7 días basta con la granularidad diaria y son 7 descargas en lugar de 672.
  - La integridad se comprueba con el `md5sums` publicado.
  - Los países de los actores usan códigos CAMEO de 3 letras, y la geografía de la acción usa FIPS de 2 letras.

## 5. Condiciones de uso

| Fuente | Condiciones | Enlace |
|---|---|---|
| Yahoo Finance | Acceso no oficial; yfinance lo describe como "intended for personal use only" | https://github.com/ranaroussi/yfinance |
| Alpha Vantage | Términos en PDF (no se han podido revisar en detalle). Se aplica el criterio prudente de no redistribuir | https://www.alphavantage.co/terms_of_service/ |
| Finnhub | "agree to not redistribute or share access to data or derived results from the data obtained from Finnhub"; los planes son "strictly for personal use" (leído el 26/11/2026) | https://finnhub.io/terms-of-service |
| Marketaux | La página de términos no se ha podido leer (404). Se aplica el criterio prudente de no redistribuir | https://www.marketaux.com/ |
| GDELT | Uso libre y sin coste; se permite redistribuir siempre que se cite al GDELT Project con un enlace (leído el 26/11/2026) | https://www.gdeltproject.org/about.html |

Por eso, en Git solo se versionan los **manifests** de estas fuentes (URL enmascarada, fecha y SHA-256). El contenido raw se queda en local (`.gitignore`) y se regenera con `fuentes.py`. En el caso de GDELT el motivo es el tamaño (unos 44 MB por semana). Los Parquet de `clean/` y `curated/` también se regeneran con `etl_eventos.py`.

Fuente de los datos geopolíticos: The GDELT Project, https://www.gdeltproject.org/.

## 6. Pruebas

- `tests/test_fuentes.py` (sin red, con respuestas falsas): enmascarado y saneado de claves, reintentos, clasificación de los avisos de Alpha Vantage, escritura atómica y `_fallidas`, cuota agotada, ADR, paginación y reserva de Marketaux, md5 de GDELT y validación cruzada (incluido un raw alterado).
- `tests/test_spark_etl_eventos.py` (Spark, en Docker): rechazos por motivo, deduplicación, sentimiento por entidad, señal derivada, reproceso idempotente y parada sin escribir si un raw no cuadra con su SHA-256.
