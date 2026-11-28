# LaSalle Investing · Market Data Lake

Proyecto 1 (RA1) de **Umbert Anfruns**.

**Qué hace, en tres pasos:**
1. **Descarga** cada semana los precios diarios de 13 acciones y ETF de EE. UU. y Europa.
2. **Limpia y comprueba** los datos con PySpark y los guarda en un Data Lake (raw → clean → curated).
3. **Elige** las 3 mejores candidatas para 1 semana, 1 mes y 3 meses, y las **publica** en una API.

**API pública:** <https://lasalle-investing-starter.vercel.app/api/predictions>

---

## Guía rápida

Necesitas **Git**, **[uv](https://docs.astral.sh/uv/getting-started/installation/)** y **Docker Desktop** abierto. No hace falta instalar Python ni Java: uv instala Python 3.11 y Spark va dentro de Docker.

### Paso 1 · Descargar el proyecto e instalarlo

```bash
git clone https://github.com/uanfrunssalle/lasalle-investing-starter.git
cd lasalle-investing-starter
uv sync --locked --python 3.11
```

✅ Termina sin errores y aparece la carpeta `.venv/`.

### Paso 2 · Pasar los tests

```bash
uv run pytest -q
```

✅ Al final: `... passed, ... skipped`, sin `failed`. Algunos tests se saltan en Windows: son los de Spark que escriben ficheros, y se pasan en Docker con `docker compose run --rm tests`.

### Paso 3 · Ver la API en tu ordenador

```bash
uv run uvicorn app:app --reload
```

✅ Abre <http://127.0.0.1:8000/api/predictions>: verás un JSON con `"student": "Umbert Anfruns"` y 9 selecciones. Para parar: `Ctrl+C`.

### Paso 4 · Actualizar los datos y publicar (el ciclo completo)

```bash
uv run python download.py --start 2021-01-01
docker compose run --rm etl
uv run python publish.py
```

| Comando | Qué hace | ✅ Qué debes ver |
|---|---|---|
| `download.py` | Baja los precios de Yahoo hasta ayer | `Raw conservado en .../lake/raw/yahoo/<fecha y hora>` |
| `docker compose run --rm etl` | Spark comprueba, limpia y calcula señales | Un resumen JSON y el fichero `reports/quality.json` con `"result": "ok"` o `"warning"` |
| `publish.py` | Elige el Top 3 y escribe el resultado | `Publicadas 9 selecciones para Umbert Anfruns` |

La primera vez, el paso del ETL tarda más: baja la imagen de Spark y Delta Lake. Vuelve a abrir la API del paso 3 y verás la nueva fecha en `generated_at`.

**Si algo va mal, no se publica nada malo.** Si la calidad de los datos falla, el ETL se para (código de salida `2`) y `publish.py` mantiene la última publicación buena.

### Paso 5 (opcional) · Fuentes extra y nube

Necesitan claves gratuitas. Copia `.env.example` a `.env` y rellena solo lo que vayas a usar (`.env` nunca se sube a GitHub). Ver las [secciones 5](#5-fuentes) y [10](#10-lake-en-la-nube-cloudflare-r2).

---

## Índice

1. [Cómo funciona](#1-cómo-funciona)
2. [Qué pide el enunciado y dónde está](#2-qué-pide-el-enunciado-y-dónde-está)
3. [Universo](#3-universo)
4. [Data Lake](#4-data-lake)
5. [Fuentes](#5-fuentes)
6. [Calidad de datos](#6-calidad-de-datos)
7. [Selección del Top 3](#7-selección-del-top-3)
8. [API y despliegue](#8-api-y-despliegue)
9. [Publicación automática cada semana](#9-publicación-automática-cada-semana)
10. [Lake en la nube (Cloudflare R2)](#10-lake-en-la-nube-cloudflare-r2)
11. [Ampliaciones realizadas](#11-ampliaciones-realizadas)
12. [Decisiones y límites](#12-decisiones-y-límites)
13. [Comandos útiles](#13-comandos-útiles)
14. [Estructura del repositorio](#14-estructura-del-repositorio)
15. [Versión v1 y evidencias](#15-versión-v1-y-evidencias)
16. [Uso de IA](#16-uso-de-ia)

## 1. Cómo funciona

```text
 config.toml ─ lista de 13 tickers
      │
 1. download.py ─────► lake/raw/      respuesta original de Yahoo, sin tocar + manifest (URL, fecha, SHA-256)
      │
 2. etl_spark.py ────► comprueba la huella SHA-256 del raw
    (Spark, Docker)    quality.py: rechaza, marca o para  ──► lake/quarantine/  (filas malas, con el motivo)
                       lake/clean/     precios limpios     (Delta Lake)
                       lake/curated/   señales por ticker  (Delta Lake) + features.csv
                       reports/quality.json  resultado de la calidad
      │
 3. publish.py ──────► solo si la calidad lo permite: strategy.py ordena y elige el Top 3
                       artifacts/predictions.json  +  reports/selection.json (todos los candidatos)
      │
 4. app.py (Vercel) ─► GET /api/predictions  (solo lee el fichero publicado, no recalcula nada)
```

## 2. Qué pide el enunciado y dónde está

| Requisito | Dónde |
|---|---|
| Datos raw originales con su procedencia | `lake/raw/yahoo/<descarga>/` y su `manifest.json` |
| ETL con PySpark (raw → clean → curated) | [`etl_spark.py`](etl_spark.py) |
| Controles de calidad con acción y cuarentena | [`quality.py`](quality.py), `reports/quality.json`, `lake/quarantine/` |
| Organización del lake, formatos y particiones | [`docs/data_lake.md`](docs/data_lake.md), [`docs/diccionario_datos.md`](docs/diccionario_datos.md) |
| Comparar al menos 2 fuentes | [`docs/fuentes.md`](docs/fuentes.md) |
| Publicación protegida y candidatos auditables | [`publish.py`](publish.py), `reports/selection.json` |
| API por HTTPS | <https://lasalle-investing-starter.vercel.app/api/predictions> |
| Versión `v1` y evidencias | etiqueta `v1`, [`docs/evidencias/`](docs/evidencias/README.md) |

## 3. Universo

13 instrumentos en [`config.toml`](config.toml):

| Mercado | Instrumentos | Moneda |
|---|---|---|
| EE. UU. | NVDA, AMD, TSLA, PLTR, AAPL, y los ETF SMH (semiconductores) y QQQ (Nasdaq-100) | USD |
| Europa | SAP.DE, ASML.AS, RHM.DE, SAN.MC, ITX.MC | EUR |
| Dinamarca | NOVO-B.CO | DKK |

**Por qué estos:**
- La plataforma da un acierto si el valor sube **+10 % o más**. Hacen falta valores que se muevan: tecnología, semiconductores y defensa.
- Se mezclan con valores más estables y de otros mercados para no depender de un solo sector.
- Todos tienen histórico completo desde 2021 en Yahoo.

Cada precio se queda en la moneda de su bolsa: no se convierte nada a euros.

## 4. Data Lake

| Zona | Qué hay | Formato |
|---|---|---|
| `raw/` | La respuesta original de cada descarga, sin tocar, y su manifiesto | JSON |
| `quarantine/` | Las filas rechazadas, con el motivo | Parquet |
| `clean/prices/` | Una fila por ticker y día, limpia y con su origen | **Delta Lake**, partición `year/month` |
| `clean/prices.csv` | Copia ligera de clean para mirarla sin Spark: cierre, moneda y de qué fichero raw y posición sale cada fila | CSV |
| `curated/features/` | Las señales de cada ticker en la fecha de corte | **Delta Lake**, partición `snapshot_date` |
| `curated/features.csv` | Copia de la última fotografía, la que lee `publish.py` | CSV |

**Reglas del lake:**
- **El raw no se modifica nunca.** Cada descarga crea una carpeta nueva. Si un fichero raw cambia, su huella SHA-256 no coincide y el ETL se para.
- **Si dos descargas traen el mismo día, gana la más reciente**, porque el proveedor puede corregir datos.
- **Delta Lake** guarda versiones: se puede ver cómo era una tabla antes de un cambio (*time travel*). Si los datos no cambian, no se crea una versión nueva.
- **Las señales** (`return_5`, `return_20`, `return_60`, `volatility_20`) usan el precio ajustado, para que un dividendo no parezca una caída.
- **Todos los tickers se cortan en la misma fecha.** Si uno va más de 5 días por detrás, el ETL se para.

Las particiones se eligieron midiendo tiempos ([`reports/benchmark_particiones.md`](reports/benchmark_particiones.md)). Detalle completo en [`docs/data_lake.md`](docs/data_lake.md).

## 5. Fuentes

| Fuente | Para qué | Clave en `.env` |
|---|---|---|
| **Yahoo Finance** | Fuente principal: precios diarios. Toda la selección sale de aquí. | no necesita |
| **Alpha Vantage** | Comprobar que los precios de Yahoo son correctos. Fechas de resultados. | `ALPHAVANTAGE_API_KEY` |
| **Finnhub** | Noticias y calendario de resultados | `FINNHUB_API_KEY` |
| **Marketaux** | Noticias de las acciones europeas | `MARKETAUX_API_TOKEN` |
| **GDELT** | Eventos geopolíticos (conflictos, sanciones) | no necesita |

**Resultado de la comparación:** 0 diferencias de más del 1 % entre Yahoo y Alpha Vantage. Comparativa, límites probados y condiciones de uso en [`docs/fuentes.md`](docs/fuentes.md).

Para descargarlas (paso 5 de la guía rápida):

```bash
uv run python fuentes.py alphavantage          # precios de Alpha Vantage
uv run python validar_fuentes.py               # compara con Yahoo -> reports/validacion_fuentes.json
uv run python fuentes.py finnhub noticias      # también: finnhub resultados · marketaux · gdelt
docker compose run --rm eventos                # tablas de noticias y eventos en el lake
```

Los datos de estas cuatro fuentes no se suben a GitHub (sus condiciones no lo permiten). En el repo solo están sus manifiestos y el contenido se guarda en el bucket privado de R2.

## 6. Calidad de datos

Cada control tiene una **acción** clara:

| Acción | Qué pasa | Ejemplos |
|---|---|---|
| **RECHAZAR** | La fila va a cuarentena con el motivo | precio nulo o ≤ 0, fecha futura, fin de semana, sesión descargada antes del cierre |
| **DEDUPLICAR** | Se queda una sola fila por ticker y día | el mismo día repetido en una descarga |
| **MARCAR** | La fila se queda, con un aviso | subida o bajada diaria > 25 %, Yahoo y Alpha Vantage difieren > 1 %, falta algún día suelto |
| **DETENER** | No se escribe nada y no se publica | raw alterado, moneda incoherente, menos de 61 sesiones, más de 3 días sin datos, ticker retrasado |

**Resultado:** en `reports/quality.json` el campo `result` vale:
- `ok`: todo correcto, se publica;
- `warning`: hay avisos, pero se publica;
- `blocked`: no se publica;
- `error`: el ETL ha fallado.

Los festivos de cada país no cuentan como días que faltan: el calendario de cada bolsa se deduce de los propios datos.

**Pruébalo:** `uv run python scripts/prueba_calidad.py` (con Docker) rompe un raw a propósito y comprueba que el ETL se para. Las salidas reales están en [`docs/evidencias/2026-11-26_fallo_controlado/`](docs/evidencias/2026-11-26_fallo_controlado/).

## 7. Selección del Top 3

La regla común del curso ordena por `rentabilidad reciente − 0,25 × volatilidad`. **Se ha cambiado solo para 1 semana**, porque un backtest demostró que acierta más:

| Horizonte | Regla usada |
|---|---|
| **1W** | Primero, los valores que han caído un 10 % o más en 5 días (suelen rebotar). Después, los que suben y se mueven más: `return_5 + 2 × volatility_20 × √5`. |
| **1M y 3M** | La regla común, sin cambios: ninguna alternativa mejoraba claramente. |

**Resultado del backtest a 1W** (acierto = subir +10 % o más en una semana):

| | 2021-2024 (para elegir la regla) | 2025-2026 (años no usados para elegirla) |
|---|---|---|
| Regla común | 5,1 % | 6,5 % |
| Regla nueva | 8,0 % | **11,2 %** |

Se probaron 295 semanas usando solo los datos que se conocían cada domingo. Método y todas las reglas probadas en [`docs/backtest.md`](docs/backtest.md). La puntuación solo sirve para ordenar: no es una probabilidad.

Las noticias y los conflictos se estudiaron, pero **no se usan para elegir**: no se encontró un patrón que se repita ([`docs/estudio_patrones.md`](docs/estudio_patrones.md)).

## 8. API y despliegue

- [`app.py`](app.py) solo **lee** `artifacts/predictions.json` y lo devuelve. Si el fichero no es válido, responde un error `503`, nunca datos a medias.
- Está publicada en **Vercel** (gratis, con HTTPS y sin pausas). Cada cambio en GitHub vuelve a desplegarse solo.
- **Comprobado el 28/11/2026:** responde en menos de 0,6 s (la plataforma espera hasta 8 s), también desde un móvil con datos y después de reiniciar el despliegue.

Cómo desplegarla paso a paso: [`docs/despliegue.md`](docs/despliegue.md). También funciona con Docker:

```bash
docker build -t api-inversion .
docker run --rm -p 8000:8000 api-inversion
```

## 9. Publicación automática cada semana

La GitHub Action [`semanal.yml`](.github/workflows/semanal.yml) repite el paso 4 de la guía rápida sin intervención:

1. **Sábado, 08:00 UTC:** descarga → ETL → calidad → publicación → commit. Después, Vercel despliega la versión nueva.
2. **Domingo, 12:00 UTC:** si el sábado no se pudo publicar, lo vuelve a intentar.
3. **Si la calidad falla:** no publica, mantiene la versión anterior y GitHub avisa por correo.
4. **Al final:** comprueba que la API pública ya sirve los datos nuevos.

**Para activarla** en un fork: en *Settings → Secrets and variables → Actions → Variables*, crea `PUBLICACION_ACTIVA` = `true` y `URL_API` = la URL de tu API. Para probarla sin publicar: *Actions → Publicación semanal → Run workflow* con «Ensayo» marcado.

La Action [`check.yml`](.github/workflows/check.yml) pasa los tests en cada cambio.

## 10. Lake en la nube (Cloudflare R2)

Ampliación opcional (puntos extra). El bucket privado **`lasalle-market-lake`** tiene la misma estructura que `lake/`, con un prefijo por zona:

| Prefijo en el bucket | Contenido |
|---|---|
| `raw/<fuente>/<descarga>/<TICKER>.json` | Originales, p. ej. `raw/yahoo/20261128T162340649954Z/NVDA.json`, con su `manifest.json` |
| `clean/prices/` | Tabla Delta de precios limpios |
| `curated/features/` | Tabla Delta de señales |
| `quarantine/prices/` | Filas rechazadas |

Necesita en `.env`: `R2_ACCOUNT_ID`, `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY` y `R2_BUCKET`.

```bash
uv run python storage.py subir                                         # 1. subir el raw al bucket
docker compose run --rm etl-r2                                         # 2. ETL leyendo y escribiendo en el bucket
uv run python storage.py restaurar --destino .work/recuperacion/lake   # 3. recuperar el raw desde el bucket
```

Cada fichero se comprueba con su huella SHA-256 al subir y al recuperar. Las tres operaciones están demostradas y dan los mismos números en local y en la nube ([`docs/recuperacion.md`](docs/recuperacion.md), [`docs/evidencias/2026-11-27_r2/`](docs/evidencias/2026-11-27_r2/)).

## 11. Ampliaciones realizadas

| Ampliación del enunciado | Qué se ha hecho |
|---|---|
| Guardar los datos en la nube | Lake completo en Cloudflare R2 (sección 10) |
| Añadir fuentes | Alpha Vantage, Finnhub, Marketaux y GDELT (sección 5) |
| Automatizar | Publicación semanal con GitHub Actions (sección 9) |
| Formato con historial | Delta Lake con versiones y *time travel* (sección 4) |
| Tratar datos ausentes | Calendario por bolsa, cuarentena y fecha de corte común (sección 6) |
| Cambiar la estrategia | Nueva regla a 1W justificada con backtest (sección 7) |
| Medir particiones | Benchmark con tiempos reales (sección 4) |

## 12. Decisiones y límites

**Decisiones:**
- **Yahoo como fuente principal:** tiene más histórico y cubre Europa gratis. Alpha Vantage solo comprueba, porque permite 25 consultas al día.
- **Precio ajustado:** sin ajustar, un dividendo parecería una caída.
- **Vercel y no Render:** Render se duerme y tarda en despertar más de los 8 s que espera la plataforma.

**Límites:**
- **Yahoo** no es una API oficial: puede cambiar. Hay reintentos, y una descarga fallida no se mezcla con las buenas.
- **El backtest** usa 13 valores y 5 años. La mejora a 1W es significativa, pero no garantiza el futuro.
- **El repo crece unos 2 MB por semana,** porque se guarda el raw de Yahoo. Las tablas Delta no se suben: se regeneran desde el raw.
- **El historial completo de Delta** está en el lake local y en R2. La Action reconstruye las tablas en cada ejecución.

## 13. Comandos útiles

| Comando | Para qué |
|---|---|
| `uv run python download.py --years 3` | Descargar otro periodo (también `--end AAAA-MM-DD` o `--tickers NVDA,AMD`) |
| `docker compose run --rm tests` | Tests de Spark y Delta dentro de Docker |
| `docker compose run --rm -T etl --master "local[1]" /workspace/scripts/delta_historial.py` | Ver las versiones de las tablas Delta |
| `docker compose run --rm etl --master "local[2]" /workspace/etl_spark.py --vacuum` | Borrar versiones antiguas de Delta (guarda al menos 30 días) |
| `uv run python scripts/prueba_calidad.py` | Prueba de fallo controlado y reproceso |

**Códigos de salida del ETL:** `0` = correcto (se puede publicar) · `2` = parado por la calidad · `1` = error.

## 14. Estructura del repositorio

```text
config.toml          nombre y lista de tickers
download.py          1. descarga de Yahoo
etl_spark.py         2. ETL con PySpark
quality.py              controles de calidad
strategy.py          3. regla de selección
publish.py              publicación del Top 3
app.py, common.py    4. API
fuentes.py, validar_fuentes.py, etl_eventos.py   fuentes extra
storage.py           Cloudflare R2
scripts/             backtest, estudio de patrones, benchmark, pruebas
docs/                documentación y evidencias
tests/               tests
lake/                datos (raw, clean, curated, quarantine)
reports/             informes (calidad, selección, backtest)
artifacts/           predictions.json, lo que sirve la API
```

`prepare.py` y [`DATOS.md`](DATOS.md) vienen del repositorio de partida del curso y se conservan como referencia.

## 15. Versión v1 y evidencias

La etiqueta **`v1`** marca la versión entregada de RA1. Servirá de referencia para comparar las mejoras de RA2.

```bash
git checkout v1
```

Todas las pruebas (ETL, fallo controlado, reproceso, Delta, R2, estrategia, API desde el móvil, reinicio) están en [`docs/evidencias/`](docs/evidencias/README.md).

## 16. Uso de IA

Desarrollado con asistencia de IA (IDE + Claude Code). Todos los comandos, resultados y cifras de este README se han ejecutado y comprobado. Las salidas reales están en `docs/evidencias/` y `reports/`.

---

Basado en el [repositorio de partida del curso](https://github.com/ericbellet/lasalle-investing-starter). El formato de la API no se ha cambiado.
