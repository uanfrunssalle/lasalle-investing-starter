# Evidencias de ejecución

Cada evidencia lleva la fecha en el nombre. Se guardan las respuestas reales obtenidas, sin editar.

| Fecha | Fichero | Qué demuestra |
|---|---|---|
| 2026-11-19 | `2026-11-19_api_base.json` / `.headers.txt` | Paso 4.1 C: la API base arranca en local y `GET /api/predictions` devuelve HTTP 200 con nueve selecciones. Dos consultas seguidas devuelven exactamente el mismo contenido y `generated_at`. Todavía con el nombre de ejemplo. |
| 2026-11-19 | `2026-11-19_health_base.json` | `GET /api/health` responde `ok` con el artefacto incluido. |
| 2026-11-26 | `2026-11-26_fallo_controlado/etl_raw_corrupto.txt` + `quality_raw_corrupto.json` | Fallo controlado (4.5): el ETL en Docker sobre una **copia** de `tests/fixtures/raw_corrupto` lee 493 filas, rechaza una por cada motivo (8) y se **bloquea** (`result: blocked`, código de salida 2) porque FIXD tiene dos monedas y FIXC solo 40 sesiones. Solo se escribe `reports/quality.json`: ni clean, ni cuarentena, ni curated, ni `features.csv`. |
| 2026-11-26 | `2026-11-26_fallo_controlado/etl_raw_sha_alterado.txt` + `quality_raw_sha_alterado.json` | Raw alterado: el SHA-256 de `FIXB.json` no coincide con el manifiesto y el ETL se detiene **antes de que Spark lea nada** (`raw_sha_mismatch`, sin `read`, código 2). |
| 2026-11-26 | `2026-11-26_fallo_controlado/publicacion_bloqueada.txt` | `publish.py` con esos `quality.json` sale con código 2 y no publica. Antes se hace una publicación de referencia en una carpeta temporal (`.work/`, nunca `artifacts/`). |
| 2026-11-26 | `2026-11-26_fallo_controlado/resumen.json` | SHA-256 de `predictions.json` antes y después del intento: idéntico en la carpeta temporal (`d7766174…0cf3`) y en el repo (`ac626483…ce96`). Los fixtures originales quedan intactos. Todas las comprobaciones son `true`. |
| 2026-11-26 | `2026-11-26_reproceso/raw_sha256_antes.txt` / `raw_sha256_despues.txt` | Reproceso: SHA-256 de los 25 ficheros de `lake/raw` antes y después de dos ejecuciones seguidas del ETL real. Son idénticos y coinciden con los manifiestos: el raw no se toca. |
| 2026-11-26 | `2026-11-26_reproceso/etl_ejecucion_1.txt` / `_2.txt` + `quality_ejecucion_1.json` / `_2.json` | Las dos ejecuciones reales dan lo mismo: leídas 19.821, rechazadas 1 (`null_close` de NOVO-B.CO, en cuarentena), sustituidas entre descargas 426, clean 19.394, `result: warning` (4 saltos >25 % marcados y 1 hueco). |
| 2026-11-26 | `2026-11-26_reproceso/huella_1.json` / `huella_2.json` / `resumen.json` | Huella del lake calculada con Spark (`scripts/huella_lake.py`): clean con 19.394 filas y 19.394 claves (ticker, date) distintas (**0 duplicados**), cuarentena con 1 fila y 0 duplicados, el mismo hash del contenido de clean, `features.csv` idéntico (`67abc4d0…48ad3`) y una sola fotografía por `snapshot_date`. Las dos huellas son idénticas. |

Comprobaciones previas del 2026-11-19: `uv sync --locked --python 3.11` correcto y `uv run pytest -q` → 6 passed.

Las evidencias del 2026-11-26 se regeneran con `uv run python scripts/prueba_calidad.py --fecha 2026-11-26` (necesita Docker). Los ficheros `.txt` muestran la salida real sin las líneas de log de Spark (INFO/WARN); los logs completos quedan en `.work/prueba_calidad/`, que no se versiona.
