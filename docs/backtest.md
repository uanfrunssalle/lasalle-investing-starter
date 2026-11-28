# Backtest de la regla de selección (D5)

**Pregunta.** ¿La regla común de `strategy.py` (R0) es la mejor opción *sencilla* para que el Top 3 llegue al **+10 % al vencimiento**, o hay una regla simple que acierte más **en años que no se han usado para elegirla**?

**Respuesta corta.**

- **1M y 3M: mantener R0.** Premiar la volatilidad (R3) mejora algo dentro de la muestra (+4,0 y +3,3 puntos), pero fuera de muestra la mejora es pequeña (+2,5 y +1,2) y no se distingue del azar (z = 0,6 y 0,2).
- **1W: la regla R6 (rebote + volatilidad) mejora a R0 en los dos periodos**: 8,0 % frente a 5,1 % en 2021-2024 y **11,2 % frente a 6,5 % en 2025-2026** (z = 3,3). La mejora se repite en 5 de los 6 años y en las 9 variantes de su rejilla. No llega al umbral fijado de antemano (+5 puntos en los dos periodos) porque a 1W la base es de solo un 4-5 %.
- **Recomendación para D5:** cambiar **solo el horizonte 1W** a R6 y dejar 1M y 3M con R0 (fichero `strategy_candidata.py`). No necesita columnas nuevas. Con el criterio estricto fijado antes de ver los resultados, la respuesta sería mantener R0 en los tres horizontes. Decide Umbert.
- Todo son reglas simples con 1 o 2 parámetros, sin modelos ni entrenamiento.

## Cómo se reproduce

```bash
# Fechas de resultados (Alpha Vantage EARNINGS; 10 llamadas de la cuota diaria de 25).
# ITX.MC (IDEXY) no tiene datos: la descarga queda en _fallidas/ con los otros 9 completos.
uv run python fuentes.py alphavantage --funcion EARNINGS --tickers SAP.DE ASML.AS SAN.MC NOVO-B.CO ITX.MC NVDA AMD TSLA PLTR AAPL
# Backtest con Spark (misma imagen que el ETL, Delta con --packages)
docker compose run --rm etl --master local[2] /workspace/scripts/backtest.py \
    --resultados /workspace/lake/raw/alphavantage/_fallidas/20261128T112456932971Z
# Tests (lógica pura + Spark con datos sintéticos)
uv run pytest -q tests/test_spark_backtest.py      # local, con JAVA_HOME
docker compose run --rm tests                      # Python 3.8 de la imagen
```

**Salidas:**

- `reports/backtest.json`: método, parámetros elegidos, resumen, recomendación con robustez, Top 3 actual por regla y comprobaciones.
- `reports/backtest_resumen.csv`: una fila por regla × horizonte × periodo, con los parámetros elegidos en train.
- `reports/backtest_rejilla.csv`: **todas** las variantes de la rejilla en train y en test (transparencia: se ve que no se ha escogido la mejor de test).
- `reports/backtest_selecciones.csv`: cada domingo, regla, horizonte y puesto con el valor elegido, su rendimiento y si acierta.

## Método

**Simulación semanal "point-in-time".** Para cada domingo D desde el 04/04/2021 (primer domingo en que los 13 valores del universo tienen ≥ 61 sesiones, lo que necesita `return_60`):

1. **Foto del domingo.** Para cada valor se toma la **última sesión ≤ D** (normalmente el viernes; el jueves si el viernes es festivo en su mercado). Las señales (`return_5`, `return_20`, `return_60`, `volatility_20`) se calculan con ventanas de Spark que **solo miran hacia atrás** (`lag`, filas −19..0, máximo acumulado). Son las mismas fórmulas que `etl_spark.calcular_features`: el backtest recalcula la foto del 25/11/2026 y coincide con `lake/curated/features.csv` con una diferencia máxima de **0,0**.
2. **Selección.** Cada regla puntúa los 13 valores con la firma de `strategy.score(row, horizon)` y se queda con los 3 primeros, con el mismo orden que `publish.build` (puntuación descendente y, en empate, ticker).
3. **Resolución, como la plataforma.** Rendimiento = precio de la última sesión ≤ D + 7 / 28 / 91 días frente al de la última sesión ≤ D. Precio = `adj_close` (o `close` en toda la serie si al valor le faltara `adj_close`, como el ETL). **Acierto si ≥ +10 %**, al vencimiento, no el máximo intermedio.
4. Solo cuentan los domingos cuyo vencimiento ya está en el lake (última sesión común: 25/11/2026). Último domingo resuelto: 15/11/2026 (1W), 25/10/2026 (1M) y 23/08/2026 (3M).

**Datos.** `lake/clean/prices` (tabla Delta, leída con `format("delta")`, ya pasada por la calidad) y, para R5, las fechas `reportedDate` de Alpha Vantage `EARNINGS` (SHA-256 verificado contra el manifiesto) de 9 valores: SAP.DE, ASML.AS, SAN.MC, NOVO-B.CO, NVDA, AMD, TSLA, PLTR y AAPL.

**Validación (train / test).**

| Periodo | Uso | Domingos |
|---|---|---|
| Train 2021-2024 | Elegir los parámetros de cada regla y la mejor regla por horizonte | Vencimiento ≤ 31/12/2024 (1W: 195 semanas; 1M: 192; 3M: 183) |
| Purga | Nada | Domingos de 2024 que vencen en 2025 (para que ningún precio de 2025 entre en el ajuste) |
| Test 2025-2026 | Evaluar **una sola vez** lo elegido en train | Desde el 05/01/2025 (1W: 98 semanas; 1M: 95; 3M: 86) |

**Criterio de cambio, fijado antes de ver los resultados** (`recomendar()` en el script): por horizonte, la mejor regla de train sustituye a R0 solo si mejora ≥ 5 puntos **en train y en test** y, en test, la diferencia semanal frente a R0 tiene z ≥ 1,64 (con n efectivo = semanas / solape).

## Reglas comparadas

| Id | Regla | Parámetros (rejilla) | Columnas que usa |
|---|---|---|---|
| R0 | Común actual: `señal − 0,25 · volatility_20` (señal = `return_5/20/60` según el horizonte) | — | las de `features.csv` |
| R1 | **Rebote 1W:** a 1W, primero los valores con caída ≥ u en 5 sesiones (los más caídos antes); el resto, R0 | u ∈ {5, 10, 15 %} | `return_5` |
| R2 | Momentum puro: la señal sin penalizar la volatilidad | — | las de `features.csv` |
| R3 | **Premiar la volatilidad:** `señal + k · volatility_20 · √sesiones` (para un +10 % hay que moverse) | k ∈ {0,5; 1; 2} | las de `features.csv` |
| R4 | **Régimen:** si QQQ o SMH están ≥ u por debajo de su máximo, primero los más castigados del mes (`return_20` más negativo); si no, R0 | u ∈ {10, 15, 20 %} | + drawdown de QQQ/SMH (nueva) |
| R5 | **Resultados:** a 1W y 1M, primero los que presentan resultados antes del vencimiento; dentro de cada grupo, R0 | — | + fecha de resultados (nueva) |
| R6 | **Combinación R1 + R3:** a 1W, primero el rebote; el resto y los otros horizontes, R3 | u × k (9 variantes) | `return_5`, `volatility_20` |
| VOL3 | Referencia: los 3 más volátiles (`volatility_20`) | — | — |
| AZAR | Referencia: tasa esperada eligiendo al azar = media semanal del % de valores con +10 % | — | — |

- **Rejilla pequeña y justificada:** los umbrales salen del estudio de patrones (`docs/estudio_patrones.md`: caída del 10 % en 5 sesiones; caídas de QQQ/SMH del −10 % y del −20 %), con un valor por encima y otro por debajo. Los pesos de volatilidad van de "un poco" (0,5) a "domina la señal" (2). En total, 22 variantes.
- R1 solo cambia 1W, así que a 1M y 3M es idéntica a R0. R6 a 1M y 3M es R3 (su parámetro u no influye ahí).
- R3 y R6 eligen k = 2, el extremo de la rejilla. Con más peso todavía se llega a VOL3, que en test es peor a 1M y 3M: no hay motivo para ampliar la rejilla.

## Resultados

**Tabla principal: tasa de acierto (%) con los parámetros elegidos en train (aciertos / selecciones).**

| Regla | 1W train | 1W test | 1M train | 1M test | 3M train | 3M test |
|---|---|---|---|---|---|---|
| R0 | 5,1 (30/585) | 6,5 (19/294) | 23,1 (133/576) | 26,3 (75/285) | 45,0 (247/549) | 49,6 (128/258) |
| R1 | 6,8 (40/585) | 8,5 (25/294) | 23,1 (133/576) | 26,3 (75/285) | 45,0 (247/549) | 49,6 (128/258) |
| R2 | 5,1 (30/585) | 6,8 (20/294) | 23,3 (134/576) | 26,3 (75/285) | 44,6 (245/549) | 49,6 (128/258) |
| R3 | 7,5 (44/585) | 9,5 (28/294) | 27,1 (156/576) | 28,8 (82/285) | 48,3 (265/549) | 50,8 (131/258) |
| R4 | 4,8 (28/585) | 6,8 (20/294) | 24,8 (143/576) | 24,6 (70/285) | 47,5 (261/549) | 46,1 (119/258) |
| R5 | 7,2 (42/585) | 7,1 (21/294) | 26,0 (150/576) | 22,5 (64/285) | 45,0 (247/549) | 49,6 (128/258) |
| R6 | 8,0 (47/585) | 11,2 (33/294) | 27,1 (156/576) | 28,8 (82/285) | 48,3 (265/549) | 50,8 (131/258) |
| VOL3 | 8,2 (48/585) | 9,5 (28/294) | 30,4 (175/576) | 26,0 (74/285) | 45,5 (250/549) | 43,8 (113/258) |
| AZAR | 4,1 | 5,1 | 19,6 | 19,9 | 41,7 | 41,7 |

Base AZAR = tasa esperada eligiendo 3 valores al azar cada semana.

**Detalle 1W**

| Regla | Parámetros (train) | Periodo | Semanas | Aciertos | Tasa % | IC 95 % | IC 95 % con solape | Azar % | Dif. vs R0 (pp) | z vs R0 | Rend. medio % | Peor de la semana, media % |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| R0 | — | train | 195 | 30/585 | 5,1 | 3,6–7,2 | 3,6–7,2 | 4,1 | — | — | 0,8 | -3,1 |
| R0 | — | test | 98 | 19/294 | 6,5 | 4,2–9,9 | 4,2–9,9 | 5,1 | — | — | 0,2 | -4,8 |
| R1 | {u: 0.05} | train | 195 | 40/585 | 6,8 | 5,1–9,2 | 5,1–9,2 | 4,1 | +1,7 | 1,98 | 1,0 | -3,4 |
| R1 | {u: 0.05} | test | 98 | 25/294 | 8,5 | 5,8–12,3 | 5,8–12,3 | 5,1 | +2,0 | 1,10 | 0,4 | -4,2 |
| R2 | — | train | 195 | 30/585 | 5,1 | 3,6–7,2 | 3,6–7,2 | 4,1 | +0,0 | — | 0,8 | -3,2 |
| R2 | — | test | 98 | 20/294 | 6,8 | 4,4–10,3 | 4,4–10,3 | 5,1 | +0,3 | 1,00 | 0,3 | -4,7 |
| R3 | {k: 2.0} | train | 195 | 44/585 | 7,5 | 5,7–9,9 | 5,7–9,9 | 4,1 | +2,4 | 2,69 | 1,0 | -3,4 |
| R3 | {k: 2.0} | test | 98 | 28/294 | 9,5 | 6,7–13,4 | 6,7–13,4 | 5,1 | +3,1 | 2,81 | 0,6 | -5,1 |
| R4 | {u: 0.2} | train | 195 | 28/585 | 4,8 | 3,3–6,8 | 3,3–6,8 | 4,1 | -0,3 | -0,53 | 0,8 | -3,0 |
| R4 | {u: 0.2} | test | 98 | 20/294 | 6,8 | 4,4–10,3 | 4,4–10,3 | 5,1 | +0,3 | 0,58 | 0,1 | -4,7 |
| R5 | — | train | 195 | 42/585 | 7,2 | 5,4–9,6 | 5,4–9,6 | 4,1 | +2,1 | 2,60 | 1,2 | -3,4 |
| R5 | — | test | 98 | 21/294 | 7,1 | 4,7–10,7 | 4,7–10,7 | 5,1 | +0,7 | 1,00 | 0,1 | -5,0 |
| R6 | {k: 2.0, u: 0.1} | train | 195 | 47/585 | 8,0 | 6,1–10,5 | 6,1–10,5 | 4,1 | +2,9 | 3,23 | 1,0 | -3,6 |
| R6 | {k: 2.0, u: 0.1} | test | 98 | 33/294 | 11,2 | 8,1–15,3 | 8,1–15,3 | 5,1 | +4,8 | 3,28 | 0,9 | -4,8 |
| VOL3 | — | train | 195 | 48/585 | 8,2 | 6,2–10,7 | 6,2–10,7 | 4,1 | +3,1 | 2,64 | 0,7 | -3,8 |
| VOL3 | — | test | 98 | 28/294 | 9,5 | 6,7–13,4 | 6,7–13,4 | 5,1 | +3,1 | 2,23 | 0,6 | -5,2 |

**Detalle 1M**

| Regla | Parámetros (train) | Periodo | Semanas | Aciertos | Tasa % | IC 95 % | IC 95 % con solape | Azar % | Dif. vs R0 (pp) | z vs R0 | Rend. medio % | Peor de la semana, media % |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| R0 | — | train | 192 | 133/576 | 23,1 | 19,8–26,7 | 17,0–30,6 | 19,6 | — | — | 3,4 | -6,0 |
| R0 | — | test | 95 | 75/285 | 26,3 | 21,5–31,7 | 17,5–37,6 | 19,9 | — | — | 3,4 | -7,3 |
| R1 | {u: 0.05} | train | 192 | 133/576 | 23,1 | 19,8–26,7 | 17,0–30,6 | 19,6 | +0,0 | — | 3,4 | -6,0 |
| R1 | {u: 0.05} | test | 95 | 75/285 | 26,3 | 21,5–31,7 | 17,5–37,6 | 19,9 | +0,0 | — | 3,4 | -7,3 |
| R2 | — | train | 192 | 134/576 | 23,3 | 20,0–26,9 | 17,1–30,8 | 19,6 | +0,2 | 0,22 | 3,4 | -6,1 |
| R2 | — | test | 95 | 75/285 | 26,3 | 21,5–31,7 | 17,5–37,6 | 19,9 | +0,0 | — | 3,4 | -7,3 |
| R3 | {k: 2.0} | train | 192 | 156/576 | 27,1 | 23,6–30,9 | 20,5–34,9 | 19,6 | +4,0 | 1,31 | 3,2 | -6,9 |
| R3 | {k: 2.0} | test | 95 | 82/285 | 28,8 | 23,8–34,3 | 19,5–40,2 | 19,9 | +2,5 | 0,59 | 3,8 | -6,9 |
| R4 | {u: 0.2} | train | 192 | 143/576 | 24,8 | 21,5–28,5 | 18,5–32,5 | 19,6 | +1,7 | 0,61 | 4,2 | -5,9 |
| R4 | {u: 0.2} | test | 95 | 70/285 | 24,6 | 19,9–29,9 | 16,0–35,7 | 19,9 | -1,8 | -0,76 | 2,9 | -7,6 |
| R5 | — | train | 192 | 150/576 | 26,0 | 22,6–29,8 | 19,6–33,8 | 19,6 | +3,0 | 1,21 | 3,3 | -6,9 |
| R5 | — | test | 95 | 64/285 | 22,5 | 18,0–27,6 | 14,3–33,4 | 19,9 | -3,9 | -1,12 | 2,2 | -7,0 |
| R6 | {k: 2.0, u: 0.05} | train | 192 | 156/576 | 27,1 | 23,6–30,9 | 20,5–34,9 | 19,6 | +4,0 | 1,31 | 3,2 | -6,9 |
| R6 | {k: 2.0, u: 0.05} | test | 95 | 82/285 | 28,8 | 23,8–34,3 | 19,5–40,2 | 19,9 | +2,5 | 0,59 | 3,8 | -6,9 |
| VOL3 | — | train | 192 | 175/576 | 30,4 | 26,8–34,3 | 23,5–38,3 | 19,6 | +7,3 | 1,87 | 3,3 | -7,5 |
| VOL3 | — | test | 95 | 74/285 | 26,0 | 21,2–31,4 | 17,2–37,2 | 19,9 | -0,4 | -0,06 | 3,1 | -8,0 |

**Detalle 3M**

| Regla | Parámetros (train) | Periodo | Semanas | Aciertos | Tasa % | IC 95 % | IC 95 % con solape | Azar % | Dif. vs R0 (pp) | z vs R0 | Rend. medio % | Peor de la semana, media % |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| R0 | — | train | 183 | 247/549 | 45,0 | 40,9–49,2 | 31,0–59,8 | 41,7 | — | — | 12,1 | -5,9 |
| R0 | — | test | 86 | 128/258 | 49,6 | 43,6–55,7 | 29,6–69,7 | 41,7 | — | — | 17,4 | -2,1 |
| R1 | {u: 0.05} | train | 183 | 247/549 | 45,0 | 40,9–49,2 | 31,0–59,8 | 41,7 | +0,0 | — | 12,1 | -5,9 |
| R1 | {u: 0.05} | test | 86 | 128/258 | 49,6 | 43,6–55,7 | 29,6–69,7 | 41,7 | +0,0 | — | 17,4 | -2,1 |
| R2 | — | train | 183 | 245/549 | 44,6 | 40,5–48,8 | 30,7–59,5 | 41,7 | -0,4 | -0,39 | 12,3 | -5,9 |
| R2 | — | test | 86 | 128/258 | 49,6 | 43,6–55,7 | 29,6–69,7 | 41,7 | +0,0 | — | 17,4 | -2,1 |
| R3 | {k: 2.0} | train | 183 | 265/549 | 48,3 | 44,1–52,4 | 33,9–62,9 | 41,7 | +3,3 | 0,52 | 12,1 | -7,2 |
| R3 | {k: 2.0} | test | 86 | 131/258 | 50,8 | 44,7–56,8 | 30,6–70,7 | 41,7 | +1,2 | 0,20 | 19,2 | -1,8 |
| R4 | {u: 0.2} | train | 183 | 261/549 | 47,5 | 43,4–51,7 | 33,3–62,2 | 41,7 | +2,6 | 0,41 | 13,1 | -4,0 |
| R4 | {u: 0.2} | test | 86 | 119/258 | 46,1 | 40,1–52,2 | 26,7–66,8 | 41,7 | -3,5 | -0,71 | 15,8 | -4,3 |
| R5 | — | train | 183 | 247/549 | 45,0 | 40,9–49,2 | 31,0–59,8 | 41,7 | +0,0 | — | 12,1 | -5,9 |
| R5 | — | test | 86 | 128/258 | 49,6 | 43,6–55,7 | 29,6–69,7 | 41,7 | +0,0 | — | 17,4 | -2,1 |
| R6 | {k: 2.0, u: 0.05} | train | 183 | 265/549 | 48,3 | 44,1–52,4 | 33,9–62,9 | 41,7 | +3,3 | 0,52 | 12,1 | -7,2 |
| R6 | {k: 2.0, u: 0.05} | test | 86 | 131/258 | 50,8 | 44,7–56,8 | 30,6–70,7 | 41,7 | +1,2 | 0,20 | 19,2 | -1,8 |
| VOL3 | — | train | 183 | 250/549 | 45,5 | 41,4–49,7 | 31,5–60,3 | 41,7 | +0,5 | 0,07 | 10,9 | -9,2 |
| VOL3 | — | test | 86 | 113/258 | 43,8 | 37,9–49,9 | 24,9–64,7 | 41,7 | -5,8 | -0,52 | 13,7 | -7,9 |

- **IC 95 %**: intervalo de Wilson con todas las selecciones. **IC 95 % con solape**: el mismo con n efectivo = selecciones / solape (1, 4 y 13 semanas a 1W, 1M y 3M), más honesto a 1M y 3M.
- **z vs R0**: diferencia semanal media de tasa (regla − R0) dividida por su error típico con n efectivo = semanas / solape. Es una comparación **emparejada** (mismos domingos y mismos datos).
- **Peor de la semana, media**: el peor de los 3 valores elegidos cada semana, promediado. Mide el riesgo de la selección.

## Lectura

**Todas las reglas superan al azar**, también R0: el universo tiene valores muy volátiles y casi cualquier ordenación razonable los favorece un poco.

**1W.** Es el único horizonte con una mejora consistente:

| Regla elegida | Train (R0) | Test (R0) | z test | Variantes de la rejilla que mejoran a R0 en train y test | Años en que mejora a R0 |
|---|---|---|---|---|---|
| R6 (u = 10 %, k = 2) | 8,0 % (5,1 %) | 11,2 % (6,5 %) | 3,28 | 9 de 9 | 5 de 6 (no en 2021) |

| Año | 2021 | 2022 | 2023 | 2024 | 2025 | 2026 |
|---|---|---|---|---|---|---|
| R0 a 1W | 5,1 % | 3,2 % | 6,3 % | 5,9 % | 5,8 % | 7,2 % |
| R6 a 1W | 4,3 % | 7,7 % | 10,1 % | 9,2 % | 11,5 % | 10,9 % |

- La mejora viene sobre todo de **dejar de penalizar la volatilidad** (R3 sola: 9,5 % en test) y, en segundo lugar, del **rebote** (R1 sola: 8,5 %). Juntas suman.
- El riesgo no empeora: el peor valor de cada semana pierde de media un −4,8 % con R6 y un −4,8 % con R0 en test.
- Aun así, son **33 aciertos de 294** en test: la tasa sube de ~1 acierto cada 5 semanas a ~1 cada 3 semanas.

**1M y 3M.** R3 (premiar la volatilidad) gana en train, pero en test la mejora es pequeña y compatible con el azar (z = 0,6 y 0,2). VOL3 gana más que nadie en train a 1M (30,4 %) y después cae al 26,0 % en test, por debajo de R0: un ejemplo de por qué no se decide con el periodo de ajuste.

**Reglas descartadas.**

- **R4 (régimen de caída tecnológica):** en test es peor que R0 a 1M (−1,8 puntos) y a 3M (−3,5). La hipótesis "con QQQ/SMH a −20 %, comprar lo más castigado" no se confirma fuera de muestra. Ojo: **ahora mismo está activa** (SMH −36,8 % desde su máximo).
- **R5 (resultados):** a 1W mejora en train (+2,1 puntos, z = 2,6) pero no en test (+0,7). A 1M es peor en test (−3,9). Además, para usarla cada semana haría falta un calendario de resultados futuros (Alpha Vantage `EARNINGS` solo da fechas pasadas) y ITX.MC no tiene datos.
- **R2 (momentum puro):** prácticamente igual que R0, porque la penalización de R0 (0,25 · volatilidad diaria) es muy pequeña frente a la señal. En la práctica, **R0 ya es casi momentum puro**.

## Top 3 actual: antes y después (datos hasta el 25/11/2026)

Calculado con `publish.build` sobre `lake/curated/features.csv`, con R0 y con `strategy_candidata.score` (lo mismo da el backtest en `reports/backtest.json` → `top3_actual`):

| Horizonte | R0 (actual, `strategy.py`) | Candidata (R6 a 1W + R0) | Motivo del cambio |
|---|---|---|---|
| 1W | PLTR, NOVO-B.CO, AAPL | **AMD, ASML.AS, NVDA** | AMD (−23,4 % en 5 sesiones) y ASML.AS (−10,2 %) entran por rebote; NVDA es el más volátil (8,5 % diario) |
| 1M | NOVO-B.CO, AAPL, ITX.MC | NOVO-B.CO, AAPL, ITX.MC | sin cambio |
| 3M | AAPL, TSLA, SAP.DE | AAPL, TSLA, SAP.DE | sin cambio |

La candidata solo cambia 1W y lo hace hacia valores tecnológicos que acaban de caer con fuerza. Es coherente con la regla, pero concentra el riesgo en un solo sector en plena corrección (QQQ −16,6 %, SMH −36,8 % desde máximos).

## Advertencias

1. **Muestra pequeña.** 98 semanas de test a 1W, 95 a 1M y 86 a 3M. Los intervalos de confianza de R0 y R6 a 1W se solapan (6,5 % [4,2-9,9] frente a 11,2 % [8,1-15,3]); la comparación emparejada (z = 3,3) es más fuerte porque compara los mismos domingos.
2. **Selecciones solapadas a 1M y 3M.** Dos domingos seguidos comparten 3 de 4 semanas (1M) o 12 de 13 (3M): no son casos independientes. Por eso se da el IC "con solape" y z con n efectivo. A 3M quedan, en la práctica, unas 7 observaciones independientes en test.
3. **Los 3 valores de una semana están correlacionados** (mismo mercado y, a menudo, mismo sector).
4. **`adj_close` se recalcula hacia atrás** con cada dividendo o split. El precio "visto" un domingo de 2022 no es exactamente el de entonces. El sesgo es pequeño (los dividendos del universo son bajos) y afecta igual a todas las reglas.
5. **Sesgo de supervivencia.** El universo se eligió en 2026 sabiendo qué valores se han movido (NVDA, AMD, PLTR…). Favorece a las reglas que premian la volatilidad: parte de la ventaja de R3/R6 puede deberse a eso.
6. **Fechas de resultados (R5):** se usan las reales (`reportedDate`), suponiendo que el calendario se conocía de antemano. Faltan ITX.MC (sin datos en Alpha Vantage) y RHM.DE (no se pidió).
7. **Comparaciones múltiples.** 7 reglas, 22 variantes y 3 horizontes. Algunas mejoras de train son azar (VOL3 a 1M es un ejemplo). Por eso la decisión se toma con el test, que solo se mira una vez.
8. **No es una garantía.** Un backtest dice qué habría pasado con estas reglas en 2021-2026; no predice el campeonato.

## Recomendación para D5 (decide Umbert)

- **1M y 3M: mantener R0.** Ninguna alternativa mejora con claridad fuera de muestra.
- **1W: cambiar a R6 (rebote ≥ 10 % en 5 sesiones primero; el resto, `return_5 + 2 · volatility_20 · √5`).** Es la única mejora que aparece en train y en test, en 5 de 6 años y en todas las variantes. Solo usa columnas que ya existen, así que el cambio sería copiar la función de `strategy_candidata.py` a `strategy.py` (con su test) y documentarlo en el README. No hace falta tocar el ETL.
- **Si se prefiere el criterio estricto** fijado de antemano (+5 puntos en los dos periodos), se mantiene R0 en los tres horizontes: a 1W la mejora es de +2,9 puntos en train y +4,8 en test.

`strategy.py`, `publish.py` y `artifacts/` no se han modificado.

## Decisión tomada (28/11/2026)

Se adopta la recomendación: **R6 en 1W** y la **regla común en 1M y 3M**. `strategy.py` contiene la regla publicada (`score`) y conserva la anterior (`score_comun`). Antes/después con los mismos datos: `docs/evidencias/2026-11-28_estrategia/antes_despues.json`.
