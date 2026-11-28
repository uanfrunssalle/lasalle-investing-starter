# Estudio de patrones: qué ha precedido a un +10 % (2021-2026)

**Pregunta.** ¿Hay situaciones sencillas y observables (un conflicto armado, una caída de la tecnología, una caída o subida fuerte de una acción, la semana de resultados o un mercado bajista) tras las cuales una acción llegue al **+10 % al vencimiento** más a menudo de lo normal? ¿Conviene añadir instrumentos de defensa, energía u oro al universo?

**Respuesta corta.**

- Los **conflictos armados no siguen un patrón repetible**. Lo que subió en uno (la defensa en 2022 y 2023) bajó en otro (Irán 2026).
- Lo más prometedor son reglas de **precio**:
  - **rebote a 1 semana** tras una caída fuerte de la acción (12-15 % de casos con +10 %, frente a un 5 % base);
  - **momentum a 1 mes** tras una subida fuerte en 5 sesiones (30 % frente a 20 %).
- Gran parte de estas mejoras es **más volatilidad, no una dirección**: tras esas situaciones también sube la frecuencia de −10 %.
- Todo es descriptivo, con reglas simples y sin modelos. Hay que validarlo en el backtest antes de usarlo ([backtest.md](backtest.md)).

## Cómo se reproduce

```bash
# Raw propio para los candidatos (no se toca el universo ni config.toml)
uv run python download.py --start 2021-01-01 --end 2026-11-25 \
    --tickers LMT,NOC,RTX,ITA,XLE,XOM,GLD,SPY --output lake/raw/estudio/yahoo
# Cálculo con Spark (misma imagen que el ETL)
docker compose run --rm etl --master local[2] /workspace/scripts/estudio_patrones.py \
    --resultados /workspace/lake/raw/alphavantage/_fallidas/20261126T163615782199Z
```

| Dato | Origen |
|---|---|
| Universo (13 tickers) | `lake/clean/prices` (Parquet del ETL, ya pasado por la calidad), `adj_close` |
| Candidatos y SPY (8) | `lake/raw/estudio/yahoo/<run>/` con `manifest.json`. Se leen con las funciones del ETL, que comprueban el SHA-256 antes de leer. La carpeta queda fuera de `lake/raw/yahoo` para no mezclarse con el universo |
| Fechas de resultados | Alpha Vantage `EARNINGS` (ver bloque D). Se verifica el SHA-256 de cada fichero |

**Salidas:**

- `reports/estudio_patrones.json`: todo, con el método.
- `reports/estudio_patrones_eventos*.csv`: eventos por instrumento, sector e instrumento-resumen.
- `reports/estudio_patrones_caidas.csv`: caídas de la tecnología.
- `reports/estudio_patrones_reglas.csv`: patrones por ticker, sector y universo.
- `reports/estudio_patrones_resultados.csv`: resultados trimestrales.

**Definiciones comunes.**

- **Rendimiento a h:** `adj_close[t+h] / adj_close[t] − 1`, con h = 5, 20 y 63 sesiones del mercado de cada instrumento (1W, 1M y 3M).
- **Alcanza +10 %:** rendimiento **al vencimiento** ≥ 10 %. Es el criterio de la plataforma: no cuenta el máximo intermedio.
- **Frecuencia base:** porcentaje de **todas** las sesiones de 2021-2026 con +10 % al vencimiento. En el universo es un 5 % a 1W, un 20 % a 1M y un 41 % a 3M; los −10 % son un 4 %, un 12 % y un 18 %.
- **Días y episodios:** las condiciones se cumplen a menudo varios días seguidos, con ventanas que se solapan. Por eso también se cuentan los **episodios** (el primer día en que se cumple), que son casi independientes entre sí.

Sectores:

| Sector | Instrumentos |
|---|---|
| Tecnología | NVDA, AMD, PLTR, AAPL, SMH, QQQ, SAP.DE, ASML.AS |
| Defensa | LMT, NOC, RTX, ITA, RHM.DE |
| Energía | XLE, XOM |
| Oro | GLD |
| Mercado | SPY |
| Otros | TSLA, SAN.MC, ITX.MC, NOVO-B.CO |

---

## A. Eventos geopolíticos

| Id | Evento | Fecha | Primera sesión | Base |
|---|---|---|---|---|
| ucrania_2022 | Invasión rusa de Ucrania | jue 24/02/2022 (madrugada) | 24/02/2022 | 23/02/2022 |
| hamas_2023 | Ataque de Hamás a Israel | sáb 07/10/2023 | 09/10/2023 | 06/10/2023 |
| israel_iran_2025 | Ataques de Israel a Irán | vie 13/06/2025 (madrugada en Irán) | 13/06/2025 | 12/06/2025 |
| eeuu_iran_2025 | Bombardeo de EE. UU. a instalaciones nucleares iraníes | dom 22/06/2025 | 23/06/2025 | 20/06/2025 |
| guerra_iran_2026 | Inicio de la guerra de EE. UU. e Israel contra Irán | sáb 28/02/2026 (~06:15 UTC) | 02/03/2026 | 27/02/2026 |

- La fecha de 2026 se ha comprobado en Wikipedia ("2026 Iran war": primeros ataques el 28/02/2026 hacia las 09:45 IRST).
- Los dos eventos de junio de 2025 se solapan, así que en la práctica hay unos 4 episodios independientes.
- Base = cierre de la sesión anterior a la primera sesión afectada.

**Rendimiento medio por sector (%):**

| Evento | Tecnología 1W / 1M / 3M | Defensa 1W / 1M / 3M | Energía 1W / 1M / 3M | Oro 1W / 1M / 3M | SPY 1W / 1M / 3M |
|---|---|---|---|---|---|
| Ucrania 2022 | +6,2 / +8,8 / **−15,8** | **+22,2 / +27,5 / +28,0** | +6,4 / +11,5 / +25,0 | +0,8 / +2,0 / −2,3 | +3,8 / +5,5 / −6,4 |
| Hamás 2023 | +0,5 / +3,7 / +14,1 | **+10,1 / +13,5 / +20,3** | +3,5 / +0,8 / −3,2 | +5,4 / +8,9 / +10,7 | +0,5 / +1,2 / +10,9 |
| Israel-Irán jun. 2025 | −0,1 / +8,4 / +14,5 | +0,7 / +5,0 / +8,3 | +3,6 / +3,2 / +3,2 | −0,7 / −1,3 / +7,4 | −1,3 / +3,8 / +9,2 |
| EE. UU.-Irán jun. 2025 | +4,5 / +9,9 / +17,0 | −0,2 / +3,4 / +9,2 | −4,0 / −4,7 / −0,2 | −2,9 / +1,0 / +9,4 | +3,5 / +5,8 / +12,0 |
| Guerra de Irán 2026 | −0,6 / **−5,6** / **+36,4** | +1,1 / **−9,4 / −16,4** | +0,2 / **+12,4** / −1,4 | −2,1 / **−14,3 / −13,8** | −2,0 / −7,3 / +10,6 |

**Tecnología.** No hay una caída sistemática tras un conflicto.

- Solo cayó claramente a 1M tras el inicio de la guerra de Irán de 2026 (−5,6 %), y aun así menos que SPY.
- A 3M rebotó con fuerza: AMD +158 % y SMH +47 %.
- La caída a 3M de 2022 coincide con las subidas de tipos de la Fed.
- La hipótesis "si vuelve la guerra, la tecnología se hunde" **no se ve en los datos**. Como mucho, hay un susto de días o semanas.

**Defensa.** Sube con fuerza solo cuando el conflicto implica rearme duradero.

- Ucrania 2022: RHM.DE +57 % a 1W y +104 % a 3M; LMT y NOC, +16-18 % a 1W.
- Hamás 2023: LMT, NOC y RHM.DE superaron el +10 % a 1W.
- Episodios de Irán: apenas se movió o bajó. En 2026 cayó un −9,4 % a 1M y un −16,4 % a 3M, después de subir un +2 a +6 % en el mes previo. Ya estaba descontado.

**Energía.** Sube cuando el conflicto amenaza la oferta de petróleo y se deshace a 3M.

- Ucrania 2022: +11,5 % a 1M.
- Ormuz 2026: XLE y XOM, +12 % a 1M.
- Junio de 2025: fue negativa, porque el petróleo ya había subido antes y bajó con el alto el fuego.

**Oro.** No fue un refugio fiable: cayó un −14 % a 1M en 2026 y en ningún evento llegó al +10 % a 1W ni a 1M.

| Instrumento | +10 % tras evento / base 1W | 1M | 3M |
|---|---|---|---|
| LMT | 2/5 / 2 % | 2/5 / 11 % | 2/5 / 27 % |
| NOC | 2/5 / 1 % | 2/5 / 11 % | 4/5 / 26 % |
| RTX | 0/5 / 1 % | 2/5 / 8 % | 2/5 / 40 % |
| ITA | 0/5 / 0 % | 0/5 / 4 % | 3/5 / 22 % |
| XLE | 0/5 / 1 % | 2/5 / 13 % | 1/5 / 35 % |
| XOM | 0/5 / 1 % | 1/5 / 14 % | 1/5 / 36 % |
| GLD | 0/5 / 0 % | 0/5 / 4 % | 1/5 / 23 % |
| RHM.DE (universo) | 2/5 / 6 % | 2/5 / 24 % | 2/5 / 40 % |
| NVDA (universo) | 0/5 / 9 % | 3/5 / 32 % | 4/5 / 54 % |

Los aciertos de la defensa de EE. UU. a 1W y 1M vienen **siempre de los mismos dos eventos** (2022 y 2023). En los tres de Irán no hubo ninguno.

## B. Caídas fuertes de la tecnología (QQQ y SMH)

**Regla.**

- Un episodio empieza el primer cierre en que QQQ o SMH caen un 10 % (o un 20 %) desde su máximo.
- No se vuelve a contar hasta que el índice marca un máximo nuevo.
- Para cada episodio se mide el índice a 1W, 1M y 3M y cuántos de los 13 valores del universo llegan al +10 % al vencimiento.

| Caída | Episodios | El índice sube 1W / 1M / 3M | Universo con +10 % 1W / 1M / 3M | Base del universo |
|---|---|---|---|---|
| ≥ 10 % | 17 (16 con 1M y 3M) | 12/17 · 11/16 · 13/16 | 8 % · 25 % · 49 % | 5 % · 20 % · 41 % |
| ≥ 20 % | 5 | 4/5 · 5/5 · 3/5 | 28 % · 54 % · 43 % | 5 % · 20 % · 41 % |

**Rebote o continuación.** Lo más habitual ha sido el **rebote**: 13 de 16 episodios del −10 % estaban en positivo a 3M. Las excepciones son claras:

- **enero de 2022** (inicio del mercado bajista por los tipos de interés): QQQ y SMH siguieron cayendo un 12-14 % más y a 1M ningún valor del universo llegó al +10 %;
- SMH en **julio de 2024** y en **junio-julio de 2026**: caídas adicionales de un 11-15 % antes de recuperarse y un 3M plano o negativo.

Las caídas del −20 % (marzo de 2022, abril de 2025, agosto de 2024 y julio de 2026) dieron los mejores rebotes a 1M (54 % del universo con +10 %), pero son **solo 5 episodios** y dos se solapan entre QQQ y SMH.

**Situación a 25/11/2026 (noviembre de 2026).**

| Ticker | Desde el máximo | Fecha del máximo | Noviembre (al 25) | Mínimo del mes |
|---|---|---|---|---|
| QQQ | −16,6 % | 06/10/2026 | −8,2 % | −11,9 % (20/11) |
| SMH | −36,8 % | 22/06/2026 | −19,1 % | −23,4 % (20/11) |
| NVDA | −37,6 % | 06/10/2026 | −27,0 % | −38,7 % (20/11) |
| AMD | −37,5 % | 06/10/2026 | −19,6 % | −19,9 % (05/11) |
| PLTR | −21,7 % | 09/10/2026 | −11,1 % | −22,1 % (20/11) |
| AAPL | −0,2 % | 13/11/2026 | +3,3 % | — |

- **Fechas clave:** QQQ entró en el episodio del −10 % el **02/11/2026**. El 05/11 cayó un −6,5 % (SMH −11,2 %, AMD −17,3 %) y el 20/11, un −5,7 %. SMH ya estaba en un episodio del −20 % desde el 28/07/2026, así que noviembre no cuenta como episodio nuevo.
- **Causa según la prensa** (consultada el 26/11/2026; fuentes de calidad desigual): dudas sobre el coste, la financiación y la valoración del ciclo de inversión en IA, con el 05/11 como peor sesión del Nasdaq 100 en meses. También se citan las elecciones de mitad de mandato y la reacción a los resultados de Nvidia (récord de ingresos, pero la acción bajó).
- **Dato por confirmar:** el −14,0 % de NVDA del 20/11 y el +31,5 % del 23/11 que da Yahoo **no se han podido confirmar en prensa**. La calidad ya marcó ese salto como anómalo (> 25 %), así que conviene revisarlo con una segunda fuente (Alpha Vantage) antes de sacar conclusiones de NVDA.
- **Qué dice la historia:** tras un −10 % en QQQ, lo más frecuente ha sido el rebote a 1-3 meses. Pero el caso de 2022 demuestra que una caída puede convertirse en un mercado bajista. Y la caída actual ya es profunda: −37 % en SMH, NVDA y AMD.

## C. Patrones por acción (rebote y momentum)

Las condiciones se miden al cierre del día t, sin mirar el futuro. La tabla agrega los 13 valores del universo:

| Condición (día t) | Episodios | +10 % a 1W (base 5 %) | +10 % a 1M (base 20 %) | +10 % a 3M (base 41 %) | −10 % a 1W / 1M (base 4 % / 12 %) |
|---|---|---|---|---|---|
| Caída ≥ 10 % en 5 sesiones | 316 | **15 %** (episodios 12 %) | 28 % (24 %) | 41 % | 6 % / 14 % |
| Caída ≥ 15 % en 20 sesiones | 240 | **13 %** (13 %) | 26 % (27 %) | 38 % | 8 % / 18 % |
| Caída ≥ 8 % en un día | 116 | **14 %** (14 %) | 22 % | 48 % | 8 % / 18 % |
| Subida ≥ 10 % en 5 sesiones | 393 | 9 % (6 %) | **30 %** (31 %) | 46 % | 6 % / 17 % |
| Subida ≥ 15 % en 20 sesiones | 385 | 10 % (8 %) | 25 % (26 %) | 43 % | 4 % / 17 % |
| Subida ≥ 8 % en un día | 144 | 10 % (11 %) | **33 %** (32 %) | 45 % | 12 % / 21 % |

**Lectura.**

- **Rebote a 1W:** es la señal más clara. Tras una caída fuerte, el +10 % a 1W es unas 3 veces más frecuente que la base, y el −10 % sube mucho menos (del 4 % al 6-8 %).
- **Momentum a 1M:** tras una subida ≥ 10 % en 5 sesiones, el 30 % de los casos llega a +10 % a 1M, frente a un 20 % base. Pero el −10 % también pasa del 12 % al 17 %: es en parte volatilidad.
- **Subida de un día ≥ 8 %:** a 1W no da dirección (+10 %: 10 %; −10 %: 12 %).
- **A 3M**, ninguna condición se aleja mucho de la base (38-48 % frente a 41 %).
- **Por acción**, destacan:
  - SMH tras una caída ≥ 15 % en 20 sesiones: +10 % a 1M en un 42 % de los casos, frente a un 20 % base y solo un 9 % de −10 %, con 17 episodios;
  - ASML.AS tras una caída ≥ 10 % en 5 sesiones;
  - RHM.DE con momentum a 1M (37-41 % frente a 24 %).

  Son muestras de 15 a 30 episodios por acción: se pueden encontrar por azar.

## D. Resultados trimestrales

- **Fuente:** Alpha Vantage `EARNINGS`, con el ADR de cada empresa europea. La cuota gratuita (25 llamadas al día) **se agotó el 26/11** durante las pruebas de fuentes. Solo hay respuestas completas de **SAP.DE, ASML.AS, SAN.MC y NOVO-B.CO**. Están en `lake/raw/alphavantage/_fallidas/20261126T163615782199Z/`: la descarga quedó marcada como fallida por los tickers que faltaban, pero esos cuatro ficheros están completos y su SHA-256 cuadra con el manifiesto. Por eso se pasan de forma explícita con `--resultados`.
- **Falta:** NVDA, AMD, TSLA, PLTR y AAPL quedan **pendientes**. Basta con repetir la descarga con cuota disponible (5 llamadas) y volver a ejecutar el script.
- **Ventana:** desde el cierre anterior a `reportedDate` hasta +5 sesiones. Así recoge la reacción tanto si la empresa publica antes de la apertura como tras el cierre.

| Ticker | Publicaciones (2021-2026) | \|mov.\| ≥ 10 % en la semana / base | +10 % a 1W / base | +10 % a 1M / base |
|---|---|---|---|---|
| ASML.AS | 24 | **29 %** / 7 % | 13 % / 3 % | 29 % / 21 % |
| SAP.DE | 24 | **13 %** / 2 % | 8 % / 1 % | 17 % / 10 % |
| SAN.MC | 24 | **13 %** / 4 % | 8 % / 2 % | 21 % / 16 % |
| NOVO-B.CO | 24 | 4 % / 5 % | 0 % / 2 % | 13 % / 15 % |
| **Total** | 96 | **15 %** / ~5 % | 7 % / ~2 % | — |

La semana de resultados concentra los movimientos grandes, unas 3 veces más que una semana cualquiera, **en las dos direcciones**. Es una señal de **riesgo y volatilidad, no de dirección**. NOVO es la excepción: sus grandes caídas de 2025-2026 llegaron con avisos de previsiones fuera del calendario de resultados.

Aproximación por precios para todo el universo: las condiciones "caída o subida ≥ 8 % en un día" del bloque C recogen en gran parte reacciones a resultados.

## E. Contexto de mercado

| Régimen (día t) | +10 % a 1W / 1M / 3M | −10 % a 1W / 1M / 3M |
|---|---|---|
| SPY por debajo de su media de 200 sesiones | 8 % / 28 % / 43 % | 6 % / 16 % / 22 % |
| SPY por encima | 4 % / 18 % / 40 % | 3 % / 12 % / 20 % |
| Base | 5 % / 20 % / 41 % | 4 % / 12 % / 18 % |

- Con el mercado bajista hay más movimiento en las dos direcciones (+28 % frente a −16 % a 1M). Es un indicador de volatilidad útil como filtro, no una señal por sí sola. Son solo unos 15 periodos distintos por debajo de la media en 2021-2026.
- **Fed y macro:** no se incluyen. No hay un calendario de reuniones de la Fed ni datos macro en el lake, y esta tarea no añade fuentes nuevas. Se podría añadir más adelante como un fichero estático con las fechas oficiales del FOMC.

## Limitaciones (importante para no sobreinterpretar)

1. **Muestras pequeñas:** 5 eventos geopolíticos (con 2 solapados), 5 caídas del −20 % y 15-30 episodios por acción. Nada de esto permite inferencia estadística.
2. **Sobreajuste por comparaciones múltiples:** se han probado 8 condiciones × 3 horizontes × 21 instrumentos y sectores. Algunas "mejoras" saldrán por azar. Una regla solo vale si funciona **fuera de la muestra** en la que se ha encontrado.
3. **Volatilidad frente a dirección:** casi todas las condiciones aumentan a la vez el +10 % y el −10 %. Para la plataforma, que solo premia el +10 %, eso sigue teniendo valor, pero no es una "predicción de subida".
4. **Factores mezclados** (tipos, IA, resultados): no se aíslan.
5. **Calendario:** los europeos se miden en sus sesiones y su moneda, y el relativo frente a SPY no corrige el tipo de cambio.
6. Faltan las fechas de resultados de los 5 valores de EE. UU. (cuota de Alpha Vantage).

## Reglas que vale la pena probar en el backtest

Son reglas simples, sin modelos. Cada una debe compararse con la selección actual de la `v1`, **calibrada en 2021-2024 y validada en 2025-2026**:

1. **Rebote a 1W:** en el horizonte de 1 semana, dar prioridad a los valores con una caída ≥ 10 % en 5 sesiones o ≥ 8 % en un día (15 % y 14 % de +10 %, frente a un 5 % base).
2. **Momentum a 1M:** en el horizonte de 1 mes, dar prioridad a los valores con una subida ≥ 10 % en 5 sesiones (30 % frente a 20 %).
3. **Filtro de caída tecnológica:** si QQQ o SMH caen ≥ 20 % desde su máximo, dar prioridad a los valores más volátiles del universo a 1M (54 % frente a 20 %, **solo 5 episodios**). Con el −10 %, el efecto es pequeño.
4. **Semana de resultados como señal de volatilidad:** probar si, a 1W, conviene favorecer los valores que presentan resultados esa semana (la plataforma solo premia el +10 %) o evitarlos. Primero hay que completar las fechas de EE. UU.
5. **Régimen de mercado:** con SPY por debajo de su media de 200 sesiones, más peso a los valores volátiles. Es una regla secundaria y de efecto pequeño.

No se recomienda ninguna regla basada en conflictos armados.

## Recomendación sobre el universo

**No añadir, por ahora, LMT, NOC, RTX, ITA, XLE, XOM ni GLD al universo.**

- No hay un patrón geopolítico consistente: en el conflicto más reciente y más parecido al escenario temido (Irán 2026), la defensa y el oro **bajaron**.
- Son instrumentos poco volátiles. Su frecuencia base de +10 % a 1W y 1M (0-14 %) es muy inferior a la del universo actual, que se eligió precisamente para poder llegar al +10 %. Los patrones del bloque C también funcionan mejor en los valores volátiles.
- El universo ya cubre la defensa con RHM.DE, el candidato de defensa más volátil y el que más subió en 2022 y 2023.

Si se quiere una cobertura específica ante una nueva escalada con Irán, el candidato menos malo es **XLE a 1M**, en los choques de oferta de petróleo de 2022 y 2026. Aun así, son 2 de 5 casos y se deshizo a 3M. Habría que validarlo en el backtest antes de cambiar `config.toml`. Este estudio no garantiza ningún resultado futuro.
