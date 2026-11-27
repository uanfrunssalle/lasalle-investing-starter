# Comparativa de particionados (generado por scripts/benchmark_particiones.py)

Fecha: 2026-11-27T14:16:56+00:00 · Spark 3.5.6 · master local[2] · 5 repeticiones medidas (+1 de calentamiento) · mediana en ms y, entre paréntesis, ficheros Parquet que Spark ha leído tras la poda.

- Escenario `montaje_windows`: variantes en .work/benchmark, dentro de la carpeta del repo montada en el contenedor (Windows -> Docker Desktop/WSL2): es donde trabaja el ETL; cada operación sobre un fichero o carpeta cruza el montaje
- Escenario `disco_contenedor`: variantes en /tmp/benchmark_particiones (disco interno del contenedor, ext4 de WSL2): mismo código, sin la latencia del montaje; se borra al terminar

## Precios (clean/prices) · 19394 filas

Origen: lake/clean/prices (Delta, versión actual)

### Escenario `montaje_windows`

| Variante | Partición | Ficheros | Tamaño total | Fichero mediano | a_mes_todos_tickers | b_ticker_historico | c_ultimas_60_sesiones | d_recuento_total |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| sin_particion | — | 1 | 785.7 KB | 785.7 KB | 331 ms (1 fich.) | 272 ms (1 fich.) | 274 ms (1 fich.) | 280 ms (1 fich.) |
| year_month | year, month | 71 | 1432.3 KB | 20.2 KB | 4223 ms (1 fich.) | 7212 ms (71 fich.) | 7238 ms (71 fich.) | 7174 ms (71 fich.) |
| ticker | ticker | 13 | 1012.9 KB | 78.4 KB | 1255 ms (13 fich.) | 841 ms (1 fich.) | 829 ms (1 fich.) | 1202 ms (13 fich.) |
| year | year | 6 | 819.6 KB | 138.2 KB | 573 ms (1 fich.) | 623 ms (6 fich.) | 626 ms (6 fich.) | 612 ms (6 fich.) |

- `a_mes_todos_tickers`: Un mes concreto (2025-06) de todos los tickers: filas y cierre medio por ticker
- `b_ticker_historico`: Todo el histórico de un ticker (NVDA): fecha, cierre y cierre ajustado
- `c_ultimas_60_sesiones`: Últimas 60 sesiones de un ticker (NVDA)
- `d_recuento_total`: Recuento total de filas

### Escenario `disco_contenedor`

| Variante | Partición | Ficheros | Tamaño total | Fichero mediano | a_mes_todos_tickers | b_ticker_historico | c_ultimas_60_sesiones | d_recuento_total |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| sin_particion | — | 1 | 785.7 KB | 785.7 KB | 125 ms (1 fich.) | 106 ms (1 fich.) | 116 ms (1 fich.) | 96 ms (1 fich.) |
| year_month | year, month | 71 | 1432.3 KB | 20.2 KB | 138 ms (1 fich.) | 199 ms (71 fich.) | 193 ms (71 fich.) | 150 ms (71 fich.) |
| ticker | ticker | 13 | 1012.9 KB | 78.4 KB | 128 ms (13 fich.) | 91 ms (1 fich.) | 95 ms (1 fich.) | 98 ms (13 fich.) |
| year | year | 6 | 819.6 KB | 138.2 KB | 127 ms (1 fich.) | 102 ms (6 fich.) | 105 ms (6 fich.) | 103 ms (6 fich.) |

- `a_mes_todos_tickers`: Un mes concreto (2025-06) de todos los tickers: filas y cierre medio por ticker
- `b_ticker_historico`: Todo el histórico de un ticker (NVDA): fecha, cierre y cierre ajustado
- `c_ultimas_60_sesiones`: Últimas 60 sesiones de un ticker (NVDA)
- `d_recuento_total`: Recuento total de filas

## GDELT (todos los eventos de 7 días) · 713859 filas

Origen: lake/raw/gdelt (ZIP verificados con SHA-256 y descomprimidos en .work)

### Escenario `montaje_windows`

| Variante | Partición | Ficheros | Tamaño total | Fichero mediano | a_un_dia | b_un_pais | c_filtro_conflicto | d_recuento_total |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| sin_particion | — | 1 | 26733.5 KB | 26733.5 KB | 236 ms (1 fich.) | 244 ms (1 fich.) | 347 ms (1 fich.) | 215 ms (1 fich.) |
| date_added | date_added | 7 | 23835.4 KB | 3912.4 KB | 589 ms (1 fich.) | 803 ms (7 fich.) | 881 ms (7 fich.) | 733 ms (7 fich.) |
| actor1_country | actor1_country | 214 | 29239.2 KB | 17.0 KB | 12435 ms (214 fich.) | 4994 ms (1 fich.) | 13033 ms (213 fich.) | 12398 ms (214 fich.) |

- `a_un_dia`: Eventos añadidos un día (2026-11-22): recuento y Goldstein medio
- `b_un_pais`: Eventos con actor1 de un país (IRN) por código raíz CAMEO
- `c_filtro_conflicto`: Filtro real de geo_events: CAMEO 18-20 entre países distintos de la lista
- `d_recuento_total`: Recuento total de filas

### Escenario `disco_contenedor`

| Variante | Partición | Ficheros | Tamaño total | Fichero mediano | a_un_dia | b_un_pais | c_filtro_conflicto | d_recuento_total |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| sin_particion | — | 1 | 26733.5 KB | 26733.5 KB | 93 ms (1 fich.) | 116 ms (1 fich.) | 184 ms (1 fich.) | 92 ms (1 fich.) |
| date_added | date_added | 7 | 23835.4 KB | 3912.4 KB | 105 ms (1 fich.) | 133 ms (7 fich.) | 216 ms (7 fich.) | 92 ms (7 fich.) |
| actor1_country | actor1_country | 214 | 29239.2 KB | 17.0 KB | 815 ms (214 fich.) | 670 ms (1 fich.) | 858 ms (213 fich.) | 740 ms (214 fich.) |

- `a_un_dia`: Eventos añadidos un día (2026-11-22): recuento y Goldstein medio
- `b_un_pais`: Eventos con actor1 de un país (IRN) por código raíz CAMEO
- `c_filtro_conflicto`: Filtro real de geo_events: CAMEO 18-20 entre países distintos de la lista
- `d_recuento_total`: Recuento total de filas
