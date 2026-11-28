"""Regla R6 del backtest (D5). ADOPTADA el 28/11/2026 en strategy.py (1W); se conserva para los tests del backtest.

Misma firma que strategy.score(row, horizon) y solo usa columnas que ya tiene features.csv
(return_5 y volatility_20), así que adoptarla consistiría en copiar esta función a strategy.py.

* 1W (regla R6 de scripts/backtest.py, parámetros elegidos solo con 2021-2024):
  primero los valores que han caído >= 10 % en las últimas 5 sesiones (los más caídos antes,
  rebote); el resto, por return_5 + 2 * volatility_20 * raíz(5), es decir, premiando la
  volatilidad en lugar de penalizarla, porque para llegar a +10 % en una semana hay que moverse.
* 1M y 3M: la regla común sin cambios (el backtest no muestra una mejora clara fuera de muestra).

Resultados y advertencias en docs/backtest.md.
"""
import math

from strategy import score_comun

UMBRAL_REBOTE = 0.10
PESO_VOLATILIDAD = 2.0
PRIORIDAD = 10.0


def score(row, horizon):
    if horizon != "1W":
        return score_comun(row, horizon)
    return_5 = float(row["return_5"])
    if return_5 <= -UMBRAL_REBOTE:
        return PRIORIDAD - return_5
    return return_5 + PESO_VOLATILIDAD * float(row["volatility_20"]) * math.sqrt(5)
