"""Regla de selección del Top 3 (decisión D5, 28/11/2026, basada en el backtest).

* 1W: regla R6 del backtest (scripts/backtest.py, docs/backtest.md). Primero los valores que han
  caído >= 10 % en las últimas 5 sesiones (los más caídos antes: rebote); el resto, por
  return_5 + 2 * volatility_20 * raíz(5), es decir, premiando la volatilidad en lugar de
  penalizarla, porque para llegar a +10 % en una semana hay que moverse.
  Fuera de muestra (2025-2026) acierta un 11,2 % frente al 6,5 % de la regla común (z = 3,3).
* 1M y 3M: la regla común de partida, sin cambios (el backtest no muestra una mejora clara).

La regla común anterior se conserva en score_comun para poder comparar antes/después
sobre los mismos datos, como pide el enunciado.
"""
import math

UMBRAL_REBOTE = 0.10
PESO_VOLATILIDAD = 2.0
PRIORIDAD = 10.0


def score_comun(row, horizon):
    """Regla común de partida: momentum de la ventana del horizonte menos 0,25 x volatilidad."""
    # Cada plazo utiliza una ventana distinta de sesiones conocidas.
    signal = {"1W": "return_5", "1M": "return_20", "3M": "return_60"}[horizon]
    return float(row[signal]) - 0.25 * float(row["volatility_20"])


def score(row, horizon):
    """Regla publicada: R6 en 1W y la regla común en 1M y 3M."""
    if horizon != "1W":
        return score_comun(row, horizon)
    return_5 = float(row["return_5"])
    if return_5 <= -UMBRAL_REBOTE:
        return PRIORIDAD - return_5
    return return_5 + PESO_VOLATILIDAD * float(row["volatility_20"]) * math.sqrt(5)
