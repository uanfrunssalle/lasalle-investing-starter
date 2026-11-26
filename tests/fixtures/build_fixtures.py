"""Genera los raw sintéticos de tests/fixtures/ (deterministas, formato Yahoo chart + manifest).

    uv run python tests/fixtures/build_fixtures.py

Nunca se toca lake/raw/. Los JSON se escriben en una sola línea y sin salto final, así el
SHA-256 no depende de la conversión de fin de línea de git.

* raw_ok/: FIXA, FIXB (Nueva York, USD) y FIXE (Madrid, EUR), sin defectos.
* raw_sha_alterado/: igual que raw_ok, pero el manifiesto declara un SHA-256 erróneo para
  FIXB (simula que alguien ha modificado el raw después de descargarlo).
* raw_corrupto/: dos descargas con un defecto de cada tipo (ver CORRUPCIONES y los
  recuentos esperados en tests/test_calidad.py).

Festivos sintéticos: Nueva York cierra los días de NY_HOLIDAYS y Madrid los de MAD_HOLIDAYS;
ningún ticker del mercado tiene esas fechas, así que no deben contar como huecos.
"""
import hashlib
import json
import math
import shutil
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
START, END = date(2025, 11, 3), date(2026, 3, 3)
NY_HOLIDAYS = {date(2025, 11, 27), date(2025, 12, 25), date(2026, 1, 1), date(2026, 1, 19), date(2026, 2, 16)}
MAD_HOLIDAYS = {date(2025, 12, 25), date(2025, 12, 26), date(2026, 1, 1)}
# Todo el periodo cae en horario de invierno (EE. UU. cambia el 2026-03-08 y la UE el
# 2026-03-29), así que el desfase es fijo y no hace falta la base de zonas horarias
# (Windows no la trae sin el paquete tzdata).
MARKETS = {
    "NY": {"tz": "America/New_York", "gmtoffset": -5 * 3600, "open": time(9, 30), "exchange": "NMS",
           "holidays": NY_HOLIDAYS},
    "MAD": {"tz": "Europe/Madrid", "gmtoffset": 3600, "open": time(9, 0), "exchange": "MCE",
            "holidays": MAD_HOLIDAYS},
}
DOWNLOAD_A = {"id": "20260303T200000000000Z", "at": "2026-03-03T20:00:00+00:00",
              "start": "2025-11-03", "end": "2026-03-03"}
DOWNLOAD_B = {"id": "20260304T120000000000Z", "at": "2026-03-04T12:00:00+00:00",
              "start": "2026-01-05", "end": "2026-03-02"}


def sessions(market, last=date(2026, 3, 2)):
    days, d = [], START
    while d <= last:
        if d.weekday() < 5 and d not in MARKETS[market]["holidays"]:
            days.append(d)
        d += timedelta(days=1)
    return days


def bar(market, day, i, base=100.0):
    close = round(base * (1 + 0.02 * math.sin(i / 3.0)), 4)
    return {"day": day, "ts": stamp(market, day), "open": round(close * 0.998, 4),
            "high": round(close * 1.01, 4), "low": round(close * 0.99, 4), "close": close,
            "adj": close, "volume": 1_000_000 + i}


def stamp(market, day, extra_seconds=0):
    m = MARKETS[market]
    local = datetime.combine(day, m["open"], tzinfo=timezone(timedelta(seconds=m["gmtoffset"])))
    return int(local.astimezone(timezone.utc).timestamp()) + extra_seconds


def chart(ticker, market, bars, currency):
    m = MARKETS[market]
    return {"chart": {"result": [{
        "meta": {"currency": currency, "symbol": ticker, "exchangeName": m["exchange"],
                 "instrumentType": "EQUITY", "exchangeTimezoneName": m["tz"], "gmtoffset": m["gmtoffset"],
                 "dataGranularity": "1d"},
        "timestamp": [b["ts"] for b in bars],
        "indicators": {"quote": [{k: [b[k] for b in bars] for k in ("open", "high", "low", "close", "volume")}],
                       "adjclose": [{"adjclose": [b["adj"] for b in bars]}]},
    }], "error": None}}


def write_download(root, download, files, sha_override=None):
    folder = root / "yahoo" / download["id"]
    folder.mkdir(parents=True, exist_ok=True)
    entries = []
    for ticker, market, bars, currency in files:
        content = json.dumps(chart(ticker, market, bars, currency), separators=(",", ":"))
        (folder / f"{ticker}.json").write_bytes(content.encode("utf-8"))
        sha = hashlib.sha256(content.encode("utf-8")).hexdigest()
        if sha_override and ticker in sha_override:
            sha = sha_override[ticker](sha)
        entries.append({"ticker": ticker, "file": f"{ticker}.json", "provider": "fixture sintético",
                        "downloaded_at": download["at"], "sha256": sha,
                        "requested_start": download["start"], "requested_end": download["end"],
                        "currency": currency, "exchangeTimezoneName": MARKETS[market]["tz"]})
    manifest = {"source": "fixture sintético", "run": download["id"], "requested_start": download["start"],
                "requested_end": download["end"], "tickers": [e["ticker"] for e in entries],
                "files": entries, "status": "completo"}
    (folder / "manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")


def clean_series(market, base, last=date(2026, 3, 2)):
    return [bar(market, d, i, base) for i, d in enumerate(sessions(market, last))]


def corrupt_fixb():
    """FIXB con exactamente un defecto de cada tipo (ver docstring del módulo de tests)."""
    bars = clean_series("NY", 50.0)
    by_day = {b["day"]: b for b in bars}
    by_day[date(2025, 11, 10)].update(open=None, high=None, low=None, close=None, adj=None, volume=None)  # null_close
    by_day[date(2025, 11, 11)]["close"] = float("nan")                                                  # invalid_type
    by_day[date(2025, 11, 12)]["close"] = -5.0                                                          # non_positive_price
    jump = by_day[date(2025, 12, 1)]
    jump.update(close=round(jump["close"] * 1.4, 4), high=round(jump["close"] * 1.4 * 1.01, 4))       # extreme_move x2
    low_high = by_day[date(2026, 1, 20)]
    low_high["high"], low_high["low"] = low_high["low"], low_high["high"]                              # ohlc_inconsistent
    bars = [b for b in bars if b["day"] != date(2026, 2, 10)]                                           # hueco
    extra = [
        dict(bar("NY", date(2025, 10, 31), 900, 50.0)),                                                 # out_of_range
        dict(bar("NY", date(2025, 11, 15), 901, 50.0)),                                                 # non_session_date
        dict(bar("NY", date(2026, 3, 3), 902, 50.0)),                                                   # incomplete_session
        dict(bar("NY", date(2026, 3, 4), 903, 50.0)),                                                   # future_date
    ]
    duplicated = dict(by_day[date(2026, 1, 15)])
    duplicated.update(ts=duplicated["ts"] + 3600, close=round(duplicated["close"] * 1.001, 4))         # duplicate_key
    bars = sorted(bars + extra, key=lambda b: b["ts"])
    position = next(i for i, b in enumerate(bars) if b["day"] == date(2026, 1, 15))
    bars.insert(position + 1, duplicated)
    return bars


def build():
    for name in ("raw_ok", "raw_sha_alterado", "raw_corrupto"):
        shutil.rmtree(HERE / name, ignore_errors=True)

    ok_files = [("FIXA", "NY", clean_series("NY", 100.0), "USD"),
                ("FIXB", "NY", clean_series("NY", 50.0), "USD"),
                ("FIXE", "MAD", clean_series("MAD", 20.0, date(2026, 3, 3)), "EUR")]
    write_download(HERE / "raw_ok", DOWNLOAD_A, ok_files)
    flip = {"FIXB": lambda sha: ("0" if sha[0] != "0" else "1") + sha[1:]}
    write_download(HERE / "raw_sha_alterado", DOWNLOAD_A, ok_files, sha_override=flip)

    fixf = [b for b in clean_series("MAD", 30.0, date(2026, 3, 3)) if b["day"] != date(2026, 2, 20)]
    corrupt_a = [("FIXA", "NY", clean_series("NY", 100.0), "USD"),
                 ("FIXB", "NY", corrupt_fixb(), "USD"),
                 ("FIXC", "NY", clean_series("NY", 10.0)[-40:], "USD"),
                 ("FIXD", "NY", clean_series("NY", 70.0), "USD"),
                 ("FIXE", "MAD", clean_series("MAD", 20.0, date(2026, 3, 3)), "EUR"),
                 ("FIXF", "MAD", fixf, "EUR")]
    corrupt_b = [("FIXD", "NY", [b for b in clean_series("NY", 70.0) if b["day"] >= date(2026, 1, 5)], "EUR")]
    write_download(HERE / "raw_corrupto", DOWNLOAD_A, corrupt_a)
    write_download(HERE / "raw_corrupto", DOWNLOAD_B, corrupt_b)


if __name__ == "__main__":
    build()
    print("Fixtures generadas en", HERE)
