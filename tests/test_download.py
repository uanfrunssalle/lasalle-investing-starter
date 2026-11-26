"""Pruebas de download.py sin red: urllib.request.urlopen se sustituye por un falso."""
import hashlib
import io
import json
import urllib.error
from datetime import date, timedelta

import pytest

import download


def chart(ticker, stamps, currency="USD", regular=None):
    meta = {"symbol": ticker, "currency": currency, "exchangeName": "NMS",
            "exchangeTimezoneName": "America/New_York", "instrumentType": "EQUITY"}
    if regular:
        meta["currentTradingPeriod"] = {"regular": regular}
    return json.dumps({"chart": {"result": [{"meta": meta, "timestamp": stamps,
                                             "indicators": {"quote": [{"close": [1.0] * len(stamps)}]}}],
                                 "error": None}}).encode()


class FakeResponse(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def fake_urlopen(responses, calls):
    """responses: ticker -> lista de bytes o excepciones, consumidas en orden."""
    def urlopen(request, timeout=None):
        ticker = request.full_url.split("/chart/")[1].split("?")[0]
        calls.append(ticker)
        item = responses[ticker].pop(0) if len(responses[ticker]) > 1 else responses[ticker][0]
        if isinstance(item, Exception):
            raise item
        return FakeResponse(item)
    return urlopen


STAMPS = [1782912600, 1782999000]  # 2026-07-01 y 2026-07-02 13:30 UTC


def run(monkeypatch, tmp_path, responses):
    calls = []
    monkeypatch.setattr(download.urllib.request, "urlopen", fake_urlopen(responses, calls))
    manifest = download.download(date(2026, 7, 1), date(2026, 7, 2), tickers=list(responses),
                                 output=tmp_path, sleep=lambda s: None)
    return manifest, calls


def test_complete_download_writes_literal_raw_and_full_manifest(monkeypatch, tmp_path):
    bodies = {"AAPL": chart("AAPL", STAMPS), "SAP.DE": chart("SAP.DE", STAMPS, currency="EUR")}
    manifest, _ = run(monkeypatch, tmp_path, {k: [v] for k, v in bodies.items()})
    folders = [p.name for p in tmp_path.iterdir()]
    assert folders == [manifest.parent.name] and not folders[0].startswith(".tmp")
    doc = json.loads(manifest.read_text(encoding="utf-8"))
    assert doc["status"] == "completo" and len(doc["files"]) == 2
    for entry in doc["files"]:
        raw = (manifest.parent / entry["file"]).read_bytes()
        assert raw == bodies[entry["ticker"]]  # literal
        assert entry["sha256"] == hashlib.sha256(raw).hexdigest()
        for key in ("url", "provider", "downloaded_at", "requested_start", "requested_end", "currency",
                    "exchangeTimezoneName", "first_session", "last_session", "sessions"):
            assert entry[key] not in (None, "")
        assert entry["first_session"] == "2026-07-01" and entry["last_session"] == "2026-07-02"
        assert entry["sessions"] == 2 and entry["warnings"] == []
    assert {e["ticker"]: e["currency"] for e in doc["files"]} == {"AAPL": "USD", "SAP.DE": "EUR"}


def test_retries_transient_errors_then_succeeds(monkeypatch, tmp_path):
    responses = {"AAPL": [urllib.error.URLError("timeout"), urllib.error.HTTPError("u", 503, "x", {}, None),
                          chart("AAPL", STAMPS)], "MSFT": [chart("MSFT", STAMPS)], "KO": [chart("KO", STAMPS)]}
    manifest, calls = run(monkeypatch, tmp_path, responses)
    doc = json.loads(manifest.read_text(encoding="utf-8"))
    assert calls.count("AAPL") == 3
    assert next(e for e in doc["files"] if e["ticker"] == "AAPL")["attempts"] == 3


def test_definitive_failure_publishes_nothing_and_records_it(monkeypatch, tmp_path):
    responses = {"AAPL": [chart("AAPL", STAMPS)], "BAD": [urllib.error.HTTPError("u", 404, "Not Found", {}, None)],
                 "KO": [urllib.error.URLError("caído")]}
    with pytest.raises(download.DownloadError, match="BAD, KO"):
        run(monkeypatch, tmp_path, responses)
    assert list(tmp_path.glob("*/manifest.json")) == []  # nada visible para prepare/ETL
    assert not any(p.name.startswith(".tmp") for p in tmp_path.iterdir())
    failed = list((tmp_path / "_fallidas").glob("*/manifest_fallido.json"))
    doc = json.loads(failed[0].read_text(encoding="utf-8"))
    assert doc["status"] == "fallido"
    assert {f["ticker"] for f in doc["failures"]} == {"BAD", "KO"}
    assert [e["ticker"] for e in doc["files"]] == ["AAPL"]


def test_404_is_not_retried_but_network_errors_are(monkeypatch, tmp_path):
    calls = []
    responses = {"BAD": [urllib.error.HTTPError("u", 404, "x", {}, None)], "KO": [urllib.error.URLError("x")]}
    monkeypatch.setattr(download.urllib.request, "urlopen", fake_urlopen(responses, calls))
    with pytest.raises(download.DownloadError):
        download.download(date(2026, 7, 1), date(2026, 7, 2), tickers=["BAD", "KO"], output=tmp_path,
                          retries=3, sleep=lambda s: None)
    assert calls.count("BAD") == 1 and calls.count("KO") == 3


def test_unexpected_error_leaves_no_partial_folder(monkeypatch, tmp_path):
    monkeypatch.setattr(download, "describe", lambda *a: 1 / 0)
    with pytest.raises(ZeroDivisionError):
        run(monkeypatch, tmp_path, {"AAPL": [chart("AAPL", STAMPS)]})
    assert list(tmp_path.iterdir()) == []


def test_open_session_only_adds_warning(monkeypatch, tmp_path):
    regular = {"start": STAMPS[-1], "end": 4102444800}  # sesión aún abierta (fin en 2100)
    body = chart("AAPL", STAMPS, regular=regular)
    manifest, _ = run(monkeypatch, tmp_path, {"AAPL": [body]})
    entry = json.loads(manifest.read_text(encoding="utf-8"))["files"][0]
    assert "sesión abierta" in entry["warnings"][0]
    assert (manifest.parent / "AAPL.json").read_bytes() == body


def test_end_defaults_to_yesterday_and_rejects_today_or_future():
    args = download.parse_args(["--start", "2021-01-01"])
    assert args.end == download.today_utc() - timedelta(days=1)
    for bad in (download.today_utc(), download.today_utc() + timedelta(days=3)):
        with pytest.raises(SystemExit):
            download.parse_args(["--start", "2021-01-01", "--end", bad.isoformat()])
    with pytest.raises(ValueError):
        download.download(date(2021, 1, 1), download.today_utc(), tickers=["AAPL"])


def test_years_option_builds_long_range():
    args = download.parse_args(["--years", "5", "--end", "2026-11-25"])
    assert args.start == date(2021, 11, 25)
    with pytest.raises(SystemExit):
        download.parse_args(["--years", "5", "--start", "2021-01-01"])


def test_tickers_option_replaces_config_and_reaches_download(monkeypatch, tmp_path):
    args = download.parse_args(["--start", "2026-07-01", "--end", "2026-07-02", "--tickers", " lmt, GLD ,xle",
                                "--output", str(tmp_path)])
    assert args.tickers == ["LMT", "GLD", "XLE"] and args.output == tmp_path
    assert download.parse_args(["--start", "2021-01-01"]).tickers is None  # sin la opción: config.toml
    for bad in ("", " , ", "LMT,LMT", "lmt;gld", "$$$"):
        with pytest.raises(SystemExit):
            download.parse_args(["--start", "2021-01-01", "--tickers", bad])
    # La lista llega a download() y solo se piden esos símbolos (sin red).
    responses = {t: [chart(t, STAMPS)] for t in args.tickers}
    calls = []
    monkeypatch.setattr(download.urllib.request, "urlopen", fake_urlopen(responses, calls))
    monkeypatch.setattr(download, "settings", lambda: pytest.fail("no debe leer config.toml"))
    manifest = download.download(args.start, args.end, tickers=args.tickers, output=args.output,
                                 sleep=lambda s: None)
    doc = json.loads(manifest.read_text(encoding="utf-8"))
    assert calls == ["LMT", "GLD", "XLE"] and doc["tickers"] == ["LMT", "GLD", "XLE"]
