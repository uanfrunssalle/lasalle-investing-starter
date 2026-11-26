"""Publicación protegida (control C26) y trazabilidad de reports/selection.json."""
import hashlib
import json

import pytest

import publish as publicador
from common import ROOT, validate_payload
from publish import PublicacionBloqueada, publish

TICKERS = ["ORCL", "KO", "ADBE"]
SNAPSHOT = "2026-11-20"
ANTERIOR = '{"previous": true}'


@pytest.fixture
def entorno(tmp_path):
    """Último artefacto bueno, config, features y un manifiesto raw de prueba."""
    (tmp_path / "artifacts").mkdir()
    (tmp_path / "reports").mkdir()
    (tmp_path / "artifacts/predictions.json").write_text(ANTERIOR)
    (tmp_path / "reports/selection.json").write_text(ANTERIOR)
    config = tmp_path / "config.toml"
    config.write_text('student = "Laura"\ntickers = ["ORCL", "KO", "ADBE"]\n')
    features = tmp_path / "features.csv"
    filas = ["ticker,snapshot_date,observations,return_5,return_20,return_60,volatility_20"]
    filas += [f"{t},{SNAPSHOT},100,{0.01 * i},{0.02 * i},{0.03 * i},0.02" for i, t in enumerate(TICKERS, 1)]
    features.write_bytes(("\n".join(filas) + "\n").encode())
    return {"root": tmp_path, "config": config, "features": features,
            "quality": tmp_path / "reports/quality.json"}


def escribir_calidad(entorno, **campos):
    datos = {"engine": "pyspark", "result": "ok", "stop_reasons": [], "snapshot_date": SNAPSHOT,
             "source_manifest": "lake/raw/yahoo/no-existe/manifest.json",
             "outputs": {"features_csv_sha256": hashlib.sha256(entorno["features"].read_bytes()).hexdigest()}}
    datos.update(campos)
    entorno["quality"].write_text(json.dumps(datos))
    return datos


def publicar(entorno):
    return publish(entorno["config"], entorno["features"], entorno["root"], entorno["quality"])


def sin_cambios(entorno):
    root = entorno["root"]
    return ((root / "artifacts/predictions.json").read_text() == ANTERIOR
            and (root / "reports/selection.json").read_text() == ANTERIOR)


@pytest.mark.parametrize("resultado", ["blocked", "error"])
def test_calidad_bloqueada_o_con_error_no_publica_y_conserva_artefacto(entorno, resultado):
    escribir_calidad(entorno, result=resultado, stop_reasons=["FIXC: menos de 61 sesiones"])
    with pytest.raises(PublicacionBloqueada, match=f"'{resultado}'.*FIXC"):
        publicar(entorno)
    assert sin_cambios(entorno)


def test_calidad_ausente_no_publica(entorno):
    with pytest.raises(PublicacionBloqueada, match="No existe"):
        publicar(entorno)
    assert sin_cambios(entorno)


def test_calidad_ilegible_o_resultado_desconocido_no_publica(entorno):
    entorno["quality"].write_text("{no es json")
    with pytest.raises(PublicacionBloqueada, match="JSON válido"):
        publicar(entorno)
    escribir_calidad(entorno, result="pendiente")
    with pytest.raises(PublicacionBloqueada, match="desconocido"):
        publicar(entorno)
    assert sin_cambios(entorno)


def test_fecha_de_corte_distinta_no_publica(entorno):
    escribir_calidad(entorno, snapshot_date="2026-11-13")
    with pytest.raises(PublicacionBloqueada, match="no coincide"):
        publicar(entorno)
    assert sin_cambios(entorno)


def test_features_modificadas_despues_de_la_calidad_no_publica(entorno):
    escribir_calidad(entorno)
    entorno["features"].write_bytes(entorno["features"].read_bytes().replace(b"0.02\n", b"0.03\n", 1))
    with pytest.raises(PublicacionBloqueada, match="SHA-256"):
        publicar(entorno)
    assert sin_cambios(entorno)


def test_cambio_de_final_de_linea_por_git_no_bloquea(entorno):
    escribir_calidad(entorno)
    entorno["features"].write_bytes(entorno["features"].read_bytes().replace(b"\n", b"\r\n"))
    assert len(publicar(entorno)["predictions"]) == 9


def test_calidad_warning_publica_y_lo_registra(entorno, capsys):
    escribir_calidad(entorno, result="warning",
                     warnings=[{"code": "snapshot_stale", "detail": "8 sesiones desde el corte"}])
    payload = publicar(entorno)
    assert validate_payload(payload) == payload
    seleccion = json.loads((entorno["root"] / "reports/selection.json").read_text(encoding="utf-8"))
    assert seleccion["quality"]["result"] == "warning"
    assert seleccion["quality"]["warnings"][0]["code"] == "snapshot_stale"
    assert "Aviso" in capsys.readouterr().err


def test_calidad_ok_publica_contrato_valido(entorno):
    escribir_calidad(entorno)
    payload = publicar(entorno)
    guardado = json.loads((entorno["root"] / "artifacts/predictions.json").read_text(encoding="utf-8"))
    assert guardado == payload == validate_payload(guardado)
    assert set(guardado) == {"student", "generated_at", "predictions"}


def test_formato_heredado_sin_result_se_acepta_si_cuadra(entorno):
    heredado = {"engine": "python-reference", "generated_at": "2026-11-20T10:00:00+00:00", "read": 300,
                "rejected_null_close": 1, "clean": 299, "companies": 3, "snapshot_date": SNAPSHOT,
                "source_manifest": "lake\\raw\\yahoo\\no-existe\\manifest.json"}
    entorno["quality"].write_text(json.dumps(heredado))
    publicar(entorno)
    seleccion = json.loads((entorno["root"] / "reports/selection.json").read_text(encoding="utf-8"))
    assert seleccion["quality"]["result"] == "ok"
    assert seleccion["quality"]["legacy_format"] is True
    assert seleccion["quality"]["features_check"] == "snapshot_date"
    assert seleccion["source_manifest"]["path"] == "lake/raw/yahoo/no-existe/manifest.json"


def test_formato_heredado_incompleto_o_descuadrado_no_publica(entorno):
    entorno["quality"].write_text(json.dumps({"engine": "python-reference", "snapshot_date": SNAPSHOT}))
    with pytest.raises(PublicacionBloqueada, match="formato desconocido"):
        publicar(entorno)
    entorno["quality"].write_text(json.dumps({"engine": "pyspark", "read": 10, "rejected_null_close": 0, "clean": 9,
                                              "snapshot_date": SNAPSHOT, "source_manifest": "x"}))
    with pytest.raises(PublicacionBloqueada, match="no cuadran"):
        publicar(entorno)
    assert sin_cambios(entorno)


def test_selection_tiene_trazabilidad_completa(entorno):
    manifest = sorted((ROOT / "lake/raw/yahoo").glob("*/manifest.json"))[-1]
    relativo = manifest.relative_to(ROOT).as_posix()
    escribir_calidad(entorno, source_manifest=relativo)
    publicar(entorno)
    seleccion = json.loads((entorno["root"] / "reports/selection.json").read_text(encoding="utf-8"))
    assert seleccion["source_manifest"] == {"path": relativo,
                                            "sha256": hashlib.sha256(manifest.read_bytes()).hexdigest()}
    assert seleccion["quality"]["sha256"] == hashlib.sha256(entorno["quality"].read_bytes()).hexdigest()
    assert seleccion["quality"]["result"] == "ok"
    assert seleccion["quality"]["features_check"] == "sha256"
    assert seleccion["features_sha256"] == hashlib.sha256(entorno["features"].read_bytes()).hexdigest()
    assert seleccion["config_sha256"] == hashlib.sha256(entorno["config"].read_bytes()).hexdigest()
    assert set(seleccion["code"]) == {"commit", "dirty"}
    if seleccion["code"]["commit"] is not None:
        assert len(seleccion["code"]["commit"]) == 40


def test_sin_git_la_publicacion_no_falla(entorno, monkeypatch):
    def sin_git(*args, **kwargs):
        raise FileNotFoundError("git")
    monkeypatch.setattr(publicador.subprocess, "run", sin_git)
    escribir_calidad(entorno)
    publicar(entorno)
    seleccion = json.loads((entorno["root"] / "reports/selection.json").read_text(encoding="utf-8"))
    assert seleccion["code"] == {"commit": None, "dirty": None}


def test_cli_bloqueada_devuelve_codigo_distinto_de_cero(entorno, capsys):
    escribir_calidad(entorno, result="blocked")
    codigo = publicador.main(["--config", str(entorno["config"]), "--features", str(entorno["features"]),
                              "--quality", str(entorno["quality"]), "--output", str(entorno["root"])])
    assert codigo == 2
    assert "Publicación bloqueada" in capsys.readouterr().err
    assert sin_cambios(entorno)


def test_calidad_del_repo_permite_publicar_en_carpeta_temporal(tmp_path):
    """Lo mismo que ejecuta la CI (`publish.py`), pero sin sobrescribir los ficheros del repo."""
    codigo = publicador.main(["--output", str(tmp_path)])
    assert codigo == 0
    assert validate_payload(json.loads((tmp_path / "artifacts/predictions.json").read_text(encoding="utf-8")))
