"""Genera el Top 3 desde los datos incluidos, sin descargar ni arrancar Spark.

Publicación protegida: antes de sustituir artifacts/predictions.json se comprueba
reports/quality.json. Si la calidad no es apta o no corresponde a las features que se
van a publicar, no se escribe nada y se conserva el último artefacto correcto.
"""
import argparse
import csv
import hashlib
import io
import json
import subprocess
import sys
from pathlib import Path

from common import ROOT, HORIZONS, FEATURES, finite, save_json, settings, utc_now, validate_payload
from strategy import score

RESULTADOS_PUBLICABLES = ("ok", "warning")
RESULTADOS_BLOQUEANTES = ("blocked", "error")
# Formato anterior a T4.2 (prepare.py y la primera versión de etl_spark.py): sin campo "result".
MOTORES_HEREDADOS = ("python-reference", "pyspark")
CAMPOS_HEREDADOS = ("engine", "read", "clean", "rejected_null_close", "snapshot_date", "source_manifest")


class PublicacionBloqueada(ValueError):
    """La calidad no permite publicar; el último artefacto correcto se conserva."""


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def huellas_equivalentes(data):
    """SHA-256 del CSV tal cual y con los finales de línea normalizados (LF y CRLF).

    Git puede convertir LF <-> CRLF al hacer checkout (core.autocrlf); el contenido es el
    mismo, así que la comprobación no debe fallar solo por el final de línea.
    """
    lf = data.replace(b"\r\n", b"\n")
    return {sha256(data), sha256(lf), sha256(lf.replace(b"\n", b"\r\n"))}


def build(student, tickers, rows, scorer=score):
    by_ticker = {}
    for row in rows:
        ticker = row["ticker"]
        if ticker in by_ticker:
            raise ValueError(f"Más de una fotografía para {ticker}.")
        by_ticker[ticker] = {**row, **{field: finite(row[field]) for field in FEATURES}}
    missing = set(tickers) - set(by_ticker)
    if missing:
        raise ValueError(f"Faltan datos de {', '.join(sorted(missing))}. Incorpóralos antes de publicar.")
    snapshots = {by_ticker[ticker]["snapshot_date"] for ticker in tickers}
    if len(snapshots) != 1:
        raise ValueError("Las acciones deben compartir fecha de corte.")
    candidates = []
    predictions = []
    for horizon in HORIZONS:
        ranking = sorted(
            [{"ticker": ticker, "horizon": horizon, "score": finite(scorer(by_ticker[ticker], horizon))} for ticker in tickers],
            key=lambda item: (-item["score"], item["ticker"]),
        )
        candidates.extend(ranking)
        predictions.extend({"ticker": item["ticker"], "horizon": horizon, "rank": rank}
                           for rank, item in enumerate(ranking[:3], 1))
    payload = validate_payload({"student": student, "generated_at": utc_now(), "predictions": predictions})
    return payload, {"snapshot_date": next(iter(snapshots)), "universe": tickers, "candidates": candidates}


def check_quality(quality_path, features_bytes, rows):
    """Control C26: decide si las features se pueden publicar según reports/quality.json.

    Devuelve un resumen para reports/selection.json o lanza PublicacionBloqueada.
    """
    quality_path = Path(quality_path)
    if not quality_path.is_file():
        raise PublicacionBloqueada(f"No existe {quality_path}: ejecuta el ETL antes de publicar.")
    quality_bytes = quality_path.read_bytes()
    try:
        quality = json.loads(quality_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise PublicacionBloqueada(f"{quality_path} no es un JSON válido: {error}.") from error
    if not isinstance(quality, dict):
        raise PublicacionBloqueada(f"{quality_path} no tiene el formato esperado.")

    if "result" in quality:
        result, legacy = quality["result"], False
        if result in RESULTADOS_BLOQUEANTES:
            motivos = "; ".join(str(m) for m in quality.get("stop_reasons") or []) or "sin detalle"
            raise PublicacionBloqueada(f"La calidad del último ETL es '{result}' ({motivos}).")
        if result not in RESULTADOS_PUBLICABLES:
            raise PublicacionBloqueada(f"Resultado de calidad desconocido: {result!r}.")
    else:
        # Formato heredado: prepare.py solo escribe quality.json cuando todo ha ido bien,
        # así que se acepta como "ok" si tiene todos los campos y los recuentos cuadran.
        faltan = [campo for campo in CAMPOS_HEREDADOS if campo not in quality]
        if faltan or quality["engine"] not in MOTORES_HEREDADOS:
            raise PublicacionBloqueada(f"quality.json sin campo 'result' y con formato desconocido (faltan: {', '.join(faltan) or 'ninguno'}).")
        recuentos = [quality[campo] for campo in ("read", "clean", "rejected_null_close")]
        if any(type(n) is not int for n in recuentos) or recuentos[0] != recuentos[1] + recuentos[2] or recuentos[1] <= 0:
            raise PublicacionBloqueada("Los recuentos de quality.json no cuadran (read != clean + rechazados).")
        result, legacy = "ok", True

    # La calidad debe corresponder a estas features y no a una ejecución anterior.
    snapshots = sorted({row.get("snapshot_date") for row in rows})
    if quality.get("snapshot_date") is None or snapshots != [quality["snapshot_date"]]:
        raise PublicacionBloqueada(
            f"La fecha de corte de quality.json ({quality.get('snapshot_date')}) no coincide con la de "
            f"features.csv ({', '.join(map(str, snapshots)) or 'vacío'}): la calidad no corresponde a estos datos.")
    esperado = (quality.get("outputs") or {}).get("features_csv_sha256")
    if esperado is not None and esperado not in huellas_equivalentes(features_bytes):
        raise PublicacionBloqueada("El SHA-256 de features.csv no coincide con el registrado en quality.json: "
                                   "las features han cambiado después del control de calidad.")

    return {"path": _relativa(quality_path), "sha256": sha256(quality_bytes), "result": result,
            "legacy_format": legacy, "engine": quality.get("engine"), "generated_at": quality.get("generated_at"),
            "features_check": "sha256" if esperado is not None else "snapshot_date",
            "warnings": quality.get("warnings") or [],
            "source_manifests": quality.get("source_manifests") or [quality.get("source_manifest")]}


def _relativa(path):
    path = Path(path).resolve()
    return path.relative_to(ROOT).as_posix() if path.is_relative_to(ROOT) else path.as_posix()


def git_commit():
    """Commit del código que publica; None si no hay git o no es un repositorio."""
    try:
        commit = subprocess.run(["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True,
                                timeout=10, check=True).stdout.strip()
        dirty = subprocess.run(["git", "status", "--porcelain", "--untracked-files=no"], cwd=ROOT,
                               capture_output=True, text=True, timeout=10, check=True).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return {"commit": None, "dirty": None}
    return {"commit": commit or None, "dirty": bool(dirty)}


def source_trace(nombres):
    """Manifiestos raw de los que salen las features, con su SHA-256 si están disponibles."""
    manifests = []
    for nombre in (n for n in nombres if n):
        nombre = str(nombre).replace("\\", "/")
        path = ROOT / nombre
        manifests.append({"path": nombre, "sha256": sha256(path.read_bytes()) if path.is_file() else None})
    return manifests


def publish(config=ROOT / "config.toml", features=ROOT / "lake/curated/features.csv", output=ROOT,
            quality=ROOT / "reports/quality.json"):
    student, tickers = settings(config)
    # Se calcula el hash y se leen las filas de los mismos bytes.
    features_bytes = Path(features).read_bytes()
    rows = list(csv.DictReader(io.StringIO(features_bytes.decode("utf-8"), newline="")))
    quality_summary = check_quality(quality, features_bytes, rows)
    payload, report = build(student, tickers, rows)
    # Validar todo antes de sustituir la última salida correcta.
    manifests = source_trace(quality_summary.pop("source_manifests"))
    report.update({"generated_at": payload["generated_at"],
                   "strategy_sha256": sha256((ROOT / "strategy.py").read_bytes()),
                   "features_sha256": sha256(features_bytes),
                   "config_sha256": sha256(Path(config).read_bytes()),
                   "source_manifest": manifests[0] if manifests else None,
                   "source_manifests": manifests,
                   "quality": quality_summary,
                   "code": git_commit()})
    save_json(Path(output) / "reports/selection.json", report)
    save_json(Path(output) / "artifacts/predictions.json", payload)
    if quality_summary["result"] == "warning":
        print(f"Aviso: se publica con calidad 'warning' ({len(quality_summary['warnings'])} avisos); "
              "queda registrado en reports/selection.json.", file=sys.stderr)
    print(f"Publicadas {len(payload['predictions'])} selecciones para {student}; {len(tickers)} acciones candidatas.")
    return payload


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=ROOT / "config.toml")
    parser.add_argument("--features", type=Path, default=ROOT / "lake/curated/features.csv")
    parser.add_argument("--quality", type=Path, default=ROOT / "reports/quality.json")
    parser.add_argument("--output", type=Path, default=ROOT, help="raíz donde se escriben artifacts/ y reports/")
    args = parser.parse_args(argv)
    try:
        publish(args.config, args.features, args.output, args.quality)
    except PublicacionBloqueada as error:
        print(f"Publicación bloqueada: {error} Se conserva el último artifacts/predictions.json.", file=sys.stderr)
        return 2
    except (OSError, ValueError, KeyError) as error:
        print(f"Publicación detenida ({type(error).__name__}): {error} Se conserva el último artifacts/predictions.json.",
              file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
