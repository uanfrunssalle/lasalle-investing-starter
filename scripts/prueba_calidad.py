"""Prueba reproducible de fallo controlado y reproceso (enunciado, apartado 4.5).

    uv run python scripts/prueba_calidad.py              # requiere Docker en marcha
    uv run python scripts/prueba_calidad.py --fecha 2026-11-26

1. Fallo controlado (nunca sobre el raw real; se trabaja con COPIAS de los fixtures en .work/):
   * ETL sobre tests/fixtures/raw_corrupto      -> result=blocked, salida != 0, sin features.csv.
   * ETL sobre tests/fixtures/raw_sha_alterado  -> blocked antes de leer (SHA-256 del manifiesto).
   * publish.py con esos quality.json           -> salida != 0 y predictions.json no cambia
     (SHA-256 antes/después de una publicación temporal y de artifacts/predictions.json del repo).
2. Reproceso: el ETL real dos veces seguidas. Raw intacto (SHA-256 antes/después y contra el
   manifiesto), mismos recuentos, features.csv idéntico, 0 duplicados en clean y en cuarentena.

Las evidencias se guardan en docs/evidencias/<fecha>_fallo_controlado/ y <fecha>_reproceso/.
Los logs completos de Spark quedan en .work/prueba_calidad/ (no se versionan). Al terminar,
lake/ y reports/quality.json del repo quedan con la última ejecución real del ETL.
No publica nunca en artifacts/: las publicaciones de prueba van a .work/prueba_calidad/publicacion.
"""
import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
from datetime import date
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
TRABAJO = REPO / ".work" / "prueba_calidad"
FIXTURES = REPO / "tests" / "fixtures"
UNIVERSOS = {"raw_corrupto": ["FIXA", "FIXB", "FIXC", "FIXD", "FIXE", "FIXF"],
             "raw_sha_alterado": ["FIXA", "FIXB", "FIXE"]}
# Ruido de log4j/Spark y de docker compose que no aporta a la evidencia (el log completo queda en .work/).
RUIDO = re.compile(r"^(\d{2}/\d{2}/\d{2} \d{2}:\d{2}:\d{2} (INFO|WARN)|\s*Container |Using Spark's default log4j"
                   r"|Setting default log level|To adjust logging level|\s*$)")


def sha256(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def huellas_carpeta(carpeta):
    return {p.relative_to(carpeta).as_posix(): sha256(p) for p in sorted(Path(carpeta).rglob("*")) if p.is_file()}


def contenedor(ruta):
    """Ruta del repo vista desde el contenedor (el repo se monta en /workspace)."""
    return "/workspace/" + Path(ruta).resolve().relative_to(REPO).as_posix()


def ejecutar(nombre, comando):
    """Ejecuta un comando, guarda el log completo en .work y devuelve (código, salida filtrada)."""
    entorno = dict(os.environ, PYTHONUTF8="1")          # acentos correctos también en Windows
    proceso = subprocess.run(comando, cwd=REPO, capture_output=True, text=True, encoding="utf-8",
                             errors="replace", env=entorno)
    (TRABAJO / f"{nombre}.log").write_text(proceso.stdout + "\n--- stderr ---\n" + proceso.stderr, encoding="utf-8")
    lineas = [l for l in (proceso.stdout + proceso.stderr).splitlines() if not RUIDO.match(l)]
    visible = " ".join("python" if c == sys.executable else c for c in comando)
    visible = visible.replace(str(REPO) + os.sep, "").replace("\\", "/")
    texto = "$ " + visible + "\n" + "\n".join(lineas) + f"\n[código de salida: {proceso.returncode}]\n"
    return proceso.returncode, texto


def etl(nombre, *argumentos):
    return ejecutar(nombre, ["docker", "compose", "run", "--rm", "-T", "etl", "--master", "local[2]",
                             "/workspace/etl_spark.py", *argumentos])


def huella(nombre):
    destino = TRABAJO / f"{nombre}.json"
    codigo, texto = ejecutar(nombre, ["docker", "compose", "run", "--rm", "-T", "etl", "--master", "local[1]",
                                      "/workspace/scripts/huella_lake.py", "--salida", contenedor(destino)])
    if codigo != 0:
        raise SystemExit(f"No se ha podido calcular la huella {nombre}:\n{texto}")
    return json.loads(destino.read_text(encoding="utf-8"))


def publicar(nombre, *argumentos):
    return ejecutar(nombre, [sys.executable, "publish.py", "--output", str(TRABAJO / "publicacion"), *argumentos])


def guardar(carpeta, nombre, contenido):
    path = carpeta / nombre
    if isinstance(contenido, (dict, list)):
        contenido = json.dumps(contenido, ensure_ascii=False, indent=2) + "\n"
    path.write_text(contenido, encoding="utf-8")
    return path


def reproceso(evidencias):
    """El ETL real dos veces seguidas sobre el mismo raw."""
    raw_antes = huellas_carpeta(REPO / "lake/raw")
    guardar(evidencias, "raw_sha256_antes.txt", "".join(f"{h}  lake/raw/{n}\n" for n, h in raw_antes.items()))
    huellas, codigos = [], []
    for i in (1, 2):
        codigo, texto = etl(f"etl_real_{i}")
        codigos.append(codigo)
        guardar(evidencias, f"etl_ejecucion_{i}.txt", texto)
        shutil.copyfile(REPO / "reports/quality.json", evidencias / f"quality_ejecucion_{i}.json")
        huellas.append(huella(f"huella_{i}"))
        guardar(evidencias, f"huella_{i}.json", huellas[-1])
    raw_despues = huellas_carpeta(REPO / "lake/raw")
    guardar(evidencias, "raw_sha256_despues.txt", "".join(f"{h}  lake/raw/{n}\n" for n, h in raw_despues.items()))
    h1, h2 = huellas
    diferencias = sorted(k for k in set(h1) | set(h2) if h1.get(k) != h2.get(k))
    comprobaciones = {
        "etl_salida_0_las_dos_veces": codigos == [0, 0],
        "raw_intacto_sha256_antes_igual_despues": raw_antes == raw_despues,
        "raw_coincide_con_manifiestos": h1["raw"]["coinciden_con_manifiesto"] and h2["raw"]["coinciden_con_manifiesto"],
        "huellas_identicas": not diferencias,
        "recuentos_quality_iguales": h1["quality"] == h2["quality"],
        "features_csv_identico": h1["features"]["features_csv_sha256"] == h2["features"]["features_csv_sha256"],
        "features_csv_sha256_igual_al_de_quality": h2["features"]["features_csv_sha256"] == h2["quality"]["features_csv_sha256"],
        "clean_sin_duplicados": h1["clean"]["duplicados"] == 0 and h2["clean"]["duplicados"] == 0,
        "cuarentena_sin_duplicados": h1["quarantine"]["duplicados"] == 0 and h2["quarantine"]["duplicados"] == 0,
        "una_sola_fotografia_por_fecha": all(n == h2["quality"]["companies"]
                                             for n in h2["features"]["filas_por_snapshot_date"].values()),
    }
    resumen = {
        "raw_ficheros": len(raw_antes),
        "result": [h1["quality"]["result"], h2["quality"]["result"]],
        "read": h2["quality"]["read"], "rejected": h2["quality"]["rejected"],
        "superseded_total": h2["quality"]["superseded_total"],
        "clean_filas": [h1["clean"]["filas"], h2["clean"]["filas"]],
        "clean_claves_distintas": [h1["clean"]["claves_ticker_date_distintas"], h2["clean"]["claves_ticker_date_distintas"]],
        "cuarentena_filas": [h1["quarantine"]["filas"], h2["quarantine"]["filas"]],
        "features_csv_sha256": [h1["features"]["features_csv_sha256"], h2["features"]["features_csv_sha256"]],
        "clean_contenido_sha256": [h1["clean"]["contenido"]["sha256"], h2["clean"]["contenido"]["sha256"]],
        "diferencias_entre_huellas": diferencias,
        "comprobaciones": comprobaciones,
        "superada": all(comprobaciones.values()),
    }
    guardar(evidencias, "resumen.json", resumen)
    return resumen


def fallo_controlado(evidencias):
    """ETL sobre copias de los fixtures defectuosos y publicación bloqueada."""
    originales = {n: huellas_carpeta(FIXTURES / n) for n in UNIVERSOS}
    repo_antes = sha256(REPO / "artifacts/predictions.json")
    # Última publicación buena, en una carpeta temporal (nunca en artifacts/ del repo).
    codigo_ref, texto_ref = publicar("publicacion_referencia")
    if codigo_ref != 0:
        raise SystemExit("La publicación de referencia ha fallado; ejecuta antes el ETL real.\n" + texto_ref)
    temporal = TRABAJO / "publicacion" / "artifacts" / "predictions.json"
    temporal_antes = sha256(temporal)
    textos = [texto_ref]
    resultados = {}
    for nombre, universo in UNIVERSOS.items():
        copia, salida = TRABAJO / nombre, TRABAJO / f"salida_{nombre}"
        shutil.copytree(FIXTURES / nombre, copia)
        config = guardar(TRABAJO, f"config_{nombre}.toml", 'student = "Prueba de calidad"\ntickers = [{}]\n'.format(
            ", ".join(f'"{t}"' for t in universo)))
        codigo_etl, texto_etl = etl(f"etl_{nombre}", "--raw-root", contenedor(copia), "--output-root",
                                    contenedor(salida), "--config", contenedor(config))
        generados = sorted(p.relative_to(salida).as_posix() for p in salida.rglob("*") if p.is_file())
        guardar(evidencias, f"etl_{nombre}.txt", texto_etl + "\nFicheros escritos en la salida:\n"
                + "".join(f"  {g}\n" for g in generados))
        calidad = salida / "reports" / "quality.json"
        shutil.copyfile(calidad, evidencias / f"quality_{nombre}.json")
        informe = json.loads(calidad.read_text(encoding="utf-8"))
        codigo_pub, texto_pub = publicar(f"publicar_{nombre}", "--quality", str(calidad))
        textos.append(texto_pub)
        resultados[nombre] = {
            "etl_codigo_salida": codigo_etl, "result": informe["result"],
            "stop_reasons": [m["code"] for m in informe["stop_reasons"]],
            "read": informe.get("read"), "rejected_by_reason": informe.get("rejected_by_reason"),
            "ficheros_escritos": generados, "publish_codigo_salida": codigo_pub,
        }
    temporal_despues = sha256(temporal)
    repo_despues = sha256(REPO / "artifacts/predictions.json")
    guardar(evidencias, "publicacion_bloqueada.txt", "\n".join(textos))
    c, s = resultados["raw_corrupto"], resultados["raw_sha_alterado"]
    comprobaciones = {
        "corrupto_blocked_y_salida_2": c["result"] == "blocked" and c["etl_codigo_salida"] == 2,
        "corrupto_solo_escribe_quality_json": c["ficheros_escritos"] == ["reports/quality.json"],
        "sha_alterado_blocked_antes_de_leer": (s["result"] == "blocked" and s["etl_codigo_salida"] == 2
                                               and s["stop_reasons"] == ["raw_sha_mismatch"] and s["read"] is None),
        "sha_alterado_solo_escribe_quality_json": s["ficheros_escritos"] == ["reports/quality.json"],
        "publish_bloqueado_codigo_distinto_de_0": all(r["publish_codigo_salida"] != 0 for r in resultados.values()),
        "predictions_temporal_sin_cambios": temporal_antes == temporal_despues,
        "predictions_repo_sin_cambios": repo_antes == repo_despues,
        "fixtures_originales_intactos": all(huellas_carpeta(FIXTURES / n) == h for n, h in originales.items()),
    }
    resumen = {"resultados": resultados,
               "predictions_temporal_sha256": {"antes": temporal_antes, "despues": temporal_despues},
               "predictions_repo_sha256": {"antes": repo_antes, "despues": repo_despues},
               "comprobaciones": comprobaciones, "superada": all(comprobaciones.values())}
    guardar(evidencias, "resumen.json", resumen)
    return resumen


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--fecha", default=date.today().isoformat(), help="prefijo de las carpetas de evidencias")
    args = parser.parse_args()
    if TRABAJO.exists():
        shutil.rmtree(TRABAJO)
    TRABAJO.mkdir(parents=True)
    carpetas = {}
    for nombre in ("reproceso", "fallo_controlado"):
        carpetas[nombre] = REPO / "docs" / "evidencias" / f"{args.fecha}_{nombre}"
        if carpetas[nombre].exists():
            shutil.rmtree(carpetas[nombre])
        carpetas[nombre].mkdir(parents=True)
    # Primero el reproceso: deja en el repo una ejecución real buena, que sirve de "última
    # publicación correcta" para el fallo controlado.
    rep = reproceso(carpetas["reproceso"])
    print("Reproceso:", json.dumps(rep["comprobaciones"], ensure_ascii=False, indent=2))
    fal = fallo_controlado(carpetas["fallo_controlado"])
    print("Fallo controlado:", json.dumps(fal["comprobaciones"], ensure_ascii=False, indent=2))
    superada = rep["superada"] and fal["superada"]
    print("PRUEBA SUPERADA" if superada else "PRUEBA NO SUPERADA")
    return 0 if superada else 1


if __name__ == "__main__":
    sys.exit(main())
