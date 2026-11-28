"""Configuración de despliegue en Vercel (vercel.json y .vercelignore).

Vercel solo recibe los ficheros que permite .vercelignore. Estos tests comprueban que con
esos ficheros la API arranca y sirve el artefacto, que no se sube nada de lake/ y que las
dependencias de ejecución no incluyen pyspark ni boto3 (van en el grupo dev, que Vercel no
instala: usa `uv sync --frozen --no-dev` con el uv.lock).
"""
import ast
import fnmatch
import json
import os
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path

from common import ROOT

PERMITIDOS_MINIMOS = {"app.py", "common.py", "pyproject.toml", "uv.lock", "vercel.json", "artifacts"}


def permitidos():
    """Entradas de la raíz que .vercelignore deja subir (formato lista de permitidos)."""
    lineas = [linea.strip() for linea in (ROOT / ".vercelignore").read_text(encoding="utf-8").splitlines()]
    lineas = [linea for linea in lineas if linea and not linea.startswith("#")]
    assert lineas[0] == "/*", ".vercelignore debe empezar por /* (se ignora todo salvo lo permitido)"
    assert all(linea.startswith("!") for linea in lineas[1:])
    return {linea[1:].strip("/") for linea in lineas[1:]}


def subido(relativa, nombres):
    return relativa.split("/")[0] in nombres


def modulos_locales(fichero, vistos=None):
    """Módulos .py de la raíz que importa `fichero`, de forma transitiva."""
    vistos = set() if vistos is None else vistos
    arbol = ast.parse((ROOT / fichero).read_text(encoding="utf-8"))
    for nodo in ast.walk(arbol):
        nombres = []
        if isinstance(nodo, ast.Import):
            nombres = [alias.name.split(".")[0] for alias in nodo.names]
        elif isinstance(nodo, ast.ImportFrom) and nodo.module and nodo.level == 0:
            nombres = [nodo.module.split(".")[0]]
        for nombre in nombres:
            if (ROOT / f"{nombre}.py").is_file() and f"{nombre}.py" not in vistos:
                vistos.add(f"{nombre}.py")
                modulos_locales(f"{nombre}.py", vistos)
    return vistos


def test_vercelignore_sube_solo_la_api_y_el_artefacto():
    nombres = permitidos()
    assert PERMITIDOS_MINIMOS <= nombres
    for privado in ("lake", "reports", "tests", ".env", ".work", "scripts", "docs"):
        assert not subido(privado, nombres), f"{privado} no debe subirse a Vercel"
    assert subido("artifacts/predictions.json", nombres)


def test_vercelignore_incluye_todos_los_modulos_que_importa_app():
    nombres = permitidos()
    faltan = sorted(m for m in modulos_locales("app.py") | {"app.py"} if m not in nombres)
    assert not faltan, f"Añade a .vercelignore: {', '.join('!' + m for m in faltan)}"


def test_vercel_json_incluye_el_artefacto_y_excluye_el_lake():
    config = json.loads((ROOT / "vercel.json").read_text(encoding="utf-8"))
    funcion = config["functions"]["app.py"]   # entrypoint que Vercel detecta para FastAPI
    assert fnmatch.fnmatch("artifacts/predictions.json", funcion["includeFiles"])
    excluidos = funcion["excludeFiles"].strip("{}").split(",")
    assert "lake/**" in excluidos and "reports/**" in excluidos
    assert not any(fnmatch.fnmatch("artifacts/predictions.json", patron) for patron in excluidos)


def test_dependencias_de_ejecucion_sin_pyspark_ni_boto3():
    proyecto = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    runtime = " ".join(proyecto["dependencies"]).lower()
    assert "fastapi" in runtime and "uvicorn" in runtime
    assert "pyspark" not in runtime and "boto3" not in runtime


def test_la_api_funciona_solo_con_los_ficheros_que_se_suben(tmp_path):
    """Simula el paquete de Vercel: copia solo lo permitido y llama a la API desde ahí."""
    for nombre in permitidos():
        origen = ROOT / nombre
        if origen.is_dir():
            shutil.copytree(origen, tmp_path / nombre)
        elif origen.is_file():
            shutil.copy2(origen, tmp_path / nombre)
    codigo = (
        "import sys; sys.path.insert(0, sys.argv[1]);"
        "from pathlib import Path; import app;"
        "assert Path(app.__file__).parent == Path(sys.argv[1]), app.__file__;"
        "from fastapi.testclient import TestClient;"
        "r = TestClient(app.app).get('/api/predictions');"
        "assert r.status_code == 200, r.text;"
        "from common import validate_payload; validate_payload(r.json()); print('ok')"
    )
    entorno = {k: v for k, v in os.environ.items() if k not in ("PYTHONPATH", "PREDICTIONS_FILE")}
    resultado = subprocess.run([sys.executable, "-c", codigo, str(tmp_path)], cwd=tmp_path, env=entorno,
                               capture_output=True, text=True, timeout=120)
    assert resultado.returncode == 0, resultado.stderr
    assert resultado.stdout.strip() == "ok"
