"""Fixtures compartidas para los tests.

La fixture ``spark`` crea una SparkSession local mínima (``local[1]``, UTC,
1 partición de shuffle). Se omite con un mensaje claro si falta pyspark o Java.
En Windows, escribir Parquet requiere ``winutils.exe`` (HADOOP_HOME); sin él,
los tests que escriben a disco se omiten y deben ejecutarse en Docker:

    docker compose run --rm tests
"""

from __future__ import annotations

import os
import shutil
import sys
from pathlib import Path

import pytest


def _java_disponible() -> bool:
    java_home = os.environ.get("JAVA_HOME")
    if java_home and (Path(java_home) / "bin").exists():
        return True
    return shutil.which("java") is not None


def _hadoop_windows_ok() -> bool:
    """En Windows, Hadoop necesita HADOOP_HOME/bin/winutils.exe para escribir."""
    if sys.platform != "win32":
        return True
    hadoop_home = os.environ.get("HADOOP_HOME")
    return bool(hadoop_home) and (Path(hadoop_home) / "bin" / "winutils.exe").exists()


@pytest.fixture(scope="session")
def spark():
    pytest.importorskip("pyspark", reason="pyspark no instalado (uv sync --group dev)")
    if not _java_disponible():
        pytest.skip("Java no disponible: define JAVA_HOME o usa 'docker compose run --rm tests'")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[1]")
        .appName("tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.host", "127.0.0.1")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture
def requiere_escritura_spark():
    """Omite el test en Windows sin winutils: Hadoop no puede escribir a disco local."""
    if not _hadoop_windows_ok():
        pytest.skip(
            "Windows sin %HADOOP_HOME%/bin/winutils.exe: la escritura de Parquet con Spark "
            "se verifica en Docker ('docker compose run --rm tests')"
        )
