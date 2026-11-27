"""Fixtures compartidas para los tests.

La fixture ``spark`` crea una SparkSession local mínima (``local[1]``, UTC,
1 partición de shuffle). Se omite con un mensaje claro si falta pyspark o Java.
En Windows, escribir Parquet requiere ``winutils.exe`` (HADOOP_HOME); sin él,
los tests que escriben a disco se omiten y deben ejecutarse en Docker:

    docker compose run --rm tests

Delta Lake: si SPARK_JARS_PACKAGES tiene el paquete de Delta (lo define el servicio tests de
compose.yaml), la sesión lo descarga/carga con spark.jars.packages y activa su extensión SQL.
Sin él (p. ej. ``uv run pytest`` en local), los tests que necesitan Delta se omiten con un
mensaje (fixture ``requiere_delta``).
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

    builder = (
        SparkSession.builder.master("local[1]")
        .appName("tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.host", "127.0.0.1")
    )
    paquetes = os.environ.get("SPARK_JARS_PACKAGES", "").strip()
    if paquetes:
        import etl_spark

        builder = builder.config("spark.jars.packages", paquetes)
        if os.environ.get("SPARK_JARS_IVY"):
            builder = builder.config("spark.jars.ivy", os.environ["SPARK_JARS_IVY"])
        builder = etl_spark.configurar_delta(builder)
    session = builder.getOrCreate()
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


@pytest.fixture
def requiere_delta(spark, requiere_escritura_spark):
    """Omite el test si la sesión no tiene Delta Lake (local sin SPARK_JARS_PACKAGES)."""
    import etl_spark

    if not etl_spark.delta_disponible(spark):
        pytest.skip(
            f"Delta Lake no disponible en esta sesión (falta {etl_spark.DELTA_PAQUETE}): "
            "se ejecuta en Docker ('docker compose run --rm tests', que define SPARK_JARS_PACKAGES)"
        )
