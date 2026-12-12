import os
import sys

import pytest


@pytest.fixture(scope="session")
def spark():
    """SparkSession local para testar as transformações sem Databricks."""
    pyspark = pytest.importorskip("pyspark.sql")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    sessao = (pyspark.SparkSession.builder
              .master("local[1]")
              .appName("testes-copel")
              .config("spark.ui.enabled", "false")
              .config("spark.sql.shuffle.partitions", "1")
              .config("spark.sql.session.timeZone", "UTC")
              .getOrCreate())
    sessao.sparkContext.setLogLevel("ERROR")
    yield sessao
    sessao.stop()
