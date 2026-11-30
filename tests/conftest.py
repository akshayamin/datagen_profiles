import os
import sys

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.dirname(HERE))

import local_source  # noqa: E402


@pytest.fixture(scope="session")
def spark():
    return local_source.local_spark()


@pytest.fixture(scope="session")
def source(spark):
    """The three demo_* stand-in tables (no constraints - local Spark has none)."""
    return local_source.build_source(spark)


@pytest.fixture(scope="session")
def columns(spark, source):
    return {t.split(".")[-1]: [f.name for f in spark.table(t).schema.fields] for t in source}


@pytest.fixture(scope="session")
def sql_text():
    return open(local_source.QUERIES).read()
