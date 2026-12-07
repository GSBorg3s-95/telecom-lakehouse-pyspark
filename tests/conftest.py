import pytest

from telecom_lakehouse.config import get_paths
from telecom_lakehouse.generate_data import generate
from telecom_lakehouse.pipeline import run_pipeline
from telecom_lakehouse.spark import get_spark


@pytest.fixture(scope="session")
def spark():
    s = get_spark("telecom-lakehouse-tests")
    yield s
    s.stop()


@pytest.fixture(scope="session")
def lakehouse(spark, tmp_path_factory):
    """Roda o pipeline completo uma vez (lote 1 e lote 2) com uma base pequena."""
    root = str(tmp_path_factory.mktemp("lakehouse"))
    generate(300, 1, root)
    generate(300, 2, root)
    run_pipeline(1, root=root, spark=spark)
    run_pipeline(2, root=root, spark=spark)
    return get_paths(root)


def read(spark, paths, layer, name):
    return spark.read.format("delta").load(paths.table(layer, name))
