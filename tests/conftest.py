import os

import pytest

os.environ.setdefault("PII_SALT", "sel-de-test-0123456789")


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    os.environ["LAKE_ROOT"] = str(tmp_path_factory.mktemp("lake"))
    os.environ["SPARK_DRIVER_MEMORY"] = "1g"
    os.environ["SPARK_CORES"] = "2"
    from parksense import config
    config.LAKE = os.environ["LAKE_ROOT"]
    from parksense.spark import get_spark
    s = get_spark("tests", shuffle=2)
    yield s
    s.stop()
