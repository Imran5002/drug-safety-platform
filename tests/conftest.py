import os

import pytest

os.environ.setdefault("SPARK_SHUFFLE_PARTITIONS", "2")
os.environ.setdefault("SPARK_DRIVER_MEMORY", "2g")


@pytest.fixture(scope="session")
def spark():
    from safety.spark import session
    s = session("tests")
    yield s
    s.stop()
