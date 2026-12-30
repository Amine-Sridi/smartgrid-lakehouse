import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
for d in ("jobs", "simulator"):
    sys.path.insert(0, str(ROOT / d))


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[2]").appName("tests").config("spark.sql.shuffle.partitions", "2").config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.extensions", "").config("spark.ui.enabled", "false").getOrCreate())
    yield s
    s.stop()
