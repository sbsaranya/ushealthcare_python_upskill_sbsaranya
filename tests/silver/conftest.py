"""pytest fixtures for the Silver tests: one Spark session, the real silver rules and datasets config."""
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src" / "common"))
sys.path.insert(0, str(ROOT / "src" / "silver"))
sys.path.insert(0, str(ROOT / "tests" / "silver"))   # shared helpers: from toy import toy_df


@pytest.fixture(scope="session")
def spark():
    """One local Spark session for all tests (same settings as the pipeline, 1 shuffle partition)."""
    from spark_session import get_spark, load_pipeline_config
    session = get_spark("pytest", load_pipeline_config())
    session.conf.set("spark.sql.shuffle.partitions", "1")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def rules():
    """The real config/silver_rules.yaml."""
    from silver_io import load_silver_rules
    return load_silver_rules()


@pytest.fixture(scope="session")
def datasets_cfg():
    """The real config/datasets.yaml (primary keys and sensitive columns)."""
    from silver_io import load_datasets_config
    return load_datasets_config()
