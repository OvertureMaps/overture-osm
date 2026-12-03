import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    """One local session for the whole run; the tests evaluate SQL on tiny data.

    Starting the JVM dominates the runtime, and the defaults (UI, 200 shuffle
    partitions, adaptive planning) only add overhead for one-row inputs.
    """
    session = (
        SparkSession.builder.master("local[1]")
        .appName("overture_osm_tests")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.sql.codegen.wholeStage", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
