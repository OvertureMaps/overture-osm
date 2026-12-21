import pytest
from sedona.spark import SedonaContext

# Local Iceberg catalog (hadoop warehouse under pytest's tmp dir) so tests can
# exercise real tags / time travel. Iceberg version matches pom.xml.
ICEBERG_TEST_CATALOG = "iceberg_test"


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    warehouse = tmp_path_factory.mktemp("iceberg_warehouse")
    config = (
        SedonaContext.builder()
        .config(
            "spark.jars.packages",
            "org.apache.sedona:sedona-spark-shaded-3.5_2.12:1.6.1,"
            "org.datasyslab:geotools-wrapper:1.6.1-28.2,"
            "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2",
        )
        .config(
            "spark.jars.repositories",
            "https://artifacts.unidata.ucar.edu/repository/unidata-all",
        )
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(
            f"spark.sql.catalog.{ICEBERG_TEST_CATALOG}",
            "org.apache.iceberg.spark.SparkCatalog",
        )
        .config(f"spark.sql.catalog.{ICEBERG_TEST_CATALOG}.type", "hadoop")
        .config(f"spark.sql.catalog.{ICEBERG_TEST_CATALOG}.warehouse", str(warehouse))
        # The adjudicator fix-content query uses many broadcast joins; the default
        # 1g local driver heap is not enough headroom for them.
        .config("spark.driver.memory", "4g")
        .getOrCreate()
    )
    spark = SedonaContext.create(config)
    yield spark
    spark.stop()


@pytest.fixture(scope="session")
def iceberg_catalog():
    return ICEBERG_TEST_CATALOG
