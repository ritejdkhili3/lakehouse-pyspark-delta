"""Session Spark locale avec Delta Lake. Sur un cluster (Databricks, EMR, Dataproc), seule cette fonction change."""
import os

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


def session(app: str = "lakehouse", partitions: int | None = None) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app)
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.adaptive.enabled", "true")  # AQE : fusion des petites partitions, gestion du skew
        .config("spark.sql.shuffle.partitions", str(partitions or os.cpu_count() * 4))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "3g"))
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
