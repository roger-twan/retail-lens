"""
This module contains functions to build a SparkSession object.
"""

from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

def build_spark(app_name: str = "Retail Lens") -> SparkSession:
    """
    Build a SparkSession object.

    Args:
        app_name (str): The name of the Spark application.

    Returns:
        SparkSession: A SparkSession object.
    """
    builder = (
        SparkSession.builder
        .appName(app_name)
        .master("local[2]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "Asia/Shanghai")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
