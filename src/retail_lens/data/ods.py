from datetime import datetime
from pathlib import Path
from pyspark.sql import SparkSession, DataFrame, functions as F
from retail_lens.config import settings
from retail_lens.spark import build_spark

def read_source(spark: SparkSession, source_path: Path | None = None) -> DataFrame:
    """
    Read the source data from the specified path.

    Args:
        spark (SparkSession): A SparkSession object.
        source_path (Path | None): The path to the source data.

    Returns:
        DataFrame: A DataFrame containing the source data.
    """
    source = source_path or settings.raw_parquet
    df = spark.read.parquet(str(source))
    return df

ODS_PATH = settings.lakehouse_dir / "ods" / "ods_sales"

def build_ods(spark: SparkSession, source: DataFrame, target: Path = ODS_PATH) -> None:
    """
    Build the ODS (Operational Data Store) from the source data.

    Args:
        spark (SparkSession): A SparkSession object.
        source (DataFrame): The source data.
        target (Path): The path to the target data.

    Returns:
        None
    """
    batch = datetime.now().strftime("%Y%m%d%H%M%S")
    enriched = (
        source.withColumn("_ingest_time", F.current_timestamp())
            .withColumn("_ingest_batch", F.lit(batch))
            .withColumn("_source_file", F.input_file_name())
    )

    enriched.write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy("dt").save(str(target))

def verify_ods(spark: SparkSession, source: DataFrame, target: Path = ODS_PATH) -> None:
    """
    Verify the ODS (Operational Data Store) by reading and displaying the data.

    Args:
        spark (SparkSession): A SparkSession object.
        source (DataFrame): The source data.
        target (Path): The path to the target data.

    Returns:
        None
    """
    table = spark.read.format("delta").load(str(target))

    src = source.agg(
        F.count("*").alias("rows"),
        F.sum("sale_amount").alias("amount"),
        F.countDistinct("dt").alias("dt_n"),
    ).first()

    ods = table.agg(
        F.count("*").alias("rows"),
        F.sum("sale_amount").alias("amount"),
        F.countDistinct("dt").alias("dt_n"),
        F.countDistinct("_ingest_batch").alias("batch_n")
    ).first()

    if src.rows != ods.rows:
        raise ValueError(f"Row count mismatch: source={src.rows}, target={ods.rows}")
    if abs(src.amount - ods.amount) > 1e-6 * max(abs(src.amount), 1): # Allow for small floating-point differences
        raise ValueError(f"Sales amount mismatch: source={src.amount}, target={ods.amount}")
    if src.dt_n != ods.dt_n:
        raise ValueError(f"Partition count mismatch: source={src.dt_n}, target={ods.dt_n}")
    if ods.batch_n != 1:
        raise ValueError(f"Batch count mismatch: expected 1, got {ods.batch_n}")

    print(f"ODS verification successful: rows={ods.rows}, amount={ods.amount}, dt_n={ods.dt_n}, batch_n={ods.batch_n}")

def main() -> None:
    spark = build_spark("Retail Lens / ODS")

    try:
        df = read_source(spark)
        build_ods(spark, df)
        verify_ods(spark, df)
        print("ODS build and verification completed successfully.")
    except Exception as e:
        print(f"Error occurred: {e}")
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
