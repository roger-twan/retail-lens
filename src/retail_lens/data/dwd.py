from retail_lens.spark import build_spark
from pyspark.sql import SparkSession, DataFrame, functions as F
from pathlib import Path
from retail_lens.config import settings

def read_ods(
    spark: SparkSession,
    table_name: str,
) -> DataFrame:
    """
    Read data from ODS (Operational Data Store) table.

    Args:
        spark (SparkSession): Spark session object.
        table_name (str): Name of the ODS table to read.

    Returns:
        DataFrame: Spark DataFrame containing the data from the specified ODS table.
    """
    
    # Read the data from the specified path
    df = spark.read.format("delta").load(f"{settings.lakehouse_dir}/ods/{table_name}")
    
    return df

def transform_ods(df:DataFrame) -> DataFrame:
    """
    Transform the ODS DataFrame by performing necessary transformations.

    Args:
        df (DataFrame): Spark DataFrame containing the ODS data.

    Returns:
        DataFrame: Transformed Spark DataFrame.
    """

    typed = df.withColumns({
        "dt": F.to_date("dt"),
        "discount_anomaly": F.col("discount") > 1,
        "holiday_flag": F.col("holiday_flag") > 0,
        "activity_flag": F.col("activity_flag") > 0,
    })

    derived = (
        typed
        .withColumn("is_weekend", F.dayofweek("dt").isin([1, 7]))
        .withColumn("is_statutory_holiday", F.col("holiday_flag") & ~F.col("is_weekend"))
    )

    return derived.select(
        "city_id",
        "store_id",
        "management_group_id",
        "first_category_id",
        "second_category_id",
        "third_category_id",
        "product_id",
        "dt",
        "sale_amount",
        "hours_sale",
        "stock_hour6_22_cnt",
        "hours_stock_status",
        "discount",
        "discount_anomaly",
        "holiday_flag",
        "activity_flag",
        "precpt",
        "avg_temperature",
        "avg_humidity",
        "avg_wind_level",
        "is_weekend",
        "is_statutory_holiday",
        "_ingest_batch",
    )

DWD_PATH = settings.lakehouse_dir / "dwd" / "dwd_store_product_day"

def write_dwd(df: DataFrame, target: Path = DWD_PATH) -> None:
    """
    Write the transformed DataFrame back to the DWD (Data Warehouse Detail) table.

    Args:
        df (DataFrame): Spark DataFrame to write.
        target (Path): The path to the target DWD table.

    Returns:
        None
    """

    (
        df.repartition("dt")
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("dt")
        .save(str(target))
    )

def verify_dwd(spark: SparkSession, source: DataFrame, target: Path = DWD_PATH) -> None:
    """
    Verify the DWD table against the ODS source it was built from.

    Checks row count, total sale amount, distinct dates, anomaly flags,
    column set, ``dt`` type and the (store_id, product_id, dt) grain.
    Raises ``ValueError`` on the first mismatch.

    Args:
        spark (SparkSession): A SparkSession object.
        source (DataFrame): The ODS DataFrame used as the build input.
        target (Path): The path to the target data.

    Returns:
        None
    """
    table = spark.read.format("delta").load(str(target))

    src = source.agg(
        F.count("*").alias("rows"),
        F.sum("sale_amount").alias("amount"),
        F.countDistinct("dt").alias("dt_n"),
        F.sum((F.col("discount") > 1).cast("int")).alias("anomaly_n"),
    ).first()

    dwd = table.agg(
        F.count("*").alias("rows"),
        F.sum("sale_amount").alias("amount"),
        F.countDistinct("dt").alias("dt_n"),
        F.countDistinct("_ingest_batch").alias("batch_n"),
        F.sum(F.col("discount_anomaly").cast("int")).alias("anomaly_n"),
    ).first()

    if dwd.rows != src.rows:
        raise ValueError(f"row count mismatch: dwd={dwd.rows} ods={src.rows}")

    tolerance = 1e-6 * max(abs(src.amount or 0.0), 1.0)
    if abs((dwd.amount or 0.0) - (src.amount or 0.0)) > tolerance:
        raise ValueError(f"sale_amount total mismatch: dwd={dwd.amount} ods={src.amount}")

    if dwd.dt_n != src.dt_n:
        raise ValueError(f"distinct dt mismatch: dwd={dwd.dt_n} ods={src.dt_n}")

    if dwd.anomaly_n != src.anomaly_n:
        raise ValueError(f"discount_anomaly mismatch: dwd={dwd.anomaly_n} ods={src.anomaly_n}")

    if dwd.batch_n != 1:
        raise ValueError(f"_ingest_batch must hold exactly one value, got {dwd.batch_n}")

    expected = (set(source.columns) - {"_ingest_time", "_source_file"}) | {
        "discount_anomaly",
        "is_weekend",
        "is_statutory_holiday",
    }
    if set(table.columns) != expected:
        missing = sorted(expected - set(table.columns))
        extra = sorted(set(table.columns) - expected)
        raise ValueError(f"column mismatch: missing={missing} extra={extra}")

    dt_type = dict(table.dtypes)["dt"]
    if dt_type != "date":
        raise ValueError(f"dt must be date, got {dt_type}")

    no_duplicate = (
        table.groupBy("store_id", "product_id", "dt")
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .isEmpty()
    )
    if not no_duplicate:
        raise ValueError("duplicate (store_id, product_id, dt) rows found")

    print(
        f"verify ok: rows={dwd.rows} amount={dwd.amount:.2f} "
        f"dt_n={dwd.dt_n} anomaly_n={dwd.anomaly_n} batch_n={dwd.batch_n}"
    )

def main() -> None:
    spark = build_spark(app_name="Retail Lens / DWD")

    try:
        source_table = read_ods(spark, table_name="ods_sales")
        transformed_df = transform_ods(source_table)
        write_dwd(transformed_df)
        verify_dwd(spark, source_table)
    except Exception as e:
        print(f"Error occurred: {e}")
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
