"""
This script is used to explore the data in the train.parquet file.
It provides functions to show the schema, scale, grain, nulls, and ranges of the data.
"""


from pyspark.sql import SparkSession, functions as F

def build_spark() -> SparkSession:
    """
    Build a SparkSession object.

    Returns:
        SparkSession: A SparkSession object.
    """
    spark = (
        SparkSession.builder
        .appName("Explore Data")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "Asia/Shanghai")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark

def show_schema(df) -> None:
    """
    Show the schema of a DataFrame.

    Args:
        df (DataFrame): A Spark DataFrame.
    """
    print("=" * 60)
    print("1. schema")
    print("=" * 60)
    print("Columns:", len(df.columns))
    df.printSchema()

def show_scale(df) -> None:
    """
    Show the scale of a DataFrame.

    Args:
        df (DataFrame): A Spark DataFrame.
    """
    print("=" * 60)
    print("2. scale")
    print("=" * 60)
    print("Rows:", df.count())
    df.agg(
        F.countDistinct("store_id").alias("stores"),
        F.countDistinct("product_id").alias("products"),
        F.countDistinct("dt").alias("days"),
        F.countDistinct("city_id").alias("cities"),
        F.countDistinct("management_group_id").alias("mgmt_groups"),
        F.min("dt").alias("min_date"),
        F.max("dt").alias("max_date"),
    ).show()

def show_grain(df) -> None:
    """
    Show the grain of a DataFrame.

    Args:
        df (DataFrame): A Spark DataFrame.
    """
    print("=" * 60)
    print("3. grain")
    print("=" * 60)
    total = df.count()
    dup_groups = df.groupBy("store_id", "product_id", "dt").count().filter("count > 1").count()
    print(f"Total rows: {total}, Duplicate (store, product, date) groups: {dup_groups}")

    # Check for zero sales
    zero_sales = df.filter(F.col("sale_amount") == 0).count()
    print(f"Zero sales rows: {zero_sales}, Percentage: {zero_sales / total:.2%}")

    # Check for unique store-product combinations
    df.agg(
        F.countDistinct("store_id", "product_id").alias("store_product_pairs"),
    ).show()

    per_store_day = df.groupBy("store_id", "dt").count()
    per_store_day.agg(
        F.min("count").alias("min_rows"),
        F.max("count").alias("max_rows"),
        F.avg("count").alias("avg_rows"),
    ).show()

    print("per store day rows, top 5:")
    per_store_day.orderBy(F.desc("count")).show(5)
    print("per store day rows, bottom 5:")
    per_store_day.orderBy(F.asc("count")).show(5)

    df.groupBy("store_id", "product_id").count().groupBy("count").count().show()
    df.groupBy("store_id").agg(
        F.countDistinct("product_id").alias("n_products")
    ).groupBy("n_products").count().orderBy("n_products").show(5)

def show_nulls(df) -> None:
    """
    Show the number of nulls in each column of a DataFrame.

    Args:
        df (DataFrame): A Spark DataFrame.
    """
    print("=" * 60)
    print("4. nulls")
    print("=" * 60)
    df.agg(*[F.count(F.when(F.col(c).isNull(), 1)).alias(c) for c in df.columns]).show(vertical=True)

def show_ranges(df) -> None:
    """
    Show the ranges of numeric columns in a DataFrame.

    Args:
        df (DataFrame): A Spark DataFrame.
    """
    print("=" * 60)
    print("5. ranges")
    print("=" * 60)
    numeric_cols = [
        "sale_amount",
        "discount",
        "stock_hour6_22_cnt",
        "precpt",
        "avg_temperature",
        "avg_humidity",
        "avg_wind_level",
    ]
    df.agg(
        *[F.min(c).alias(f"min_{c}") for c in numeric_cols],
        *[F.max(c).alias(f"max_{c}") for c in numeric_cols],
        *[F.avg(c).alias(f"avg_{c}") for c in numeric_cols],
    ).show(vertical=True)

ENV_COLS = ["precpt", "avg_temperature", "avg_humidity", "avg_wind_level"]

def show_env_granularity(df) -> None:
    """
    Show whether environment columns are city-level, national-level or store-level.

    Args:
        df (DataFrame): A Spark DataFrame.
    """
    print("=" * 60)
    print("6. environment granularity")
    print("=" * 60)

    # 1) distinct values per (city_id, dt): 1 means city-level
    df.groupBy("city_id", "dt").agg(
        *[F.countDistinct(c).alias(f"{c}_n") for c in ENV_COLS]
    ).agg(
        *[F.max(f"{c}_n").alias(f"{c}_max_in_city_day") for c in ENV_COLS],
        *[F.avg(f"{c}_n").alias(f"{c}_avg_in_city_day") for c in ENV_COLS],
    ).show(vertical=True)

    # 2) distinct values per day: compare with number of cities
    print("distinct values per day:")
    df.groupBy("dt").agg(
        *[F.countDistinct(c).alias(f"{c}_per_day") for c in ENV_COLS]
    ).orderBy("dt").show(5)

    # 3) eyeball one city across a few days
    print("sample: one city, first 3 days:")
    first_city = df.select("city_id").orderBy("city_id").first()[0]
    sample_days = [
        r[0]
        for r in df.filter(F.col("city_id") == first_city)
        .select("dt")
        .distinct()
        .orderBy("dt")
        .limit(3)
        .collect()
    ]
    df.filter(
        (F.col("city_id") == first_city) & F.col("dt").isin(sample_days)
    ).groupBy("city_id", "dt").agg(
        F.countDistinct("store_id").alias("stores"),
        *[F.countDistinct(c).alias(f"{c}_n") for c in ENV_COLS],
        F.min("precpt").alias("precpt_sample"),
        F.min("avg_temperature").alias("temp_sample"),
    ).orderBy("dt").show()

EXPECTED_HOLIDAYS = [
    "2024-04-04", "2024-04-05", "2024-04-06",   # 清明
    "2024-05-01", "2024-05-02", "2024-05-03",   # 劳动节
    "2024-05-04", "2024-05-05",
    "2024-06-08", "2024-06-09", "2024-06-10",   # 端午
]

def show_flags(df) -> None:
    """
    Show whether holiday_flag / activity_flag behave as expected.

    holiday_flag is checked against the 2024 Chinese public holiday calendar;
    activity_flag has no ground truth, so it is checked for internal consistency.

    Args:
        df (DataFrame): A Spark DataFrame.
    """
    print("=" * 60)
    print("7. flags")
    print("=" * 60)

    # 0) are the flags national (one value per day) or per store?
    for flag in ["holiday_flag", "activity_flag"]:
        n = (
            df.groupBy("dt")
            .agg(F.countDistinct(flag).alias("n_values"))
            .filter(F.col("n_values") > 1)
            .count()
        )
        print(f"{flag}: days with more than one value = {n}")

    # 1) holiday_flag against the official calendar
    actual_days = [
        r[0]
        for r in df.filter(F.col("holiday_flag") == 1)
        .select("dt")
        .distinct()
        .orderBy("dt")
        .collect()
    ]
    print(f"holiday days: {len(actual_days)} (expected {len(EXPECTED_HOLIDAYS)})")
    print("actual  :", actual_days)
    print("missing :", sorted(set(EXPECTED_HOLIDAYS) - set(actual_days)))
    print("extra   :", sorted(set(actual_days) - set(EXPECTED_HOLIDAYS)))

    # 2) coverage shares
    df.agg(
        F.avg("holiday_flag").alias("holiday_row_share"),
        F.avg("activity_flag").alias("activity_share"),
        F.countDistinct(F.when(F.col("holiday_flag") == 1, F.col("dt"))).alias("holiday_days"),
        F.countDistinct(F.when(F.col("activity_flag") == 1, F.col("dt"))).alias("activity_days"),
    ).show(vertical=True)

    # 3) activity_flag should come with discounts and higher sales
    print("activity_flag group profile:")
    df.groupBy("activity_flag").agg(
        F.count("*").alias("rows"),
        F.avg((F.col("discount") < 1).cast("double")).alias("discount_rate"),
        F.avg("sale_amount").alias("avg_sales"),
    ).orderBy("activity_flag").show(truncate=False)

    # 4) activity days should cluster in time, not spread evenly
    print("daily activity share (first 20 days):")
    df.groupBy("dt").agg(
        F.avg("activity_flag").alias("activity_share"),
        F.avg((F.col("discount") < 1).cast("double")).alias("discount_share"),
    ).orderBy("dt").show(20, truncate=False)

def show_discount_anomaly(df) -> None:
    """
    Show where the discount > 1 anomaly sits: which stores, dates, products.

    Args:
        df (DataFrame): A Spark DataFrame.
    """
    print("=" * 60)
    print("8. discount anomaly (discount > 1)")
    print("=" * 60)

    bad = df.filter(F.col("discount") > 1)

    # 1) the rows themselves
    print("anomalous rows:")
    bad.select(
        "city_id", "store_id", "product_id", "dt", "discount",
        "activity_flag", "sale_amount",
    ).orderBy(F.desc("discount")).show(40, truncate=False)

    # 2) spread across stores / dates / products
    print("spread:")
    bad.agg(
        F.count("*").alias("rows"),
        F.countDistinct("store_id").alias("stores"),
        F.countDistinct("dt").alias("dates"),
        F.countDistinct("product_id").alias("products"),
        F.countDistinct("city_id").alias("cities"),
        F.min("discount").alias("min_value"),
        F.max("discount").alias("max_value"),
        F.avg("discount").alias("avg_value"),
    ).show(vertical=True)

    # 3) top stores / dates, to see whether it clusters
    print("top stores:")
    bad.groupBy("store_id").count().orderBy(F.desc("count")).show(10)
    print("top dates:")
    bad.groupBy("dt").count().orderBy(F.desc("count")).show(10)

    # 4) are the anomalies tied to promotions?
    print("by activity_flag:")
    bad.groupBy("activity_flag").count().orderBy("activity_flag").show()

    # 5) is the value itself clustered?
    print("value distribution:")
    bad.groupBy(F.round("discount", 3).alias("discount_rounded")).count() \
        .orderBy(F.desc("count")).show(10)

if __name__ == "__main__":
    spark = build_spark()
    df = spark.read.parquet("data/FreshRetailNet-50K.parquet")
    show_schema(df)
    show_scale(df)
    show_grain(df)
    show_nulls(df)
    show_ranges(df)
    show_env_granularity(df)
    show_flags(df)
    show_discount_anomaly(df)
    spark.stop()
