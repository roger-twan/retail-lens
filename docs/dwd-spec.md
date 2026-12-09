# DWD specification

Day-grain detail layer, built from `lakehouse/ods/ods_sales`.

## Table

| Property | Value |
|---|---|
| Name | `dwd_store_product_day` |
| Path | `lakehouse/dwd/dwd_store_product_day` |
| Grain | one row per `(store_id, product_id, dt)` |
| Source | `lakehouse/ods/ods_sales` |
| Partitioning | `dt` (date) |
| Write mode | `overwrite` + `overwriteSchema` |
| Expected rows | 4,500,000 |

## Columns

| # | Column | Type | Source | Note |
|---|---|---|---|---|
| 1 | `city_id` | long | ODS | unchanged |
| 2 | `store_id` | long | ODS | unchanged |
| 3 | `management_group_id` | long | ODS | unchanged |
| 4 | `first_category_id` | long | ODS | unchanged |
| 5 | `second_category_id` | long | ODS | unchanged |
| 6 | `third_category_id` | long | ODS | unchanged |
| 7 | `product_id` | long | ODS | unchanged |
| 8 | `dt` | date | `to_date(dt)` | partition column, converted from string |
| 9 | `sale_amount` | double | ODS | quantity, not revenue |
| 10 | `hours_sale` | array\<long\> | ODS | kept verbatim; only the hourly table explodes it |
| 11 | `stock_hour6_22_cnt` | int | ODS | unchanged |
| 12 | `hours_stock_status` | array\<long\> | ODS | 1 = out of stock |
| 13 | `discount` | double | ODS | anomalies keep their original value |
| 14 | `discount_anomaly` | boolean | new | `discount > 1`, expected exactly 34 rows true |
| 15 | `holiday_flag` | boolean | `holiday_flag > 0` | means non-working day (weekend + statutory holiday) |
| 16 | `activity_flag` | boolean | `activity_flag > 0` | means the product was on promotion that day |
| 17 | `precpt` | double | ODS | inferred unit mm |
| 18 | `avg_temperature` | double | ODS | unchanged |
| 19 | `avg_humidity` | double | ODS | unchanged |
| 20 | `avg_wind_level` | double | ODS | unchanged |
| 21 | `is_weekend` | boolean | new | `dayofweek(dt) in (1, 7)` |
| 22 | `is_statutory_holiday` | boolean | new | `holiday_flag AND NOT is_weekend` |
| 23 | `_ingest_batch` | string | ODS | lineage, unchanged |

`city_name` is intentionally absent until `city_map.csv` exists.

Dropped from ODS: `_ingest_time`, `_source_file`. Batch-level lineage is enough for now; keep `_source_file` instead of `_ingest_batch` if per-file traceability is needed later.

## Derivations

```python
typed = df.withColumns({
    "dt": F.to_date("dt"),
    "discount_anomaly": F.col("discount") > 1,
    "holiday_flag": F.col("holiday_flag") > 0,
    "activity_flag": F.col("activity_flag") > 0,
})

typed.withColumn(
    "is_weekend", F.dayofweek("dt").isin(1, 7),
).withColumn(
    "is_statutory_holiday", F.col("holiday_flag") & ~F.col("is_weekend"),
)
```

The cast must happen before `dayofweek` runs: `withColumns` evaluates every expression against the same input, so `F.dayofweek("dt")` inside that call would still see the string column. Split into two steps.

## Deliberately excluded

Anything aggregated per row belongs to DWS:

- `stock_out_hours` (count of stockouts across the 06:00–22:00 window, `F.slice(arr, 7, 16)`)
- `avg_hourly_sale`
- any ratio, index, or rank

The DWD criterion is one row per source business fact; aggregates break it.

## Verification

`verify_dwd` runs these checks against the ODS source and raises on the first mismatch:

1. row count equals the ODS row count
2. column set equals the source columns minus the dropped ones plus the new ones
3. `dt` is `date`, distinct dates equal the ODS count
4. `(store_id, product_id, dt)` has no duplicates
5. `discount_anomaly` true count equals the ODS count of `discount > 1`
6. `sum(sale_amount)` matches ODS within a 1e-6 relative tolerance
7. `_ingest_batch` has a single distinct value

### Measured

Build on 2026-12-09, `verify_dwd` passed:

| Metric | Value |
|---|---|
| rows | 4,500,000 |
| distinct `dt` | 90 |
| `discount_anomaly` true | 34 |
| `_ingest_batch` distinct | 1 |
| parquet files | 90 (one per partition) |
| size | 87,259,710 bytes (≈83 MiB) |

The Delta commit shows `numFiles=90` and `numOutputRows=4500000`, i.e. `repartition("dt")` produced exactly one writer per partition, unlike the ODS build which left two files per partition.

## Open questions

- element type of `hours_sale` and `hours_stock_status` (nested in the Delta schema, confirm with `df.schema["hours_sale"]`)
- whether to keep `_source_file` for per-file lineage
- when to build `dwd_store_product_hour` (108,000,000 rows) and whether the hourly stockout analysis justifies it
