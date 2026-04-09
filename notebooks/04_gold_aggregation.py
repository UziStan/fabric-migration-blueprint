# Fabric notebook source
# 04_gold_aggregation.py
# Purpose: Build star schema dimension and fact tables
# Lakehouse: lh_esdc_benefits
# ============================================

from pyspark.sql.functions import *

print("=" * 60)
print("GOLD LAYER: Building Star Schema")
print("=" * 60)

ei = spark.table("silver_ei_beneficiaries")
print(f"Source columns: {ei.columns}")

# ============================================
# DIM_PERIOD
# ============================================
print("\nBuilding gold_dim_period...")

date_col = None
for c in ei.columns:
    if "ref_date" in c.lower() or "date" in c.lower() or "period" in c.lower():
        date_col = c
        break

if date_col:
    dim_period = ei.select(col(date_col).alias("ref_date")).distinct()
    dim_period = dim_period \
        .withColumn("period_key", monotonically_increasing_id()) \
        .withColumn("year", 
            when(length("ref_date") >= 4, substring("ref_date", 1, 4).cast("int"))
        ) \
        .withColumn("month",
            when(length("ref_date") >= 7, substring("ref_date", 6, 2).cast("int"))
            .otherwise(lit(None))
        ) \
        .withColumn("quarter", 
            when(col("month").isNotNull(), ceil(col("month") / 3).cast("int"))
        ) \
        .withColumn("fiscal_year",
            when(col("month") >= 4, col("year") + 1).otherwise(col("year"))
        )
    
    dim_period.write.format("delta") \
        .mode("overwrite").option("overwriteSchema", "true") \
        .saveAsTable("gold_dim_period")
    print(f"  dim_period: {dim_period.count()} rows")
else:
    print("  WARNING: No date column found. Check column names.")


# ============================================
# DIM_REGION
# ============================================
print("\nBuilding gold_dim_region...")

geo_col = None
for c in ei.columns:
    if "geo" in c.lower() or "region" in c.lower() or "province" in c.lower():
        geo_col = c
        break

if geo_col:
    dim_region = ei.select(col(geo_col).alias("region_name")).distinct() \
        .withColumn("region_key", monotonically_increasing_id()) \
        .withColumn("region_group", 
            when(col("region_name").rlike("(?i)nova scotia|new brunswick|prince edward|newfoundland"), "Atlantic")
            .when(col("region_name").rlike("(?i)ontario"), "Ontario")
            .when(col("region_name").rlike("(?i)quebec|qu\u00E9bec"), "Quebec")
            .when(col("region_name").rlike("(?i)manitoba|saskatchewan|alberta"), "Prairies")
            .when(col("region_name").rlike("(?i)british columbia"), "British Columbia")
            .when(col("region_name").rlike("(?i)yukon|northwest|nunavut"), "Territories")
            .otherwise("National / Other")
        )
    
    dim_region.write.format("delta") \
        .mode("overwrite").option("overwriteSchema", "true") \
        .saveAsTable("gold_dim_region")
    print(f"  dim_region: {dim_region.count()} rows")
else:
    print("  WARNING: No geography column found.")


# ============================================
# FACT TABLE
# ============================================
print("\nBuilding gold_fact_ei_benefits...")

value_col = None
for c in ei.columns:
    if "value" in c.lower() or "val" in c.lower():
        value_col = c
        break

if value_col and date_col and geo_col:
    ei = ei.withColumn("benefit_value", col(value_col).cast("double"))
    
    group_cols = [c for c in ei.columns 
                  if not c.startswith("_") 
                  and not c.startswith("sk_")
                  and c != value_col
                  and c != "benefit_value"]
    
    gold_fact = ei.select(
        *[col(c) for c in group_cols],
        col("benefit_value"),
        col("_silver_timestamp").alias("_source_timestamp")
    ).withColumn("_gold_timestamp", current_timestamp())
    
    gold_fact.write.format("delta") \
        .mode("overwrite").option("overwriteSchema", "true") \
        .saveAsTable("gold_fact_ei_benefits")
    
    print(f"  gold_fact_ei_benefits: {gold_fact.count():,} rows")
else:
    print("  ERROR: Could not identify required columns")
    print(f"  Available: {ei.columns}")

print("\n" + "=" * 60)
print("GOLD LAYER COMPLETE")
print("=" * 60)

# Final inventory
print("\nLakehouse Table Inventory:")
tables = spark.sql("SHOW TABLES")
tables.show(truncate=False)
