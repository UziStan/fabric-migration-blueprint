# Fabric notebook source
# 03_silver_transformation.py
# Purpose: Clean, conform, deduplicate, and add surrogate keys
# Lakehouse: lh_esdc_benefits
# ============================================

from pyspark.sql.functions import *
from pyspark.sql.types import *

# ============================================
# SILVER LAYER: EI Beneficiaries
# ============================================
print("Processing: bronze_ei_beneficiaries -> silver_ei_beneficiaries")

df = spark.table("bronze_ei_beneficiaries")

# Step 1: Standardize column names to snake_case
for old_name in df.columns:
    new_name = old_name.strip().lower() \
        .replace(" ", "_").replace("-", "_") \
        .replace("(", "").replace(")", "") \
        .replace("/", "_")
    df = df.withColumnRenamed(old_name, new_name)

print(f"  Columns after rename: {df.columns}")

# Step 2: Handle nulls and empty strings
for c in df.columns:
    if c.startswith("_"):
        continue
    df = df.withColumn(c, 
        when(trim(col(c)) == "", None).otherwise(col(c))
    )

# Step 3: Deduplicate on natural key (exclude metadata)
data_cols = [c for c in df.columns if not c.startswith("_")]
before_dedup = df.count()
df = df.dropDuplicates(data_cols)
after_dedup = df.count()
print(f"  Dedup: {before_dedup:,} -> {after_dedup:,} ({before_dedup - after_dedup:,} dupes removed)")

# Step 4: Add surrogate key
df_silver = df.withColumn("sk_ei_beneficiary", monotonically_increasing_id())

# Step 5: Add processing metadata
df_silver = df_silver \
    .withColumn("_silver_timestamp", current_timestamp()) \
    .withColumn("_silver_version", lit("1.0"))

# Write to Silver
df_silver.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("silver_ei_beneficiaries")

silver_count = spark.table("silver_ei_beneficiaries").count()
print(f"  Silver rows: {silver_count:,}")
print(f"  Silver columns: {len(df_silver.columns)}")


# ============================================
# SILVER LAYER: CPP Benefits
# Key challenge: Handle suppressed 'X' values
# ============================================
print("\nProcessing: bronze_cpp_benefits -> silver_cpp_benefits")

df = spark.table("bronze_cpp_benefits")

# Step 1: Standardize column names
for old_name in df.columns:
    new_name = old_name.strip().lower() \
        .replace(" ", "_").replace("-", "_") \
        .replace("(", "").replace(")", "") \
        .replace("/", "_")
    df = df.withColumnRenamed(old_name, new_name)

print(f"  Columns: {df.columns}")

# Step 2: Handle suppressed 'X' values
# These represent counts <= 9, suppressed for confidentiality
# Strategy: Replace with NULL
for c in df.columns:
    if c.startswith("_"):
        continue
    x_count = df.filter(col(c) == "X").count()
    if x_count > 0:
        df = df.withColumn(c, 
            when(col(c) == "X", None).otherwise(col(c))
        )
        print(f"  Column '{c}': {x_count:,} 'X' values -> NULL")

# Step 3: Handle empty strings
for c in df.columns:
    if c.startswith("_"):
        continue
    df = df.withColumn(c, 
        when(trim(col(c)) == "", None).otherwise(col(c))
    )

# Step 4: Deduplicate
data_cols = [c for c in df.columns if not c.startswith("_")]
before = df.count()
df = df.dropDuplicates(data_cols)
after = df.count()
print(f"  Dedup: {before:,} -> {after:,} ({before - after:,} dupes removed)")

# Step 5: Add surrogate key + metadata
df_silver = df \
    .withColumn("sk_cpp_benefit", monotonically_increasing_id()) \
    .withColumn("_silver_timestamp", current_timestamp()) \
    .withColumn("_silver_version", lit("1.0"))

df_silver.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("silver_cpp_benefits")

print(f"  Silver rows: {spark.table('silver_cpp_benefits').count():,}")


# ============================================
# SILVER LAYER: CPP New Benefits
# ============================================
print("\nProcessing: bronze_cpp_new_benefits -> silver_cpp_new_benefits")

df = spark.table("bronze_cpp_new_benefits")

# Standardize column names
for old_name in df.columns:
    new_name = old_name.strip().lower() \
        .replace(" ", "_").replace("-", "_") \
        .replace("(", "").replace(")", "") \
        .replace("/", "_")
    df = df.withColumnRenamed(old_name, new_name)

# Handle X values
for c in df.columns:
    if c.startswith("_"):
        continue
    x_count = df.filter(col(c) == "X").count()
    if x_count > 0:
        df = df.withColumn(c, when(col(c) == "X", None).otherwise(col(c)))
        print(f"  Column '{c}': {x_count:,} 'X' values -> NULL")
    df = df.withColumn(c, when(trim(col(c)) == "", None).otherwise(col(c)))

# Dedup
data_cols = [c for c in df.columns if not c.startswith("_")]
before = df.count()
df = df.dropDuplicates(data_cols)
after = df.count()
print(f"  Dedup: {before:,} -> {after:,}")

df_silver = df \
    .withColumn("sk_cpp_new_benefit", monotonically_increasing_id()) \
    .withColumn("_silver_timestamp", current_timestamp()) \
    .withColumn("_silver_version", lit("1.0"))

df_silver.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("silver_cpp_new_benefits")

print(f"  Silver rows: {spark.table('silver_cpp_new_benefits').count():,}")
print("\n" + "=" * 60)
print("SILVER LAYER COMPLETE")
print("=" * 60)
