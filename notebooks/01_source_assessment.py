# Fabric notebook source
# 01_source_assessment.py
# Purpose: Profile source data and generate source-to-target mapping matrix
# Lakehouse: lh_esdc_benefits
# ============================================

# %% Cell 1: Source Data Profiling
from pyspark.sql.functions import *
from pyspark.sql.types import *

# Read raw CSVs from the Files section
ei_raw = spark.read.option("header", True).option("inferSchema", True) \
    .csv("Files/raw_source/14100343.csv")

cpp_benefits = spark.read.option("header", True).option("inferSchema", True) \
    .csv("Files/raw_source/cpp_benefits_by_province.csv")

cpp_new = spark.read.option("header", True).option("inferSchema", True) \
    .csv("Files/raw_source/cpp_new_benefits.csv")

print("=" * 60)
print("SOURCE ASSESSMENT REPORT")
print("=" * 60)

for name, df in [("EI Beneficiaries", ei_raw), 
                  ("CPP Benefits by Province", cpp_benefits),
                  ("CPP New Benefits", cpp_new)]:
    print(f"\n--- {name} ---")
    print(f"Row count: {df.count():,}")
    print(f"Column count: {len(df.columns)}")
    print(f"Columns: {df.columns}")
    print(f"\nSchema:")
    df.printSchema()
    print(f"\nNull counts per column:")
    null_counts = df.select([
        count(when(col(c).isNull() | (col(c) == ""), c)).alias(c) 
        for c in df.columns
    ])
    null_counts.show(truncate=False)
    print(f"\nSample rows:")
    df.show(5, truncate=40)

# %% Cell 2: Source-to-Target Mapping Matrix
import pandas as pd

ei_mapping = []
for field in ei_raw.schema.fields:
    source_type = str(field.dataType)
    if "integer" in source_type.lower() or "long" in source_type.lower():
        target_type = "INTEGER"
    elif "double" in source_type.lower() or "float" in source_type.lower():
        target_type = "DOUBLE"
    elif "date" in source_type.lower():
        target_type = "DATE"
    else:
        target_type = "STRING"
    
    target_name = field.name.lower().replace(" ", "_").replace("-", "_")
    
    ei_mapping.append({
        "source_column": field.name,
        "source_type": source_type,
        "target_column": target_name,
        "target_type": target_type,
        "transformation": "snake_case rename" if field.name != target_name else "none",
        "nullable": str(field.nullable)
    })

mapping_df = pd.DataFrame(ei_mapping)
print("\n" + "=" * 60)
print("SOURCE-TO-TARGET MAPPING: EI Beneficiaries")
print("=" * 60)
print(mapping_df.to_string(index=False))

# Check for suppressed 'X' values in CPP data
print("\n" + "=" * 60)
print("DATA QUALITY FLAGS")
print("=" * 60)
for name, df in [("CPP Benefits", cpp_benefits), ("CPP New Benefits", cpp_new)]:
    for c in df.columns:
        x_count = df.filter(col(c) == "X").count()
        if x_count > 0:
            print(f"  {name}.{c}: {x_count:,} suppressed 'X' values found")
