# Fabric notebook source
# 02_bronze_ingestion.py
# Purpose: Ingest raw CSVs into Bronze Delta tables with lineage metadata
# Lakehouse: lh_esdc_benefits
# Principle: Store raw data exactly as received — no transformations
# ============================================

from pyspark.sql.functions import *
from datetime import datetime

BATCH_ID = datetime.now().strftime("%Y%m%d_%H%M%S")
INGESTION_TS = current_timestamp()

def ingest_to_bronze(source_path, table_name, source_file_name):
    """Read a CSV and write to Bronze Delta table with metadata."""
    print(f"\nIngesting {source_file_name} -> bronze_{table_name}")
    
    df = spark.read.option("header", True) \
        .option("inferSchema", True) \
        .csv(source_path)
    
    # Add metadata columns (critical for lineage tracking)
    df_bronze = df \
        .withColumn("_ingestion_timestamp", INGESTION_TS) \
        .withColumn("_source_file", lit(source_file_name)) \
        .withColumn("_batch_id", lit(BATCH_ID))
    
    # Write as Delta table
    df_bronze.write.format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .saveAsTable(f"bronze_{table_name}")
    
    row_count = spark.table(f"bronze_{table_name}").count()
    print(f"  Rows written: {row_count:,}")
    print(f"  Columns: {len(df_bronze.columns)}")
    print(f"  Batch ID: {BATCH_ID}")
    return row_count

# ============================================
# EXECUTE INGESTION
# ============================================
print("=" * 60)
print(f"BRONZE INGESTION - Batch {BATCH_ID}")
print("=" * 60)

counts = {}
counts["ei"] = ingest_to_bronze(
    "Files/raw_source/14100343.csv",
    "ei_beneficiaries", 
    "14100343.csv"
)
counts["cpp_ben"] = ingest_to_bronze(
    "Files/raw_source/cpp_benefits_by_province.csv",
    "cpp_benefits",
    "cpp_benefits_by_province.csv"
)
counts["cpp_new"] = ingest_to_bronze(
    "Files/raw_source/cpp_new_benefits.csv",
    "cpp_new_benefits",
    "cpp_new_benefits.csv"
)

print("\n" + "=" * 60)
print("BRONZE LAYER COMPLETE")
print("=" * 60)
for k, v in counts.items():
    print(f"  {k}: {v:,} rows")
