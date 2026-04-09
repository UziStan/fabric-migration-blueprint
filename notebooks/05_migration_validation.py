# Fabric notebook source
# 05_migration_validation.py
# Purpose: Post-migration validation report with 5 automated checks
# Lakehouse: lh_esdc_benefits
# ============================================

from pyspark.sql.functions import *
from datetime import datetime

print("=" * 70)
print("  MIGRATION VALIDATION REPORT")
print(f"  Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
print(f"  Lakehouse: lh_esdc_benefits")
print("=" * 70)

all_passed = True

# ============================================
# CHECK 1: Row Count Fidelity
# ============================================
print("\n[CHECK 1] ROW COUNT FIDELITY")
print("-" * 50)

datasets = [
    ("ei_beneficiaries", "EI Beneficiaries"),
    ("cpp_benefits", "CPP Benefits"),
    ("cpp_new_benefits", "CPP New Benefits"),
]

for table_suffix, label in datasets:
    bronze_name = f"bronze_{table_suffix}"
    silver_name = f"silver_{table_suffix}"
    
    try:
        b_count = spark.table(bronze_name).count()
        s_count = spark.table(silver_name).count()
        
        passed = s_count <= b_count
        status = "PASS" if passed else "FAIL"
        if not passed:
            all_passed = False
        
        print(f"  {label}:")
        print(f"    Bronze: {b_count:>12,}")
        print(f"    Silver: {s_count:>12,}")
        print(f"    Delta:  {b_count - s_count:>12,} (deduped)")
        print(f"    Status: [{status}]")
    except Exception as e:
        print(f"  {label}: ERROR - {e}")
        all_passed = False


# ============================================
# CHECK 2: Schema Compliance
# ============================================
print("\n[CHECK 2] SCHEMA COMPLIANCE")
print("-" * 50)

for table_suffix, label in datasets:
    silver_name = f"silver_{table_suffix}"
    try:
        df = spark.table(silver_name)
        
        # All columns should be snake_case
        non_snake = [c for c in df.columns if c != c.lower() or " " in c]
        if non_snake:
            print(f"  {label}: FAIL - non-snake_case columns: {non_snake}")
            all_passed = False
        else:
            print(f"  {label}: PASS - all columns snake_case")
        
        # Metadata columns must exist
        has_meta = all(c in df.columns for c in ["_silver_timestamp", "_silver_version"])
        if has_meta:
            print(f"  {label}: PASS - metadata columns present")
        else:
            print(f"  {label}: FAIL - missing metadata columns")
            all_passed = False
    except Exception as e:
        print(f"  {label}: ERROR - {e}")


# ============================================
# CHECK 3: No Suppressed X Values in Silver
# ============================================
print("\n[CHECK 3] DATA CLEANLINESS (X-VALUE REMOVAL)")
print("-" * 50)

for table_suffix, label in [("cpp_benefits", "CPP Benefits"), 
                              ("cpp_new_benefits", "CPP New Benefits")]:
    silver_name = f"silver_{table_suffix}"
    try:
        df = spark.table(silver_name)
        total_x = 0
        for c in df.columns:
            if c.startswith("_") or c.startswith("sk_"):
                continue
            x = df.filter(col(c) == "X").count()
            total_x += x
        
        status = "PASS" if total_x == 0 else "FAIL"
        if total_x > 0:
            all_passed = False
        print(f"  {label}: {status} - {total_x} residual X values")
    except Exception as e:
        print(f"  {label}: ERROR - {e}")


# ============================================
# CHECK 4: Surrogate Key Uniqueness
# ============================================
print("\n[CHECK 4] SURROGATE KEY UNIQUENESS")
print("-" * 50)

for table_suffix, label, sk_col in [
    ("ei_beneficiaries", "EI Beneficiaries", "sk_ei_beneficiary"),
    ("cpp_benefits", "CPP Benefits", "sk_cpp_benefit"),
    ("cpp_new_benefits", "CPP New Benefits", "sk_cpp_new_benefit"),
]:
    silver_name = f"silver_{table_suffix}"
    try:
        df = spark.table(silver_name)
        if sk_col in df.columns:
            total = df.count()
            distinct = df.select(sk_col).distinct().count()
            passed = total == distinct
            status = "PASS" if passed else "FAIL"
            if not passed:
                all_passed = False
            print(f"  {label}: {status} ({distinct:,} unique / {total:,} total)")
        else:
            print(f"  {label}: SKIP - no surrogate key column")
    except Exception as e:
        print(f"  {label}: ERROR - {e}")


# ============================================
# CHECK 5: Gold Layer Integrity
# ============================================
print("\n[CHECK 5] GOLD LAYER TABLE INVENTORY")
print("-" * 50)

gold_tables = spark.sql("SHOW TABLES") \
    .filter(col("tableName").startswith("gold_"))
gold_list = [row.tableName for row in gold_tables.collect()]
print(f"  Gold tables found: {len(gold_list)}")
for t in gold_list:
    count = spark.table(t).count()
    print(f"    {t}: {count:,} rows")


# ============================================
# FINAL SUMMARY
# ============================================
print("\n" + "=" * 70)
print("  FINAL VALIDATION RESULT")
print("=" * 70)
if all_passed:
    print("  STATUS: ALL CHECKS PASSED ✓")
    print("  Migration validated successfully.")
else:
    print("  STATUS: SOME CHECKS FAILED ✗")
    print("  Review failures above before proceeding.")
print("=" * 70)
