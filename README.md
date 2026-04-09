# Legacy-to-Lakehouse Migration Blueprint

**End-to-end database migration from legacy sources to Microsoft Fabric Lakehouse using the medallion architecture pattern.**

Built with real Government of Canada datasets from [open.canada.ca](https://open.canada.ca) as a practical demonstration of the migration lifecycle: **assess → ingest → transform → validate → govern**.

![Microsoft Fabric](https://img.shields.io/badge/Microsoft_Fabric-Lakehouse-0078D4?style=flat&logo=microsoft)
![PySpark](https://img.shields.io/badge/PySpark-Delta_Lake-E25A1C?style=flat&logo=apachespark)
![Power BI](https://img.shields.io/badge/Power_BI-Dashboard-F2C811?style=flat&logo=powerbi)
![DP-700](https://img.shields.io/badge/DP--700-Certified-green?style=flat)

![screenshot](fabric workspace screenshots/PowerBI report screenshot.jpg).



---

## Architecture

```
┌─────────────┐    ┌─────────────┐    ┌─────────────┐    ┌─────────────┐    ┌──────────┐
│   SOURCE    │    │   BRONZE    │    │   SILVER    │    │    GOLD     │    │ POWER BI │
│             │───>│             │───>│             │───>│             │───>│          │
│ CSV files   │    │ Raw Delta   │    │ Cleaned &   │    │ Star Schema │    │Executive │
│ from Open   │    │ tables with │    │ conformed   │    │ Dim + Fact  │    │Dashboard │
│ Canada      │    │ metadata    │    │ + deduped   │    │ tables      │    │          │
└─────────────┘    └─────────────┘    └─────────────┘    └─────────────┘    └──────────┘
                   _ingestion_ts      snake_case          gold_dim_period
                   _source_file       null handling        gold_dim_region
                   _batch_id          X-value removal      gold_fact_benefits
                                      surrogate keys
```
## Screenshots

### Lakehouse Table Inventory (Bronze/Silver/Gold)
![screenshot](docs/screenshots/01_lakehouse_tables.png.jpg)

### Pipeline Orchestration
![screenshot](docs/screenshots/02_pipeline.png.jpg)

### Migration Validation — All Checks Passed
![screenshot](docs/screenshots/04_migration_validation.jpg)

### Power BI Executive Dashboard
![screenshot](docs/screenshots/03_powerbi_dashboard.png.jpg)

---
**Pipeline Orchestration:**
```
01_source_assessment → 02_bronze_ingestion → 03_silver_transformation → 05_migration_validation
         │                      │                       │                         │
    Profile data          Raw ingestion           Clean & conform          5-point validation
    Mapping matrix        + metadata cols         + dedup + SK             All checks PASS
```

---

## Datasets

All data sourced under the [Open Government Licence — Canada](https://open.canada.ca/en/open-government-licence-canada):

| Dataset | Source | Frequency | Records | Key Challenge |
|---------|--------|-----------|---------|---------------|
| **EI Beneficiaries by Economic Region** | [StatCan Table 14-10-0343](https://www150.statcan.gc.ca/n1/tbl/csv/14100343-eng.zip) | Monthly | 200K+ | Multi-dimensional, large volume |
| **CPP Benefits by Province & Type** | [ESDC Monthly Bulletin](https://open.canada.ca/data/en/dataset/1fab2afd-4f3c-4922-a07e-58d7bed9dcfc) | Monthly | 10K+ | Suppressed 'X' values (confidentiality) |
| **CPP New Benefits by Province** | [ESDC Monthly Bulletin](https://open.canada.ca/data/en/dataset/1a63b19e-2a86-4d4d-a36d-93d94f813187) | Monthly | 10K+ | Suppressed 'X' values |

---

## Notebooks

| # | Notebook | Purpose | Key Operations |
|---|----------|---------|----------------|
| 01 | [`01_source_assessment.py`](notebooks/01_source_assessment.py) | Profile source data | Row counts, schemas, null analysis, source-to-target mapping matrix |
| 02 | [`02_bronze_ingestion.py`](notebooks/02_bronze_ingestion.py) | Raw ingestion to Bronze | CSV → Delta tables with `_ingestion_timestamp`, `_source_file`, `_batch_id` |
| 03 | [`03_silver_transformation.py`](notebooks/03_silver_transformation.py) | Clean & conform to Silver | snake_case, type casting, null handling, X-value removal, dedup, surrogate keys |
| 04 | [`04_gold_aggregation.py`](notebooks/04_gold_aggregation.py) | Business-ready Gold layer | Dimension tables (Period, Region), fact table with FK lookups |
| 05 | [`05_migration_validation.py`](notebooks/05_migration_validation.py) | Post-migration validation | 5 automated checks with PASS/FAIL reporting |

---

## Validation Framework

The migration validation report runs 5 automated checks proving data integrity:

| Check | What It Proves | Pass Criteria |
|-------|---------------|---------------|
| **Row Count Fidelity** | No data loss in migration | Bronze = Source; Silver ≤ Bronze |
| **Schema Compliance** | Correct column names and types | All columns snake_case, metadata present |
| **Data Cleanliness** | Suppressed values handled | Zero residual 'X' values in Silver |
| **Key Uniqueness** | No duplicate records | 100% unique surrogate keys |
| **Gold Layer Integrity** | Aggregations are complete | All Gold tables populated correctly |

---

## Lakehouse Table Inventory

```
lh_esdc_benefits/
├── Tables/
│   ├── bronze_ei_beneficiaries          # Raw EI data + metadata columns
│   ├── bronze_cpp_benefits              # Raw CPP data (includes X values)
│   ├── bronze_cpp_new_benefits          # Raw CPP new benefits
│   ├── silver_ei_beneficiaries          # Cleaned, deduped, surrogate keys
│   ├── silver_cpp_benefits              # X values → NULL, cleaned
│   ├── silver_cpp_new_benefits          # X values → NULL, cleaned
│   ├── gold_dim_period                  # Year, month, quarter, fiscal year
│   ├── gold_dim_region                  # Province, region group, RLS code
│   └── gold_fact_ei_benefits            # Fact table with FK lookups
└── Files/
    └── raw_source/                      # Original CSV files (legacy source)
```

---

## Tech Stack

- **Microsoft Fabric** — Lakehouse, Notebooks, Pipelines
- **Delta Lake** — ACID-compliant table format (Bronze/Silver/Gold)
- **PySpark** — Data transformation and validation engine
- **Fabric Pipelines** — Orchestration with On Success dependencies
- **Power BI** — Semantic model and executive dashboard

---

## Medallion Architecture Pattern

**Bronze (Raw):** Data ingested exactly as received from source. No transformations applied. Metadata columns added for lineage tracking (`_ingestion_timestamp`, `_source_file`, `_batch_id`). This is the safety net — if anything breaks downstream, reprocess from Bronze.

**Silver (Cleaned):** Column names standardized to snake_case. Data types properly cast. Null and empty string handling applied. Suppressed 'X' values in CPP data converted to NULL. Duplicate records removed via composite key deduplication. Surrogate keys generated for each table.

**Gold (Business-Ready):** Dimension tables built with hierarchies (Period: year/month/quarter/fiscal; Region: province/region group). Fact table created with foreign key lookups to dimensions. Optimized for analytical queries and Power BI semantic models.

---

## How to Run

### Prerequisites
- Microsoft Fabric workspace with Trial or F64+ capacity
- Fabric Lakehouse created (`lh_esdc_benefits`)

### Steps
1. Download the three CSV datasets from the links above
2. Upload CSVs to `Files/raw_source/` in the Lakehouse
3. Create notebooks from the `.py` files in this repo
4. Attach the Lakehouse to each notebook
5. Run notebooks in order: 01 → 02 → 03 → 04 → 05
6. Or create a Fabric Pipeline to orchestrate all notebooks

> **Note:** StatCan CSV column names may vary between releases. Run `01_source_assessment.py` first and check actual column names. Adjust Silver/Gold notebooks if column names differ from what's coded.

---


![screenshot](docs/screenshots/‏qualityassurancereport.jpg


---
## Certification

This project demonstrates competency across DP-700 (Microsoft Fabric Data Engineer Associate) exam domains:
- ✅ Implement and manage lakehouses
- ✅ Ingest and transform data
- ✅ Monitor and optimize analytics

---

## Author

**Uzoma Okonyia (Zed)**
- 🎓 Microsoft Fabric Data Engineer Associate (DP-700)
- 💼 6+ years data analysis experience
- 📍 Halifax, Nova Scotia
- 🔗 [LinkedIn](https://linkedin.com/in/uzoma-okonyia-89b71b201)
