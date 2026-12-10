# Healthcare Operations and Readmission Analytics on AWS

An end-to-end, hands-on cloud analytics project using 101,766 historical hospital encounters from 130 US hospitals and integrated delivery networks. The pipeline converts raw encounter records into validated, reusable analytical tables, measures the effect of storage format on query performance, and presents healthcare utilization and readmission metrics in Tableau.

**Stack:** Amazon S3 · AWS Glue DataBrew · AWS Glue / PySpark · IAM · CloudWatch · Glue Data Catalog · Amazon Athena (SQL) · Tableau

## Results at a glance

| Metric | Result |
|---|---:|
| Hospital encounters | 101,766 |
| Distinct patients | 71,518 |
| Recorded readmissions within 30 days | 11,357 (11.16%) |
| Mean length of stay | 4.40 days |
| Approximate reduction in data scanned, CSV to Parquet | 96.95% |
| Reduction in median query runtime | 13.97% |

## Objectives

- Build a reproducible AWS-based data pipeline for secondary healthcare data.
- Preserve encounter-level records and enforce quality checks before creating analytical outputs.
- Compare equivalent CSV and Parquet analytical workloads using measured Athena execution statistics.
- Examine utilization, length of stay, and recorded 30-day readmissions across encounter and patient characteristics.

## Cloud architecture

```mermaid
flowchart LR
    U[UCI encounter CSV] --> R[S3 raw/encounters]
    R --> D[Glue DataBrew]
    D --> C[S3 cleaned/encounters - CSV]
    C --> G[Glue ETL - PySpark]
    M[S3 reference/IDS_mapping.csv] --> G
    G --> P[S3 curated - Snappy Parquet]
    G --> B[S3 benchmark - CSV and Parquet]
    P --> K[Glue crawler]
    K --> T[Glue Data Catalog]
    B --> A[Athena SQL]
    P --> A
    T -. metadata .-> A
    A -. benchmark DDL and view .-> T
    A --> E[Aggregate CSV exports]
    E --> V[Tableau dashboard]
    I[IAM roles] -. permissions .-> D
    I -. permissions .-> G
    G -. logs .-> L[CloudWatch]
```

The curated crawler registers six tables. Athena SQL registers the two benchmark tables and creates the reporting view. Athena reads S3 data using catalog metadata; Tableau uses an exported aggregate CSV, not a live Athena connection. Jobs were executed on demand in US East (Ohio), not as a scheduled production workflow.

## Data and ETL

The source is the [UCI Diabetes 130-US Hospitals dataset (1999–2008)](https://archive.ics.uci.edu/dataset/296/diabetes-130-us-hospitals-for-years-1999-2008). The local source contains 50 columns. Raw data and lookup files are stored separately in S3 and are not redistributed here.

DataBrew profiled the full dataset, removed `weight` and `payer_code`, and standardized `?` in `medical_specialty` to `Unknown`. The published cleaning recipe writes CSV output. A parameterized Glue 5.0 / Spark 3.5 job then selects required fields, casts identifiers and numeric fields, standardizes categorical values, parses the admission lookup, broadcasts a left join, and derives `readmitted_30` and `prior_inpatient_group`. The job writes one encounter-level table and five KPI tables in Snappy-compressed Parquet, plus matching four-column benchmark files in CSV and Parquet.

[ETL implementation](python/healthcare_etl.py) · [Cleaning recipe](screenshots/cleaning_recipe.png) · [Data catalog](screenshots/glue_data_catalog.png)

## Quality assurance

The PySpark job checks required columns, raw-to-cleaned record counts, null/duplicate encounter IDs, valid readmission labels, length of stay (1–14 days), source identifier preservation, unique mapping keys, and post-join record counts. It logs unmatched admission mappings. Athena independently checks curated records and specialty totals.

| Check | Observed result |
|---|---:|
| Raw / cleaned / curated encounters | 101,766 each |
| Unique encounter IDs | 101,766 |
| Null encounter IDs / duplicate encounter records | 0 / 0 |
| Invalid length of stay / outcome labels | 0 / 0 |
| Unmatched admission mappings | 0 |
| Specialty encounter / readmission reconciliation differences | 0 / 0 |
| Unknown medical specialty | 49,949 (49.08%) |

The successful Glue run completed in 2 minutes, 4 seconds with two G.1X workers. Earlier runs exposed a CSV-versus-Parquet input mismatch and a lookup-reading issue; both were resolved before the successful execution.

[Validation SQL](sql/01_validation_summary.sql) · [Validation results](results/validation_summary.csv) · [Glue run](screenshots/glue_job_success.png) · [CloudWatch logs](screenshots/glue_validation_logs.png)

## Performance benchmarking

A four-column projection of the same encounter records was written to one data file per format. Identical age-group aggregation queries were executed ten times per format in Athena engine v3 with query result reuse disabled. The benchmark CSV retains all twenty observations, including slow runs. Runtime is the console-reported run time, not queue time.

| Metric | CSV | Parquet | Reduction |
|---|---:|---:|---:|
| Data scanned per query (approx. KB) | 2,110 | 64.36 | 96.95% |
| Median runtime (ms) | 537 | 462 | 13.97% |
| Mean runtime (ms) | 575.4 | 525.3 | 8.71% |
| Runtime range (ms) | 441–840 | 425–896 | — |
| Executions | 10 | 10 | — |

Column pruning, encoding, and compression can reduce the data read by analytical queries. Here, scan volume fell substantially while timing improvements were more modest and variable. Displayed scan amounts were rounded by Athena and converted to approximate decimal KB; these are not exact byte measurements. This small sequential benchmark is workload-specific and does not establish equivalent AWS billing savings. A two-way age-level count and readmission reconciliation query is included in the SQL; its execution result is not recorded in this repository.

[Benchmark SQL](sql/performance_benchmark.sql) · [All twenty observations](results/performance_comparison.csv)

## Healthcare findings

| Finding | Observed result |
|---|---|
| Prior inpatient utilization | 16.55% with prior visits vs. 8.44% without (8.11 percentage points; about 1.96×) |
| Admission volume | Emergency: 53,990 encounters (53.05%) |
| Specialty readmission rate | Hematology/Oncology: 19.32% (207 encounters) vs. 11.16% overall |
| Specialty length of stay | Physical Medicine and Rehabilitation: 8.87 days (391 encounters) |

The specialty analysis includes 28 groups with at least 100 encounters and known specialty: 50,892 encounters (about 50.01% of the source). The overall comparison baseline includes all encounters. These are descriptive associations, not causal effects, clinical risk predictions, or hospital quality rankings.

[Specialty results](results/specialty_analysis.csv) · [Readmission results](results/readmission_analysis.csv)

## Dashboard

Five headline KPIs and seven charts summarize utilization and readmission patterns. Tableau uses the 53-row aggregate output from Athena; each worksheet is filtered to its own grouping type. Distinct patient counts are not additive across groups, and subgroup means must not be averaged without weighting.

![Healthcare Operations and Readmission Analytics dashboard](screenshots/tableau_dashboard.png)

[Dashboard input](results/dashboard_metrics.csv) · [Export query](sql/dashboard_export.sql)

## Code samples

Three files best represent the implementation and analytical workflow:

| File | Demonstrates |
|---|---|
| [healthcare_etl.py](python/healthcare_etl.py) | Parameterized PySpark ETL, type handling, lookup join, fail-fast validation, and Parquet writes |
| [01_validation_summary.sql](sql/01_validation_summary.sql) | CTE-based quality checks, duplicate detection, and aggregate reconciliation |
| [performance_benchmark.sql](sql/performance_benchmark.sql) | External tables, matched analytical queries, and result-equivalence validation |

For additional healthcare analysis, see [healthcare_analysis.sql](sql/healthcare_analysis.sql): CTEs, window functions, subgroup aggregation, UNION ALL, and a reusable reporting view.

## Repository structure

| Directory | Contents |
|---|---|
| `python/` | Glue PySpark ETL script |
| `sql/` | Nine Athena scripts for QA, analysis, benchmark, and dashboard export |
| `results/` | Five aggregate exports and benchmark observations |
| `screenshots/` | AWS implementation evidence and full dashboard image |
| `documentation/` | Methodology and data dictionary |

## Reproduce the workflow

1. Download the source files from UCI. In your own private S3 bucket, place `diabetic_data.csv` in `raw/encounters/` and `IDS_mapping.csv` in `reference/`. Configure IAM access for DataBrew and Glue, with writes restricted to project output prefixes.
2. Create a DataBrew dataset, run a full profile, publish the three cleaning transformations above, and run a recipe job writing CSV to `cleaned/encounters/`. Use a fresh output prefix or retain only one run under that prefix; the ETL reads CSVs recursively.
3. Create a Glue Spark script job using `python/healthcare_etl.py`, Glue 5.0, two G.1X workers, 20-minute timeout, and zero retries. Set `--BUCKET` to your own bucket and `--USE_DATABREW` to `true`. Glue supplies `--JOB_NAME`. Run and inspect CloudWatch output.
4. Create database `healthcare_analytics_db`. Point a Glue crawler at each of the six `curated/` subdirectories, with the database as destination. Run the crawler and confirm six tables.
5. Configure Athena engine v3, the database, and a private S3 result location. Run each statement separately: preview, validation summary, optional diagnostic queries, and healthcare analysis. Download the summary and analytical exports.
6. Edit the two benchmark table S3 locations for your own bucket. Register tables and reconcile counts. Disable result reuse, run both matching queries ten times each, save runtime and scan statistics, then run the final discrepancy query (expect zero rows). Record actual results rather than copying this experiment's timings.
7. Run `dashboard_export.sql` and export its aggregate data. Use the CSV in Tableau, with worksheet filters for each `group_type`. See the screenshot for the completed layout.

See [methodology](documentation/methodology.md) and [data dictionary](documentation/data_dictionary.md) for implementation details and metric definitions. AWS resources may incur charges; disable schedules, stop unused sessions, and clean up only after preserving evidence.

## Limitations and next steps

- The data are historical, limited to diabetes-related inpatient encounters, and are not Medicare/Medicaid claims or a nationally representative survey. The outcome is the recorded `<30` label at the encounter level, not a CMS risk-standardized measure.
- Missing specialty values and the minimum-volume restriction limit specialty coverage. Repeated patients, disease severity, discharge status, and confounding are not adjusted for. Small subgroups require caution.
- The job is manually orchestrated, overwrites outputs, and is not production-hardened. Future work: parameterize the cleaned-run path, isolate fallback storage, enforce mapping thresholds, add automated tests and workflow orchestration, and benchmark larger randomized workloads with exact byte statistics.
- The saved dashboard image and aggregate CSV are included. A portable workbook or published Tableau Public URL can be added after verifying the data connections.

## Attribution

This learning project was adapted from Ria Singh's [End-to-End AWS Healthcare ETL Project Breakdown](https://medium.com/@singhria.0829/end-to-end-aws-healthcare-etl-project-breakdown-66582b2f197b) (February 9, 2026) and [companion GitHub repository](https://github.com/ria08/Healthcare-Operations-Analytics-on-AWS-End-to-End-ETL-Pipeline-). The source project provided the layered AWS architecture and hospital KPI use case. This implementation extends that workflow with an encounter-level analytical table, consolidated PySpark transformations, explicit quality controls and reconciliation exports, prior inpatient utilization analysis, a measured CSV/Parquet comparison, and an alternative Tableau reporting workflow. The project was developed with AI-assisted coding and troubleshooting; the AWS execution, validation evidence, and results are documented here.

Dataset: Clore, J., Cios, K., DeShazo, J., & Strack, B. (2014). *Diabetes 130-US Hospitals for Years 1999–2008* [Dataset]. UCI Machine Learning Repository. [DOI: 10.24432/C5230J](https://doi.org/10.24432/C5230J). Licensed CC BY 4.0; derived aggregate results are attributed to the dataset. The original tutorial and its code remain subject to their respective rights.
