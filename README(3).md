# Healthcare Operations and Readmission Analytics on AWS

A hospital encounter dataset can tell us a great deal about how patients use healthcare services and reveal patterns with broader implications for public health. Before we can draw meaningful conclusions, however, we need to ensure the underlying data is reliable. With large healthcare datasets, such as Medicare and Medicaid claims from CMS, processing data on a local machine can become increasingly impractical. Cloud infrastructure offers a scalable alternative, making it possible to work with large volumes of data without being constrained by local computing resources.

Coming from a background in healthcare research and SQL-based analytics, I wanted to recreate my previous [Hospital Readmission Risk Analysis project](https://github.com/nylenylenyle/hospital_readmission_risk_analysis) within an AWS cloud environment. Using the same source dataset of 101,766 historical hospital encounters, I expanded the scope of the original project by building an end-to-end data pipeline with PySpark and conducting the subsequent analysis in Athena. Beyond exploring the healthcare findings, I wanted to understand how different approaches to data storage and processing could improve query efficiency without compromising the accuracy of the results.

## What came out of the project?

| Metric | Result |
|---|---:|
| Hospital encounters processed | 101,766 |
| Distinct patients | 71,518 |
| Recorded 30-day readmissions | 11,357 (11.16%) |
| Average length of stay | 4.40 days |
| Curated Parquet datasets | 6 |
| Approximate reduction in data scanned | 96.95% |
| Reduction in median query runtime | 13.97% |

## Understanding the data and the questions

For this project, I worked with the widely used [UCI Diabetes 130-US Hospitals dataset (1999–2008)](https://archive.ics.uci.edu/dataset/296/diabetes-130-us-hospitals-for-years-1999-2008), which contains 50 fields covering demographics, admissions, treatments, and recorded readmission outcomes. Each row represents a hospital encounter rather than a unique patient.

I was particularly interested in a few questions:

- How does length of stay vary across medical specialties?
- What does the distribution of admission types tell us about hospital utilization?
- How do readmission rates vary by age, insulin status, and prior inpatient utilization?
- Can the same analytical results be obtained while scanning less data in Athena?

The last question made performance testing part of the project, rather than treating the dashboard as the only deliverable.

## How the pipeline was put together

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

The majority of the workflow for this project runs in AWS. S3 holds the data, DataBrew handles initial cleaning, Glue and PySpark perform the transformations, and Athena queries the resulting files using metadata from the Glue Data Catalog. IAM roles control service access, and CloudWatch captures execution logs. Tableau uses an aggregated CSV exported from Athena. Since I was unable to gain access to Amazon QuickSight, I opted to develop the dashboard in Tableau using exported data rather than a direct connection to Athena. Each stage of the pipeline was run on demand.

## Keeping the original data intact

I first uploaded the source encounter file and its reference mapping to separate S3 prefixes. Keeping the original CSV unchanged meant I could compare the processed data against the source and return to it if a transformation needed to be corrected.

The bucket was organized into raw, reference, cleaned, curated, benchmark, and supporting prefixes so that inputs, intermediate files, and analytical outputs remained distinct.

![S3 storage structure](screenshots/s3_storage.png)

## Profiling before cleaning

Before deciding which fields to remove, I ran a full DataBrew profile across all 101,766 rows. One detail stood out: the profile reported zero missing cells, yet many fields contained the literal `?`. Those values were placeholders for missing information, not actual nulls.

I published a cleaning recipe that removed `weight` and `payer_code`, which had substantial missingness and were not needed for the analysis. This reduced the encounter dataset from 50 to 48 columns. I also replaced `?` with `Unknown` in `medical_specialty`, a change to the values rather than the structure of the dataset. Nearly half the encounters lacked a recorded specialty, so removing those records altogether would have unnecessarily reduced the full analytical dataset. I kept them for overall and other subgroup analyses.

[Full dataset profile](screenshots/databrew_profile.png) · [Published cleaning recipe](screenshots/cleaning_recipe.png)

## Turning cleaned records into analytical tables

The cleaned CSV was passed into a Glue 5.0 job running PySpark (Spark 3.5). Rather than creating a separate transformation job for every metric, I used a single encounter-level transformation and a reusable aggregation function.

With 48 columns remaining after DataBrew, I narrowed the dataset to 15 source fields by selecting the information needed for the planned analysis and retaining a few additional fields for future exploration. This excluded 33 more columns, including diagnosis codes, individual medication indicators, and laboratory test results. The retained fields serve the following purposes:

| Category | Retained source fields | Purpose |
|---|---|---|
| Identifiers | `encounter_id`, `patient_nbr` | Count encounters and distinct patients, and validate encounter identifiers |
| Demographics | `race`, `gender`, `age` | Age-group comparisons and potential demographic analysis |
| Hospital operations | `medical_specialty`, `admission_type_id`, `discharge_disposition_id`, `time_in_hospital` | Specialty, admission, and length-of-stay analysis; retain discharge information for future use |
| Treatment | `num_medications`, `insulin` | Insulin comparisons and potential medication utilization analysis |
| Prior utilization | `number_inpatient`, `number_outpatient`, `number_emergency` | Prior inpatient analysis and potential exploration of other healthcare visits |
| Outcome | `readmitted` | Identify recorded 30-day readmissions |

The script checks that all 15 fields are present before selecting them, explicitly casts numeric columns, and standardizes categorical values. These transformations make the retained fields easier to work with without changing the column count.

I then added three derived fields to make the data more useful for analysis:

- `admission_type`: a descriptive admission label obtained by joining `admission_type_id` to the small reference mapping file using a broadcast left join.
- `readmitted_30`: a binary indicator equal to 1 for the recorded `<30` outcome and 0 otherwise.
- `prior_inpatient_group`: a category distinguishing encounters with prior inpatient visits from those without, with an `Unknown` fallback.

### How the encounter dataset evolved

| Dataset stage | Columns | Encounter records | Change |
|---|---:|---:|---|
| Raw CSV in S3 | 50 | 101,766 | Original source fields |
| DataBrew-cleaned CSV | 48 | 101,766 | Removed two fields with substantial missingness |
| PySpark-selected dataset | 15 | 101,766 | Excluded 33 additional fields |
| Curated encounter-level Parquet | 18 | 101,766 | Added three fields through enrichment |

The purpose was to reduce the number of fields being carried through the analysis, not to reduce the encounter population. All 101,766 encounter records were preserved. The final 18-column encounter table became the foundation for five grouped KPI tables, each containing a grouping field and five calculated measures. All six datasets are stored in Snappy-compressed Parquet:

| Table | What it contains |
|---|---|
| `encounters` | 101,766 validated encounter-level records across 18 columns |
| `specialty_kpis` | Metrics by medical specialty |
| `admission_kpis` | Metrics by admission type |
| `age_kpis` | Metrics by age group |
| `insulin_kpis` | Metrics by insulin status |
| `prior_inpatient_kpis` | Metrics by prior inpatient utilization |

Each KPI table contains encounter counts, distinct patient counts, average length of stay, readmission counts, and readmission rates. Keeping the encounter-level table also makes it possible to investigate new combinations of variables later without rebuilding the entire pipeline.

[PySpark script](python/healthcare_etl.py) · [Successful Glue execution](screenshots/glue_job_success.png)

## Making sure the transformations did not change the population

A successful job status is not enough to tell me whether the output is correct. A join could duplicate records, a filter could accidentally remove them, a coded value could be interpreted incorrectly without causing an execution failure, etc.

I added checks to the PySpark job for required columns, record counts, null and duplicate encounter IDs, valid readmission labels, length of stay (1–14 days), preservation of source IDs, unique lookup keys, and post-join record counts. Unmatched admission mappings are also logged. I then independently reconciled the curated encounter table against the specialty KPI table using Athena SQL.

| Validation check | Observed result |
|---|---:|
| Raw / cleaned / curated encounters | 101,766 each |
| Unique encounter IDs | 101,766 |
| Null encounter IDs / duplicate encounter records | 0 / 0 |
| Invalid lengths of stay / readmission labels | 0 / 0 |
| Unmatched admission mappings | 0 |
| Encounter / readmission reconciliation differences | 0 / 0 |
| Unknown medical specialties | 49,949 (49.08%) |

![CloudWatch validation logs](screenshots/glue_validation_logs.png)

[Validation SQL](sql/01_validation_summary.sql) · [Validation results](results/validation_summary.csv)

## Querying the curated data with Athena

Once the six curated datasets were written to S3, I registered them in the Glue Data Catalog using a crawler. I also created two benchmark external tables and a reusable specialty reporting view through Athena SQL.

This made it possible to explore the data directly in S3 without managing a separate database server. I used SQL to establish overall encounter metrics, compare specialties with the full-cohort readmission rate, examine subgroup patterns, and cross-tabulate age with prior inpatient utilization. For specialty comparisons, I excluded unknown specialties and groups with fewer than 100 encounters.

[Data Catalog](screenshots/glue_data_catalog.png) · [Healthcare analysis SQL](sql/healthcare_analysis.sql)

## Does Parquet actually make a difference?

I wanted to measure the effect of storage format rather than simply assume that Parquet would be more efficient. For this separate benchmark, I selected four fields from the 18-column curated encounter table (`encounter_id`, `age`, `readmitted_30`, and `time_in_hospital`) and wrote the same 101,766 encounter records to one CSV data file and one Snappy-compressed Parquet data file. In Athena engine v3, I ran the same query ten times against each format, with query result reuse disabled.

The query grouped encounters by age and calculated encounter counts and 30-day readmission rates. I recorded both runtime and data scanned for every execution, including the slower runs.

| Metric | CSV | Parquet | Reduction |
|---|---:|---:|---:|
| Data scanned per query (approx. KB) | 2,110 | 64.36 | 96.95% |
| Median runtime (ms) | 537 | 462 | 13.97% |
| Mean runtime (ms) | 575.4 | 525.3 | 8.71% |
| Runtime range (ms) | 441–840 | 425–896 | — |
| Executions | 10 | 10 | — |

The most interesting result was the difference between scan volume and execution time. Parquet reduced data scanned by approximately 97%, but median runtime fell by only about 14%. Column pruning, encoding, and compression can reduce the amount of data read; query execution still has overhead, especially on a small dataset.

I also ran a final discrepancy query using a full outer join to compare encounter and readmission counts for each age group. It returned zero rows, confirming that the tested aggregates matched across both formats.

These measurements are specific to this small, sequential benchmark. Scan amounts were converted from Athena's rounded display values to approximate decimal KB, and the reduction should not be interpreted as an equivalent reduction in AWS charges.

[Benchmark SQL](sql/performance_benchmark.sql) · [All 20 execution measurements](results/performance_comparison.csv)

## Bringing the analysis into Tableau

The final dashboard combines five headline KPIs with seven charts covering utilization, specialty comparisons, and readmission patterns. I exported 53 aggregate rows from Athena and used a separate grouping filter for each Tableau worksheet to avoid double-counting overlapping groups.

Distinct patient counts are not additive across subgroups, and subgroup averages should not be combined without appropriate weights. Those distinctions matter when the visualization is built on already aggregated data.

![Healthcare Operations and Readmission Analytics dashboard](screenshots/tableau_dashboard.png)

[Dashboard input](results/dashboard_metrics.csv) · [Athena export query](sql/dashboard_export.sql)

## What the healthcare analysis revealed

**Prior inpatient utilization was a notable readmission signal.** Encounters involving patients with prior inpatient visits had a 16.55% recorded 30-day readmission rate, compared with 8.44% among those without prior visits. That is an 8.11 percentage-point difference, or approximately 1.96 times the rate.

**Emergency admissions accounted for over half of all encounters.** There were 53,990 emergency admissions, representing 53.05% of the dataset. This illustrates why admission type is a useful dimension when examining hospital utilization.

**Length of stay and readmission rates tell different parts of the story.** Physical Medicine and Rehabilitation had an average stay of 8.87 days across 391 encounters. Hematology/Oncology had a 19.32% readmission rate across 207 encounters, compared with 11.16% overall. Neither measure alone establishes the quality or efficiency of a specialty.

**Age and insulin status also showed variation.** The 20–29 age group had a 14.24% readmission rate. Encounters with decreased or increased insulin dosage had rates of 13.90% and 12.99%, respectively, compared with 10.04% for encounters without insulin. These patterns suggest questions for further research, not causal explanations.

[Specialty analysis](results/specialty_analysis.csv) · [Readmission analysis](results/readmission_analysis.csv)

## What went wrong, and what I learned from it

The first Glue run failed because the script expected Parquet input while DataBrew had actually produced CSV files. I corrected the input reader to handle CSV files recursively, including headers, and restricted it to matching CSV files. This reinforced the importance of checking the actual output of one stage before configuring the next.

A subsequent run failed when the admission mapping could not be parsed as expected. The solution was to read the entire reference file using `wholetext=True` directly in Spark's text reader. The next run completed successfully in 2 minutes and 4 seconds using two G.1X workers, with no unmatched admission mappings and all 101,766 encounters preserved.

Both issues were useful reminders that debugging a data pipeline involves more than getting the code to run. The format, schema, and completeness of inputs have to be checked at each boundary. The saved PySpark script is a local refactor of the implemented logic; byte-for-byte identity with the deployed job has not been independently verified.

[Glue run history](screenshots/glue_job_success.png) · [Job configuration](screenshots/glue_etl_job_01.png) · [Additional configuration](screenshots/glue_etl_job_02.png)

## Three code samples to start with

| File | Why it matters |
|---|---|
| [healthcare_etl.py](python/healthcare_etl.py) | Parameterized cloud ETL, type handling, reference data enrichment, fail-fast checks, and Parquet output |
| [01_validation_summary.sql](sql/01_validation_summary.sql) | Independent SQL quality checks and reconciliation using CTEs |
| [performance_benchmark.sql](sql/performance_benchmark.sql) | Matched storage-format queries, external table definitions, and result equivalence |

The [healthcare analysis script](sql/healthcare_analysis.sql) also includes window functions, CTEs, `UNION ALL`, subgroup analysis, and a reusable SQL view.

## Reproducing the project

The repository includes the PySpark script (`python/`), nine Athena SQL scripts (`sql/`), five results CSVs (`results/`), implementation and dashboard images (`screenshots/`), and supporting technical documents (`documentation/`).

1. Download the dataset from UCI. Upload `diabetic_data.csv` to `raw/encounters/` and `IDS_mapping.csv` to `reference/` in your own private S3 bucket. Configure IAM access for DataBrew and Glue with writes limited to the relevant output prefixes.
2. Create a DataBrew dataset, run a full profile, and publish the three cleaning transformations described above. Run the recipe job with CSV output to `cleaned/encounters/`. Keep only one cleaning run under that prefix; the script reads CSVs recursively.
3. Create a Glue Spark job using `python/healthcare_etl.py`, Glue 5.0, two G.1X workers, a 20-minute timeout, and zero retries. Set `--BUCKET` to your bucket and `--USE_DATABREW` to `true`. Glue supplies `--JOB_NAME`. Run the job and inspect CloudWatch logs.
4. Create `healthcare_analytics_db` and run a crawler targeting each of the six curated output directories. Configure Athena engine v3 and a private S3 results location.
5. Run the SQL statements individually for validation and healthcare analysis. For benchmarking, replace the S3 locations in the external table definitions with your own bucket, reconcile counts, disable result reuse, and record ten executions per format. Run the final age-level discrepancy check; the expected result is zero rows.
6. Run `dashboard_export.sql`, download the aggregate CSV, and use it in Tableau with the appropriate `group_type` worksheet filters.

For more detail, see the [methodology](documentation/methodology.md) and [data dictionary](documentation/data_dictionary.md). AWS resources may incur charges; stop unused sessions and remove resources only after saving the relevant evidence. Raw encounter files are not redistributed here.

## Limitations and where I would take this next

The source is historical and limited to selected diabetes-related encounters. It is not a Medicare/Medicaid claims dataset or a nationally representative sample. The recorded `<30` label is an encounter-level outcome, not a CMS risk-standardized measure. The results do not adjust for disease severity, discharge status, repeated patients, or other confounding factors.

Nearly half the source encounters have unknown specialties. The specialty analysis covers 28 eligible groups and 50,892 encounters (50.01% of the full dataset), while the overall comparison uses all encounters. Small subgroup estimates need to be interpreted cautiously.

On the engineering side, the next step would be to isolate individual cleaning runs, separate fallback storage from DataBrew outputs, enforce mapping thresholds, version curated outputs, and add automated tests and orchestration. I would also repeat the benchmark with a larger dataset, interleaved runs, and exact byte statistics. These are proposed improvements, not features already implemented. The static dashboard and aggregate CSV are included; a portable Tableau workbook or published dashboard can be added later.

## Project inspiration and acknowledgments

This project was adapted from Ria Singh's [End-to-End AWS Healthcare ETL Project Breakdown](https://medium.com/@singhria.0829/end-to-end-aws-healthcare-etl-project-breakdown-66582b2f197b) (February 9, 2026) and [companion repository](https://github.com/ria08/Healthcare-Operations-Analytics-on-AWS-End-to-End-ETL-Pipeline-). I used the layered architecture and hospital KPI use case as a starting point, then extended the workflow with a retained encounter-level table, consolidated transformations, in-pipeline validation and reconciliation exports, prior inpatient utilization analysis, a measured CSV-versus-Parquet experiment, and Tableau reporting. AI assistance was used for coding and troubleshooting; the cloud execution and measured results are documented in this repository.

Dataset: Clore, J., Cios, K., DeShazo, J., & Strack, B. (2014). *Diabetes 130-US Hospitals for Years 1999–2008* [Dataset]. UCI Machine Learning Repository. [DOI: 10.24432/C5230J](https://doi.org/10.24432/C5230J). CC BY 4.0. The original tutorial and its code remain subject to their respective rights.
