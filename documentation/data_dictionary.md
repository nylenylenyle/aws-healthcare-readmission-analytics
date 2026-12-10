# Data dictionary

Types reflect the saved PySpark script (verify against the live Glue catalog if modified). Source definitions: UCI dataset and original study linked in README.

## Curated encounters

| Field | Type | Definition |
|---|---|---|
| `encounter_id` | BIGINT | Unique encounter ID |
| `patient_nbr` | BIGINT | Patient ID, may recur |
| `race` | STRING | Recorded race; missing placeholders normalized |
| `gender` | STRING | Recorded gender |
| `age` | STRING | Ten-year age interval |
| `medical_specialty` | STRING | Admitting physician specialty; unknown normalized |
| `admission_type_id` | INT | Source admission code |
| `discharge_disposition_id` | INT | Source discharge code |
| `time_in_hospital` | INT | Stay in days (1–14) |
| `num_medications` | INT | Number of distinct generic medications administered |
| `number_inpatient` | INT | Inpatient visits in preceding year |
| `number_outpatient` | INT | Outpatient visits in preceding year |
| `number_emergency` | INT | Emergency visits in preceding year |
| `insulin` | STRING | Recorded insulin treatment status: No, Steady, Up, Down |
| `readmitted` | STRING | Source outcome: <30, >30, NO |
| `admission_type` | STRING | Decoded admission category, Unknown fallback |
| `readmitted_30` | INT | 1 if source label <30, otherwise 0 |
| `prior_inpatient_group` | STRING | Prior inpatient visits (>0), No prior inpatient visits (=0), Unknown otherwise |

## KPI tables

| Table | Grouping field |
|---|---|
| specialty_kpis | medical_specialty |
| admission_kpis | admission_type |
| age_kpis | age |
| insulin_kpis | insulin |
| prior_inpatient_kpis | prior_inpatient_group |

Each KPI table has one row per category and these five measures: total_encounters (count of rows), unique_patients (distinct patient_nbr), avg_length_of_stay (mean days, rounded to 2 decimals), readmissions_30 (sum of readmitted_30), readmission_rate_pct (100 × mean readmitted_30, rounded to 2 decimals). Count types are BIGINT; mean/rate are DOUBLE in the Spark output. The benchmark projection contains encounter_id, age, readmitted_30, time_in_hospital.

## Reporting outputs

| File | Grain and fields |
|---|---|
| dashboard_metrics.csv | 53 rows; group_type, group_name, total_encounters, unique_patients (overall only), readmissions_30, avg_length_of_stay |
| specialty_analysis.csv | 28 eligible specialty rows; specialty, counts, mean LOS, rate, full-cohort baseline and difference in percentage points |
| readmission_analysis.csv | 16 rows; group_type, group_name, total_encounters, readmissions_30, readmission_rate_pct |
| validation_summary.csv | Single row, 14 metrics; counts, invalid/null/duplicate checks, missing specialty, reconciliation differences |
| performance_comparison.csv | 20 runs; storage_format, run, queue_time_ms, runtime_ms, data_scanned_kb_approx |

Never sum the overlapping reporting group types or distinct-patient counts across groups. Baseline rate uses the full cohort; difference_percentage_points = subgroup percent minus full-cohort percent.
