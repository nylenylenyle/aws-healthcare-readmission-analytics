# Methodology and reproducibility

## Source and grain

UCI Diabetes 130-US Hospitals, 1999–2008 (CC BY 4.0; see README for citation). The source has 101,766 rows, 50 columns, and 71,518 distinct patient IDs. Each row is an encounter; a patient may recur. The pipeline retains all rows and does not apply a clinical eligibility or risk adjustment model.

## Storage and processing

Region: us-east-2. S3 prefixes: raw/encounters/, reference/, cleaned/encounters/, curated/, benchmark/, profiles/, scripts/, temporary/, athena-results/. DataBrew full profile reported 0 null cells because '?' is a literal missing-value marker. Recipe 1.0 deletes weight and payer_code and replaces '?' with Unknown in medical_specialty. DataBrew emits CSV, not Parquet.

Glue job healthcare-curated-etl uses Glue 5.0, Python 3, Spark 3.5, two G.1X workers, 20-minute timeout, no retries, auto-scaling off, bookmarks disabled. Use --BUCKET and --USE_DATABREW=true. Service roles grant S3 access and logging permissions. The current recursive CSV reader assumes a single cleaning run under the cleaned prefix. Do not use the fallback on this prefix without isolating it: it overwrites cleaned files as Parquet.

The script selects 15 source fields, casts numeric fields, normalizes categories, reads the admission lookup as a complete text file, and uses a broadcast left join. It produces three derived fields and five grouped KPI tables, retaining the enriched encounter table. It writes Snappy Parquet with overwrite mode and two benchmark datasets with four matched columns and one data file per format. The crawler registers the six curated datasets; benchmark external tables and the view are defined with Athena DDL.

## Data quality checks

Fail-fast checks: required columns, raw/cleaned count match, null and duplicate encounter IDs, readmission classification, length-of-stay validity (1–14 days), source ID preservation, unique lookup keys, post-enrichment count match. Unmatched admission mappings are logged, not a failure condition. Athena summary independently checks count and outcome reconciliation against specialty KPIs. The captured successful run reports 101,766 raw, cleaned, and curated encounters; zero invalid outcomes/LOS, null IDs, and unmatched admission mappings. See results/validation_summary.csv and screenshots/glue_validation_logs.png.

## Development iterations

The initial Glue job expected Parquet input but the DataBrew output was CSV; the reader was corrected to recursive CSV input with headers and a file glob. A later lookup parse failure was resolved by reading IDS_mapping.csv with wholetext=True directly in Spark's text reader. The succeeding job ran for 2m 4s on two G.1X workers. The saved script is a local refactor of the implemented logic; exact byte-for-byte identity with the deployed job was not independently verified.

## Analysis

Readmission rate = 100 × sum(readmitted_30) / count(encounters). The label is 1 for '<30' and 0 for '>30' or 'NO'. LOS is arithmetic mean of encounter stays. Unique patients are distinct within a group, not additive. Specialty charts restrict to non-Unknown groups with at least 100 encounters; 28 groups, 50,892 encounters, 5,479 readmissions. Overall baseline uses the full cohort. Prior inpatient group uses number_inpatient > 0 versus = 0, with Unknown fallback. Age and prior utilization cross-tab applies a minimum of 100 records. Group types overlap; do not sum across group types. Dashboard export includes only an overall distinct-patient count, not subgroup counts. Tableau's unweighted AVG of subgroup averages is valid only for a single subgroup/overall row, not multiple groups.

## Benchmark design

Same four columns and records, one output data file per format, Snappy Parquet vs uncompressed CSV. Athena v3; identical group-by-age SQL; reuse disabled; 10 runs per format. Observations taken from console runtime and data scanned, not queue time. CSV mean/median 575.4/537 ms, Parquet 525.3/462 ms. Approximate scan KB 2110 and 64.36. Percent reduction = 100 × (1 − Parquet / CSV). Rounded display data converted using decimal units. Sequential runs and small dataset limit timing generalization; data scanned is not actual billed cost. The final age-level reconciliation query is included but no saved execution output is available. Run before asserting full aggregate equivalence.

## Limits and future work

Descriptive analysis, not risk-adjusted, causal, or a claims measure. Historical selected diabetes encounters; missing specialty 49.08%; repeated patient observations; no adjustment for severity or competing outcomes. Not scheduled, not production-hardened. Potential future work: run-specific paths, non-overwriting outputs, null/cast and mapping thresholds, automated tests and orchestration, larger interleaved benchmarks, exact bytes and costs. No additional cloud jobs are required to publish current evidence.
