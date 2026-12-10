import sys
import csv
import io

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET", "USE_DATABREW"])

sc = SparkContext()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

spark.conf.set("spark.sql.ansi.enabled", "false")

bucket = args["BUCKET"]
base = f"s3://{bucket}"
use_databrew = args["USE_DATABREW"].lower() == "true"

raw_path = f"{base}/raw/encounters/"
cleaned_path = f"{base}/cleaned/encounters/"
curated_path = f"{base}/curated/"

raw = spark.read.option("header", True).csv(raw_path)
raw_count = raw.count()
print(f"Raw encounter count: {raw_count}")

# DataBrew writes CSV files in run-specific subfolders.
if use_databrew:
    source = (
        spark.read
        .option("recursiveFileLookup", True)
        .option("pathGlobFilter", "*.csv")
        .option("header", True)
        .csv(cleaned_path)
    )
else:
    source = raw.drop("weight", "payer_code")

required_columns = [
    "encounter_id", "patient_nbr", "race", "gender", "age",
    "medical_specialty", "admission_type_id", "discharge_disposition_id",
    "time_in_hospital", "num_medications", "number_inpatient",
    "number_outpatient", "number_emergency", "insulin", "readmitted",
]

missing_columns = [column for column in required_columns if column not in source.columns]
if missing_columns:
    raise ValueError(f"Missing required columns: {missing_columns}")

df = source.select(*required_columns)

long_columns = ["encounter_id", "patient_nbr"]
integer_columns = [
    "admission_type_id", "discharge_disposition_id", "time_in_hospital",
    "num_medications", "number_inpatient", "number_outpatient", "number_emergency",
]

for column in long_columns:
    df = df.withColumn(column, F.col(column).cast("long"))

for column in integer_columns:
    df = df.withColumn(column, F.col(column).cast("int"))

# The source uses '?' for missing categorical values.
categorical_columns = ["race", "gender", "age", "medical_specialty", "insulin"]

for column in categorical_columns:
    value = F.trim(F.col(column).cast("string"))
    df = df.withColumn(
        column,
        F.when(value.isNull() | value.isin("", "?"), F.lit("Unknown"))
        .otherwise(value),
    )

df = df.withColumn("readmitted", F.upper(F.trim(F.col("readmitted").cast("string"))))

# Validate record counts, identifiers, outcomes, and length of stay before writing.
df = df.cache()
clean_count = df.count()
unique_encounters = df.select("encounter_id").distinct().count()
null_encounters = df.filter(F.col("encounter_id").isNull()).count()

invalid_readmissions = df.filter(
    F.col("readmitted").isNull() | ~F.col("readmitted").isin("<30", ">30", "NO")
).count()

invalid_los = df.filter(
    F.col("time_in_hospital").isNull()
    | (F.col("time_in_hospital") < 1)
    | (F.col("time_in_hospital") > 14)
).count()

print(f"Cleaned rows: {clean_count}")
print(f"Unique encounters: {unique_encounters}")
print(f"Null encounter IDs: {null_encounters}")
print(f"Invalid outcomes: {invalid_readmissions}")
print(f"Invalid lengths of stay: {invalid_los}")

if clean_count != raw_count:
    raise ValueError("Source and cleaned counts differ")
if null_encounters > 0:
    raise ValueError("Null encounter identifiers found")
if clean_count != unique_encounters:
    raise ValueError("Duplicate encounter IDs detected")
if invalid_readmissions > 0:
    raise ValueError("Unexpected readmission values")
if invalid_los > 0:
    raise ValueError("Unexpected length-of-stay values")

raw_ids = raw.select(F.col("encounter_id").cast("long"))
missing_ids = raw_ids.join(df.select("encounter_id"), "encounter_id", "left_anti").count()
if missing_ids > 0:
    raise ValueError("Some source encounter IDs were lost")

# Fallback overwrites the cleaned prefix with Parquet; do not mix formats.
if not use_databrew:
    df.write.mode("overwrite").parquet(cleaned_path)

# IDS_mapping.csv contains multiple lookup sections; only admission types are needed.
mapping_text = (
    spark.read.text(f"{base}/reference/IDS_mapping.csv", wholetext=True)
    .first()["value"]
)

mapping_rows = []
in_admission_section = False

for row in csv.reader(io.StringIO(mapping_text)):
    if not row or not row[0].strip():
        if in_admission_section and mapping_rows:
            break
        continue

    first = row[0].strip().lstrip("\ufeff")
    if first == "admission_type_id":
        in_admission_section = True
        continue

    if in_admission_section:
        if not first.isdigit():
            break

        description = row[1].strip() if len(row) > 1 else ""
        if description.upper() in ("", "NULL", "?"):
            description = "Unknown"
        mapping_rows.append((int(first), description))

if not mapping_rows:
    raise ValueError("Admission mapping was not found")

mapping = spark.createDataFrame(mapping_rows, "admission_type_id int, admission_type string")
if mapping.count() != mapping.select("admission_type_id").distinct().count():
    raise ValueError("Duplicate admission mapping keys")

# The small lookup is broadcast; the left join preserves encounter records.
enriched = df.join(F.broadcast(mapping), on="admission_type_id", how="left")
unmatched_admission_codes = enriched.filter(F.col("admission_type").isNull()).count()
print("Unmatched admission mappings:", unmatched_admission_codes)

enriched = enriched.fillna({"admission_type": "Unknown"})
enriched = enriched.withColumn(
    "readmitted_30", F.when(F.col("readmitted") == "<30", 1).otherwise(0)
)
enriched = enriched.withColumn(
    "prior_inpatient_group",
    F.when(F.col("number_inpatient") == 0, "No prior inpatient visits")
    .when(F.col("number_inpatient") > 0, "Prior inpatient visits")
    .otherwise("Unknown"),
)

enriched = enriched.cache()
curated_count = enriched.count()
if curated_count != raw_count:
    raise ValueError("Enrichment changed the encounter count")
print(f"Curated encounter count: {curated_count}")


def calculate_kpis(dataframe, group_column):
    return dataframe.groupBy(group_column).agg(
        F.count("*").alias("total_encounters"),
        F.countDistinct("patient_nbr").alias("unique_patients"),
        F.round(F.avg("time_in_hospital"), 2).alias("avg_length_of_stay"),
        F.sum("readmitted_30").alias("readmissions_30"),
        F.round(100 * F.avg("readmitted_30"), 2).alias("readmission_rate_pct"),
    )


specialty_kpis = calculate_kpis(enriched, "medical_specialty")
admission_kpis = calculate_kpis(enriched, "admission_type")
age_kpis = calculate_kpis(enriched, "age")
insulin_kpis = calculate_kpis(enriched, "insulin")
prior_inpatient_kpis = calculate_kpis(enriched, "prior_inpatient_group")

outputs = {
    "encounters": enriched,
    "specialty_kpis": specialty_kpis,
    "admission_kpis": admission_kpis,
    "age_kpis": age_kpis,
    "insulin_kpis": insulin_kpis,
    "prior_inpatient_kpis": prior_inpatient_kpis,
}

for name, dataframe in outputs.items():
    (
        dataframe.write.mode("overwrite")
        .option("compression", "snappy")
        .parquet(f"{curated_path}{name}/")
    )
    print(f"Successfully wrote {name}")

# Keep the same records, columns, and file count for the storage-format benchmark.
benchmark = enriched.select("encounter_id", "age", "readmitted_30", "time_in_hospital")

(
    benchmark.coalesce(1).write.mode("overwrite")
    .option("header", True)
    .csv(f"{base}/benchmark/csv_encounters/")
)
(
    benchmark.coalesce(1).write.mode("overwrite")
    .option("compression", "snappy")
    .parquet(f"{base}/benchmark/parquet_encounters/")
)

print("Healthcare ETL completed successfully")
df.unpersist()
enriched.unpersist()
job.commit()