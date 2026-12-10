-- Register CSV benchmark table

CREATE EXTERNAL TABLE IF NOT EXISTS benchmark_csv (
    encounter_id BIGINT,
    age STRING,
    readmitted_30 INT,
    time_in_hospital INT
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION 's3://nyle-healthcare-analytics-2026/benchmark/csv_encounters/'
TBLPROPERTIES ('skip.header.line.count' = '1');


-- Register Parquet benchmark table

CREATE EXTERNAL TABLE IF NOT EXISTS benchmark_parquet (
    encounter_id BIGINT,
    age STRING,
    readmitted_30 INT,
    time_in_hospital INT
)
STORED AS PARQUET
LOCATION 's3://nyle-healthcare-analytics-2026/benchmark/parquet_encounters/';


-- Reconcile benchmark datasets

SELECT
    'CSV' AS storage_format,
    COUNT(*) AS records,
    SUM(readmitted_30) AS readmissions_30
FROM benchmark_csv

UNION ALL

SELECT
    'Parquet',
    COUNT(*),
    SUM(readmitted_30)
FROM benchmark_parquet;


-- CSV benchmark (query result reuse disabled)

SELECT
    age,
    COUNT(*) AS total_encounters,
    ROUND(100.0 * AVG(readmitted_30), 2) AS readmission_rate_pct
FROM benchmark_csv
GROUP BY age
ORDER BY age;


-- Parquet benchmark (query result reuse disabled)

SELECT
    age,
    COUNT(*) AS total_encounters,
    ROUND(100.0 * AVG(readmitted_30), 2) AS readmission_rate_pct
FROM benchmark_parquet
GROUP BY age
ORDER BY age;


-- Validate equivalent benchmark results

WITH csv_results AS (
    SELECT
        age,
        COUNT(*) AS total_encounters,
        SUM(readmitted_30) AS readmissions_30
    FROM benchmark_csv
    GROUP BY age
),
parquet_results AS (
    SELECT
        age,
        COUNT(*) AS total_encounters,
        SUM(readmitted_30) AS readmissions_30
    FROM benchmark_parquet
    GROUP BY age
)

SELECT
    COALESCE(c.age, p.age) AS age,
    c.total_encounters AS csv_encounters,
    p.total_encounters AS parquet_encounters,
    c.readmissions_30 AS csv_readmissions,
    p.readmissions_30 AS parquet_readmissions
FROM csv_results AS c
FULL OUTER JOIN parquet_results AS p
    ON c.age = p.age
WHERE c.total_encounters IS DISTINCT FROM p.total_encounters
    OR c.readmissions_30 IS DISTINCT FROM p.readmissions_30;