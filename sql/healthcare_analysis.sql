-- Baseline encounter metrics

SELECT
    COUNT(*) AS total_encounters,
    COUNT(DISTINCT patient_nbr) AS unique_patients,
    SUM(readmitted_30) AS readmissions_30,
    ROUND(100.0 * AVG(readmitted_30), 2) AS readmission_rate_pct,
    ROUND(AVG(time_in_hospital), 2) AS avg_length_of_stay
FROM encounters;


-- Specialty analysis

WITH baseline AS (
    SELECT AVG(readmitted_30) AS baseline_rate
    FROM encounters
)

SELECT
    s.medical_specialty,
    s.total_encounters,
    s.unique_patients,
    s.avg_length_of_stay,
    s.readmissions_30,
    s.readmission_rate_pct,
    ROUND(b.baseline_rate * 100, 2) AS baseline_rate_pct,
    ROUND(
        100.0 * CAST(s.readmissions_30 AS DOUBLE) / s.total_encounters
        - b.baseline_rate * 100, 2
    ) AS difference_percentage_points
FROM specialty_kpis AS s
CROSS JOIN baseline AS b
WHERE s.medical_specialty <> 'Unknown'
    AND s.total_encounters >= 100
ORDER BY s.readmission_rate_pct DESC;


-- Admission type distribution

SELECT
    admission_type,
    total_encounters,
    ROUND(
        100.0 * CAST(total_encounters AS DOUBLE)
        / SUM(total_encounters) OVER (), 2
    ) AS percentage_of_encounters
FROM admission_kpis
ORDER BY total_encounters DESC;


-- Readmission analysis

SELECT
    'Age' AS group_type,
    age AS group_name,
    total_encounters,
    readmissions_30,
    readmission_rate_pct
FROM age_kpis

UNION ALL

SELECT
    'Insulin',
    insulin,
    total_encounters,
    readmissions_30,
    readmission_rate_pct
FROM insulin_kpis

UNION ALL

SELECT
    'Prior inpatient',
    prior_inpatient_group,
    total_encounters,
    readmissions_30,
    readmission_rate_pct
FROM prior_inpatient_kpis

ORDER BY group_type, readmission_rate_pct DESC;


-- Readmission by age and prior inpatient utilization

SELECT
    age,
    prior_inpatient_group,
    COUNT(*) AS total_encounters,
    SUM(readmitted_30) AS readmissions_30,
    ROUND(100.0 * AVG(readmitted_30), 2) AS readmission_rate_pct
FROM encounters
GROUP BY age, prior_inpatient_group
HAVING COUNT(*) >= 100
ORDER BY readmission_rate_pct DESC;


-- Specialty reporting view

CREATE OR REPLACE VIEW vw_specialty_analysis AS
SELECT
    medical_specialty,
    total_encounters,
    avg_length_of_stay,
    readmissions_30,
    readmission_rate_pct
FROM specialty_kpis
WHERE medical_specialty <> 'Unknown'
    AND total_encounters >= 100;


SELECT *
FROM vw_specialty_analysis
ORDER BY readmission_rate_pct DESC;