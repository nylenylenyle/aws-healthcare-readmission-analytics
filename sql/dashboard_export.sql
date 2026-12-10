SELECT
    'Overall' AS group_type,
    'All encounters' AS group_name,
    COUNT(*) AS total_encounters,
    COUNT(DISTINCT patient_nbr) AS unique_patients,
    SUM(readmitted_30) AS readmissions_30,
    AVG(time_in_hospital) AS avg_length_of_stay
FROM encounters

UNION ALL

SELECT
    'Specialty',
    medical_specialty,
    total_encounters,
    NULL,
    readmissions_30,
    avg_length_of_stay
FROM specialty_kpis
WHERE medical_specialty <> 'Unknown'
    AND total_encounters >= 100

UNION ALL

SELECT
    'Admission',
    admission_type,
    total_encounters,
    NULL,
    readmissions_30,
    avg_length_of_stay
FROM admission_kpis

UNION ALL

SELECT
    'Age',
    age,
    total_encounters,
    NULL,
    readmissions_30,
    avg_length_of_stay
FROM age_kpis

UNION ALL

SELECT
    'Insulin',
    insulin,
    total_encounters,
    NULL,
    readmissions_30,
    avg_length_of_stay
FROM insulin_kpis

UNION ALL

SELECT
    'Prior inpatient',
    prior_inpatient_group,
    total_encounters,
    NULL,
    readmissions_30,
    avg_length_of_stay
FROM prior_inpatient_kpis;