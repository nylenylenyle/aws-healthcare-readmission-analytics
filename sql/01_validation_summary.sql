WITH encounter_checks AS (
    SELECT
        COUNT(*) AS total_encounters,
        COUNT(DISTINCT encounter_id) AS unique_encounters,
        COUNT(DISTINCT patient_nbr) AS unique_patients,
        COUNT_IF(encounter_id IS NULL) AS null_encounter_ids,
        COUNT_IF(time_in_hospital IS NULL
            OR time_in_hospital NOT BETWEEN 1 AND 14) AS invalid_los,
        COUNT_IF(readmitted IS NULL
            OR readmitted NOT IN ('<30', '>30', 'NO')) AS invalid_readmissions,
        COUNT_IF(medical_specialty IN ('Unknown', '?')
            OR medical_specialty IS NULL) AS unknown_specialty,
        SUM(readmitted_30) AS readmissions_30
    FROM encounters
),

specialty_checks AS (
    SELECT
        SUM(total_encounters) AS specialty_encounters,
        SUM(readmissions_30) AS specialty_readmissions
    FROM specialty_kpis
)

SELECT
    e.total_encounters,
    e.unique_encounters,
    e.unique_patients,
    e.null_encounter_ids,
    e.total_encounters - e.null_encounter_ids
        - e.unique_encounters AS duplicate_encounter_records,
    e.invalid_los,
    e.invalid_readmissions,
    e.unknown_specialty,
    ROUND(100.0 * e.unknown_specialty / e.total_encounters, 2)
        AS unknown_specialty_pct,
    e.readmissions_30,
    s.specialty_encounters,
    s.specialty_readmissions,
    e.total_encounters - s.specialty_encounters
        AS encounter_count_difference,
    e.readmissions_30 - s.specialty_readmissions
        AS readmission_count_difference
FROM encounter_checks AS e
CROSS JOIN specialty_checks AS s;