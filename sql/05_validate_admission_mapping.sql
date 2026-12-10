SELECT
    admission_type_id,
    admission_type,
    COUNT(*) AS encounter_count
FROM encounters
GROUP BY admission_type_id, admission_type
ORDER BY admission_type_id;