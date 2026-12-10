SELECT
    encounter_id,
    COUNT(*) AS occurrence_count
FROM encounters
GROUP BY encounter_id
HAVING COUNT(*) > 1;