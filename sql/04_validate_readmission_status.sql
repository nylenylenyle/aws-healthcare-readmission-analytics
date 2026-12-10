SELECT
    readmitted,
    COUNT(*) AS encounter_count,
    SUM(readmitted_30) AS readmissions_30
FROM encounters
GROUP BY readmitted
ORDER BY encounter_count DESC;