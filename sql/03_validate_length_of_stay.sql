SELECT
    MIN(time_in_hospital) AS minimum_stay,
    MAX(time_in_hospital) AS maximum_stay,
    ROUND(AVG(time_in_hospital), 2) AS average_stay,
    COUNT_IF(
        time_in_hospital IS NULL
        OR time_in_hospital NOT BETWEEN 1 AND 14
    ) AS invalid_records
FROM encounters;