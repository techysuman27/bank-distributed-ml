-- ===========================================================================
-- 4. DATA AGGREGATION AND GROUPING
-- ===========================================================================
-- A GROUP BY in Hive compiles to exactly the MapReduce pattern from Phase 1:
--   map    -> emit (group key, value)
--   reduce -> aggregate per key
USE banking_data;

-- Q1. Average age of clients for each job category
SELECT job,
       COUNT(*)           AS clients,
       ROUND(AVG(age), 1) AS avg_age
FROM client_info
GROUP BY job
ORDER BY avg_age DESC;

-- Q2. Total number of clients for each education level who have defaulted on credit
SELECT education,
       COUNT(*) AS defaulted_clients
FROM client_info
WHERE credit_default = 'yes'
GROUP BY education
ORDER BY defaulted_clients DESC;
