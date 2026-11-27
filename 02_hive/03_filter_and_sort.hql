-- ===========================================================================
-- 3. DATA FILTERING AND SORTING
-- ===========================================================================
USE banking_data;

-- Q1. Retrieve all records of clients who are married AND have a personal loan
--     (first: how many are there?)
SELECT COUNT(*) AS married_with_personal_loan
FROM client_info
WHERE marital = 'married'
  AND loan    = 'yes';

SELECT *
FROM client_info
WHERE marital = 'married'
  AND loan    = 'yes';

-- Q2. Top 10 clients with the highest balance: job, marital status, balance.
--     ORDER BY in Hive forces ONE reducer (a total order needs everything in
--     one place), fine here; on big data prefer SORT BY or a LIMIT like this.
SELECT job, marital, balance
FROM client_info
ORDER BY balance DESC
LIMIT 10;
