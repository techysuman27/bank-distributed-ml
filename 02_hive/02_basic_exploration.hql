-- ===========================================================================
-- 2. BASIC DATA EXPLORATION
-- ===========================================================================
USE banking_data;

-- Q1. Count the total number of clients in the dataset
SELECT COUNT(*) AS total_clients
FROM client_info;

-- Q2. Display the first 10 rows of the dataset
SELECT *
FROM client_info
LIMIT 10;
