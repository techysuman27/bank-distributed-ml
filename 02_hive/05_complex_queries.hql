-- ===========================================================================
-- 5. COMPLEX QUERIES FOR INSIGHTS
-- ===========================================================================
-- Pattern used throughout: a "rate" is just the AVERAGE of a 0/1 flag.
--   AVG(IF(y = 'yes', 1, 0))  ==  (number of yes) / (number of rows)
USE banking_data;

-- Q1. Top 5 job categories with the highest average balance, and the
--     percentage of clients in each who subscribed to a term deposit
SELECT job,
       COUNT(*)                                   AS clients,
       ROUND(AVG(balance), 2)                     AS avg_balance,
       SUM(IF(y = 'yes', 1, 0))                   AS subscribed,
       ROUND(100 * AVG(IF(y = 'yes', 1, 0)), 2)   AS subscribed_pct
FROM client_info
GROUP BY job
ORDER BY avg_balance DESC
LIMIT 5;

-- Q2. Month with the highest number of contacts, and the campaign success
--     rate in that month
SELECT month,
       COUNT(*)                                   AS contacts,
       SUM(IF(y = 'yes', 1, 0))                   AS subscribed,
       ROUND(100 * AVG(IF(y = 'yes', 1, 0)), 2)   AS success_rate_pct
FROM client_info
GROUP BY month
ORDER BY contacts DESC
LIMIT 1;
