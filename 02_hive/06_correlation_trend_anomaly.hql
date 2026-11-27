-- ===========================================================================
-- 6. CORRELATION, TREND AND ANOMALY ANALYSIS
-- ===========================================================================
USE banking_data;

-- ---------------------------------------------------------------------------
-- CORRELATION ANALYSIS
-- Q1. Correlation between age and balance (Pearson's r, built into Hive)
--     r = +1 perfect positive, 0 no linear relationship, -1 perfect negative
-- ---------------------------------------------------------------------------
SELECT ROUND(CORR(age, balance), 4) AS corr_age_balance
FROM client_info;

-- ---------------------------------------------------------------------------
-- TREND ANALYSIS
-- Q2. "Year-over-year trend in the number of clients contacted"
--
--  IMPORTANT DATA LIMITATION: bank.csv has NO year column (only day and
--  month). Per the dataset's source (UCI Bank Marketing), calls span
--  May 2008 to Nov 2010, but bank.csv is a random 10% sample with the row
--  order shuffled, so the year cannot be recovered. A true year-over-year
--  trend is therefore impossible with this data. The closest honest
--  alternative is the MONTH-OVER-MONTH (seasonal) trend below, in
--  calendar order, with the change versus the previous month (LAG window).
-- ---------------------------------------------------------------------------
WITH monthly AS (
    SELECT month,
           CASE month WHEN 'jan' THEN 1  WHEN 'feb' THEN 2  WHEN 'mar' THEN 3
                      WHEN 'apr' THEN 4  WHEN 'may' THEN 5  WHEN 'jun' THEN 6
                      WHEN 'jul' THEN 7  WHEN 'aug' THEN 8  WHEN 'sep' THEN 9
                      WHEN 'oct' THEN 10 WHEN 'nov' THEN 11 WHEN 'dec' THEN 12
           END                                      AS month_num,
           COUNT(*)                                 AS contacts,
           ROUND(100 * AVG(IF(y = 'yes', 1, 0)), 2) AS success_rate_pct
    FROM client_info
    GROUP BY month
)
SELECT month_num,
       month,
       contacts,
       contacts - LAG(contacts) OVER (ORDER BY month_num)  AS change_vs_prev_month,
       ROUND(100 * contacts / SUM(contacts) OVER (), 1)    AS share_of_all_contacts_pct,
       success_rate_pct
FROM monthly
ORDER BY month_num;

-- ---------------------------------------------------------------------------
-- ANOMALY DETECTION
-- Q3. Unusual patterns in the average yearly balance across education levels
--     (in this dataset `balance` IS the average yearly balance)
--
--  Method: per education level compare MEAN vs MEDIAN (a big gap = skew
--  from extreme values), and count outliers with the z-score rule:
--      z = (balance - group_mean) / group_std     |z| > 3  => anomaly
-- ---------------------------------------------------------------------------
WITH stats AS (
    SELECT education,
           AVG(balance)        AS mu,
           STDDEV_POP(balance) AS sd
    FROM client_info
    GROUP BY education
)
SELECT c.education,
       COUNT(*)                                            AS clients,
       ROUND(s.mu, 0)                                      AS mean_balance,
       ROUND(PERCENTILE(c.balance, 0.5), 0)                AS median_balance,
       ROUND(s.sd, 0)                                      AS std_balance,
       MIN(c.balance)                                      AS min_balance,
       MAX(c.balance)                                      AS max_balance,
       SUM(IF(ABS(c.balance - s.mu) > 3 * s.sd, 1, 0))     AS outliers_over_3sd,
       SUM(IF(c.balance < 0, 1, 0))                        AS negative_balances
FROM client_info c
JOIN stats s ON c.education = s.education
GROUP BY c.education, s.mu, s.sd
ORDER BY mean_balance DESC;

-- The 10 most extreme individual clients (highest z-score within their group)
WITH stats AS (
    SELECT education, AVG(balance) AS mu, STDDEV_POP(balance) AS sd
    FROM client_info
    GROUP BY education
)
SELECT c.education, c.job, c.age, c.balance,
       ROUND((c.balance - s.mu) / s.sd, 2) AS z_score
FROM client_info c
JOIN stats s ON c.education = s.education
ORDER BY z_score DESC
LIMIT 10;
