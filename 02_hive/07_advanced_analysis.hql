-- ===========================================================================
-- 7. ADVANCED ANALYSIS
-- ===========================================================================
USE banking_data;

-- Q1. Impact of the PREVIOUS campaign outcome (poutcome) on the CURRENT
--     campaign: subscription rate for each poutcome category
SELECT poutcome,
       COUNT(*)                                   AS clients,
       SUM(IF(y = 'yes', 1, 0))                   AS subscribed,
       ROUND(100 * AVG(IF(y = 'yes', 1, 0)), 2)   AS subscription_rate_pct
FROM client_info
GROUP BY poutcome
ORDER BY subscription_rate_pct DESC;

-- Q2. Average contact duration: subscribed vs did not subscribe
SELECT y                                        AS subscribed,
       COUNT(*)                                 AS clients,
       ROUND(AVG(duration), 1)                  AS avg_duration_sec,
       ROUND(PERCENTILE(duration, 0.5), 0)      AS median_duration_sec,
       ROUND(AVG(duration) / 60, 2)             AS avg_duration_min
FROM client_info
GROUP BY y;
