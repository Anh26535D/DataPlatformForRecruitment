-- Template for Member D: Analytics Queries
-- Use this file to test queries against the "random_recruitment_data" table (populated by ETL job)

-- Query 1: Average Income by Age Group (Mock Data Analysis)
SELECT 
    CASE 
        WHEN age < 25 THEN 'Under 25'
        WHEN age BETWEEN 25 AND 35 THEN '25-35'
        WHEN age BETWEEN 36 AND 50 THEN '36-50'
        ELSE 'Over 50'
    END as age_group,
    ROUND(AVG(income), 2) as avg_income,
    COUNT(*) as total_candidates
FROM random_recruitment_data
GROUP BY 1
ORDER BY avg_income DESC;

-- Query 2: Daily Volume Trend
SELECT 
    DATE(timestamp) as recruitment_date,
    COUNT(*) as total_records,
    MIN(income) as min_income,
    MAX(income) as max_income
FROM random_recruitment_data
GROUP BY 1
ORDER BY 1 DESC;

-- Query 3: High Earners (> 50,000)
SELECT * 
FROM random_recruitment_data
WHERE income > 50000
LIMIT 10;
