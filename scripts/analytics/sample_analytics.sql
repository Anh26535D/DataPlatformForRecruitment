
-- Template for Member D: Analytics Queries
-- Use this file to test queries against the "job_postings" table (populated by ETL job)

-- Query 1: Average Salary by Years of Experience
-- Calculates the average of (min + max) salary for each experience level
SELECT 
    experience_years_min,
    ROUND(AVG((salary_min + salary_max) / 2), 0) as avg_salary,
    COUNT(*) as job_count
FROM job_postings
WHERE salary_min IS NOT NULL AND salary_max IS NOT NULL
GROUP BY 1
ORDER BY experience_years_min;

-- Query 2: Job Volume by Location
-- Note: locations might be comma separated, this is a simple group by generic location string
SELECT 
    locations,
    COUNT(*) as total_jobs
FROM job_postings
GROUP BY 1
ORDER BY total_jobs DESC;

-- Query 3: High Paying Jobs (> 50,000,000 VND)
SELECT 
    job_title,
    company_name,
    salary_min,
    salary_max,
    locations
FROM job_postings
WHERE salary_max > 50000000
ORDER BY salary_max DESC
LIMIT 10;
