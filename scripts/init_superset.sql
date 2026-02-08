
-- Initialize Superset Database and User
-- This script should be mounted to /docker-entrypoint-initdb.d/ in the postgres container
-- It will be executed automatically when the postgres container is started with a new volume

-- Create Superset User if not exists
DO
$do$
BEGIN
   IF NOT EXISTS (
      SELECT FROM pg_catalog.pg_roles
      WHERE  rolname = 'superset') THEN

      CREATE ROLE superset WITH LOGIN PASSWORD 'superset';
   END IF;
END
$do$;

-- Create Superset Database if not exists
SELECT 'CREATE DATABASE superset OWNER superset'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'superset')\gexec

-- Create Table `job_postings` if not exists (renamed from random_recruitment_data)
CREATE TABLE IF NOT EXISTS job_postings (
    id SERIAL PRIMARY KEY,
    job_title TEXT,
    company_name TEXT,
    salary_min INT,
    salary_max INT,
    experience_years_min INT,
    locations TEXT,
    job_requirements TEXT,
    source_url TEXT,
    crawled_at TIMESTAMP,
    platform_source TEXT
);

-- Insert Sample Data (TopCV Data)
INSERT INTO job_postings (job_title, company_name, salary_min, salary_max, experience_years_min, locations, job_requirements, source_url, crawled_at, platform_source)
VALUES
    ('Kỹ Sư Lập Trình Nhúng', 'TỔNG CÔNG TY CÔNG NGHIỆP CÔNG NGHỆ CAO VIETTEL', 14000000, 64000000, 2, 'Hà Nội,Hồ Chí Minh (mới)', 'Yêu cầu ứng viên...', 'https://www.topcv.vn/viec-lam/ky-su-lap-trinh-nhung/2020632.html', '2026-02-06 16:53:23', 'topcv'),
    ('Software Tester (Manual / Automation) For AI Product', 'CÔNG TY TNHH TORILAB', 33000000, 64000000, 5, 'Hà Nội', 'Yêu cầu ứng viên...', 'https://www.topcv.vn/viec-lam/software-tester-manual-automation-for-ai-product/1846287.html', '2026-02-06 16:53:28', 'topcv'),
    ('Senior DevOps / Site Reliability Engineer (SRE) - Upto $4000', 'CÔNG TY TNHH BELLE ASIA', NULL, 103000000, 5, 'Hà Nội', 'Yêu cầu ứng viên...', 'https://www.topcv.vn/viec-lam/senior-devops-site-reliability-engineer-sre-upto-4000/2024294.html', '2026-02-06 16:54:32', 'topcv'),
    ('BrSE - Kỹ Sư Cầu Nối JLPT Từ N3', 'Công ty TNHH City Ascom Việt Nam', NULL, NULL, 1, 'Hà Nội', 'Yêu cầu ứng viên...', 'https://www.topcv.vn/viec-lam/brse-ky-su-cau-noi-jlpt-tu-n3/1577614.html', '2026-02-06 16:55:36', 'topcv'),
    ('Back-End Developer', 'CÔNG TY TNHH GLODIVAL', 9000000, 12000000, 0, 'Hồ Chí Minh (mới)', 'Yêu cầu ứng viên...', 'https://www.topcv.vn/viec-lam/back-end-developer/1888410.html', '2026-02-06 16:58:41', 'topcv');
