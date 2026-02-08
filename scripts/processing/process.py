import os
import json
import boto3
import pandas as pd
import hashlib
import re
from datetime import datetime, timedelta
from sqlalchemy import create_engine
import sys

# --- CẤU HÌNH TỪ BIẾN MÔI TRƯỜNG ---
# (Airflow sẽ truyền các biến này vào qua env)
MINIO_ENDPOINT = os.environ.get('MINIO_ENDPOINT', 'http://minio:9000')
MINIO_ACCESS_KEY = os.environ.get('MINIO_ACCESS_KEY', 'minio_admin')
MINIO_SECRET_KEY = os.environ.get('MINIO_SECRET_KEY', 'minio_admin')
BUCKET_NAME = os.environ.get('BUCKET_NAME', 'bronze-layer')

POSTGRES_USER = os.environ.get('POSTGRES_USER', 'postgres_admin')
POSTGRES_PASSWORD = os.environ.get('POSTGRES_PASSWORD', 'postgres_admin')
POSTGRES_HOST = os.environ.get('POSTGRES_HOST', 'postgres')
POSTGRES_DB = os.environ.get('POSTGRES_DB', 'recruitment_dw')
POSTGRES_PORT = os.environ.get('POSTGRES_PORT', '5432')

# Tỷ giá cố định
USD_TO_MILLION_VND = 0.025 

# Danh sách Skill Keywords (Rút gọn cho demo, bạn có thể paste list đầy đủ vào đây)
SKILL_KEYWORDS = {
    'Java', 'Python', 'C#', '.NET', 'C++', 'C', 'PHP', 'Ruby', 'Go', 'Golang', 
    'Swift', 'Kotlin', 'Objective-C', 'Dart', 'Rust', 'Scala', 'TypeScript', 'JavaScript', 
    'React', 'ReactJS', 'Angular', 'Vue', 'NodeJS', 'Spring', 'Django', 'Flask', 'Laravel', 
    'Flutter', 'React Native', 'Android', 'iOS', 'SQL', 'MySQL', 'PostgreSQL', 'MongoDB', 
    'Redis', 'AWS', 'Azure', 'Docker', 'Kubernetes', 'Jenkins', 'Git', 'CI/CD', 
    'Tester', 'QA', 'QC', 'Automation', 'Selenium', 'Machine Learning', 'AI', 'Big Data', 
    'Agile', 'Scrum', 'PMP', 'English', 'Japanese'
}

# --- CÁC HÀM XỬ LÝ DỮ LIỆU (TRANSFORM) ---

def clean_salary(row):
    """Chuẩn hóa lương về đơn vị Triệu VNĐ"""
    s_min = row.get('salary_min')
    s_max = row.get('salary_max')
    s_raw = str(row.get('salary_raw', '')).strip()

    is_usd = False
    if 'USD' in s_raw.upper() or '$' in s_raw:
        is_usd = True
    
    # Trường hợp 1: Đã có số (TopCV hoặc ITviec đã parse)
    if (s_min or s_max) and (s_min != 0 or s_max != 0):
        # Fix logic: Nếu số > 100 và là USD thì nhân tỷ giá
        if s_min and s_min > 100 and is_usd: s_min = s_min * USD_TO_MILLION_VND
        if s_max and s_max > 100 and is_usd: s_max = s_max * USD_TO_MILLION_VND
        return s_min, s_max

    # Trường hợp 2: Parse từ text
    if not s_raw or s_raw.lower() in ['n/a', 'negotiable', 'thỏa thuận', 'cạnh tranh']:
        return None, None

    matches = re.findall(r'(\d+(?:[.,]\d+)?)', s_raw.replace(',', ''))
    numbers = [float(x) for x in matches]

    if not numbers: return None, None

    rate = USD_TO_MILLION_VND if is_usd else 1.0
    numbers = [n * rate for n in numbers]

    if len(numbers) >= 2: return min(numbers), max(numbers)
    elif len(numbers) == 1:
        val = numbers[0]
        if any(x in s_raw.lower() for x in ['up to', 'upto', 'tới', 'dưới']): return None, val
        if any(x in s_raw.lower() for x in ['from', 'trên', 'minimum']): return val, None
        return val, val
    return None, None

def extract_experience(text):
    if not text: return None
    match = re.search(r'(\d+)\s*(?:\+|plus)?\s*(?:năm|year|y\.|yrs)', text.lower())
    if match: return int(match.group(1))
    return None

def standardize_location(raw_loc, is_scan_mode=False):
    """Chuẩn hóa địa điểm"""
    if not raw_loc: return None
    
    clean_text = re.sub(r'\s*\(.*?\)', '', str(raw_loc))
    clean_text = re.sub(r'TP\.|Thành phố|City', '', clean_text, flags=re.IGNORECASE).strip().lower()
    
    LOCATION_MAPPING = {
        "Hồ Chí Minh": ["hồ chí minh", "ho chi minh", "hcm", "tphcm", "sai gon", "saigon"],
        "Hà Nội": ["hà nội", "ha noi", "hn", "hanoi"],
        "Đà Nẵng": ["đà nẵng", "da nang", "danang"],
        "Remote": ["remote", "từ xa", "online", "hybrid", "work from home"]
    }
    found = set()
    for std, vars in LOCATION_MAPPING.items():
        for v in vars:
            if v in clean_text:
                found.add(std)
                break
    if found: return ", ".join(sorted(found))
    
    # Nếu scan mode = True mà ko thấy mapping -> Trả về None (ko lấy rác)
    return None if is_scan_mode else clean_text.title()

def standardize_skills(row):
    """Trích xuất skills từ requirements và title"""
    skills_raw = row.get('skills')
    pre_defined = []
    
    if isinstance(skills_raw, list): pre_defined = skills_raw
    elif isinstance(skills_raw, str) and skills_raw:
        pre_defined = [s.strip() for s in skills_raw.split(',') if s.strip()]
        
    found = set(pre_defined)
    
    # Gộp text để quét
    text_scan = (
        str(row.get('requirements_full', '')) + " " + 
        str(row.get('requirements', '')) + " " + 
        str(row.get('job_title', ''))
    ).lower()
    
    sorted_kw = sorted(list(SKILL_KEYWORDS), key=len, reverse=True)
    
    for kw in sorted_kw:
        kw_l = kw.lower()
        # Regex biên giới hạn từ
        if kw_l in ['.net', 'c++', 'c#', 'node.js']:
            if re.search(r'(?:^|[\s,\.\(\)\/])' + re.escape(kw_l) + r'(?:$|[\s,\.\(\)\/])', text_scan): found.add(kw)
        else:
            if re.search(r'\b' + re.escape(kw_l) + r'\b', text_scan): found.add(kw)
            
    return list(found)

def calculate_posted_date(deadline_str, crawled_at_str):
    if not deadline_str or str(deadline_str).lower() == 'n/a': return crawled_at_str
    try:
        dt = datetime.strptime(str(deadline_str).strip(), "%d/%m/%Y")
        return (dt - timedelta(days=30)).strftime("%Y-%m-%d %H:%M:%S")
    except: return crawled_at_str

def transform_data(raw_data):
    output_list = []
    
    for item in raw_data:
        # 0. Chuẩn bị Text Tổng hợp
        combined_text = (
            str(item.get('requirements_full', '')) + " " + 
            str(item.get('requirements', '')) + " " + 
            str(item.get('job_title', ''))
        ).strip()

        # 1. Lương
        min_sal, max_sal = clean_salary(item)
        is_negotiable = (min_sal is None) and (max_sal is None)
        
        # 2. Kinh nghiệm
        exp_min = item.get('yrs_of_exp_min')
        if exp_min is None: exp_min = extract_experience(combined_text)

        # 3. Địa điểm
        loc = standardize_location(item.get('job_city'), False)
        if not loc or loc == "Unknown":
            loc_scan = standardize_location(combined_text, True)
            if loc_scan: loc = loc_scan
            else: loc = "Unknown"

        # 4. Thời gian
        raw_crawled = item.get('crawled_at') or datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        posted_at = calculate_posted_date(item.get('dead_line'), raw_crawled)
        
        # 5. Skills
        skills = standardize_skills(item)

        # 6. ID Hashing
        raw_url = str(item.get('url', ''))
        raw_title = str(item.get('job_title', ''))
        job_id = hashlib.md5((raw_url + raw_title).encode('utf-8')).hexdigest()

        transformed_item = {
            'id': job_id,
            'job_title': item.get('job_title'),
            'company_name': item.get('company'),
            'salary_min': min_sal,
            'salary_max': max_sal,
            'is_negotiable': is_negotiable,
            'experience_years_min': exp_min,
            'locations': loc,
            'job_requirements': combined_text, # Lưu text gộp
            'source_url': item.get('url'),
            'crawled_at': raw_crawled,
            'posted_at': posted_at,
            'platform_source': item.get('source', 'itviec' if 'itviec' in str(item.get('url', '')) else 'topcv'),
            'skills': skills 
        }
        
        output_list.append(transformed_item)
        
    return output_list

# --- PHẦN MAIN: THỰC THI ETL (EXTRACT - TRANSFORM - LOAD) ---

def main():
    print("=== STARTING ETL PROCESS (CSV MODE) ===")
    
    # 1. KẾT NỐI MINIO (EXTRACT)
    raw_data = []
    try:
        print(f"[EXTRACT] Connecting to MinIO at {MINIO_ENDPOINT}...")
        s3 = boto3.client('s3',
            endpoint_url=MINIO_ENDPOINT,
            aws_access_key_id=MINIO_ACCESS_KEY,
            aws_secret_access_key=MINIO_SECRET_KEY
        )
        
        # Lấy danh sách file trong Bucket
        response = s3.list_objects_v2(Bucket=BUCKET_NAME)
        if 'Contents' not in response:
            print("[SKIP] No files found in MinIO bucket.")
            return

        # Sắp xếp lấy file mới nhất (theo LastModified)
        latest_file = sorted(response['Contents'], key=lambda x: x['LastModified'], reverse=True)[0]
        file_key = latest_file['Key']
        print(f"[EXTRACT] Found latest file: {file_key}")
        
        # Đọc nội dung file
        obj = s3.get_object(Bucket=BUCKET_NAME, Key=file_key)
        
        # --- SỬA ĐỔI: ĐỌC CSV ---
        # Kiểm tra xem có đúng là file csv không (tùy chọn, nhưng nên có)
        if file_key.endswith('.csv'):
            # Đọc CSV trực tiếp từ stream
            df_raw = pd.read_csv(obj['Body'])
            
            # (Tùy chọn) Xử lý NaN thành None để tránh lỗi khi transform
            df_raw = df_raw.where(pd.notnull(df_raw), None)
            
            # Chuyển đổi DataFrame thành List of Dicts để tương thích với hàm transform_data
            raw_data = df_raw.to_dict(orient='records')
            print(f"[EXTRACT] CSV Detected. Successfully parsed {len(raw_data)} records.")
        
        elif file_key.endswith('.json'):
            # Giữ lại logic đọc JSON phòng trường hợp crawler đổi format
            raw_data = json.loads(obj['Body'].read().decode('utf-8'))
            print(f"[EXTRACT] JSON Detected. Successfully parsed {len(raw_data)} records.")
            
        else:
            print(f"[ERROR] Unsupported file format: {file_key}")
            sys.exit(1)
        # ------------------------

    except Exception as e:
        print(f"[ERROR] Extract failed: {e}")
        sys.exit(1) # Bắt buộc có để Airflow báo Failed

    # 2. XỬ LÝ DỮ LIỆU (TRANSFORM)
    if not raw_data:
        print("[SKIP] Raw data is empty.")
        return

    print("[TRANSFORM] Processing data...")
    clean_data = transform_data(raw_data)
    print(f"[TRANSFORM] Transformation done. Ready to load {len(clean_data)} records.")

    # 3. ĐẨY VÀO POSTGRES (LOAD)
    try:
        conn_str = f"postgresql+psycopg2://{POSTGRES_USER}:{POSTGRES_PASSWORD}@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
        engine = create_engine(conn_str)
        
        df = pd.DataFrame(clean_data)
        
        # Convert list skills thành string
        if 'skills' in df.columns:
            df['skills'] = df['skills'].apply(lambda x: ', '.join(x) if isinstance(x, list) else str(x))

        # Filter ID trùng (Deduplication đơn giản bằng Python)
        try:
            existing_ids = pd.read_sql("SELECT id FROM job_postings", engine)['id'].tolist()
            df_new = df[~df['id'].isin(existing_ids)]
        except Exception:
            df_new = df

        if not df_new.empty:
            df_new.to_sql('job_postings', engine, if_exists='append', index=False, method='multi')
            print(f"[LOAD] Successfully inserted {len(df_new)} new jobs to Postgres.")
        else:
            print("[LOAD] No new jobs found (All IDs exist).")

    except Exception as e:
        print(f"[ERROR] Load failed: {e}")
        sys.exit(1) # Bắt buộc có để Airflow báo Failed

if __name__ == "__main__":
    main()