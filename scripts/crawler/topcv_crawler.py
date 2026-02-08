import requests
from bs4 import BeautifulSoup
from bs4.element import Tag
from datetime import date, datetime, timedelta
import pandas as pd
import time
import json
import random
import os
import hashlib 
import redis
from kafka import KafkaProducer

# --- 1. DETECT MÔI TRƯỜNG (Docker hay Local?) ---
# Kiểm tra file .dockerenv hoặc biến môi trường để biết code đang chạy ở đâu
IS_DOCKER = os.environ.get('AM_I_IN_A_DOCKER_CONTAINER', False) or os.path.exists('/.dockerenv')

print(f"--> [SYSTEM] Detect Running in Docker: {IS_DOCKER}")

# --- 2. CẤU HÌNH KAFKA ---
# Trong Docker thì gọi service 'kafka', ngoài thì gọi 'localhost'
KAFKA_BOOTSTRAP_SERVERS = [os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092' if IS_DOCKER else 'localhost:9092')] 
KAFKA_TOPIC = 'recruitment_data'

# --- 3. CẤU HÌNH REDIS ---
# Logic tự động:
# - Nếu trong Docker: Host mặc định là 'redis' (tên service trong file docker-compose)
# - Nếu ở ngoài: Host mặc định là 'localhost'
DEFAULT_REDIS_HOST = 'redis' if IS_DOCKER else 'localhost'

REDIS_HOST = os.getenv("REDIS_HOST", DEFAULT_REDIS_HOST)
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))
REDIS_DB = int(os.getenv("REDIS_DB", 0))
REDIS_TTL = 30 * 24 * 60 * 60  # 30 ngày (tính bằng giây)

USD_TO_VND = 25900
HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36"
}

# Helper thay thế cho utils.send_requests
def send_request(url, retries=3, backoff_factor=60):
    """
    Gửi request với cơ chế Retry khi gặp lỗi 429.
    - retries: Số lần thử lại tối đa.
    - backoff_factor: Số giây chờ đợi tăng dần nếu vẫn bị chặn.
    """
    user_agents = [
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36",
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/119.0.0.0 Safari/537.36"
    ]

    for i in range(retries):
        headers = HEADERS.copy()
        headers["User-Agent"] = random.choice(user_agents) # Xoay vòng trình duyệt
        
        try:
            response = requests.get(url, headers=headers, timeout=15)
            
            if response.status_code == 429:
                wait_time = backoff_factor * (i + 1)
                print(f"  [!] Bị chặn (429). Đang 'ngủ đông' {wait_time} giây rồi thử lại...")
                time.sleep(wait_time)
                continue
            
            response.raise_for_status()
            return response
            
        except requests.exceptions.RequestException as e:
            print(f"  [!] Lỗi kết nối tại {url}: {e}")
            if i < retries - 1:
                time.sleep(5)
                continue
    return None

# #################################################
# PHẦN 1: QUẢN LÝ TRANG DANH SÁCH (PAGE PROCESSOR)
# #################################################

class PageProcessor:
    def generate_page_urls(self, url, recursive=False, max_pages=150, seen_links=None):
        """
        Quét job và dừng khi không có link mới (added == 0).
        - seen_links: tập hợp các URL đã thu thập để kiểm tra trùng lặp.
        """
        if seen_links is None:
            seen_links = set()

        print(f"\n--- Đang quét trang danh sách tại: {url} ---")
        response = send_request(url)
        if not response: 
            return

        soup = BeautifulSoup(response.content, "html.parser")
        
        # 1. Lấy tất cả link trên trang hiện tại
        jobs_in_page = soup.find_all("div", class_=["job-item-2", "job-item-search-result", "job-item-2023"])
        
        current_links = []
        new_links_found = 0
        
        for job in jobs_in_page:
            link_tag = job.find("a", target="_blank") or job.select_one(".title a")
            if link_tag and link_tag.get("href"):
                job_url = link_tag["href"]
                # Kiểm tra xem link này đã từng thấy chưa
                if job_url not in seen_links:
                    seen_links.add(job_url)
                    current_links.append(job_url)
                    new_links_found += 1
                    yield job_url

        # 2. KIỂM TRA ĐIỀU KIỆN DỪNG:
        # Nếu trang hiện tại không có link nào MỚI (new_links_found == 0)
        # và đây không phải là lỗi mạng (vẫn có jobs_in_page nhưng toàn link cũ)
        if len(jobs_in_page) > 0 and new_links_found == 0:
            print(f"--- [DỪNG] Trang này không chứa job mới. Đã đạt giới hạn dữ liệu. ---")
            return

        # 3. Xử lý đệ quy trang kế tiếp
        if recursive and max_pages > 1:
            next_page_tag = soup.find("a", rel="next")
            next_page_url = next_page_tag.get("href") if next_page_tag else None
            
            if next_page_url:
                print(f"--- Đã tìm thấy {new_links_found} job mới. Chuyển trang... ---")
                time.sleep(random.uniform(2, 4))
                yield from self.generate_page_urls(next_page_url, recursive, max_pages - 1, seen_links)
            else:
                print("--- [DỪNG] Không tìm thấy nút Next. ---")

# #################################################
# PHẦN 2: XỬ LÝ CHI TIẾT CÔNG VIỆC (JOB PROCESSORS)
# #################################################

class JobProcessor:
    def process_job(self, url, pause_between_jobs=5):
        print(f"   [+] Đang bóc tách: {url}")
        
        # Logic điều hướng template dựa trên URL (Giống code gốc của bạn)
        keyword = url.strip("https://www.").split("/")[1]
        keyword_map = {
            "viec-lam": _NormalJobProcessor(),
            "brand": _BrandJobProcessor()
        }

        try:
            processor = keyword_map.get(keyword, _NormalJobProcessor()) # Default về Normal nếu lạ
            time.sleep(pause_between_jobs)
            return processor.execute_scraping(url)
        except Exception as e:
            print(f"      [!] Lỗi xử lý Processor cho {url}: {e}")
            return None

    def _process_salary(self, salary_tag: Tag):
        salary_str = salary_tag.text.strip().replace("\n", "")
        if salary_str == "Thoả thuận":
            return None, None
        
        try:
            salary_arr = list(map(lambda x: x.replace(",", ""), salary_str.split(" ")))
            s_min, s_max = None, None
            
            if "-" in salary_arr: # Range: <min> - <max> <unit>
                idx = salary_arr.index("-")
                s_min, s_max = int(salary_arr[idx-1]), int(salary_arr[idx+1])
            elif "Trên" in salary_arr:
                s_min, s_max = int(salary_arr[salary_arr.index("Trên") + 1]), None
            elif "Tới" in salary_arr:
                s_min, s_max = None, int(salary_arr[salary_arr.index("Tới") + 1])
            
            # Quy đổi USD sang triệu VND
            if "USD" in salary_str:
                if s_min: s_min = int(s_min * USD_TO_VND / 10**6)
                if s_max: s_max = int(s_max * USD_TO_VND / 10**6)
            return s_min, s_max
        except: return None, None

    def _process_xp(self, xp_tag: Tag):
        xp_str = xp_tag.text.strip().replace("\n", "")
        xp_arr = xp_str.split(" ")
        if "Không yêu cầu" in xp_str: return 0, 0
        
        try:
            if xp_arr[0].isnumeric():
                val = int(xp_arr[0])
                return val, val
            elif "Trên" in xp_arr:
                return int(xp_arr[xp_arr.index("Trên") + 1]), None
            elif "Dưới" in xp_arr:
                return None, int(xp_arr[xp_arr.index("Dưới") + 1])
        except: pass
        return None, None

class _NormalJobProcessor(JobProcessor):
    def execute_scraping(self, url):
        response = send_request(url)
        if not response: return None
        soup = BeautifulSoup(response.content, "html.parser")
        
        # Hàm bổ trợ để tìm text an toàn từ nhiều Selector
        def get_text_safe(soup, selectors):
            for selector in selectors:
                tag = soup.select_one(selector)
                if tag: return tag.get_text(separator=" ", strip=True)
            return "N/A"

        # 1. Tìm Tiêu đề (Thử các loại class khác nhau của TopCV)
        title = get_text_safe(soup, [
            "h1.job-detail__info--title", 
            "h1.title", 
            ".job-detail-header__title",
            "h2.job-title"
        ])

        # 2. Tìm Tên công ty
        company = get_text_safe(soup, [
            "h2.company-name-label", 
            ".company-name", 
            ".job-detail-header__company-name",
            "a.company"
        ])

        deadline = get_text_safe(soup,[
            ".job-detail__info--deadline-date"
        ])

        # 3. Tìm các khối thông tin (Lương, Địa điểm, Kinh nghiệm)
        # TopCV mới thường để trong class: .job-detail__info--section-content-value
        # Hoặc các thẻ li trong cụm thông tin chung
        detail_tags = soup.find_all("div", class_="job-detail__info--section-content-value")
        
        # Nếu không tìm thấy theo kiểu cũ, ta tìm theo kiểu General Info
        if not detail_tags:
            detail_tags = soup.select(".job-general-info__item-value")

        salary_tag = detail_tags[0] if len(detail_tags) > 0 else None
        city_tag = detail_tags[1] if len(detail_tags) > 1 else None
        xp_tag = detail_tags[2] if len(detail_tags) > 2 else None

        # 4. Xử lý logic bóc tách số liệu (Giữ nguyên logic gốc của bạn)
        salary_min, salary_max = self._process_salary(salary_tag) if salary_tag else (None, None)
        xp_min, xp_max = self._process_xp(xp_tag) if xp_tag else (None, None)

        # --- LOGIC MỚI: Bóc tách Yêu cầu ứng viên ---
        requirement_div = soup.select_one(".job-description__item.job-detail-section.requirement")
        if requirement_div:
            full_requirement_text = requirement_div.get_text(separator="\n", strip=True)
        else:
            full_requirement_text = "N/A"

        return {
            "job_title": title,
            "company": company,
            "salary_min": salary_min,
            "salary_max": salary_max,
            "yrs_of_exp_min": xp_min,
            "job_city": city_tag.get_text(strip=True) if city_tag else "N/A",
            "requirements_full": full_requirement_text,
            "dead_line": deadline,
            "url": url
        }

class _BrandJobProcessor(JobProcessor):
    def execute_scraping(self, url):
        response = send_request(url)
        if not response: return None
        soup = BeautifulSoup(response.content, "html.parser")
        
        if soup.find("div", id="premium-job"):
            return self._process_job_premium(soup, url)
        return self._process_job_diamond(soup, url)

    def _process_job_diamond(self, soup, url):
        box_infos = soup.find_all("div", class_="box-info", limit=10)
        item_tags = box_infos[0].find("div", class_="box-main").find_all("div", class_="box-item")
        
        salary_min, salary_max = self._process_salary(item_tags[0].find("span"))
        xp_min, xp_max = self._process_xp(item_tags[-1].find("span"))
        
        return {
            "job_title": soup.find("h2", class_="title").text.strip(),
            "company": soup.find("div", class_="footer-info-company-name").text.strip(),
            "salary_min": salary_min,
            "salary_max": salary_max,
            "yrs_of_exp_min": xp_min,
            "url": url
        }

    def _process_job_premium(self, soup, url):
        detail_tags = soup.find_all("div", class_="basic-information-item__data--value")
        salary_min, salary_max = self._process_salary(detail_tags[0])
        xp_min, xp_max = self._process_xp(detail_tags[-1])
        
        return {
            "job_title": soup.find("h2", class_="premium-job-basic-information__content--title").text.strip(),
            "company": soup.find("h1", "company-content__title--name").text.strip(),
            "salary_min": salary_min,
            "salary_max": salary_max,
            "yrs_of_exp_min": xp_min,
            "url": url
        }

# #################################################
# PHẦN 3: ĐIỀU KHIỂN CHẠY (MAIN)
# #################################################

if __name__ == "__main__":
    START_URL = "https://www.topcv.vn/viec-lam-it?sort=up_top"
    
    page_worker = PageProcessor()
    job_worker = JobProcessor()
    
    # List này dùng để tích lũy dữ liệu ghi ra file JSON
    final_data = []

    print(f"=== BẮT ĐẦU CRAWLER [MODE: FILE + KAFKA + REDIS DEDUP] ===")

    # 1. KHỞI TẠO KAFKA PRODUCER
    producer = None
    try:
        producer = KafkaProducer(
            bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode('utf-8')
        )
        print(f"[KAFKA] Kết nối thành công.")
    except Exception as e:
        print(f"[WARN] Không thể kết nối Kafka ({e}). Hệ thống sẽ CHỈ ghi file JSON.")

    # 1.1. KHỞI TẠO REDIS CLIENT (MỚI)
    redis_client = None
    try:
        redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB, decode_responses=True)
        # Test kết nối
        redis_client.ping()
        print(f"[REDIS] Kết nối thành công tới {REDIS_HOST}:{REDIS_PORT}")
    except Exception as e:
        print(f"[WARN] Không thể kết nối Redis ({e}). Chế độ lọc trùng sẽ bị VÔ HIỆU HÓA.")

    # 2. CHUẨN BỊ FILE
    current_dir = os.path.dirname(os.path.abspath(__file__))
    file_path = os.path.join(current_dir, "topcv_data.json")

    # 3. THU THẬP LINK
    target_links = list(page_worker.generate_page_urls(START_URL, recursive=True, max_pages=200))
    total_links = len(target_links)
    print(f"\n[!] Đã thu thập {total_links} link. Bắt đầu xử lý...\n")

    # 4. XỬ LÝ TỪNG LINK
    for i, link in enumerate(target_links):
        
        # --- LOGIC REDIS CHECK (MỚI) ---
        should_crawl = True
        link_hash = hashlib.md5(link.encode('utf-8')).hexdigest() # Tạo mã hash MD5 từ URL
        redis_key = f"crawled_job:{link_hash}" # Prefix để dễ quản lý key

        if redis_client:
            try:
                if redis_client.exists(redis_key):
                    print(f"   [SKIP - REDIS] Job {i+1} đã tồn tại (Hash: {link_hash[:8]}...)")
                    should_crawl = False # Đánh dấu là không cào nữa
            except Exception as e:
                print(f"   [ERROR REDIS CHECK] {e}")

        if not should_crawl:
            continue # Bỏ qua vòng lặp hiện tại, sang link tiếp theo
        # -------------------------------

        random_wait = random.uniform(2, 4)
        result = job_worker.process_job(link, pause_between_jobs=random_wait)
        
        if result:
            # Thêm metadata
            result['crawled_at'] = time.strftime('%Y-%m-%d %H:%M:%S')
            result['source'] = 'topcv'

            # === TÁC VỤ 1: GHI FILE JSON (LƯU TRỮ) ===
            final_data.append(result)
            try:
                with open(file_path, "w", encoding="utf-8") as f:
                    json.dump(final_data, f, ensure_ascii=False, indent=4)
            except Exception as e:
                print(f"   [ERROR FILE] Không thể ghi file: {e}")

            # === TÁC VỤ 2: BẮN KAFKA (STREAMING) ===
            if producer:
                try:
                    producer.send(KAFKA_TOPIC, result) # Thay KAFKA_TOPIC bằng tên topic của bạn
                    print(f"   [JOB {i+1}/{total_links}] OK -> File & Kafka Sent: '{result.get('job_title')}'")
                except Exception as e:
                    print(f"   [ERROR KAFKA] Lỗi bắn tin: {e}")
            else:
                print(f"   [JOB {i+1}/{total_links}] OK -> File Saved: '{result.get('job_title')}'")

            # === TÁC VỤ 3: LƯU VÀO REDIS (MỚI) ===
            # Chỉ lưu khi đã cào thành công để lần sau không cào lại
            if redis_client:
                try:
                    # Set key với value là URL gốc (để debug nếu cần) và TTL 30 ngày
                    redis_client.set(redis_key, link, ex=REDIS_TTL)
                    # print(f"   [REDIS SAVED] Đã lưu cache 30 ngày.")
                except Exception as e:
                    print(f"   [ERROR REDIS SET] {e}")

        else:
            print(f"   [SKIP] Job {i + 1} không lấy được dữ liệu (Lỗi Crawler).")

    # 5. KẾT THÚC
    if producer:
        producer.flush()
        producer.close()
    
    print(f"\n=== HOÀN THÀNH ===")
    print(f"File lưu tại: {file_path}")
    print(f"Tổng số bản ghi mới: {len(final_data)}")