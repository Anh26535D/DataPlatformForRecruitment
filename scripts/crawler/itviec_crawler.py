import undetected_chromedriver as uc
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
from bs4 import BeautifulSoup
import time
import json
import random
import re
import html
import requests
import os
import undetected_chromedriver as uc
from selenium import webdriver
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
import hashlib
import redis  
from kafka import KafkaProducer

# Hướng dẫn để bắt đầu chạy chương trình
# Trước tiên phải cài đặt Chrome, sau đó chạy chương trình
# Chương trình sẽ mở tab sign in vào it viec, sau đó bạn đăng nhập vào tài khoản của bạn
# Sau đó bạn nhấn Enter để bắt đầu cào dữ liệu

# --- Cấu hình hệ thống ---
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

# Detect Pipeline/Automated Mode
IS_AUTOMATED = os.environ.get('CRAWLER_AUTOMATED', 'false').lower() == 'true'


class ITViecCrawlerSystem:
    def __init__(self):
        print("[SYSTEM] Khởi tạo Chrome...")
        self.selenium_remote_url = os.environ.get('SELENIUM_REMOTE_URL')
        
        options = uc.ChromeOptions()
        if IS_AUTOMATED:
            print("[SYSTEM] Running in AUTOMATED mode (Headless)")
            options.add_argument('--headless')
        # options.add_argument('--headless') # Tuyệt đối KHÔNG bật headless khi cần login thủ công
        
        # Check again if we need headless due to missing remote URL in automated mode
        if IS_AUTOMATED and not self.selenium_remote_url:
             options.add_argument('--headless') # Redundant but safe

        # --- SỬA ĐỔI Ở ĐÂY ---
        # 1. Lấy đường dẫn tuyệt đối của thư mục chứa file code này
        current_script_dir = os.path.dirname(os.path.abspath(__file__))
        
        # 2. Tạo đường dẫn đến profile nằm cùng cấp với file code
        profile_path = os.path.join(current_script_dir, "itviec_user_profile")
        
        # 3. Tạo folder nếu chưa có
        if not os.path.exists(profile_path): 
            os.makedirs(profile_path)
            print(f"[SYSTEM] Đã tạo profile tại: {profile_path}")
        else:
            print(f"[SYSTEM] Sử dụng profile đã có tại: {profile_path}")

        if not self.selenium_remote_url:
             # Only use local profile if NOT running remotely
             options.add_argument(f"--user-data-dir={profile_path}")
        
        # --- REMOTE DRIVER (DOCKER) vs LOCAL DRIVER ---
        if self.selenium_remote_url:
            print(f"[SYSTEM] Detected Remote WebDriver URL: {self.selenium_remote_url}")
            print(f"[SYSTEM] Initializing Remote Chrome...")
            
            chrome_options = webdriver.ChromeOptions()
            chrome_options.add_argument('--no-sandbox')
            chrome_options.add_argument('--disable-dev-shm-usage')
            # Add anti-detection args even for standard selenium
            chrome_options.add_argument("--disable-blink-features=AutomationControlled")
            chrome_options.add_argument("user-agent=Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36")

            self.driver = webdriver.Remote(
                command_executor=self.selenium_remote_url,
                options=chrome_options
            )
        else:
            # --- LOCAL UNDETECTED DRIVER ---
            print("[SYSTEM] Initializing Local Undetected Chrome...")
            
            # 1. Lấy đường dẫn tuyệt đối của thư mục chứa file code này
            current_script_dir = os.path.dirname(os.path.abspath(__file__))
            
            # 2. Tạo đường dẫn đến profile nằm cùng cấp với file code
            profile_path = os.path.join(current_script_dir, "itviec_user_profile")
            
            # 3. Tạo folder nếu chưa có
            if not os.path.exists(profile_path): 
                os.makedirs(profile_path)
                print(f"[SYSTEM] Đã tạo profile tại: {profile_path}")
            else:
                print(f"[SYSTEM] Sử dụng profile đã có tại: {profile_path}")

            options.add_argument(f"--user-data-dir={profile_path}")
            
            # Thêm tham số version_main=144 để nó tải đúng driver cho Chrome 144
            self.driver = uc.Chrome(options=options, use_subprocess=True, version_main=144)
        
        self.wait = WebDriverWait(self.driver, 20)

    def close(self):
        if self.driver: self.driver.quit()

    def wait_for_user_login(self):
        """Hàm mở trang và CHỜ người dùng nhấn Enter"""
        url = "https://itviec.com/sign_in"
        print(f"\n[LOGIN STEP] Đang mở trang: {url}")
        self.driver.get(url)
        
        print("\n" + "#"*60)
        print("   CHẾ ĐỘ ĐĂNG NHẬP THỦ CÔNG")
        print("   1. Trình duyệt đã mở trang đăng nhập.")
        print("   2. Bạn hãy thao tác đăng nhập (Google, Email...) trên trình duyệt.")
        print("   3. Sau khi thấy trang chủ/Dashboard hiện ra, hãy quay lại đây.")
        print("#"*60 + "\n")
        
        if IS_AUTOMATED:
            print("[LOGIN STEP] Skipping manual login wait (Automated Mode)")
            time.sleep(5) # Wait a bit for page load
            return

        # ĐÂY LÀ CHỐT CHẶN: Code sẽ dừng ở dòng này mãi mãi cho đến khi bạn nhấn Enter
        input(">>> ĐÃ ĐĂNG NHẬP XONG? NHẤN [ENTER] ĐỂ BẮT ĐẦU QUÉT... <<<")
        
        print("\n[SYSTEM] Đã nhận lệnh! Bắt đầu cào dữ liệu...")

# #################################################
# PHẦN 1: QUẢN LÝ TRANG DANH SÁCH (Infinite scroll – quét hết mọi job)
# #################################################

class ITViecPageProcessor:
    def __init__(self, system):
        self.system = system

    def _extract_job_links_from_page(self, soup):
        """Lấy link job theo cấu trúc ITviec: data-search--job-selection-job-slug-value, data-url, hoặc a[href]."""
        out = set()
        # 1) Job card có data-search--job-selection-job-slug-value (chuẩn trang list ITviec)
        slug_attr = "data-search--job-selection-job-slug-value"
        for tag in soup.find_all(attrs={slug_attr: True}):
            slug = (tag.get(slug_attr) or "").strip()
            if slug and re.search(r"-\d+$", slug):
                out.add("https://itviec.com/it-jobs/" + slug)
        # 2) Thẻ có data-url chứa link job (vd: h3 data-url="https://itviec.com/it-jobs/...-3534?...")
        for tag in soup.find_all(attrs={"data-url": True}):
            url = (tag.get("data-url") or "").split("?")[0]
            if "/it-jobs/" not in url:
                continue
            parts = url.strip("/").split("/")
            slug = parts[-1] if parts else ""
            if re.search(r"-\d+$", slug):
                full = url if url.startswith("http") else "https://itviec.com" + url
                out.add(full)
        # 3) Fallback: thẻ a href (một số link khác trên trang)
        for link in soup.find_all("a", href=True):
            href = (link.get("href") or "").split("?")[0]
            if "/it-jobs/" not in href:
                continue
            parts = href.strip("/").split("/")
            slug = parts[-1] if parts else ""
            if re.search(r"-\d+$", slug):
                full_url = "https://itviec.com" + href if href.startswith("/") else href
                out.add(full_url)
        return out

    def _extract_job_links_selenium(self):
        """Lấy link job từ DOM: data-search--job-selection-job-slug-value, data-url, a[href]."""
        out = set()
        try:
            for el in self.system.driver.find_elements(
                By.CSS_SELECTOR, "[data-search--job-selection-job-slug-value]"
            ):
                slug = (el.get_attribute("data-search--job-selection-job-slug-value") or "").strip()
                if slug and re.search(r"-\d+$", slug):
                    out.add("https://itviec.com/it-jobs/" + slug)
            for el in self.system.driver.find_elements(By.CSS_SELECTOR, '[data-url*="/it-jobs/"]'):
                url = (el.get_attribute("data-url") or "").split("?")[0]
                if "/it-jobs/" in url and re.search(r"-\d+$", url.strip("/").split("/")[-1]):
                    full = url if url.startswith("http") else "https://itviec.com" + url
                    out.add(full)
            for el in self.system.driver.find_elements(By.CSS_SELECTOR, 'a[href*="/it-jobs/"]'):
                href = (el.get_attribute("href") or "").split("?")[0]
                if "/it-jobs/" not in href:
                    continue
                slug = href.strip("/").split("/")[-1]
                if re.search(r"-\d+$", slug):
                    full_url = "https://itviec.com" + href if href.startswith("/") else href
                    out.add(full_url)
        except Exception:
            pass
        return out

    def _fetch_list_via_requests(self, page_url):
        """Lấy HTML trang danh sách bằng requests (server-rendered, thường có đủ job)."""
        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Accept-Language": "en-US,en;q=0.9,vi;q=0.8",
        }
        try:
            r = requests.get(page_url, headers=headers, timeout=15)
            r.raise_for_status()
            return r.text
        except Exception as e:
            print(f"  [!] Requests: {e}")
            return None

    def generate_page_urls(self, url, recursive=False, max_pages=150):
        """Quét job: cào hết tất cả trang (tối đa max_pages), chỉ dừng khi gặp trang trống."""
        base_url = url.split("?")[0].rstrip("/")
        all_seen_links = set()
        page_num = 1
        max_pagination_pages = max_pages
        use_requests = True

        while page_num <= max_pagination_pages:
            if page_num == 1:
                page_url = url
            else:
                page_url = f"{base_url}?page={page_num}&source=search_job"

            print(f"\n{'='*40}\n[PAGE] Trang {page_num}: {page_url}")

            page_links = set()
            if use_requests:
                html_text = self._fetch_list_via_requests(page_url)
                if html_text:
                    soup = BeautifulSoup(html_text, "html.parser")
                    page_links = self._extract_job_links_from_page(soup)
                    print(f"  [requests] Lấy được {len(page_links)} job từ HTML server.")
                else:
                    use_requests = False
                if use_requests and page_num == 1 and len(page_links) < 5:
                    use_requests = False
                    print(f"  [!] Trang 1 có ít job qua requests, chuyển sang Selenium.")

            if not use_requests or not page_links:
                if not page_links and use_requests:
                    if page_num > 1:
                        break
                    use_requests = False
                if not use_requests:
                    try:
                        self.system.driver.maximize_window()
                    except Exception:
                        pass
                    try:
                        self.system.driver.get(page_url)
                    except Exception as e:
                        print(f"  [!] Selenium load: {e}")
                        break
                    try:
                        self.system.wait.until(
                            EC.presence_of_element_located((By.CSS_SELECTOR, 'a[href*="/it-jobs/"]'))
                        )
                    except Exception:
                        pass
                    time.sleep(2)
                    for _ in range(30):
                        soup = BeautifulSoup(self.system.driver.page_source, "html.parser")
                        page_links = self._extract_job_links_from_page(soup) | self._extract_job_links_selenium()
                        self.system.driver.execute_script(
                            "window.scrollTo(0, Math.max(document.body.scrollHeight, document.documentElement.scrollHeight));"
                        )
                        time.sleep(1.2)
                        if page_links:
                            break

            prev_count = len(all_seen_links)
            all_seen_links |= page_links
            added = len(all_seen_links) - prev_count
            print(f"  [RESULT] Trang {page_num}: {len(page_links)} jobs (+{added} mới), tổng cộng: {len(all_seen_links)}")

            # Chỉ dừng khi gặp trang trống (0 job) — cào hết mọi trang có dữ liệu (vd 100 trang)
            if page_num > 1 and added == 0:
                print(f"  [DỪNG] Trang {page_num} trống, hết danh sách.")
                break
            page_num += 1
            time.sleep(1)

        print(f"\n  [TỔNG] Tìm thấy {len(all_seen_links)} jobs.")
        for u in all_seen_links:
            yield u

# #################################################
# PHẦN 2: XỬ LÝ CHI TIẾT
# #################################################

class ITViecJobProcessor:
    def __init__(self, system):
        self.system = system

    def _extract_salary_clean(self, soup):
        """
        Logic bóc lương ưu tiên class '.ips-2.fw-500' nằm trong '.job-header-info'
        """
        salary_text = "N/A"
        
        # --- ƯU TIÊN SỐ 1: Class chính xác bạn đã soi ---
        # Tìm thẻ có class .ips-2.fw-500 nằm bên trong khối .job-header-info
        target_tag = soup.select_one('.job-header-info .ips-2.fw-500')
        
        if target_tag:
            # Lấy text, xóa khoảng trắng thừa
            raw_text = target_tag.get_text(separator=" ", strip=True)
            # Kiểm tra sơ bộ xem có phải nội dung lương/login không
            if any(x in raw_text for x in ['$', 'USD', 'VNĐ', 'Triệu', 'Sign in', 'Up to', 'Lên đến', 'Negotiable']):
                salary_text = raw_text

        # --- ƯU TIÊN SỐ 2: Fallback (Nếu class trên không tồn tại) ---
        if salary_text == "N/A":
            header = soup.select_one('.job-header-info, .preview-job-header')
            if header:
                salary_text = header.get_text(separator=" ", strip=True)

        # --- XỬ LÝ LÀM SẠCH TEXT (Regex) ---
        # 1. Kiểm tra Login
        if "Sign in" in salary_text: 
            return "Hidden (Need Login)"
            
        # 2. Quét Regex để bắt chính xác chuỗi lương
        patterns = [
            r'[\d,.]+\s*-\s*[\d,.]+\s*USD',          # 2,000 - 3,000 USD (Quan trọng)
            r'(?:Up to|Lên đến)\s*[\d,.]+\s*USD',    # Up to 3,000 USD
            r'(?:Up to|Từ|Lên đến)?\s*\$?\s*[\d,.]+\s*(?:-\s*\$?\s*[\d,.]+)?\s*\$?', # $1000 - $2000
            r'[\d,.]+\s*(?:-\s*[\d,.]+)?\s*Triệu',    # 20 - 30 Triệu
            r'Negotiable|Thỏa thuận'                  # Lương thỏa thuận
        ]

        final_salary = "N/A"
        for p in patterns:
            match = re.search(p, salary_text, re.IGNORECASE)
            # Logic: Nếu tìm thấy VÀ (có chứa số HOẶC là chữ Negotiable)
            if match:
                val = match.group(0)
                if any(c.isdigit() for c in val) or "Negotiable" in val or "Thỏa thuận" in val:
                    final_salary = val
                    break
        
        # Nếu Regex thất bại nhưng bước 1 đã lấy được text ngắn gọn hợp lý, dùng luôn text đó
        if final_salary == "N/A" and salary_text != "N/A" and len(salary_text) < 50:
            return salary_text
            
        return final_salary

    def _parse_salary_to_numbers(self, text):
        """Chuyển đổi text sang số thực (giữ nguyên logic cũ)"""
        if not text or text in ["N/A", "Hidden (Need Login)"]: return None, None
        
        # Nếu là thỏa thuận
        if "Negotiable" in text or "Thỏa thuận" in text:
            return None, None

        clean_text = re.sub(r'[^\d,.-]', ' ', text)
        nums = [float(n.replace(',', '')) for n in re.findall(r'[\d,]+', clean_text) if len(n) > 0]
        
        if not nums: return None, None
        if "Up to" in text or "Lên đến" in text: return 0, nums[0]
        if len(nums) >= 2: return nums[0], nums[1]
        return nums[0], nums[0]

    def process_job(self, url):
        print(f"   [+] Đang bóc tách: {url}")
        self.system.driver.get(url)
        try:
            # Đợi tiêu đề xuất hiện
            self.system.wait.until(EC.presence_of_element_located((By.CSS_SELECTOR, "h1.ipt-xl-6")))
            time.sleep(1.5)
            
            soup = BeautifulSoup(self.system.driver.page_source, "html.parser")

            title = soup.find("h1").get_text(strip=True) if soup.find("h1") else "N/A"
            
            # --- LẤY LƯƠNG THEO LOGIC MỚI ---
            salary = self._extract_salary_clean(soup)
            s_min, s_max = self._parse_salary_to_numbers(salary)

            # Các trường khác giữ nguyên
            company = "N/A"
            company_tag = soup.select_one(".employer-name, .job-details__company-name")
            if company_tag: company = company_tag.get_text(strip=True)

            skills = "N/A"
            skill_label = soup.find("div", string=re.compile(r"Skills|Kỹ năng", re.I))
            if skill_label:
                container = skill_label.find_next_sibling("div")
                if container:
                    skills = ", ".join([a.get_text(strip=True) for a in container.find_all("a")])

            req_blocks = soup.select('.paragraph, .imy-5.paragraph')
            full_req = "\n".join([b.get_text(separator=" ", strip=True) for b in req_blocks])

            print(f"      -> Salary Found: {salary}")

            return {
                "job_title": title,
                "company": company,
                "salary_raw": salary,
                "salary_min": s_min,
                "salary_max": s_max,
                "skills": skills,
                "requirements": full_req,
                "url": url
            }
        except Exception as e:
            print(f"      [!] Lỗi bóc tách: {e}")
            return None
# #################################################
# MAIN LOOP
# #################################################

if __name__ == "__main__":
    bot = ITViecCrawlerSystem()
    
    # List này lưu trữ tổng hợp để ghi file backup
    results = [] 
    
    try:
        # 1. BƯỚC QUAN TRỌNG: Mở trang và chờ lệnh Enter
        bot.wait_for_user_login()
        
        # 2. Khởi tạo worker
        page_proc = ITViecPageProcessor(bot) 
        job_proc = ITViecJobProcessor(bot)
        
        # 3. Chuẩn bị file lưu trữ
        current_dir = os.path.dirname(os.path.abspath(__file__))
        file_path = os.path.join(current_dir, "itviec_final.json")
        
        # 4. KHỞI TẠO KAFKA PRODUCER
        producer = None
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode('utf-8')
            )
            print(f"[KAFKA] Kết nối thành công tới: {KAFKA_BOOTSTRAP_SERVERS}")
        except Exception as e:
            print(f"[WARN] Không thể kết nối Kafka ({e}). Hệ thống sẽ CHỈ ghi file JSON.")

        # 4.1. KHỞI TẠO REDIS CLIENT (MỚI)
        redis_client = None
        try:
            redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB, decode_responses=True)
            redis_client.ping() # Test connection
            print(f"[REDIS] Kết nối thành công tới {REDIS_HOST}:{REDIS_PORT}")
        except Exception as e:
            print(f"[WARN] Không thể kết nối Redis ({e}). Chế độ lọc trùng sẽ bị VÔ HIỆU HÓA.")

        # 5. Bắt đầu lấy link
        target_url = "https://itviec.com/it-jobs" 
        links = list(page_proc.generate_page_urls(target_url))
        total_links = len(links)
        
        print(f"\n[START] Bắt đầu xử lý {total_links} công việc...")
        
        # 6. VÒNG LẶP CHÍNH (CHECK REDIS + CÀO + GHI FILE + BẮN KAFKA)
        for i, link in enumerate(links):
            
            # --- LOGIC REDIS CHECK (MỚI) ---
            should_crawl = True
            link_hash = hashlib.md5(link.encode('utf-8')).hexdigest()
            redis_key = f"crawled_itviec:{link_hash}" # Prefix riêng cho itviec

            if redis_client:
                try:
                    if redis_client.exists(redis_key):
                        print(f"   [SKIP - REDIS] Job {i+1} đã tồn tại (Hash: {link_hash[:8]}...)")
                        should_crawl = False
                except Exception as e:
                    print(f"   [ERROR REDIS CHECK] {e}")

            if not should_crawl:
                continue # Bỏ qua job này
            # -------------------------------

            # A. Cào dữ liệu
            data = job_proc.process_job(link)
            
            if data: 
                # Thêm Metadata (Thời gian cào, Nguồn)
                data['crawled_at'] = time.strftime('%Y-%m-%d %H:%M:%S')
                data['source'] = 'itviec'
                
                # B. Ghi vào List tổng & Lưu file ngay lập tức (Backup)
                results.append(data)
                try:
                    with open(file_path, "w", encoding="utf-8") as f:
                        json.dump(results, f, ensure_ascii=False, indent=4)
                except Exception as e:
                    print(f"   [ERROR FILE] Lỗi ghi file: {e}")

                # C. Bắn sang Kafka (Streaming)
                if producer:
                    try:
                        producer.send(KAFKA_TOPIC, data)
                        print(f"   [JOB {i+1}/{total_links}] OK -> File & Kafka Sent: '{data.get('job_title')}'")
                    except Exception as e:
                        print(f"   [ERROR KAFKA] Lỗi bắn tin: {e}")
                else:
                    print(f"   [JOB {i+1}/{total_links}] OK -> File Saved: '{data.get('job_title')}'")

                # D. Lưu vào Redis (MỚI) - Chỉ lưu khi cào thành công
                if redis_client:
                    try:
                        redis_client.set(redis_key, link, ex=REDIS_TTL)
                    except Exception as e:
                        print(f"   [ERROR REDIS SET] {e}")
            
            else:
                print(f"   [SKIP] Job {i+1} không lấy được dữ liệu.")

            # Nghỉ ngẫu nhiên để giống người thật
            time.sleep(random.uniform(2, 4))
            
        # 7. Kết thúc: Đẩy nốt dữ liệu Kafka còn tồn đọng
        if producer:
            producer.flush()
            producer.close()
            
        print(f"\n[DONE] Hoàn thành! Kiểm tra file '{file_path}'")
            
    finally:
        bot.close()