import time
import json
from kafka import KafkaProducer
from datetime import datetime

# --- Configuration ---
# Use 'localhost:29092' if running locally on host machine
# Use 'kafka:9092' if running inside Docker container
KAFKA_BOOTSTRAP_SERVERS = ['localhost:29092'] 
TOPIC_NAME = 'recruitment_data'

def fetch_data_from_source():
    """
    Template for Member B:
    Implement your Playwright/Selenium/Requests logic here.
    
    Returns: 
        List of dictionaries where each dictionary is a job record.
    """
    print("Fetching data from source...")
    
    # --- MOCK DATA EXAMPLE ---
    # In reality, this would be data extracted from page.content() using BeautifulSoup or Playwright locators
    return [
        {"title": "Data Engineer", "company": "Tech Corp", "salary": "2000$", "source": "itviec", "url": "https://itviec.com/..."},
        {"title": "Backend Developer", "company": "Startup X", "salary": "Negotiable", "source": "topdev", "url": "https://topdev.vn/..."}
    ]

def main():
    print(f"Connecting to Kafka at {KAFKA_BOOTSTRAP_SERVERS}...")
    
    try:
        # 1. Initialize Producer
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        print("Connected to Kafka.")

        # 2. Crawl
        jobs = fetch_data_from_source()

        # 3. Push to Kafka
        print(f"Sending {len(jobs)} records to topic '{TOPIC_NAME}'...")
        for job in jobs:
            # Add metadata
            job['crawled_at'] = datetime.now().isoformat()
            
            # Send
            producer.send(TOPIC_NAME, job)
            print(f"Sent: {job['title']}")
        
        producer.flush()
        print("Done successfully.")

    except Exception as e:
        print(f"Error: {e}")
        print("Tip: Make sure Kafka is running (docker-compose up -d) and exposed on port 29092.")

if __name__ == "__main__":
    main()
