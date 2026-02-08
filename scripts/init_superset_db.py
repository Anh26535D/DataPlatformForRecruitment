
import os
import time
import psycopg2
from psycopg2.extensions import ISOLATION_LEVEL_AUTOCOMMIT

# Retrieve environment variables
POSTGRES_USER = os.getenv("POSTGRES_USER", "postgres_admin")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "postgres_admin")
POSTGRES_HOST = "postgres"
POSTGRES_PORT = "5432"
SUPERSET_DB_NAME = "superset"

def create_database():
    max_retries = 30
    retry_delay = 2  # seconds

    print("Attempting to connect to Postgres...")
    
    for i in range(max_retries):
        try:
            # Connect to default 'postgres' database to create new DB
            conn = psycopg2.connect(
                dbname="postgres",
                user=POSTGRES_USER,
                password=POSTGRES_PASSWORD,
                host=POSTGRES_HOST,
                port=POSTGRES_PORT
            )
            conn.set_isolation_level(ISOLATION_LEVEL_AUTOCOMMIT)
            cur = conn.cursor()
            
            # Check if database exists
            cur.execute(f"SELECT 1 FROM pg_database WHERE datname = '{SUPERSET_DB_NAME}'")
            exists = cur.fetchone()
            
            if not exists:
                print(f"Database '{SUPERSET_DB_NAME}' not found. Creating...")
                cur.execute(f"CREATE DATABASE {SUPERSET_DB_NAME}")
                print(f"Database '{SUPERSET_DB_NAME}' created successfully.")
            else:
                print(f"Database '{SUPERSET_DB_NAME}' already exists.")
                
            cur.close()
            conn.close()
            return True
            
        except psycopg2.OperationalError as e:
            print(f"Connection failed (Attempt {i+1}/{max_retries}): {e}")
            time.sleep(retry_delay)
        except Exception as e:
            print(f"Error creating database: {e}")
            return False
            
    print("Could not connect to Postgres after multiple retries.")
    return False

if __name__ == "__main__":
    if not create_database():
        exit(1)
