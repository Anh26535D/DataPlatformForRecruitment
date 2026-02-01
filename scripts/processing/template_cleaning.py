import pandas as pd
import sys
import os

def clean_salary(salary_str):
    """
    Template for Member C:
    Implement logic to parse salary strings like '2000$', 'Up to 3000 USD', 'Negotiable'.
    
    Returns:
        int: salary in USD (or base currency)
        None: if invalid or negotiable
    """
    if not isinstance(salary_str, str) or "Negotiable" in salary_str:
        return None
    
    # Simple example: extract all digits
    cleaned = ''.join(filter(str.isdigit, salary_str))
    return int(cleaned) if cleaned else None

def process_data(input_file, output_file):
    print(f"Reading from {input_file}...")
    
    if not os.path.exists(input_file):
        print(f"Error: File {input_file} does not exist.")
        return

    df = pd.read_csv(input_file)
    print(f"Original shape: {df.shape}")
    
    # --- TRANSFORMATION EXAMPLES ---
    
    # 1. Cleaning salaries
    if 'salary' in df.columns:
        print("Cleaning salaries...")
        df['salary_cleaned'] = df['salary'].apply(clean_salary)
    
    # 2. Standardizing dates (if applicable)
    if 'timestamp' in df.columns:
        df['processing_date'] = pd.Timestamp.now()
        
    # 3. Deduplication
    if 'id' in df.columns:
        df.drop_duplicates(subset=['id'], inplace=True)
    
    print(f"Processed shape: {df.shape}")
    
    print(f"Writing cleaned data to {output_file}...")
    df.to_csv(output_file, index=False)
    print("Successfully processed.")

if __name__ == "__main__":
    if len(sys.argv) != 3:
        print("Usage: python template_cleaning.py <input_csv_path> <output_csv_path>")
        print("Example: python scripts\processing\\template_cleaning.py data/raw.csv data/clean.csv")
        sys.exit(1)
    
    process_data(sys.argv[1], sys.argv[2])
