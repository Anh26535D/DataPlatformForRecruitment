import random

def generate_data():
    """Generates a random pair of (age, income)."""
    age = random.randint(18, 65)
    # Generate income roughly between 5,000 and 100,000
    income = random.randint(500, 10000) * 10 
    return age, income

if __name__ == "__main__":
    age, income = generate_data()
    print(f"Generated Data - Age: {age}, Income: {income}")
