import csv
import random
from datetime import datetime, timedelta
from faker import Faker
import os

fake = Faker()

OUTPUT_DIR = "../data/raw"
NUM_CUSTOMERS = 1000
NUM_PRODUCTS = 200
NUM_ORDERS = 20000
DAYS_BACK = 30

os.makedirs(OUTPUT_DIR, exist_ok=True)

# ------------------------
# Generate Customers
# ------------------------
customers = []
for i in range(1, NUM_CUSTOMERS + 1):
    customers.append(
        {
            "customer_id": i,
            "first_name": fake.first_name(),
            "last_name": fake.last_name(),
            "email": fake.email(),
            "country": random.choice(["UK", "US", "IN", "DE", "FR"]),
            "signup_date": fake.date_between(start_date="-2y", end_date="today"),
        }
    )

with open(f"{OUTPUT_DIR}/customers.csv", "w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=customers[0].keys())
    writer.writeheader()
    writer.writerows(customers)

# ------------------------
# Generate Products
# ------------------------
categories = ["Electronics", "Clothing", "Home", "Sports", "Books"]

products = []
for i in range(1, NUM_PRODUCTS + 1):
    products.append(
        {
            "product_id": i,
            "product_name": f"{fake.word().title()} Product",
            "category": random.choice(categories),
            "price": round(random.uniform(5, 500), 2),
        }
    )

with open(f"{OUTPUT_DIR}/products.csv", "w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=products[0].keys())
    writer.writeheader()
    writer.writerows(products)

# ------------------------
# Generate Orders
# ------------------------
orders = []
start_date = datetime.now() - timedelta(days=DAYS_BACK)

for i in range(1, NUM_ORDERS + 1):
    order_time = start_date + timedelta(minutes=random.randint(0, DAYS_BACK * 24 * 60))

    orders.append(
        {
            "order_id": i,
            "customer_id": random.randint(1, NUM_CUSTOMERS),
            "product_id": random.randint(1, NUM_PRODUCTS),
            "quantity": random.randint(1, 5),
            "order_timestamp": order_time.strftime("%Y-%m-%d %H:%M:%S"),
        }
    )

with open(f"{OUTPUT_DIR}/orders.csv", "w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=orders[0].keys())
    writer.writeheader()
    writer.writerows(orders)

print("Data generation complete.")
print("Files created:")
print(" - customers.csv")
print(" - products.csv")
print(" - orders.csv")
