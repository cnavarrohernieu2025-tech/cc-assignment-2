import csv
import random
from datetime import datetime, timedelta

random.seed(42)
countries = ["ES", "FR", "DE", "IT", "PT", "UK", "US", "MX"]
categories = ["books", "electronics", "food", "clothing", "toys"]
start = datetime(2026, 1, 1)

with open("sales.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["order_id", "country", "category", "amount", "timestamp"])
    for i in range(1, 10001):
        ts = start + timedelta(minutes=random.randint(0, 500000))
        w.writerow([i, random.choice(countries), random.choice(categories),
                    round(random.uniform(5, 500), 2), ts.isoformat()])
