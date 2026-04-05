from faker import Faker
import pandas as pd
import uuid
import random
from datetime import datetime

fake = Faker()

data = []

for _ in range(1000):
    record = {
        "transaction_id": str(uuid.uuid4()),
        "customer_id": f"C{random.randint(10000,99999)}",
        "amount": round(random.uniform(-50, 500), 2),  # includes negative values
        "timestamp": fake.date_time_this_year().isoformat(),
        "merchant": f"STORE_{random.randint(1,50)}"
    }
    data.append(record)

df = pd.DataFrame(data)

# Add duplicates (important for assignment)
df = pd.concat([df, df.sample(50)])

# Save file
df.to_csv("data/transactions.csv", index=False)

print("Data generated successfully!")
