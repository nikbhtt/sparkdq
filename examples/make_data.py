"""Writes a small, deterministic orders/customers dataset with known defects.

Run: python examples/make_data.py  (writes examples/orders.csv and examples/customers.csv)
The shop and every record are fictional.
"""

import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

HERE = Path(__file__).parent
BASE = datetime(2026, 12, 14, 18, 0, 0)


def build(n: int = 200, seed: int = 11):
    rnd = random.Random(seed)
    customers = [{"customer_id": f"C{i:04d}", "email": f"buyer{i}@example.com",
                  "city": rnd.choice(["Pune", "Jaipur", "Kochi", "Indore", "Mysuru"])} for i in range(1, 61)]
    orders = []
    for i in range(1, n + 1):
        orders.append({
            "order_id": f"O{i:05d}",
            "customer_id": rnd.choice(customers)["customer_id"],
            "status": rnd.choice(["placed", "shipped", "delivered", "returned"]),
            "amount": round(rnd.uniform(199, 9999), 2),
            "currency": "INR",
            "email": f"buyer{rnd.randint(1, 60)}@example.com",
            "created_at": (BASE - timedelta(minutes=37 * i)).strftime("%Y-%m-%d %H:%M:%S"),
        })
    # known defects, so the demo has something real to catch
    for k in (5, 40, 77):
        orders[k]["customer_id"] = ""          # 3 missing customer ids
    orders[10]["order_id"] = orders[9]["order_id"]   # duplicate key
    orders[120]["order_id"] = orders[119]["order_id"]
    orders[15]["amount"] = -450.0              # negative amount
    orders[22]["status"] = "shiped"            # typo'd status
    orders[90]["status"] = "cancelled??"
    orders[33]["email"] = "not-an-email"
    orders[50]["customer_id"] = "C9999"        # orphans
    orders[51]["customer_id"] = "C9998"
    for k in (60, 61):
        orders[k]["currency"] = "USD"          # allowed by 'mostly', flagged as warn
    return customers, orders


def write(rows, path):
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)


if __name__ == "__main__":
    customers, orders = build()
    write(customers, HERE / "customers.csv")
    write(orders, HERE / "orders.csv")
    print(f"wrote {len(orders)} orders and {len(customers)} customers")
