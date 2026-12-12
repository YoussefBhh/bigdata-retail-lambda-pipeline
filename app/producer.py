"""Kafka producer side: simulates purchases in a chain of stores.

Prints one JSON purchase per line. Pipe it into the Kafka console producer:
    python3 producer.py --rate 5 | kafka-console-producer.sh \
        --bootstrap-server localhost:9092 --topic purchases
"""
import argparse
import json
import random
import sys
import time
from datetime import datetime

STORES = ["Tunis", "Sfax", "Sousse", "Bizerte", "Nabeul", "Monastir"]
CATEGORIES = {  # category -> (min price, max price)
    "Electronics": (50, 900),
    "Clothing": (15, 150),
    "Books": (5, 60),
    "Food": (2, 40),
    "Sports": (10, 250),
}
PAYMENTS = ["Cash", "Visa", "MasterCard", "Mobile"]


def make_purchase():
    category = random.choice(list(CATEGORIES))
    low, high = CATEGORIES[category]
    return {
        "ts": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "store": random.choice(STORES),
        "category": category,
        "amount": round(random.uniform(low, high), 2),
        "payment": random.choice(PAYMENTS),
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rate", type=float, default=5, help="purchases per second")
    parser.add_argument("--count", type=int, default=0, help="stop after N purchases (0 = never)")
    args = parser.parse_args()

    sent = 0
    while args.count == 0 or sent < args.count:
        print(json.dumps(make_purchase()), flush=True)
        sent += 1
        time.sleep(1 / args.rate)
    print(f"{sent} purchases sent", file=sys.stderr)


if __name__ == "__main__":
    main()
