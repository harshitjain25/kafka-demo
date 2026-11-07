"""Analytics service (another CONSUMER). Keeps a running revenue total.

It reads the SAME events as the email service, but in its own group, so it
gets its own full copy and its own bookmark. Give it a new group name and it
re-reads the whole history from the start:

    python analytics_service.py analytics-v2
"""
import json
import signal
import sys
from collections import Counter

from confluent_kafka import Consumer

from config import BOOTSTRAP, TOPIC

GROUP = sys.argv[1] if len(sys.argv) > 1 else "analytics"
signal.signal(signal.SIGTERM, signal.default_int_handler)  # treat `kill` like Ctrl+C

consumer = Consumer({
    "bootstrap.servers": BOOTSTRAP,
    "group.id": GROUP,
    "auto.offset.reset": "earliest",
})
consumer.subscribe([TOPIC])
print(f"[analytics] 📊 started (group={GROUP}), waiting for orders...")

revenue = Counter()
try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None or msg.error():
            continue
        order = json.loads(msg.value())
        revenue[order["item"]] += order["amount_inr"]
        total = sum(revenue.values())
        print(f"[analytics] 📊 +₹{order['amount_inr']:<5} {order['item']:<8} "
              f"total ₹{total:,}   {dict(revenue)}")
except KeyboardInterrupt:
    pass
finally:
    consumer.close()
