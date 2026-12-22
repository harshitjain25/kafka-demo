"""Orders service (the PRODUCER).

It saves nothing and calls nobody. It writes one "order_placed" event into
Kafka and replies straight away. Whoever cares about orders reads the event
later at their own speed.
"""
import json
import random
import time
import uuid

from confluent_kafka import Producer
from flask import Flask, jsonify, request

from config import BOOTSTRAP, TOPIC

PRICES = {"keyboard": 49, "mouse": 19, "monitor": 199}  # USD
USERS = ["aarav", "neha", "arjun", "priya"]

app = Flask(__name__)
producer = Producer({"bootstrap.servers": BOOTSTRAP})


@app.post("/order/<item>")
def place_order(item):
    if item not in PRICES:
        return jsonify(error=f"unknown item, try one of {list(PRICES)}"), 404

    start = time.perf_counter()
    user = request.args.get("user", random.choice(USERS))
    event = {
        "type": "order_placed",
        "order_id": uuid.uuid4().hex[:6],
        "user": user,
        "item": item,
        "amount_usd": PRICES[item],
        "at": time.strftime("%H:%M:%S"),
    }

    where = {}

    def on_delivery(err, msg):
        # Kafka tells us where it stored the event: which partition, which position (offset).
        if err:
            where["error"] = str(err)
        else:
            where["partition"], where["offset"] = msg.partition(), msg.offset()

    # key=user: every event for the same user lands in the same partition, so stays in order.
    producer.produce(TOPIC, key=user, value=json.dumps(event), on_delivery=on_delivery)
    producer.flush()  # wait for Kafka's "got it" (fine for a demo; real apps batch instead)

    ms = (time.perf_counter() - start) * 1000
    if "error" in where:
        return jsonify(error=where["error"]), 503
    print(f"[orders] 📤 order {event['order_id']} {user:<6} {item:<8} "
          f"-> partition {where['partition']} offset {where['offset']}  ({ms:.1f}ms)")
    return jsonify(order_id=event["order_id"], status="placed", **where, took_ms=round(ms, 1)), 202


if __name__ == "__main__":
    app.run(port=5050)
