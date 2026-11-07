"""Email service (a CONSUMER). Sends a confirmation email for every order.

Sending email is slow (we fake 2 seconds), but the orders service never waits
for it. Run two copies with the same group and they split the work:

    python email_service.py worker-1
    python email_service.py worker-2
"""
import json
import signal
import sys
import time

from confluent_kafka import Consumer

from config import BOOTSTRAP, TOPIC

GROUP = "email-service"
name = sys.argv[1] if len(sys.argv) > 1 else "worker-1"
signal.signal(signal.SIGTERM, signal.default_int_handler)  # treat `kill` like Ctrl+C


def on_assign(consumer, partitions):
    print(f"[{name}] 🔀 Kafka gave me partitions {[p.partition for p in partitions]}")


consumer = Consumer({
    "bootstrap.servers": BOOTSTRAP,
    "group.id": GROUP,                # consumers with the same group.id share the work
    "auto.offset.reset": "earliest",  # brand-new group? start from the oldest event
})
consumer.subscribe([TOPIC], on_assign=on_assign)
print(f"[{name}] 📧 email service started (group={GROUP}), waiting for orders...")

try:
    while True:
        msg = consumer.poll(1.0)  # "anything new for me?"
        if msg is None:
            continue
        if msg.error():
            print(f"[{name}] error: {msg.error()}")
            continue
        order = json.loads(msg.value())
        time.sleep(2)  # pretend to talk to an email provider
        print(f"[{name}] 📧 emailed {order['user']:<6} about order {order['order_id']} "
              f"({order['item']})   partition {msg.partition()} offset {msg.offset()}")
        # The consumer remembers "I've done up to here" (its offset) automatically.
except KeyboardInterrupt:
    pass
finally:
    consumer.close()  # leave the group cleanly so others take over our partitions
