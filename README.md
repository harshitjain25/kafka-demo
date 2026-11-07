# Learning Apache Kafka: a weekend guide

## Part 1: The problem (read this first)

You place an order on a shopping app. Behind the scenes, lots of things must happen:
send a confirmation email, update analytics, notify the warehouse, give loyalty points...

**The naive way:** the orders service calls each one directly, one after another.

```
orders ──► email (2s) ──► analytics ──► warehouse ──► loyalty ──► "Order placed!"
```

Three problems:
1. **Slow.** The customer waits for *every* step, even the email.
2. **Fragile.** If the email service is down, the order fails (or the email is lost forever).
3. **Tangled.** Adding a new step (say, fraud checks) means changing the orders code again.

**The Kafka way:** the orders service writes one message, "order placed", into Kafka and replies straight away.
Every other service reads that message **whenever it's ready**.

```
                         ┌──► email service      (reads at its own speed)
orders ──► [ KAFKA ] ────┼──► analytics service  (gets its own copy)
  (1ms)    "orders" topic└──► any new service    (just plug in, orders code unchanged)
```

> One-liner for your post: **Kafka is a WhatsApp group for services.** One service posts a message,
> every member reads it on their own time, and someone who was offline catches up when they're back.

**What Kafka is:** an open-source (Apache 2.0) **event streaming platform**. It's a super fast, durable
log of messages. LinkedIn built it in 2011 and now it's used by most large tech companies (Uber, Netflix, LinkedIn itself and many more).

**What Kafka is NOT:** it's not a database you query ("find order 123"), and it's not a simple to-do queue
where a message disappears once someone reads it. Kafka **keeps** messages (7 days by default) so they can be re-read.

## Part 2: The 7 words you actually need

| Word | Plain meaning | WhatsApp analogy |
|---|---|---|
| **Event / message** | A fact that happened: `{"order_id": "3379db", "item": "keyboard"}` | One chat message |
| **Topic** | A named stream of events, e.g. `orders` | The group chat |
| **Producer** | Writes events into a topic | The person sending |
| **Consumer** | Reads events from a topic | A group member reading |
| **Offset** | An event's position number in the log (0, 1, 2...) | Message number in the chat |
| **Consumer group** | A team of consumers sharing the work. Each *group* gets every event; *inside* a group, each event goes to only one member | One *department* reading the chat, splitting the work |
| **Partition** | A topic split into parallel lanes, so many consumers can work at once | Splitting one busy group into 3 parallel chats |

Two more ideas that make it click:
- **Key:** the producer can tag an event with a key (here, the user's name). Same key → same partition → **kept in order**.
  So all of Aarav's orders are processed in the order he placed them.
- **Lag:** how far behind a consumer group is (latest offset minus where the group is up to). Engineers watch lag
  like a heartbeat: growing lag = the consumers can't keep up.

## Part 3: The demo in this folder

```
 curl ──► orders.py (5050) ──"order_placed"──► Kafka topic "orders" (3 partitions)
                                                   ├──► email_service.py     (group "email-service", slow: 2s/email)
                                                   └──► analytics_service.py (group "analytics", running revenue total)
```

| File | What to look at |
|---|---|
| `orders.py` | The **producer**: `producer.produce(TOPIC, key=user, value=...)`. Notice it never calls the email or analytics code. |
| `email_service.py` | A **consumer** in group `email-service`. `poll()` in a loop; Kafka remembers its offset. |
| `analytics_service.py` | A second consumer in a *different* group, so it gets its own copy of every event. |
| `config.py` | Broker address and topic name. |
| `start-kafka.sh` | Starts a 1-node Kafka on `localhost:9092` (KRaft mode: no ZooKeeper, no Docker). |

### Set up (one time)

You need **Java 17+** (`java -version`) and Python 3.9+.

```bash
# 1. Get the code (inside a parent folder, because Kafka goes next to it)
mkdir kafka && cd kafka
git clone https://github.com/harshitjain25/kafka-demo.git

# 2. Download Kafka (≈135 MB) next to the repo
mkdir tools && cd tools
curl -O https://downloads.apache.org/kafka/4.4.0/kafka_2.13-4.4.0.tgz
tar -xzf kafka_2.13-4.4.0.tgz && rm kafka_2.13-4.4.0.tgz
cd ../kafka-demo

# 3. Python packages
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

(Or `brew install kafka` and run `KAFKA_HOME=$(brew --prefix kafka)/libexec ./start-kafka.sh`.)

### Run it (5 terminal tabs)

In tabs 2 to 5, first run `source .venv/bin/activate`.

```bash
./start-kafka.sh                     # tab 1: the broker. Wait for "Kafka Server started"

# tab 5, once: create the topic with 3 partitions
../tools/kafka_2.13-4.4.0/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic orders --partitions 3

python orders.py                     # tab 2: producer (HTTP API on port 5050)
python email_service.py worker-1     # tab 3: consumer
python analytics_service.py          # tab 4: consumer

curl -X POST "localhost:5050/order/keyboard?user=aarav"   # tab 5: place orders
curl -X POST "localhost:5050/order/mouse?user=neha"
curl -X POST "localhost:5050/order/monitor?user=arjun"
```

### What you'll see (real output)

```
[orders] 📤 order 3379db aarav  keyboard -> partition 1 offset 0  (4.7ms)
[orders] 📤 order 1850de neha   mouse    -> partition 0 offset 0  (1.1ms)
[orders] 📤 order 7397b4 arjun  monitor  -> partition 2 offset 0  (1.0ms)

[worker-1] 🔀 Kafka gave me partitions [0, 1, 2]
[worker-1] 📧 emailed aarav  about order 3379db (keyboard)   partition 1 offset 0
[worker-1] 📧 emailed neha   about order 1850de (mouse)   partition 0 offset 0
[worker-1] 📧 emailed arjun  about order 7397b4 (monitor)   partition 2 offset 0

[analytics] 📊 +₹1999  keyboard total ₹1,999   {'keyboard': 1999}
[analytics] 📊 +₹799   mouse    total ₹2,798   {'keyboard': 1999, 'mouse': 799}
[analytics] 📊 +₹8999  monitor  total ₹11,797  {'keyboard': 1999, 'mouse': 799, 'monitor': 8999}
```

**Read it like a detective:**
- The orders API replied in **about 1ms**, even though each email takes 2 seconds. It never waited for email.
- **Both** services got **all 3** orders. That's two consumer groups, each with its own copy (fan-out).
- Each user went to a different partition (the key decides). Offsets count up *per partition*.

## Part 4: Exercises (do these and you understand Kafka)

1. **Kill the email service (the "aha" moment).** Press Ctrl+C in tab 3. Place 3 more orders. Orders still succeed
   instantly and analytics still updates. Now check the lag:
   ```bash
   ../tools/kafka_2.13-4.4.0/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
     --describe --group email-service
   ```
   ```
   TOPIC   PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG
   orders  0          1               1               0
   orders  1          1               3               2     ← 2 emails waiting
   orders  2          1               2               1     ← 1 email waiting
   ```
   Start `python email_service.py worker-1` again. It sends the 3 missed emails straight away. **Nothing was lost.**

2. **Scale out.** With worker-1 running, start `python email_service.py worker-2` in a new tab. Watch Kafka
   **rebalance** the partitions between them:
   ```
   [worker-1] 🔀 Kafka gave me partitions [0, 1]
   [worker-2] 🔀 Kafka gave me partitions [2]
   ```
   Place a few orders: each one is emailed by exactly one worker. Now start a 3rd and a 4th worker.
   With 3 partitions, the 4th worker gets **nothing**. *Partitions = the maximum number of parallel consumers in a group.*

3. **Replay history.** Run `python analytics_service.py analytics-v2`. A brand-new group starts at offset 0 and
   recomputes the revenue total from **every** order ever placed. That's how teams fix a bug in a consumer and
   rebuild its data. Notice the replay order differs from the original: Kafka only guarantees order **within one partition**.

4. **Peek with the built-in tools.** See raw events without writing code:
   ```bash
   ../tools/kafka_2.13-4.4.0/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
     --topic orders --from-beginning --property print.key=true --property print.partition=true
   ```

5. **Add a new service without touching orders.py.** Write `warehouse_service.py` (copy `analytics_service.py`,
   use group `warehouse`) that prints "📦 pack <item>". The producer code never changes. That's decoupling.

## Part 5: Interview-ready one-liners

- *"Kafka decouples producers from consumers: the producer writes an event once, and any number of consumer groups read it independently."*
- *"Each consumer group gets every message; within a group, each partition is read by exactly one consumer. So partitions cap your parallelism."*
- *"Kafka keeps messages after they're read, so a consumer can go down and catch up, or a new group can replay history from offset 0."*
- *"Ordering is guaranteed only within a partition. Use a key, like user ID, when order matters for that entity."*
- *"Consumer lag (latest offset minus committed offset) is the key health metric for a Kafka consumer."*
- *Kafka vs RabbitMQ:* "RabbitMQ is a queue: a message is gone once it's handled. Kafka is a log: messages stay and can be re-read by many groups."

## Part 6: Post ideas from this one demo

1. **Concept post:** "Why does a food app confirm your order instantly but the email arrives later?" Explain the WhatsApp-group analogy.
2. **Aha post:** "I killed my email service. Zero orders failed. Zero emails were lost." That's exercise 1, with the lag table.
3. **Scale post:** "I added a 4th worker and it did nothing. Here's why." That's exercise 2, about partitions.

## Clean up

Ctrl+C everything. Kafka's data lives in `../tools/kafka-data`; delete that folder to start fresh.

## Resources

- Official intro (10 min read): https://kafka.apache.org/intro
- Quickstart: https://kafka.apache.org/quickstart
- Python client docs: https://docs.confluent.io/kafka-clients/python/current/overview.html
