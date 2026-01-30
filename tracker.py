from confluent_kafka import Consumer
import json
import time
import os

# Configuration

INSTANCE_ID = os.getenv('CONSUMER_ID', 'C-ALPHA')
TOPIC = 'events_topic'
GROUP_ID = 'tracker-group'


conf = {
    "bootstrap.servers": "localhost:9092",
    "group.id": GROUP_ID,
    "auto.offset.reset": "earliest"
}

consumer = Consumer(conf)
event_summary ={}


try:
    consumer.subscribe([TOPIC])
    print("Consumer started...")
    print(f"[{INSTANCE_ID}] Consumer subscribed to {TOPIC}. Group ID: {GROUP_ID}")

    while True:

        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"Consumer error: {msg.error()}")
            continue

        key = msg.key().decode('utf-8')
        value = json.loads(msg.value().decode('utf-8'))

        event_summary[key] = event_summary.get(key, 0) + 1

        print(f"Received message: {value['user_id']} with event count {value['event_count']}")
        print(f"Timestamp: {value['timestamp']}")
        print(f"Total for {key}: {event_summary[key]}")
        print(f"Partition: {msg.partition()} : Offset {msg.offset()}")

except KeyboardInterrupt:
    print("Consumer stopped by user")
finally:
    consumer.close()
    print("Consumer closed")


