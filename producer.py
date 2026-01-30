from confluent_kafka import Producer
import json
import uuid
import time
import random

# Configuration
conf = {'bootstrap.servers': 'localhost:9092'}
producer = Producer(conf)

topic = 'events_topic'
user_keys = ["user_1", "user_2", "user_3", "user_4", "user_5"]  
event_count = 0

def delivery_report(err, msg):
    '''
    Callback function to handle delivery reports
    '''
    if err is not None:
        print(f"Failed to deliver message: {err}")
    else:
        key = msg.key().decode('utf-8')
        value = msg.value().decode('utf-8')
        print(f"Delivered {value} with key {key}")
        print (f"Message delivered to {msg.topic()} : partition[{msg.partition()}] at offset {msg.offset()}")


# Producer loop
try:
    for i in range(20):
        event_count += 1

        key_value = random.choice(user_keys)
        key_bytes = key_value.encode('utf-8')

        # create JSON payload 
        payload = {
            "user_id": key_value,
            "event_count": event_count,
            "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
            "event_type": "login"
        }
        value_bytes = json.dumps(payload).encode('utf-8')

        # producer produce messages
        producer.produce(
            topic = topic,
            key = key_bytes,
            value= value_bytes,
            callback = delivery_report
        )

        print(f"Producing message {event_count} with key {key_value}")
        producer.poll(0)
        time.sleep(5)

except KeyboardInterrupt:
    print("Producer stopped by user")

except Exception as e:
    print(f"Errpr: {e}")

finally:
    producer.flush()
    print("Producer closed")
    

