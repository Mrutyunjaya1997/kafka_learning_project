#!/usr/bin/env python3
"""
Demo Kafka Producer using confluent-kafka
"""

from confluent_kafka import Producer
import json
import time
from datetime import datetime

def create_producer():
    """Create and configure a Kafka producer"""
    config = {
        'bootstrap.servers': 'localhost:9092',
        'client.id': 'demo-producer'
    }
    return Producer(config)

def delivery_report(err, msg):
    """Called once for each message produced to indicate delivery result."""
    if err is not None:
        print(f'Message delivery failed: {err}')
    else:
        print(f'Message delivered to {msg.topic()} [{msg.partition()}] at offset {msg.offset()}')

def send_messages():
    """Send messages to Kafka"""
    producer = create_producer()
    topic = 'learning-topic'
    
    try:
        print(f"Sending messages to topic: {topic}")
        
        # Send 5 messages
        for i in range(5):
            message = {
                'id': i,
                'message': f'Hello Kafka! Message #{i}',
                'timestamp': datetime.now().isoformat(),
                'sender': 'demo_producer'
            }
            
            key = f'key-{i % 3}'
            value = json.dumps(message)
            
            # Send message
            producer.produce(
                topic=topic,
                key=key,
                value=value,
                callback=delivery_report
            )
            
            # Trigger delivery report callbacks
            producer.poll(0)
            
            print(f"Queued message {i} with key: {key}")
            time.sleep(1)
            
    except Exception as e:
        print(f"Error sending messages: {e}")
    finally:
        # Wait for all messages to be delivered
        producer.flush()
        print("All messages sent successfully!")

if __name__ == "__main__":
    print("=== Demo Kafka Producer ===")
    send_messages()