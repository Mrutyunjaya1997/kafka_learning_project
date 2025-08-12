#!/usr/bin/env python3
"""
Simple Kafka Producer Example
This script demonstrates how to send messages to a Kafka topic.
"""

from kafka import KafkaProducer
import json
import time
from datetime import datetime

def create_producer():
    """Create and configure a Kafka producer"""
    producer = KafkaProducer(
        bootstrap_servers=['localhost:9092'],
        # Serialize values as JSON
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        # Serialize keys as strings
        key_serializer=lambda k: k.encode('utf-8') if k else None,
        # Wait for all replicas to acknowledge
        acks='all',
        # Retry failed sends
        retries=3,
        # Batch messages for efficiency
        batch_size=16384,
        # Wait up to 10ms to batch messages
        linger_ms=10
    )
    return producer

def send_simple_messages():
    """Send simple text messages to Kafka"""
    producer = create_producer()
    topic = 'learning-topic'
    
    try:
        print(f"Sending messages to topic: {topic}")
        
        # Send 10 simple messages
        for i in range(10):
            message = {
                'id': i,
                'message': f'Hello Kafka! Message #{i}',
                'timestamp': datetime.now().isoformat(),
                'sender': 'simple_producer'
            }
            
            # Send message with key for partitioning
            key = f'key-{i % 3}'  # This will distribute across 3 partitions
            
            future = producer.send(topic, key=key, value=message)
            
            # Get metadata about the sent message
            record_metadata = future.get(timeout=10)
            
            print(f"Sent message {i}: key={key}, partition={record_metadata.partition}, offset={record_metadata.offset}")
            
            time.sleep(1)  # Wait 1 second between messages
            
    except Exception as e:
        print(f"Error sending messages: {e}")
    finally:
        # Ensure all messages are sent before closing
        producer.flush()
        producer.close()
        print("Producer closed successfully")

def send_user_events():
    """Send user event messages to demonstrate real-world usage"""
    producer = create_producer()
    topic = 'user-events'
    
    # Sample user events
    events = [
        {'user_id': 'user1', 'event': 'login', 'page': 'home'},
        {'user_id': 'user2', 'event': 'view_product', 'product_id': 'prod123'},
        {'user_id': 'user1', 'event': 'add_to_cart', 'product_id': 'prod123'},
        {'user_id': 'user3', 'event': 'login', 'page': 'home'},
        {'user_id': 'user2', 'event': 'purchase', 'order_id': 'order456'},
    ]
    
    try:
        print(f"\nSending user events to topic: {topic}")
        
        for event in events:
            # Add timestamp to event
            event['timestamp'] = datetime.now().isoformat()
            
            # Use user_id as key for partitioning (keeps user events in order)
            key = event['user_id']
            
            future = producer.send(topic, key=key, value=event)
            record_metadata = future.get(timeout=10)
            
            print(f"Sent event: {event['event']} for {key} -> partition={record_metadata.partition}")
            
            time.sleep(0.5)
            
    except Exception as e:
        print(f"Error sending user events: {e}")
    finally:
        producer.flush()
        producer.close()
        print("User events producer closed successfully")

if __name__ == "__main__":
    print("=== Kafka Producer Examples ===")
    print("Make sure Kafka is running before executing this script!")
    print("1. Start Zookeeper: zookeeper-server-start.sh ~/kafka/config/zookeeper.properties")
    print("2. Start Kafka: kafka-server-start.sh ~/kafka/config/server.properties")
    print("3. Create topics (optional - they'll be auto-created):")
    print("   kafka-topics.sh --create --topic learning-topic --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1")
    print("   kafka-topics.sh --create --topic user-events --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1")
    print()
    
    try:
        # Send simple messages
        send_simple_messages()
        
        # Wait a bit between examples
        time.sleep(2)
        
        # Send user events
        send_user_events()
        
    except KeyboardInterrupt:
        print("\nStopped by user")
    except Exception as e:
        print(f"Error: {e}")
        print("Make sure Kafka is running on localhost:9092")