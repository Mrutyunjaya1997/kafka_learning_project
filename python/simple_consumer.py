#!/usr/bin/env python3
"""
Simple Kafka Consumer Example
This script demonstrates how to consume messages from a Kafka topic.
"""

from kafka import KafkaConsumer
import json
import signal
import sys

def create_consumer(topic, group_id='default-group'):
    """Create and configure a Kafka consumer"""
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=['localhost:9092'],
        # Deserialize values from JSON
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        # Deserialize keys from strings
        key_deserializer=lambda k: k.decode('utf-8') if k else None,
        # Consumer group ID
        group_id=group_id,
        # Start reading from the beginning if no offset is stored
        auto_offset_reset='earliest',
        # Commit offsets automatically
        enable_auto_commit=True,
        auto_commit_interval_ms=1000,
        # How long to wait for messages
        consumer_timeout_ms=1000
    )
    return consumer

def consume_messages(topic='learning-topic', group_id='learning-group'):
    """Consume messages from a Kafka topic"""
    consumer = create_consumer(topic, group_id)
    
    print(f"Starting consumer for topic: {topic}")
    print(f"Consumer group: {group_id}")
    print("Waiting for messages... (Press Ctrl+C to stop)")
    print("-" * 50)
    
    try:
        message_count = 0
        for message in consumer:
            message_count += 1
            
            print(f"Message #{message_count}:")
            print(f"  Key: {message.key}")
            print(f"  Value: {message.value}")
            print(f"  Partition: {message.partition}")
            print(f"  Offset: {message.offset}")
            print(f"  Timestamp: {message.timestamp}")
            print("-" * 30)
            
    except KeyboardInterrupt:
        print(f"\nStopped by user. Consumed {message_count} messages.")
    except Exception as e:
        print(f"Error consuming messages: {e}")
    finally:
        consumer.close()
        print("Consumer closed successfully")

def consume_user_events():
    """Consume user events to demonstrate real-world usage"""
    consumer = create_consumer('user-events', 'user-events-group')
    
    print("Starting user events consumer...")
    print("Waiting for user events... (Press Ctrl+C to stop)")
    print("-" * 50)
    
    try:
        for message in consumer:
            event = message.value
            user_id = message.key
            
            print(f"User Event Received:")
            print(f"  User: {user_id}")
            print(f"  Event: {event.get('event', 'unknown')}")
            print(f"  Timestamp: {event.get('timestamp', 'N/A')}")
            print(f"  Details: {event}")
            print(f"  Partition: {message.partition}, Offset: {message.offset}")
            print("-" * 30)
            
    except KeyboardInterrupt:
        print("\nUser events consumer stopped by user.")
    except Exception as e:
        print(f"Error consuming user events: {e}")
    finally:
        consumer.close()
        print("User events consumer closed successfully")

def consume_with_manual_commit():
    """Demonstrate manual offset management"""
    consumer = KafkaConsumer(
        'learning-topic',
        bootstrap_servers=['localhost:9092'],
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        key_deserializer=lambda k: k.decode('utf-8') if k else None,
        group_id='manual-commit-group',
        auto_offset_reset='earliest',
        enable_auto_commit=False,  # Manual commit
        consumer_timeout_ms=5000
    )
    
    print("Starting consumer with manual commit...")
    print("Processing messages in batches of 3...")
    print("-" * 50)
    
    try:
        batch = []
        for message in consumer:
            batch.append(message)
            
            print(f"Received: {message.value.get('message', 'N/A')} (offset: {message.offset})")
            
            # Process in batches of 3
            if len(batch) >= 3:
                print(f"Processing batch of {len(batch)} messages...")
                
                # Simulate processing
                for msg in batch:
                    # Your processing logic here
                    pass
                
                # Manually commit offsets after successful processing
                consumer.commit()
                print(f"Committed offsets for batch")
                print("-" * 30)
                
                batch = []
        
        # Process remaining messages
        if batch:
            print(f"Processing final batch of {len(batch)} messages...")
            consumer.commit()
            print("Committed final batch")
            
    except KeyboardInterrupt:
        print("\nManual commit consumer stopped by user.")
    except Exception as e:
        print(f"Error in manual commit consumer: {e}")
    finally:
        consumer.close()
        print("Manual commit consumer closed successfully")

def signal_handler(sig, frame):
    """Handle Ctrl+C gracefully"""
    print('\nShutting down consumer...')
    sys.exit(0)

if __name__ == "__main__":
    # Set up signal handler for graceful shutdown
    signal.signal(signal.SIGINT, signal_handler)
    
    print("=== Kafka Consumer Examples ===")
    print("Make sure Kafka is running and you have sent some messages!")
    print("Run the producer first: python3 simple_producer.py")
    print()
    
    # Ask user which consumer to run
    print("Choose a consumer example:")
    print("1. Simple consumer (learning-topic)")
    print("2. User events consumer (user-events)")
    print("3. Manual commit consumer (learning-topic)")
    
    try:
        choice = input("Enter choice (1-3): ").strip()
        
        if choice == '1':
            consume_messages()
        elif choice == '2':
            consume_user_events()
        elif choice == '3':
            consume_with_manual_commit()
        else:
            print("Invalid choice. Running simple consumer...")
            consume_messages()
            
    except KeyboardInterrupt:
        print("\nExiting...")
    except Exception as e:
        print(f"Error: {e}")
        print("Make sure Kafka is running on localhost:9092")