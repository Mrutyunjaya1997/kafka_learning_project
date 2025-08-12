#!/usr/bin/env python3
"""
Demo Kafka Consumer using confluent-kafka
"""

from confluent_kafka import Consumer, KafkaError
import json

def create_consumer():
    """Create and configure a Kafka consumer"""
    config = {
        'bootstrap.servers': 'localhost:9092',
        'group.id': 'demo-consumer-group',
        'auto.offset.reset': 'earliest',
        'client.id': 'demo-consumer'
    }
    return Consumer(config)

def consume_messages():
    """Consume messages from Kafka"""
    consumer = create_consumer()
    topic = 'learning-topic'
    
    try:
        # Subscribe to topic
        consumer.subscribe([topic])
        print(f"Subscribed to topic: {topic}")
        print("Waiting for messages... (Press Ctrl+C to stop)")
        
        message_count = 0
        while True:
            # Poll for messages
            msg = consumer.poll(timeout=1.0)
            
            if msg is None:
                continue
                
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    print(f'End of partition reached {msg.topic()} [{msg.partition()}] at offset {msg.offset()}')
                else:
                    print(f'Error: {msg.error()}')
                continue
            
            # Process message
            try:
                key = msg.key().decode('utf-8') if msg.key() else None
                value = json.loads(msg.value().decode('utf-8'))
                
                message_count += 1
                print(f"\n--- Message {message_count} ---")
                print(f"Key: {key}")
                print(f"Value: {value}")
                print(f"Partition: {msg.partition()}, Offset: {msg.offset()}")
                
            except json.JSONDecodeError:
                print(f"Non-JSON message: {msg.value().decode('utf-8')}")
            except Exception as e:
                print(f"Error processing message: {e}")
                
    except KeyboardInterrupt:
        print(f"\nStopped by user. Processed {message_count} messages.")
    except Exception as e:
        print(f"Error: {e}")
    finally:
        consumer.close()
        print("Consumer closed.")

if __name__ == "__main__":
    print("=== Demo Kafka Consumer ===")
    consume_messages()