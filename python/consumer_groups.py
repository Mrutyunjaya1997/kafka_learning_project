#!/usr/bin/env python3
"""
Kafka Consumer Groups Example
This script demonstrates how multiple consumers can work together in a consumer group
to process messages from a topic with multiple partitions.
"""

from kafka import KafkaConsumer
import json
import threading
import time
import signal
import sys

class ConsumerGroupMember:
    """A single consumer that's part of a consumer group"""
    
    def __init__(self, consumer_id, topic, group_id):
        self.consumer_id = consumer_id
        self.topic = topic
        self.group_id = group_id
        self.running = True
        self.message_count = 0
        
        self.consumer = KafkaConsumer(
            topic,
            bootstrap_servers=['localhost:9092'],
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            key_deserializer=lambda k: k.decode('utf-8') if k else None,
            group_id=group_id,
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            consumer_timeout_ms=1000
        )
    
    def start_consuming(self):
        """Start consuming messages"""
        print(f"[Consumer {self.consumer_id}] Starting to consume from topic: {self.topic}")
        
        try:
            while self.running:
                for message in self.consumer:
                    if not self.running:
                        break
                        
                    self.message_count += 1
                    
                    print(f"[Consumer {self.consumer_id}] Message #{self.message_count}:")
                    print(f"  Key: {message.key}")
                    print(f"  Value: {message.value}")
                    print(f"  Partition: {message.partition}")
                    print(f"  Offset: {message.offset}")
                    
                    # Simulate processing time
                    time.sleep(0.5)
                    print(f"[Consumer {self.consumer_id}] Processed message from partition {message.partition}")
                    print("-" * 40)
                    
        except Exception as e:
            print(f"[Consumer {self.consumer_id}] Error: {e}")
        finally:
            self.consumer.close()
            print(f"[Consumer {self.consumer_id}] Closed. Processed {self.message_count} messages total.")
    
    def stop(self):
        """Stop the consumer"""
        self.running = False

def run_consumer_group_demo():
    """Demonstrate consumer groups with multiple consumers"""
    topic = 'consumer-group-demo'
    group_id = 'demo-group'
    num_consumers = 3
    
    print(f"=== Consumer Group Demo ===")
    print(f"Topic: {topic}")
    print(f"Group ID: {group_id}")
    print(f"Number of consumers: {num_consumers}")
    print()
    print("This demo shows how multiple consumers in the same group")
    print("automatically distribute the work across partitions.")
    print()
    print("Before running this demo:")
    print(f"1. Create a topic with multiple partitions:")
    print(f"   kafka-topics.sh --create --topic {topic} --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1")
    print(f"2. Send some messages to the topic using the producer")
    print()
    
    # Create consumer group members
    consumers = []
    threads = []
    
    for i in range(num_consumers):
        consumer = ConsumerGroupMember(f"C{i+1}", topic, group_id)
        consumers.append(consumer)
        
        # Start each consumer in its own thread
        thread = threading.Thread(target=consumer.start_consuming)
        thread.daemon = True
        threads.append(thread)
        thread.start()
    
    try:
        print("Consumer group is running... Press Ctrl+C to stop")
        
        # Keep the main thread alive
        while True:
            time.sleep(1)
            
    except KeyboardInterrupt:
        print("\nStopping consumer group...")
        
        # Stop all consumers
        for consumer in consumers:
            consumer.stop()
        
        # Wait for all threads to finish
        for thread in threads:
            thread.join(timeout=5)
        
        print("All consumers stopped.")

def demonstrate_rebalancing():
    """Show what happens when consumers join/leave a group"""
    topic = 'rebalance-demo'
    group_id = 'rebalance-group'
    
    print(f"=== Consumer Group Rebalancing Demo ===")
    print(f"This demo shows partition rebalancing when consumers join/leave")
    print()
    
    consumers = []
    threads = []
    
    def start_consumer(consumer_id):
        consumer = ConsumerGroupMember(consumer_id, topic, group_id)
        consumers.append(consumer)
        
        thread = threading.Thread(target=consumer.start_consuming)
        thread.daemon = True
        threads.append(thread)
        thread.start()
        
        print(f"Started consumer {consumer_id}")
        return consumer
    
    try:
        # Start with one consumer
        print("Starting with 1 consumer...")
        consumer1 = start_consumer("R1")
        time.sleep(5)
        
        # Add second consumer
        print("\nAdding second consumer (rebalancing will occur)...")
        consumer2 = start_consumer("R2")
        time.sleep(5)
        
        # Add third consumer
        print("\nAdding third consumer (another rebalancing)...")
        consumer3 = start_consumer("R3")
        time.sleep(5)
        
        # Remove one consumer
        print("\nRemoving first consumer (rebalancing again)...")
        consumer1.stop()
        time.sleep(5)
        
        print("\nDemo running... Press Ctrl+C to stop")
        while True:
            time.sleep(1)
            
    except KeyboardInterrupt:
        print("\nStopping rebalancing demo...")
        
        for consumer in consumers:
            consumer.stop()
        
        for thread in threads:
            thread.join(timeout=5)
        
        print("Rebalancing demo stopped.")

if __name__ == "__main__":
    print("=== Kafka Consumer Groups Examples ===")
    print()
    
    print("Choose a demo:")
    print("1. Basic consumer group (3 consumers)")
    print("2. Rebalancing demonstration")
    
    try:
        choice = input("Enter choice (1-2): ").strip()
        
        if choice == '1':
            run_consumer_group_demo()
        elif choice == '2':
            demonstrate_rebalancing()
        else:
            print("Invalid choice. Running basic consumer group demo...")
            run_consumer_group_demo()
            
    except KeyboardInterrupt:
        print("\nExiting...")
    except Exception as e:
        print(f"Error: {e}")
        print("Make sure Kafka is running on localhost:9092")