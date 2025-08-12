#!/usr/bin/env python3
"""
Kafka Setup and Quick Start Script
This script helps you set up Kafka topics and test the basic functionality.
"""

import subprocess
import time
import sys
import os
from kafka.admin import KafkaAdminClient, NewTopic
from kafka import KafkaProducer, KafkaConsumer
import json

def run_command(command, description=""):
    """Run a shell command and return the result"""
    if description:
        print(f"Running: {description}")
    
    try:
        result = subprocess.run(command, shell=True, capture_output=True, text=True)
        if result.returncode == 0:
            print(f"✓ Success: {description}")
            if result.stdout.strip():
                print(f"Output: {result.stdout.strip()}")
        else:
            print(f"✗ Failed: {description}")
            print(f"Error: {result.stderr.strip()}")
        return result.returncode == 0
    except Exception as e:
        print(f"✗ Exception running command: {e}")
        return False

def check_kafka_running():
    """Check if Kafka is running"""
    print("Checking if Kafka is running...")
    
    try:
        admin_client = KafkaAdminClient(
            bootstrap_servers=['localhost:9092'],
            request_timeout_ms=5000
        )
        
        # Try to list topics to test connection
        topics = admin_client.list_topics()
        admin_client.close()
        print("✓ Kafka is running and accessible")
        return True
        
    except Exception as e:
        print(f"✗ Kafka is not running or not accessible: {e}")
        return False

def start_kafka_services():
    """Start Zookeeper and Kafka services"""
    print("=== Starting Kafka Services ===")
    
    # Check if services are already running
    if check_kafka_running():
        print("Kafka is already running!")
        return True
    
    print("Starting Zookeeper...")
    print("Note: This will start Zookeeper in the background.")
    print("You can stop it later with: pkill -f zookeeper")
    
    # Start Zookeeper in background
    zk_command = "nohup zookeeper-server-start.sh ~/kafka/config/zookeeper.properties > /tmp/zookeeper.log 2>&1 &"
    if not run_command(zk_command, "Starting Zookeeper"):
        return False
    
    # Wait for Zookeeper to start
    print("Waiting for Zookeeper to start...")
    time.sleep(5)
    
    print("Starting Kafka server...")
    print("Note: This will start Kafka in the background.")
    print("You can stop it later with: pkill -f kafka")
    
    # Start Kafka in background
    kafka_command = "nohup kafka-server-start.sh ~/kafka/config/server.properties > /tmp/kafka.log 2>&1 &"
    if not run_command(kafka_command, "Starting Kafka server"):
        return False
    
    # Wait for Kafka to start
    print("Waiting for Kafka to start...")
    time.sleep(10)
    
    # Verify Kafka is running
    return check_kafka_running()

def create_learning_topics():
    """Create topics for learning examples"""
    print("=== Creating Learning Topics ===")
    
    admin_client = KafkaAdminClient(bootstrap_servers=['localhost:9092'])
    
    topics = [
        NewTopic(name='learning-topic', num_partitions=3, replication_factor=1),
        NewTopic(name='user-events', num_partitions=3, replication_factor=1),
        NewTopic(name='consumer-group-demo', num_partitions=3, replication_factor=1),
        NewTopic(name='rebalance-demo', num_partitions=3, replication_factor=1),
    ]
    
    try:
        # Create topics
        fs = admin_client.create_topics(new_topics=topics, validate_only=False)
        
        for topic, f in fs.items():
            try:
                f.result()
                print(f"✓ Created topic: {topic}")
            except Exception as e:
                if "already exists" in str(e).lower():
                    print(f"✓ Topic already exists: {topic}")
                else:
                    print(f"✗ Failed to create topic {topic}: {e}")
                    
    except Exception as e:
        print(f"Error creating topics: {e}")
        return False
    finally:
        admin_client.close()
    
    return True

def test_producer_consumer():
    """Test basic producer and consumer functionality"""
    print("=== Testing Producer and Consumer ===")
    
    topic = 'learning-topic'
    
    # Test Producer
    print("Testing producer...")
    try:
        producer = KafkaProducer(
            bootstrap_servers=['localhost:9092'],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        
        test_message = {
            'message': 'Hello from setup script!',
            'timestamp': time.time()
        }
        
        future = producer.send(topic, test_message)
        record_metadata = future.get(timeout=10)
        
        print(f"✓ Message sent to partition {record_metadata.partition}, offset {record_metadata.offset}")
        
        producer.flush()
        producer.close()
        
    except Exception as e:
        print(f"✗ Producer test failed: {e}")
        return False
    
    # Test Consumer
    print("Testing consumer...")
    try:
        consumer = KafkaConsumer(
            topic,
            bootstrap_servers=['localhost:9092'],
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='latest',
            consumer_timeout_ms=5000
        )
        
        # Send another message to consume
        producer = KafkaProducer(
            bootstrap_servers=['localhost:9092'],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        
        test_message = {
            'message': 'Test message for consumer',
            'timestamp': time.time()
        }
        
        producer.send(topic, test_message)
        producer.flush()
        producer.close()
        
        # Try to consume the message
        messages_received = 0
        for message in consumer:
            print(f"✓ Received message: {message.value}")
            messages_received += 1
            break  # Just test one message
        
        consumer.close()
        
        if messages_received > 0:
            print("✓ Consumer test successful")
        else:
            print("✗ No messages received by consumer")
            return False
            
    except Exception as e:
        print(f"✗ Consumer test failed: {e}")
        return False
    
    return True

def show_next_steps():
    """Show what to do next"""
    print("\n" + "="*60)
    print("🎉 KAFKA SETUP COMPLETE!")
    print("="*60)
    print()
    print("Your Kafka learning environment is ready! Here's what you can do next:")
    print()
    print("1. 📚 Learn with Python examples:")
    print("   python3 python/simple_producer.py")
    print("   python3 python/simple_consumer.py")
    print("   python3 python/consumer_groups.py")
    print("   python3 python/kafka_admin.py")
    print()
    print("2. 🔧 Manage topics manually:")
    print("   kafka-topics.sh --list --bootstrap-server localhost:9092")
    print("   kafka-topics.sh --describe --topic learning-topic --bootstrap-server localhost:9092")
    print()
    print("3. 📊 Monitor with console tools:")
    print("   kafka-console-producer.sh --topic learning-topic --bootstrap-server localhost:9092")
    print("   kafka-console-consumer.sh --topic learning-topic --bootstrap-server localhost:9092 --from-beginning")
    print()
    print("4. 🛑 Stop services when done:")
    print("   pkill -f kafka")
    print("   pkill -f zookeeper")
    print()
    print("📁 Log files are in /tmp/kafka.log and /tmp/zookeeper.log")
    print()

def install_python_dependencies():
    """Install required Python packages"""
    print("=== Installing Python Dependencies ===")
    
    # Check if requirements.txt exists
    if not os.path.exists('requirements.txt'):
        print("✗ requirements.txt not found")
        return False
    
    # Install dependencies
    command = f"{sys.executable} -m pip install -r requirements.txt"
    return run_command(command, "Installing Python packages")

def main():
    """Main setup function"""
    print("🚀 Kafka Learning Project Setup")
    print("="*40)
    print()
    
    # Step 1: Install Python dependencies
    if not install_python_dependencies():
        print("Failed to install Python dependencies. Please install manually:")
        print("pip install kafka-python confluent-kafka")
        return
    
    # Step 2: Start Kafka services
    if not start_kafka_services():
        print("Failed to start Kafka services. Please start them manually:")
        print("1. zookeeper-server-start.sh ~/kafka/config/zookeeper.properties")
        print("2. kafka-server-start.sh ~/kafka/config/server.properties")
        return
    
    # Step 3: Create learning topics
    if not create_learning_topics():
        print("Failed to create topics, but you can create them manually later.")
    
    # Step 4: Test basic functionality
    if not test_producer_consumer():
        print("Basic test failed, but setup might still work.")
    
    # Step 5: Show next steps
    show_next_steps()

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nSetup interrupted by user.")
    except Exception as e:
        print(f"Setup failed with error: {e}")
        print("Please check the logs and try manual setup.")