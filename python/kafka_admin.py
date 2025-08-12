#!/usr/bin/env python3
"""
Kafka Admin Operations Example
This script demonstrates how to manage Kafka topics, partitions, and configurations.
"""

from kafka.admin import KafkaAdminClient, ConfigResource, ConfigResourceType
from kafka.admin.config_resource import ConfigResource
from kafka.admin.new_topic import NewTopic
from kafka.admin.new_partitions import NewPartitions
from kafka import KafkaConsumer
import time

def create_admin_client():
    """Create a Kafka admin client"""
    return KafkaAdminClient(
        bootstrap_servers=['localhost:9092'],
        client_id='kafka_admin_example'
    )

def create_topics():
    """Create sample topics with different configurations"""
    admin_client = create_admin_client()
    
    # Define topics to create
    topics = [
        NewTopic(
            name='learning-basic',
            num_partitions=1,
            replication_factor=1,
            topic_configs={
                'retention.ms': '86400000',  # 1 day retention
                'cleanup.policy': 'delete'
            }
        ),
        NewTopic(
            name='learning-partitioned',
            num_partitions=3,
            replication_factor=1,
            topic_configs={
                'retention.ms': '604800000',  # 1 week retention
                'cleanup.policy': 'delete'
            }
        ),
        NewTopic(
            name='learning-compacted',
            num_partitions=2,
            replication_factor=1,
            topic_configs={
                'cleanup.policy': 'compact',
                'min.cleanable.dirty.ratio': '0.1'
            }
        )
    ]
    
    try:
        # Create topics
        fs = admin_client.create_topics(new_topics=topics, validate_only=False)
        
        # Wait for each topic creation to complete
        for topic, f in fs.items():
            try:
                f.result()  # The result itself is None
                print(f"Topic '{topic}' created successfully")
            except Exception as e:
                print(f"Failed to create topic '{topic}': {e}")
                
    except Exception as e:
        print(f"Error creating topics: {e}")
    finally:
        admin_client.close()

def list_topics():
    """List all topics and their metadata"""
    admin_client = create_admin_client()
    
    try:
        # Get topic metadata
        metadata = admin_client.describe_topics()
        
        print("=== Available Topics ===")
        for topic_name, topic_metadata in metadata.items():
            print(f"\nTopic: {topic_name}")
            print(f"  Partitions: {len(topic_metadata.partitions)}")
            
            for partition_id, partition_metadata in topic_metadata.partitions.items():
                print(f"    Partition {partition_id}:")
                print(f"      Leader: {partition_metadata.leader}")
                print(f"      Replicas: {partition_metadata.replicas}")
                print(f"      ISR: {partition_metadata.isr}")
                
    except Exception as e:
        print(f"Error listing topics: {e}")
    finally:
        admin_client.close()

def describe_topic_configs(topic_name):
    """Describe configuration for a specific topic"""
    admin_client = create_admin_client()
    
    try:
        # Create config resource for the topic
        resource = ConfigResource(ConfigResourceType.TOPIC, topic_name)
        
        # Describe configurations
        configs = admin_client.describe_configs(config_resources=[resource])
        
        print(f"=== Configuration for Topic: {topic_name} ===")
        for resource, config in configs.items():
            for config_name, config_entry in config.items():
                print(f"  {config_name}: {config_entry.value}")
                if config_entry.is_default:
                    print(f"    (default)")
                else:
                    print(f"    (configured)")
                    
    except Exception as e:
        print(f"Error describing topic config: {e}")
    finally:
        admin_client.close()

def add_partitions_to_topic(topic_name, total_partitions):
    """Add more partitions to an existing topic"""
    admin_client = create_admin_client()
    
    try:
        # Define partition updates
        partition_update = {topic_name: NewPartitions(total_count=total_partitions)}
        
        # Update partitions
        fs = admin_client.create_partitions(partition_updates=partition_update)
        
        # Wait for completion
        for topic, f in fs.items():
            try:
                f.result()
                print(f"Successfully updated partitions for topic '{topic}' to {total_partitions}")
            except Exception as e:
                print(f"Failed to update partitions for topic '{topic}': {e}")
                
    except Exception as e:
        print(f"Error updating partitions: {e}")
    finally:
        admin_client.close()

def delete_topics(topic_names):
    """Delete specified topics"""
    admin_client = create_admin_client()
    
    try:
        # Delete topics
        fs = admin_client.delete_topics(topics=topic_names)
        
        # Wait for each deletion to complete
        for topic, f in fs.items():
            try:
                f.result()
                print(f"Topic '{topic}' deleted successfully")
            except Exception as e:
                print(f"Failed to delete topic '{topic}': {e}")
                
    except Exception as e:
        print(f"Error deleting topics: {e}")
    finally:
        admin_client.close()

def get_consumer_group_info():
    """Get information about consumer groups"""
    admin_client = create_admin_client()
    
    try:
        # List consumer groups
        groups = admin_client.list_consumer_groups()
        
        print("=== Consumer Groups ===")
        for group in groups:
            print(f"Group ID: {group.group_id}")
            print(f"  Type: {group.group_type}")
            print(f"  State: {group.state}")
            print()
            
    except Exception as e:
        print(f"Error getting consumer group info: {e}")
    finally:
        admin_client.close()

def monitor_topic_offsets(topic_name):
    """Monitor the latest offsets for a topic"""
    consumer = KafkaConsumer(
        bootstrap_servers=['localhost:9092'],
        consumer_timeout_ms=1000
    )
    
    try:
        # Get topic partitions
        partitions = consumer.partitions_for_topic(topic_name)
        
        if not partitions:
            print(f"Topic '{topic_name}' not found or has no partitions")
            return
        
        print(f"=== Offset Information for Topic: {topic_name} ===")
        
        from kafka import TopicPartition
        
        # Get latest offsets for all partitions
        topic_partitions = [TopicPartition(topic_name, p) for p in partitions]
        
        # Get beginning offsets
        beginning_offsets = consumer.beginning_offsets(topic_partitions)
        
        # Get end offsets
        end_offsets = consumer.end_offsets(topic_partitions)
        
        for tp in topic_partitions:
            beginning = beginning_offsets[tp]
            end = end_offsets[tp]
            messages_count = end - beginning
            
            print(f"Partition {tp.partition}:")
            print(f"  Beginning offset: {beginning}")
            print(f"  End offset: {end}")
            print(f"  Messages count: {messages_count}")
            print()
            
    except Exception as e:
        print(f"Error monitoring offsets: {e}")
    finally:
        consumer.close()

def main():
    """Main function to demonstrate admin operations"""
    print("=== Kafka Admin Operations ===")
    print()
    
    while True:
        print("Choose an operation:")
        print("1. Create sample topics")
        print("2. List all topics")
        print("3. Describe topic configuration")
        print("4. Add partitions to topic")
        print("5. Delete topics")
        print("6. List consumer groups")
        print("7. Monitor topic offsets")
        print("8. Exit")
        
        try:
            choice = input("\nEnter choice (1-8): ").strip()
            
            if choice == '1':
                print("Creating sample topics...")
                create_topics()
                
            elif choice == '2':
                list_topics()
                
            elif choice == '3':
                topic_name = input("Enter topic name: ").strip()
                describe_topic_configs(topic_name)
                
            elif choice == '4':
                topic_name = input("Enter topic name: ").strip()
                partitions = int(input("Enter total number of partitions: ").strip())
                add_partitions_to_topic(topic_name, partitions)
                
            elif choice == '5':
                topics = input("Enter topic names (comma-separated): ").strip().split(',')
                topics = [t.strip() for t in topics if t.strip()]
                if topics:
                    confirm = input(f"Are you sure you want to delete {topics}? (yes/no): ")
                    if confirm.lower() == 'yes':
                        delete_topics(topics)
                    else:
                        print("Deletion cancelled")
                        
            elif choice == '6':
                get_consumer_group_info()
                
            elif choice == '7':
                topic_name = input("Enter topic name: ").strip()
                monitor_topic_offsets(topic_name)
                
            elif choice == '8':
                print("Exiting...")
                break
                
            else:
                print("Invalid choice. Please try again.")
                
            print("\n" + "="*50 + "\n")
            
        except KeyboardInterrupt:
            print("\nExiting...")
            break
        except Exception as e:
            print(f"Error: {e}")

if __name__ == "__main__":
    main()