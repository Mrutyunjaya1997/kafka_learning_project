# Kafka Learning Project 🚀

A comprehensive collection of Python examples to learn Apache Kafka fundamentals through hands-on practice.

## 📋 Prerequisites

- ✅ Java 17+ (already installed)
- ✅ Apache Kafka 3.9.1 (already installed)
- ✅ Python 3.12+ with kafka-python and confluent-kafka (already installed)

## 🚀 Quick Start

### 1. Start Kafka Services

```bash
# Start Zookeeper (in background)
nohup zookeeper-server-start.sh ~/kafka/config/zookeeper.properties > /tmp/zookeeper.log 2>&1 &

# Start Kafka Server (in background)
nohup kafka-server-start.sh ~/kafka/config/server.properties > /tmp/kafka.log 2>&1 &

# Wait a few seconds for services to start
sleep 10
```

### 2. Run the Setup Script (Recommended)

```bash
python3 python/setup_kafka.py
```

This script will:
- ✅ Install Python dependencies
- ✅ Start Kafka services
- ✅ Create learning topics
- ✅ Test basic functionality
- ✅ Show you what to do next

### 3. Or Set Up Manually

```bash
# Install Python dependencies
pip install -r requirements.txt

# Create learning topics
kafka-topics.sh --create --topic learning-topic --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
kafka-topics.sh --create --topic user-events --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
kafka-topics.sh --create --topic consumer-group-demo --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
```

## 📚 Learning Examples

### 1. Basic Producer & Consumer
Start with the fundamentals:

```bash
# Terminal 1: Run the producer
python3 python/simple_producer.py

# Terminal 2: Run the consumer
python3 python/simple_consumer.py
```

**What you'll learn:**
- How to send messages to Kafka topics
- Message serialization (JSON)
- Partitioning with keys
- Basic consumer configuration
- Offset management

### 2. Consumer Groups
Learn how multiple consumers work together:

```bash
python3 python/consumer_groups.py
```

**What you'll learn:**
- Consumer group coordination
- Partition assignment
- Load balancing across consumers
- Rebalancing when consumers join/leave

### 3. Admin Operations
Manage Kafka programmatically:

```bash
python3 python/kafka_admin.py
```

**What you'll learn:**
- Creating and deleting topics
- Managing partitions
- Topic configuration
- Monitoring offsets
- Consumer group management

## 🛠️ Manual Kafka Commands

### Topic Management
```bash
# List all topics
kafka-topics.sh --list --bootstrap-server localhost:9092

# Describe a topic
kafka-topics.sh --describe --topic learning-topic --bootstrap-server localhost:9092

# Delete a topic
kafka-topics.sh --delete --topic unwanted-topic --bootstrap-server localhost:9092
```

### Console Producer/Consumer
```bash
# Send messages manually
kafka-console-producer.sh --topic learning-topic --bootstrap-server localhost:9092

# Consume messages manually
kafka-console-consumer.sh --topic learning-topic --bootstrap-server localhost:9092 --from-beginning

# Consumer with key display
kafka-console-consumer.sh --topic learning-topic --bootstrap-server localhost:9092 --property print.key=true --property key.separator=":"
```

### Consumer Groups
```bash
# List consumer groups
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list

# Describe a consumer group
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group learning-group
```

## 📖 Learning Path

1. **Start Here**: `python/simple_producer.py` and `python/simple_consumer.py`
   - Understand basic message flow
   - Learn about topics, partitions, and offsets

2. **Consumer Groups**: `python/consumer_groups.py`
   - See how multiple consumers share work
   - Understand rebalancing

3. **Administration**: `python/kafka_admin.py`
   - Learn to manage Kafka programmatically
   - Monitor your Kafka cluster

4. **Experiment**: Use console tools to explore
   - Try different configurations
   - Create your own topics and test scenarios

## 🔧 Key Concepts Covered

- **Topics & Partitions**: How data is organized
- **Producers**: Sending messages with different strategies
- **Consumers**: Reading messages individually and in groups
- **Serialization**: JSON encoding/decoding
- **Partitioning**: Using keys to control message distribution
- **Offset Management**: Controlling where consumers start reading
- **Consumer Groups**: Scaling message processing
- **Rebalancing**: How Kafka handles consumer changes
- **Admin Operations**: Managing Kafka programmatically

## 🛑 Stopping Services

When you're done learning:

```bash
# Stop Kafka
pkill -f kafka

# Stop Zookeeper
pkill -f zookeeper

# Check logs if needed
tail -f /tmp/kafka.log
tail -f /tmp/zookeeper.log
```

## 🐛 Troubleshooting

### Kafka Won't Start
- Check if ports 2181 (Zookeeper) and 9092 (Kafka) are free
- Look at logs: `tail -f /tmp/kafka.log` and `tail -f /tmp/zookeeper.log`

### Connection Refused
- Make sure both Zookeeper and Kafka are running
- Wait a few seconds after starting services

### Topics Not Found
- Create topics manually or run `python3 python/setup_kafka.py`

### Python Import Errors
- Install dependencies: `pip install -r requirements.txt`

## 🎯 Next Steps

After mastering these basics, explore:
- **Kafka Streams** for stream processing
- **Schema Registry** for data governance
- **Kafka Connect** for integrating with other systems
- **Production configurations** for real-world deployments

Happy learning! 🎉