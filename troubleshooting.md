# Troubleshooting Guide

## Overview

This guide provides solutions to common issues encountered when deploying and running the credit card fraud detection system with Confluent Kafka.

---

## Table of Contents

1. [Kafka Issues](#kafka-issues)
2. [ZooKeeper Issues](#zookeeper-issues)
3. [Producer Issues](#producer-issues)
4. [Consumer Issues](#consumer-issues)
5. [Network Issues](#network-issues)
6. [Performance Issues](#performance-issues)
7. [Data Issues](#data-issues)
8. [Security Issues](#security-issues)
9. [Monitoring Issues](#monitoring-issues)
10. [Common Error Messages](#common-error-messages)

---

## Kafka Issues

### Issue: Kafka Won't Start

**Symptoms:**
- Kafka process fails to start
- Error in logs: "Unable to start AdminManager"
- Port 9092 not listening

**Diagnosis:**

```bash
# Check if Kafka is running
ps aux | grep kafka | grep -v grep

# Check Kafka logs
tail -f /var/log/kafka/server.log

# Check if port is in use
netstat -tuln | grep 9092
lsof -i :9092
```

**Solutions:**

1. **ZooKeeper not running:**
```bash
# Start ZooKeeper first
zookeeper-server-start -daemon /etc/kafka/zookeeper.properties
sleep 10

# Then start Kafka
kafka-server-start -daemon /etc/kafka/server.properties
```

2. **Port already in use:**
```bash
# Find process using port 9092
lsof -i :9092

# Kill the process
kill -9 <PID>

# Or change Kafka port in server.properties
listeners=PLAINTEXT://localhost:9093
```

3. **Insufficient memory:**
```bash
# Check available memory
free -h

# Reduce Kafka heap size in kafka-server-start
export KAFKA_HEAP_OPTS="-Xmx1G -Xms1G"
kafka-server-start /etc/kafka/server.properties
```

4. **Java version mismatch:**
```bash
# Check Java version (must be 17+)
java -version

# Install Java 17
sudo yum install -y java-17-openjdk

# Set JAVA_HOME
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk
```

5. **Disk space full:**
```bash
# Check disk space
df -h

# Clean old logs
kafka-configs --bootstrap-server localhost:9092 \
  --entity-type topics \
  --entity-name card-transactions \
  --alter \
  --add-config retention.ms=86400000  # 1 day
```

---

### Issue: Kafka Broker Keeps Restarting

**Symptoms:**
- Broker starts then crashes
- Continuous restart loop
- Error: "OutOfMemoryError"

**Diagnosis:**

```bash
# Check system resources
top
free -h
df -h

# Check Kafka logs for errors
grep -i error /var/log/kafka/server.log
grep -i "out of memory" /var/log/kafka/server.log
```

**Solutions:**

1. **Increase heap size:**
```bash
# Edit kafka-server-start script
export KAFKA_HEAP_OPTS="-Xmx4G -Xms4G"
```

2. **Reduce number of partitions:**
```bash
# Check partition count
kafka-topics --bootstrap-server localhost:9092 --describe

# Reduce partitions for new topics
num.partitions=1
```

3. **Check for corrupted logs:**
```bash
# Stop Kafka
systemctl stop confluent-kafka

# Check log directory
ls -lh /var/lib/kafka/logs/

# Remove corrupted segments (CAUTION: data loss)
rm -rf /var/lib/kafka/logs/card-transactions-*

# Restart Kafka
systemctl start confluent-kafka
```

---

### Issue: Topic Not Found

**Symptoms:**
- Error: "Topic 'card-transactions' not found"
- Producer/consumer can't find topic

**Diagnosis:**

```bash
# List all topics
kafka-topics --bootstrap-server localhost:9092 --list

# Check if auto-create is enabled
grep auto.create.topics.enable /etc/kafka/server.properties
```

**Solutions:**

1. **Create topic manually:**
```bash
kafka-topics --bootstrap-server localhost:9092 \
  --create \
  --topic card-transactions \
  --partitions 3 \
  --replication-factor 1
```

2. **Enable auto-create (not recommended for production):**
```bash
# Edit server.properties
auto.create.topics.enable=true

# Restart Kafka
systemctl restart confluent-kafka
```

---

## ZooKeeper Issues

### Issue: ZooKeeper Won't Start

**Symptoms:**
- ZooKeeper fails to start
- Port 2181 not listening
- Error: "Unable to read additional data from client"

**Diagnosis:**

```bash
# Check if ZooKeeper is running
ps aux | grep zookeeper | grep -v grep

# Check ZooKeeper logs
tail -f /var/log/zookeeper/zookeeper.log

# Check port
netstat -tuln | grep 2181
```

**Solutions:**

1. **Port conflict:**
```bash
# Find process using port 2181
lsof -i :2181

# Kill the process
kill -9 <PID>

# Or change ZooKeeper port
clientPort=2182
```

2. **Corrupted data directory:**
```bash
# Stop ZooKeeper
systemctl stop confluent-zookeeper

# Backup and clear data
mv /tmp/zookeeper /tmp/zookeeper.backup
mkdir /tmp/zookeeper

# Restart ZooKeeper
systemctl start confluent-zookeeper
```

3. **Incorrect myid file:**
```bash
# Check myid file
cat /var/lib/zookeeper/myid

# Should contain only the server ID (1, 2, or 3)
echo "1" > /var/lib/zookeeper/myid
```

---

### Issue: ZooKeeper Cluster Not Forming

**Symptoms:**
- ZooKeeper nodes can't connect to each other
- Error: "Connection refused"
- Cluster status shows nodes as down

**Diagnosis:**

```bash
# Check ZooKeeper status
echo stat | nc localhost 2181

# Check connectivity between nodes
telnet zk1 2181
telnet zk2 2181
telnet zk3 2181
```

**Solutions:**

1. **Firewall blocking ports:**
```bash
# Open ZooKeeper ports
sudo firewall-cmd --permanent --add-port=2181/tcp
sudo firewall-cmd --permanent --add-port=2888/tcp
sudo firewall-cmd --permanent --add-port=3888/tcp
sudo firewall-cmd --reload
```

2. **Incorrect server configuration:**
```bash
# Verify zookeeper.properties on all nodes
cat /etc/kafka/zookeeper.properties

# Should have all servers listed
server.1=zk1:2888:3888
server.2=zk2:2888:3888
server.3=zk3:2888:3888
```

3. **Time synchronization issues:**
```bash
# Install and enable NTP
sudo yum install -y chrony
sudo systemctl start chronyd
sudo systemctl enable chronyd

# Check time sync
chronyc tracking
```

---

## Producer Issues

### Issue: Producer Can't Connect to Kafka

**Symptoms:**
- Error: "Connection to node -1 could not be established"
- Error: "Failed to resolve 'localhost:9092'"
- Producer hangs on startup

**Diagnosis:**

```bash
# Test Kafka connectivity
telnet localhost 9092

# Check if Kafka is running
ps aux | grep kafka

# Check Kafka logs
tail -f /var/log/kafka/server.log
```

**Solutions:**

1. **Kafka not running:**
```bash
# Start Kafka
kafka-server-start -daemon /etc/kafka/server.properties

# Verify it's running
netstat -tuln | grep 9092
```

2. **Wrong bootstrap server:**
```python
# Update producer configuration
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'  # Correct
# Not: 'kafka:9092' or '127.0.0.1:9092'
```

3. **Network/firewall issue:**
```bash
# Check firewall
sudo firewall-cmd --list-all

# Open Kafka port
sudo firewall-cmd --permanent --add-port=9092/tcp
sudo firewall-cmd --reload
```

---

### Issue: Producer Module Not Found

**Symptoms:**
- Error: "ModuleNotFoundError: No module named 'confluent_kafka'"
- Import error when running producer

**Diagnosis:**

```bash
# Check if module is installed
pip3 list | grep confluent

# Check Python version
python3 --version
```

**Solutions:**

1. **Install confluent-kafka:**
```bash
# Install with pip3
pip3 install confluent-kafka

# Or with sudo
sudo pip3 install confluent-kafka

# Verify installation
python3 -c "from confluent_kafka import Producer; print('OK')"
```

2. **Wrong Python version:**
```bash
# Check which Python is being used
which python3

# Install for specific Python version
python3.9 -m pip install confluent-kafka
```

3. **Virtual environment issue:**
```bash
# Create virtual environment
python3 -m venv venv
source venv/bin/activate

# Install in virtual environment
pip install confluent-kafka
```

---

### Issue: Messages Not Being Produced

**Symptoms:**
- Producer runs but no messages in topic
- No errors shown
- Consumer receives nothing

**Diagnosis:**

```bash
# Check if messages are in topic
kafka-console-consumer --bootstrap-server localhost:9092 \
  --topic card-transactions \
  --from-beginning \
  --max-messages 10

# Check topic offset
kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list localhost:9092 \
  --topic card-transactions
```

**Solutions:**

1. **Producer not calling flush:**
```python
# Add flush before exit
producer.flush()
```

2. **Wrong topic name:**
```python
# Verify topic name matches
KAFKA_TOPIC = 'card-transactions'  # Must match created topic
```

3. **Producer timeout:**
```python
# Increase timeout
producer.poll(timeout=5.0)  # Wait longer for delivery
```

---

## Consumer Issues

### Issue: Consumer Not Receiving Messages

**Symptoms:**
- Consumer runs but shows no messages
- No errors displayed
- Messages exist in topic

**Diagnosis:**

```bash
# Check if messages exist
kafka-console-consumer --bootstrap-server localhost:9092 \
  --topic card-transactions \
  --from-beginning

# Check consumer group status
kafka-consumer-groups --bootstrap-server localhost:9092 \
  --describe \
  --group card-transaction-consumer-group
```

**Solutions:**

1. **Consumer offset at end:**
```bash
# Reset consumer offset to beginning
kafka-consumer-groups --bootstrap-server localhost:9092 \
  --group card-transaction-consumer-group \
  --reset-offsets \
  --to-earliest \
  --topic card-transactions \
  --execute
```

2. **Wrong consumer group:**
```python
# Use unique consumer group
consumer_config = {
    'group.id': 'card-transaction-consumer-group-v2'
}
```

3. **Consumer not polling:**
```python
# Ensure consumer is polling
while True:
    msg = consumer.poll(timeout=1.0)  # Must poll regularly
    if msg is not None:
        # Process message
```

---

### Issue: Consumer Lag Increasing

**Symptoms:**
- Consumer falling behind producer
- Lag increasing over time
- Messages delayed

**Diagnosis:**

```bash
# Check consumer lag
kafka-consumer-groups --bootstrap-server localhost:9092 \
  --describe \
  --group card-transaction-consumer-group

# Monitor lag over time
watch -n 5 'kafka-consumer-groups --bootstrap-server localhost:9092 \
  --describe --group card-transaction-consumer-group'
```

**Solutions:**

1. **Increase consumer instances:**
```bash
# Run multiple consumers in same group
python3 card_transaction_consumer.py &
python3 card_transaction_consumer.py &
python3 card_transaction_consumer.py &
```

2. **Optimize consumer processing:**
```python
# Batch processing
messages = []
for i in range(100):
    msg = consumer.poll(timeout=0.1)
    if msg:
        messages.append(msg)
# Process batch
```

3. **Increase fetch size:**
```python
consumer_config = {
    'fetch.min.bytes': 10240,
    'fetch.max.wait.ms': 500
}
```

---

## Network Issues

### Issue: Connection Timeout

**Symptoms:**
- Error: "Connection timed out"
- Error: "Request timed out"
- Intermittent connectivity

**Diagnosis:**

```bash
# Test network connectivity
ping kafka-broker
telnet kafka-broker 9092

# Check network latency
ping -c 10 kafka-broker

# Check for packet loss
mtr kafka-broker
```

**Solutions:**

1. **Increase timeout:**
```python
producer_config = {
    'request.timeout.ms': 30000,
    'socket.timeout.ms': 60000
}
```

2. **Check DNS resolution:**
```bash
# Test DNS
nslookup kafka-broker
dig kafka-broker

# Use IP address instead
KAFKA_BOOTSTRAP_SERVERS = '10.0.1.10:9092'
```

3. **Network congestion:**
```bash
# Check network statistics
netstat -s | grep -i retrans

# Increase buffer sizes
net.core.rmem_max = 134217728
net.core.wmem_max = 134217728
```

---

## Performance Issues

### Issue: Low Throughput

**Symptoms:**
- Producer sending < 1000 msg/sec
- Consumer processing slowly
- High latency

**Diagnosis:**

```bash
# Test producer performance
kafka-producer-perf-test --topic card-transactions \
  --num-records 100000 \
  --record-size 1000 \
  --throughput -1 \
  --producer-props bootstrap.servers=localhost:9092

# Test consumer performance
kafka-consumer-perf-test --bootstrap-server localhost:9092 \
  --topic card-transactions \
  --messages 100000
```

**Solutions:**

1. **Enable compression:**
```python
producer_config = {
    'compression.type': 'lz4'
}
```

2. **Batch messages:**
```python
producer_config = {
    'batch.size': 16384,
    'linger.ms': 10
}
```

3. **Increase partitions:**
```bash
kafka-topics --bootstrap-server localhost:9092 \
  --alter \
  --topic card-transactions \
  --partitions 9
```

4. **Tune OS parameters:**
```bash
# Increase file descriptors
ulimit -n 100000

# Tune network buffers
sysctl -w net.core.rmem_max=134217728
sysctl -w net.core.wmem_max=134217728
```

---

### Issue: High CPU Usage

**Symptoms:**
- Kafka broker using 100% CPU
- System slow/unresponsive
- High load average

**Diagnosis:**

```bash
# Check CPU usage
top
htop

# Check Kafka threads
ps -eLf | grep kafka | wc -l

# Check for hot threads
jstack <kafka-pid> | grep -A 10 "runnable"
```

**Solutions:**

1. **Reduce thread count:**
```properties
# In server.properties
num.network.threads=4
num.io.threads=8
```

2. **Limit connections:**
```properties
max.connections.per.ip=100
```

3. **Enable compression:**
```properties
compression.type=lz4
```

---

## Data Issues

### Issue: Message Loss

**Symptoms:**
- Messages sent but not received
- Gaps in message sequence
- Data inconsistency

**Diagnosis:**

```bash
# Check topic retention
kafka-topics --bootstrap-server localhost:9092 \
  --describe \
  --topic card-transactions

# Check for under-replicated partitions
kafka-topics --bootstrap-server localhost:9092 \
  --describe \
  --under-replicated-partitions
```

**Solutions:**

1. **Increase replication:**
```bash
kafka-topics --bootstrap-server localhost:9092 \
  --alter \
  --topic card-transactions \
  --replication-factor 3
```

2. **Enable acks=all:**
```python
producer_config = {
    'acks': 'all',
    'retries': 3
}
```

3. **Increase retention:**
```bash
kafka-configs --bootstrap-server localhost:9092 \
  --entity-type topics \
  --entity-name card-transactions \
  --alter \
  --add-config retention.ms=604800000  # 7 days
```

---

### Issue: Duplicate Messages

**Symptoms:**
- Same message received multiple times
- Duplicate transaction IDs
- Data duplication

**Diagnosis:**

```bash
# Check consumer offset commits
kafka-consumer-groups --bootstrap-server localhost:9092 \
  --describe \
  --group card-transaction-consumer-group
```

**Solutions:**

1. **Enable idempotence:**
```python
producer_config = {
    'enable.idempotence': True
}
```

2. **Manual offset commit:**
```python
consumer_config = {
    'enable.auto.commit': False
}

# Commit after processing
consumer.commit()
```

3. **Deduplication logic:**
```python
seen_ids = set()
if transaction_id not in seen_ids:
    process_transaction()
    seen_ids.add(transaction_id)
```

---

## Security Issues

### Issue: Authentication Failed

**Symptoms:**
- Error: "Authentication failed"
- Error: "SASL authentication failed"
- Connection rejected

**Diagnosis:**

```bash
# Test connection
kafka-broker-api-versions --bootstrap-server localhost:9092

# Check SASL configuration
grep -i sasl /etc/kafka/server.properties
```

**Solutions:**

1. **Verify credentials:**
```python
producer_config = {
    'security.protocol': 'SASL_SSL',
    'sasl.mechanism': 'PLAIN',
    'sasl.username': 'producer',
    'sasl.password': 'producer-secret'
}
```

2. **Check SSL certificates:**
```bash
# Verify certificate
openssl s_client -connect kafka:9093

# Check keystore
keytool -list -v -keystore kafka.server.keystore.jks
```

---

## Monitoring Issues

### Issue: Metrics Not Available

**Symptoms:**
- JMX metrics not accessible
- Prometheus not scraping
- Grafana shows no data

**Diagnosis:**

```bash
# Check JMX port
netstat -tuln | grep 9101

# Test JMX connection
jconsole localhost:9101
```

**Solutions:**

1. **Enable JMX:**
```bash
export KAFKA_JMX_OPTS="-Dcom.sun.management.jmxremote \
  -Dcom.sun.management.jmxremote.port=9101 \
  -Dcom.sun.management.jmxremote.authenticate=false \
  -Dcom.sun.management.jmxremote.ssl=false"
```

2. **Install JMX exporter:**
```bash
# Download JMX exporter
wget https://repo1.maven.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/0.17.0/jmx_prometheus_javaagent-0.17.0.jar

# Add to Kafka startup
export KAFKA_OPTS="-javaagent:/path/to/jmx_prometheus_javaagent-0.17.0.jar=7071:/path/to/kafka-config.yml"
```

---

## Common Error Messages

### "java.lang.OutOfMemoryError: Java heap space"

**Solution:**
```bash
export KAFKA_HEAP_OPTS="-Xmx4G -Xms4G"
```

### "org.apache.kafka.common.errors.TimeoutException"

**Solution:**
```python
producer_config = {
    'request.timeout.ms': 60000
}
```

### "org.apache.kafka.common.errors.NotLeaderForPartitionException"

**Solution:**
```bash
# Wait for leader election
sleep 10

# Or restart Kafka
systemctl restart confluent-kafka
```

### "Connection to node -1 could not be established"

**Solution:**
```bash
# Check Kafka is running
systemctl status confluent-kafka

# Check advertised.listeners
grep advertised.listeners /etc/kafka/server.properties
```

---

## Getting Help

### Collect Diagnostic Information

```bash
# System information
uname -a
cat /etc/redhat-release

# Java version
java -version

# Kafka version
kafka-broker-api-versions --bootstrap-server localhost:9092 | head -1

# Kafka logs
tail -100 /var/log/kafka/server.log

# ZooKeeper logs
tail -100 /var/log/zookeeper/zookeeper.log

# System resources
free -h
df -h
top -b -n 1 | head -20

# Network
netstat -tuln | grep -E '2181|9092'
```

### Support Resources

- [Confluent Community Forum](https://forum.confluent.io/)
- [Apache Kafka Mailing Lists](https://kafka.apache.org/contact)
- [Stack Overflow - Kafka Tag](https://stackoverflow.com/questions/tagged/apache-kafka)
- [GitHub Issues](https://github.com/confluentinc/confluent-kafka-python/issues)

---

## Conclusion

This troubleshooting guide covers the most common issues encountered with Confluent Kafka deployments. For issues not covered here, consult the official Confluent documentation or reach out to the community forums.

Remember to:
- ✅ Check logs first
- ✅ Verify configurations
- ✅ Test connectivity
- ✅ Monitor resources
- ✅ Keep backups

For additional documentation:
- [Architecture Guide](architecture.md)
- [Deployment Guide](deployment.md)
- [Case Study](../CASE_STUDY.md)