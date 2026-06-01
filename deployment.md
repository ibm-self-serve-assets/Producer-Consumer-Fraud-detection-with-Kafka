# Deployment Guide

## Overview

This guide provides comprehensive instructions for deploying the credit card fraud detection system in various environments.

---

## Table of Contents

1. [Prerequisites](#prerequisites)
2. [Development Environment](#development-environment)
3. [Production Environment](#production-environment)
4. [Cloud Deployment](#cloud-deployment)
5. [Docker Deployment](#docker-deployment)
6. [Kubernetes Deployment](#kubernetes-deployment)
7. [Configuration Management](#configuration-management)
8. [Security Hardening](#security-hardening)
9. [Monitoring Setup](#monitoring-setup)
10. [Backup and Recovery](#backup-and-recovery)

---

## Prerequisites

### Hardware Requirements

**Minimum (Development):**
- CPU: 4 cores
- RAM: 8GB
- Disk: 50GB SSD
- Network: 1Gbps

**Recommended (Production):**
- CPU: 16+ cores
- RAM: 64GB+
- Disk: 500GB+ NVMe SSD
- Network: 10Gbps+

### Software Requirements

- Red Hat Enterprise Linux 8.x or 9.x
- Java OpenJDK 17
- Python 3.9+
- Git
- Network access to package repositories

### Network Requirements

- Ports to open:
  - 2181 (ZooKeeper)
  - 9092 (Kafka)
  - 8080 (Optional: REST API)
  - 9090 (Optional: Prometheus)
  - 3000 (Optional: Grafana)

---

## Development Environment

### Quick Setup (Single Node)

```bash
# 1. Install Java 17
sudo yum install -y java-17-openjdk java-17-openjdk-devel

# 2. Set JAVA_HOME
echo 'export JAVA_HOME=/usr/lib/jvm/java-17-openjdk' >> ~/.bashrc
source ~/.bashrc

# 3. Add Confluent Repository
sudo rpm --import https://packages.confluent.io/rpm/8.2/archive.key
sudo tee /etc/yum.repos.d/confluent.repo <<EOF
[Confluent]
name=Confluent repository
baseurl=https://packages.confluent.io/rpm/8.2
gpgcheck=1
gpgkey=https://packages.confluent.io/rpm/8.2/archive.key
enabled=1
EOF

# 4. Install Confluent Community Edition
sudo yum clean all
sudo yum install -y confluent-community-2.13

# 5. Start Services
zookeeper-server-start -daemon /etc/kafka/zookeeper.properties
sleep 10
kafka-server-start -daemon /etc/kafka/server.properties

# 6. Create Topic
kafka-topics --bootstrap-server localhost:9092 \
  --create \
  --topic card-transactions \
  --partitions 3 \
  --replication-factor 1

# 7. Install Python Dependencies
sudo yum install -y python3 python3-pip
pip3 install confluent-kafka

# 8. Clone Repository
git clone https://github.ibm.com/vivprata/ConfluentCreditCardFraud.git
cd ConfluentCreditCardFraud

# 9. Run Applications
python3 card_transaction_producer.py &
python3 card_transaction_consumer.py
```

### Development Configuration

**Kafka Broker** (`/etc/kafka/server.properties`):
```properties
# Basic Configuration
broker.id=0
listeners=PLAINTEXT://localhost:9092
log.dirs=/tmp/kafka-logs
num.partitions=3
default.replication.factor=1

# Development Settings
auto.create.topics.enable=true
delete.topic.enable=true
log.retention.hours=24
log.segment.bytes=536870912
```

**ZooKeeper** (`/etc/kafka/zookeeper.properties`):
```properties
dataDir=/tmp/zookeeper
clientPort=2181
maxClientCnxns=0
```

---

## Production Environment

### Multi-Node Cluster Setup

#### Architecture

```
┌─────────────────────────────────────────────────────┐
│  Production Cluster (3 Nodes)                       │
├─────────────────────────────────────────────────────┤
│  Node 1 (10.0.1.10)                                 │
│  - ZooKeeper                                        │
│  - Kafka Broker 1                                   │
├─────────────────────────────────────────────────────┤
│  Node 2 (10.0.1.11)                                 │
│  - ZooKeeper                                        │
│  - Kafka Broker 2                                   │
├─────────────────────────────────────────────────────┤
│  Node 3 (10.0.1.12)                                 │
│  - ZooKeeper                                        │
│  - Kafka Broker 3                                   │
└─────────────────────────────────────────────────────┘
```

#### Node 1 Configuration

**ZooKeeper** (`/etc/kafka/zookeeper.properties`):
```properties
dataDir=/var/lib/zookeeper
clientPort=2181
maxClientCnxns=0
tickTime=2000
initLimit=5
syncLimit=2

# Cluster Configuration
server.1=10.0.1.10:2888:3888
server.2=10.0.1.11:2888:3888
server.3=10.0.1.12:2888:3888
```

**Kafka Broker** (`/etc/kafka/server.properties`):
```properties
# Broker Configuration
broker.id=1
listeners=PLAINTEXT://10.0.1.10:9092
advertised.listeners=PLAINTEXT://10.0.1.10:9092
zookeeper.connect=10.0.1.10:2181,10.0.1.11:2181,10.0.1.12:2181

# Storage Configuration
log.dirs=/var/lib/kafka/logs
num.partitions=3
default.replication.factor=3
min.insync.replicas=2

# Performance Tuning
num.network.threads=8
num.io.threads=16
socket.send.buffer.bytes=102400
socket.receive.buffer.bytes=102400
socket.request.max.bytes=104857600

# Log Retention
log.retention.hours=168
log.segment.bytes=1073741824
log.retention.check.interval.ms=300000

# Replication
replica.lag.time.max.ms=10000
replica.socket.timeout.ms=30000
replica.socket.receive.buffer.bytes=65536

# Security
auto.create.topics.enable=false
delete.topic.enable=false
unclean.leader.election.enable=false
```

#### Node 2 & 3 Configuration

Same as Node 1, but change:
- `broker.id=2` (Node 2) or `broker.id=3` (Node 3)
- `listeners` and `advertised.listeners` to respective IP addresses

#### Deployment Steps

```bash
# On all nodes:

# 1. Install Java and Confluent
sudo yum install -y java-17-openjdk
sudo rpm --import https://packages.confluent.io/rpm/8.2/archive.key
# ... (add repository as shown above)
sudo yum install -y confluent-community-2.13

# 2. Create directories
sudo mkdir -p /var/lib/zookeeper /var/lib/kafka/logs
sudo chown -R kafka:kafka /var/lib/zookeeper /var/lib/kafka

# 3. Set ZooKeeper ID
# Node 1:
echo "1" | sudo tee /var/lib/zookeeper/myid
# Node 2:
echo "2" | sudo tee /var/lib/zookeeper/myid
# Node 3:
echo "3" | sudo tee /var/lib/zookeeper/myid

# 4. Configure firewall
sudo firewall-cmd --permanent --add-port=2181/tcp
sudo firewall-cmd --permanent --add-port=2888/tcp
sudo firewall-cmd --permanent --add-port=3888/tcp
sudo firewall-cmd --permanent --add-port=9092/tcp
sudo firewall-cmd --reload

# 5. Start ZooKeeper (on all nodes)
sudo systemctl start confluent-zookeeper
sudo systemctl enable confluent-zookeeper

# 6. Wait for ZooKeeper cluster to form
sleep 30

# 7. Start Kafka (on all nodes)
sudo systemctl start confluent-kafka
sudo systemctl enable confluent-kafka

# 8. Verify cluster (on any node)
kafka-broker-api-versions --bootstrap-server 10.0.1.10:9092

# 9. Create topic with replication
kafka-topics --bootstrap-server 10.0.1.10:9092 \
  --create \
  --topic card-transactions \
  --partitions 9 \
  --replication-factor 3 \
  --config min.insync.replicas=2 \
  --config retention.ms=604800000
```

---

## Cloud Deployment

### AWS Deployment

#### Using EC2 Instances

**Instance Types:**
- Development: t3.large (2 vCPU, 8GB RAM)
- Production: m5.2xlarge (8 vCPU, 32GB RAM)

**Setup:**

```bash
# 1. Launch EC2 instances
aws ec2 run-instances \
  --image-id ami-xxxxxxxxx \
  --instance-type m5.2xlarge \
  --count 3 \
  --key-name your-key \
  --security-group-ids sg-xxxxxxxxx \
  --subnet-id subnet-xxxxxxxxx

# 2. Configure security group
aws ec2 authorize-security-group-ingress \
  --group-id sg-xxxxxxxxx \
  --protocol tcp \
  --port 2181 \
  --cidr 10.0.0.0/16

aws ec2 authorize-security-group-ingress \
  --group-id sg-xxxxxxxxx \
  --protocol tcp \
  --port 9092 \
  --cidr 10.0.0.0/16

# 3. Attach EBS volumes for data
aws ec2 create-volume \
  --size 500 \
  --volume-type gp3 \
  --availability-zone us-east-1a

# 4. SSH to instances and install Kafka
# (Follow production setup steps)
```

#### Using Amazon MSK (Managed Kafka)

```bash
# 1. Create MSK cluster
aws kafka create-cluster \
  --cluster-name fraud-detection-cluster \
  --broker-node-group-info file://broker-info.json \
  --kafka-version 3.4.0 \
  --number-of-broker-nodes 3

# broker-info.json:
{
  "InstanceType": "kafka.m5.large",
  "ClientSubnets": [
    "subnet-xxxxx",
    "subnet-yyyyy",
    "subnet-zzzzz"
  ],
  "SecurityGroups": ["sg-xxxxx"],
  "StorageInfo": {
    "EbsStorageInfo": {
      "VolumeSize": 500
    }
  }
}

# 2. Get bootstrap servers
aws kafka get-bootstrap-brokers \
  --cluster-arn arn:aws:kafka:...

# 3. Update application configuration
# Use MSK bootstrap servers in producer/consumer configs
```

### Azure Deployment

#### Using Azure VMs

```bash
# 1. Create resource group
az group create \
  --name fraud-detection-rg \
  --location eastus

# 2. Create VMs
az vm create \
  --resource-group fraud-detection-rg \
  --name kafka-node-1 \
  --image RedHat:RHEL:8-lvm-gen2:latest \
  --size Standard_D4s_v3 \
  --admin-username azureuser \
  --generate-ssh-keys

# 3. Open ports
az vm open-port \
  --resource-group fraud-detection-rg \
  --name kafka-node-1 \
  --port 2181,9092

# 4. SSH and install Kafka
# (Follow production setup steps)
```

#### Using Azure Event Hubs (Kafka-compatible)

```bash
# 1. Create Event Hubs namespace
az eventhubs namespace create \
  --name fraud-detection-eh \
  --resource-group fraud-detection-rg \
  --location eastus \
  --sku Standard

# 2. Create Event Hub (topic)
az eventhubs eventhub create \
  --name card-transactions \
  --namespace-name fraud-detection-eh \
  --resource-group fraud-detection-rg \
  --partition-count 9

# 3. Get connection string
az eventhubs namespace authorization-rule keys list \
  --resource-group fraud-detection-rg \
  --namespace-name fraud-detection-eh \
  --name RootManageSharedAccessKey

# 4. Update application configuration
# Use Event Hubs connection string
```

---

## Docker Deployment

### Docker Compose Setup

**docker-compose.yml:**

```yaml
version: '3.8'

services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.5.0
    hostname: zookeeper
    container_name: zookeeper
    ports:
      - "2181:2181"
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
    volumes:
      - zookeeper-data:/var/lib/zookeeper/data
      - zookeeper-logs:/var/lib/zookeeper/log

  kafka:
    image: confluentinc/cp-kafka:7.5.0
    hostname: kafka
    container_name: kafka
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
      - "9101:9101"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: 'zookeeper:2181'
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:29092,PLAINTEXT_HOST://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
      KAFKA_JMX_PORT: 9101
      KAFKA_JMX_HOSTNAME: localhost
    volumes:
      - kafka-data:/var/lib/kafka/data

  producer:
    build:
      context: .
      dockerfile: Dockerfile.producer
    depends_on:
      - kafka
    environment:
      KAFKA_BOOTSTRAP_SERVERS: kafka:29092
      KAFKA_TOPIC: card-transactions
    restart: unless-stopped

  consumer:
    build:
      context: .
      dockerfile: Dockerfile.consumer
    depends_on:
      - kafka
    environment:
      KAFKA_BOOTSTRAP_SERVERS: kafka:29092
      KAFKA_TOPIC: card-transactions
    restart: unless-stopped

volumes:
  zookeeper-data:
  zookeeper-logs:
  kafka-data:
```

**Dockerfile.producer:**

```dockerfile
FROM python:3.9-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY card_transaction_producer.py .

CMD ["python", "card_transaction_producer.py"]
```

**Dockerfile.consumer:**

```dockerfile
FROM python:3.9-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY card_transaction_consumer.py .

CMD ["python", "card_transaction_consumer.py"]
```

**Deployment:**

```bash
# 1. Build and start services
docker-compose up -d

# 2. Create topic
docker exec kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --create \
  --topic card-transactions \
  --partitions 3 \
  --replication-factor 1

# 3. View logs
docker-compose logs -f producer
docker-compose logs -f consumer

# 4. Stop services
docker-compose down

# 5. Stop and remove volumes
docker-compose down -v
```

---

## Kubernetes Deployment

### Using Helm Charts

**values.yaml:**

```yaml
kafka:
  replicaCount: 3
  resources:
    requests:
      memory: "4Gi"
      cpu: "2"
    limits:
      memory: "8Gi"
      cpu: "4"
  persistence:
    enabled: true
    size: 100Gi
    storageClass: "fast-ssd"

zookeeper:
  replicaCount: 3
  resources:
    requests:
      memory: "2Gi"
      cpu: "1"
    limits:
      memory: "4Gi"
      cpu: "2"
  persistence:
    enabled: true
    size: 20Gi

producer:
  replicaCount: 2
  image:
    repository: your-registry/card-transaction-producer
    tag: "1.0.0"
  resources:
    requests:
      memory: "512Mi"
      cpu: "500m"
    limits:
      memory: "1Gi"
      cpu: "1"

consumer:
  replicaCount: 3
  image:
    repository: your-registry/card-transaction-consumer
    tag: "1.0.0"
  resources:
    requests:
      memory: "512Mi"
      cpu: "500m"
    limits:
      memory: "1Gi"
      cpu: "1"
```

**Deployment:**

```bash
# 1. Add Confluent Helm repository
helm repo add confluentinc https://confluentinc.github.io/cp-helm-charts/
helm repo update

# 2. Install Kafka
helm install kafka confluentinc/cp-helm-charts \
  --namespace fraud-detection \
  --create-namespace \
  --values values.yaml

# 3. Wait for pods to be ready
kubectl wait --for=condition=ready pod \
  -l app=kafka \
  -n fraud-detection \
  --timeout=300s

# 4. Create topic
kubectl exec -it kafka-0 -n fraud-detection -- \
  kafka-topics --bootstrap-server kafka:9092 \
  --create \
  --topic card-transactions \
  --partitions 9 \
  --replication-factor 3

# 5. Deploy applications
kubectl apply -f k8s/producer-deployment.yaml
kubectl apply -f k8s/consumer-deployment.yaml

# 6. Check status
kubectl get pods -n fraud-detection
kubectl logs -f deployment/producer -n fraud-detection
```

---

## Configuration Management

### Environment Variables

```bash
# Kafka Configuration
export KAFKA_BOOTSTRAP_SERVERS="localhost:9092"
export KAFKA_TOPIC="card-transactions"
export KAFKA_CONSUMER_GROUP="card-transaction-consumer-group"

# Application Configuration
export TRANSACTION_RATE=2  # seconds between transactions
export FRAUD_RATE=0.15     # 15% fraud rate

# Logging
export LOG_LEVEL="INFO"
export LOG_FILE="/var/log/fraud-detection/app.log"
```

### Configuration Files

**config/production.ini:**

```ini
[kafka]
bootstrap_servers = kafka1:9092,kafka2:9092,kafka3:9092
topic = card-transactions
consumer_group = card-transaction-consumer-group
auto_offset_reset = earliest
enable_auto_commit = true

[application]
transaction_rate = 2
fraud_rate = 0.15
log_level = INFO
log_file = /var/log/fraud-detection/app.log

[monitoring]
prometheus_port = 9090
metrics_enabled = true
```

---

## Security Hardening

### SSL/TLS Configuration

**Kafka Broker:**

```properties
listeners=SSL://kafka1:9093
advertised.listeners=SSL://kafka1:9093
security.inter.broker.protocol=SSL

ssl.keystore.location=/var/private/ssl/kafka.server.keystore.jks
ssl.keystore.password=your-password
ssl.key.password=your-password
ssl.truststore.location=/var/private/ssl/kafka.server.truststore.jks
ssl.truststore.password=your-password

ssl.client.auth=required
ssl.enabled.protocols=TLSv1.2,TLSv1.3
ssl.cipher.suites=TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384
```

### SASL Authentication

```properties
listeners=SASL_SSL://kafka1:9093
security.inter.broker.protocol=SASL_SSL
sasl.mechanism.inter.broker.protocol=PLAIN
sasl.enabled.mechanisms=PLAIN

listener.name.sasl_ssl.plain.sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required \
  username="admin" \
  password="admin-secret" \
  user_admin="admin-secret" \
  user_producer="producer-secret" \
  user_consumer="consumer-secret";
```

---

## Monitoring Setup

### Prometheus Configuration

**prometheus.yml:**

```yaml
global:
  scrape_interval: 15s

scrape_configs:
  - job_name: 'kafka'
    static_configs:
      - targets: ['kafka1:9101', 'kafka2:9101', 'kafka3:9101']
  
  - job_name: 'zookeeper'
    static_configs:
      - targets: ['zk1:9102', 'zk2:9102', 'zk3:9102']
```

### Grafana Dashboards

Import dashboard IDs:
- Kafka Overview: 7589
- Kafka Exporter: 7589
- ZooKeeper: 10465

---

## Backup and Recovery

### Backup Strategy

```bash
# 1. Backup Kafka data
tar -czf kafka-backup-$(date +%Y%m%d).tar.gz /var/lib/kafka/logs

# 2. Backup ZooKeeper data
tar -czf zookeeper-backup-$(date +%Y%m%d).tar.gz /var/lib/zookeeper

# 3. Backup configurations
tar -czf config-backup-$(date +%Y%m%d).tar.gz /etc/kafka

# 4. Upload to S3
aws s3 cp kafka-backup-$(date +%Y%m%d).tar.gz s3://your-bucket/backups/
```

### Recovery Procedure

```bash
# 1. Stop services
systemctl stop confluent-kafka confluent-zookeeper

# 2. Restore data
tar -xzf kafka-backup-YYYYMMDD.tar.gz -C /
tar -xzf zookeeper-backup-YYYYMMDD.tar.gz -C /

# 3. Restore configurations
tar -xzf config-backup-YYYYMMDD.tar.gz -C /

# 4. Start services
systemctl start confluent-zookeeper
sleep 30
systemctl start confluent-kafka

# 5. Verify
kafka-broker-api-versions --bootstrap-server localhost:9092
```

---

## Conclusion

This deployment guide covers various deployment scenarios from development to production, including cloud and container deployments. Choose the appropriate deployment method based on your requirements and infrastructure.

For additional support, refer to:
- [Architecture Documentation](architecture.md)
- [Troubleshooting Guide](troubleshooting.md)
- [Confluent Documentation](https://docs.confluent.io/)