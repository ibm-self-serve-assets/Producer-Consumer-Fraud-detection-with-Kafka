#!/usr/bin/env python3
"""
Credit Card Transaction Producer
Generates realistic credit card transactions without fraud flagging.
Fraudulent patterns are embedded naturally at ~20% rate (1 in 5).
"""

from confluent_kafka import Producer
import json
import random
import time
from datetime import datetime, timedelta

# Kafka configuration
conf = {
    'bootstrap.servers': 'localhost:9092',
    'client.id': 'card-transaction-producer'
}

producer = Producer(conf)

# Merchant categories
NORMAL_MERCHANTS = [
    'Amazon', 'Walmart', 'Target', 'Best Buy', 'Apple Store',
    'Starbucks', 'McDonald\'s', 'Shell Gas', 'Whole Foods', 'CVS Pharmacy'
]

SUSPICIOUS_MERCHANTS = [
    'Unknown Online Store', 'Overseas Electronics', 'Gift Card Depot',
    'Crypto Exchange', 'Wire Transfer Service', 'Foreign Vendor'
]

# Location data
US_CITIES = [
    {'city': 'New York', 'state': 'NY', 'country': 'USA'},
    {'city': 'Los Angeles', 'state': 'CA', 'country': 'USA'},
    {'city': 'Chicago', 'state': 'IL', 'country': 'USA'},
    {'city': 'Houston', 'state': 'TX', 'country': 'USA'},
    {'city': 'Phoenix', 'state': 'AZ', 'country': 'USA'}
]

HIGH_RISK_LOCATIONS = [
    {'city': 'Lagos', 'state': 'LA', 'country': 'Nigeria'},
    {'city': 'Moscow', 'state': 'MO', 'country': 'Russia'},
    {'city': 'Beijing', 'state': 'BJ', 'country': 'China'},
    {'city': 'Karachi', 'state': 'SD', 'country': 'Pakistan'}
]

CARD_TYPES = ['Visa', 'Mastercard', 'Amex', 'Discover']

# Track user profiles for realistic patterns
user_profiles = {}
transaction_history = []

def initialize_users():
    """Initialize user profiles with typical spending patterns"""
    for i in range(10):
        user_id = f"USER{1000 + i}"
        user_profiles[user_id] = {
            'typical_amount': random.uniform(20, 150),
            'home_location': random.choice(US_CITIES),
            'last_transaction_time': None,
            'transaction_count': 0
        }

def delivery_report(err, msg):
    if err is not None:
        print(f'❌ Message delivery failed: {err}')
    else:
        print(f'✅ Message delivered to {msg.topic()} [{msg.partition()}]')

def generate_transaction():
    """
    Generate a transaction that may or may not be fraudulent.
    Fraud patterns are embedded naturally without explicit flagging.
    ~20% of transactions will have fraudulent characteristics.
    """
    if not user_profiles:
        initialize_users()
    
    user_id = random.choice(list(user_profiles.keys()))
    profile = user_profiles[user_id]
    transaction_id = f"TXN{random.randint(100000, 999999)}"
    card_type = random.choice(CARD_TYPES)
    card_number = f"****-****-****-{random.randint(1000, 9999)}"
    
    # Decide if this will have fraudulent characteristics (20% chance)
    is_suspicious = random.random() < 0.20
    
    if is_suspicious:
        # Generate transaction with fraudulent patterns
        fraud_pattern = random.choice([
            'high_amount',
            'rapid_succession',
            'foreign_location',
            'suspicious_merchant',
            'unusual_time'
        ])
        
        if fraud_pattern == 'high_amount':
            # Unusually high amount (10-20x typical)
            amount = round(profile['typical_amount'] * random.uniform(10, 20), 2)
            merchant = random.choice(NORMAL_MERCHANTS)
            location = profile['home_location']
            
        elif fraud_pattern == 'rapid_succession':
            # Multiple transactions in short time
            amount = round(random.uniform(50, 300), 2)
            merchant = random.choice(NORMAL_MERCHANTS)
            location = profile['home_location']
            # Set last transaction time to very recent
            profile['last_transaction_time'] = datetime.now() - timedelta(seconds=random.randint(10, 60))
            
        elif fraud_pattern == 'foreign_location':
            # Transaction from high-risk foreign location
            amount = round(random.uniform(200, 800), 2)
            merchant = random.choice(SUSPICIOUS_MERCHANTS)
            location = random.choice(HIGH_RISK_LOCATIONS)
            
        elif fraud_pattern == 'suspicious_merchant':
            # Transaction at suspicious merchant
            amount = round(random.uniform(100, 500), 2)
            merchant = random.choice(SUSPICIOUS_MERCHANTS)
            location = profile['home_location']
            
        else:  # unusual_time
            # Transaction at unusual hour (2-5 AM)
            amount = round(random.uniform(150, 600), 2)
            merchant = random.choice(NORMAL_MERCHANTS)
            location = random.choice(US_CITIES)
    else:
        # Generate normal transaction
        amount = round(profile['typical_amount'] * random.uniform(0.5, 2.0), 2)
        merchant = random.choice(NORMAL_MERCHANTS)
        location = profile['home_location']
    
    # Create transaction object (no fraud flags)
    transaction = {
        'transaction_id': transaction_id,
        'user_id': user_id,
        'timestamp': datetime.now().isoformat(),
        'card_type': card_type,
        'card_number': card_number,
        'merchant': merchant,
        'amount': amount,
        'currency': 'USD',
        'location': location
    }
    
    # Update user profile
    profile['last_transaction_time'] = datetime.now()
    profile['transaction_count'] += 1
    
    # Store in history for pattern detection
    transaction_history.append({
        'user_id': user_id,
        'timestamp': datetime.now(),
        'amount': amount,
        'location': location
    })
    
    # Keep only last 100 transactions
    if len(transaction_history) > 100:
        transaction_history.pop(0)
    
    return transaction

def main():
    print("=" * 70)
    print("Credit Card Transaction Producer")
    print("=" * 70)
    print(f"Kafka Bootstrap Servers: {conf['bootstrap.servers']}")
    print(f"Topic: card-transactions")
    print(f"Generating transactions every 1 second...")
    print(f"~20% of transactions will have fraudulent characteristics")
    print("Press Ctrl+C to stop")
    print("=" * 70)
    print()
    
    transaction_count = 0
    
    try:
        while True:
            transaction = generate_transaction()
            transaction_count += 1
            
            producer.produce(
                'card-transactions',
                key=str(transaction['transaction_id']),
                value=json.dumps(transaction),
                callback=delivery_report
            )
            producer.poll(0)
            
            # Display transaction info
            print(f"\n📤 Transaction #{transaction_count}")
            print(f"   ID: {transaction['transaction_id']}")
            print(f"   User: {transaction['user_id']}")
            print(f"   Merchant: {transaction['merchant']}")
            print(f"   Amount: ${transaction['amount']:.2f}")
            print(f"   Location: {transaction['location']['city']}, {transaction['location']['country']}")
            
            time.sleep(1)
            
    except KeyboardInterrupt:
        print("\n\n🛑 Shutting down producer...")
        print(f"Total transactions sent: {transaction_count}")
    finally:
        producer.flush()
        print("✅ Producer stopped successfully")

if __name__ == "__main__":
    main()

# Made with Bob
