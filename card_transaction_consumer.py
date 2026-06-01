#!/usr/bin/env python3
"""
Credit Card Transaction Consumer with Fraud Detection
Analyzes incoming transactions and identifies fraudulent patterns in real-time.
"""

from confluent_kafka import Consumer, KafkaError
import json
from datetime import datetime, timedelta
from collections import defaultdict

# Kafka configuration
conf = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'card-transaction-consumer-group',
    'auto.offset.reset': 'earliest'
}

consumer = Consumer(conf)
consumer.subscribe(['card-transactions'])

# Fraud detection state
user_transaction_history = defaultdict(list)
user_profiles = defaultdict(lambda: {
    'total_amount': 0,
    'transaction_count': 0,
    'avg_amount': 0,
    'locations': set()
})

# High-risk countries for fraud detection
HIGH_RISK_COUNTRIES = ['Nigeria', 'Russia', 'China', 'Pakistan']

# Suspicious merchants
SUSPICIOUS_MERCHANTS = [
    'Unknown Online Store', 'Overseas Electronics', 'Gift Card Depot',
    'Crypto Exchange', 'Wire Transfer Service', 'Foreign Vendor'
]

# Fraud detection thresholds
HIGH_AMOUNT_MULTIPLIER = 3.0  # 3x average is suspicious
RAPID_TRANSACTION_WINDOW = 120  # 2 minutes
RAPID_TRANSACTION_COUNT = 3  # 3+ transactions in window
HIGH_AMOUNT_THRESHOLD = 300.0  # Absolute high amount

# Statistics
stats = {
    'total_transactions': 0,
    'flagged_as_fraud': 0,
    'legitimate': 0
}

def analyze_transaction(transaction):
    """
    Analyze transaction for fraudulent patterns.
    Returns (is_fraud, fraud_reasons, risk_score)
    """
    user_id = transaction['user_id']
    amount = transaction['amount']
    merchant = transaction['merchant']
    location = transaction['location']
    timestamp = datetime.fromisoformat(transaction['timestamp'])
    
    fraud_indicators = []
    risk_score = 0.0
    
    # Update user profile
    profile = user_profiles[user_id]
    profile['transaction_count'] += 1
    profile['total_amount'] += amount
    profile['avg_amount'] = profile['total_amount'] / profile['transaction_count']
    profile['locations'].add(location['city'])
    
    # Add to transaction history
    user_transaction_history[user_id].append({
        'timestamp': timestamp,
        'amount': amount,
        'location': location
    })
    
    # Keep only last 50 transactions per user
    if len(user_transaction_history[user_id]) > 50:
        user_transaction_history[user_id].pop(0)
    
    # FRAUD PATTERN 1: Unusually High Amount
    if profile['transaction_count'] > 1:  # Need baseline
        if amount > profile['avg_amount'] * HIGH_AMOUNT_MULTIPLIER:
            fraud_indicators.append(f"Unusually high amount (${amount:.2f} vs avg ${profile['avg_amount']:.2f})")
            risk_score += 0.3
    
    # FRAUD PATTERN 2: Absolute High Amount
    if amount > HIGH_AMOUNT_THRESHOLD:
        fraud_indicators.append(f"High transaction amount (${amount:.2f})")
        risk_score += 0.2
    
    # FRAUD PATTERN 3: Rapid Succession
    recent_transactions = [
        t for t in user_transaction_history[user_id]
        if (timestamp - t['timestamp']).total_seconds() <= RAPID_TRANSACTION_WINDOW
    ]
    if len(recent_transactions) >= RAPID_TRANSACTION_COUNT:
        fraud_indicators.append(f"Rapid succession: {len(recent_transactions)} transactions in {RAPID_TRANSACTION_WINDOW}s")
        risk_score += 0.25
    
    # FRAUD PATTERN 4: Foreign/High-Risk Location
    if location['country'] in HIGH_RISK_COUNTRIES:
        fraud_indicators.append(f"High-risk country: {location['country']}")
        risk_score += 0.35
    
    # FRAUD PATTERN 5: Suspicious Merchant
    if merchant in SUSPICIOUS_MERCHANTS:
        fraud_indicators.append(f"Suspicious merchant: {merchant}")
        risk_score += 0.3
    
    # FRAUD PATTERN 6: Location Anomaly
    if profile['transaction_count'] > 2:
        # Check if location is unusual for this user
        common_locations = list(profile['locations'])
        if len(common_locations) > 0:
            if location['city'] not in common_locations[:3]:  # Not in top 3 locations
                # Check if it's a foreign location
                if location['country'] != 'USA':
                    fraud_indicators.append(f"Unusual foreign location: {location['city']}, {location['country']}")
                    risk_score += 0.25
    
    # FRAUD PATTERN 7: Multiple Different Locations in Short Time
    recent_locations = [
        t['location']['city'] for t in user_transaction_history[user_id]
        if (timestamp - t['timestamp']).total_seconds() <= 3600  # Last hour
    ]
    unique_recent_locations = len(set(recent_locations))
    if unique_recent_locations >= 3:
        fraud_indicators.append(f"Multiple locations in short time: {unique_recent_locations} different cities")
        risk_score += 0.2
    
    # Cap risk score at 1.0
    risk_score = min(risk_score, 1.0)
    
    # Determine if fraudulent (threshold: 0.5)
    is_fraud = risk_score >= 0.5
    
    return is_fraud, fraud_indicators, risk_score

def display_transaction(transaction, is_fraud, fraud_indicators, risk_score):
    """Display transaction with fraud analysis"""
    
    if is_fraud:
        print("\n" + "=" * 70)
        print("🚨 FRAUDULENT TRANSACTION DETECTED 🚨")
        print("=" * 70)
    else:
        print("\n" + "=" * 70)
        print("✅ LEGITIMATE TRANSACTION")
        print("=" * 70)
    
    print(f"\n📋 Transaction Details:")
    print(f"   Transaction ID:  {transaction['transaction_id']}")
    print(f"   User ID:         {transaction['user_id']}")
    print(f"   Timestamp:       {transaction['timestamp']}")
    
    print(f"\n💳 Payment Information:")
    print(f"   Card Type:       {transaction['card_type']}")
    print(f"   Card Number:     {transaction['card_number']}")
    print(f"   Amount:          ${transaction['amount']:.2f} {transaction['currency']}")
    
    print(f"\n🏪 Merchant Information:")
    print(f"   Merchant:        {transaction['merchant']}")
    
    print(f"\n📍 Location:")
    print(f"   City:            {transaction['location']['city']}")
    print(f"   State:           {transaction['location']['state']}")
    print(f"   Country:         {transaction['location']['country']}")
    
    print(f"\n🔍 Fraud Analysis:")
    print(f"   Risk Score:      {risk_score:.2f}")
    print(f"   Status:          {'FRAUD ⚠️' if is_fraud else 'LEGITIMATE ✓'}")
    
    if fraud_indicators:
        print(f"\n⚠️  Fraud Indicators:")
        for indicator in fraud_indicators:
            print(f"   • {indicator}")
    
    # Display user profile stats
    profile = user_profiles[transaction['user_id']]
    print(f"\n👤 User Profile:")
    print(f"   Total Transactions: {profile['transaction_count']}")
    print(f"   Average Amount:     ${profile['avg_amount']:.2f}")
    print(f"   Known Locations:    {len(profile['locations'])}")
    
    print("=" * 70)

def main():
    print("=" * 70)
    print("Credit Card Transaction Consumer - Fraud Detection System")
    print("=" * 70)
    print(f"Kafka Bootstrap Servers: {conf['bootstrap.servers']}")
    print(f"Topic: card-transactions")
    print(f"Consumer Group: {conf['group.id']}")
    print("Analyzing transactions for fraud patterns...")
    print("Press Ctrl+C to stop")
    print("=" * 70)
    print()
    
    try:
        while True:
            msg = consumer.poll(1.0)
            
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                else:
                    print(f'❌ Error: {msg.error()}')
                    break
            
            # Parse transaction
            transaction = json.loads(msg.value().decode('utf-8'))
            
            # Analyze for fraud
            is_fraud, fraud_indicators, risk_score = analyze_transaction(transaction)
            
            # Update statistics
            stats['total_transactions'] += 1
            if is_fraud:
                stats['flagged_as_fraud'] += 1
            else:
                stats['legitimate'] += 1
            
            # Display transaction with fraud analysis
            display_transaction(transaction, is_fraud, fraud_indicators, risk_score)
            
            # Display running statistics
            fraud_rate = (stats['flagged_as_fraud'] / stats['total_transactions'] * 100) if stats['total_transactions'] > 0 else 0
            print(f"\n📊 Statistics: Total: {stats['total_transactions']} | "
                  f"Legitimate: {stats['legitimate']} | "
                  f"Fraud: {stats['flagged_as_fraud']} ({fraud_rate:.1f}%)")
            print()
            
    except KeyboardInterrupt:
        print("\n\n🛑 Shutting down consumer...")
        print(f"\n📊 Final Statistics:")
        print(f"   Total Transactions:    {stats['total_transactions']}")
        print(f"   Legitimate:            {stats['legitimate']}")
        print(f"   Flagged as Fraud:      {stats['flagged_as_fraud']}")
        if stats['total_transactions'] > 0:
            fraud_rate = stats['flagged_as_fraud'] / stats['total_transactions'] * 100
            print(f"   Fraud Detection Rate:  {fraud_rate:.1f}%")
    finally:
        consumer.close()
        print("✅ Consumer stopped successfully")

if __name__ == "__main__":
    main()

# Made with Bob
