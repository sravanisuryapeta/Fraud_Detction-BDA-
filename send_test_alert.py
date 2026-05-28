from kafka import KafkaProducer
import json
import time
from datetime import datetime

# Connect to Kafka
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Create a test fraud alert
test_alert = {
    "card_id": "TEST_CARD_001",
    "total_amount": 12500.00,
    "fraud_score": 0.95,
    "fail_count": 3,
    "success_count": 1,
    "locations": "New York, Chicago",
    "timestamp": datetime.now().isoformat()
}

# Send to the fraud_alerts topic (what dashboard reads)
producer.send('fraud_alerts', test_alert)
print("✅ Test fraud alert sent to dashboard!")

# Also send a regular transaction
test_transaction = {
    "card_id": "TEST_CARD_001",
    "amount": 12500.00,
    "location": "New York",
    "merchant": "Jewelry Store",
    "status": "success",
    "unix_time": time.time(),
    "timestamp": datetime.now().isoformat()
}

producer.send('transactions', test_transaction)
print("✅ Test transaction sent!")

producer.close()