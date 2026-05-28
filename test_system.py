from kafka import KafkaProducer, KafkaConsumer
import json
import time
import subprocess
import sys

print("="*60)
print("FRAUD DETECTION SYSTEM TEST")
print("="*60)

# Test 1: Check if Kafka is running
print("\n[TEST 1] Checking Kafka connection...")
try:
    producer = KafkaProducer(
        bootstrap_servers='localhost:9092',
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        max_block_ms=5000
    )
    print("✅ Kafka is running!")
except Exception as e:
    print(f"❌ Kafka is NOT running: {e}")
    print("\nPlease start Kafka first:")
    print("Terminal 1: cd C:\\kafka\\kafka_2.13-3.5.1")
    print("Terminal 1: .\\bin\\windows\\zookeeper-server-start.bat .\\config\\zookeeper.properties")
    print("Terminal 2: cd C:\\kafka\\kafka_2.13-3.5.1")
    print("Terminal 2: .\\bin\\windows\\kafka-server-start.bat .\\config\\server.properties")
    sys.exit(1)

# Test 2: Send a test transaction
print("\n[TEST 2] Sending test transaction...")
test_transaction = {
    "card_id": "TEST_123",
    "amount": 5000,
    "location": "Test City",
    "merchant": "Test Store",
    "status": "success",
    "unix_time": time.time(),
    "timestamp": time.time()
}

try:
    future = producer.send('transactions', test_transaction)
    result = future.get(timeout=5)
    print(f"✅ Test transaction sent! Offset: {result.offset}")
except Exception as e:
    print(f"❌ Failed to send: {e}")
    print("Creating topics...")
    subprocess.run(['cd C:\\kafka\\kafka_2.13-3.5.1 && .\\bin\\windows\\kafka-topics.bat --create --topic transactions --bootstrap-server localhost:9092'], shell=True)

# Test 3: Read back the transaction
print("\n[TEST 3] Reading test transaction...")
try:
    consumer = KafkaConsumer(
        'transactions',
        bootstrap_servers='localhost:9092',
        auto_offset_reset='earliest',
        consumer_timeout_ms=5000
    )
    for msg in consumer:
        data = json.loads(msg.value.decode('utf-8'))
        print(f"✅ Read transaction: {data}")
        break
    consumer.close()
except Exception as e:
    print(f"❌ Failed to read: {e}")

# Test 4: Send test fraud alert
print("\n[TEST 4] Sending test fraud alert to dashboard...")
test_alert = {
    "card_id": "FRAUD_TEST",
    "total_amount": 15000,
    "fraud_score": 0.95,
    "fail_count": 3,
    "success_count": 1,
    "locations": "New York, Chicago",
    "timestamp": time.time()
}

try:
    producer.send('fraud_alerts', test_alert)
    producer.flush()
    print("✅ Test fraud alert sent!")
    print("   Your dashboard should show this alert within 10 seconds")
except Exception as e:
    print(f"❌ Failed to send alert: {e}")

producer.close()

print("\n" + "="*60)
print("TEST COMPLETE")
print("="*60)
print("\nIf all tests passed, your dashboard should now show data!")
print("If you see 'Kafka is NOT running', start Kafka first.")