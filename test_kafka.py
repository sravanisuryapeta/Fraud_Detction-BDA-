from kafka import KafkaProducer, KafkaConsumer
import json
import time

print("="*50)
print("KAFKA CONNECTION TEST")
print("="*50)

# Test 1: Check if Kafka is running
try:
    producer = KafkaProducer(
        bootstrap_servers='localhost:9092',
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        max_block_ms=5000
    )
    print("✅ Connected to Kafka successfully!")
except Exception as e:
    print(f"❌ Cannot connect to Kafka: {e}")
    print("\nMake sure:")
    print("1. Zookeeper is running")
    print("2. Kafka broker is running")
    exit()

# Test 2: Send a test message
test_message = {
    "card_id": "TEST123",
    "amount": 5000,
    "status": "fail",
    "test": True,
    "timestamp": time.time()
}

try:
    future = producer.send('transactions', test_message)
    result = future.get(timeout=5)
    print(f"✅ Test message sent to topic 'transactions'")
    print(f"   Partition: {result.partition}, Offset: {result.offset}")
except Exception as e:
    print(f"❌ Failed to send message: {e}")
    print("\nCreating topic...")
    # Topic doesn't exist, need to create it
    print("Run this command in a new terminal:")
    print('cd C:\\kafka\\kafka_2.13-3.5.1')
    print('.\\bin\\windows\\kafka-topics.bat --create --topic transactions --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1')

producer.close()

# Test 3: Try to read the message
try:
    consumer = KafkaConsumer(
        'transactions',
        bootstrap_servers='localhost:9092',
        auto_offset_reset='earliest',
        consumer_timeout_ms=5000
    )
    
    print("\n✅ Connected as consumer. Reading messages...")
    for msg in consumer:
        print(f"📨 Received: {msg.value.decode('utf-8')}")
        break
    else:
        print("⚠️ No messages found (this is normal for first run)")
    
    consumer.close()
except Exception as e:
    print(f"❌ Consumer error: {e}")