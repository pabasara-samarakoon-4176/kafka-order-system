import time
import json
from confluent_kafka import Consumer, Producer, KafkaException
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import SerializationContext, MessageField

SCHEMA_REGISTRY_URL = "http://localhost:8081"
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"

MAIN_TOPIC = "orders"
RETRY_TOPIC = "orders-retry" 
DLQ_TOPIC = "orders-dlq"     

MAX_RETRIES = 3

try:
    with open("schemas/order.avsc", "r") as f:
        schema_str = f.read()
except FileNotFoundError:
    print("FATAL ERROR: schemas/order.avsc not found. Please ensure it exists.")
    exit(1)

schema_registry = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
avro_deserializer = AvroDeserializer(schema_registry, schema_str)

consumer_conf_base = {
    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
    "group.id": "order-consumer-group",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": True,
}
consumer = Consumer(consumer_conf_base)
producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})

total_price = 0.0
count = 0

def compute_running_average(price):
    global total_price, count
    total_price += price
    count += 1
    return total_price / count

def decode_avro_message(topic, message_bytes):
    """
    Decodes Confluent Wire Format Avro bytes using the configured deserializer,
    providing the required SerializationContext for schema lookup.
    """
    if message_bytes is None:
        return None 
    
    ctx = SerializationContext(topic, MessageField.VALUE)

    return avro_deserializer(message_bytes, ctx)

def send_to_dlq(msg, error_details):
    dlq_record = {
        "raw_message": msg.value().hex() if msg.value() else "NULL_TOMBSTONE",
        "error": error_details,
        "timestamp": int(time.time())
    }
    producer.produce(
        DLQ_TOPIC,
        json.dumps(dlq_record).encode("utf-8")
    )
    producer.flush()

def send_to_retry(msg, retry_count):
    retry_record = {
        "retry_count": retry_count,
        "message": msg.value().hex() if msg.value() else "NULL_TOMBSTONE"
    }
    producer.produce(
        RETRY_TOPIC,
        json.dumps(retry_record).encode("utf-8")
    )
    producer.flush()

def process_order(order_data):
    import random
    if random.random() < 0.1:  
        raise Exception("Temporary processing error")

    order_id = order_data["orderId"]
    product = order_data["product"]
    price = order_data["price"]

    avg_price = compute_running_average(price)

    print(f"[OK] Order {order_id[:8]}... | Product: {product} | Price: {price:.2f} | Running Avg: {avg_price:.2f}")

def start_consumer():
    consumer.subscribe([MAIN_TOPIC, RETRY_TOPIC])
    print("Consumer started... Listening for messages.")

    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue

        if msg.error():
            print(f"Kafka error: {msg.error()}")
            continue

        if msg.value() is None:
            print(f"[TOMBSTONE] Message with key {msg.key()} from topic {msg.topic()} is a tombstone. Skipping.")
            consumer.commit()
            continue
            
        order_data = None
        retry_count = 0

        try:
            if msg.topic() == MAIN_TOPIC:
                order_data = decode_avro_message(msg.topic(), msg.value())
                retry_count = 0

            elif msg.topic() == RETRY_TOPIC:
                retry_payload = json.loads(msg.value().decode("utf-8"))
                retry_count = retry_payload["retry_count"]
                
                raw_bytes = bytes.fromhex(retry_payload["message"])
                order_data = decode_avro_message(MAIN_TOPIC, raw_bytes) 

            if order_data is None:
                raise ValueError("Deserialization failed (Schema lookup/mismatch or Avro error).")

            process_order(order_data)

        except Exception as e:
            error_msg = str(e)

            if order_data is not None and isinstance(order_data, dict):
                retry_count += 1
                order_id = order_data.get('orderId', 'N/A')
                
                if retry_count <= MAX_RETRIES:
                    print(f"[RETRY] Attempt {retry_count} for order {order_id}. Error: {error_msg}")
                    send_to_retry(msg, retry_count) 
                else:
                    print(f"[DLQ] Message moved to DLQ after {retry_count} attempts for order {order_id}. Error: {error_msg}")
                    send_to_dlq(msg, error_msg)
            else:
                print(f"[CRITICAL FAILURE] Failed to process/decode message from topic {msg.topic()}. Error: {e}. Raw Message Value: {msg.value()}")

        finally:
            consumer.commit()

if __name__ == "__main__":
    try:
        start_consumer()
    except KeyboardInterrupt:
        print("Shutting down consumer...")
    finally:
        if 'consumer' in locals():
            consumer.close()