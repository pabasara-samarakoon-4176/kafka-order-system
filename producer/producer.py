from confluent_kafka import SerializingProducer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import StringSerializer
import uuid
import random
import time
import json

SCHEMA_REGISTRY_URL = "http://localhost:8081"
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
MAIN_TOPIC = "orders" 

try:
    with open("schemas/order.avsc", "r") as f:
        schema_str = f.read()
except FileNotFoundError:
    print("FATAL ERROR: schemas/order.avsc not found. Please ensure it exists.")
    exit(1)
    
schema_registry = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
avro_serializer = AvroSerializer(schema_registry, schema_str)

producer = SerializingProducer({
    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
    "key.serializer": StringSerializer("utf_8"),
    "value.serializer": avro_serializer,
})

products = ["Item1", "Item2", "Item3"]

print(f"Producer starting, sending messages to topic: {MAIN_TOPIC}")

def delivery_report(err, msg):
    if err is not None:
        print(f"[FAILED] Message delivery failed: {err}")

while True:
    order = {
        "orderId": str(uuid.uuid4()),
        "product": random.choice(products),
        "price": round(random.uniform(10, 100), 2)
    }

    try:
        producer.produce(
            topic=MAIN_TOPIC,
            key=order["orderId"],
            value=order,
            on_delivery=delivery_report
        )

        producer.flush() 
        
        print(f"[SENT] Order {order['orderId'][:8]}... | Product: {order['product']} | Price: {order['price']:.2f}")

    except Exception as e:
        print(f"[ERROR] Exception during message send: {e}")
        
    time.sleep(1)