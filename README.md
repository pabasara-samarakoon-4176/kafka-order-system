# Kafka Order Processing System  
A complete local setup of Kafka, Zookeeper, Schema Registry, Producer, Consumer, Retry, and Dead-Letter Queue (DLQ).

---

## 1. Confirm Kafka and Zookeeper Are Running

Run:

```
docker compose up -d
docker ps --format "table {{.Names}}\t{{.Status}}"
```

You should see:

```
NAMES STATUS
schema-registry Up 15 hours
kafka Up 15 hours
zookeeper Up 15 hours
```


If everything is **Up**, the cluster is ready.

---

## 2. Check Kafka broker connectivity

Enter the Kafka container:

```
docker exec -it kafka bash
```


List topics:

```
kafka-topics --list --bootstrap-server localhost:9092
```


Exit the container:

```
exit
```


---

## 3. Create the required topics (if not auto-created)

Enter the Kafka container:

```
docker exec -it kafka bash
```


Create topics:

```
kafka-topics --bootstrap-server localhost:9092 --create --topic orders --partitions 1 --replication-factor 1

kafka-topics --bootstrap-server localhost:9092 --create --topic orders-retry --partitions 1 --replication-factor 1

kafka-topics --bootstrap-server localhost:9092 --create --topic orders-dlq --partitions 1 --replication-factor 1
```

Confirm:

```
kafka-topics --list --bootstrap-server localhost:9092
```


Expected:

```
orders
orders-retry
orders-dlq
```

Exit:

```
exit
```


---

## 4. Validate Schema Registry

Check it’s running:

```
curl localhost:8081/subjects
```


Expected output:

```
[]
```


---

## 5. Register the Avro schema

Run:

```
cd schemas
curl -X POST http://localhost:8081/subjects/orders-value/versions \
-H "Content-Type: application/vnd.schemaregistry.v1+json" \
--data "{\"schema\": $(jq -Rs . < order.avsc)}"
```


Expected response:

```
{"id":1}
```


---

## 6. Start the consumer

In a new terminal:

```
python consumer/consumer.py
```


Expected:

```
Consumer started... Listening for messages.
```


---

## 7. Start the producer

In another terminal:

```
python producer/producer.py
```


Expected output (sent orders):

```
Producer starting, sending messages to topic: orders
[SENT] Order 1d3df78e... | Product: Item1 | Price: 21.55
[SENT] Order 36044486... | Product: Item1 | Price: 65.65
```


Consumer terminal should start showing processed messages:

```
[OK] Order a11c1be1... | Product: Item1 | Price: 20.99 | Running Avg: 20.99
[RETRY] Attempt 1 for order 299be423-539b-4320-b1f0-67af4c275297. Error: Temporary processing error
[DLQ] Message moved to DLQ after 3 attempts
```

---

## System Is Ready

You now have:

- Kafka + Zookeeper running  
- Schema Registry serving schemas  
- Automatic retry logic  
- DLQ handling failed messages  
- Producer & consumer fully operational  

### To observe operations within topics

Enter the Kafka container:

```
docker exec -it kafka bash
```

Orders:

```
kafka-console-consumer --bootstrap-server localhost:9092 --topic orders --from-beginning
```

Retried Orders:

```
kafka-console-consumer --bootstrap-server localhost:9092 --topic orders-retry --from-beginning
```

DLQ:

```
kafka-console-consumer --bootstrap-server localhost:9092 --topic orders-dlq --from-beginning
```