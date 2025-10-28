from kafka import KafkaProducer
import json
import time

BOOTSTRAP_SERVERS = "localhost:9092"

DIRTY_EVENTS_TOPIC = "dirty_events"
DIRTY_METADATA_TOPIC = "dirty_metadata"
DIRTY_REFERENCE_TOPIC = "dirty_reference"

def main():
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    # EVENTOS CRUDOS: actividad tipo ventas/transacciones
    events = [
        {
            "id": "A1",
            "ts": "2025-10-28T04:20:00Z",
            "action": "BUY",
            "quantity": 2,
            "price": 12.50,
            "start_ts": "2025-10-28T04:19:30Z",
            "end_ts": "2025-10-28T04:20:00Z"
        },
        {
            "id": "A2",
            "ts": "2025-10-28T04:21:00Z",
            "action": "SELL",
            "quantity": 1,
            "price": 9.99,
            "start_ts": "2025-10-28T04:20:45Z",
            "end_ts": "2025-10-28T04:21:00Z"
        }
    ]

    # METADATA: descripción del producto/entidad
    metadata = [
        {
            "id": "A1",
            "name": "Latte Grande",
            "category": "Beverage"
        },
        {
            "id": "A2",
            "name": "Blueberry Muffin",
            "category": "Bakery"
        }
    ]

    # REFERENCE: tablas maestras / lookup (taxes, etc.)
    reference = [
        {
            "id": "A1",
            "tax_rate": 0.16
        },
        {
            "id": "A2",
            "tax_rate": 0.16
        }
    ]

    # publish all
    for record in events:
        producer.send(DIRTY_EVENTS_TOPIC, record)
    for record in metadata:
        producer.send(DIRTY_METADATA_TOPIC, record)
    for record in reference:
        producer.send(DIRTY_REFERENCE_TOPIC, record)

    producer.flush()
    print("[SEED] Sent dirty_events / dirty_metadata / dirty_reference test data.")
    time.sleep(1)

if __name__ == "__main__":
    main()
