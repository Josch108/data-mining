import json
import time
import random
import uuid
from datetime import datetime
from kafka import KafkaProducer
from faker import Faker

# ------------------------------------------------------------------
# CONFIG
# ------------------------------------------------------------------

# IMPORTANT: usamos localhost:9092 porque así estás conectando desde Windows
# y así está tu transform_pipeline.py.
BOOTSTRAP_SERVERS = "localhost:9092"

DIRTY_EVENTS_TOPIC = "dirty_events"
DIRTY_METADATA_TOPIC = "dirty_metadata"
DIRTY_REFERENCE_TOPIC = "dirty_reference"

fake = Faker()

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)


# ------------------------------------------------------------------
# DATA GENERATORS (DATOS SUCIOS A PROPOSITO)
# ------------------------------------------------------------------

def generate_dirty_event():
    """
    Evento crudo que simula lecturas o acciones en vivo.
    Notas:
    - entity_id puede venir mal (espacios, mayúsculas raras, None).
    - value puede venir como string, con ceros raros, N/A, etc.
    - timestamp puede venir en formatos variables.
    Esto ES lo que justifica tu capa de cleaning.
    """
    return {
        "event_id": str(uuid.uuid4()),
        "entity_id": random.choice([
            "sensor_01",
            "sensor_02",
            " SENSOR_02 ",   # con espacios sucios
            None             # faltante
        ]),
        "timestamp": fake.iso8601(),     # formato variable tipo "2025-10-28T04:20:00"
        "value": random.choice([
            42,
            "42",
            "0042",
            -9999,
            None,
            "N/A"
        ]),
    }


def generate_dirty_metadata():
    """
    Metadata de la entidad (descriptivo, catálogo).
    Igual viene toda inconsistente:
    - category cambia mayúsculas/minúsculas.
    - geo puede salir ?? o None.
    - platform viene con variaciones tipo 'Android', 'ios ' (espacio).
    """
    return {
        "entity_id": random.choice([
            "sensor_01",
            "sensor_02",
            " SENSOR_02 ",
            None
        ]),
        "category": random.choice([
            "MOBILE",
            "mobile",
            " edge ",
            None
        ]),
        "geo": random.choice([
            "MX-YUC",
            "mx-yuc",
            "??",
            None
        ]),
        "platform": random.choice([
            "android",
            "Android",
            "ios ",
            None
        ]),
    }


def generate_dirty_reference():
    """
    Tabla de referencia / lookup.
    - baseline_mean y baseline_std pueden venir como número, string, N/A...
    - label tiene ruido (' ALERT ' con espacios).
    - updated_at con timestamps tipo faker.
    """
    return {
        "entity_id": random.choice([
            "sensor_01",
            "sensor_02",
            None
        ]),
        "baseline_mean": random.choice([
            50,
            "50",
            "N/A",
            None
        ]),
        "baseline_std": random.choice([
            5.4,
            "5.4",
            None
        ]),
        "label": random.choice([
            "OK",
            "warning",
            " ALERT ",
            None
        ]),
        "updated_at": fake.iso8601(),
    }


# ------------------------------------------------------------------
# LOOP PRINCIPAL
# ------------------------------------------------------------------

def send_loop():
    """
    Genera datos sucios continuamente y los manda a Kafka.
    Este ES tu dirty producer oficial.
    No limpia nada. No valida nada. Solo empuja.
    """
    while True:
        ev = generate_dirty_event()
        md = generate_dirty_metadata()
        rf = generate_dirty_reference()

        producer.send(DIRTY_EVENTS_TOPIC, ev)
        producer.send(DIRTY_METADATA_TOPIC, md)
        producer.send(DIRTY_REFERENCE_TOPIC, rf)

        print("[dirty_producer] sent batch:")
        print("  dirty_events ->", ev)
        print("  dirty_metadata ->", md)
        print("  dirty_reference ->", rf)
        time.sleep(2)


if __name__ == "__main__":
    send_loop()
