# Import stdlib utilities and Kafka client dependencies.
import json, os, random, time
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

# Read runtime configuration from environment variables (with sensible defaults).
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "broker-1:9092,broker-2:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "volcano_observations")
N = int(os.getenv("N_VOLCANOES", "10"))
DT = float(os.getenv("EVENT_INTERVAL_SECONDS", "0.5"))
SEED = int(os.getenv("PRODUCER_SEED", "42"))
KEY_MODE = os.getenv("PRODUCER_KEY_MODE", "volcano").lower()


# Return the current UTC time as an ISO-8601 string.
def now_utc():
    return datetime.now(timezone.utc).isoformat()


def wait_for_topic(producer: KafkaProducer, topic: str, timeout_seconds: int = 180) -> None:
    deadline = time.time() + timeout_seconds
    while True:
        partitions = producer.partitions_for(topic)
        if partitions:
            return
        if time.time() >= deadline:
            raise TimeoutError(f"Kafka topic `{topic}` was not found after {timeout_seconds}s")
        print(f"Topic `{topic}` not found yet, waiting...", flush=True)
        time.sleep(2)


# Connect to Kafka and continuously publish simulated volcano observation events.
def main():
    # Build a fixed set of volcano IDs and a seeded RNG for reproducible event streams.
    volcanoes = [f"V_{i:02d}" for i in range(N)]
    rnd = random.Random(SEED)

    # Wait for Kafka to become available (useful with Docker startup order).
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP_SERVERS,
                key_serializer=lambda k: k.encode(),
                value_serializer=lambda v: json.dumps(v).encode(),
            )
            print(
                f"Connected to Kafka at `{BOOTSTRAP_SERVERS}`; producing to topic `{TOPIC}`",
                flush=True,
            )
            wait_for_topic(producer, TOPIC)
            break
        except NoBrokersAvailable:
            print("Kafka not ready, retrying in 5s...", flush=True)
            time.sleep(5)

    # Generate random metrics, send them to Kafka, and throttle the publish rate.
    while True:
        vid = rnd.choice(volcanoes)
        event = {
            "event_time": now_utc(),
            "volcano_id": vid,
            "tremor": round(rnd.uniform(0, 5), 2),
            "so2": round(rnd.uniform(0, 20), 2),
            "temp": round(rnd.uniform(50, 120), 2),
        }
        if KEY_MODE == "none":
            producer.send(TOPIC, value=event)
        elif KEY_MODE == "random":
            producer.send(TOPIC, key=str(rnd.getrandbits(64)), value=event)
        else:
            producer.send(TOPIC, key=vid, value=event)
        time.sleep(DT)


# Run the producer when this file is executed as a script.
if __name__ == "__main__":
    main()
