"""
Log Producer — Simulates distributed service log events
Sends structured log messages to Kafka topic.
"""

import json
import random
import time
import uuid
import argparse
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

SERVICES = ["auth-service", "payment-service", "api-gateway",
            "user-service", "inventory-service", "notification-service"]
LOG_LEVELS = ["INFO", "WARN", "ERROR", "DEBUG"]
LEVEL_WEIGHTS = [0.70, 0.15, 0.10, 0.05]

ERROR_MESSAGES = [
    "Connection timeout after 30s",
    "Database connection pool exhausted",
    "NullPointerException in handler",
    "Request rate limit exceeded",
    "Memory allocation failed",
    "SSL certificate expired",
    "Upstream service unavailable",
]
INFO_MESSAGES = [
    "Request processed successfully",
    "User authenticated",
    "Cache hit ratio: 94%",
    "Health check passed",
    "Scheduled job completed",
    "Configuration reloaded",
]


def generate_log_event() -> dict:
    """Generate a realistic structured log event."""
    service  = random.choice(SERVICES)
    level    = random.choices(LOG_LEVELS, weights=LEVEL_WEIGHTS)[0]
    latency  = random.randint(5, 5000)

    # Inject anomalies — high latency spikes
    is_anomaly = latency > 2000 or level == "ERROR"

    if level == "ERROR":
        message = random.choice(ERROR_MESSAGES)
    else:
        message = random.choice(INFO_MESSAGES)

    return {
        "event_id":    str(uuid.uuid4()),
        "timestamp":   datetime.utcnow().isoformat() + "Z",
        "service":     service,
        "level":       level,
        "message":     message,
        "latency_ms":  latency,
        "is_anomaly":  is_anomaly,
        "host":        f"{service}-pod-{random.randint(1,5)}",
        "trace_id":    str(uuid.uuid4())[:8],
        "status_code": random.choice([200, 200, 200, 400, 500, 503]) if level == "ERROR" else 200,
    }


def run_producer(kafka_host: str, topic: str, rate: float):
    """Continuously produce log events to Kafka."""
    print(f"Connecting to Kafka at {kafka_host}...")
    try:
        producer = KafkaProducer(
            bootstrap_servers=kafka_host,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8"),
            acks="all",
            retries=3,
        )
    except NoBrokersAvailable:
        print("Kafka not available — running in simulation mode (printing to stdout)")
        producer = None

    print(f"Producing to topic '{topic}' at {rate} events/sec")
    count = 0
    try:
        while True:
            event = generate_log_event()
            if producer:
                producer.send(topic, key=event["service"], value=event)
            else:
                print(json.dumps(event, indent=2))
            count += 1
            if count % 100 == 0:
                print(f"Produced {count} events")
            time.sleep(1.0 / rate)
    except KeyboardInterrupt:
        print(f"\nStopped. Total events produced: {count}")
        if producer:
            producer.flush()
            producer.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Kafka Log Producer")
    parser.add_argument("--kafka-host", default="localhost:9092")
    parser.add_argument("--topic",      default="service-logs")
    parser.add_argument("--rate",       type=float, default=100.0,
                        help="Events per second")
    args = parser.parse_args()
    run_producer(args.kafka_host, args.topic, args.rate)
