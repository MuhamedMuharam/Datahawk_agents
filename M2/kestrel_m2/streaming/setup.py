"""Checks that Kafka is reachable and the three topics exist. Replaced by the producer and consumer in Task 4."""
from confluent_kafka.admin import AdminClient

from kestrel_m2 import config


def main():
    metadata = AdminClient({"bootstrap.servers": config.KAFKA_BOOTSTRAP}).list_topics(timeout=20)
    for name in config.TOPICS:
        topic = metadata.topics.get(name)
        if topic is None or topic.error or len(topic.partitions) != config.KAFKA_PARTITIONS:
            raise RuntimeError(f"Topic {name} must exist with {config.KAFKA_PARTITIONS} partitions")
    print("Kafka check passed: all three topics have three partitions.")


if __name__ == "__main__":
    main()
