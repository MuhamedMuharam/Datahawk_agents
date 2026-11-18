"""Phase 0 broker/topic check; does not replay the held-out feed."""
from confluent_kafka.admin import AdminClient

from kestrel_m2 import config


def main():
    metadata = AdminClient({"bootstrap.servers": config.KAFKA_BOOTSTRAP}).list_topics(timeout=20)
    for name in config.TOPICS:
        topic = metadata.topics.get(name)
        if topic is None or topic.error or len(topic.partitions) != config.KAFKA_PARTITIONS:
            raise RuntimeError(f"Topic {name} must exist with {config.KAFKA_PARTITIONS} partitions")
    print("Phase 0 Kafka check passed: all three topics have three partitions. "
          "Producer/consumer processing arrives in Phase 5.")


if __name__ == "__main__":
    main()
