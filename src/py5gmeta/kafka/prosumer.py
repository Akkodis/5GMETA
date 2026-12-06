"""Kafka consumer/producer helpers (Confluent client + Avro schema registry)."""
import io
import json
import logging
import os
import statistics
import time
from uuid import uuid4

import proton
from avro.io import BinaryDecoder
from confluent_kafka import DeserializingConsumer, Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import StringDeserializer

from py5gmeta.cli import insert_topic  # noqa: F401  (interactive helper, re-exported)
from py5gmeta.common.helpers import delivery_report, msg_to_dict
from py5gmeta.common.message import EventMessage

logger = logging.getLogger(__name__)

latencies = [0] * 10


def add_latency(value):
    if len(latencies) >= 10:
        latencies.pop(0)
    latencies.append(value)


def consume(avro, latencies, poll, topic, function):
    avro.subscribe([topic.upper()])
    logger.info("Subscribed to topic: %s", topic)
    try:
        while True:
            msg = avro.poll(poll)
            if msg is None:
                continue
            if msg.error():
                logger.error("Consumer error: %s", msg.error())
                continue
            mydata = msg.value()
            # The QPID proton message sent from the S&D to the MEC
            raw_sd = mydata["BYTES_PAYLOAD"]
            msg_sd = proton.Message()
            proton.Message.decode(msg_sd, raw_sd)
            function(msg_sd, topic)
    finally:
        avro.close()


def process_with_latencies(msg_sd, gauge):
    latency = time.time() * 1000 - msg_sd.properties["timestamp"]
    add_latency(latency)
    mean = statistics.mean(latencies)
    gauge.set(mean)
    logger.debug("Latency: %s", mean)


def write_message(msg_sd, i, output_dir="."):
    body = msg_sd.body
    logger.debug("Message size: %s", len(body) if body is not None else 0)
    path = os.path.join(output_dir, f"body_{i}.txt")
    try:
        with open(path, "w") as outfile:
            outfile.write(body)
    except OSError as e:
        logger.error("Could not write %s: %s", path, e)


def decode(reader, msg_value):
    message_bytes = io.BytesIO(msg_value)
    message_bytes.seek(5)
    decoder = BinaryDecoder(message_bytes)
    return reader.read(decoder)


def create_consumer(platform_address, bootstrap_port, registry_port, group_id, topic):
    """Create a Kafka consumer for the given topic."""
    scheme = os.environ.get("PY5GMETA_REGISTRY_SCHEME", "http")
    schema_registry_client = SchemaRegistryClient({"url": f"{scheme}://{platform_address}:{registry_port}"})
    avro_deserializer = AvroDeserializer(schema_registry_client=schema_registry_client)
    return DeserializingConsumer({
        "bootstrap.servers": f"{platform_address}:{bootstrap_port}",
        "group.id": group_id,
        "auto.offset.reset": "earliest",
        "key.deserializer": StringDeserializer("utf_8"),
        "value.deserializer": avro_deserializer,
    })


def create_producer(platform_address=None, bootstrap_port=None, **config):
    """Create a Kafka producer. Pass ``bootstrap.servers`` via address/port or config."""
    conf = dict(config)
    if platform_address is not None and bootstrap_port is not None:
        conf["bootstrap.servers"] = f"{platform_address}:{bootstrap_port}"
    return Producer(conf)


def produce(producer, message, topic):
    logger.info("Producing EventMessage records to topic %s. ^C to exit.", topic)
    producer.poll(0.0)
    try:
        msg = EventMessage(properties={"message": message})
        producer.produce(topic=topic, key=str(uuid4()),
                         value=json.dumps(msg_to_dict(msg, None)), on_delivery=delivery_report)
    except ValueError:
        logger.warning("Invalid input, discarding record...")
    producer.flush()
