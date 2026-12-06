"""Serialization helpers and backward-compatible access to the interactive CLI.

The interactive flow now lives in :mod:`py5gmeta.cli`; the names are re-exported
here so existing imports (``from py5gmeta.common import helpers``) keep working.
"""
import logging

from py5gmeta.cli import (  # noqa: F401  (re-exported for backward compatibility)
    get_tiles_by_choice,
    get_topics,
    insert_datatypes,
    insert_tiles,
    print_topics_information,
    produce_or_consume,
)

logger = logging.getLogger(__name__)


def msg_to_dict(msg, ctx):
    """Return a dict representation of an EventMessage for serialization."""
    return dict(
        correlation_id=msg.correlation_id,
        redelivered=msg.redelivered,
        reply_to=msg.reply_to,
        destination=msg.destination,
        message_id=msg.message_id,
        mode=msg.mode,
        type=msg.type,
        priority=msg.priority,
        payload=msg.payload,
        properties=msg.properties,
    )


def delivery_report(err, msg):
    """Kafka delivery callback: log failure or success of a produced message."""
    if err is not None:
        logger.error("Delivery failed for record %s: %s", msg.key(), err)
        return
    logger.info("Record %s produced to %s [%s] at offset %s",
                msg.key(), msg.topic(), msg.partition(), msg.offset())
