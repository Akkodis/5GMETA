"""AMQP broker address helpers.

Credentials come from the environment (``AMQP_USER`` / ``AMQP_PASSWORD``;
``AMQP_PASS`` is accepted as a legacy fallback). Use ``scheme='amqps'`` for
TLS. Missing configuration raises :class:`py5gmeta.exceptions.ConfigurationError`.
"""
import logging
import os

from py5gmeta.common import api
from py5gmeta.exceptions import ConfigurationError, DiscoveryError

logger = logging.getLogger(__name__)


def _credentials():
    username = os.getenv("AMQP_USER")
    password = os.getenv("AMQP_PASSWORD") or os.getenv("AMQP_PASS")
    if not username or not password:
        raise ConfigurationError("AMQP_USER and AMQP_PASSWORD must be set")
    return username, password


def get_amqp_broker_url(host, port, username, password, scheme="amqp"):
    return f"{scheme}://{username}:{password}@{host}:{port}"


def get_url(scheme="amqp"):
    username, password = _credentials()
    host = os.getenv("AMQP_HOST")
    port = os.getenv("AMQP_PORT")
    if not host or not port:
        raise ConfigurationError("AMQP_HOST and AMQP_PORT must be set")
    return get_amqp_broker_url(host, port, username, password, scheme)


def get_message_video_broker_url():
    return get_url() + "/topic://video"


def get_message_broker_address_by_tile(url, tile, auth_headers, scheme="amqp"):
    """Discover the message-broker for a tile and build its AMQP URL."""
    host, port = api.discover_sb_service(url, tile, "message-broker", auth_headers)
    if not host or port in (0, -1):
        raise DiscoveryError("Could not discover the message-broker host and port")
    username, password = _credentials()
    return get_amqp_broker_url(str(host), str(port), username, password, scheme)
