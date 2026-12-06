"""py5gmeta — Python client library for the 5GMETA Platform.

Submodules:
    py5gmeta.common      API, identity, metadata, addressing, geotiles
    py5gmeta.kafka       Kafka consumer/producer and ksqlDB helpers
    py5gmeta.activemq    AMQP (Qpid Proton) sender/receiver helpers
    py5gmeta.cli         Interactive command-line flow
"""
from py5gmeta.exceptions import (
    ApiError,
    AuthenticationError,
    BrokerError,
    ConfigurationError,
    DiscoveryError,
    Py5gmetaError,
)

__version__ = "0.1.0"

__all__ = [
    "__version__",
    "Py5gmetaError",
    "ConfigurationError",
    "AuthenticationError",
    "DiscoveryError",
    "ApiError",
    "BrokerError",
]
