"""Exception hierarchy for py5gmeta.

Library code raises these instead of calling ``sys.exit`` so that callers can
handle failures programmatically.
"""


class Py5gmetaError(Exception):
    """Base class for all py5gmeta errors."""


class ConfigurationError(Py5gmetaError):
    """Missing/invalid configuration (e.g. an unset environment variable)."""


class AuthenticationError(Py5gmetaError):
    """Failed to authenticate against the identity provider."""


class DiscoveryError(Py5gmetaError):
    """A MEC/service could not be discovered."""


class ApiError(Py5gmetaError):
    """An HTTP API call failed.

    Attributes:
        status_code: the HTTP status code, if available.
    """

    def __init__(self, message, status_code=None):
        super().__init__(message)
        self.status_code = status_code


class BrokerError(Py5gmetaError):
    """A message-broker (AMQP/Kafka) operation failed."""
