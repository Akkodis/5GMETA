"""Environment-based configuration for the live integration tests.

Credentials must NEVER be committed. Export the PY5GMETA_* environment
variables below to run the integration tests against a live platform;
when they are unset the tests are skipped.

Example:
    export PY5GMETA_USERNAME="myuser"
    export PY5GMETA_PASSWORD="..."
    export PY5GMETA_CLIENT_SECRET="..."
    python -m unittest discover -s tests -p '*test.py'
"""
import os
import unittest

# Platform endpoints (not secret; overridable for other deployments)
PLATFORM_URL = os.environ.get(
    "PY5GMETA_PLATFORM_URL", "https://cloudplatform.francecentral.cloudapp.azure.com")
MEC_HOST = os.environ.get(
    "PY5GMETA_MEC_HOST", "akkodismec.francecentral.cloudapp.azure.com")
IDENTITY_URL = os.environ.get("PY5GMETA_IDENTITY_URL", PLATFORM_URL + "/identity/")
API_ENDPOINT = os.environ.get("PY5GMETA_API_ENDPOINT", PLATFORM_URL + "/api/v1")

# Keycloak / platform account (secret: no defaults)
USERNAME = os.environ.get("PY5GMETA_USERNAME", "")
PASSWORD = os.environ.get("PY5GMETA_PASSWORD", "")
CLIENT_ID = os.environ.get("PY5GMETA_CLIENT_ID", "5gmeta_login")
CLIENT_SECRET = os.environ.get("PY5GMETA_CLIENT_SECRET", "")
REALM_NAME = os.environ.get("PY5GMETA_REALM", "5gmeta")

# Shared platform / AMQP broker account (secret: no defaults)
PLATFORM_USER = os.environ.get("PY5GMETA_PLATFORM_USER", "")
PLATFORM_PASSWORD = os.environ.get("PY5GMETA_PLATFORM_PASSWORD", "")
AMQP_USER = os.environ.get("PY5GMETA_AMQP_USER", PLATFORM_USER)
AMQP_PASSWORD = os.environ.get("PY5GMETA_AMQP_PASSWORD", PLATFORM_PASSWORD)

# Database account (secret: no defaults)
DB_USER = os.environ.get("PY5GMETA_DB_USER", "")
DB_PASSWORD = os.environ.get("PY5GMETA_DB_PASSWORD", "")

requires_platform_credentials = unittest.skipUnless(
    USERNAME and PASSWORD and CLIENT_SECRET,
    "Set PY5GMETA_USERNAME, PY5GMETA_PASSWORD and PY5GMETA_CLIENT_SECRET "
    "to run this live integration test")

requires_amqp_credentials = unittest.skipUnless(
    AMQP_USER and AMQP_PASSWORD,
    "Set PY5GMETA_AMQP_USER and PY5GMETA_AMQP_PASSWORD "
    "(or PY5GMETA_PLATFORM_USER/PASSWORD) to run this live integration test")

requires_kafka_credentials = unittest.skipUnless(
    PLATFORM_USER and PLATFORM_PASSWORD,
    "Set PY5GMETA_PLATFORM_USER and PY5GMETA_PLATFORM_PASSWORD "
    "to run this live integration test")
