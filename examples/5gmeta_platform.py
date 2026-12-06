#!/usr/bin/python3
# coding=utf-8

import os

from py5gmeta.common.platform import FiveGMetaPlatform

# Credentials come from the environment; never hardcode them here.
platform_url = os.environ.get("PY5GMETA_PLATFORM_URL", "https://cloudplatform.francecentral.cloudapp.azure.com")
bootstrap_port = os.environ.get("PY5GMETA_BOOTSTRAP_PORT", "31081")
registry_port = os.environ.get("PY5GMETA_REGISTRY_PORT", "443")
username = os.environ.get("PY5GMETA_USERNAME", "")
password = os.environ.get("PY5GMETA_PASSWORD", "")
amqp_user = os.environ.get("PY5GMETA_AMQP_USER", "")
amqp_password = os.environ.get("PY5GMETA_AMQP_PASSWORD", "")
realm_name = os.environ.get("PY5GMETA_REALM", "5gmeta")
client_id = os.environ.get("PY5GMETA_CLIENT_ID", "5gmeta_login")
client_secret = os.environ.get("PY5GMETA_CLIENT_SECRET", "")


if __name__ == "__main__":
    platform = FiveGMetaPlatform(platform_url, amqp_user, amqp_password, bootstrap_port, registry_port, realm_name, client_id, client_secret, username, password)
    platform.run()
