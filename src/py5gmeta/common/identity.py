"""Keycloak identity helpers.

Failures raise :class:`py5gmeta.exceptions.AuthenticationError`. Tokens are
never logged.
"""
import logging

from keycloak import KeycloakOpenID

from py5gmeta.exceptions import AuthenticationError

logger = logging.getLogger(__name__)


def configure_client(url, realm_name, client_id, client_secret):
    return KeycloakOpenID(server_url=url, client_id=client_id,
                          realm_name=realm_name, client_secret_key=client_secret)


def get_auth_token(url, realm_name, client_id, client_secret, username, password):
    try:
        client = configure_client(url, realm_name, client_id, client_secret)
        return client.token(username, password)
    except Exception as err:
        logger.error("Authentication failed for user %s", username)
        raise AuthenticationError(f"Could not obtain an access token: {err}") from err


def get_header_with_token(url, realm_name, client_id, client_secret, username, password):
    access_token = get_auth_token(url, realm_name, client_id, client_secret, username, password)
    return {"Authorization": "Bearer " + access_token["access_token"]}


def get_x_user_info(url, realm_name, client_id, client_secret, username, password):
    try:
        client = configure_client(url, realm_name, client_id, client_secret)
        token = client.token(username, password)
        return client.userinfo(token["access_token"])
    except Exception as err:
        logger.error("Could not retrieve user info for %s", username)
        raise AuthenticationError(f"Could not retrieve user info: {err}") from err
