import os
import unittest
from unittest import mock

from py5gmeta.common import address
from py5gmeta.exceptions import ConfigurationError, DiscoveryError


class AddressTestCase(unittest.TestCase):
    def test_get_amqp_broker_url(self):
        self.assertEqual(address.get_amqp_broker_url("host", "5672", "user", "pass"),
                         "amqp://user:pass@host:5672")

    def test_get_amqp_broker_url_tls(self):
        self.assertEqual(address.get_amqp_broker_url("host", "5671", "user", "pass", scheme="amqps"),
                         "amqps://user:pass@host:5671")

    def test_get_url_from_env(self):
        env = {"AMQP_USER": "user", "AMQP_PASSWORD": "pass", "AMQP_HOST": "host", "AMQP_PORT": "5672"}
        with mock.patch.dict(os.environ, env, clear=False):
            self.assertEqual(address.get_url(), "amqp://user:pass@host:5672")

    def test_get_url_missing_credentials_raises(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            with self.assertRaises(ConfigurationError):
                address.get_url()

    def test_get_message_broker_address_by_tile(self):
        env = {"AMQP_USER": "user", "AMQP_PASSWORD": "pass"}
        with mock.patch.dict(os.environ, env, clear=False), \
             mock.patch.object(address.api, "discover_sb_service", return_value=("host", 5672)):
            url = address.get_message_broker_address_by_tile("https://x", "0313331232010333", {})
        self.assertEqual(url, "amqp://user:pass@host:5672")

    def test_get_message_broker_address_by_tile_not_found(self):
        with mock.patch.object(address.api, "discover_sb_service", return_value=("", -1)):
            with self.assertRaises(DiscoveryError):
                address.get_message_broker_address_by_tile("https://x", "0313331232010333", {})


if __name__ == '__main__':
    unittest.main()
