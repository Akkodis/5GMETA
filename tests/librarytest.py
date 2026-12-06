"""Offline unit tests for the py5gmeta library (no network/DB required)."""
import unittest
from unittest import mock

import py5gmeta
from py5gmeta.common import address, database, geotile, message
from py5gmeta.common.platform import FiveGMetaPlatform
from py5gmeta.common import api
from py5gmeta.exceptions import ApiError, DiscoveryError, Py5gmetaError


def _platform():
    return FiveGMetaPlatform("https://example.org", "u", "p", "31090", "443",
                             "5gmeta", "5gmeta_login", "secret", "user", "pass")


class PlatformTest(unittest.TestCase):
    def test_get_client_name_no_recursion(self):
        self.assertEqual(_platform().get_client_name(), "5gmeta_login")

    def test_bootstrap_port(self):
        self.assertEqual(_platform().get_bootstrap_port(), "31090")

    def test_api_endpoint(self):
        self.assertEqual(_platform().get_platform_api_endpoint(), "https://example.org/api/v1")


class SerializationTest(unittest.TestCase):
    def test_json_name_camelcase(self):
        self.assertEqual(database.json_name({"data_type_info": 1, "source_id": 2}),
                         {"dataTypeInfo": 1, "sourceId": 2})

    def test_to_json_nested(self):
        meta = message.generate_metadata("cits", "cam", 1.0, "json", "upload", "France",
                                         "Europe", 43.6, 1.43, 2, 3, 4, "vehicle")
        payload = database.to_json(meta)
        self.assertIn("dataTypeInfo", payload)
        self.assertIn("dataSourceInfo", payload)


class MessageTest(unittest.TestCase):
    def test_body_size_bytes(self):
        self.assertEqual(message._body_size(b"abcd"), 4)

    def test_body_size_str(self):
        self.assertEqual(message._body_size("abc"), 3)

    def test_body_size_dict(self):
        self.assertGreater(message._body_size({"a": 1}), 0)

    def test_generate_metadata_honors_country(self):
        with mock.patch.object(geotile, "get_country_from",
                               side_effect=AssertionError("should not geocode when country given")):
            meta = message.generate_metadata("cits", "cam", 1.0, "json", "upload", "France",
                                             "Europe", 43.6, 1.43, 2, 3, 4, "vehicle")
        self.assertEqual(meta.data_source_info.source_location_info.location_country, "France")


class AddressTest(unittest.TestCase):
    def test_amqp_url(self):
        self.assertEqual(address.get_amqp_broker_url("h", 5672, "u", "p"),
                         "amqp://u:p@h:5672")

    def test_amqps_url(self):
        self.assertEqual(address.get_amqp_broker_url("h", 5671, "u", "p", scheme="amqps"),
                         "amqps://u:p@h:5671")


class GeotileTest(unittest.TestCase):
    def test_tile_by_position(self):
        tile = geotile.get_tile_by_position(43.6, 1.43, zoom=18)
        self.assertIsInstance(tile, str)
        self.assertTrue(tile.isdigit())


class FakeResponse:
    def __init__(self, status, payload):
        self.status_code = status
        self._payload = payload
        self.text = str(payload)

    def json(self):
        return self._payload


class ApiTest(unittest.TestCase):
    def test_discover_missing_returns_sentinel(self):
        with mock.patch.object(api.http, "get", return_value=FakeResponse(200, [])):
            host, port = api.discover_sb_service("https://x", 123456, "message-broker", {})
        self.assertEqual((host, port), ("", -1))

    def test_discover_found(self):
        payload = [{"sb_services": [{"service_name": "message-broker", "host": "h", "port": 5672}]}]
        with mock.patch.object(api.http, "get", return_value=FakeResponse(200, payload)):
            host, port = api.discover_sb_service("https://x", 123456, "message-broker", {})
        self.assertEqual((host, port), ("h", 5672))

    def test_register_raises_when_service_missing(self):
        with mock.patch.object(api, "discover_sb_service", return_value=("", -1)):
            with self.assertRaises(DiscoveryError):
                api.register("https://x", object(), 123456, {})

    def test_get_types_raises_apierror_on_http_error(self):
        with mock.patch.object(api.http, "get", return_value=FakeResponse(500, {})):
            with self.assertRaises(ApiError):
                api.get_types("https://x", {}, 1)


class ExceptionsTest(unittest.TestCase):
    def test_hierarchy(self):
        self.assertTrue(issubclass(ApiError, Py5gmetaError))
        self.assertTrue(issubclass(DiscoveryError, Py5gmetaError))

    def test_apierror_status(self):
        self.assertEqual(ApiError("boom", 404).status_code, 404)

    def test_version(self):
        self.assertEqual(py5gmeta.__version__, "0.1.0")


if __name__ == "__main__":
    unittest.main()
