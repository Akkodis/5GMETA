"""Offline unit tests for py5gmeta ksql injection hardening (WP3)."""
import unittest
from unittest.mock import patch

from py5gmeta.common.validation import sanitize_ksql_identifier, escape_ksql_literal
from py5gmeta.kafka import ksqlmeta


class ValidationTest(unittest.TestCase):
    def test_identifier(self):
        self.assertEqual(sanitize_ksql_identifier("cits_stream"), "CITS_STREAM")
        for payload in ("x'; DROP STREAM y;--", "a b", "a'b", 'a"b', "", None):
            with self.assertRaises(ValueError):
                sanitize_ksql_identifier(payload)

    def test_literal(self):
        self.assertEqual(escape_ksql_literal("a'b"), "a''b")
        for payload in ("a\\'b", "a\nb", None):
            with self.assertRaises(ValueError):
                escape_ksql_literal(payload)


class FakeClient:
    def __init__(self):
        self.statements = []

    def ksql(self, statement):
        self.statements.append(statement)
        if statement.strip().lower() == 'show streams;':
            return [{'streams': [{'name': 'CITS_STREAM'}]}]
        return []


class QueryStreamTest(unittest.TestCase):
    def test_injection_in_sender_id_escaped(self):
        client = FakeClient()
        with patch.object(ksqlmeta, 'exists_stream', return_value=True), \
             patch.object(ksqlmeta, 'drop_stream'):
            ksqlmeta.query_stream_to_topic(client, "CITS_STREAM", "OUT",
                                           sender_id="v1' OR '1'='1")
        stmt = client.statements[-1]
        # quotes are doubled: the payload stays inside a single literal
        self.assertIn("'v1'' OR ''1''=''1'", stmt)
        self.assertNotIn("'v1' OR", stmt)

    def test_injection_in_stream_name_rejected(self):
        client = FakeClient()
        with self.assertRaises(ValueError):
            ksqlmeta.query_stream_to_topic(client, "CITS_STREAM; DROP STREAM X", "OUT")

    def test_statement_wellformed(self):
        client = FakeClient()
        with patch.object(ksqlmeta, 'exists_stream', return_value=True), \
             patch.object(ksqlmeta, 'drop_stream'):
            ksqlmeta.query_stream_to_topic(client, "CITS_STREAM", "OUT",
                                           sender_id="v1", tile_filter="1230")
        stmt = client.statements[-1]
        self.assertIn("FROM CITS_STREAM", stmt)
        self.assertIn("'v1'", stmt)
        self.assertIn("AND `PROPERTIES`['tile'] LIKE '1230';", stmt)
        self.assertTrue(stmt.endswith(";"))


if __name__ == "__main__":
    unittest.main()
