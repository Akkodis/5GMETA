"""Input validation helpers for py5gmeta (pure functions, no dependencies).

Used before building ksqlDB statements from user-supplied values.
"""
import re

# ksqlDB/Kafka identifiers: hyphens and dots are legal in quoted ksql
# identifiers and Kafka topic names; quotes, spaces and semicolons are not.
_IDENTIFIER_RE = re.compile(r"[A-Za-z0-9._-]+\Z")


def sanitize_ksql_identifier(name):
    """Return name uppercased if it is a safe ksqlDB identifier.

    Raises ValueError otherwise. Never interpolate unvalidated names into
    CREATE/DROP STREAM or connector statements.
    """
    if not isinstance(name, str) or _IDENTIFIER_RE.match(name) is None:
        raise ValueError("Invalid ksqlDB identifier: %r" % (name,))
    return name.upper()


def escape_ksql_literal(value):
    """Escape a string for use inside a ksqlDB single-quoted literal.

    Single quotes are doubled; backslashes and control characters are
    rejected to avoid statement breakouts.
    """
    if not isinstance(value, str):
        raise ValueError("ksqlDB literal must be a string")
    if "\\" in value or any(ord(c) < 32 for c in value):
        raise ValueError("Invalid characters in ksqlDB literal")
    return value.replace("'", "''")
