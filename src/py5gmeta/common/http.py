"""Shared HTTP session with connection pooling, timeouts and retries.

All py5gmeta HTTP calls should go through :func:`request` so they reuse a
pooled session and never hang without a timeout.
"""
import os

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

DEFAULT_TIMEOUT = float(os.environ.get("PY5GMETA_HTTP_TIMEOUT", "10"))

_session = None


def get_session():
    """Return the process-wide pooled :class:`requests.Session`."""
    global _session
    if _session is None:
        session = requests.Session()
        retry = Retry(
            total=2,
            backoff_factor=0.3,
            status_forcelist=(502, 503, 504),
            allowed_methods=frozenset(["GET", "POST", "PUT", "DELETE", "PATCH"]),
        )
        adapter = HTTPAdapter(max_retries=retry, pool_connections=10, pool_maxsize=20)
        session.mount("http://", adapter)
        session.mount("https://", adapter)
        _session = session
    return _session


def request(method, url, **kwargs):
    """Perform an HTTP request with a default timeout."""
    kwargs.setdefault("timeout", DEFAULT_TIMEOUT)
    return get_session().request(method, url, **kwargs)


def get(url, **kwargs):
    return request("GET", url, **kwargs)


def post(url, **kwargs):
    return request("POST", url, **kwargs)


def put(url, **kwargs):
    return request("PUT", url, **kwargs)


def delete(url, **kwargs):
    return request("DELETE", url, **kwargs)
