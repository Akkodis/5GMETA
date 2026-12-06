"""HTTP client helpers for the 5GMETA Cloud Platform API.

All calls reuse the pooled session in :mod:`py5gmeta.common.http` (timeouts +
retries), raise :class:`py5gmeta.exceptions.ApiError` /
:class:`py5gmeta.exceptions.DiscoveryError` on failure instead of exiting the
process, and log instead of printing. Credentials are never logged.
"""
import json
import logging

from py5gmeta.common import database, http
from py5gmeta.exceptions import ApiError, DiscoveryError

logger = logging.getLogger(__name__)


def _raise_for_status(response, context):
    if response.status_code >= 400:
        raise ApiError(f"{context} failed: HTTP {response.status_code}", response.status_code)
    return response


def get_types(url: str, auth_header: dict, mec_id: int):
    """Get instance types available on the MEC server."""
    try:
        response = http.get(f"{url}/mecs/{mec_id}/types", headers=auth_header)
    except Exception as err:
        raise ApiError(f"Error getting the instance types: {err}") from err
    return _raise_for_status(response, "get_types").text


def request_instance(url: str, auth_header: dict, mec_id: int, data):
    """Deploy a pipeline instance of the selected type on the MEC server."""
    try:
        response = http.post(f"{url}/mecs/{mec_id}/instances", headers=auth_header, data=data)
        _raise_for_status(response, "request_instance")
        return response.json()
    except ApiError:
        raise
    except Exception as err:
        raise ApiError(f"Error deploying the instance of the selected pipeline: {err}") from err


def delete_instance(url: str, auth_header: dict, mec_id: int, instance_id: int):
    """Delete a pipeline instance from a MEC server."""
    try:
        response = http.delete(f"{url}/mecs/{mec_id}/instances/{instance_id}", headers=auth_header)
        return _raise_for_status(response, "delete_instance")
    except Exception as err:
        raise ApiError(f"Error deleting the instance: {err}") from err


def get_topic(url: str, auth_headers: dict):
    """Get the Kafka topic for the given tile and instance type."""
    try:
        response = http.post(url, headers=auth_headers)
        return _raise_for_status(response, "get_topic").text
    except Exception as err:
        raise ApiError(f"Error getting the topic: {err}") from err


def get_datatype_from_tile(url, auth_header, tile: int):
    """Get the datatypes available in a tile."""
    try:
        response = http.get(f"{url}/datatypes/{tile}", headers=auth_header)
        return _raise_for_status(response, "get_datatype_from_tile").text
    except Exception as err:
        raise ApiError(f"Error getting datatypes: {err}") from err


def request_recource(url, endpoint, auth_header, tile, data_type, sub_type, instance_type, filters):
    query = f"/query?dataSubType={sub_type}&quadkey={tile}&instance_type={instance_type}"
    try:
        response = http.post(url + endpoint + data_type + query, headers=auth_header)
        _raise_for_status(response, "request_recource")
        return response.text
    except ApiError:
        raise
    except Exception as err:
        raise ApiError(f"Error requesting resource: {err}") from err


def request_topic(url, auth_header, tile, data_type, sub_type, instance_type, filters):
    return request_recource(url, "/topics/", auth_header, tile, data_type, sub_type, instance_type, filters)


def get_ids(url, auth_header, tile, data_type, sub_type, instance_type, filters=""):
    return request_recource(url, "/dataflows/", auth_header, tile, data_type, sub_type, instance_type, filters)


def get_properties(url, auth_header, tile, data_type, sub_type, instance_type, filters):
    return request_recource(url, "/datatypes/", auth_header, tile, data_type + "/properties/",
                            sub_type, instance_type, filters)


def get_id_properties(url, auth_header, mec_id):
    try:
        response = http.get(f"{url}/dataflows/{mec_id}", headers=auth_header)
        _raise_for_status(response, "get_id_properties")
        return response.json()
    except Exception as err:
        raise ApiError(f"Error requesting id properties: {err}") from err


def delete_topic(url, auth_header, topic):
    try:
        response = http.delete(f"{url}/topics/{topic}", headers=auth_header)
        return _raise_for_status(response, "delete_topic")
    except Exception as err:
        raise ApiError(f"Error deleting the topic: {err}") from err


def get_tiles(url, auth_header):
    try:
        response = http.get(f"{url}/mec/tile", headers=auth_header)
        return _raise_for_status(response, "get_tiles").text
    except Exception as err:
        raise ApiError(f"Error getting tiles: {err}") from err


def get_mec_id(url: str, auth_header, tile: int):
    try:
        response = http.get(f"{url}/mec/tile/{tile}", headers=auth_header)
        _raise_for_status(response, "get_mec_id")
        json_response = response.json()
        return json_response[0]["id"]
    except Exception as err:
        raise ApiError(f"Error getting MEC ID: {err}") from err


def discover_sb_service(url: str, tile: int, service_name: str, auth_headers):
    """Return ``(host, port)`` of a southbound service, or ``("", -1)`` if absent."""
    response = http.get(f"{url}/mec/tile/{tile}", headers=auth_headers)
    _raise_for_status(response, "discover_sb_service")
    json_response = response.json()
    for mec in json_response:
        for service in mec.get("sb_services", []):
            if service.get("service_name") == service_name:
                return service["host"], service["port"]
    logger.warning("Service %s not found for tile %s", service_name, tile)
    return "", -1


def register(url, dataflow_metadata, tile, auth_headers, x_user_info=""):
    """Register a dataflow; return ``(dataflow_id, topic, send)``."""
    service_name = "registration-api"
    registration_host, registration_port = discover_sb_service(url, tile, service_name, auth_headers)
    if not registration_host:
        raise DiscoveryError(f"{service_name} service not found for tile {tile}")

    payload = json.loads(database.to_json(dataflow_metadata))
    headers = dict(auth_headers)
    headers["X_UserInfo"] = x_user_info
    response = http.post(f"https://{registration_host}:{registration_port}/api/v1/dataflows/",
                         json=payload, headers=headers)
    _raise_for_status(response, "register")
    data = response.json()
    return data["id"], data["topic"], data["send"]


def keep_alive_dataflow(url, dataflow_metadata, dataflow_id, auth_headers):
    """Update dataflow info to signal the dataflow is still available."""
    meta = json.loads(database.to_json(dataflow_metadata))
    tile = meta["dataSourceInfo"]["sourceLocationInfo"]["locationQuadkey"]
    host, port = discover_sb_service(url, tile, "registration-api", auth_headers)
    if not host:
        raise DiscoveryError(f"registration-api service not found for tile {tile}")
    return http.put(f"https://{host}:{port}/api/v1/dataflows/{dataflow_id}",
                    json=meta, headers=auth_headers)
