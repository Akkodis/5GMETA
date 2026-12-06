"""Dataflow metadata and message construction helpers."""
import base64
import json
import logging
import random
import string

import proton

from py5gmeta.common import geotile
from py5gmeta.common.database import (
    DataflowMetaData,
    DataInfo,
    DataSourceInfo,
    DataTypeInfo,
    LicenseInfo,
    SourceLocationInfo,
)

logger = logging.getLogger(__name__)


def _body_size(body):
    """Byte size of a message payload (not Python object overhead)."""
    if isinstance(body, (bytes, bytearray)):
        return len(body)
    if isinstance(body, str):
        return len(body.encode("utf-8"))
    return len(json.dumps(body).encode("utf-8"))


def generate_metadata(data_type: str, sub_type: str, data_sample_rate: float, dataformat: str,
                      direction: str, country: str, geo_limit: str, latitude: float, longitude: float,
                      source_time_zone: int, source_stratum_level: int, source_id: int, source_type: str):
    tile = geotile.get_tile_by_position(latitude, longitude)
    # Only reverse-geocode when the caller did not supply a country.
    if not country:
        country = geotile.get_country_from(latitude, longitude)
    data_type_info = DataTypeInfo(data_type, sub_type)
    data_info = DataInfo(dataformat, data_sample_rate, direction, None)
    license_info = LicenseInfo(country, geo_limit)
    source_location_info = SourceLocationInfo(tile, country, latitude, longitude)
    data_source_info = DataSourceInfo(source_time_zone, source_stratum_level, source_id,
                                      source_type, source_location_info)
    return DataflowMetaData(data_type_info, data_info, license_info, data_source_info)


def generate_random_group_id(length=8):
    return "".join(random.choices(string.ascii_letters + string.digits, k=length))


def messages_generator(msg_type: str, num: int, msg_body, flow_id, **kargs):
    if msg_type == "cits":
        return cits_messages_generator(num, kargs["tile"], msg_body, flow_id)
    if msg_type == "image":
        return image_messages_generator(kargs["image"], num, kargs["tile"], msg_body)
    return []


def cits_messages_generator(num, tile, msg_body, data_flow_id, data_format="json"):
    messages = []
    size = str(_body_size(msg_body))
    for i in range(num):
        props = {
            "dataType": "cits",
            "dataSubType": "cam",
            "dataFlowId": data_flow_id,
            "dataFormat": data_format,
            "sourceId": 1,
            "locationQuadkey": tile + str(i % 4),
            "body_size": size,
        }
        messages.append(proton.Message(body=msg_body, properties=props))
    logger.debug("Prepared %d cits messages", num)
    return messages


def image_messages_generator(image, num, tile, msg_body):
    if not msg_body:
        with open(image, "rb") as f:
            msg_body = base64.b64encode(f.read())
    size = str(_body_size(msg_body))
    messages = []
    for i in range(num):
        props = {
            "dataType": "image",
            "dataSubType": "jpg",
            "sourceId": "v" + str(i),
            "locationQuadkey": tile + str(i % 4),
            "body_size": size,
        }
        messages.append(proton.Message(body=msg_body, properties=props))
    logger.debug("Prepared %d image messages", num)
    return messages


class EventMessage:
    """A message record used for platform events."""

    def __init__(self, correlation_id="", redelivered=False, reply_to="", destination="",
                 message_id="", mode=4, otype="", priority=1, payload="", properties=None):
        self.correlation_id = correlation_id
        self.redelivered = redelivered
        self.reply_to = reply_to
        self.destination = destination
        self.message_id = message_id
        self.mode = mode
        self.type = otype
        self.priority = priority
        self.payload = payload
        self.properties = properties
