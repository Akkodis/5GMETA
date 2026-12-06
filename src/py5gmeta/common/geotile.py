"""Geographic tile helpers.

Reverse-geocoding (Nominatim) is cached to avoid repeated, rate-limited network
calls. The public-IP-based tile lookup is opt-in and uses timeouts.
"""
import functools
import json
import logging

from geopy.geocoders import Nominatim
from pygeotile.tile import Tile

from py5gmeta.common import http

logger = logging.getLogger(__name__)

geolocator = Nominatim(user_agent="py5gmeta")


def get_tile_by_position(latitude, longitude, zoom=18):
    tile = Tile.for_latitude_longitude(latitude=latitude, longitude=longitude, zoom=zoom)
    return str(tile.quad_tree)


def gen_moving_gps(latitude, longitude):
    """Pseudo movement to get different MEC coverage."""
    import random
    lat = latitude + random.uniform(0.001, -0.02)
    long = longitude + random.uniform(0.01, -0.01)
    return lat, long


def get_tile_by_url(url="https://api.ipify.org", zoom=16):
    """Derive a tile from this host's public IP (opt-in; reveals your IP)."""
    ip = http.get(url).text
    ip_info = json.loads(http.get("https://ipinfo.io/" + ip).text)
    loc = ip_info.get("loc")
    if not loc:
        raise ValueError("Could not determine location from public IP")
    latitude, longitude = (float(i) for i in loc.split(","))
    return str(Tile.for_latitude_longitude(latitude, longitude, zoom).quad_tree)


def get_location(latitude, longitude):
    return geolocator.reverse([latitude, longitude], language="en")


def get_address(latitude, longitude):
    location = get_location(latitude, longitude)
    if location is None:
        return {}
    return location.raw.get("address", {})


@functools.lru_cache(maxsize=1024)
def get_country_from(latitude, longitude):
    """Country for a coordinate (cached; Nominatim is rate-limited)."""
    return get_address(latitude, longitude).get("country", "")
