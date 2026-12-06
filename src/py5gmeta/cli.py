"""Interactive command-line flow for exploring/consuming 5GMETA data.

This module is intentionally the only place that uses ``input()``/``print()``
for user interaction; the rest of the library is headless. It is used by
``FiveGMetaPlatform.run()`` and the examples.
"""
import json
import logging
import re

from py5gmeta.common import api
from py5gmeta.exceptions import ApiError

logger = logging.getLogger(__name__)


def insert_topic(message):
    """Prompt the user for a topic name."""
    return input(message)


def produce_or_consume():
    print("\nDo you want to consume data or produce an event?")
    print("For consuming data enter 'c' or 'C', for producing an event enter 'e' or 'E'")
    while True:
        choice = input("Enter your choice: ")
        if choice in ("c", "C", "e", "E"):
            return choice


def insert_tiles(available_tiles):
    print("\nYou have data available in the following tiles:")
    print(available_tiles)
    print("\nPlease enter the tiles where you want to consume data\nWhen done enter 'q' or 'Q'")
    tiles = []
    while True:
        tile = input("Tile: ")
        if tile in ("q", "Q"):
            break
        if any(x == tile or x.startswith(tile) for x in available_tiles):
            tiles.append(tile)
        else:
            print(f"There is no data available in tile {tile}")
    return tiles


def insert_datatypes(available_datatypes, tile):
    datatypes = []
    print(f"\nPlease enter the datatype you want to consume in tile {tile}\nWhen done enter 'q' or 'Q'")
    while True:
        datatype = input("Datatype: ")
        if datatype in ("q", "Q"):
            break
        if datatype in available_datatypes:
            datatypes.append(datatype)
        else:
            print(f"There is no {datatype} datatype available in tile {tile}")
    print(f"\nSelected datatype(s): {datatypes}\n")
    return datatypes


def get_tiles_by_choice(choice, available_tiles):
    if choice in ("c", "C"):
        return insert_tiles(available_tiles)
    tiles = []
    if choice in ("e", "E"):
        print("\nPlease enter the tiles where you want to produce events\nWhen done enter 'q' or 'Q'")
        while True:
            tile = input("Tile: ")
            if tile in ("q", "Q"):
                break
            tiles.append(tile)
    return tiles


def _split_list(text):
    return list(filter(None, re.split(r'\[|\]|"|,|\n|\s', text)))


def get_topics(url, auth_header, x_user_id, username, choice, disable_instance_api, tiles):
    topics = []
    source_ids = {}
    instance_ids = {}

    for tile in tiles:
        if choice in ("c", "C"):
            available_datatypes = _split_list(api.get_datatype_from_tile(url, auth_header, tile))
            print(f"You have the following datatypes in tile {tile}: {available_datatypes}")
            if not available_datatypes:
                print(f"\nSorry, there are no datatypes available in tile {tile}\n")
                continue
            datatypes = insert_datatypes(available_datatypes, tile)
            mec_id = str(api.get_mec_id(url, auth_header, tile))

            for datatype in datatypes:
                if not disable_instance_api:
                    instance_ids[mec_id] = []
                    available_types = [d["type_name"] for d in json.loads(api.get_types(url, auth_header, mec_id))]
                    print(f"You have the following instance types in tile {tile}: {available_types}")
                    instance_type = ""
                    while instance_type not in available_types:
                        instance_type = input(f"Please enter the instance type for '{datatype}' pipeline in tile {tile}: ")
                    data = json.dumps({"username": username, "datatype": datatype,
                                       "instance_type": instance_type, "X_Userinfo": x_user_id})
                    instance = api.request_instance(url, auth_header, mec_id, data)
                    if not isinstance(instance, dict) or "instance_id" not in instance:
                        raise ApiError("Please try again with an instance type with lower requirements")
                    instance_ids[mec_id].append(instance["instance_id"])
                else:
                    instance_type = "small"

                ids = api.get_ids(url, auth_header, tile, datatype, "", instance_type, filters="")
                available_subdatatypes = set()
                for df_id in ids:
                    id_props = api.get_id_properties(url, auth_header, str(df_id))
                    available_subdatatypes.add(id_props["dataTypeInfo"]["dataSubType"])
                print(f"You have the following subdatatypes in tile {tile}: {sorted(available_subdatatypes)}")
                subdatatype = input(f"\nPlease enter the subdatatype of {datatype} you want to consume [q/Q to skip]: ")
                filters = "" if subdatatype in ("q", "Q") else "&dataSubType=" + subdatatype

                topic = api.request_topic(url, auth_header, tile, datatype, subdatatype, instance_type, filters)
                topics.append(topic)

                if datatype == "video":
                    source_ids[tile] = api.get_ids(url, auth_header, tile, datatype, subdatatype, instance_type, filters)

        if choice in ("e", "E"):
            topic = api.request_topic(url, auth_header, tile, "event", "", "noinstance", "")
            topics.append(topic)

    return topics, source_ids, instance_ids


def print_topics_information(url, auth_header, x_user_id, choice, api_endpoint, disable_instance_api,
                             username, password, identity_url, realm_name, client_id, client_secret,
                             platform_url, bootstrap_port, registry_port):
    """Interactive consume/produce flow; cleans up instances/topics on exit."""
    available_tiles = _split_list(api.get_tiles(url, auth_header))
    tiles = get_tiles_by_choice(choice, available_tiles)
    print(f"\nSelected tile(s): {tiles}\n")
    topics, source_ids, instance_ids = get_topics(api_endpoint, auth_header, x_user_id, username,
                                                  choice, disable_instance_api, tiles)
    if not topics:
        print("You did not request any data. Thank you for using 5GMETA Platform. Bye!")
        return

    print(f"Connect to the following kafka topics: {topics}")
    print(f"Kafka broker address: {platform_url}")
    print(f"Kafka bootstrap port: {bootstrap_port}")
    print(f"Kafka schema registry port: {registry_port}")
    if source_ids:
        print(f"Source IDs for selecting the individual video flows: {source_ids}")

    while True:
        quit_choice = input("\nTo stop using the platform please enter 'q' or 'Q': ")
        if quit_choice in ("q", "Q"):
            print("\nExiting...")
            if choice in ("c", "C") and not disable_instance_api:
                for mec_id, ids in instance_ids.items():
                    for instance_id in ids:
                        api.delete_instance(api_endpoint, auth_header, mec_id, instance_id)
            for topic in topics:
                api.delete_topic(api_endpoint, auth_header, topic)
            print("\nThank you for using 5GMETA Platform. Bye!")
            return
