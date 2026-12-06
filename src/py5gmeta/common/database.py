"""Dataflow metadata models and local database helpers.

The model classes serialize to the platform's camelCase JSON via :func:`to_json`.
``DatabaseConnect`` uses SQLAlchemy 2.x style and the shared HTTP session.
"""
import json
import logging

import sqlalchemy as db
from sqlalchemy import URL
from sqlalchemy.exc import SQLAlchemyError

from py5gmeta.common import api, http

logger = logging.getLogger(__name__)


def to_json(model):
    return json.dumps(model, default=lambda o: json_name(o.__dict__))


def json_name(model: dict):
    """Convert snake_case attribute names to the platform's camelCase keys."""
    dikt = {}
    for k, v in model.items():
        words = k.split("_")
        word = ""
        if len(words) > 1:
            word = words.pop(0)
        for x in words:
            word = word + x.capitalize()
        dikt[word] = v
    return dikt


class Sensor:
    def __init__(self, internal_sensor_id, senor_name, sensor_type):
        self.internal_sensor_id = internal_sensor_id
        self.sensor_name = senor_name
        self.sensor_type = sensor_type


class SourceLocationInfo:
    def __init__(self, location_quad_key: int, country: str, latitude: float, longitude: float):
        self.location_quad_key = location_quad_key
        self.location_country = country
        self.location_latitude = latitude
        self.location_longitude = longitude


class DataSourceInfo:
    def __init__(self, source_time_zone: int, source_stratum_level: int, source_id: int,
                 source_type: str, source_location_info: SourceLocationInfo):
        self.source_time_zone = source_time_zone
        self.source_stratum_level = source_stratum_level
        self.source_id = source_id
        self.source_type = source_type
        self.source_location_info = source_location_info


class DataTypeInfo:
    def __init__(self, data_type: str, data_sub_type: str):
        self.data_type = data_type
        self.data_sub_type = data_sub_type


class LicenseInfo:
    def __init__(self, license_geo_limit: str, license_type: str):
        self.license_geo_limit = license_geo_limit
        self.license_type = license_type


class DataInfo:
    def __init__(self, dataformat: str, data_sample_rate: float, direction: str, extraAttributes: dict):
        self.data_format = dataformat
        self.data_sample_rate = data_sample_rate
        self.data_flow_direction = direction


class DataflowMetaData:
    def __init__(self, data_type_info: DataTypeInfo, data_info: DataInfo,
                 license_info: LicenseInfo, data_source_info: DataSourceInfo):
        self.data_type_info = data_type_info
        self.data_info = data_info
        self.license_info = license_info
        self.data_source_info = data_source_info


class DataFlow:
    def __init__(self, dataflow_id: int, data_type_info: DataTypeInfo, data_info: DataInfo,
                 license_info: LicenseInfo):
        self.dataflow_id = dataflow_id
        self.data_type_info = data_type_info
        self.data_info = data_info
        self.license_info = license_info


class DatabaseConnect:
    def __init__(self, username, password, db_host, db_port, db_name):
        self.engine = db.create_engine(URL.create("mysql+pymysql", username=username,
                                                  password=password, host=db_host,
                                                  port=db_port, database=db_name))
        self.connection = self.engine.connect()
        self.metadata = db.MetaData()
        self.dataflows = db.Table("dataflows", self.metadata, autoload_with=self.engine)
        self.produced = db.Table("producedDataflows", self.metadata, autoload_with=self.engine)
        self.owner = db.Table("sensorOwners", self.metadata, autoload_with=self.engine)
        self.sensor = db.Table("sensorIdentity", self.metadata, autoload_with=self.engine)
        self.internal_sensor = db.Table("internalSensorIdentity", self.metadata, autoload_with=self.engine)
        self.producedDataflows = db.Table("producedDataflows", self.metadata, autoload_with=self.engine)
        self.dataflows_true = db.Table("dataflows_true", self.metadata, autoload_with=self.engine)

    def insert_dataflow_localdb(self, dataflow, owner, owner_name, owner_id):
        query = db.insert(self.dataflows).values(json.loads(to_json(dataflow)))
        self.connection.execute(query)
        query = db.insert(owner).values({"ownerId": owner_id, "ownerName": owner_name})
        try:
            self.connection.execute(query)
            self.connection.commit()
        except SQLAlchemyError as e:
            logger.error("insert owner failed: %s", e)

    def insert_internal_sensor_local_db(self, sensor: Sensor):
        query = db.insert(self.internal_sensor).values(json.loads(to_json(sensor)))
        try:
            self.connection.execute(query)
            self.connection.commit()
        except SQLAlchemyError as e:
            logger.error("insert internal sensor failed: %s", e)

    def insert_dataflow_produced_dataflows_local_db(self, produced, producer_id, dataflow_id):
        query = db.insert(produced).values({
            "producerDataflow": str(dataflow_id),
            "producerId": producer_id,
            "internalProducerId": 1,
        })
        self.connection.execute(query)
        self.connection.commit()

    def keepAliveDataflow(self, url, auth_headers, tile):
        registration_host, registration_port = api.discover_sb_service(url, tile, "registration-api", auth_headers)
        query = db.select(self.dataflows)
        results = self.connection.execute(query).fetchall()

        try:
            for result in results:
                row = result._mapping
                logger.debug("Sending put for: %s", row["dataflowId"])
                payload = {
                    "dataTypeInfo": {"dataType": row["dataType"], "dataSubType": row["dataSubType"]},
                    "dataInfo": {
                        "dataFormat": row["dataFormat"],
                        "dataSampleRate": float(row["dataSampleRate"]),
                        "dataflowDirection": row["dataflowDirection"],
                        "extraAttributes": json.dumps(row["extraAttributes"]["dataflow"]) if row["extraAttributes"] else None,
                    },
                    "licenseInfo": {"licenseGeolimit": row["licenseGeolimit"], "licenseType": row["licenseType"]},
                    "dataSourceInfo": {
                        "timeZone": int(row["timeZone"]) if row["timeZone"] else None,
                        "timeStratumLevel": int(row["timeStratumLevel"]) if row["timeStratumLevel"] else None,
                        "sourceId": int(row["sourceId"]),
                        "sourceType": row["sourceType"],
                        "sourceLocationInfo": {
                            "locationQuadkey": row["locationQuadkey"],
                            "locationCountry": row["locationCountry"],
                        },
                    },
                }
                r = http.put(f"https://{registration_host}:{registration_port}/api/v1/dataflows/{row['dataflowId']}",
                             json=payload, headers=auth_headers)
                if r.status_code == 404:
                    self.connection.execute(
                        db.delete(self.producedDataflows).where(
                            self.producedDataflows.columns.producerDataflow == row["dataflowId"]))
                    self.connection.execute(
                        db.delete(self.dataflows_true).where(
                            self.dataflows_true.columns.dataflowId == row["dataflowId"]))
            self.connection.commit()
        finally:
            self.connection.close()

    def insert_sensor_local_db(self, owner_id, sensor):
        query = db.insert(sensor).values(json.loads(to_json(sensor)))
        try:
            self.connection.execute(query)
            self.connection.commit()
        except SQLAlchemyError as e:
            logger.error("insert sensor failed: %s", e)
