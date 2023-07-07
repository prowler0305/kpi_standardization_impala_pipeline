import importlib
import json
from datetime import datetime, timedelta
from dateutil.relativedelta import relativedelta
import requests
import sqlalchemy
from flask import current_app as kpi_pipeline_app
from flask_restful import Resource
from requests.exceptions import ConnectionError
from sqlalchemy.exc import IntegrityError, OperationalError, DatabaseError, DBAPIError
import secrets
import string
import os

from kpi_pipeline import db, kpi_config_dict
from kpi_pipeline.common import Common
from kpi_pipeline.core.definition import Definition
from kpi_pipeline.core.validation import Validation
from kpi_pipeline.exceptions import InvalidJsonFormat
from kpi_pipeline.services.kpi_rest_api import KpiRestApi
from kpi_pipeline.services.database_helpers import DatabaseHelper
from kpi_pipeline.resources import kpi_oracle_pipeline_parser
from kpi_pipeline.resources.errors import InternalServerError
from kpi_pipeline.services.email import EmailServices
from kpi_pipeline.services.partition import Partition
from kpi_pipeline.services.results import Results


class Liveness(Resource):
    def __init__(self):
        self.arg_parser = kpi_oracle_pipeline_parser.copy()
        self.get_args = None
        self.definition_instance = None
        self.validation_instance = None
        self.kpi_rest_api = KpiRestApi()


    def get(self):
        """
        :return:
        """
        self.get_args = self.arg_parser.parse_args()
        kpi_pipeline_app.logger.info(f"Service is Alive")
