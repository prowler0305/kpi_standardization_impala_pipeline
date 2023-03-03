import importlib
import json
from datetime import datetime, timedelta
from dateutil.relativedelta import relativedelta
import requests
import sqlalchemy
from flask import current_app as adp_pipeline_app
from flask_restful import Resource
from requests.exceptions import ConnectionError
from sqlalchemy.exc import IntegrityError, OperationalError, DatabaseError, DBAPIError
import secrets
import string
import os

from adp_pipeline import db, adp_config_dict
from adp_pipeline.common import Common
from adp_pipeline.core.definition import Definition
from adp_pipeline.core.validation import Validation
from adp_pipeline.exceptions import InvalidJsonFormat
from adp_pipeline.services.adp_rest_api import AdpRestApi
from adp_pipeline.services.database_helpers import DatabaseHelper
from adp_pipeline.resources import adp_oracle_pipeline_parser
from adp_pipeline.resources.errors import InternalServerError
from adp_pipeline.services.email import EmailServices
from adp_pipeline.services.partition import Partition
from adp_pipeline.services.results import Results


class Liveness(Resource):
    def __init__(self):
        self.arg_parser = adp_oracle_pipeline_parser.copy()
        self.get_args = None
        self.definition_instance = None
        self.validation_instance = None
        self.adp_rest_api = AdpRestApi()


    def get(self):
        """
        :return:
        """
        self.get_args = self.arg_parser.parse_args()
        adp_pipeline_app.logger.info(f"Service is Alive")
