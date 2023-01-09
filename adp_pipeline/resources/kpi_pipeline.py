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


class KpiPipeline(Resource):
    def __init__(self):
        self.arg_parser = adp_oracle_pipeline_parser.copy()
        self.get_args = None
        self.definition_instance = None
        self.validation_instance = None
        # self.time_agg_update_template = dict(time_agg=None, time_agg_details_to_update=None)
        # self.url_template = None
        # self.build_sql_obj = None
        self.adp_rest_api = AdpRestApi()

        # self.time_agg_advance_defaults={"1M": 1/24/60, "5M": 5/24/60, "QH": 15/24/60, "HR": 1/24, "DY": 1, "WK": 7, "IW": 7, "MO": 31,
        #                             "YR": 366}
        # self.days_to_pull = None
        # self.time_agg = None

    def get(self):
        """

        :return:
        """
        self.arg_parser.add_argument("kpi_id", type=int, required=True, location="args")
        self.arg_parser.add_argument("time_agg", type=str, required=True, location="args")
        self.get_args = self.arg_parser.parse_args()
        kpi_resp_tuple = self.adp_rest_api.get_kpi(self.get_args.get("kpi_id"))
        # INFO: If for any reason we can't get the KPI Definition data for the kpi_id return back a 500. Any information
        #  as to why will have been logged by the get_kpi() method.
        if not kpi_resp_tuple.return_code:
            raise InternalServerError
        kpi_id = self.get_args.get("kpi_id")
        time_agg = self.get_args.get("time_agg").upper()            
        key_length = int(os.getenv("INSTANCE_KEY_LENGTH","12"))
        instance_key = ''.join(secrets.choice(string.ascii_uppercase + string.digits + string.ascii_lowercase)
              for i in range(key_length))
        self.definition_instance = Definition(kpi_id, kpi_resp_tuple.kpi_resp_dict, time_agg, instance_key)
        if not self.definition_instance.build_connection_string():
            return InternalServerError
        adp_pipeline_app.logger.info(f"{self.definition_instance.log_entry_key} Processing started")

        if self.definition_instance.build_sql_statement():  # INFO: If sql statement built successfully
            if self.definition_instance.create_partition():
                if self.definition_instance.retrieve_kpi_source_data():  # INFO: query execution completed successfully
                    # last_run_datetime_max = None
                    if self.definition_instance.get_kpi_group_lower_limits():
                        # INFO: Insert call to process_results() method possibly here.
                        if not self.definition_instance.process_results():
                            # INFO: All results returned were discarded evaluate for "stuck"
                            self.definition_instance.evaluate_stuck()
                        
            else:
                raise InternalServerError
        else:
            raise InternalServerError
        adp_pipeline_app.logger.info(f"{self.definition_instance.log_entry_key} Processing Completed")
