from flask import current_app as kpi_pipeline_app
from flask_restful import Resource
from kpi_pipeline.services.kpi_rest_api import KpiRestApi
from kpi_pipeline.resources import kpi_oracle_pipeline_parser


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
