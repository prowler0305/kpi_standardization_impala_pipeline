from flask_restful import Api, reqparse

adp_oracle_pipeline_parser = reqparse.RequestParser(bundle_errors=True)
from adp_pipeline.resources.errors import errors
from adp_pipeline.resources.kpi_pipeline import KpiPipeline
from adp_pipeline.resources.liveness import Liveness

adp_pipeline_api = Api(prefix="/api/v1", errors=errors)
adp_pipeline_api.add_resource(KpiPipeline, "/")
adp_pipeline_api.add_resource(Liveness,'/liveness')
