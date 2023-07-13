from flask_restful import Api, reqparse


from kpi_pipeline.resources.errors import errors
from kpi_pipeline.resources.kpi_pipeline import KpiPipeline
from kpi_pipeline.resources.liveness import Liveness
kpi_oracle_pipeline_parser = reqparse.RequestParser(bundle_errors=True)

kpi_pipeline_api = Api(prefix="/api/v1", errors=errors)
kpi_pipeline_api.add_resource(KpiPipeline, "/")
kpi_pipeline_api.add_resource(Liveness, '/liveness')
