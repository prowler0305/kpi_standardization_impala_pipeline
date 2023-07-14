from collections import namedtuple
from typing import Union, NoReturn
from datetime import datetime

from kpi_pipeline.services.kpi_rest_api import KpiRestApi

class KpiMeasurements(object):
	""" 
	Instance class that provides interface to add measurements on behalf of a 
	given definition execution in the microservice
	""" 
	def __init__(self, kpi_measurement_dict: dict):
		self._measurement_dict = kpi_measurement_dict
		self.KPIRESTAPI=KpiRestApi()
		
	def add(self, measurement_name: str, measurement_value: Union[int,float],measurement_type: str) -> namedtuple:
		self._measurement_dict['measurement_name'] = measurement_name
		self._measurement_dict['measurement_value'] = float(measurement_value)
		self._measurement_dict['measurement_type'] = measurement_type
		self._measurement_dict['measurement_time'] = datetime.utcnow()
		return self.KPIRESTAPI.add_measurement(self._measurement_dict)

	def getlast(self) -> Union[dict, None]:
		return self._measurement_dict
