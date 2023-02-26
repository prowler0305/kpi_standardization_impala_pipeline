from collections import namedtuple
from typing import Union, NoReturn
from datetime import datetime

from adp_pipeline.common import Common

Class KpiMeasurements(object):
	""" 
	Instance class that provides interface to add measurements on behalf of a 
	given definition execution in the microservice
	""" 
	def __init__(self, kpi_measurement_dict:dict): 
		self._measurement_dict = kpi_measurement_dict
		
	def add(self, measurement_name: str, measurement_value: Union[int,float],measurement_type: str) -> namedtuple:
		self._measurement_dict['measurement_name'] = measurement_name
		self._measurement_dict['measurement_value'] = float(measurement_value)
		self._measurement_dict['measurement_type'] = measurement_type
		self._measurement_dict['measurement_time'] = datetime.utcnow()
		return Common.add_measurement(self._measurement_dict)
