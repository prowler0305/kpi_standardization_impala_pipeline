import json
from collections import namedtuple
from datetime import datetime, timedelta
from distutils.util import strtobool
from typing import Union
import traceback

from flask import current_app as kpi_pipeline_app
from sqlalchemy.exc import IntegrityError

from kpi_pipeline import DynamicConfig
from kpi_pipeline.common import Common
from kpi_pipeline.core.database import Database
from kpi_pipeline.core.validation import Validation
from kpi_pipeline.exceptions import InvalidJsonFormat, RetrieveSourceDataError, WriteAttributeError
from kpi_pipeline.resources.errors import InternalServerError
from kpi_pipeline.services.kpi_rest_api import KpiRestApi
from kpi_pipeline.services.database_helpers import DatabaseHelper
from kpi_pipeline.services.results import Results
from kpi_pipeline.services.kpi_measurements import KpiMeasurements
from uscc_measurement_capture.factory.measurement import services
import copy


class Definition(object):
    """
    Encapsulates methods and data related to the KPI ID definition that is being processed.
    """

    def __init__(self, kpi_id: str, kpi_definition_resp_dict: dict, time_agg: str, instance_id: str):

        self._kpi_definition_resp_dict: dict = kpi_definition_resp_dict
        self.time_agg_update_template: dict = dict(time_agg=None, time_agg_details_to_update=None)
        self.time_agg_advance_defaults = {"1M": 1 / 24 / 60, "5M": 5 / 24 / 60, "QH": 15 / 24 / 60, "HR": 1 / 24,
                                          "DY": 1, "WK": 7, "IW": 7, "MO": 31, "YR": 366}
        self._kpi_id = kpi_id
        self._time_agg = time_agg
        self._kpi_def = None
        self._instance_id = instance_id
        tmp_log_key = f"kpi_id={kpi_id} time_agg={time_agg} instance_id={instance_id} "
        self._list_o_cc_addrs = None
        self._methodology_type_dict = None
        self._connection_def = None
        self._connection_def_parameters_dict = None
        self._connection_type = None
        self._days_to_pull = None
        self._pull_window_end = None
        self._enable_sql_logging = False
        self._send_auto_advance_email = False
        self._kpi_params_dict = None
        self._kpi_time_agg_dict = None
        self.__results_instance = None
        self._max_kpi_group_date_rows_list = None
        self.__validation_instance = Validation(self, tmp_log_key)
        self._is_impala = None
        self._kpi_rest_api = KpiRestApi()
        self._connection_id = None
        self._parse_kpi_def_resp()
        self.kpi_measurements_enabled = DynamicConfig.config_map_tuple.config_map_dict.get("KPI_MEASUREMENT_DETAIL")
        self._measurement_dict: dict = dict(kpi_id=self._kpi_id, time_aggregation=self.time_agg,
                                            instance_id=self._instance_id, last_run_utc=self.last_run_datetime)
        self._kpi_measurements = KpiMeasurements(copy.deepcopy(self._measurement_dict))
        self.measurement_config = dict(
            persistence_rest_api=kpi_pipeline_app.config.get("KPI_REST_API_BASE_URL"),
        )
        self._kpi_measurements_svc = services.get("KPI", config=self.measurement_config)
        self.__database_instance = Database(tmp_log_key, kpi_measurement=self._kpi_measurements)
        self._max_kpi_group_date_after_update_dict: Union[None, dict] = None

    @property
    def max_kpi_group_date_after_update_dict(self) -> Union[None, dict]:
        return self._max_kpi_group_date_after_update_dict

    @max_kpi_group_date_after_update_dict.setter
    def max_kpi_group_date_after_update_dict(self, value: Union[None, dict]):
        self._max_kpi_group_date_after_update_dict = value

    @property
    def conn_id(self) -> str:
        return f"{self.kpi_def.get('conn_id')}"

    @property
    def time_agg(self) -> Union[None, str]:
        return self._time_agg

    @property
    def kpi_id(self) -> Union[None, str]:
        return self._kpi_id

    @time_agg.setter
    def time_agg(self, value: str):
        self._time_agg = value
        self.time_agg_update_template['time_agg'] = value

    @property
    def instance_id(self) -> Union[None, str]:
        return self._instance_id

    @property
    def kpi_def(self) -> Union[None, dict]:
        return self._kpi_def

    @kpi_def.setter
    def kpi_def(self, value: dict):
        self._kpi_def = value

    @property
    def log_entry_key(self) -> Union[None, str]:
        return f"kpi_id={self.kpi_def.get('kpi_id')} time_agg={self.time_agg} instance_id={self.instance_id} "

    @property
    def list_o_cc_addrs(self) -> Union[None, list]:
        return self._list_o_cc_addrs

    @list_o_cc_addrs.setter
    def list_o_cc_addrs(self, value: str):
        """
        :param value: A string with a single value or "," delineated.
        :return: sets attribute
        """
        if isinstance(self._list_o_cc_addrs, list):
            self._list_o_cc_addrs.extend(value.split(","))
        else:
            self._list_o_cc_addrs = value.split(",")

    @property
    def methodology_type_dict(self) -> Union[None, dict]:
        return self._methodology_type_dict

    @methodology_type_dict.setter
    def methodology_type_dict(self, value: dict):
        self._methodology_type_dict = value

    @property
    def connection_def(self) -> Union[None, dict]:
        return self._connection_def

    @connection_def.setter
    def connection_def(self, value: dict):
        self._connection_def = value

    @property
    def connection_type(self) -> Union[None, dict]:
        return self._connection_type

    @connection_type.setter
    def connection_type(self, value: dict):
        self._connection_type = value

    @property
    def days_to_pull(self) -> Union[None, float]:
        return self._days_to_pull

    @days_to_pull.setter
    def days_to_pull(self, value: Union[int, str, float]):
        self._days_to_pull = float(value)

    @property
    def kpi_params_dict(self) -> Union[None, dict]:
        return self._kpi_params_dict

    @kpi_params_dict.setter
    def kpi_params_dict(self, value: dict):
        self._kpi_params_dict = value

    @property
    def kpi_time_agg_dict(self) -> Union[None, dict]:
        return self._kpi_time_agg_dict

    @kpi_time_agg_dict.setter
    def kpi_time_agg_dict(self, value: dict):
        self._kpi_time_agg_dict = value

    @property
    def connection_string(self) -> str:
        return self.__database_instance.connection_string

    @property
    def last_run_datetime(self) -> datetime:
        return datetime.strptime(self.kpi_time_agg_dict.get(self.time_agg).get("T_LAST_RUN_UTC"), "%Y-%m-%d %H:%M:%S")

    @property
    def pull_window_end(self) -> datetime:
        return self._pull_window_end

    @pull_window_end.setter
    def pull_window_end(self, value: datetime):
        self._pull_window_end = value

    @property
    def enable_sql_logging(self) -> bool:
        return self._enable_sql_logging

    @enable_sql_logging.setter
    def enable_sql_logging(self, value: bool):
        self._enable_sql_logging = value

    @property
    def send_auto_advance_email(self) -> bool:
        return self._send_auto_advance_email

    @send_auto_advance_email.setter
    def send_auto_advance_email(self, value: bool):
        self._send_auto_advance_email = value

    @property
    def validation_instance(self) -> Validation:
        return self.__validation_instance

    @property
    def last_measurement(self) -> Union[dict, None]:
        return self._kpi_measurements.getlast()

    @property
    def kpi_measurements_svc(self):
        return self._kpi_measurements_svc

    @validation_instance.setter
    def validation_instance(self, value):
        raise WriteAttributeError(
            "validation_instance is private and read-only. It can only be set by the cls::Definition")

    def _parse_kpi_def_resp(self):
        """
        Parse the KPI Definitions HTTP Response object into separate class attribute data
        structures
        :return: Nothing
        """
        self.kpi_def = self._kpi_definition_resp_dict.get("kpi_definitions")[0]
        if int(DynamicConfig.config_map_tuple.config_map_dict.get("kpi_logging_detail_level")) >= 3:
            kpi_pipeline_app.logger.info(f"{self.log_entry_key}  - parsing kpi definition data")
        self.list_o_cc_addrs = self.kpi_def.get("owner_email_addr")
        self.list_o_cc_addrs = self.kpi_def.get("supported_by_email_addr")
        self.methodology_type_dict = self.kpi_def.get("methodology_type_detail")
        self.connection_def = self.kpi_def.get("connection_def")
        self.connection_type = self.connection_def.get("connection_type")

        try:
            self.kpi_params_dict = Common.get_dict_from_json(self.kpi_def, attr_with_json="kpi_parameters_json")
            self.kpi_time_agg_dict = Common.get_dict_from_json(self.kpi_def, attr_with_json="kpi_time_agg_json")
            if not self.connection_def.get("connection_parameters_json") is None:
                self._connection_def_parameters_dict = Common.get_dict_from_json(self.connection_def,
                                                                                 attr_with_json="connection_parameters_json")
        except InvalidJsonFormat as ijf:
            kpi_pipeline_app.logger.error(
                f"{self.log_entry_key} Invalid JSON Format for {ijf.error_data}.")

            email_subject = f"Invalid JSON Format for {ijf.error_data} in KPI ID: {self.kpi_def.get('kpi_id')}"
            to_address = self.kpi_def.get("runerr_alert_email_addr").split(",")
            email_body = f"The contents of the `{ijf.error_data}` for KPI Definitions {self.kpi_def.get('kpi_id')}:\n\n{self.kpi_def.get(ijf.error_data)}"
            Common.create_email(email_subject, to_addrs=to_address, body_content=email_body,
                                cc_addrs=self.list_o_cc_addrs)

            raise InternalServerError
        self._is_impala = self.connection_type.get("driver") == 'impala'

        self.days_to_pull = self.kpi_time_agg_dict.get(self.time_agg).get('T_DAYSTOPULL')
        self.pull_window_end = self.last_run_datetime + timedelta(minutes=int(self.days_to_pull * 24 * 60))
        if 'T' in self.kpi_time_agg_dict.get(self.time_agg).get('ENABLE_SQL_LOGGING', 'False'):
            self.enable_sql_logging = True
        if 'T' in self.kpi_time_agg_dict.get(self.time_agg).get('SEND_AUTO_ADVANCE_EMAIL',
                                                                'False') or 'T' in self.kpi_params_dict.get(
            'SEND_AUTO_ADVANCE_EMAIL', 'False'):
            self._send_auto_advance_email = True

    def build_connection_string(self) -> bool:
        """
        Interface routine to build the database connection string used to retrieve the source KPI data for the KPI ID
        being processed.
        """
        if int(DynamicConfig.config_map_tuple.config_map_dict.get("kpi_logging_detail_level")) >= 3:
            kpi_pipeline_app.logger.info(f"{self.log_entry_key}  - building connection string called")

        if self.connection_type is None or self.connection_def is None:
            kpi_pipeline_app.logger.critical(
                f"{self.log_entry_key} Connection string cannot be built due to important information is missing"
                f" - connection_type: {self.connection_type} | connection_def: {self.connection_def}")
            return False
        else:
            if self.__database_instance.build_connect_string(connection_type_dict=self.connection_type,
                                                             connection_def_dict=self.connection_def):
                return True
            else:
                return False

    @property
    def sql_statement(self) -> Union[None, str]:
        return self.__database_instance.sql_obj

    def build_sql_statement(self) -> bool:
        """
        Interface routine to build the SQL statement using the KPI IDs methodology template.
        :return:
        """
        if int(DynamicConfig.config_map_tuple.config_map_dict.get("kpi_logging_detail_level")) >= 3:
            kpi_pipeline_app.logger.info(f"{self.log_entry_key}  - building sql statement called")

        build_sql_rc = self.__database_instance.build_sql_statement(
            self.methodology_type_dict.get("methodology_query_template"), self.kpi_def,
            json.loads(self.methodology_type_dict.get("methodology_json")), self.time_agg, self.kpi_params_dict,
            self.kpi_time_agg_dict)

        if not build_sql_rc:
            kpi_pipeline_app.logger.info(
                f"{self.log_entry_key} KPI Parameters: {self.__database_instance.sql_obj}  "
                f"not found in KPI Methodology SQL Template for Methodology ID: "
                f"{self.methodology_type_dict.get('methodology_id')}")
            email_subject = f"Missing KPI SQL Parameters for KPI Definition: {self.kpi_def.get('kpi_name')}"
            to_address = self.methodology_type_dict.get("owner_email_addr").split(",")
            self.list_o_cc_addrs.extend(self.methodology_type_dict.get("supported_by_email_addr").split(","))
            email_body = f"Following KPI SQL Parameters provided for KPI Definition ID: {self.kpi_def.get('kpi_id')} " \
                         f"were not found in the SQL Query Template:\n{self.sql_statement}\n"
            Common.create_email(email_subject, to_addrs=to_address, body_content=email_body,
                                cc_addrs=self.list_o_cc_addrs)
        if self.enable_sql_logging or strtobool(DynamicConfig.config_map_tuple.config_map_dict.get("sql_verbose", "False")):
            if int(DynamicConfig.config_map_tuple.config_map_dict.get("kpi_logging_detail_level")) >= 2:
                kpi_pipeline_app.logger.info(
                f"{self.log_entry_key}  Populated SQL Query Template: \n{self.sql_statement}")
        return build_sql_rc

    def create_partition(self) -> bool:
        """
        Create all the necessary partitions needed for this KPI ID processing and future partitions needed.
        :return:
        """
        if int(DynamicConfig.config_map_tuple.config_map_dict.get("kpi_logging_detail_level")) >= 3:
            kpi_pipeline_app.logger.info(f"{self.log_entry_key}  - create partition called")

        if not kpi_pipeline_app.config.get("BACKEND_DB_VENDOR").lower() == "oracle":
            if self.__database_instance.partition_instance is None:
                self.__database_instance.create_partition_instance(self.time_agg, starting_date_time=self.last_run_datetime,
                                                                   num_of_days=self.kpi_time_agg_dict.get(
                                                                       self.time_agg).get("T_DAYSTOPULL"))
            if self.__database_instance.partition_instance.create_partition():
                return True
            else:
                email_subj = f"Impala Data Pipeline was not able to create partition(s)"
                to_address = DynamicConfig.config_map_tuple.config_map_dict.get("kpi_platform_maintainers")
                email_body = f"A partition for KPI Def ID: {self.kpi_def.get('kpi_id')} | KPI Name: {self.kpi_def.get('kpi_name')}"
                Common.create_email(email_subj, to_addrs=to_address, body_content=email_body, cc_addrs=self.list_o_cc_addrs)
                return False
        else:
            # INFO: For now always return true if running with Oracle DB as the internal due to partition is taken care
            #  of outside of kpi definition processing.
            return True

    def retrieve_kpi_source_data(self) -> bool:
        """
        For the KPI ID retrieve the source data.
        :return:
        """
        if int(DynamicConfig.config_map_tuple.config_map_dict.get("kpi_logging_detail_level")) >= 3:
            kpi_pipeline_app.logger.info(
                f"{self.log_entry_key}   T_LAST_RUN_UTC={self.last_run_datetime} - retrieve kpi source data called")
        try:
            retrieve_start = datetime.utcnow()
            if self.connection_type.get("driver") == "impala":
                connect_type_params_dict = Common.get_dict_from_json(self.connection_type,
                                                                     attr_with_json="conn_type_parameters_json")
                retrieved_results = self.__database_instance.retrieve_data(self.conn_id,
                                                                           connection_type_params_dict=connect_type_params_dict,
                                                                           connection_def_dict=self._connection_def_parameters_dict)
            else:
                retrieved_results = self.__database_instance.retrieve_data(self.conn_id)
            if not retrieved_results.retrieve_success:
                exception_type_name = type(retrieved_results.results_obj).__name__
                kpi_pipeline_app.logger.error(
                    f"{self.log_entry_key}  Retrieve Failed due to Exception type: {type(retrieved_results.results_obj)} Exception type name: {type(retrieved_results.results_obj).__name__}")
                if exception_type_name not in kpi_pipeline_app.config.get("EMAIL_EXCEPTION_EXCLUSION_LIST"):
                    email_subj = f"Critical Error: Impala KPI Pipeline encountered Database Exception Retrieving data for {self.log_entry_key}"
                    to_address = DynamicConfig.config_map_tuple.config_map_dict.get("kpi_platform_maintainers")
                    body_content = f"Exception type: {type(retrieved_results.results_obj)} Exception type name: {type(retrieved_results.results_obj).__name__} occurred while retrieving source data for {self.log_entry_key}\n\n" \
                                   f"Exception content:  {retrieved_results.results_obj} \n" \
                                   f"\nPopulated SQL Query Template that generated this data:\n{self.sql_statement}\n"
                    if "retrying" not in (str(retrieved_results.results_obj)):
                        Common.create_email(email_subj, to_address, body_content)
                return False
            # self._kpi_measurements.add('Overall Retrieve Results Duration', retrieve_duration, 'Duration')
            # self._kpi_measurements.add('Overall Retrieve Record Count Returned', retrieved_results.num_rows, 'Record Count')
            self._kpi_measurements_svc.keep_measurement(
                attribute_key=f"overall_retrieve_results_{self._kpi_measurements.measurement_dict.get('instance_id')}",
                measurement_name="Overall Retrieve Results Duration",
                measurement_value=self._kpi_measurements_svc.time_duration(start_time=retrieve_start),
                measurement_type="Duration",
                measurement_time=datetime.utcnow(),
                **self._kpi_measurements.measurement_dict)
            self._kpi_measurements_svc.keep_measurement(
                attribute_key=f"overall_retrieve_records_{self._kpi_measurements.measurement_dict.get('instance_id')}",
                measurement_name="Overall Retrieve Record Count",
                measurement_value=retrieved_results.num_rows,
                measurement_type="Record Count",
                measurement_time=datetime.utcnow(),
                **self._kpi_measurements.measurement_dict)
            self._kpi_measurements_svc.persist_measurement(
                attribute_key=f"overall_retrieve_results_{self._kpi_measurements.measurement_dict.get('instance_id')}",
                cleanup="True")
            self._kpi_measurements_svc.persist_measurement(
                attribute_key=f"overall_retrieve_records_{self._kpi_measurements.measurement_dict.get('instance_id')}",
                cleanup="True")
            if retrieved_results.num_rows > 0:
                if int(DynamicConfig.config_map_tuple.config_map_dict.get("kpi_logging_detail_level")) >= 3:
                    kpi_pipeline_app.logger.info(f"{self.log_entry_key}  - {retrieved_results.num_rows} records retrieved")
                self.__results_instance = Results(results_tuple=retrieved_results, time_agg=self.time_agg,
                                                  log_entry_key=self.log_entry_key)
                return True
            else:
                if int(DynamicConfig.config_map_tuple.config_map_dict.get("kpi_logging_detail_level")) >= 3:
                    kpi_pipeline_app.logger.info(
                    f"{self.log_entry_key}  No records retrieved for this execution of this KPI using a last"
                    f" run date of: {self.last_run_datetime}.")
                if self.enable_sql_logging:
                    if int(DynamicConfig.config_map_tuple.config_map_dict.get("kpi_logging_detail_level")) >= 2:
                        kpi_pipeline_app.logger.info(
                        f"{self.log_entry_key} - Populated SQL Query Template that generated this condition:\n{self.sql_statement}")
                return False
        except RetrieveSourceDataError as excp:
            kpi_pipeline_app.logger.exception(
                f"{self.log_entry_key}  Exception type: {type(excp)} Exception type name: {type(excp).__name__} retrieving source data "
                f"encountered a database error."
            )
            email_subj = f"Critical Error: Impala KPI Pipeline encountered Unknown Database Exception Retrieving data for {self.log_entry_key}"
            to_address = DynamicConfig.config_map_tuple.config_map_dict.get("kpi_platform_maintainers")
            body_content = f"Exception type: {type(excp)} Exception type name: {type(excp).__name__} occurred while retrieving source data for KPI ID: {self.kpi_def.get('kpi_id')}\n\n" \
                           f"\nTraceback: {traceback.print_exc()}\r\n" \
                           f"\nPopulated SQL Query Template that generated this data:\n{self.sql_statement}\n"
            Common.create_email(email_subj, to_address, body_content)
            return False

    @property
    def max_kpi_group_date_rows_list(self) -> Union[list, None]:
        return self._max_kpi_group_date_rows_list

    @max_kpi_group_date_rows_list.setter
    def max_kpi_group_date_rows_list(self, value: list):
        raise WriteAttributeError("This property is read-only, as max_kpi_group_date_rows_list, is only set by the use "
                                  "of method get_kpi_group_lower_limit_query()")

    def get_kpi_group_lower_limits(self) -> bool:
        """
        Interface routine to retrieve the list of kpi group max dates.
        :return:
        """
        if int(DynamicConfig.config_map_tuple.config_map_dict.get("kpi_logging_detail_level")) >= 3:
            kpi_pipeline_app.logger.info(f"{self.log_entry_key}  - get kpi group lower limits called")
        max_kpi_group_date_query = self.__database_instance.kpi_group_lower_limit_query(self.time_agg,
                                                                                        self.kpi_def.get("kpi_id"),
                                                                                        self.kpi_time_agg_dict)
        if self.enable_sql_logging:
            if int(DynamicConfig.config_map_tuple.config_map_dict.get("kpi_logging_detail_level")) >= 2:
                kpi_pipeline_app.logger.info(
                f"{self.log_entry_key}  \n max_kpi_group_date_query: {str(max_kpi_group_date_query)}")
        getmaxgroupdate_start = datetime.utcnow()
        self._max_kpi_group_date_rows_list = DatabaseHelper.run_query(max_kpi_group_date_query, self.log_entry_key)

        self._kpi_measurements_svc.keep_measurement(
            attribute_key=f"max_prev_results_duration_{self._kpi_measurements.measurement_dict.get('instance_id')}",
            measurement_name="Max Previously written GroupDates Results Duration",
            measurement_value=self._kpi_measurements_svc.time_duration(start_time=getmaxgroupdate_start),
            measurement_type="Duration",
            measurement_time=datetime.utcnow(),
            **self._kpi_measurements.measurement_dict)

        self._kpi_measurements_svc.persist_measurement(
            attribute_key=f"max_prev_results_duration_{self._kpi_measurements.measurement_dict.get('instance_id')}",
            cleanup="True")

        if self.max_kpi_group_date_rows_list is None:
            kpi_pipeline_app.logger.critical(
                f"{self.log_entry_key} Problem retrieving max KPI group values from kpi_results table BEFORE table update.")
            email_subj = f"Critical Error: Impala KPI Pipeline encountered Internal Database Exception for kpi_id: {self.kpi_def.get('kpi_id')} Time Aggregation: {self.time_agg}"
            to_address = DynamicConfig.config_map_tuple.config_map_dict.get("kpi_platform_maintainers")
            body_content = f"Exception occurred during query to retrieve Max Dates by Kpi Group BEFORE inserting the KPI results for KPI ID: {self.kpi_def.get('kpi_id')}\n\n" \
                           f"Populated SQL Query Template that generated this data:\n{self.sql_statement}\n"
            Common.create_email(email_subj, to_address, body_content)
            raise InternalServerError
        else:
            return True

    def process_results(self) -> Union[bool, InternalServerError]:
        """
        :return:
        """
        if int(DynamicConfig.config_map_tuple.config_map_dict.get("kpi_logging_detail_level")) >= 3:
            kpi_pipeline_app.logger.info(f"{self.log_entry_key}  - process results called")
        safety_multiplier = 2
        start_prep_time = datetime.utcnow()
        self.max_kpi_group_date_after_update_dict = self.__results_instance.prep_results(self.max_kpi_group_date_rows_list)

        self._kpi_measurements_svc.keep_measurement(
            attribute_key=f"prep_results_duration_{self._kpi_measurements.measurement_dict.get('instance_id')}",
            measurement_name="Prep Results Duration",
            measurement_value=self._kpi_measurements_svc.time_duration(
                start_time=start_prep_time),
            measurement_type="Duration",
            measurement_time=datetime.utcnow(),
            **self._kpi_measurements.measurement_dict)

        self._kpi_measurements_svc.keep_measurement(
            attribute_key=f"prep_results_record_count_{self._kpi_measurements.measurement_dict.get('instance_id')}",
            measurement_name='Results Prep Record Count Returned',
            measurement_value=self._kpi_measurements_svc.count_rows(
                count_obj=self.__results_instance.original_results),
            measurement_type='Record Count',
            measurement_time=datetime.utcnow(),
            **self._kpi_measurements.measurement_dict)

        self._kpi_measurements_svc.persist_measurement(
            attribute_key=f"prep_results_duration_{self._kpi_measurements.measurement_dict.get('instance_id')}",
            cleanup="True")

        self._kpi_measurements_svc.persist_measurement(
            attribute_key=f"prep_results_record_count_{self._kpi_measurements.measurement_dict.get('instance_id')}",
            cleanup="True")
        # INFO: After prep_results, all remaining entries in results_instance.original_results should have dates more
        #  recent than the last_run_utc for this kpi_id
        if len(self.__results_instance.original_results) > 0:
            # INFO: if there are still records after prep attempt to write
            if int(DynamicConfig.config_map_tuple.config_map_dict.get("kpi_logging_detail_level")) >= 3:
                kpi_pipeline_app.logger.info(
                f"{self.log_entry_key}  - prep results returned {len(self.__results_instance.original_results)} records to insert")
            start_insert_time = datetime.utcnow()
            self.__results_instance.insert_kpi_results()
            if self.__results_instance.inserted_tuple.return_code:
                self._kpi_measurements_svc.keep_measurement(attribute_key=f"insert_results_duration_{self._kpi_measurements.measurement_dict.get('instance_id')}",
                                                            measurement_name="Insert Results Duration",
                                                            measurement_value=self._kpi_measurements_svc.time_duration(
                                                                start_time=start_insert_time),
                                                            measurement_type="Duration",
                                                            measurement_time=datetime.utcnow(),
                                                            **self._kpi_measurements.measurement_dict)
                self._kpi_measurements_svc.keep_measurement(attribute_key=f"insert_results_count_{self._kpi_measurements.measurement_dict.get('instance_id')}",
                                                            measurement_name="Insert Results Records Inserted",
                                                            measurement_value=self._kpi_measurements_svc.count_rows(
                                                                count_obj=self.__results_instance.original_results),
                                                            measurement_type="Record Count",
                                                            measurement_time=datetime.utcnow(),
                                                            **self._kpi_measurements.measurement_dict)
                self._kpi_measurements_svc.persist_measurement(
                    attribute_key=f"insert_results_duration_{self._kpi_measurements.measurement_dict.get('instance_id')}",
                    cleanup="True")
                self._kpi_measurements_svc.persist_measurement(
                    attribute_key=f"insert_results_count_{self._kpi_measurements.measurement_dict.get('instance_id')}",
                    cleanup="True")
                if len(self.max_kpi_group_date_after_update_dict) > 0:
                    # INFO: Everything with the results was good. Let's check thresholds in case we need to warn someone.
                    enable_override = self.kpi_time_agg_dict.get(self.time_agg).get("ENABLE_OVERRIDE", False)
                    last_run_datetime_after_update_min = min(self.max_kpi_group_date_after_update_dict.values())
                    # INFO: Only warn when enable_override is false or not configured
                    if not enable_override:
                        self.__validation_instance.last_run_threshold_check(
                            max_kpi_group_data=self.max_kpi_group_date_after_update_dict)

                    if last_run_datetime_after_update_min > self.last_run_datetime:
                        # INFO: Update KPI_DEFINITION kpi_time_agg_json with new T_LAST_RUN_UTC for the execution time_agg
                        # INFO:  Check if the last_run_utc+(days_to_pull * safety_multiplier) is less than current time then force the last_run_utc to move the whole amount of the days to pull window to get kpi's caught up faster
                        if self.pull_window_end + timedelta(
                                minutes=self.days_to_pull * 24 * 60 * safety_multiplier) < datetime.utcnow():
                            last_run_datetime_after_update_min = self.pull_window_end
                            if int(DynamicConfig.config_map_tuple.config_map_dict.get("kpi_logging_detail_level")) >= 3:
                                kpi_pipeline_app.logger.info(
                                f"{self.log_entry_key}  - Auto Aging used last_run_utc set to  {last_run_datetime_after_update_min}")
                        self.time_agg_update_template["time_agg"] = self.time_agg
                        self.time_agg_update_template["time_agg_details_to_update"] = dict(
                            T_LAST_RUN_UTC=last_run_datetime_after_update_min.strftime("%Y-%m-%d %H:%M:%S"),
                            LAST_RUN_COMPLETION_TIME=f"{datetime.utcnow()}",
                            FETCH_DURATION=f"{self.__results_instance.results_tuple.fetch_duration}",
                            FETCHED_ROWS=f"{self.__results_instance.rows_fetched}",
                            INSERT_DURATION=f"{self.__results_instance.inserted_tuple.insert_duration}",
                            INSERTED_ROWS=f"{len(self.__results_instance.original_results)}")

                        kpi_def_put_dict = dict(kpi_id=self.kpi_def.get("kpi_id"),
                                                kpi_time_agg_json=json.dumps(self.time_agg_update_template))
                        update_resp_tuple = self._kpi_rest_api.update_kpi(update_payload=kpi_def_put_dict)
                        if not update_resp_tuple.return_code:
                            raise InternalServerError
                        else:
                            return True
                    else:  # INFO The last_run_datetime_after_update_min was less than or equal to the previously set last_run_utc if this is the case, and the last timestamp that should have been pulled + the  days to pull * safety multiplier is less than now then force the last_run_utc to advance
                        kpi_pipeline_app.logger.warning(
                            f"{self.log_entry_key} The max date per kpi group list less than or equal to the current last_run_utc value, "
                            f"{len(self.__results_instance.original_results)} records were inserted in {self.__results_instance.inserted_tuple.insert_duration} time."
                        )

                        self.time_agg_update_template["time_agg"] = self.time_agg
                        # INFO:  Check if the last_run_utc+(days_to_pull * safety_multiplier) is less than current time then force the last_run_utc to move the whole amount of the days to pull window to get kpi's caught up faster
                        if self.pull_window_end + timedelta(
                                minutes=self.days_to_pull * 24 * 60 * safety_multiplier) < datetime.utcnow():
                            last_run_datetime_after_update_min = self.pull_window_end
                            if int(DynamicConfig.config_map_tuple.config_map_dict.get("kpi_logging_detail_level")) >= 3:
                                kpi_pipeline_app.logger.info(
                                f"{self.log_entry_key}  - Auto Aging used last_run_utc set to  {last_run_datetime_after_update_min}")
                            self.time_agg_update_template["time_agg_details_to_update"] = dict(
                                T_LAST_RUN_UTC=last_run_datetime_after_update_min.strftime("%Y-%m-%d %H:%M:%S"),
                                LAST_RUN_COMPLETION_TIME=f"{datetime.utcnow()}",
                                FETCH_DURATION=f"{self.__results_instance.results_tuple.fetch_duration}",
                                FETCHED_ROWS=f"{self.__results_instance.rows_fetched}",
                                INSERT_DURATION=f"{self.__results_instance.inserted_tuple.insert_duration}",
                                INSERTED_ROWS=f"{len(self.__results_instance.original_results)}")

                        else:
                            self.time_agg_update_template["time_agg_details_to_update"] = dict(
                                LAST_RUN_COMPLETION_TIME=f"{datetime.utcnow()}",
                                FETCH_DURATION=f"{self.__results_instance.results_tuple.fetch_duration}",
                                FETCHED_ROWS=f"{self.__results_instance.rows_fetched}",
                                INSERT_DURATION=f"{self.__results_instance.inserted_tuple.insert_duration}",
                                INSERTED_ROWS=f"{len(self.__results_instance.original_results)}")

                        kpi_def_put_dict = dict(kpi_id=self.kpi_def.get("kpi_id"),
                                                kpi_time_agg_json=json.dumps(self.time_agg_update_template))
                        update_resp_tuple = self._kpi_rest_api.update_kpi(update_payload=kpi_def_put_dict)
                        if not update_resp_tuple.return_code:
                            raise InternalServerError
                        else:
                            return True
                else:
                    kpi_pipeline_app.logger.warning(
                        f"{self.log_entry_key}  No new data could be curated for this kpi. | "
                        f"The starting last_run_datetime: {self.last_run_datetime}.")
                    if self.enable_sql_logging:
                        if int(DynamicConfig.config_map_tuple.config_map_dict.get("kpi_logging_detail_level")) >= 2:
                            kpi_pipeline_app.logger.info(
                            f"{self.log_entry_key} Populated SQL Query Template that generated this condition:\n{self.sql_statement}")
                    return False
            else:  # INFO: some problem occurred trying to handle inserting curated results
                self.handle_insertion_errors(inserted_results_nt=self.__results_instance.inserted_tuple)
        else:
            self._advance_old(safety_threshold_multiplier=2)
            return False

    def handle_insertion_errors(self, inserted_results_nt: namedtuple):
        """
        Interrogate information as to why inserting the curated data was not successful
        :param inserted_results_nt: namedtuple that contains the obj and attribute information about inserting the curated
        results into the internal database.
        :return:
        """
        if int(DynamicConfig.config_map_tuple.config_map_dict.get("kpi_logging_detail_level")) >= 3:
            kpi_pipeline_app.logger.info(f"{self.log_entry_key}  - handling insertion errors")

        if not inserted_results_nt.return_code:
            if isinstance(inserted_results_nt.except_obj, IntegrityError):
                kpi_pipeline_app.logger.exception(f"{self.log_entry_key} Integrity Error occurred inserting curated KPI "
                                                  f"Results data. KPI Name: {self.kpi_def.get('kpi_name')} | "
                                                  f"using Methodology Type | ID: {self.methodology_type_dict.get('methodology_id')}"
                                                  f" | Name: {self.methodology_type_dict.get('methodology_name')}")
                email_subj = f"Integrity Violation with KPI Methodology Type {self.methodology_type_dict.get('methodology_id')}:{self.methodology_type_dict.get('methodology_name')}"
                to_address = self.methodology_type_dict.get("owner_email_addr").split(",")
                self.list_o_cc_addrs.extend(
                    self.methodology_type_dict.get("supported_by_email_addr").split(","))
                email_body = f"Error code: {inserted_results_nt.except_obj.orig.code}\n" \
                             f"SQL Insert Statement Attempted: {inserted_results_nt.except_obj.statement}\n\n" \
                             f"Populated SQL Query Template that generated this email:\n{self.sql_statement}\n"
                Common.create_email(email_subj, to_addrs=to_address, body_content=email_body,
                                    cc_addrs=self.list_o_cc_addrs)
                raise InternalServerError
            else:
                error_msg = f"{self.log_entry_key}  Update data task failed with details below: \n" \
                            f"Raw Error: {inserted_results_nt.except_obj}\n" \
                            f"Attributes for exception: {dir(inserted_results_nt.except_obj)}\n" \
                            f"Exception.orig: {inserted_results_nt.except_obj.orig}\n" \
                            f"Attributes for exception.orig: {dir(inserted_results_nt.except_obj.orig)}\n" \
                            f"Error code: ORA-{inserted_results_nt.except_obj.orig.args[0].code}\n" \
                            f"SQL Insert Statement Attempted: {inserted_results_nt.except_obj.statement}\n\n"

                kpi_pipeline_app.logger.exception(error_msg)
                email_subj = f"Critical Error: Insert Error for kpi_id: {self.kpi_def.get('kpi_id')} Time Aggregation: {self.time_agg}"
                to_address = DynamicConfig.config_map_tuple.config_map_dict.get("kpi_platform_maintainers")
                body_content = f"Retrieving Max Dates by Kpi Group from the curated KPI results for " \
                               f"{error_msg}"
                Common.create_email(email_subj, to_address, body_content=body_content)

                raise InternalServerError
        else:
            kpi_pipeline_app.logger.critical(
                f"{self.log_entry_key}  No max KPI group dates from curated kpi_results for kpi_id={self.kpi_def.get('kpi_id')} ")
            email_subj = f"Critical Error: Impala KPI Pipeline encountered Empty set of Max KPI Group Dates for kpi_id: {self.kpi_def.get('kpi_id')} Time Aggregation: {self.time_agg}"
            to_address = DynamicConfig.config_map_tuple.config_map_dict.get("kpi_platform_maintainers")
            body_content = f"Retrieving Max Dates by Kpi Group from the curated KPI results for " \
                           f"KPI ID: {self.kpi_def.get('kpi_id')} came up empty.\n\n Traceback: {traceback.print_exc()}\n" \
                           f"Populated SQL Query Template that generated this email:\n{self.sql_statement}\n"
            Common.create_email(email_subj, to_address, body_content=body_content)
            raise InternalServerError

    @staticmethod
    def built_kpi_group_match(match_to: datetime, kpi_groups: dict) -> list:
        """
        For a set of KPI Group datetimes find and return those that match the given match_to parameter.
        :param match_to: the datetime object to match to find which kpi group name it belongs to
        :param kpi_groups: a dictionary of kpi group names: datetimes
        :return: a list of kpi group names that have a matching datetime.
        """
        kpi_group_name_list = list()
        for kpi_group_name, kpi_group_date in kpi_groups.items():
            if kpi_group_date == match_to:
                kpi_group_name_list.append(kpi_group_name)
        return kpi_group_name_list

    def evaluate_stuck(self):
        """
        :return:
        """
        if int(DynamicConfig.config_map_tuple.config_map_dict.get("kpi_logging_detail_level")) >= 3:
            kpi_pipeline_app.logger.info(f"{self.log_entry_key} - evaluate stuck called")
        self.time_agg_update_template["time_agg"] = self.time_agg
        if self.max_kpi_group_date_rows_list is not None and len(self.max_kpi_group_date_rows_list) > 0:
            min_date = min(dict(self.max_kpi_group_date_rows_list).values())
            max_date = max(dict(self.max_kpi_group_date_rows_list).values())
        else:
            return True

        # INFO: Should discuss the order is correct between checking for enable_override vs. self healing update due to
        #   problem updating last_run_utc
        enable_override = self.kpi_time_agg_dict.get(self.time_agg).get("ENABLE_OVERRIDE", False)
        if enable_override:
            if self.pull_window_end <= datetime.utcnow():
                return self._override_stuck(min_date, max_date)
            else:
                # INFO:  need alternative action for when enable override is true, but the pull_window_end is not less than now.
                if int(DynamicConfig.config_map_tuple.config_map_dict.get("kpi_logging_detail_level")) >= 2:
                    kpi_pipeline_app.logger.info(
                        f"{self.log_entry_key} - evaluate stuck called Enable Override configured, but end date of {self.pull_window_end} is still in future")
                self.time_agg_update_template["time_agg_details_to_update"] = dict(
                    T_LAST_RUN_UTC=min_date.strftime("%Y-%m-%d %H:%M:%S"),
                    LAST_RUN_COMPLETION_TIME=f"{datetime.utcnow()}",
                    FETCH_DURATION=f"{self.__results_instance.results_tuple.fetch_duration}",
                    FETCHED_ROWS=f"{self.__results_instance.rows_fetched}",
                    INSERT_DURATION=f"No Records Inserted",
                    INSERTED_ROWS=f"0")
                kpi_def_put_dict = dict(kpi_id=self.kpi_def.get("kpi_id"),
                                        kpi_time_agg_json=json.dumps(
                                            self.time_agg_update_template))
                update_resp_tuple = self._kpi_rest_api.update_kpi(
                    update_payload=kpi_def_put_dict)
                if not update_resp_tuple.return_code:
                    raise InternalServerError
                return True
        else:
            # INFO: put below code into separate class method that override stuck is false.
            #  IF check to see if the min(max_kpi_group_date_rows_list) is greater than the current
            #  LAST_RUN_UTC then there was a problem updating the last run utc after data was
            #  inserted into the KPI Results table then we need to update it with the min(max_kpi_group_date_rows_list).
            if min_date > self.last_run_datetime:
                if int(DynamicConfig.config_map_tuple.config_map_dict.get("kpi_logging_detail_level")) >= 2:
                    kpi_pipeline_app.logger.info(
                    f"{self.log_entry_key} - Task to update data "
                    f"inserted no records, but last_run_utc was updated to {min_date}")
                self.time_agg_update_template["time_agg_details_to_update"] = dict(
                    T_LAST_RUN_UTC=min_date.strftime("%Y-%m-%d %H:%M:%S"),
                    LAST_RUN_COMPLETION_TIME=f"{datetime.utcnow()}",
                    FETCH_DURATION=f"{self.__results_instance.results_tuple.fetch_duration}",
                    FETCHED_ROWS=f"{self.__results_instance.rows_fetched}",
                    INSERT_DURATION=f"NO INSERTION. SHOULD CLEAR ON NEXT RUN.")
                kpi_def_put_dict = dict(kpi_id=self.kpi_def.get("kpi_id"),
                                        kpi_time_agg_json=json.dumps(
                                            self.time_agg_update_template))
                update_resp_tuple = self._kpi_rest_api.update_kpi(
                    update_payload=kpi_def_put_dict)
                if not update_resp_tuple.return_code:
                    raise InternalServerError

            else:  # INFO ensure that the date settings guarantee this is now stuck and could not advance with the arrival of datapoints starting now.
                if self.pull_window_end < datetime.now():  # INFO: last_run + days to pull is no longer in the future so no chance the timeagg can advance now
                    # INFO: Send mail to owner, supported_by, and runerr_alert as the TO: indicating KPI Def has been Disabled
                    # INFO: Set KPI Def for this Time AGG status to Disabled.
                    kpi_pipeline_app.logger.critical(
                        f"{self.log_entry_key} - Task to update data  " 
                        f"produced records, however after removing duplicates from retrieved data there were " 
                        f"no new records remaining to publish. KPI is disabled for time agg {self.time_agg} ")
                    email_subject = f"Critical | KPI ID:{self.kpi_def.get('kpi_id')} | Time Agg: " \
                                    f"{self.time_agg} is being disabled."
                    to_address = self.kpi_def.get("runerr_alert_email_addr").split(",")
                    to_address.extend(self.kpi_def.get("supported_by_email_addr").split(","))
                    to_address.extend(
                        self.kpi_def.get("owner_email_addr", self.kpi_def.get("supported_by_email_addr")).split(
                            ","))
                    email_body = f"{self.log_entry_key} is being disabled due to it has been unable to update its LAST_RUN_UTC, and the window it could pull is now in the past.\n\n" \
                                 f"Additional information:\n" \
                                 f"Current LAST_RUN_UTC: {self.last_run_datetime.strftime('%Y-%m-%d %H:%M:%S')}\n" \
                                 f"T_DAYSTOPULL: {self.days_to_pull}\n" \
                                 f"Min(oldest) KPI Group Date: {min(dict(self.max_kpi_group_date_rows_list).values()).strftime('%Y-%m-%d %H:%M:%S')}\n" \
                                 f"\tKPI Groups having the oldest date: " \
                                 f"{json.dumps(self.built_kpi_group_match(match_to=min_date, kpi_groups=dict(self.max_kpi_group_date_rows_list)), indent=3)}\n" \
                                 f"Max(youngest) KPI Group Date: {max_date.strftime('%Y-%m-%d %H:%M:%S')}\t\n" \
                                 f"KPI Data Generation End Date (calculated: LAST_RUN_UTC + T_DAYSTOPULL):{self.pull_window_end.strftime('%Y-%m-%d %H:%M:%S')}\n\n " \
                                 f"Populated SQL Query Template that generated this condition:\n{self.sql_statement}"
                    Common.create_email(email_subject, to_addrs=to_address, body_content=email_body)
                    self.time_agg_update_template["time_agg_details_to_update"] = dict(PIPELINE_DISABLED=True)
                    kpi_def_put_dict = dict(kpi_id=self.kpi_def.get("kpi_id"),
                                            kpi_time_agg_json=json.dumps(self.time_agg_update_template))
                    update_resp_tuple = self._kpi_rest_api.update_kpi(update_payload=kpi_def_put_dict)
                    if not update_resp_tuple.return_code:
                        raise InternalServerError

    def _override_stuck(self, min_date: datetime, max_date: datetime) -> Union[bool, InternalServerError]:
        """
        Pull the definitions days to advance data and calculate what the new last_run_utc should be. Update the advance
        history. Then use the default for advance to update the definitions advance days so that future advancements
        will not do large jumps to prevent big gaps of data.
        Take then the new last_run_utc, unpdated advance history, and advance days default and call the REST API to
        update this definitions information for the time_agg.
        :param min_date:
        :param max_date:
        :return: Bool indicating the success of advancing the last_run_utc or raise an InternalServerError Exception if
                any failure occurs with the REST API to update the information.
        """
        if int(DynamicConfig.config_map_tuple.config_map_dict.get("kpi_logging_detail_level")) >= 3:
            kpi_pipeline_app.logger.info(
                f"{self.log_entry_key} - Task to update data produced records, however after removing duplicates "
                f"from retrieved data there were no new records remaining to publish. Automatically advancing to avoid "
                f"kpi getting stuck.")
        override_advance_days = float(self.kpi_time_agg_dict.get(self.time_agg).get("OVERRIDE_ADVANCE_DAYS",
                                                                                    str(self.time_agg_advance_defaults.get(
                                                                                        self.time_agg))))
        if self.pull_window_end + timedelta(minutes=self.days_to_pull * 24 * 60 * 2) < datetime.utcnow():
            new_last_run_utc = self.pull_window_end
        else:
            new_last_run_utc = min_date + timedelta(minutes=int(override_advance_days * 24 * 60))
        advance_history = self.kpi_time_agg_dict.get(self.time_agg).get("ADVANCE_HISTORY", list())
        advance_history.append(dict(ADVANCE_TIME=datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S"),
                                    NEW_LAST_RUN_UTC=new_last_run_utc.strftime("%Y-%m-%d %H:%M:%S")))
        if len(advance_history) > 20:
            advance_history.pop(0)
        # INFO - Reset Override Advance Days so that a single large override is only a one-time event to avoid
        #  artificial gaps in case the person overriding forgets to reset.
        self.time_agg_update_template["time_agg_details_to_update"] = dict(
            T_LAST_RUN_UTC=new_last_run_utc.strftime("%Y-%m-%d %H:%M:%S"),
            OVERRIDE_ADVANCE_DAYS=f"{self.time_agg_advance_defaults.get(self.time_agg)}",
            LAST_RUN_COMPLETION_TIME=f"{datetime.utcnow()}",
            FETCH_DURATION=f"{self.__results_instance.results_tuple.fetch_duration}",
            FETCHED_ROWS=f"{self.__results_instance.rows_fetched}",
            INSERT_DURATION=f"NO INSERTION - Time Advanced",
            INSERTED_ROWS="0",
            ADVANCE_HISTORY=advance_history)
        email_subject = f"Critical | KPI ID:{self.kpi_def.get('kpi_id')} | Time Agg: {self.time_agg}" \
                        f" has hit auto-advance conditions."
        to_address = self.list_o_cc_addrs
        to_address.extend(self.kpi_def.get("runerr_alert_email_addr").split(","))
        email_body = f"KPI Name: {self.kpi_def.get('kpi_name')} appears to be stuck. Since auto advance is enabled for " \
                     f" this kpi, the last_run_utc has been advanced to {new_last_run_utc}. \n\n  " \
                     f"Additional information:\n" \
                     f"\tCurrent LAST_RUN_UTC: {self.kpi_time_agg_dict.get(self.time_agg).get('T_LAST_RUN_UTC')}\n" \
                     f"\tT_DAYSTOPULL: {self.days_to_pull}\n" \
                     f"\tMin(oldest) KPI Group Date: {min_date.strftime('%Y-%m-%d %H:%M:%S')}\n" \
                     f"\tMax(youngest) KPI Group Date: {max_date.strftime('%Y-%m-%d %H:%M:%S')}\t\n" \
                     f"\tFirst {min(len(self.max_kpi_group_date_rows_list), 10)} KPI Groups having the oldest date: " \
                     f"{json.dumps(self.built_kpi_group_match(match_to=min_date, kpi_groups=dict(self.max_kpi_group_date_rows_list[0:10])), indent=3)}\n" \
                     f"\tKPI Data Generation End Date (calculated: LAST_RUN_UTC + T_DAYSTOPULL): " \
                     f"{datetime.strptime(self.kpi_time_agg_dict.get(self.time_agg).get('T_LAST_RUN_UTC'), '%Y-%m-%d %H:%M:%S') + timedelta(days=self.days_to_pull)}\n\n" \
                     f"\tPopulated SQL Query Template that generated this email:\n{self.sql_statement}\n\n" \
                     f"\tMost recent {len(advance_history)} automatic advances: \n {json.dumps(advance_history, indent=1)}\n"
        if self.send_auto_advance_email:
            Common.create_email(email_subject, to_addrs=to_address, body_content=email_body)

        kpi_def_put_dict = dict(kpi_id=self.kpi_def.get("kpi_id"),
                                kpi_time_agg_json=json.dumps(
                                    self.time_agg_update_template))
        update_resp_tuple = self._kpi_rest_api.update_kpi(
            update_payload=kpi_def_put_dict)
        if not update_resp_tuple.return_code:
            raise InternalServerError
        return True

    def _advance_old(self, safety_threshold_multiplier: int) -> Union[bool, InternalServerError]:
        """
        Evaluate last_run_utc and if older than needed, advance by t_days_to_pull (not more than current) Update Aging_advance
        history. Take then the new last_run_utc, updated aging advance history  and call the REST API to
        update this definitions information for the time_agg.
        :param safety_threshold_multiplier:

        :return: Bool indicating the success of advancing the last_run_utc or raise an InternalServerError Exception if
                any failure occurs with the REST API to update the information.
        """

        # DISABLE FOR NOW
        return True
        if int(DynamicConfig.config_map_tuple.config_map_dict.get("kpi_logging_detail_level")) >= 3:
            kpi_pipeline_app.logger.info(f"{self.log_entry_key}  - advancing old last_run_utc called")
        if safety_threshold_multiplier is None:
            safety_threshold_multiplier = 2
        last_run_utc = datetime.strptime(self.kpi_time_agg_dict.get(self.time_agg).get('T_LAST_RUN_UTC'),
                                         '%Y-%m-%d %H:%M:%S')
        safety_date = last_run_utc + timedelta(minutes=int(self.days_to_pull * 24 * 60 * safety_threshold_multiplier))
        new_last_run_utc = last_run_utc + timedelta(minutes=int(self.days_to_pull * 24 * 60))
        if safety_date > datetime.utcnow():
            return True

        kpi_pipeline_app.logger.info(
            f"{self.log_entry_key} Task to update data "
            f"produced no records,  Automatically advancing to avoid kpi getting stuck.")

        aging_advance_history = self.kpi_time_agg_dict.get(self.time_agg).get("AGING_ADVANCE_HISTORY", list())
        aging_advance_history.append(dict(ADVANCE_UPDATED_TIME=datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S"),
                                          NEW_LAST_RUN_UTC=new_last_run_utc.strftime("%Y-%m-%d %H:%M:%S")))
        if len(aging_advance_history) > 10:
            aging_advance_history.pop(0)

        self.time_agg_update_template["time_agg_details_to_update"] = dict(
            T_LAST_RUN_UTC=new_last_run_utc.strftime("%Y-%m-%d %H:%M:%S"),
            LAST_RUN_COMPLETION_TIME=f"{datetime.utcnow()}",
            FETCH_DURATION=f"{self.__results_instance.results_tuple.fetch_duration}",
            FETCHED_ROWS=f"{self.__results_instance.rows_fetched}",
            INSERT_DURATION=f"NO INSERTION - Last Run UTC Advanced",
            INSERTED_ROWS="0",
            AGING_ADVANCE_HISTORY=aging_advance_history)
        kpi_def_put_dict = dict(kpi_id=self.kpi_def.get("kpi_id"),
                                kpi_time_agg_json=json.dumps(
                                    self.time_agg_update_template))
        update_resp_tuple = self._kpi_rest_api.update_kpi(
            update_payload=kpi_def_put_dict)

        email_subject = f"Critical | KPI ID:{self.kpi_def.get('kpi_id')} | Time Agg: {self.time_agg}" \
                        f" has hit auto-advance conditions."
        to_address = self.list_o_cc_addrs
        to_address.extend(self.kpi_def.get("runerr_alert_email_addr").split(","))
        email_body = f"KPI Name: {self.kpi_def.get('kpi_name')} appears to be stuck. Since auto advance is enabled for " \
                     f" this kpi, the last_run_utc has been advanced to {new_last_run_utc}. \n\n  " \
                     f"Additional information:\n" \
                     f"\tCurrent LAST_RUN_UTC: {self.kpi_time_agg_dict.get(self.time_agg).get('T_LAST_RUN_UTC')}\n" \
                     f"\tT_DAYSTOPULL: {self.days_to_pull}\n" \
                     f"\tKPI Groups having the oldest date: " \
                     f"\tKPI Data Generation End Date (calculated: LAST_RUN_UTC + T_DAYSTOPULL): " \
                     f"{datetime.strptime(self.kpi_time_agg_dict.get(self.time_agg).get('T_LAST_RUN_UTC'), '%Y-%m-%d %H:%M:%S') + timedelta(days=self.days_to_pull)}\n\n" \
                     f"\tPopulated SQL Query Template that generated this email:\n{self.sql_statement}\n\n" \
                     f"\tMost recent {len(aging_advance_history)} automatic advances: \n {json.dumps(aging_advance_history, indent=1)}\n"
        # Common.create_email(email_subject, to_addrs=to_address, body_content=email_body)

        if not update_resp_tuple.return_code:
            kpi_pipeline_app.logger.info(
                f"{self.log_entry_key} Error updating kpi using kpi_def_put_dict: {json.dumps(kpi_def_put_dict, indent=1)}")
            raise InternalServerError
        return True
