import ast
import os
import re
from collections import namedtuple
from datetime import datetime
from typing import Union, NoReturn

from flask import current_app as kpi_pipeline_app
from sqlalchemy import func, and_, text
from sqlalchemy.exc import OperationalError, DatabaseError, DBAPIError, StatementError, TimeoutError
from sqlalchemy.orm import Query

from kpi_pipeline import db

from kpi_pipeline import DynamicConfig
from kpi_pipeline.exceptions import WriteAttributeError
from kpi_pipeline.services.database_helpers import DatabaseHelper
from kpi_pipeline.services.partition import Partition
from kpi_pipeline.services.results_database import KpiResults
from kpi_pipeline.services.kpi_measurements import KpiMeasurements
from uscc_measurement_capture.factory.measurement import services


class Database(object):
    """
    Encapsulates method and attributes needed for Database interaction with processing a KPI ID.
    """

    def __init__(self, log_entry_key: str, kpi_measurement: KpiMeasurements):
        self._connection_string = None
        self._sql_obj = None
        self.__partition_instance = None
        self._request_pool = None
        self._log_entry_key = log_entry_key
        self._db_session = None
        self._kpi_measurement: KpiMeasurements = kpi_measurement
        # self.measurement_config = dict(
        #     persistence_rest_api=kpi_pipeline_app.config.get("KPI_REST_API_BASE_URL"),
        #     measurement_dict=self._kpi_measurement.measurement_dict
        #     )
        self._kpi_measurements_svc = services.get("KPI")

    @property
    def log_entry_key(self) -> Union[None, str]:
        return self._log_entry_key

    @property
    def partition_instance(self) -> Union[None, Partition]:
        return self.__partition_instance

    @partition_instance.setter
    def partition_instance(self, value) -> NoReturn:
        raise WriteAttributeError("partition_instance is read-only. To set partition_instance, use method "
                                  "create_partition_instance() or interface method build_connection_string() "
                                  "located in cls::Definition.")

    def create_partition_instance(self, time_agg: str, starting_date_time: datetime,
                                  num_of_days: Union[str, float, int]) -> None:
        """
        Sets an instance of cls::Partition
        :param time_agg:
        :param starting_date_time:
        :param num_of_days:
        :return:
        """
        self.__partition_instance = Partition(sqlalchemy_db_instance=db, partition_value=time_agg,
                                              starting_date_time=starting_date_time, number_of_days=num_of_days,
                                              log_entry_key=self.log_entry_key)

    @property
    def connection_string(self) -> Union[None, str]:
        return self._connection_string

    @connection_string.setter
    def connection_string(self, value) -> NoReturn:
        raise WriteAttributeError("connection_string is read-only. To set connection_string, "
                                  "use method build_connect_string() or interface method build_connection_string() "
                                  "located in cls::Definition.")

    def build_connect_string(self, connection_type_dict: dict, connection_def_dict: dict) -> bool:
        """
        Method for building a connection string giving the appropriate dictionary data structures.
        :param connection_type_dict:
        :param connection_def_dict:
        :return: True/False if instance attribute has been updated with the connection string.
        """
        url_template_params = list()
        for conn_var in ast.literal_eval(connection_type_dict.get("conn_variable_list")):
            if conn_var == "USER_ENV":
                url_template_params.append(connection_def_dict.get(conn_var.lower()))
                url_template_params.append(os.environ.get(
                    connection_def_dict.get(conn_var.lower())))  # TODO: can't do lower() on the password.

            else:
                url_template_params.append(connection_def_dict.get(conn_var.lower()))

        self._connection_string = connection_type_dict.get("url_template").format(*url_template_params)

        return True

    @property
    def sql_obj(self) -> Union[None, str, list]:
        return self._sql_obj

    @sql_obj.setter
    def sql_obj(self, value) -> NoReturn:
        raise WriteAttributeError("sql_statement is read-only. To set sql_statement, "
                                  "use method build_sql_statement() or interface method build_sql_statement() "
                                  "located in cls::Definition.")

    def build_sql_statement(self, sql_query_template: str, kpi_def: dict, dict_sub_parameters: dict, time_agg: str,
                            kpi_def_params_dict: dict, kpi_time_agg_dict: dict) -> bool:
        """
        Builds the SQL statement that can be executed given the sql query template by interpolation of the data defined
        in a kpi definition and its associated methodology type.

        Any exceptions that occur are caught and reraised after additional information and the initial exception is
        logged.

        :param kpi_time_agg_dict:
        :param kpi_def_params_dict:
        :param time_agg: The time aggregation abbreviation value. (e.g. QH, 15M, etc..)
        :param kpi_def: Dictionary of a KPI Definition
        :param sql_query_template: the template of sql that needs to be interpolated with parameter data.
        :param dict_sub_parameters: Dictionary of parameters that need to be substituted into the sql query template
        that comes from the Methodology Types: `methodology_json` column.
        :return: Bool:
                    True, str(sql_statement) - if all sql parameters found and substituted into the statement.
                    False, list()) - if any parameters could not be substituted, list contains the parameters that
                    could not be found
        """
        sql_template = sql_query_template.replace('T_TIME_AGGREGATION', time_agg).replace('V_TIME_AGGREGATION', time_agg)
        not_found_list = list()
        rc = True
        for sql_key, key_flag in dict_sub_parameters.get("KeyFields").items():
            data_param_key = None
            data_param_val = None
            default_value = None
            if key_flag == 'Optional':
                default_value = ""
            if sql_key.startswith("D_", 0, 2):
                data_param_key = sql_key.split("D_")[1]
                data_param_val = str(kpi_def.get(data_param_key.lower()))
            elif sql_key.startswith("P_", 0, 2):
                if sql_key == "P_FILTER_STRING":
                    data_param_val = DatabaseHelper.evaluate_filters(kpi_def_params_dict.get(sql_key))
                else:
                    data_param_val = kpi_def_params_dict.get(sql_key, default_value)
            elif sql_key.startswith("T_", 0, 2):
                if sql_key == "T_FILTER_STRING":
                    data_param_val = DatabaseHelper.evaluate_filters(kpi_time_agg_dict.get(time_agg).get(sql_key))
                else:
                    data_param_val = kpi_time_agg_dict.get(time_agg).get(sql_key, default_value)
            elif sql_key.startswith("V_", 0, 2):
                data_param_val = kpi_time_agg_dict.get(time_agg).get("T_LAST_RUN_UTC")
            elif sql_key.startswith("M_", 0, 2):
                data_param_key = sql_key.split("M_")[1].lower()
                data_param_val = kpi_def.get("methodology_type_detail").get(data_param_key, default_value)
            else:
                pass

            if sql_key in sql_query_template:
                try:
                    sql_template = sql_template.replace(sql_key, str(data_param_val))
                except TypeError as te:
                    kpi_pipeline_app.logger.error(f"sql_key: {sql_key} key_type: {key_flag} | data_param_val: {data_param_val}")
                    rc = False
                    not_found_list.append(sql_key)
            else:
                if key_flag == 'Required':
                    rc = False
                    not_found_list.append(sql_key)
        if rc:
            self._sql_obj = sql_template
        else:
            self._sql_obj = not_found_list
        return rc

    def retrieve_data(self, connection_id: str, connection_type_params_dict: dict = None,
                      connection_def_dict: dict = None) -> namedtuple:
        """
        Executes the SQL string object using the connection string to retrieve the KPI data from the defined source.
        :param: connection_type_params_dict: Dictionary of additional connection arguments to use establishing a DB
                session
        :return: namedtuple:
                    -(MappingResult): SQLAlchemy data object representing the returned data for the sql statement
                    executed (if any)
                    -(Number of results): number of rows returned (i.e. len())
                    -(fetch_duration): Time in total_seconds() it took to execute the SQL statement
        """
        source_data_tuple = namedtuple("SourceDataRetrieval",
                                       ["results_obj", "num_rows", "fetch_duration", "retrieve_success"])

        if int(DynamicConfig.config_map_tuple.config_map_dict.get("kpi_logging_detail_level")) >= 3:
            kpi_pipeline_app.logger.info(f"{self.log_entry_key} database.py retrieve_data method started.")
        if connection_type_params_dict is not None:
            source_db_session = DatabaseHelper.get_db_scoped_session(connection_id=connection_id,
                                                                     connection_string=self.connection_string,
                                                                     connection_args=connection_type_params_dict.get(
                                                                         "connect_args"))
        else:
            source_db_session = DatabaseHelper.get_db_scoped_session(connection_id=connection_id,
                                                                     connection_string=self.connection_string)
        if int(DynamicConfig.config_map_tuple.config_map_dict.get("kpi_logging_detail_level")) >= 4:
            kpi_pipeline_app.logger.info(f"{self.log_entry_key} database.py source_db_session is available.")
        start_retrieve_time = datetime.utcnow()
        with source_db_session as db_session:
            if connection_def_dict is not None:
                cursor_configuration_dict = dict(cursor_configuration=connection_def_dict.get("cursor_configuration"))
            else:
                cursor_configuration_dict = None
            start_exec_time = datetime.utcnow()
            measurement_name = "Source Query Execution Duration"
            try:
                result = db_session.connection().exec_driver_sql(self.sql_obj, execution_options=cursor_configuration_dict)
            except OperationalError as qe:
                invalidate_error_matches = ["Disk I/O error", "No such file or directory"]
                if 'minimum memory reservation' in repr(qe):
                    kpi_pipeline_app.logger.error(
                        f"{self.log_entry_key} Admission Control error for query, will retry next task run.")
                    return source_data_tuple(qe, None, None, False)
                elif any(match in repr(qe) for match in invalidate_error_matches):
                    str_pattern = r"from ([a-zA-Z_0-9]{3,25}\.[a-zA-Z_0-9]{3,25})"
                    table_name = re.search(str_pattern, str(qe)).groups(1)[0]
                    kpi_pipeline_app.logger.error(
                        f"{self.log_entry_key} I/O Error in table {table_name} Attempting invalidate metadata")
                    measurement_name = "Secondary Source Query Execution Duration"
                    try:
                        db_session.execute(f"invalidate metadata {table_name}")
                    except (OperationalError, DatabaseError, DBAPIError) as err:
                        kpi_pipeline_app.logger.error(
                            f"{self.log_entry_key} Exception type: {type(err)} having ExceptionName: {type(err).__name__} occurred invalidating metadata for source data.\n{str(err)}")
                        return source_data_tuple(results_obj=err, num_rows=None, fetch_duration=None,
                                                 retrieve_success=False)
                    start_exec_time = datetime.utcnow()
                    try:
                        result = db_session.connection().exec_driver_sql(self.sql_obj, execution_options=cursor_configuration_dict)
                    except (OperationalError, DatabaseError, DBAPIError) as err1:
                        kpi_pipeline_app.logger.error(
                            f"{self.log_entry_key} Exception type: {type(err1)} having ExceptionName: {type(err1).__name__} occurred invalidating metadata for source data.\n{str(err1)}")
                        return source_data_tuple(results_obj=err1, num_rows=None, fetch_duration=None,
                                                 retrieve_success=False)
            except DatabaseError as qe:
                kpi_pipeline_app.logger.error(f"{self.log_entry_key} DatabaseError occurred retrieving source data.\n")
                return source_data_tuple(results_obj=qe, num_rows=None, fetch_duration=None, retrieve_success=False)
            except DBAPIError as qe:
                kpi_pipeline_app.logger.error(f"{self.log_entry_key} DBAPIError occurred retrieving source data.\n")
                return source_data_tuple(results_obj=qe, num_rows=None, fetch_duration=None, retrieve_success=False)
            except TimeoutError as qe:
                kpi_pipeline_app.logger.error(f"{self.log_entry_key} TimeoutError occurred retrieving source data.\n")
                return source_data_tuple(results_obj=qe, num_rows=None, fetch_duration=None, retrieve_success=False)
            except StatementError as qe:
                kpi_pipeline_app.logger.error(f"{self.log_entry_key} Statement Error ")
                return source_data_tuple(results_obj=qe, num_rows=None, fetch_duration=None, retrieve_success=False)
            except Exception as qe:
                kpi_pipeline_app.logger.error(
                    f"{self.log_entry_key} Previously unidentified error type {type(qe)} having ExceptionName {type(qe).__name__} occured executing query for source data.\n{str(qe)}")
                kpi_pipeline_app.logger.error(f"{self.log_entry_key} db_session attributes: {dir(db_session)}")
                return source_data_tuple(results_obj=qe, num_rows=None, fetch_duration=None, retrieve_success=False)
            exec_duration = self._kpi_measurements_svc.time_duration(start_time=start_exec_time)
            if int(DynamicConfig.config_map_tuple.config_map_dict.get("kpi_logging_detail_level")) >= 3:
                kpi_pipeline_app.logger.info(f"{self.log_entry_key} Execution of query completed in {exec_duration} seconds.")

            self._kpi_measurements_svc.keep_measurement(
                attribute_key=f"source_query_exec_{self._kpi_measurement.measurement_dict.get('instance_id')}",
                measurement_name=measurement_name,
                measurement_value=exec_duration,
                measurement_type="Duration",
                measurement_time=datetime.utcnow(),
                **self._kpi_measurement.measurement_dict)

            self._kpi_measurements_svc.persist_measurement(
                attribute_key=f"source_query_exec_{self._kpi_measurement.measurement_dict.get('instance_id')}",
                cleanup="True")

            if 'result' in locals() or 'result' in globals():
                start_fetch_time = datetime.utcnow()
                try:
                    results_fetched = result.mappings().all()
                except DatabaseError as qe:
                    kpi_pipeline_app.logger.error(f"{self.log_entry_key} DatabaseError occurred fetching source data.")
                    return source_data_tuple(results_obj=qe, num_rows=None, fetch_duration=None, retrieve_success=False)
                except DBAPIError as qe:
                    kpi_pipeline_app.logger.error(f"{self.log_entry_key} DBAPIError occurred fetching source data.")
                    return source_data_tuple(results_obj=qe, num_rows=None, fetch_duration=None, retrieve_success=False)
                except TimeoutError as qe:
                    kpi_pipeline_app.logger.error(f"{self.log_entry_key} TimeoutError occurred fetching source data.")
                    return source_data_tuple(results_obj=qe, num_rows=None, fetch_duration=None, retrieve_success=False)
                except StatementError as qe:
                    kpi_pipeline_app.logger.error(f"{self.log_entry_key} Statement Error fetching source data ")
                    return source_data_tuple(results_obj=qe, num_rows=None, fetch_duration=None, retrieve_success=False)
                except Exception as qe:
                    kpi_pipeline_app.logger.error(
                        f"{self.log_entry_key} Uncaught error type {type(qe)} having ExceptionName {type(qe).__name__} occurred fetching source data.\n{str(qe)}")
                    return source_data_tuple(results_obj=qe, num_rows=None, fetch_duration=None, retrieve_success=False)
                measurement_name = "Source Result Fetch Duration"
                fetch_duration = self._kpi_measurements_svc.time_duration(start_time=start_fetch_time)
                if int(DynamicConfig.config_map_tuple.config_map_dict.get("kpi_logging_detail_level")) >= 3:
                    kpi_pipeline_app.logger.info(f"{self.log_entry_key} Fetch of data completed in {fetch_duration} seconds.")

                self._kpi_measurements_svc.keep_measurement(
                    attribute_key=f"source_result_fetch_{self._kpi_measurement.measurement_dict.get('instance_id')}",
                    measurement_name=measurement_name,
                    measurement_value=fetch_duration,
                    measurement_type="Duration",
                    measurement_time=datetime.utcnow(),
                    **self._kpi_measurement.measurement_dict)

                self._kpi_measurements_svc.persist_measurement(
                    attribute_key=f"source_result_fetch_{self._kpi_measurement.measurement_dict.get('instance_id')}",
                    cleanup="True")

                measurement_name = "Source Result Fetch Records"
                self._kpi_measurements_svc.keep_measurement(
                    attribute_key=f"source_result_records_{self._kpi_measurement.measurement_dict.get('instance_id')}",
                    measurement_name=measurement_name,
                    measurement_value=self._kpi_measurements_svc.count_rows(count_obj=results_fetched),
                    measurement_type="Record Count",
                    measurement_time=datetime.utcnow(),
                    **self._kpi_measurement.measurement_dict)

                self._kpi_measurements_svc.persist_measurement(
                    attribute_key=f"source_result_records_{self._kpi_measurement.measurement_dict.get('instance_id')}",
                    cleanup="True")

                retrieve_duration = (datetime.utcnow() - start_retrieve_time).total_seconds()
            else:
                kpi_pipeline_app.logger.error(f"{self.log_entry_key} Error creating result variable.")
                return source_data_tuple(results_obj=None, num_rows=None, fetch_duration=None, retrieve_success=False)
        return source_data_tuple(results_obj=results_fetched, num_rows=self._kpi_measurements_svc.count_rows(count_obj=results_fetched),
                                 fetch_duration=retrieve_duration, retrieve_success=True)

    @staticmethod
    def kpi_group_lower_limit_query(kpi_def_time_agg: str, kpi_def_id: int, kpi_def_time_agg_dict: dict) -> Query:
        """
        Using the `kpi_results` reflect table generate the query needed to find the most recent date already processed
        per kpi_group name within a single kpi_id for a certain KPI Time aggregation (i.e. QH, HR, etc..)

        Example Raw SQL query:
        select kpi_group,max(date_time_utc) max_date, time_aggregation from public.kpi_results where time_aggregation = 'HR' and kpi_id = 4 and date_time_utc >=to_date('2021-06-01
         00:00:00', 'YYYY-MM-DD HH24:MI:SS') group by kpi_group, time_aggregation
        :return:
        """
        dt_utc = datetime.strptime(kpi_def_time_agg_dict.get(kpi_def_time_agg).get("T_LAST_RUN_UTC"), '%Y-%m-%d %H:%M:%S')
        sql_query = db.session.query(KpiResults.kpi_group, func.max(KpiResults.date_time_utc).label("max_date")).filter(
            and_(KpiResults.time_aggregation == kpi_def_time_agg, KpiResults.kpi_id == kpi_def_id,
                 KpiResults.date_time_utc >= dt_utc)).group_by(KpiResults.kpi_group)

        return sql_query
