import ast
import os
import re
from collections import namedtuple
from datetime import datetime
from typing import Union, NoReturn
import traceback

from flask import current_app as adp_pipeline_app
from sqlalchemy import func, and_, text
from sqlalchemy.exc import OperationalError, DatabaseError, DBAPIError, StatementError, TimeoutError
from sqlalchemy.orm import Query

from adp_pipeline import db
from adp_pipeline import src_scoped_sessions
from adp_pipeline.common import Common
from adp_pipeline.exceptions import WriteAttributeError, RetrieveSourceDataError
from adp_pipeline.services.database_helpers import DatabaseHelper
from adp_pipeline.services.partition import Partition
from adp_pipeline.services.results_database import KpiResults
from adp_pipeline.services.adp_rest_api import AdpRestApi


class Database(object):
    """
    Encapsulates method and attributes needed for Database interaction with processing a KPI ID.
    """
    def __init__(self,log_entry_key: str,measurement_dict: dict):
        self._connection_string = None
        self._sql_obj = None
        self.__partition_instance = None
        self._request_pool = None
        self._log_entry_key = log_entry_key
        self._db_session = None
        self._adp_rest_api = AdpRestApi()
        self._measurement_dict = measurement_dict

    @property
    def log_entry_key(self) -> Union[None,str]:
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
        self.__partition_instance = Partition(sqlalchemy_db_instance=db, time_agg=time_agg,
                                              starting_date_time=starting_date_time, num_of_days=num_of_days, log_entry_key = self.log_entry_key)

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
                url_template_params.append(os.environ.get(connection_def_dict.get(conn_var.lower())))  # TODO: can't do lower() on the password.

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
        sql_template = sql_query_template
        not_found_list = list()
        rc = True
        for sql_key in dict_sub_parameters.get("KeyFields").keys():
            data_param_key = None
            data_param_val = None
            if sql_key.startswith("D_", 0, 2):
                data_param_key = sql_key.split("D_")[1]
                data_param_val = str(kpi_def.get(data_param_key.lower()))
            elif sql_key.startswith("P_", 0, 2):
                if sql_key == "P_FILTER_STRING":
                    data_param_val = DatabaseHelper.evaluate_filters(kpi_def_params_dict.get(sql_key))
                else:
                    data_param_val = kpi_def_params_dict.get(sql_key)
            elif sql_key.startswith("T_", 0, 2):
                if sql_key == 'T_TIME_AGGREGATION':
                    data_param_val = time_agg
                elif sql_key == "T_FILTER_STRING":
                    data_param_val = DatabaseHelper.evaluate_filters(kpi_time_agg_dict.get(time_agg).get(sql_key))
                else:
                    data_param_val = kpi_time_agg_dict.get(time_agg).get(sql_key)
            elif sql_key.startswith("V_", 0, 2):
                data_param_val = kpi_time_agg_dict.get(time_agg).get("T_LAST_RUN_UTC")
            elif sql_key.startswith("M_", 0, 2):
                data_param_key = sql_key.split("M_")[1].lower()
                data_param_val = kpi_def.get("methodology_type_detail").get(data_param_key)
            else:
                pass

            if sql_key in sql_query_template:
                try:
                    sql_template = sql_template.replace(sql_key, data_param_val)
                except TypeError as te:
                    adp_pipeline_app.logger.error(f"sql_key: {sql_key} | data_param_val: {data_param_val}")
                    rc = False
                    not_found_list.append(sql_key)
            else:
                rc = False
                not_found_list.append(sql_key)
        if rc:
            self._sql_obj = sql_template
        else:
            self._sql_obj = not_found_list
        return rc
    
    def add_measurement(measurement_name: str, measurement_value: Union[float, int], measurement_type: str)-> namedtuple:
        self._measurement_dict['measurement_name']  = measurement_name
        self._measurement_dict['measurement_value'] = float(measurement_value)
        self._measurement_dict['measurement_time'] = datetime.utcnow()
        self._measurement_dict['measurement_type'] = measurement_type
        add_resp_tuple = self._adp_rest_api.add_measurement(add_payload=self._measurement_dict)
        if not add_resp_tuple.return_code:
            raise InternalServerError
        return add_resp_tuple
                        
    def retrieve_data(self, connection_id: str, connection_type_params_dict: dict = None,connection_def_dict: dict = None) -> namedtuple:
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
        source_data_tuple = namedtuple("SourceDataRetrieval", ["results_obj", "num_rows", "fetch_duration","retrieve_success"])
        adp_pipeline_app.logger.debug(f"{self.log_entry_key} database.py retrieve_data method started.")
        if connection_type_params_dict is not None:
            source_db_session = DatabaseHelper.get_db_scoped_session(connection_id = connection_id,
                                                                     connection_string=self.connection_string,
                                                                     connection_args=connection_type_params_dict.get("connect_args"))
        else:
            source_db_session = DatabaseHelper.get_db_scoped_session(connection_id = connection_id,
                                                                     connection_string=self.connection_string)
        adp_pipeline_app.logger.debug(f"{self.log_entry_key} database.py source_db_session is available.")
        with source_db_session as db_session:
            try:
                start_fetch_time = datetime.utcnow()
                if isinstance(connection_def_dict,dict):
                    cursor_configuration_dict = connection_def_dict.get("cursor_configuration")
                else:
                    cursor_configuration_dict = None
                if cursor_configuration_dict is None:
                    result = db_session.execute(self.sql_obj)
                else:
                    q = text(self.sql_obj).execution_options(cursor_configuration=cursor_configuration_dict)
                    result = db_session.execute(q)
                    
                fetch_duration = (datetime.utcnow() - start_fetch_time).total_seconds()
                adp_pipeline_app.logger.debug(f"{self.log_entry_key} Execution of query completed in {fetch_duration} seconds.")
                measurement_resp_tuple = self.add_measurement('Source Query Execution Duration',fetch_duration,'Duration')
                if not measurement_resp_tuple.return_code:
                    raise InternalServerError
            except OperationalError as qe:
                invalidate_error_matches = ["Disk I/O error", "No such file or directory"]
                if 'minimum memory reservation' in repr(qe):
                    adp_pipeline_app.logger.error(f"{self.log_entry_key} Admission Control error for query, will retry next task run.")
                    return source_data_tuple (qe, None , None, False)
                elif any(match in repr(qe) for match in invalidate_error_matches):
                    strPattern = r"from ([a-zA-Z_0-9]{3,25}\.[a-zA-Z_0-9]{3,25})"
                    tableName = re.search(strPattern,str(qe)).groups(1)[0]
                    adp_pipeline_app.logger.error(f"{self.log_entry_key} I/O Error in table{tableName} Attempting invalidate metadata")
                    try:
                        db_session.execute(f"invalidate metadata {table_name}")
                    except (OperationalError,DatabaseError,DBAPIError) as err:
                        adp_pipeline_app.logger.error(f"{self.log_entry_key} Exception type: {type(err)} having ExceptionName: {type(err).__name__} occured invalidating metadata for source data.\n{str(err)}")
                        return source_data_tuple(results_obj=err,num_rows=None,fetch_duration=None,retrieve_success=False)                  
                    try:
                        start_fetch_time = datetime.utcnow()
                        result = db_session.execute(q)
                        fetch_duration = (datetime.utcnow() - start_fetch_time).total_seconds()
                        adp_pipeline_app.logger.debug(f"{self.log_entry_key} Execution of query completed in {fetch_duration} seconds.")
                        measurement_resp_tuple = self.add_measurement('Secondary Source Query Execution Duration',fetch_duration,'Duration')
                        if not measurement_resp_tuple.return_code:
                            raise InternalServerError
                    except (OperationalError, DatabaseError, DBAPIError) as err1:
                        adp_pipeline_app.logger.error(f"{self.log_entry_key} Exception type: {type(err1)} having ExceptionName: {type(err1).__name__} occured invalidating metadata for source data.\n{str(err1)}")
                        return source_data_tuple(results_obj=err1,num_rows=None,fetch_duration=None,retrieve_success=False)
            except DatabaseError as qe:
                adp_pipeline_app.logger.error(f"{self.log_entry_key} DatabaseError occurred retrieving source data.\n")
                return source_data_tuple(results_obj=qe,num_rows=None,fetch_duration=None,retrieve_success=False)
            except DBAPIError as qe:
                adp_pipeline_app.logger.error(f"{self.log_entry_key} DBAPIError occurred retrieving source data.\n")
                return source_data_tuple(results_obj=qe,num_rows=None,fetch_duration=None,retrieve_success=False)
            except TimeoutError as qe:
                adp_pipeline_app.logger.error(f"{self.log_entry_key} TimeoutError occurred retrieving source data.\n")
                return source_data_tuple(results_obj=qe,num_rows=None,fetch_duration=None,retrieve_success=False)            
            except StatementError as qe:
                adp_pipeline_app.logger.error(f"{self.log_entry_key} Statement Error ")
                return source_data_tuple(results_obj=qe,num_rows=None,fetch_duration=None,retrieve_success=False) 
            except Exception as qe:
                adp_pipeline_app.logger.error(f"{self.log_entry_key} Previously unidentified error type {type(qe)} having ExceptionName {type(qe).__name__} occured executing query for source data.\n{str(qe)}")
                adp_pipeline_app.logger.error(f"{self.log_entry_key} db_session attributes: {dir(db_session)}") 
                return source_data_tuple(results_obj=qe,num_rows=None,fetch_duration=None,retrieve_success=False)  
        try:
            if 'result' in locals() or 'result' in globals():
                results_fetched = result.mappings().all()
                fetch_duration = (datetime.utcnow() - start_fetch_time).total_seconds()
                adp_pipeline_app.logger.debug(f"{self.log_entry_key} Fetch of data completed in {fetch_duration} seconds.")
                measurement_resp_tuple = self.add_measurement('Source Result Fetch Duration',fetch_duration,'Duration')
                if not measurement_resp_tuple.return_code:
                    raise InternalServerError
                measurement_resp_tuple = self.add_measurement('Source Result Fetched Records',len(results_fetched),'Record Count')
                if not measurement_resp_tuple.return_code:
                    raise InternalServerError
                 
            else:
                adp_pipeline_app.logger.error(f"{self.log_entry_key} Error creating result variable.")
                return source_data_tuple(results_obj = None,num_rows=None,fetch_duration=None,retrieve_success=False)
        except DatabaseError as qe:
            adp_pipeline_app.logger.error(f"{self.log_entry_key} DatabaseError occurred fetching source data.")
            return source_data_tuple(results_obj=qe,num_rows=None,fetch_duration=None,retrieve_success=False)
        except DBAPIError as qe:
            adp_pipeline_app.logger.error(f"{self.log_entry_key} DBAPIError occurred fetching source data.")
            return source_data_tuple(results_obj=qe,num_rows=None,fetch_duration=None,retrieve_success=False)
        except TimeoutError as qe:
            adp_pipeline_app.logger.error(f"{self.log_entry_key} TimeoutError occurred fetching source data.")
            return source_data_tuple(results_obj=qe,num_rows=None,fetch_duration=None,retrieve_success=False)            
        except StatementError as qe:
            adp_pipeline_app.logger.error(f"{self.log_entry_key} Statement Error fetching source data ")
            return source_data_tuple(results_obj=qe,num_rows=None,fetch_duration=None,retrieve_success=False)
        except Exception as qe:
            adp_pipeline_app.logger.error(f"{self.log_entry_key} Uncaughterror type {type(qe)} having ExceptionName {type(qe).__name__} occurred fetching source data.\n{str(qe)}")
            return source_data_tuple(results_obj=qe,num_rows=None,fetch_duration=None,retrieve_success=False)
        return source_data_tuple(results_obj=results_fetched, num_rows=len(results_fetched), fetch_duration=fetch_duration,retrieve_success=True)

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
        sql_query = db.session.query(KpiResults.kpi_group, func.max(KpiResults.date_time_utc).label("max_date")).filter(
            and_(KpiResults.time_aggregation == kpi_def_time_agg, KpiResults.kpi_id == kpi_def_id,
                 KpiResults.date_time_utc >= kpi_def_time_agg_dict.get(kpi_def_time_agg).get(
                     "T_LAST_RUN_UTC"))).group_by(KpiResults.kpi_group)

        return sql_query
