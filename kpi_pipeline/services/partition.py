from datetime import datetime, timedelta
from typing import Union
import logging

from dateutil.relativedelta import relativedelta
from math import ceil
from flask_sqlalchemy import SQLAlchemy

from sqlalchemy.orm import Session
from psycopg2 import ProgrammingError, OperationalError
from psycopg2 import errors
from cx_Oracle import ProgrammingError, DatabaseError, OperationalError

from sqlalchemy import text
import json

InvalidObjectDefinition = errors.lookup('42P17')

logger = logging.getLogger(f"partition_mgr_logger.{__name__}")
default_handler = logging.StreamHandler()  # type: ignore
default_handler.setFormatter(logging.Formatter('%(asctime)s: %(levelname)s %(module)s|%(funcName)s|%(lineno)d: %(message)s'))

class Partition(object):
    """
    Encapsulates the interaction with the Pipelines internal database that holds the curated results in order to create
    the partitions needed to hold the curated results.
    Only support List/Range (specifically datetime field) Subpartitioning
    Initially  Substitution Patterns supported for naming convention
    are limited to TABLE_NAME,ALL_PART_KEY,PART_NAME,SUBPART_KEY

    TODO: add methods for retention/delete partition/subpartition

    """
    _TIME_AGG_DENOMINATORS = {
        "1m": 1,
        "5m": 1,
        "qh": 1,
        "hr": 1,
        "dy": 1,
        "iw": 7,
        "wk": 7,
        "mo": 28,
        "yr": 365
    }
    _DEFAULT_ALL_PARAMETERS = {
        "1m": {"future_relative_periods": 4,
               "table_name": "kpi_results",
               "partition_column_name": "time_aggregation",
               "subpartition_column_name": "date_time_utc",
               "partition_name_template": "{TABLE_NAME}_{ALL_PART_KEY}",
               "subpartition_name_template": "{PARTITION_NAME}_{SUBPART_KEY}",
               "subpartition_date_format": "%Y_%m_%d",
               "subpartition_relative_delta_kv": {"days": 1},
               "subpartition_date_retention_relative_delta_kv": {"days": 180}
               },
        "5m": {"future_relative_periods": 4,
               "table_name": "kpi_results",
               "partition_column_name": "time_aggregation",
               "subpartition_column_name": "date_time_utc",
               "partition_name_template": "{TABLE_NAME}_{ALL_PART_KEY}",
               "subpartition_name_template": "{PARTITION_NAME}_{SUBPART_KEY}",
               "subpartition_date_format": "%Y_%m_%d",
               "subpartition_relative_delta_kv": {"days": 1},
               "subpartition_date_retention_relative_delta_kv": {"months": 13}
               },
        "qh": {"future_relative_periods": 4,
               "table_name": "kpi_results",
               "partition_column_name": "time_aggregation",
               "subpartition_column_name": "date_time_utc",
               "partition_name_template": "{TABLE_NAME}_{ALL_PART_KEY}",
               "subpartition_name_template": "{PARTITION_NAME}_{SUBPART_KEY}",
               "subpartition_date_format": "%Y_%m_%d",
               "subpartition_relative_delta_kv": {"days": 1},
               "subpartition_date_retention_relative_delta_kv": {"months": 13}
               },
        "hr": {"future_relative_periods": 4,
               "table_name": "kpi_results",
               "partition_column_name": "time_aggregation",
               "subpartition_column_name": "date_time_utc",
               "partition_name_template": "{TABLE_NAME}_{ALL_PART_KEY}",
               "subpartition_name_template": "{PARTITION_NAME}_{SUBPART_KEY}",
               "subpartition_date_format": "%Y_%m_%d",
               "subpartition_relative_delta_kv": {"days": 1},
               "subpartition_date_retention_relative_delta_kv": {"years": 2}
               },
        "dy": {"future_relative_periods": 4,
               "table_name": "kpi_results",
               "partition_column_name": "time_aggregation",
               "subpartition_column_name": "date_time_utc",
               "partition_name_template": "{TABLE_NAME}_{ALL_PART_KEY}",
               "subpartition_name_template": "{PARTITION_NAME}_{SUBPART_KEY}",
               "subpartition_date_format": "%Y_%m_%d",
               "subpartition_relative_delta_kv": {"days": 1},
               "subpartition_date_retention_relative_delta_kv": {"years": 2}
               },
        "iw": {"future_relative_periods": 2,
               "table_name": "kpi_results",
               "partition_column_name": "time_aggregation",
               "subpartition_column_name": "date_time_utc",
               "partition_name_template": "{TABLE_NAME}_{ALL_PART_KEY}",
               "subpartition_name_template": "{PARTITION_NAME}_{SUBPART_KEY}",
               "subpartition_date_format": "%Y_%m_%d",
               "subpartition_relative_delta_kv": {"weeks": 1},
               "subpartition_date_retention_relative_delta_kv": {"years": 2}
               },
        "wk": {"future_relative_periods": 2,
               "table_name": "kpi_results",
               "partition_column_name": "time_aggregation",
               "subpartition_column_name": "date_time_utc",
               "partition_name_template": "{TABLE_NAME}_{ALL_PART_KEY}",
               "subpartition_name_template": "{PARTITION_NAME}_{SUBPART_KEY}",
               "subpartition_date_format": "%Y_%m_%d",
               "subpartition_relative_delta_kv": {"weeks": 1},
               "subpartition_date_retention_relative_delta_kv": {"years": 2}
               },
        "mo": {"future_relative_periods": 2,
               "table_name": "kpi_results",
               "partition_column_name": "time_aggregation",
               "subpartition_column_name": "date_time_utc",
               "partition_name_template": "{TABLE_NAME}_{ALL_PART_KEY}",
               "subpartition_name_template": "{PARTITION_NAME}_{SUBPART_KEY}",
               "subpartition_date_format": "%Y_%m_%d",
               "subpartition_relative_delta_kv": {"months": 1},
               "subpartition_date_retention_relative_delta_kv": {"years": 4}
               },
        "yr": {"future_relative_periods": 2,
               "table_name": "kpi_results",
               "partition_column_name": "time_aggregation",
               "subpartition_column_name": "date_time_utc",
               "partition_name_template": "{TABLE_NAME}_{ALL_PART_KEY}",
               "subpartition_name_template": "{PARTITION_NAME}_{SUBPART_KEY}",
               "subpartition_date_format": "%Y_%m_%d",
               "subpartition_relative_delta_kv": {"years": 1},
               "subpartition_date_retention_relative_delta_kv": {"years": 4}
               }

    }

    def __init__(self, partition_value: Union[str],
                 sqlalchemy_db_instance: SQLAlchemy = None,
                 subpartition_value: datetime = None,
                 starting_date_time: datetime = None,
                 number_of_days: Union[float, int, str, dict, None] = None,
                 table_name: str = None,
                 partition_column_name: str = None,
                 subpartition_column_name: str = None,
                 partition_name_template: str = None,
                 subpartition_name_template: str = None,
                 partition_date_format: str = None,
                 subpartition_date_format: str = None,
                 partition_relative_delta_kv: Union[str, dict, None] = None,
                 subpartition_relative_delta_kv: Union[str, dict, None] = None,
                 partition_date_retention_relative_delta_kv: Union[str, dict, None] = None,
                 subpartition_date_retention_relative_delta_kv: Union[str, dict, None] = None,
                 all_parameters: Union[str, dict, None] = None,
                 partition_timeout_ms: int = None,
                 log_entry_key: str = None):
        """
        :param partition_value
        :param sqlalchemy_db_instance
        :param subpartition_value
        :param starting_date_time
        :param number_of_days - could be float/int/str or future will be dict representing relativedelta kv
        :param table_name
        :param partition_column_name
        :param subpartition_column_name
        :param partition_name_template
        :param subpartition_name_template
        :param partition_date_format
        :param subpartition_date_format
        :param partition_relative_delta_kv
        :param subpartition_relative_delta_kv
        :param partition_date_retention_relative_delta_kv
        :param subpartition_date_retention_relative_delta_kv
        :param all_parameters
        :param partition_timeout_ms
        :param log_entry_key
        
        :notes  Any params specifically provided will override the default as well as override any values provided in the all_parameters
        """
        self.db = sqlalchemy_db_instance
        if self.db is not None:
            self._dialect = self.db.engine.dialect.name
        else:
            self._dialect = "NA"
        self._starting_date_time = starting_date_time
        self._partition_value = partition_value
        if isinstance(partition_value, str):
            self._partition_value = partition_value.lower()
        self._subpartition_value = subpartition_value
        if isinstance(subpartition_value, str):
            self._subpartition_value = subpartition_value.lower()
        self._log_entry_key = log_entry_key
        self._table_name = table_name
        self._partition_column_name = partition_column_name
        self._subpartition_column_name = subpartition_column_name
        self._partition_name_template = partition_name_template
        self._subpartition_name_template = subpartition_name_template
        self._partition_date_format = partition_date_format
        self._subpartition_date_format = subpartition_date_format
        self._partition_relative_delta_kv = None
        if isinstance(partition_relative_delta_kv, str):
            try:
                self._partition_relative_delta_kv = json.loads(partition_relative_delta_kv)
            except json.decoder.JSONDecodeError:
                logger.debug(
                    f"{log_entry_key} JSON decode error parsing partition_relative_delta_kv: {partition_relative_delta_kv}")
        elif isinstance(partition_relative_delta_kv, dict):
            self._partition_relative_delta_kv = partition_relative_delta_kv
        self._subpartition_relative_delta_kv = None
        if isinstance(subpartition_relative_delta_kv, str):
            try:
                self._subpartition_relative_delta_kv = json.loads(subpartition_relative_delta_kv)
            except json.decoder.JSONDecodeError:
                logger.debug(
                    f"{log_entry_key} JSON decode error parsing subpartition_relative_delta_kv: {subpartition_relative_delta_kv}")
        elif isinstance(subpartition_relative_delta_kv, dict):
            self._subpartition_relative_delta_kv = subpartition_relative_delta_kv
        self._partition_date_retention_relative_delta_kv = None
        if isinstance(partition_date_retention_relative_delta_kv, str):
            try:
                self._partition_date_retention_relative_delta_kv = json.loads(
                    partition_date_retention_relative_delta_kv)
            except json.decoder.JSONDecodeError:
                logger.debug(
                    f"{log_entry_key} JSON decode error parsing partition_date_retention_relative_delta_kv: {partition_date_retention_relative_delta_kv}")
        elif isinstance(partition_date_retention_relative_delta_kv, dict):
            self._partition_date_retention_relative_delta_kv = partition_date_retention_relative_delta_kv
        self._subpartition_date_retention_relative_delta_kv = None
        if isinstance(subpartition_date_retention_relative_delta_kv, str):
            try:
                self._subpartition_date_retention_relative_delta_kv = json.loads(
                    subpartition_date_retention_relative_delta_kv)
            except json.decoder.JSONDecodeError:
                logger.debug(
                    f"{log_entry_key} JSON decode error parsing subpartition_date_retention_relative_delta_kv: {subpartition_date_retention_relative_delta_kv}")
        elif isinstance(subpartition_date_retention_relative_delta_kv, dict):
            self._subpartition_date_retention_relative_delta_kv = subpartition_date_retention_relative_delta_kv
        if all_parameters is None:
            self._all_parameters = Partition._DEFAULT_ALL_PARAMETERS
        elif isinstance(all_parameters, dict):
            self._all_parameters = all_parameters
        elif isinstance(all_parameters, str):
            try:
                self._all_parameters = json.loads(all_parameters)
            except json.decoder.JSONDecodeError:
                logger.debug(f"{log_entry_key} JSON decode error parsing all_parameters: {all_parameters}")
                self.all_parameters = Partition._DEFAULT_ALL_PARAMETERS
        self._future_relative_periods = None
        self._future_relative_delta = None
        if isinstance(number_of_days, dict):
            try:
                self._future_relative_delta = relativedelta(**number_of_days)
            except (TypeError, ValueError):
                logger.error(
                    f"{log_entry_key} Error parsing number_of_days:{number_of_days} as relativedelta(**number_of_days")
                pass
        elif number_of_days is None:
            logger.error(f"{log_entry_key} Number_of_days cannot be None type")
        elif isinstance(number_of_days, (int, float, str)):
            self._future_relative_periods = float(number_of_days)
            self._future_relative_delta = relativedelta(days=self.future_relative_periods).normalized()
        self._partition_name = None
        self._subpartition_name = None
        self._add_to_date = None
        self.max_future_partition_date = datetime.utcnow() + relativedelta(months=+2)
        self._max_subpartition_date = None
        self._max_partition_date = None
        self.partition_timeout_ms = 30000
        if partition_timeout_ms is not None:
            self.partition_timeout_ms = partition_timeout_ms
        self._parse_all_parameters()

    @property
    def log_entry_key(self) -> Union[None, str]:
        return self._log_entry_key

    @property
    def dialect(self) -> Union[None, str]:
        return self._dialect

    @property
    def starting_date_time(self) -> Union[None, datetime]:
        return self._starting_date_time

    @property
    def partition_value(self) -> Union[None, str, datetime]:
        return self._partition_value

    @property
    def subpartition_value(self) -> Union[None, str, datetime]:
        return self._subpartition_value

    @property
    def table_name(self) -> Union[None, str]:
        return self._table_name

    @property
    def partition_name(self) -> Union[None, str]:
        return self._partition_name

    @property
    def subpartition_name(self) -> Union[None, str]:
        return self._subpartition_name

    @property
    def future_relative_periods(self) -> Union[None, int]:
        return int(self._future_relative_periods)

    @property
    def add_to_date(self) -> Union[None, relativedelta]:
        return self._add_to_date

    @property
    def future_relative_delta(self) -> Union[None, relativedelta]:
        return self._future_relative_delta

    @property
    def subpartition_relative_delta(self) -> Union[None, relativedelta]:
        return relativedelta(**self._subpartition_relative_delta_kv)

    @property
    def partition_relative_delta(self) -> Union[None, relativedelta]:
        return relativedelta(**self._partition_relative_delta_kv)

    @property
    def subpartition_date_retention_relative_delta(self) -> Union[None, relativedelta]:
        return relativedelta(**self._subpartition_date_retention_relative_delta_kv)

    @property
    def partition_date_retention_relative_delta(self) -> Union[None, relativedelta]:
        return relativedelta(**self._partition_date_retention_relative_delta_kv)

    @property
    def max_subpartition_date(self) -> Union[None, datetime]:
        if self._max_subpartition_date is None:
            self._max_subpartition_date = self.get_max_subpartition_date()
        return self._max_subpartition_date

    @property
    def max_partition_date(self) -> Union[None, datetime]:
        if self._max_partition_date is None:
            self._max_partition_date = self.get_max_partition_date
            if self._max_partition_date is None:
                half_retention = ceil(self.partition_relative_delta.days/2)
                self._max_partition_date = self.trunc_date(datetime.utcnow()) - relativedelta(months=1)
        return self._max_partition_date
    
    @property
    def logger(self) -> logging.Logger:
        """A standard Python :class:`~logging.Logger` for the app, with
        the same name as :attr:`name`.

        In debug mode, the logger's :attr:`~logging.Logger.level` will
        be set to :data:`~logging.DEBUG`.

        If there are no handlers configured, a default handler will be
        added. See :doc:`/logging` for more information.

        .. templated from flask (I think : DBA 2023-08-04)

        .. versionchanged:: 1.1.0
            The logger takes the same name as :attr:`name` rather than
            hard-coding ``"flask.app"``.

        .. versionchanged:: 1.0.0
            Behavior was simplified. The logger is always named
            ``"flask.app"``. The level is only set during configuration,
            it doesn't check ``app.debug`` each time. Only one format is
            used, not different ones depending on ``app.debug``. No
            handlers are removed, and a handler is only added if no
            handlers are already configured.

        .. versionadded:: 0.3
        """
        return create_logger(self)

    def _parse_all_parameters(self):
        """
        Parse the all_parameters dictionary object into separate class attribute datastructures
        :return: Nothing
        """
        parameters = self._all_parameters.get(self.partition_value)
        if self._partition_name_template is None:
            self._partition_name_template = parameters.get("partition_name_template")
        if self._partition_date_format is None:
            self._partition_date_format = parameters.get("partition_date_format")
        if self._partition_relative_delta_kv is None:
            self._partition_relative_delta_kv = parameters.get("partition_relative_delta_kv")
        if self._partition_date_retention_relative_delta_kv is None:
            self._partition_date_retention_relative_delta_kv = parameters.get("partition_date_retention_relative_delta_kv")
        if self._partition_column_name is None:
            self._partition_column_name = parameters.get("partition_column_name")
        if self._partition_date_format is None:
            if self._partition_name_template is not None:
                self._partition_name = self._partition_name_template.format(TABLE_NAME=self.table_name,
                                                                            ALL_PART_KEY=self.partition_value)
        if self._subpartition_name_template is None:
            self._subpartition_name_template = parameters.get("subpartition_name_template")
        if self._subpartition_date_format is None:
            self._subpartition_date_format = parameters.get("subpartition_date_format")
        if self._subpartition_relative_delta_kv is None:
            self._subpartition_relative_delta_kv = parameters.get("subpartition_relative_delta_kv")
        if self._subpartition_date_retention_relative_delta_kv is None:
            self._subpartition_date_retention_relative_delta_kv = parameters.get("subpartition_date_retention_relative_delta_kv")
        if self._subpartition_column_name is None:
            self._subpartition_column_name = parameters.get("subpartition_column_name")

    def trunc_date(self, date_val: datetime) -> Union[datetime, None]:
        """

        :param date_val:
        :return:
        """
        trunc_type = self.partition_value.lower()
        dt_return = None
        if trunc_type.lower() == 'iw':
            cal = date_val.isocalendar()
            str_iso_wk = f"{cal[0]}-{str(cal[1]).zfill(2)}-1"
            dt_return = datetime.strptime(str_iso_wk, '%G-%V-%u')
        elif trunc_type == 'wk':
            cal = date_val.strftime('%Y-%U-1')
            dt_return = datetime.strptime(cal, '%Y-%U-%w')
        elif trunc_type in ('dy', '1m', '5m', 'qh', 'hr'):
            cal = date_val.strftime('%Y-%m-%d')
            dt_return = datetime.strptime(cal, '%Y-%m-%d')
        elif trunc_type == 'mo':
            cal = date_val.strftime('%Y-%m-01')
            dt_return = datetime.strptime(cal, '%Y-%m-%d')
        elif trunc_type == 'yr':
            cal = date_val.strftime('%Y-01-01')
            dt_return = datetime.strptime(cal, '%Y-%m-%d')
        return dt_return

    def create_subpartition_name(self, new_subpart_value: Union[str, datetime, None]):
        """

        :param new_subpart_value:
        :return: N/A Sets instance :class attr: 'subpartition_table_name'
        """
        self._add_to_date = relativedelta(**self._subpartition_relative_delta_kv)
        if isinstance(new_subpart_value, datetime):
            subpartition_level_name = new_subpart_value.strftime(self._subpartition_date_format)
        else:
            subpartition_level_name = new_subpart_value
        if self._subpartition_name_template is not None:
            self._subpartition_name = self._subpartition_name_template.format(PARTITION_NAME=self.partition_name,
                                                                              SUBPART_KEY=subpartition_level_name)

    def get_max_subpartition_date(self) -> Union[None, datetime]:
        """

        :return:
        """
        values = None
        if self.db is not None:
            if 'oracle' in self.dialect:
                try:
                    with self.db.engine.connect() as db_conn:
                        qry = f"select max(replace(subpartition_name,partition_name||'_','')) subpartdate from sys.all_tab_subpartitions where partition_name = '{self.partition_name}'"
                        result = db_conn.execute(text(qry))
                        value = result.fetchall()[0].subpartdate
                        values = datetime.strptime(value, self._subpartition_date_format)
                except (ProgrammingError, OperationalError,  DatabaseError) as err:
                    logger.error(f"Error running query {qry}\n\t {err}= {type(err)}")
        return values

    def subpartition_exists(self) -> bool:
        """

        :return:
        """
        b_exists = False
        oracle_qry = f"select subpartition_name from sys.all_tab_subpartitions where subpartition_name = '{self.subpartition_name}'"
        if self.db is not None:
            if 'oracle' in self.dialect:
                with self.db.engine.connect() as db_conn:
                    result = db_conn.execute(text(oracle_qry))
                    if result.first() is not None:
                        b_exists = True
            elif 'postgres' in self.dialect or 'psycopg2' in self.dialect:
                b_exists = self.db.engine.has_table(self.subpartition_name)
            else:
                logger.error(f"No implementation for dialect {self.dialect}")
        else:
            logger.info(
                f"""Oracle statement to execute would be: {oracle_qry} """)

        return b_exists

    def get_max_partition_date(self) -> Union[None, datetime]:
        """
        :return:
        """
        values = None
        if self._partition_date_format is None:
            if self.db is not None:
                if 'oracle' in self.dialect:
                    try:
                        with self.db.engine.connect() as db_conn:
                            qry = f"select max(replace(partition_name,table_name||'_','')) partdate from sys.all_tab_partitions where partition_name = '{self.table_name}'"
                            result = db_conn.execute(text(qry))
                            value = result.fetchall()[0].partdate
                            values = datetime.strptime(value, self._partition_date_format)
                    except (ProgrammingError, OperationalError,  DatabaseError) as err:
                        logger.error(f"Error running query {qry}\n\t {err}= {type(err)}")
        return values

    def partition_exists(self) -> bool:
        """

        :return:
        """
        # logger.debug(f"KPI Results Partition table tried to find: {self.partition_name}")
        b_exists = False
        oracle_qry = f"select partition_name from sys.all_tab_partitions where partition_name = '{self.partition_name}'"
        if self.db is not None:
            if 'oracle' in self.dialect:
                with self.db.engine.connect() as db_conn:

                    result = db_conn.execute(text(oracle_qry))
                    if result.first() is not None:
                        b_exists = True
            elif 'postgres' in self.dialect or 'psycopg2' in self.dialect:
                b_exists = self.db.engine.has_table(self.partition_name)
            else:
                logger.error(f"No implementation for dialect {self.dialect}")
        else:
            logger.info(
                f"""Oracle statement to execute would be: {oracle_qry} """)

        return b_exists

    def create_sub_partitions(self) -> bool:
        """

        :return:
        """
        if self._subpartition_date_format is not None:
            periods_to_create  = ceil(self.future_relative_periods)
            if self.starting_date_time < self.max_subpartition_date:
                return False
            elif self.starting_date_time > self.max_subpartition_date:
                periods_to_create = self.calculate_num_subpartitions((self.max_subpartition_date-self.starting_date_time).days)
                self._starting_date_time = self.max_subpartition_date

            for i in range(0, periods_to_create):
                date_to_create = self.trunc_date(self.starting_date_time + self.subpartition_relative_delta * i)
                self.create_subpartition_name(date_to_create)
                exists_rc = self.subpartition_exists()
                if not exists_rc and not self.create_sub_partition(date_to_create):
                    return False
        return True

    def create_sub_partition(self, sub_part_date: datetime) -> bool:
        """

        :return:
        """
        if sub_part_date > self.max_future_partition_date:  # INFO:  Do not create partitions beyond the calculated max_future_partition_date
            return True
        # INFO: add check max logic for oracle only - exit if date is less than max_subpart already created otherwise you will get error and proper syntax would require a split and rename more trouble than it is worth!
        from_date_string = sub_part_date.strftime('%Y-%m-%d %H:%M:%S')
        to_date = sub_part_date + self.add_to_date
        to_date_string = to_date.strftime('%Y-%m-%d %H:%M:%S')
        if self.db is not None:
            logger.debug(f"self.dialect:= {self.dialect}")
            if 'oracle' in self.dialect:
                if sub_part_date < self.max_subpartition_date():
                    return True
                ddl = f"ALTER TABLE {self.table_name} MODIFY PARTITION {self.partition_name} add subpartition {self.subpartition_name} values less than (to_date('{to_date_string}'))"
                logger.debug(f"{self.log_entry_key} Create DDL statement: {ddl}")
                with Session(self.db.engine) as session:
                    
                    try:
                        #cursor = session.execute(ddl)
                        logger.debug(f"DDL to execute: {ddl}")
                        #cursor.execute(ddl)
                        #session.commit()
                    except InvalidObjectDefinition or ProgrammingError or OperationalError:
                        logger.exception(
                            f"{self.log_entry_key} Partition could not be created for {self.subpartition_name} with DDL: {ddl}")
                        session.rollback()
                        return False
            elif 'postgres' in self.dialect or 'psycopg2' in self.dialect:
                ddl = f"CREATE TABLE {self.subpartition_name} PARTITION OF {self.partition_name} FOR VALUES FROM('{from_date_string}') TO('{to_date_string}')"
                logger.debug(f"{self.log_entry_key} Create DDL statement: {ddl}")
                with self.db.engine.connect(options=f"-c statement_timeout={self.partition_timeout_ms}") as con:
                    try:
                        cursor = con.cursor
                        cursor.execute(ddl)
                        con.commit()
                    except InvalidObjectDefinition or ProgrammingError or OperationalError:
                        logger.exception(
                            f"{self.log_entry_key} Partition could not be created for {self.subpartition_name} with DDL: {ddl}")
                        con.rollback()
                        return False
            else:
                logger.error(f"No handler implemented for dialect {self.dialect}")
        return True

    def calculate_num_subpartitions(self, days_to_pull: Union[float, str, int]) -> int:
        """
        Given a value that can be converted into a float (i.e. a string, integer, or already given float) that is the
        number of days of KPI data that will be pulled from the data source, calculate the number of partitions needed
        to be created.
        :param:
        :return: Integer
        """
        dtint = 1
        if isinstance(days_to_pull, (float, str, int)):
            ndays_to_pull = float(days_to_pull)
            today = datetime.utcnow().replace(hour=0, minute=0, second=0, microsecond=0)
            tdts = ((today + timedelta(days=ndays_to_pull)) - today).total_seconds()
            tdrs = ((today + self.subpartition_relative_delta) - today).total_seconds()
            dtint = ceil(tdts / tdrs)

        return dtint

    def calculate_num_partitions(self, days_to_pull: Union[float, str, int]) -> int:
        """
        Given a value that can be converted into a float (i.e. a string, integer, or already given float) that is the
        number of days of KPI data that will be pulled from the data source, calculate the number of partitions needed
        to be created.
        :param:
        :return: Integer
        """
        dtint = 1
        if isinstance(days_to_pull, (float, str, int)):
            ndays_to_pull = float(days_to_pull)
            today = datetime.utcnow().replace(hour=0, minute=0, second=0, microsecond=0)
            tdts = ((today + timedelta(days=ndays_to_pull)) - today).total_seconds()
            tdrs = ((today + self.partition_relative_delta) - today).total_seconds()
            dtint = ceil(tdts / tdrs)

        return dtint


def has_level_handler(logger: logging.Logger) -> bool:
    """Check if there is a handler in the logging chain that will handle the
    given logger's :meth:`effective level <~logging.Logger.getEffectiveLevel>`.
    """
    level = logger.getEffectiveLevel()
    current = logger

    while current:
        if any(handler.level <= level for handler in current.handlers):
            return True

        if not current.propagate:
            break

        current = current.parent  # type: ignore

    return False


default_handler = logging.StreamHandler()  # type: ignore
default_handler.setFormatter(
    logging.Formatter('%(asctime)s: %(levelname)s %(module)s|%(funcName)s|%(lineno)d: %(message)s')
)


def create_logger(app: "Partition") -> logging.Logger:
    """Get the Flask app's logger and configure it if needed.

    The logger name will be the same as
    :attr:`app.import_name <flask.Flask.name>`.

    When :attr:`~flask.Flask.debug` is enabled, set the logger level to
    :data:`logging.DEBUG` if it is not set.

    If there is no handler for the logger's effective level, add a
    :class:`~logging.StreamHandler` for
    :func:`~flask.logging.wsgi_errors_stream` with a basic format.
    """
    if not logger.level:
        logger.setLevel(logging.DEBUG)

    if not has_level_handler(logger):
        logger.addHandler(default_handler)

    return logger
