from datetime import datetime, timedelta
from typing import Union
from collections import namedtuple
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
    All implementations of range will use the value used as the highvalue/upperboundary as the value to pass through the appropriate date format to be used in generating the partition/subpartition name.

    Current implementation Only supports the following:
        List/Range (specifically datetime field) Subpartitioning
    Structures in place will ultimately add support for the following:
        Range/Range (specifically date/time fields in both partition and subpartition)
        Range (on datetime field) primary partition


    Initially  Substitution Patterns supported for naming convention
    are limited to TABLE_NAME,PART_KEY,PART_NAME,SUBPART_KEY descriptions as follows:
        TABLE_NAME will substitute the tablename provided into the template
        PART_KEY will attempt to use the provided partition_key if no partition_key is provided AND no partition_date_format is provided the code will not attempt to create partitions.
        PART_DATE will apply the formatted string result of the part_date_format along with any date calculated from input parameters.
        PART_NAME is only available for subpartition name template and will substitute the result of the
            partition_name_template after substitution completion into the subpartition_name_template.
        SUBPART_DATE is only available for subpartition name template and will apply the subpartition_date_format to a
            provided datetime and return the string representation of the provided date to be substituted into the
            subpartition_name_template when specified
        SUBPART_KEY is only available for subpartition name template and a subpartition_key input value must be provided. SUBPART_DATE is mutually EXCLUSIVE with SUBPART_KEY


    
    

    All keys can be provided directly as kwargs evaluate _EXPECTED_KEYS for exact keys and whether they are required/optional.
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

    _EXPECTED_KEYS = {
        "extension_quantity": "Required - unless provided as kwarg",
        "table_name": "Required - unless provided as kwarg",
        "partition_column_name": "Required - unless provided as kwarg",
        "partition_name_template": "Required - unless provided as kwarg",
        "partition_date_format": "Optional - Should not be provided unless partition_column is date/time type ",
        "extension_relative_delta": "Optional - Should not be provided unless partition_column is date/time type ",
        "retention_relative_delta": "Optional - Should not be provided unless partition_column is date/time type ",
        "subpartition_column_name": "Required if table will be using subpartitioning",
        "subpartition_name_template": "Required if table will be using subpartitioning",
        "subpartition_date_format": "Required when subpartition column is date/time type"
    }
    _DEFAULT_ALL_PARAMETERS = {
        "default": {"extension_quantity": 4,
                    "table_name": "kpi_results",
                    "partition_column_name": "date_time_utc",
                    "partition_name_template": "{TABLE_NAME}_{PART_KEY}",
                    "partition_date_format": "%Y_%m_%d",
                    "extension_relative_delta": {"days": 1},
                    "retention_relative_delta": {"days": 180}
                    },
        "1m": {"extension_quantity": 4,
               "table_name": "kpi_results",
               "partition_column_name": "time_aggregation",
               "subpartition_column_name": "date_time_utc",
               "partition_name_template": "{TABLE_NAME}_{PART_KEY}",
               "subpartition_name_template": "{PARTITION_NAME}_{SUBPART_DATE}",
               "subpartition_date_format": "%Y_%m_%d",
               "extension_relative_delta": {"days": 1},
               "retention_relative_delta": {"days": 180}
               },
        "5m": {"extension_quantity": 4,
               "table_name": "kpi_results",
               "partition_column_name": "time_aggregation",
               "subpartition_column_name": "date_time_utc",
               "partition_name_template": "{TABLE_NAME}_{PART_KEY}",
               "subpartition_name_template": "{PARTITION_NAME}_{SUBPART_DATE}",
               "subpartition_date_format": "%Y_%m_%d",
               "extension_relative_delta": {"days": 1},
               "retention_relative_delta": {"months": 13}
               },
        "qh": {"extension_quantity": 4,
               "table_name": "kpi_results",
               "partition_column_name": "time_aggregation",
               "subpartition_column_name": "date_time_utc",
               "partition_name_template": "{TABLE_NAME}_{PART_KEY}",
               "subpartition_name_template": "{PARTITION_NAME}_{SUBPART_DATE}",
               "subpartition_date_format": "%Y_%m_%d",
               "extension_relative_delta": {"days": 1},
               "retention_relative_delta": {"months": 13}
               },
        "hr": {"extension_quantity": 4,
               "table_name": "kpi_results",
               "partition_column_name": "time_aggregation",
               "subpartition_column_name": "date_time_utc",
               "partition_name_template": "{TABLE_NAME}_{PART_KEY}",
               "subpartition_name_template": "{PARTITION_NAME}_{SUBPART_DATE}",
               "subpartition_date_format": "%Y_%m_%d",
               "extension_relative_delta": {"days": 1},
               "retention_relative_delta": {"years": 2}
               },
        "dy": {"extension_quantity": 4,
               "table_name": "kpi_results",
               "partition_column_name": "time_aggregation",
               "subpartition_column_name": "date_time_utc",
               "partition_name_template": "{TABLE_NAME}_{PART_KEY}",
               "subpartition_name_template": "{PARTITION_NAME}_{SUBPART_DATE}",
               "subpartition_date_format": "%Y_%m_%d",
               "extension_relative_delta": {"days": 1},
               "retention_relative_delta": {"years": 2}
               },
        "iw": {"extension_quantity": 2,
               "table_name": "kpi_results",
               "partition_column_name": "time_aggregation",
               "subpartition_column_name": "date_time_utc",
               "partition_name_template": "{TABLE_NAME}_{PART_KEY}",
               "subpartition_name_template": "{PARTITION_NAME}_{SUBPART_DATE}",
               "subpartition_date_format": "%Y_%m_%d",
               "extension_relative_delta": {"weeks": 1},
               "retention_relative_delta": {"years": 2}
               },
        "wk": {"extension_quantity": 2,
               "table_name": "kpi_results",
               "partition_column_name": "time_aggregation",
               "subpartition_column_name": "date_time_utc",
               "partition_name_template": "{TABLE_NAME}_{PART_KEY}",
               "subpartition_name_template": "{PARTITION_NAME}_{SUBPART_DATE}",
               "subpartition_date_format": "%Y_%m_%d",
               "extension_relative_delta": {"weeks": 1},
               "retention_relative_delta": {"years": 2}
               },
        "mo": {"extension_quantity": 2,
               "table_name": "kpi_results",
               "partition_column_name": "time_aggregation",
               "subpartition_column_name": "date_time_utc",
               "partition_name_template": "{TABLE_NAME}_{PART_KEY}",
               "subpartition_name_template": "{PARTITION_NAME}_{SUBPART_DATE}",
               "subpartition_date_format": "%Y_%m_%d",
               "extension_relative_delta": {"months": 1},
               "retention_relative_delta": {"years": 4}
               },
        "yr": {"extension_quantity": 2,
               "table_name": "kpi_results",
               "partition_column_name": "time_aggregation",
               "subpartition_column_name": "date_time_utc",
               "partition_name_template": "{TABLE_NAME}_{PART_KEY}",
               "subpartition_name_template": "{PARTITION_NAME}_{SUBPART_DATE}",
               "subpartition_date_format": "%Y_%m_%d",
               "extension_relative_delta": {"years": 1},
               "retention_relative_delta": {"years": 4}
               }

    }

    def __init__(self,
                 starting_date_time: datetime ,
                 number_of_days: Union[float, int, str, dict],
                 sqlalchemy_db_instance: SQLAlchemy,
                 partition_key: str = None,
                 subpartition_value: datetime = None,
                 table_name: str = None,
                 partition_column_name: str = None,
                 subpartition_column_name: str = None,
                 partition_name_template: str = None,
                 subpartition_name_template: str = None,
                 partition_date_format: str = None,
                 subpartition_date_format: str = None,
                 extension_relative_delta: Union[str, dict, None] = None,
                 retention_relative_delta: Union[str, dict, None] = None,
                 all_parameters: Union[str, dict, None] = None,
                 partition_timeout_ms: int = None,
                 log_entry_key: str = None):
        """
        :param starting_date_time - REQUIRED Parameter - Exit gracefully if not provided
        :param number_of_days - could be float/int/str or future will be dict representing relativedelta kv -
                                REQUIRED Parameter - Exit gracefully if not provided
        :param partition_key
        :param sqlalchemy_db_instance
        :param subpartition_value
        :param table_name
        :param partition_column_name
        :param subpartition_column_name
        :param partition_name_template
        :param subpartition_name_template
        :param partition_date_format
        :param subpartition_date_format
        :param extension_relative_delta - represents the interval between timestamp based partitions
        :param retention_relative_delta - represents the relative delta to compare to current date/time to apply in retention drop method
        :param all_parameters - dictionary which overrides the "constant" _DEFAULT_ALL_PARAMETERS - keys within the primary key are expected to match.
        :param partition_timeout_ms - postgres parameter to avoid getting "stuck" due to potential table locks when adding partitions
        :param log_entry_key
        
        :notes  Any params specifically provided will override the default as well as override any values provided in the all_parameters
        """
        self.db = sqlalchemy_db_instance
        if self.db is not None:
            self._dialect = self.db.engine.dialect.name
        else:
            self._dialect = "NA"
        self._starting_date_time = starting_date_time
        self._number_of_days: Union[float, None] = None  # Set to None - evaluate input to force to float
        self._partition_key = partition_key
        self._subpartition_value = subpartition_value
        self._log_entry_key = log_entry_key
        self._table_name = table_name
        self._partition_column_name = partition_column_name
        self._subpartition_column_name = subpartition_column_name
        self._partition_name_template = partition_name_template
        self._subpartition_name_template = subpartition_name_template
        self._partition_date_format = partition_date_format
        self._subpartition_date_format = subpartition_date_format
        self._extension_relative_delta: Union[relativedelta, None] = None
        if isinstance(extension_relative_delta, str):
            try:
                self._extension_relative_delta = relativedelta(**json.loads(extension_relative_delta))
            except json.decoder.JSONDecodeError:
                logger.debug(
                    f"{log_entry_key} JSON decode error parsing extension_relative_delta: {extension_relative_delta}")
        elif isinstance(extension_relative_delta, dict):
            self._extension_relative_delta = relativedelta(**extension_relative_delta)
        self._retention_relative_delta: Union[relativedelta, None] = None
        if isinstance(retention_relative_delta, str):
            try:
                self._retention_relative_delta = relativedelta(**json.loads(
                    retention_relative_delta))
            except json.decoder.JSONDecodeError:
                logger.debug(
                    f"{log_entry_key} JSON decode error parsing retention_relative_delta: {retention_relative_delta}")
        elif isinstance(retention_relative_delta, dict):
            self._retention_relative_delta = relativedelta(**retention_relative_delta)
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
        self._extension_quantity = None
        self._number_of_days_relative_delta = None
        if isinstance(number_of_days, dict):
            try:
                self._number_of_days_relative_delta = relativedelta(**number_of_days)
            except (TypeError, ValueError):
                logger.error(
                    f"{log_entry_key} Error parsing number_of_days:{number_of_days} as relativedelta(**number_of_days")
                pass
            today = datetime.utcnow().replace(hour=0, minute=0, second=0, microsecond=0)
            self._number_of_days = ((today + self._number_of_days_relative_delta) - today).total_seconds() / 60.0/60.0/24.0

        elif isinstance(number_of_days, (int, float, str)):
            self._number_of_days = float(number_of_days)
            if self._number_of_days_relative_delta is None:
                self._number_of_days_relative_delta = relativedelta(days=self.number_of_days)
        else:
            logger.error(f"{log_entry_key} number_of_days parameter {number_of_days} is not valid type")
        pass
        self._partition_name = None
        self._subpartition_name = None
        self._max_future_partition_date = self.partitioning_trunc_date(datetime.utcnow()) + relativedelta(months=+2)
        self._max_future_subpartition_date = self.partitioning_trunc_date(datetime.utcnow()) + relativedelta(months=2)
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
    def number_of_days(self) -> Union[None, float]:
        return self._number_of_days

    @property
    def partition_key(self) -> Union[None, str, datetime]:
        return self._partition_key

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
    def partition_date_format(self)-> Union[None,str]:
        return self._partition_date_format

    @property
    def subpartition_name(self) -> Union[None, str]:
        return self._subpartition_name

    @property
    def subpartition_date_format(self) -> Union[None,str]:
        return self._subpartition_date_format

    @property
    def extension_quantity(self) -> Union[None, int]:
        return int(self._extension_quantity)

    @property
    def subpartition_relative_delta(self) -> Union[None, relativedelta]:
        return self._extension_relative_delta

    @property
    def partition_relative_delta(self) -> Union[None, relativedelta]:
        return self._extension_relative_delta

    @property
    def subpartition_date_retention_relative_delta(self) -> Union[None, relativedelta]:
        return self._retention_relative_delta

    @property
    def partition_date_retention_relative_delta(self) -> Union[None, relativedelta]:
        return self._retention_relative_delta

    @property
    def max_subpartition_date(self) -> Union[None, datetime]:
        if self._max_subpartition_date is None:
            self._max_subpartition_date = self.get_max_subpartition_date()
            if self._max_subpartition_date is None:
                half_retention = ceil(self.subpartition_date_retention_relative_delta.days/2)
                self._max_partition_date = (self.partitioning_trunc_date(datetime.utcnow()) - half_retention)
        return self._max_subpartition_date

    @property
    def max_partition_date(self) -> Union[None, datetime]:
        if self._max_partition_date is None:
            self._max_partition_date = self.get_max_partition_date
            if self._max_partition_date is None:
                half_retention = ceil(self.partition_date_retention_relative_delta.days/2)
                self._max_partition_date = self.partitioning_trunc_date(datetime.utcnow()) - half_retention
        return self._max_partition_date
    
    @property
    def partition_retention_date(self) -> Union[None, datetime]:
        if self.partition_date_retention_relative_delta is not None:
            return self.partitioning_trunc_date(datetime.utcnow()) - self.partition_date_retention_relative_delta
        else:
            return self.partition_date_retention_relative_delta

    @property
    def subpartition_retention_date(self) -> Union[None, datetime]:
        if self.subpartition_date_retention_relative_delta is not None:
            return self.partitioning_trunc_date(datetime.utcnow()) - self.subpartition_date_retention_relative_delta
        else:
            return self.subpartition_date_retention_relative_delta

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
        parameters = self._all_parameters.get(self.partition_key)
        if self._partition_name_template is None:
            self._partition_name_template = parameters.get("partition_name_template")
        if self._partition_date_format is None:
            self._partition_date_format = parameters.get("partition_date_format")
        if self._extension_relative_delta is None:
            self._extension_relative_delta = parameters.get("extension_relative_delta")
        if self._retention_relative_delta is None:
            self._retention_relative_delta = parameters.get("retention_relative_delta")
        if self._partition_column_name is None:
            self._partition_column_name = parameters.get("partition_column_name")
        if self._partition_date_format is None:
            if self._partition_name_template is not None:
                self._partition_name = self._partition_name_template.format(TABLE_NAME=self.table_name,
                                                                            PART_KEY=self.partition_key)
        if self._subpartition_name_template is None:
            self._subpartition_name_template = parameters.get("subpartition_name_template")
        if self._subpartition_date_format is None:
            self._subpartition_date_format = parameters.get("subpartition_date_format")
        if self._extension_relative_delta is None:
            self._extension_relative_delta = parameters.get("extension_relative_delta")
        if self._retention_relative_delta is None:
            self._retention_relative_delta = parameters.get("retention_relative_delta")
        if self._subpartition_column_name is None:
            self._subpartition_column_name = parameters.get("subpartition_column_name")

    def trunc_date(self, date_val: datetime, truncate_type: Union[str, None]) -> Union[datetime, None]:
        """
        Method currently assumes predetermined trunc_type value that are "known" to have a specific signature
        and boundary for how to identify the correct start point for that boundary
        :param truncate_type:
        :param date_val:
        :return:
        """
        if truncate_type is None:
            trunc_type = self.partition_key
        else:
            trunc_type = truncate_type
        dt_return = None
        if trunc_type in ('iw', 'IW'):
            cal = date_val.isocalendar()
            str_iso_wk = f"{cal[0]}-{str(cal[1]).zfill(2)}-1"
            dt_return = datetime.strptime(str_iso_wk, '%G-%V-%u')
        elif trunc_type in ('wk', 'WK', 'WW', 'ww'):
            cal = date_val.strftime('%Y-%U-1')
            dt_return = datetime.strptime(cal, '%Y-%U-%w')
        elif trunc_type in ('1m', 'mi', 'MI', '1M', 'm1', 'M1', '%M'):
            dt_return = date_val.replace(second=0, microsecond=0)
        elif trunc_type in ('dy', 'dd', 'DD', 'DY', '%d'):
            cal = date_val.strftime('%Y-%m-%d')
            dt_return = datetime.strptime(cal, '%Y-%m-%d')
        elif trunc_type in ('hr', 'hh', 'HH', 'HR', '%H'):
            cal = date_val.strftime('%Y-%m-%d %H:00:00')
            dt_return = datetime.strptime(cal, '%Y-%m-%d %H:%M:%S')
        elif trunc_type in ('5m', 'm5', 'th', '5M', 'M5', 'TH'):
            dt_return = date_val.replace(second=0, microsecond=0, minute=(date_val.minute // 5 * 5))
        elif trunc_type in ('QH', 'qh', 'm15', 'M15'):
            dt_return = date_val.replace(second=0, microsecond=0, minute=(date_val.minute // 15 * 15))
        elif trunc_type in ('mo', 'MO', 'mm','MM', '%m'):
            cal = date_val.strftime('%Y-%m-01')
            dt_return = datetime.strptime(cal, '%Y-%m-%d')
        elif trunc_type == 'yr':
            cal = date_val.strftime('%Y-01-01')
            dt_return = datetime.strptime(cal, '%Y-%m-%d')
        return dt_return

    def partitioning_trunc_date(self, date_val: datetime) -> Union[None, datetime]:
        """

        :param date_val:
        :return:
        """
        if self.partition_key in ('1m', '5m', 'qh',' hr', 'dy'):
            return self.trunc_date(date_val, 'dy')
        else:
            return self.trunc_date(date_val)

    def create_subpartition_name(self, new_subpart_value: Union[str, datetime, None]):
        """

        :param new_subpart_value:
        :return: N/A Sets instance :class attr: 'subpartition_table_name'
        """
        if isinstance(new_subpart_value, datetime):
            subpartition_level_name = new_subpart_value.strftime(self._subpartition_date_format)
        else:
            subpartition_level_name = new_subpart_value
        if self._subpartition_name_template is not None:
            self._subpartition_name = self._subpartition_name_template.format(PARTITION_NAME=self.partition_name,
                                                                              SUBPART_KEY=subpartition_level_name)

    def get_max_subpartition_date(self) -> namedtuple:
        """

        :return:
        """
        partition_resp_tuple = namedtuple("PartitionResp", ["return_code", "value", "err", "msg"])
        values = None
        return_code = False
        err = None
        msg = None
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
                    return partition_resp_tuple(False, values, err, f"Error running query {qry}\n\t {err}= {type(err)}")
            elif 'postgres' in self.dialect or 'psycopg2' in self.dialect:
                try:
                    with self.db.engine.connect() as db_conn:
                        qry = f"select max(replace(subpartition_name,partition_name||'_','')) subpartdate from sys.all_tab_subpartitions where partition_name = '{self.partition_name}'"
                        result = db_conn.execute(text(qry))
                        value = result.fetchall()[0].subpartdate
                        values = datetime.strptime(value, self._subpartition_date_format)
                except (ProgrammingError, OperationalError,  DatabaseError) as err:
                    logger.error(f"Error running query {qry}\n\t {err}= {type(err)}")
                    return partition_resp_tuple(False, values, err, f"Error running query {qry}\n\t {err}= {type(err)}")
            else:
                logger.error(f"No implementation for dialect {self.dialect}")
                return partition_resp_tuple(False, False, err, f"No implementation for dialect {self.dialect}")
        return partition_resp_tuple(True, values, err, msg)

    def subpartition_exists(self) -> namedtuple:
        """

        :return:
        """
        partition_resp_tuple = namedtuple("PartitionResp", ["return_code", "value", "err", "msg"])
        b_exists = False
        err = None
        msg = None
        oracle_qry = f"select subpartition_name from sys.all_tab_subpartitions where subpartition_name = '{self.subpartition_name}'"
        if self.db is not None:
            if 'oracle' in self.dialect:
                try:
                    with self.db.engine.connect() as db_conn:
                        result = db_conn.execute(text(oracle_qry))
                        if result.first() is not None:
                            b_exists = True
                except (DatabaseError, ProgrammingError, OperationalError) as err:
                    logger.error(f"Error running query {oracle_qry}\n\t {err}= {type(err)}")
                    return(False, b_exists, err, msg)
            elif 'postgres' in self.dialect or 'psycopg2' in self.dialect:
                try:
                    b_exists = self.db.engine.has_table(self.subpartition_name)
                except (DatabaseError, ProgrammingError, OperationalError) as err:
                    logger.error(f"Error finding  {self.subpartition_name}\n\t {err}= {type(err)}")
                    return(False, b_exists, err, msg)
            else:
                logger.error(f"No implementation for dialect {self.dialect}")
        else:
            logger.info(
                f"""Oracle statement to execute would be: {oracle_qry} """)

        return partition_resp_tuple(True, b_exists, err, msg)

    def get_max_partition_date(self) -> namedtuple:
        """
        :return:
        """
        values = None
        err = None
        msg = None
        partition_resp_tuple = namedtuple("PartitionResp", ["return_code", "value", "err", "msg"])
        if self._partition_date_format is None:
            if self.db is not None:
                if 'oracle' in self.dialect:
                    try:
                        with self.db.engine.connect() as db_conn:
                            qry = f"select max(replace(partition_name,table_name||'_','')) partdate from sys.all_tab_partitions where table_name = '{self.table_name}'"
                            result = db_conn.execute(text(qry))
                            value = result.fetchall()[0].partdate
                            values = datetime.strptime(value, self.partition_date_format)
                    except (ProgrammingError, OperationalError,  DatabaseError) as err:
                        logger.error(f"Error running query {qry}\n\t {err}= {type(err)}")
                elif 'postgres' in self.dialect or 'psycopg2' in self.dialect:
                    try:
                        with self.db.engine.connect() as db_conn:
                            qry = f"select max(replace(partition_name,table_name||'_','')) partdate from sys.all_tab_partitions where table_name = '{self.table_name}'"
                            result = db_conn.execute(text(qry))
                            value = result.fetchall()[0].partdate
                            values = datetime.strptime(value, self.partition_date_format)
                    except (ProgrammingError, OperationalError,  DatabaseError) as err:
                        logger.error(f"Error running query {qry}\n\t {err}= {type(err)}")
                        return partition_resp_tuple(False, values, err, f"Error running query {qry}\n\t {err}= {type(err)}")
                else:
                    logger.error(f"No implementation for dialect {self.dialect}")
                    return partition_resp_tuple(False, False, err, f"No implementation for dialect {self.dialect}")
        return partition_resp_tuple(True, values, err, msg)

    def partition_exists(self) -> namedtuple:
        """

        :return:
        """
        # logger.debug(f"KPI Results Partition table tried to find: {self.partition_name}")
        partition_resp_tuple = namedtuple("PartitionResp", ["return_code", "value", "err", "msg"])
        b_exists = False
        err = None
        msg = None
        oracle_qry = f"select partition_name from sys.all_tab_partitions where partition_name = '{self.partition_name}'"
        if self.db is not None:
            if 'oracle' in self.dialect:
                try:
                    with self.db.engine.connect() as db_conn:
                        result = db_conn.execute(text(oracle_qry))
                        if result.first() is not None:
                            b_exists = True
                except (DatabaseError, ProgrammingError, OperationalError) as err:
                    msg = f"Error running query {oracle_qry}\n\t {err}= {type(err)}"
                    logger.error(msg)
                    return(False, b_exists, err, msg)
            elif 'postgres' in self.dialect or 'psycopg2' in self.dialect:
                try:
                    b_exists = self.db.engine.has_table(self.partition_name)
                except (DatabaseError, ProgrammingError, OperationalError) as err:
                    msg = f"Error finding  {self.partition_name}\n\t {err}= {type(err)}"
                    logger.error(msg)
                    return(False, b_exists, err, msg)
            else:
                msg = f"No implementation for dialect {self.dialect}"
                logger.error(msg)
        else:
            logger.info(
                f"""Oracle statement to execute would be: {oracle_qry} """)

        return partition_resp_tuple(True, b_exists, err, msg)

    def create_sub_partitions(self) -> namedtuple:
        """

        :return:
        """
        partition_resp_tuple = namedtuple("PartitionResp", ["return_code", "value", "err", "msg"])
        err = None
        msg = None
        if self._subpartition_date_format is not None:
            periods_to_create = ceil(self.extension_quantity)
            if self.starting_date_time <= self.max_subpartition_date:  ## more conditions required
                return partition_resp_tuple(True, True, err, f'Partition should already exist for {self.partition_name} ')
            elif self.starting_date_time > self.max_subpartition_date:
                periods_to_create = self.calculate_num_subpartitions((self.max_subpartition_date-self.starting_date_time).days)
                self._starting_date_time = self.max_subpartition_date

            for i in range(0, periods_to_create):
                date_to_create = self.trunc_date(self.starting_date_time + self.subpartition_relative_delta * i)
                self.create_subpartition_name(date_to_create)
                exists_rc = self.subpartition_exists().return_code
                if not exists_rc:
                    return self.create_sub_partition(date_to_create)
        return True

    def create_sub_partition(self, sub_part_date: datetime) -> bool:
        """

        :return:
        """
        if sub_part_date > self.max_future_partition_date:  # INFO:  Do not create partitions beyond the calculated max_future_partition_date
            return True
        # INFO: add check max logic for oracle only - exit if date is less than max_subpart already created otherwise you will get error and proper syntax would require a split and rename more trouble than it is worth!
        from_date_string = sub_part_date.strftime('%Y-%m-%d %H:%M:%S')
        to_date = sub_part_date + self.extension_relative_delta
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
        number of days of data that will be pulled from the data source, calculate the number of partitions needed
        to be created to ensure partitions exist for all possible datese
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
