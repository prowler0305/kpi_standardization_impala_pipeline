from datetime import datetime, timedelta
from typing import Union

import psycopg2
import sqlalchemy
from dateutil.relativedelta import relativedelta
from flask import current_app as adp_pipeline_app
from flask_sqlalchemy import SQLAlchemy
from psycopg2 import ProgrammingError, OperationalError
from psycopg2 import errors
InvalidObjectDefinition = errors.lookup('42P17')


class Partition(object):
    """
    Encapsulates the interaction with the Pipelines internal database that holds the curated results in order to create
    the partitions needed to hold the curated results.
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

    def __init__(self, sqlalchemy_db_instance: SQLAlchemy, time_agg: str, starting_date_time: datetime,
                 num_of_days: Union[str, float, int], log_entry_key: str):
        """

        :param sqlalchemy_db_instance:
        :param time_agg:
        :param starting_date_time:
        :param num_of_days:
        """
        self.starting_date_time = starting_date_time
        self.time_agg = time_agg.lower()
        self._log_entry_key = log_entry_key
        # INFO: Add to ensure range inclusion of stopping number
        self.num_of_partitions = self.calculate_num_partitions(
            num_of_days) if num_of_days is not None else self.calculate_num_partitions(
            Partition._TIME_AGG_DENOMINATORS.get(self.time_agg))
        self.db = sqlalchemy_db_instance
        self.sub_part_tbl_name = None
        self.add_to_date = None
        # This should instead force caller to pass full parent table name later.
        self.parent_table_name = f"kpi_results_{self.time_agg}"
        self.max_partition_date = datetime.utcnow()+relativedelta(months=+1)
    
    @property
    def log_entry_key(self) -> Union[None,str]:
        return self._log_entry_key
        

    def create_sub_part_tble_name(self, date_time):
        """

        :return: N/A Sets instance :class attr: 'sub_part_tbl_name'
        """
        if self.time_agg in ("1m", "5m", "qh", "hr"):
            sub_part_level_name = date_time.strftime('%Y_%m_%d')
            self.add_to_date = relativedelta(days=1)
        elif self.time_agg in ("dy", "iw", "wk", "mo"):
            sub_part_level_name = date_time.strftime('%Y_%m')
            self.add_to_date = relativedelta(months=+1)
        elif self.time_agg in ("yr"):
            sub_part_level_name = date_time.strftime('%Y')
            self.add_to_date = relativedelta(years=+1)
        else:
            pass

        self.sub_part_tbl_name = f"kpi_results_{self.time_agg}_{sub_part_level_name}"

    def exists(self) -> bool:
        """

        :return:
        """
        # adp_pipeline_app.logger.info(f"KPI Results Sub Partition table tried to find: {self.sub_part_tbl_name}")
        bExists = False
        if 'oracle' in adp_pipeline_app.config.get("SQLALCHEMY_DATABASE_URI"):
            with self.db.engine.connect() as dbconn:
                qry = f"select subpartition_name from sys.all_tab_subpartitions where subpartition_name = '{self.sub_part_tbl_name}'"
                result = dbconn.execute(text(qry))
                if result.first() is not None:
                    bExists = True
         else:
             bExists = self.db.engine.has_table(self.sub_part_tbl_name)
         return bExists

    def create_partition(self) -> bool:
        """

        :return:
        """
        for i in range(0, self.num_of_partitions):
            date_to_create = self.starting_date_time + timedelta(days=i)
            
            self.create_sub_part_tble_name(date_to_create)
            exists_rc = self.exists()
            if not exists_rc and not self.create_sub_partition(date_to_create):
                return False
        return True

    def create_sub_partition(self, sub_part_date) -> bool:
        """

        :return:
        """
        sub_part_date = sub_part_date.replace(hour=00, minute=00, second=00)  # INFO: Partition date time value should always be on a 24 hour day boundary, otherwise overlap will occur.
        if sub_part_date>self.max_partition_date: # INFO:  Do not create partitions beyond the calculated max_partition_date
            return True
        if self.time_agg in ("dy", "iw", "wk", "mo"):
            sub_part_date = sub_part_date.replace(day=1)
        from_date_string = sub_part_date.strftime('%Y-%m-%d %H:%M:%S')
        to_date = sub_part_date + self.add_to_date
        to_date_string = to_date.strftime('%Y-%m-%d %H:%M:%S')
        adp_pipeline_app.logger.debug(f"self.db.engine.name:= {self.db.engine.name}")
        if 'oracle' in adp_pipeline_app.config.get("SQLALCHEMY_DATABASE_URI"):
            ddl = f"ALTER TABLE KPI_RESULTS MODIFY PARTITION {self.parent_table_name} add subpartition {self.sub_part_tbl_name} values less than (to_date('{to_date_string}'))"
            adp_pipeline_app.logger.info(f"{self.log_entry_key} Create DDL statement: {ddl}")
        else:
            ddl = f"CREATE TABLE {self.sub_part_tbl_name} PARTITION OF {self.parent_table_name} FOR VALUES FROM('{from_date_string}') TO('{to_date_string}')"
            adp_pipeline_app.logger.info(f"{self.log_entry_key} Create DDL statement: {ddl}")
        with self.db.engine.connect(options=f"-c statement_timeout={adp_pipeline_app.config.get('PARTITION_TIMEOUT_MS')}") as con:
            try:
                cursor = con.cursor
                cursor.execute(ddl)
                con.commit()
            except InvalidObjectDefinition or ProgrammingError or OperationalError:
                adp_pipeline_app.logger.exception(f"{self.log_entry_key} Partition could not be created for {self.sub_part_tbl_name} with DDL: {ddl}")
                con.rollback()
            return False
        return True

    def calculate_num_partitions(self, num_of_days: Union[str, float, int]) -> int:
        """
        Given a value that can be converted into a float (i.e. a string, integer, or already given float) that is the
        number of days of KPI data that will be pulled from the data source, calculate the number of partitions needed
        to be created.
        :param:
        :return: Integer
        """
                               
        return round(float(num_of_days) / Partition._TIME_AGG_DENOMINATORS.get(self.time_agg)) + 2
