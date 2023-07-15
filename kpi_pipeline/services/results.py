import importlib
from collections import namedtuple
from datetime import datetime

from flask import current_app as kpi_pipeline_app

from sqlalchemy.exc import IntegrityError, DBAPIError, DatabaseError, OperationalError
from typing import Union
from kpi_pipeline import db
from kpi_pipeline.exceptions import WriteAttributeError


class Results(object):
    def __init__(self, results_tuple: namedtuple, time_agg: str, log_entry_key: str):
        self._results_tuple = results_tuple
        self._original_results = results_tuple.results_obj
        self._rows_fetched = results_tuple.num_rows
        self.time_agg = time_agg
        self._inserted_tuple = None
        self._log_entry_key = log_entry_key

    @property
    def log_entry_key(self) -> Union[None, str]:
        return self._log_entry_key

    @property
    def results_tuple(self):
        return self._results_tuple

    @results_tuple.setter
    def results_tuple(self, value):
        raise WriteAttributeError("Attribute is read-only. Is only set by constructor of cls::Results.")

    @property
    def inserted_tuple(self):
        return self._inserted_tuple

    @property
    def original_results(self):
        return self._original_results

    @property
    def rows_fetched(self):
        return self._rows_fetched

    @inserted_tuple.setter
    def inserted_tuple(self, value):
        raise WriteAttributeError("Attribute is read-only. Is only set by constructor of cls::Results.")

    def _build_kpi_group_max_date_dict(self) -> dict:
        """
        :return: Dictionary of kpi_group_name=date_time_utc pairs.
        """
        kpi_group_date_dict = dict()
        # INFO: Private function to enumerate() through results_fetched from bottom to top, for that rows kpi_group
        #  name to lookup in the max_date_results_dict the max_date time
        # INFO:  In the end the list(results_fetched) should be rows that need to be
        #  written to the KpiResults table.
        for i in range(len(self._original_results) - 1, -1, -1):
            if kpi_group_date_dict.get(self._original_results[i].kpi_group) is None:
                kpi_group_date_dict[self._original_results[i].kpi_group] = self._original_results[i].date_time_utc
            elif self._original_results[i].date_time_utc >= kpi_group_date_dict.get(
                    self._original_results[i].kpi_group):
                kpi_group_date_dict[self._original_results[i].kpi_group] = self._original_results[i].date_time_utc
            else:
                pass

        return kpi_group_date_dict

    def prep_results(self, list_max_kpi_group_dates: list) -> dict:
        """
        :param list_max_kpi_group_dates:
        :return: Dictionary of kpi_group_name=date_time_utc pairs.
        """
        kpi_group_date_dict = dict()
        if len(list_max_kpi_group_dates) > 0:
            max_date_results_dict = dict(list_max_kpi_group_dates)
            last_run_datetime_max = max(max_date_results_dict.values())
            # INFO: enumerate() through results_fetched from bottom to top, for that rows kpi_group name to
            #  lookup in the max_date_results_dict the max_date time to compare against that rows
            #  date_time_utc. OF which the results_fetched.date_time_utc <= max_results_dict.max_date and if
            #  and if so then pop() it off the list.
            # 
            # INFO:  2022-11-17  Modify to check all primary keys and only pop complete matches to avoid integrity errors
            #
            # INFO:  In the end the list(results_fetched) should be only those rows that need to be
            #  written to the KpiResults table.
            for i in range(len(self._original_results) - 1, -1, -1):
                if kpi_group_date_dict.get(self._original_results[i].kpi_group) is None:
                    kpi_group_date_dict[self._original_results[i].kpi_group] = self._original_results[i].date_time_utc
                elif self._original_results[i].date_time_utc >= kpi_group_date_dict.get(
                        self._original_results[i].kpi_group):
                    kpi_group_date_dict[self._original_results[i].kpi_group] = self._original_results[i].date_time_utc
                else:
                    pass
                match_results = max_date_results_dict.get(self._original_results[i].kpi_group)
                if match_results is not None:
                    if self._original_results[i].date_time_utc <= match_results:
                        popped = self._original_results.pop(i)
        else:
            kpi_group_date_dict = self._build_kpi_group_max_date_dict()

        return kpi_group_date_dict

    # noinspection SqlDialectInspection
    def insert_kpi_results(self) -> None:
        """
        Insert all the curated results to the time_agg based partition.
        :return: Sets attribute with namedtuple:
                    -(return_code): True or False if the insert statement(s) worked
                    -(insert_duration): Amount of time insert took.
                    -(except_obj): If an exception occurred, contains the Caught Exception obj for interrogation, or
                        re-raising if needed.
        """
        backenddb = kpi_pipeline_app.config.get("BACKEND_DB_VENDOR")
        insert_excp = None
        insert_data_tuple = namedtuple("InsertCuratedData", ["return_code", "insert_duration", "except_obj"])
        kpi_results_module = importlib.import_module(f"kpi_pipeline.services.results_database")
        if backenddb == 'postgres':
            KpiResultsTblClass = getattr(kpi_results_module,
                                         f"KpiResults{self.time_agg[:1].upper() + self.time_agg[1:].lower()}")
        else:
            KpiResultsTblClass = getattr(kpi_results_module, 'KpiResults')
        start_insert_time = datetime.utcnow()
        try:
            if backenddb == 'oracle':
                db.engine.execute(
                    "select 1 from dual")  # INFO - If destination data source changes to oracle this will need to be select 1 from dual
            else:
                db.engine.execute("select 1")

        except DBAPIError as excp:
            if excp.connection_invalidated:
                kpi_pipeline_app.logger.debug(
                    f"{self.log_entry_key} error connecting to db. connection invalidated - next call should work")
        try:
            db.engine.execute(KpiResultsTblClass.__table__.insert(), self._original_results)
            db.session.commit()
            rc = True
        except (OperationalError, DatabaseError, DBAPIError, IntegrityError, TypeError) as excp:
            rc = False
            insert_excp = excp
        insert_duration = datetime.utcnow() - start_insert_time
        self._inserted_tuple = insert_data_tuple(return_code=rc, insert_duration=insert_duration,
                                                 except_obj=insert_excp)
        return
