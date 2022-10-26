import importlib
import json
from datetime import datetime, timedelta
from dateutil.relativedelta import relativedelta
import requests
import sqlalchemy
from flask import current_app as adp_pipeline_app
from flask_restful import Resource
from requests.exceptions import ConnectionError
from sqlalchemy.exc import IntegrityError, OperationalError, DatabaseError, DBAPIError

from adp_pipeline import db, adp_config_dict
from adp_pipeline.common import Common
from adp_pipeline.core.definition import Definition
from adp_pipeline.core.validation import Validation
from adp_pipeline.exceptions import InvalidJsonFormat
from adp_pipeline.services.adp_rest_api import AdpRestApi
from adp_pipeline.services.database_helpers import DatabaseHelper
from adp_pipeline.resources import adp_oracle_pipeline_parser
from adp_pipeline.resources.errors import InternalServerError
from adp_pipeline.services.email import EmailServices
from adp_pipeline.services.partition import Partition
from adp_pipeline.services.results import Results


class KpiPipeline(Resource):
    def __init__(self):
        self.arg_parser = adp_oracle_pipeline_parser.copy()
        self.get_args = None
        self.definition_instance = None
        self.validation_instance = None
        # self.time_agg_update_template = dict(time_agg=None, time_agg_details_to_update=None)
        # self.url_template = None
        # self.build_sql_obj = None
        self.adp_rest_api = AdpRestApi()

        # self.time_agg_advance_defaults={"1M": 1/24/60, "5M": 5/24/60, "QH": 15/24/60, "HR": 1/24, "DY": 1, "WK": 7, "IW": 7, "MO": 31,
        #                             "YR": 366}
        # self.days_to_pull = None
        # self.time_agg = None

    def get(self):
        """

        :return:
        """
        self.arg_parser.add_argument("kpi_id", type=int, required=True, location="args")
        self.arg_parser.add_argument("time_agg", type=str, required=True, location="args")
        self.get_args = self.arg_parser.parse_args()
        kpi_resp_tuple = self.adp_rest_api.get_kpi(self.get_args.get("kpi_id"))
        # INFO: If for any reason we can't get the KPI Definition data for the kpi_id return back a 500. Any information
        #  as to why will have been logged by the get_kpi() method.
        if not kpi_resp_tuple.return_code:
            raise InternalServerError

        self.definition_instance = Definition(kpi_resp_tuple.kpi_resp_dict, self.get_args.get("time_agg").upper())
        if not self.definition_instance.build_connection_string():
            return InternalServerError
        # kpi_id = self.get_args.get("kpi_id")
        time_agg = self.get_args.get("time_agg").upper()
        adp_pipeline_app.logger.info(f"Processing started for kpi_id: {self.definition_instance.kpi_id} time_aggregation: {time_agg}")

        if self.definition_instance.build_sql_statement():  # INFO: If sql statement built successfully
            if self.definition_instance.create_partition():
                if self.definition_instance.retrieve_kpi_source_data():  # INFO: query execution completed successfully
                    # last_run_datetime_max = None
                    if self.definition_instance.get_kpi_group_lower_limits():
                        # INFO: Insert call to process_results() method possibly here.
                        if not self.definition_instance.process_results():
                            # INFO: All results returned were discarded evaluate for "stuck"
                            self.definition_instance.evaluate_stuck()
                        # max_kpi_group_date_after_update_dict = results_instance.prep_results(max_kpi_group_date_rows_list)
                        #  # INFO: After prep_results, all remaining entries in results_instance.original_results should have dates more recent than the last_run_utc for this kpi_id
                        # if len(results_instance.original_results) > 0: # INFO: if there  are still records after prep attempt to write
                        #     try:
                        #         start_insert_time = datetime.utcnow()
                        #         results_instance.insert_kpi_results()
                        #         insert_duration = datetime.utcnow() - start_insert_time
                        #     except IntegrityError as ie:
                        #         adp_pipeline_app.logger.exception(
                        #             f"Integrity Error occurred inserting curated KPI Results data for KPI Def | ID: "
                        #             f"{self.kpi_def.get('kpi_id')} Name: {self.kpi_def.get('kpi_name')} | using Methodology Type | "
                        #             f"ID: {self.methodology_type_dict.get('methodology_id')} | Name: {self.methodology_type_dict.get('methodology_name')}")
                        #         email_subj = f"Integrity Violation with KPI Methodology Type {self.methodology_type_dict.get('methodology_id')}:{self.methodology_type_dict.get('methodology_name')}"
                        #         to_address = self.methodology_type_dict.get("owner_email_addr").split(",")
                        #         self.list_o_cc_addrs.extend(
                        #             self.methodology_type_dict.get("supported_by_email_addr").split(","))
                        #         email_body = f"Error code: {ie.orig.pgcode}\n" \
                        #                      f"Error Message: {ie.orig.pgerror}\n" \
                        #                      f"SQL Insert Statement Attempted: {ie.statement}\n\n" \
                        #                      f"Populated SQL Query Template that generated this email:\n{self.build_sql_obj}\n"
                        #         Common.create_email(email_subj, to_addrs=to_address, body_content=email_body,
                        #                             cc_addrs=self.list_o_cc_addrs)
                        #         raise InternalServerError
                        #     except OperationalError as oe:
                        #         adp_pipeline_app.logger.exception(
                        #             f"Update data task for KPI definition '{self.kpi_def.get('kpi_id')} 'encountered an Operational Error below:")
                        #         raise InternalServerError
                        #
                        #     if len(max_kpi_group_date_after_update_dict) == 0:
                        #         adp_pipeline_app.logger.critical("No max KPI group dates from curated kpi_results.")
                        #         email_subj = "Critical Error: Oracle KPI Pipeline encountered Empty set of Max KPI Group Dates"
                        #         to_address = adp_config_dict.get("adp_platform_maintainers")
                        #         body_content = f"Retrieving Max Dates by Kpi Group from the curated KPI results for " \
                        #                        f"KPI ID: {self.get_args.get('kpi_id')} came up empty.\n\n" \
                        #                        f"Populated SQL Query Template that generated this email:\n{self.build_sql_obj}\n"
                        #         Common.create_email(email_subj, to_address, body_content=body_content)
                        #         raise InternalServerError
                        #     else:
                        #         last_run_datetime_after_update_min = min(max_kpi_group_date_after_update_dict.values())
                        #         self.last_run_threshold_check(max_kpi_group_data=max_kpi_group_date_after_update_dict)
                        #
                        #         if last_run_datetime_after_update_min > last_run_datetime:
                        #             # INFO: Update KPI_DEFINITION kpi_time_agg_json with new T_LAST_RUN_UTC for the execution time_agg
                        #             self.time_agg_update_template["time_agg"] = self.time_agg
                        #             self.time_agg_update_template["time_agg_details_to_update"] = dict(
                        #                 T_LAST_RUN_UTC=last_run_datetime_after_update_min.strftime("%Y-%m-%d %H:%M:%S"),
                        #                 LAST_RUN_COMPLETION_TIME = f"{datetime.utcnow()}",
                        #                 FETCH_DURATION = f"{fetch_duration}",
                        #                 INSERT_DURATION = f"{insert_duration}"
                        #             )
                        #
                        #             kpi_def_put_dict = dict(kpi_id=self.get_args.get("kpi_id"),
                        #                                     kpi_time_agg_json=json.dumps(
                        #                                         self.time_agg_update_template))
                        #             update_resp_tuple = self.adp_rest_api.update_kpi(
                        #                 update_payload=kpi_def_put_dict)
                        #             if not update_resp_tuple.return_code:
                        #                 raise InternalServerError
                        #         else:
                        #             adp_pipeline_app.logger.warning(
                        #                 f"No new data could be curated for kpi_id: {self.get_args.get('kpi_id')} | "
                        #                 f"The last_run_datetime: {last_run_datetime_after_update_min} after update was "
                        #                 f"not greater than the starting last_run_datetime: {last_run_datetime}.")
                        # else:  # INFO: All results returned were discarded evaluate for "stuck"
                        #     adp_pipeline_app.logger.warning(
                        #         f"Task to update data for KPI definition '{self.kpi_def.get('kpi_id')}' "
                        #         f"produced records, however after removing duplicates "
                        #         f"from retrieved data there were no new records remaining to publish.")
                        #     # INFO: IF check to see if the min(max_kpi_group_date_rows_list) is greater than the current
                        #     #  LAST_RUN_UTC then there was a problem updating the last run utc after data was
                        #     #  inserted into the KPI Results table then we need to update it with the min(max_kpi_group_date_rows_list).
                        #     min_date = min(dict(max_kpi_group_date_rows_list).values())
                        #     max_date = max(dict(max_kpi_group_date_rows_list).values())
                        #
                        #     self.time_agg_update_template["time_agg"] = self.time_agg
                        #     enable_override = self.kpi_time_agg_dict.get(self.time_agg).get("ENABLE_OVERRIDE", False)
                        #     if enable_override and pull_window_end <= datetime.utcnow():
                        #         override_advance_days = float(self.kpi_time_agg_dict.get(self.time_agg).get("OVERRIDE_ADVANCE_DAYS",str(self.time_agg_advance_defaults.get(self.time_agg))))
                        #         new_last_run_utc = min_date + timedelta(minutes=int(override_advance_days*24*60))
                        #         advance_history = self.kpi_time_agg_dict.get(self.time_agg).get("ADVANCE_HISTORY",list())
                        #         advance_history.append(dict(ADVANCE_TIME=datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S"),
                        #                                     NEW_LAST_RUN_UTC=new_last_run_utc.strftime(
                        #                                         "%Y-%m-%d %H:%M:%S")))
                        #         if len(advance_history) > 20:
                        #             advance_history.pop(0)
                        #         # INFO - Reset Override Advance Days so that a single large override is only a one-time event to avoid artificial gaps in case the person overriding forgets to reset.
                        #         self.time_agg_update_template["time_agg_details_to_update"] = dict(T_LAST_RUN_UTC=new_last_run_utc.strftime("%Y-%m-%d %H:%M:%S"),
                        #                                                                            OVERRIDE_ADVANCE_DAYS = f"{self.time_agg_advance_defaults.get(self.time_agg)}",
                        #                                                                            LAST_RUN_COMPLETION_TIME = f"{datetime.utcnow()}",
                        #                                                                            FETCH_DURATION = f"{fetch_duration}",
                        #                                                                            INSERT_DURATION = f"NO INSERTION",
                        #                                                                            ADVANCE_HISTORY=advance_history)
                        #         email_subject = f"Critical | KPI ID:{self.kpi_def.get('kpi_id')} | Time Agg: {self.time_agg}" \
                        #                         f" has hit auto-advance conditions."
                        #         to_address = self.kpi_def.get("runerr_alert_email_addr").split(",")
                        #         to_address.extend(self.kpi_def.get("supported_by_email_addr").split(","))
                        #         to_address.extend(self.kpi_def.get("owner_email_addr").split(","))
                        #         email_body = f"KPI Name: {self.kpi_def.get('kpi_name')} appears to be stuck. Since auto advance is enabled for " \
                        #                 f" this kpi, the last_run_utc has been advanced to {new_last_run_utc}. \n\n  " \
                        #                 f"Additional information:\n" \
                        #                 f"\tCurrent LAST_RUN_UTC: {self.kpi_time_agg_dict.get(self.time_agg).get('T_LAST_RUN_UTC')}\n" \
                        #                 f"\tT_DAYSTOPULL: {self.days_to_pull}\n" \
                        #                 f"\tMin(oldest) KPI Group Date: {min_date.strftime('%Y-%m-%d %H:%M:%S')}\n"\
                        #                 f"\tMax(youngest) KPI Group Date: {max_date.strftime('%Y-%m-%d %H:%M:%S')}\t\n" \
                        #                 f"\tKPI Groups having the oldest date: " \
                        #                 f"{json.dumps(KpiPipeline.built_kpi_group_match(match_to=min_date, kpi_groups=dict(max_kpi_group_date_rows_list)),indent=3)}\n" \
                        #                 f"\tKPI Data Generation End Date (calculated: LAST_RUN_UTC + T_DAYSTOPULL): " \
                        #                 f"{datetime.strptime(self.kpi_time_agg_dict.get(self.time_agg).get('T_LAST_RUN_UTC'), '%Y-%m-%d %H:%M:%S') + timedelta(days=self.days_to_pull)}\n\n" \
                        #                 f"\tPopulated SQL Query Template that generated this email:\n{self.build_sql_obj}\n\n" \
                        #                 f"\tMost recent {len(advance_history)} automatic advances: \n {json.dumps(advance_history,indent=1)}\n"
                        #         Common.create_email(email_subject, to_addrs=to_address, body_content=email_body)
                        #
                        #         kpi_def_put_dict = dict(kpi_id=self.get_args.get("kpi_id"),
                        #                                 kpi_time_agg_json=json.dumps(
                        #                                     self.time_agg_update_template))
                        #         update_resp_tuple = self.adp_rest_api.update_kpi(
                        #                                update_payload=kpi_def_put_dict)
                        #         if not update_resp_tuple.return_code:
                        #                 raise InternalServerError
                        #     else:
                        #         if min_date > last_run_datetime:
                        #             self.time_agg_update_template["time_agg_details_to_update"] = dict(
                        #                 T_LAST_RUN_UTC=min_date.strftime("%Y-%m-%d %H:%M:%S"),
                        #                 LAST_RUN_COMPLETION_TIME=f"{datetime.utcnow()}",
                        #                 FETCH_DURATION=f"{fetch_duration}",
                        #                 INSERT_DURATION=f"NO INSERTION. SHOULD CLEAR ON NEXT RUN.")
                        #             kpi_def_put_dict = dict(kpi_id=self.get_args.get("kpi_id"),
                        #                                 kpi_time_agg_json=json.dumps(
                        #                                     self.time_agg_update_template))
                        #             update_resp_tuple = self.adp_rest_api.update_kpi(
                        #                 update_payload=kpi_def_put_dict)
                        #             if not update_resp_tuple.return_code:
                        #                 raise InternalServerError
                        #         else:  # INFO ensure that the date settings guarantee this is now stuck and could not advance with the arrival of datapoints starting now.
                        #             if pull_window_end < datetime.now(): # INFO: last_run + days to pull is no longer in the future so no chance the timeagg can advance now
                        #             # INFO: ELSE:
                        #             # INFO: Send mail to owner, supported_by, and runerr_alert as the TO: indicating KPI Def has been Disabled
                        #             # INFO: Set KPI Def for this Time AGG status to Disabled.
                        #                 email_subject = f"Critical | KPI ID:{self.kpi_def.get('kpi_id')} | Time Agg: " \
                        #                                 f"{self.time_agg} is being disabled."
                        #                 to_address = self.kpi_def.get("runerr_alert_email_addr").split(",")
                        #                 to_address.extend(self.kpi_def.get("supported_by_email_addr").split(","))
                        #                 to_address.extend(self.kpi_def.get("owner_email_addr",self.kpi_def.get("supported_by_email_addr")).split(","))
                        #                 email_body = f"KPI Name: {self.kpi_def.get('kpi_name')} is being disabled due to it has been unable to update its LAST_RUN_UTC, and the window it could pull is now in the past.\n\n" \
                        #                          f"Additional information:\n" \
                        #                          f"Current LAST_RUN_UTC: {last_run_datetime.strftime('%Y-%m-%d %H:%M:%S')}\n" \
                        #                          f"T_DAYSTOPULL: {self.days_to_pull}\n" \
                        #                          f"Min(oldest) KPI Group Date: {min(dict(max_kpi_group_date_rows_list).values()).strftime('%Y-%m-%d %H:%M:%S')}\n" \
                        #                          f"\tKPI Groups having the oldest date: " \
                        #                          f"{json.dumps(KpiPipeline.built_kpi_group_match(match_to=min_date, kpi_groups=dict(max_kpi_group_date_rows_list)),indent=3)}\n" \
                        #                          f"Max(youngest) KPI Group Date: {max_date.strftime('%Y-%m-%d %H:%M:%S')}\t\n" \
                        #                          f"KPI Data Generation End Date (calculated: LAST_RUN_UTC + T_DAYSTOPULL):{pull_window_end.strftime('%Y-%m-%d %H:%M:%S')}\n\n " \
                        #                          f"Populated SQL Query Template that generated this condition:\n{self.build_sql_obj}"
                        #                 Common.create_email(email_subject, to_addrs=to_address, body_content=email_body)
                        #                 self.time_agg_update_template["time_agg_details_to_update"] = dict(PIPELINE_DISABLED=True)
                        #                 kpi_def_put_dict = dict(kpi_id=self.get_args.get("kpi_id"),
                        #                                 kpi_time_agg_json=json.dumps(self.time_agg_update_template))
                        #                 update_resp_tuple = self.adp_rest_api.update_kpi(update_payload=kpi_def_put_dict)
                        #                 if not update_resp_tuple.return_code:
                        #                     raise InternalServerError
            else:
                raise InternalServerError
        else:
            raise InternalServerError
