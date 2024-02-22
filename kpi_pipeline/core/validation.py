import json
from datetime import datetime, timedelta
from typing import Union
from flask import current_app as kpi_pipeline_app

from kpi_pipeline import DynamicConfig
from kpi_pipeline.common import Common
from kpi_pipeline.exceptions import WriteAttributeError


class Validation(object):
    """
    Encapsulates different validation logic methods and a common immutable data structure to represent the validation
    results.
    """

    def __init__(self, definition_pointer, log_entry_key: str):
        self.__def_inst = definition_pointer
        self._time_agg_thresholds = {"1M": 4, "5M": 4, "QH": 4, "HR": 4, "DY": 4, "WK": 12, "IW": 12, "MO": 40,
                                     "YR": 380}
        self._log_entry_key = log_entry_key

    @property
    def log_entry_key(self) -> Union[None, str]:
        return self._log_entry_key

    @property
    def definition_instance(self):
        return self.__def_inst

    @definition_instance.setter
    def definition_instance(self, value):
        raise WriteAttributeError("definition_instance is private and read-only. It can only be set by the "
                                  "cls::Definition that uses this as a composite class.")

    @property
    def time_agg_thresholds(self):
        return self._time_agg_thresholds

    @time_agg_thresholds.setter
    def time_agg_thresholds(self, value):
        raise WriteAttributeError("Is a private and read-only attribute. It is to be used internally by the "
                                  "cls::Validation only.")

    def last_run_threshold_check(self, max_kpi_group_data: dict):
        """
        Using the dict of MAX dates by KPI Group to find the MIN(Oldest) and the MAX(Youngest) run a number of checks
        to see if this KPI Defs LAST_RUN_UTC has crossed the stuck threshold
        (either default or kpi def specified override), or if it has reached the point of disablement.

        :param max_kpi_group_data:
        :return: No Return, sends Email to appropriate recipient(s) for the scenario.
        """

        min_date = min(max_kpi_group_data.values())
        max_date = max(max_kpi_group_data.values())
        delta = max_date - min_date
        # delta = timedelta(days=4)  # WARNING: This is just for development testing purposes and should be removed/commented out.
        if delta.days > 0:
            # INFO: It's not stuck, but let's find out how close to stuck it might be so we can warn the owners.
            kpi_group_name_list = self.__def_inst.built_kpi_group_match(match_to=min_date,
                                                                        kpi_groups=max_kpi_group_data)

            if (self.__def_inst.days_to_pull - 1) <= delta.days <= self.__def_inst.days_to_pull:
                # INFO: Less than a day before it gets stuck so let's warn as such.
                if int(DynamicConfig.config_map_tuple.config_map_dict.get("kpi_logging_detail_level")) >= 3:
                    kpi_pipeline_app.logger.info(f"{self.log_entry_key} 1 day notification requirements met")
                email_subject = f"Critical | KPI ID:{self.__def_inst.kpi_def.get('kpi_id')} | " \
                                f"Time Agg: {self.__def_inst.time_agg} has less than one 1 day before no " \
                                f"new data generation."
                to_address = self.__def_inst.kpi_def.get("runerr_alert_email_addr").split(",")
                to_address.extend(self.__def_inst.kpi_def.get("supported_by_email_addr").split(","))
                to_address.extend(self.__def_inst.kpi_def.get("owner_email_addr").split(","))
                email_body = f"KPI Name: {self.__def_inst.kpi_def.get('kpi_name')} has been stuck beyond its" \
                             f" threshold that it will have caught up to its calculated DAYS TO PULL as of tomorrow and" \
                             f" will no longer be able to generate new KPI data.\n\nIn order to prevent unnecessary " \
                             f"performance drain on the KPI pipeline services, this KPI will be disabled after " \
                             f"tomorrow.\n\nAdditional information:\n" \
                             f"Current LAST_RUN_UTC: {self.__def_inst.kpi_time_agg_dict.get(self.__def_inst.time_agg).get('T_LAST_RUN_UTC')}\n" \
                             f"T_DAYSTOPULL: {self.__def_inst.days_to_pull}\n" \
                             f"Min(oldest) KPI Group Date: {min_date.strftime('%Y-%m-%d %H:%M:%S')}\n" \
                             f"KPI Groups having the oldest date: \n{json.dumps(kpi_group_name_list, indent=3)}\n" \
                             f"Max(youngest) KPI Group Date: {max_date.strftime('%Y-%m-%d %H:%M:%S')}\t\n" \
                             f"KPI Data Generation End Date (calculated: LAST_RUN_UTC + T_DAYSTOPULL): " \
                             f"{datetime.strptime(self.__def_inst.kpi_time_agg_dict.get(self.__def_inst.time_agg).get('T_LAST_RUN_UTC'), '%Y-%m-%d %H:%M:%S') + timedelta(days=self.definition_instance.days_to_pull)}\n\n" \
                             f"Populated SQL Query Template that generated this email:\n{self.__def_inst.sql_statement}\n"
                Common.create_email(email_subject, to_addrs=to_address, body_content=email_body)
            else:
                threshold = self.__def_inst.kpi_time_agg_dict.get(self.__def_inst.time_agg).get(
                    'THRESHOLD_OVERRIDE', self.time_agg_thresholds.get(self.__def_inst.time_agg))
                if delta.days >= threshold:
                    if int(DynamicConfig.config_map_tuple.config_map_dict.get("kpi_logging_detail_level")) >= 3:
                        kpi_pipeline_app.logger.info(f"{self.log_entry_key} Disable Time Aggregation requirements met")
                    email_subject = f"Warning | KPI ID:{self.__def_inst.kpi_def.get('kpi_id')} | Time Agg: {self.__def_inst.time_agg} may be stuck."
                    to_address = self.__def_inst.kpi_def.get("runerr_alert_email_addr").split(",")
                    email_body = f"KPI Name: {self.__def_inst.kpi_def.get('kpi_name')} has crossed its update threshold and may be " \
                                 f"stuck. Recommend investigation to ensure that it does not reach point of disablement.\n\n" \
                                 f"Additional information:\n" \
                                 f"Current LAST_RUN_UTC: {self.__def_inst.kpi_time_agg_dict.get(self.__def_inst.time_agg).get('T_LAST_RUN_UTC')}\n" \
                                 f"T_DAYSTOPULL: {self.__def_inst.days_to_pull}\n" \
                                 f"Min(oldest) KPI Group Date: {min_date.strftime('%Y-%m-%d %H:%M:%S')}\n" \
                                 f"KPI Groups having the oldest date: \n{json.dumps(kpi_group_name_list, indent=3)}\n" \
                                 f"Max(youngest) KPI Group Date: {max_date.strftime('%Y-%m-%d %H:%M:%S')}\t\n" \
                                 f"KPI Data Generation End Date (calculated: LAST_RUN_UTC + T_DAYSTOPULL: " \
                                 f"{datetime.strptime(self.__def_inst.kpi_time_agg_dict.get(self.__def_inst.time_agg).get('T_LAST_RUN_UTC'), '%Y-%m-%d %H:%M:%S') + timedelta(days=self.__def_inst.days_to_pull)}\n\n" \
                                 f"Populated SQL Query Template that generated this email:\n{self.__def_inst.sql_statement} \n"
                    Common.create_email(email_subject, to_addrs=to_address, cc_addrs=self.__def_inst.list_o_cc_addrs,
                                        body_content=email_body)
