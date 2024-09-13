import json
import os
from collections import namedtuple
from datetime import datetime

import requests
from flask import current_app as kpi_pipeline_app
from requests import Response
from requests.exceptions import ConnectionError
from requests.adapters import HTTPAdapter, RetryError
from urllib3 import Retry
from urllib3.exceptions import InsecureRequestWarning

from kpi_pipeline import DynamicConfig
from kpi_pipeline.common import Common

requests.packages.urllib3.disable_warnings(InsecureRequestWarning)


class KpiRestApi(object):
    """
    Encapsulates integration of the KPI Rest API via configurations settings and methods for calling the different
    defined endpoints in the API.
    """

    def __init__(self):
        self.kpi_base = kpi_pipeline_app.config.get("KPI_REST_API_BASE_URL")
        self.kpi_api_session = requests.Session()
        self.num_retries = 5
        self._retries = Retry(total=self.num_retries, backoff_factor=0.1, raise_on_status=True,
                              status_forcelist=[500, 502, 503, 504])
        self.kpi_api_session.mount("https://", HTTPAdapter(max_retries=self._retries))

        self.retry_err_msg = f"{kpi_pipeline_app.config.get('POD_HOSTNAME')} has exceeded max retries ({self.num_retries}) to KPI REST API"
        self.conn_err_msg = f"{kpi_pipeline_app.config.get('POD_HOSTNAME')} could not connect to KPI Rest API"
        self.maintainers = DynamicConfig.config_map_tuple.config_map_dict.get("kpi_platform_maintainers")

    def _get_request(self, requested_url: str, query_params: dict) -> Response:
        """
        Executes an HTTP Get Request to the URL provided using the kpi_api_session HTTP request adapter. If certain
        status codes are encountered (:'status_forcelist':) a retry is automatically done up to the maximum number of
        retries (:'self.num_retries':) before a MaxRetryException is thrown.

        All connection error exceptions are caught and logged as well.

        :param requested_url: The FQDN of the url to be called
        :param query_params: A dictionary of parameters to be added to the query string.
        :return: HTTP Response object
        """
        try:
            return self.kpi_api_session.get(requested_url, params=query_params, verify=False)
        except RetryError as re:
            kpi_pipeline_app.logger.exception(f"Max Number of retries called to KPI Rest API URL {requested_url}")
            raise re
        except ConnectionError as ce:
            kpi_pipeline_app.logger.exception(
                f"Could not connect to KPI REST API at URL: {requested_url}")
            raise ce

    def _put_request(self, requested_url: str, put_body_payload: dict) -> Response:
        """
        Executes an HTTP PUT Request to the URL provided using the kpi_api_session HTTP request adapter. If certain
        status codes are encountered (:'status_forcelist':) a retry is automatically done up to the maximum number of
        retries (:'self.num_retries':) before a MaxRetryException is thrown.

        All connection error exceptions are caught and logged as well.

        :param requested_url: The FQDN of the url to be called
        :param put_body_payload: A dictionary of parameters to be added to the body of the PUT request via the :'data':
                                parameter to the requests.put()
        :return: HTTP Response object
        """
        try:
            return self.kpi_api_session.put(requested_url, data=put_body_payload, verify=False)
        except RetryError as re:
            kpi_pipeline_app.logger.exception(f"Max Number of retries called to KPI Rest API URL {requested_url}")
            raise re
        except ConnectionError as ce:
            kpi_pipeline_app.logger.exception(
                f"Could not connect to KPI REST API at URL: {requested_url}")
            raise ce

    def _post_request(self, requested_url: str, post_body_payload: dict) -> Response:
        """
        Executes an HTTP POST Request to the URL provided using the kpi_api_session HTTP request adapter. If certain
        status codes are encountered (:'status_forcelist':) a retry is automatically done up to the maximum number of
        retries (:'self.num_retries':) before a MaxRetryException is thrown.

        All connection error exceptions are caught and logged as well.

        :param requested_url: The FQDN of the url to be called
        :param post_body_payload: A dictionary of parameters to be added to the body of the POST request via the :'data':
                                parameter to the requests.post()
        :return: HTTP Response object
        """
        try:
            return self.kpi_api_session.post(requested_url, data=post_body_payload, verify=False)
        except RetryError as re:
            kpi_pipeline_app.logger.exception(f"Max Number of retries called to KPI Rest API URL {requested_url}")
            raise re
        except ConnectionError as ce:
            kpi_pipeline_app.logger.exception(
                f"Could not connect to KPI REST API at URL: {requested_url}")
            raise ce

    def get_kpi(self, kpi_id: int) -> namedtuple:
        """
        Call the '/kpi' endpoint of the KPI REST API for a given `kpi_id` using an HTTP GET

        :param kpi_id: The integer of the KPI_ID to retrieve data for.
        :return: NamedTuple object with overall return code, Response object, dict of JSON payload from Response or None
         if any error/exception occurs
        """
        kpi_api_resp_tuple = namedtuple("ApiGetResp", ["return_code", "kpi_api_resp", "kpi_resp_dict"])
        try:
            kpi_def_resp = self._get_request(requested_url=f"{self.kpi_base}/kpi",
                                             query_params=dict(kpi_id=kpi_id, internal_only=True))
            if kpi_def_resp.status_code == requests.codes.ok:
                try:
                    return kpi_api_resp_tuple(True, kpi_def_resp, kpi_def_resp.json())
                except ValueError:
                    kpi_pipeline_app.logger.exception(f"Data returned from KPI Definition for KPI ID {kpi_id} "
                                                      f"is not in valid JSON format")
                    return kpi_api_resp_tuple(False, kpi_def_resp, None)
            else:
                kpi_pipeline_app.logger.error(
                    f"Retrieving information for KPI '{kpi_id}' returned status code: {kpi_def_resp.status_code} | Reason: {kpi_def_resp.reason}")
                return kpi_api_resp_tuple(False, kpi_def_resp, None)

        except RetryError:
            Common.create_email(self.retry_err_msg, self.maintainers, "")
            return kpi_api_resp_tuple(False, None, None)
        except ConnectionError:
            Common.create_email(self.conn_err_msg, self.maintainers, "")
            return kpi_api_resp_tuple(False, None, None)

    def update_kpi(self, update_payload: dict) -> namedtuple:
        """
        Call the '/kpi' endpoint of the KPI REST API for a given `kpi_id` using an HTTP PUT

        :param update_payload: dictionary of parameters to put into the PUT body of the Request
        :return: :return: NamedTuple object with overall return code and Response object
        """
        kpi_api_resp_tuple = namedtuple("ApiGetResp", ["return_code", "kpi_api_resp"])
        try:
            update_payload["from_pipeline"] = True
            update_resp = self._put_request(requested_url=f"{self.kpi_base}/kpi", put_body_payload=update_payload)
            if update_resp.status_code == requests.codes.ok:
                return kpi_api_resp_tuple(True, update_resp)
            else:
                err_msg = f"Updating information for KPI {update_payload.get('kpi_id')} returned status code: {update_resp.status_code} | Reason: {update_resp.reason}"
                kpi_pipeline_app.logger.error(err_msg)
                Common.create_email(subject=err_msg, to_addrs=self.maintainers, body_content=json.dumps(update_payload, indent=2))
                return kpi_api_resp_tuple(False, update_resp)

        except RetryError:
            Common.create_email(subject=self.retry_err_msg, to_addrs=self.maintainers, body_content="")
            return kpi_api_resp_tuple(False, None)
        except ConnectionError:
            kpi_pipeline_app.logger.error(
                f"Could not update kpi_id: {update_payload.get('kpi_id')} | with kpi_time_agg_json: {update_payload['kpi_time_agg_json']}")
            Common.create_email(subject=self.conn_err_msg, to_addrs=self.maintainers, body_content="")
            return kpi_api_resp_tuple(False, None)

    def add_measurement(self, add_payload: dict) -> namedtuple:
        """
        Call the '/kpi' endpoint of the KPI REST API for a given `kpi_id` using an HTTP PUT
        :param add_payload: dictionary of parameters to put into the PUT body of the Request
        :return: :return: NamedTuple object with overall return code and Response object
        """
        kpi_api_resp_tuple = namedtuple("ApiGetResp", ["return_code", "kpi_api_resp"])
        try:
            add_resp = self._post_request(requested_url=f"{self.kpi_base}/measurements", post_body_payload=add_payload)
            if add_resp.status_code == requests.codes.ok:
                return kpi_api_resp_tuple(True, add_resp)
            else:
                kpi_pipeline_app.logger.error(
                    f"Adding measurement information for KPI '{add_payload.get('kpi_id')}' returned status code: {add_resp.status_code} | Reason: {add_resp.reason}")
                return kpi_api_resp_tuple(False, add_resp)

        except RetryError:
            kpi_pipeline_app.logger.error(
                f"Adding measurement for KPI: {add_payload.get('kpi_id')} failed after multiple retries")
            Common.create_email(self.retry_err_msg, self.maintainers, "")
            return kpi_api_resp_tuple(False, None)
        except ConnectionError:
            kpi_pipeline_app.logger.error(
                f"Could not add measurements for kpi_id: {add_payload.get('kpi_id')} | with time_aggregation: {add_payload.get('time_aggregation')} instance_id: "
                f"{add_payload.get('instance_id')} measurement_name: {add_payload.get('measurement_name')} measurement_value: {add_payload.get('measurement_value')}")
            Common.create_email(self.conn_err_msg, self.maintainers, "")
            return kpi_api_resp_tuple(False, None)

    def truncate_date_to_time_agg_boundary(self, current_datetime_value: datetime, time_agg: str) -> namedtuple:
        """
        Calls the KPI REST API endpoint /trunc_date to truncate the given datetime to its appropriate time aggregation
        boundary
        :param current_datetime_value:
        :param time_agg:
        :return: time aggregation boundary datetime obj.
        """
        kpi_api_resp_tuple = namedtuple("ApiGetResp", ["return_code", "kpi_api_resp", "truncated_datetime_obj"])
        try:
            trunc_date_resp = self._get_request(requested_url=f"{self.kpi_base}/trunc_date",
                                                query_params=dict(date_value=current_datetime_value,
                                                                  truncate_type=time_agg))
            if trunc_date_resp == requests.codes.ok:
                return kpi_api_resp_tuple(True, trunc_date_resp, datetime.strptime(trunc_date_resp.json().get('truncated_date'), "%Y-%m-%d %H:%M:%S"))
            else:
                return kpi_api_resp_tuple(False, trunc_date_resp, None)

        except RetryError:
            kpi_pipeline_app.logger.error(
                f"Truncate datetime: {current_datetime_value} failed after multiple retries")
            Common.create_email(self.retry_err_msg, self.maintainers, "")
            return kpi_api_resp_tuple(False, None, None)
        except ConnectionError:
            kpi_pipeline_app.logger.error(f"Could not truncate datetime: {current_datetime_value} | with time_aggregation: {time_agg}")
            Common.create_email(self.conn_err_msg, self.maintainers, "")
            return kpi_api_resp_tuple(False, None, None)
