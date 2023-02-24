import json
from json import JSONDecodeError
from flask import current_app as adp_pipeline_app
from adp_pipeline.exceptions import InvalidJsonFormat
from adp_pipeline.services.email import EmailServices
from adp_pipeline.serv

class Common(object):
    """

    """

    @staticmethod
    def json_to_dict(json_string: str, source_string_name: str) -> dict:
        try:
            return json.loads(json_string)
        except JSONDecodeError:
            raise InvalidJsonFormat(error_data=source_string_name)

    @staticmethod
    def create_email(subject, to_addrs, body_content, cc_addrs=None):
        """

        :return:
        """
        email = EmailServices(subject, from_address=adp_pipeline_app.config.get("MAIL_DEFAULT_SENDER"),
                              to_address=to_addrs)
        email_sent = email.send_email(email_content=body_content, cc_address=cc_addrs)
        if not email_sent:
            adp_pipeline_app.logger.warning(f"Email for subject: {subject} could not be sent.")

    @staticmethod
    def get_dict_from_json(dict_with_attr: dict, attr_with_json) -> dict:
        """

        :param attr_with_json:
        :param dict_with_attr:
        :return:
        """
        return Common.json_to_dict(dict_with_attr.get(attr_with_json), source_string_name=attr_with_json)
    
    @staticmethod
    def add_measurement(kpi_rest_api: object, measurement_dict: dict)-> namedtuple:
        add_resp_tuple = kpi_rest_api.add_measurement(add_payload=measurement_dict)
        if not add_resp_tuple.return_code:
            raise InternalServerError
        return add_resp_tuple
