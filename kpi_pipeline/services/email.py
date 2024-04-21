from flask_mail import Message
from flask import current_app as kpi_pipeline_app

from kpi_pipeline import DynamicConfig


class EmailServices(object):
    def __init__(self, subject: str, from_address: str, to_address: list):
        """
        Encapsulates ability to send email using USCC mail server
        """
        self.subject = subject
        self.from_address = from_address
        self.to_address = to_address

    def send_email(self, email_content: str, subject: str = None, from_address: str = None, to_address: list = None,
                   cc_address: list = None):
        """

        :param cc_address: List of addresses to include in the CC of an email msg.
        :param email_content: data to be put in the body of the email.
        :param subject: option to override class attribute if needed
        :param from_address: option to override class attribute if needed
        :param to_address: option to override class attribute if needed

        :return: True/False
        """

        if subject is None:
            subject = self.subject
        if from_address is None:
            from_address = self.from_address
        if to_address is None:
            to_address = self.to_address

        if from_address is not None:
            msg = Message(subject, sender=from_address, recipients=to_address, cc=cc_address)
        else:
            msg = Message(subject, recipients=to_address, cc=cc_address)
        msg.body = email_content
        if kpi_pipeline_app.config.get("EMAIL_SERVICE_ENABLED", False):
            try:
                kpi_pipeline_app.extensions.get("mail").send(msg)
            except AssertionError as ae:
                kpi_pipeline_app.logger.exception(f"Error {ae} occurred sending email message")
                return False
        else:
            if int(DynamicConfig.config_map_tuple.config_map_dict.get("kpi_logging_detail_level")) >= 5:
                kpi_pipeline_app.logger.info(f"Content that would generate email if service was enabled: \nSubject: {subject}\nMsg: {email_content}")
        return True
