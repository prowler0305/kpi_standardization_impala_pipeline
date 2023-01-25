import os
from flask_mail import Message
from flask import current_app as adp_pipeline_app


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
        :param attachment: werkzeug.datastructures.FileStorage object from the request.files object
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
        if adp_pipeline_app.config.get("EMAIL_SERVICE_ENABLED",False):
            try:
                adp_pipeline_app.extensions.get("mail").send(msg)
            except AssertionError as ae:
                adp_pipeline_app.logger.exception("Error occurred sending email message")
                return False
        return True
