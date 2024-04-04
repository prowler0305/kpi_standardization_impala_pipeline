import logging
from distutils.util import strtobool

from flask import current_app as kpi_pipeline_app

import kpi_pipeline.services.database_helpers as db_helper
from kpi_pipeline import DynamicConfig, InvalidJsonFormat


@kpi_pipeline_app.teardown_appcontext
def shutdown_session(exception=None):
    """
    Enables Flask to automatically remove database sessions at the end of the request or when the application shuts
    down.
    :param exception: Needed so if this is called due to an unhandled exception thrown during the request.
    :return:
    """
    if db_helper.SCOPED_SESSION is not None:
        kpi_pipeline_app.logger.warning("Scoped Sessions intentionally removed")
        db_helper.SCOPED_SESSION.remove()
        db_helper.SCOPED_SESSION = None


"""
************************** Dynamic ConfigMap before_request() registered functions SECTION *****************************
The  before_request() registered functions need to exist in the order in which they are declared. 

New before_request() can be declared anywhere as long as they exist after the load_config_map() function. Unless
otherwise indicated by the doc box on each function. 
"""


@kpi_pipeline_app.before_request
def load_config_map():
    """
    Top level registered before_request() function around the use of the DynamicConfig feature. Any other functions
    that need to deal with using data brought in by this function, must be implemented below this function at minimum.
    :return: N/A
    """
    try:
        DynamicConfig.get_config_mapping()
    except InvalidJsonFormat as ijf:
        kpi_pipeline_app.logger.error(f"Invalid JSON Format for {ijf.error_data}.")


@kpi_pipeline_app.before_request
def override_app_log_level():
    """
    Overrides the Flask app logger log level.
    :return:
    """
    kpi_pipeline_app.logger.setLevel(
        DynamicConfig.config_map_tuple.config_map_dict.get("kpi_logging_level", "INFO").upper())
    logging.getLogger('measure_logger').setLevel(DynamicConfig.config_map_tuple.config_map_dict.get("measure_logger",
                                                                                                    DynamicConfig.config_map_tuple.config_map_dict.get(
                                                                                                        "kpi_logging_level")).upper())


@kpi_pipeline_app.before_request
def override_email_service():
    """
    Overrides the Email Service to indicate if emails should be sent or not.
    :return:
    """
    if DynamicConfig.config_map_tuple.config_map_dict.get("email_service_enabled") is not None:
        kpi_pipeline_app.config["EMAIL_SERVICE_ENABLED"] = strtobool(
            DynamicConfig.config_map_tuple.config_map_dict.get("email_service_enabled"))


"""
************************************ END DynamicConfig before_request() SECTION ****************************************
"""