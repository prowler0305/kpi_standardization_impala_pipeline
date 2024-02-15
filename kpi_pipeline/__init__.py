import json
import logging
import os
import sys
from collections import namedtuple
from distutils.util import strtobool
from json import JSONDecodeError

from flask import Flask, current_app as pipeline_app
from flask_mail import Mail
from flask_migrate import Migrate, MigrateCommand
from flask_script import Manager, Server

from kpi_pipeline.exceptions import InvalidJsonFormat
from kpi_pipeline.models import db
from kpi_pipeline.services.scoped_sessions import SCOPED_SESSIONS

migrate = Migrate()
# kpi_config_dict = None
src_scoped_sessions = None


def create_app() -> Manager:
    """

    :return:
    """
    logging.basicConfig(format='%(asctime)s: %(levelname)s %(module)s|%(funcName)s|%(lineno)d: %(message)s')
    kpi_pipeline_app = Flask(__name__)
    kpi_pipeline_app.config.from_object(os.environ.get('app_env'))
    kpi_pipeline_app.logger.setLevel(logging.INFO)
    if kpi_pipeline_app.debug:
        kpi_pipeline_app.logger.setLevel(logging.DEBUG)

    # global kpi_config_dict
    global src_scoped_sessions
    # with open(kpi_pipeline_app.config.get("KPI_PLATFORM_CONFIG_FILE")) as kpi_plat_config_fh:
    #     try:
    #         kpi_config_dict = json.load(kpi_plat_config_fh)
    #     except JSONDecodeError as jde:
    #         kpi_pipeline_app.logger.exception(
    #             f"Contents of file {kpi_pipeline_app.config.get('KPI_PLATFORM_CONFIG_FILE')} is not valid JSON")
    #         raise jde
    Mail(kpi_pipeline_app)
    src_scoped_sessions = SCOPED_SESSIONS()
    db.init_app(kpi_pipeline_app)
    manager = Manager(kpi_pipeline_app)
    migrate.init_app(kpi_pipeline_app, db, compare_type=True)
    manager.add_command("db", MigrateCommand)
    if "runserver" in sys.argv:
        manager.add_command("runserver", Server(use_debugger=kpi_pipeline_app.config.get("DEBUG"),
                                                threaded=kpi_pipeline_app.config.get('THREADED'),
                                                port=kpi_pipeline_app.config.get('PORT'),
                                                host=kpi_pipeline_app.config.get('HOST'),
                                                use_reloader=kpi_pipeline_app.config.get('USE_RELOADER')))
        with kpi_pipeline_app.app_context():
            from . import app_handlers
            from kpi_pipeline.resources import kpi_pipeline_api
        kpi_pipeline_api.init_app(kpi_pipeline_app)
    kpi_pipeline_app.logger.info(f"App Environment configured with {os.environ.get('app_env')} settings.")
    kpi_pipeline_app.logger.info(f"Pipeline DB Backend configured to use {kpi_pipeline_app.config.get('BACKEND_DB_VENDOR').lower()}")
    kpi_pipeline_app.logger.info(f"Pod - {os.getenv('POD_NAME')} running in namespace: {os.getenv('POD_NAMESPACE')}")

    return manager


class DynamicConfig(object):

    _cached_file_stamp = 0.0
    _config_file_map_dict = dict()
    _general_error_log_msg = f"Exception occurred in the DynamicConfig() class. See below exception for details."
    _contact_team_msg = "Please submit issue to SA3 Core Automation Team"
    config_map_tuple = None

    @classmethod
    def get_config_mapping(cls) -> namedtuple:
        """
        Reads in the JSON data contents of a ConfigMap object used by the application and makes it available
        to all modules of this package via the class attribute dictionary.

        Deployment Note:
        The modified timestamp on the file is monitored by this function in order to detect when the file changes. This
         is so unnecessary reads are not needed, while providing a dynamic mechanism that is usable across runtime
         environments.

         Specifically in the OCP (Openshift Container Environment) Platform where this data is contained in a
         ConfigMap object in which when changed is updated in the applications mounting path without having to redeploy
         the application container.

         This allows the application to maintain a high level of availability while still allowing maintenance and
         support to be done with minimal impact
        :return: namedtuple with
                    * Return code (True/False)
                    * Latest revision of configmap file as a dictionary if successful otherwise empty dict()
                    * Error Message (str) - if a failure occurred, otherwise None.

        """
        config_map_resp = namedtuple("DynamicConfigMap", ['return_code', 'config_map_dict'])
        try:
            file_modified_tuple = cls.file_modified(pipeline_app.config.get('KPI_PLATFORM_CONFIG_FILE'),
                                                    cls._cached_file_stamp)
        except TypeError:
            err_msg = " Internal Server problem. Settings variable 'KPI_PLATFORM_CONFIG_FILE' is not set. " \
                      "Check if environment variable 'kpi_platform_config_file' is defined correctly." \
                      "{}".format(cls._contact_team_msg)
            pipeline_app.logger.exception(f"{cls._general_error_log_msg}{err_msg}")
            cls.config_map_tuple = config_map_resp(return_code=False, config_map_dict=dict())
            return
        except FileNotFoundError:
            err_msg = "Internal Server problem. KPI Platform Config file is not found. {}".format(cls._contact_team_msg)
            pipeline_app.logger.exception(f"{cls._general_error_log_msg}{err_msg}")
            cls.config_map_tuple = config_map_resp(return_code=False, config_map_dict=dict())
            return

        if file_modified_tuple.modified_rc:
            cls._cached_file_stamp = file_modified_tuple.current_timestamp
            with open(pipeline_app.config.get("KPI_PLATFORM_CONFIG_FILE")) as kpi_plat_config_fh:
                try:
                    cls._config_file_map_dict = json.load(kpi_plat_config_fh)
                except JSONDecodeError:
                    pipeline_app.logger.exception(
                        f"Contents of file '{pipeline_app.config.get('KPI_PLATFORM_CONFIG_FILE')}' is not valid JSON")
                    cls.config_map_tuple = config_map_resp(return_code=False, config_map_dict=dict())
                    raise InvalidJsonFormat(error_data="kpi_platform_config_file")

        if strtobool(cls._config_file_map_dict.get("config_debug", "False")):
            pipeline_app.logger.info(json.dumps(cls._config_file_map_dict, indent=2))

        cls.config_map_tuple = config_map_resp(return_code=True, config_map_dict=cls._config_file_map_dict)

    @classmethod
    def file_modified(cls, file_path: str, last_modified: float = 0.0) -> namedtuple:
        """
        Look at the modified timestamp for a given file, give `file_path` and compare it against the `last_modified`
        timestamp to determine if file has been modified.

        :param last_modified: Previous timestamp to compare current against. Defaults to 0
        :param file_path: absolute path to file.
        :return: namedtuple(modified_rc(bool), current_timestamp(float)) in which in either case current_timestamp will
        be returned which represents the current modified time (float) in total seconds
        """
        modified_tuple = namedtuple("FileModified", ['modified_rc', 'current_timestamp'])
        current_timestamp = os.stat(file_path).st_mtime
        if current_timestamp == last_modified:
            return modified_tuple(False, current_timestamp)
        else:
            return modified_tuple(True, current_timestamp)