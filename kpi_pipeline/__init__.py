import json
import logging
import os
import sys
from json import JSONDecodeError

from flask import Flask
from flask_mail import Mail
from flask_migrate import Migrate, MigrateCommand
from flask_script import Manager, Server
from kpi_pipeline.models import db
from kpi_pipeline.services.scoped_sessions import SCOPED_SESSIONS

migrate = Migrate()
kpi_config_dict = None
src_scoped_sessions = None


def create_app() -> Manager:
    """

    :return:
    """
    logging.basicConfig(format='%(asctime)s: %(levelname)s %(module)s|%(funcName)s|%(lineno)d: %(message)s')
    kpi_pipeline_app = Flask(__name__)
    kpi_pipeline_app.config.from_object(os.environ.get('app_env'))
    if os.environ.get("KPI_LOGGING_LEVEL") is not None:
        kpi_pipeline_app.logger.setLevel(os.environ.get("KPI_LOGGING_LEVEL", "INFO").upper())
    if kpi_pipeline_app.debug:
        kpi_pipeline_app.logger.setLevel(logging.DEBUG)

    global kpi_config_dict
    global src_scoped_sessions
    with open(kpi_pipeline_app.config.get("KPI_PLATFORM_CONFIG_FILE")) as kpi_plat_config_fh:
        try:
            kpi_config_dict = json.load(kpi_plat_config_fh)
        except JSONDecodeError as jde:
            kpi_pipeline_app.logger.exception(
                f"Contents of file {kpi_pipeline_app.config.get('KPI_PLATFORM_CONFIG_FILE')} is not valid JSON")
            raise jde
    Mail(kpi_pipeline_app)
    src_scoped_sessions = SCOPED_SESSIONS()
    kpi_pipeline_app.logger.info(f"src_scoped_session instantiated. Attributes: {dir(src_scoped_sessions)}")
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
