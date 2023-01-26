import json
import logging
import os
import sys
from json import JSONDecodeError

from flask import Flask
from flask_mail import Mail
from flask_migrate import Migrate, MigrateCommand
from flask_script import Manager, Server
from adp_pipeline.models import db
from adp_pipeline.services.scoped_sessions import SCOPED_SESSIONS

migrate = Migrate()
adp_config_dict = None
src_scoped_sessions = None


def create_app() -> Manager:
    """

    :return:
    """
    logging.basicConfig(format='%(asctime)s: %(levelname)s %(module)s|%(funcName)s|%(lineno)d: %(message)s')
    adp_pipeline_app = Flask(__name__)
    adp_pipeline_app.config.from_object(os.environ.get('app_env'))
    if os.environ.get("KPI_LOGGING_LEVEL") is not None:
        adp_pipeline_app.logger.setLevel(os.environ.get("KPI_LOGGING_LEVEL","INFO").upper())
    if adp_pipeline_app.debug:
        adp_pipeline_app.logger.setLevel(logging.DEBUG)

    global adp_config_dict
    global src_scoped_sessions
    with open(adp_pipeline_app.config.get("ADP_PLATFORM_CONFIG_FILE")) as adp_plat_config_fh:
        try:
            adp_config_dict = json.load(adp_plat_config_fh)
        except JSONDecodeError as jde:
            adp_pipeline_app.logger.exception(
                f"Contents of file {adp_pipeline_app.config.get('ADP_PLATFORM_CONFIG_FILE')} is not valid JSON")
            raise jde
    Mail(adp_pipeline_app)
    src_scoped_sessions = SCOPED_SESSIONS()
    adp_pipeline_app.logger.info(f"src_scoped_session instantiated. Attributes: {dir(src_scoped_sessions)}")
    db.init_app(adp_pipeline_app)
    manager = Manager(adp_pipeline_app)
    migrate.init_app(adp_pipeline_app, db, compare_type=True)
    manager.add_command("db", MigrateCommand)
    if "runserver" in sys.argv:
        manager.add_command("runserver", Server(use_debugger=adp_pipeline_app.config.get("DEBUG"),
                                                threaded=adp_pipeline_app.config.get('THREADED'), port=adp_pipeline_app.config.get('PORT'),
                                                host=adp_pipeline_app.config.get('HOST'),
                                                use_reloader=adp_pipeline_app.config.get('USE_RELOADER')))
        with adp_pipeline_app.app_context():
            from . import app_handlers
        from adp_pipeline.resources import adp_pipeline_api
        adp_pipeline_api.init_app(adp_pipeline_app)
    adp_pipeline_app.logger.info(f"App Environment configured with {os.environ.get('app_env')} settings.")

    return manager
