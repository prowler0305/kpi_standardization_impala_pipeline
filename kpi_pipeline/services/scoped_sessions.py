import os

from sqlalchemy.orm import scoped_session, sessionmaker
from flask import current_app as kpi_pipeline_app
from sqlalchemy import create_engine


class SCOPED_SESSIONS(object):
    def __init__(self):
        """
        Provides app global Scoped Session dictionary and helpers
        """
        self.sessions = {}

    def get_session(self, connection_id: str, connection_string: str, connection_args: dict = None) -> scoped_session:
        if connection_id in self.sessions.keys():
            return self.sessions.get(connection_id)
        else:
            if connection_args is None:
                connection_args = dict()
            if os.environ.get("app_env") == "config.LocalConfig":
                if connection_args is not None:
                    connection_args.pop("ca_cert", "")
            # if connection_args is None:
            #     db_engine = create_engine(connection_string,
            #                               max_overflow=kpi_pipeline_app.config.get("SRC_MAX_OVERFLOW"),
            #                               pool_size=kpi_pipeline_app.config.get("SRC_POOL_SIZE"),
            #                               pool_recycle=kpi_pipeline_app.config.get("SRC_POOL_RECYCLE"),
            #                               pool_timeout=kpi_pipeline_app.config.get("SRC_POOL_TIMEOUT"),
            #                               echo_pool='debug' if os.environ.get("POOL_LOGGING_LEVEL").upper() == "DEBUG" else False)
            # else:
                # if os.environ.get("app_env") == "config.LocalConfig":
                #     connection_args.pop("ca_cert")
            db_engine = create_engine(connection_string,
                                      max_overflow=kpi_pipeline_app.config.get("SRC_MAX_OVERFLOW"),
                                      pool_size=kpi_pipeline_app.config.get("SRC_POOL_SIZE"),
                                      pool_recycle=kpi_pipeline_app.config.get("SRC_POOL_RECYCLE"),
                                      pool_timeout=kpi_pipeline_app.config.get("SRC_POOL_TIMEOUT"),
                                      connect_args=connection_args,
                                      echo_pool='debug' if kpi_pipeline_app.config.get("POOL_LOGGING_LEVEL") == "DEBUG" else False)
            scoped_session_obj = scoped_session(sessionmaker(bind=db_engine))
        self.sessions[connection_id] = scoped_session_obj
        return self.sessions.get(connection_id)
