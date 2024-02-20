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
                if os.environ.get("POOL_LOGGING_LEVEL", "INFO") == "DEBUG":
                    db_engine = create_engine(connection_string,
                                              max_overflow=kpi_pipeline_app.config.get("SRC_MAX_OVERFLOW"),
                                              pool_size=kpi_pipeline_app.config.get("SRC_POOL_SIZE"),
                                              pool_recycle=kpi_pipeline_app.config.get("SRC_POOL_RECYCLE"),
                                              pool_timeout=kpi_pipeline_app.config.get("SRC_POOL_TIMEOUT"),
                                              echo=False, echo_pool='debug')
                else:
                    db_engine = create_engine(connection_string,
                                              max_overflow=kpi_pipeline_app.config.get("SRC_MAX_OVERFLOW"),
                                              pool_size=kpi_pipeline_app.config.get("SRC_POOL_SIZE"),
                                              pool_recycle=kpi_pipeline_app.config.get("SRC_POOL_RECYCLE"),
                                              pool_timeout=kpi_pipeline_app.config.get("SRC_POOL_TIMEOUT"))
            else:
                if os.environ.get("app_env") == "config.DevelopmentConfig":
                    connection_args.pop("ca_cert")
                if os.environ.get("POOL_LOGGING_LEVEL", "INFO") == "DEBUG":
                    db_engine = create_engine(connection_string,
                                              max_overflow=kpi_pipeline_app.config.get("SRC_MAX_OVERFLOW"),
                                              pool_size=kpi_pipeline_app.config.get("SRC_POOL_SIZE"),
                                              pool_recycle=kpi_pipeline_app.config.get("SRC_POOL_RECYCLE"),
                                              pool_timeout=kpi_pipeline_app.config.get("SRC_POOL_TIMEOUT"),
                                              connect_args=connection_args, echo=False,
                                              echo_pool='debug')
                else:
                    db_engine = create_engine(connection_string,
                                              max_overflow=kpi_pipeline_app.config.get("SRC_MAX_OVERFLOW"),
                                              pool_size=kpi_pipeline_app.config.get("SRC_POOL_SIZE"),
                                              pool_recycle=kpi_pipeline_app.config.get("SRC_POOL_RECYCLE"),
                                              pool_timeout=kpi_pipeline_app.config.get("SRC_POOL_TIMEOUT"),
                                              connect_args=connection_args)
            scoped_session_obj = scoped_session(sessionmaker(bind=db_engine))
        self.sessions[connection_id] = scoped_session_obj
        return self.sessions.get(connection_id)
