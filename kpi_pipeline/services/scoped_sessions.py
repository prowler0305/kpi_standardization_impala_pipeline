import os

from flask import current_app as kpi_pipeline_app
from sqlalchemy.orm import scoped_session, sessionmaker, Query
from sqlalchemy import create_engine, func, and_
from sqlalchemy.exc import OperationalError, DatabaseError,StatementError




class SCOPED_SESSIONS(object):
    def __init__(self):
        """
        Provides app global Scoped Session dictionary and helpers
        """
        self.sessions = {}
    def get_session(self,connection_id: str, connection_string: str, connection_args: dict = None) -> scoped_session:
        if connection_id in self.sessions.keys():
            return self.sessions.get(connection_id)
        else:
            if connection_args is None:
                if os.environ.get("POOL_LOGGING_LEVEL","INFO") == "DEBUG":
                    db_engine = create_engine(connection_string,echo=False,echo_pool='debug')
                else:
                    db_engine = create_engine(connection_string)
            else:
                if os.environ.get("app_env") == "config.DevelopmentConfig":
                    connection_args.pop("ca_cert")
                if os.environ.get("POOL_LOGGING_LEVEL","INFO") == "DEBUG" :
                    db_engine = create_engine(connection_string, connect_args=connection_args,echo=False,echo_pool='debug')
                else:
                    db_engine = create_engine(connection_string, connect_args=connection_args)
            scoped_session_obj = scoped_session(sessionmaker(bind=db_engine))
        self.sessions[connection_id]=scoped_session_obj
        return self.sessions.get(connection_id)

           
