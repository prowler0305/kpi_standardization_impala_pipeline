import ast
import json
import os
from json import JSONDecodeError
from typing import Union

from flask import current_app as adp_pipeline_app
from sqlalchemy import create_engine, func, and_
from sqlalchemy.exc import OperationalError, DatabaseError,StatementError
from sqlalchemy.orm import scoped_session, sessionmaker, Query

from adp_pipeline import db
from adp_pipeline.common import Common
from adp_pipeline.exceptions import InvalidJsonFormat, MethodologyTypeMissing
from adp_pipeline.services.results_database import KpiResults

SCOPED_SESSION = None


class DatabaseHelper(object):
    """
    Encapsulates helper methods for interacting with databases.
    """

    @staticmethod
    def evaluate_filters(filter_content: str):
        """
        Wraps the contents of an SQL syntax based filter string in parenthesis () and prefixes it with an AND operator.

        :param: filter_content - an SQL based filter string.
        :return:
        """
        if filter_content is None:
            return ""
        elif filter_content != "":
            return f"AND ({filter_content})"
        else:
            return filter_content

    @staticmethod
    def get_db_session(connection_string: str, connection_args: dict = None) -> scoped_session:
        """
        Using sqlalchemy create a scoped session object via the sqlalchemy engine object created from a fully qualified
        connection string passed.
        :param connection_args: Dictionary of connection arguments to be passed to sqlalchemy.create_engine()
        :param connection_string: Fully qualified connection string
        :return: scoped_session
        """
        global SCOPED_SESSION
        if SCOPED_SESSION is None:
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
            SCOPED_SESSION = scoped_session(sessionmaker(bind=db_engine))
        return SCOPED_SESSION()
    @staticmethod
    def get_db_scoped_session(connection_id: str, connection_string: str, connection_args: dict = None) -> scoped_session:
        """
        Using sqlalchemy create a scoped session object via the sqlalchemy engine object created from a fully qualified
        connection string passed.
        :param connection_id: String representing the connection ID which allows the connection pooling to be established for all sessions needing that connection_id
        :param connection_args: Dictionary of connection arguments to be passed to sqlalchemy.create_engine()
        :param connection_string: Fully qualified connection string
        :return: scoped_session
        """
        
        if SCOPED_SESSION is None:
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
            SCOPED_SESSION = scoped_session(sessionmaker(bind=db_engine))
        return SCOPED_SESSION()
    @staticmethod
    def run_query(query_obj: Query) -> Union[list, None]:
        """
        Run the SQL statement contained in the SQLAlchemy Query() object.
        :param query_obj:
        :return:
        """
        try:
            return query_obj.all()
        except (OperationalError, DatabaseError) as qe:
            adp_pipeline_app.logger.error(f"Execution of query encountered the below exception. {str(qe)}")
            return None
        except StatementError as qe:
            adp_pipeline_app.logger.error(f"{self.log_entry_key} \t\tStatement Error - Params->{qe.params} \n \t\tStatement: {qe.statement}")
            return None
