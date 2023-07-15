
from sqlalchemy.ext.declarative import declarative_base
from flask import current_app as kpi_pipeline_app


from kpi_pipeline import db

with kpi_pipeline_app.app_context():
    Base = declarative_base()
    Base.metadata.reflect(db.engine)


class BaseDatabase(object):
    """

    """
    table_args_dict = dict(autoload=True, autoload_with=db.engine)


class KpiResults(db.Model):
    __tablename__ = 'kpi_results'
    __table_args__ = BaseDatabase.table_args_dict



