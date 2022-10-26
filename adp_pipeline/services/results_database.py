from sqlalchemy import and_, func
from sqlalchemy.ext.declarative import declarative_base
from flask import current_app as adp_pipeline_app
from sqlalchemy.orm import Query

from adp_pipeline import db

with adp_pipeline_app.app_context():
    Base = declarative_base()
    Base.metadata.reflect(db.engine)


class BaseDatabase(object):
    """

    """
    table_args_dict = dict(autoload=True, autoload_with=db.engine)


class KpiResults(db.Model):
    __tablename__ = 'kpi_results'
    __table_args__ = BaseDatabase.table_args_dict


class KpiResults1m(Base):
    """

    """
    __tablename__ = "kpi_results_1m"
    __table_args__ = BaseDatabase.table_args_dict


class KpiResults5m(Base):
    """

    """
    __tablename__ = "kpi_results_5m"
    __table_args__ = BaseDatabase.table_args_dict


class KpiResultsQh(Base):
    """

    """
    __tablename__ = "kpi_results_qh"
    __table_args__ = BaseDatabase.table_args_dict


# @architect.install('partition', type='range', subtype='date', constraint='day', column='date_time_utc', db=adp_pipeline_app.config.get("SQLALCHEMY_DATABASE_URI"))
class KpiResultsHr(Base):
    """

    """
    __tablename__ = "kpi_results_hr"
    __table_args__ = BaseDatabase.table_args_dict


class KpiResultsDy(Base):
    """

    """
    __tablename__ = "kpi_results_dy"
    __table_args__ = BaseDatabase.table_args_dict


class KpiResultsIw(Base):
    """

    """
    __tablename__ = "kpi_results_iw"
    __table_args__ = BaseDatabase.table_args_dict


class KpiResultsWk(Base):
    """

    """
    __tablename__ = "kpi_results_wk"
    __table_args__ = BaseDatabase.table_args_dict


class KpiResultsMo(Base):
    """

    """
    __tablename__ = "kpi_results_mo"
    __table_args__ = BaseDatabase.table_args_dict


class KpiResultsYr(Base):
    """

    """
    __tablename__ = "kpi_results_yr"
    __table_args__ = BaseDatabase.table_args_dict
