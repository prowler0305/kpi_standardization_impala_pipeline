import os
from distutils.util import strtobool


class BaseConfig:
    POD_HOSTNAME = os.environ.get('HOSTNAME', 'KPI Impala Pipeline')
    BACKEND_DB_VENDOR = os.environ.get("backend_db_vendor", "oracle")
    SECRET_KEY = os.environ.get("kpi_secret_key") or "andrew_did_it"
    JSON_SORT_KEYS = False
    PROPAGATE_EXCEPTIONS = True
    THREADED = True
    PREFERRED_URL_SCHEME = "https"
    USE_RELOADER = False
    SQLALCHEMY_TRACK_MODIFICATIONS = False
    SERVICE_NAME = os.environ.get("odb_service_name", "KPISDEV_APP")
    INTERNAL_DB_SCHEMA = os.environ.get("internal_schema", "KPIS_DEV")
    SQLALCHEMY_PG_DATABASE_URI = 'postgresql://{}:{}@{}:{}/{}'.format(os.environ.get('db_user'),
                                                                      os.environ.get('db_pass'),
                                                                      os.environ.get('db_host'),
                                                                      os.environ.get('db_port'),
                                                                      os.environ.get('db_name'))
    SQLALCHEMY_ORACLE_DATABASE_URI = 'oracle+cx_oracle://{}:{}@(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST={})(PORT={}))(CONNECT_DATA=(SERVICE_NAME={})))/?encoding=UTF-8&nencoding=UTF-8'.format(
        os.environ.get('db_user'), os.environ.get('db_pass'),
        os.environ.get('db_host'), os.environ.get('db_port'),
        SERVICE_NAME)
    if BACKEND_DB_VENDOR == 'oracle':
        SQLALCHEMY_DATABASE_URI = SQLALCHEMY_ORACLE_DATABASE_URI
    else:
        SQLALCHEMY_DATABASE_URI = SQLALCHEMY_PG_DATABASE_URI
    KPI_REST_API_BASE_URL = os.environ.get("kpi_api_url")
    EMAIL_SERVICE_ENABLED = False
    MAIL_SERVER = "Corpmta.uscc.com"
    MAIL_PORT = 25
    MAIL_DEBUG = False
    MAIL_DEFAULT_SENDER = 'KPI_Standardization_Platform@noreply.com'
    KPI_PLATFORM_CONFIG_FILE = os.environ.get("kpi_platform_config_file")

    KINIT_LOCATION = os.environ.get("kinit_location", "/usr/bin/kinit")
    KEYTAB_FILE_LOC = os.environ.get("keytab_file".upper())
    KEYTAB_PRINCIPLE = os.environ.get("keytab_principle")
    KRB_REFRESH_TIME = int(os.environ.get("krb_refresh_time", "28800"))
    PARTITION_TIMEOUT_MS = int(os.environ.get("partition_timeout_ms", "30000"))  # INFO: timeout in milliseconds
    SQLALCHEMY_ENGINE_OPTIONS = {
        "max_overflow": int(os.environ.get("results_max_overflow", "30")),
        "pool_size": int(os.environ.get("results_pool_size", "30")),
            "pool_timeout": int(os.environ.get("results_pool_timeout", "30")),
            "pool_recycle": int(os.environ.get("results_pool_recycle", "900"))
    }
    SRC_MAX_OVERFLOW = int(os.environ.get("src_max_overflow", "20"))
    SRC_POOL_SIZE = int(os.environ.get("src_pool_size", "10"))
    SRC_POOL_TIMEOUT = int(os.environ.get("src_pool_timeout", "60"))
    SRC_POOL_RECYCLE = int(os.environ.get("src_pool_recycle", "300"))
    POOL_LOGGING_LEVEL = os.environ.get("POOL_LOGGING_LEVEL", "INFO").upper()
    EMAIL_EXCEPTION_EXCLUSION_LIST = os.environ.get("email_exception_exclusion_list", "TimeoutError").split(",")


class LocalConfig(BaseConfig):
    DEBUG = strtobool(os.environ.get("DEBUG", "True"))
    PORT = int(os.environ.get("PORT", 5000))
    HOST = os.environ.get("HOST") or "localhost"
    PREFERRED_URL_SCHEME = "http"
    SQLALCHEMY_ECHO = strtobool(os.environ.get("sqlalchemy_echo", "False"))
    USE_RELOADER = True
    INTERNAL_DB_SCHEMA = os.environ.get("internal_schema", "KPIS_DEV")


class DevelopmentConfig(BaseConfig):
    DEBUG = False
    PORT = os.environ.get("PORT", 8080)
    HOST = os.environ.get("HOST", "0.0.0.0")
    INTERNAL_DB_SCHEMA = os.environ.get("internal_schema", "KPIS_DEV")


class QaConfig(BaseConfig):
    DEBUG = False
    PORT = os.environ.get("PORT", 8080)
    HOST = os.environ.get("HOST", "0.0.0.0")
    INTERNAL_DB_SCHEMA = os.environ.get("internal_schema", "KPIS_SQA")


class UatConfig(BaseConfig):
    DEBUG = False
    PORT = os.environ.get("PORT", 8080)
    HOST = os.environ.get("HOST", "0.0.0.0")
    INTERNAL_DB_SCHEMA = os.environ.get("internal_schema", "KPIS_UAT")


class StgConfig(BaseConfig):
    DEBUG = False
    PORT = os.environ.get("PORT", 8080)
    HOST = os.environ.get("HOST", "0.0.0.0")
    INTERNAL_DB_SCHEMA = os.environ.get("internal_schema", "KPIS_STG")


class ProductionConfig(BaseConfig):
    DEBUG = False
    PORT = os.environ.get("PORT", 8080)
    HOST = os.environ.get("HOST", "0.0.0.0")
    SERVICE_NAME = os.environ.get("odb_service_name", "KPISPROD_APP")
    EMAIL_SERVICE_ENABLED = True
    SQLALCHEMY_ORACLE_DATABASE_URI = 'oracle+cx_oracle://{}:{}@(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST={})(PORT={}))(CONNECT_DATA=(SERVICE_NAME={})))/?encoding=UTF-8&nencoding=UTF-8'.format(
        os.environ.get('db_user'), os.environ.get('db_pass'),
        os.environ.get('db_host'), os.environ.get('db_port'),
        SERVICE_NAME)
    SQLALCHEMY_PG_DATABASE_URI = 'postgresql://{}:{}@{}:{}/{}'.format(os.environ.get('db_user'),
                                                                      os.environ.get('db_pass'),
                                                                      os.environ.get('db_host'),
                                                                      os.environ.get('db_port'),
                                                                      os.environ.get('db_name'))
    if BaseConfig.BACKEND_DB_VENDOR == 'oracle':
        SQLALCHEMY_DATABASE_URI = SQLALCHEMY_ORACLE_DATABASE_URI
    else:
        SQLALCHEMY_DATABASE_URI = SQLALCHEMY_PG_DATABASE_URI
