from flask import current_app as kpi_pipeline_app

import kpi_pipeline.services.database_helpers as db_helper


@kpi_pipeline_app.teardown_appcontext
def shutdown_session(exception=None):
    """
    Enables Flask to automatically remove database sessions at the end of the request or when the application shuts
    down.
    :param exception: Needed so if this is called due to an unhandled exception thrown during the request.
    :return:
    """
    if db_helper.SCOPED_SESSION is not None:
        kpi_pipeline_app.logger.warning("Scoped Sessions intentionally removed")
        db_helper.SCOPED_SESSION.remove()
        db_helper.SCOPED_SESSION = None
