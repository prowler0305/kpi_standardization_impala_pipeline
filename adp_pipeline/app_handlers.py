from flask import current_app as adp_pipeline_app

import adp_pipeline.services.database_helpers as db_helper


@adp_pipeline_app.teardown_appcontext
def shutdown_session(exception=None):
    """
    Enables Flask to automatically remove database sessions at the end of the request or when the application shuts
    down.
    :param exception: Needed so if this is called due to an unhandled exception thrown during the request.
    :return:
    """
    if db_helper.SCOPED_SESSION is not None:
        adp_pipeline_app.logger.warning("Scoped Sessions intentionally removed")
        db_helper.SCOPED_SESSION.remove()
        db_helper.SCOPED_SESSION = None
