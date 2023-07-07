from werkzeug.exceptions import HTTPException


class InternalServerError(HTTPException):
    pass


errors = {
    "InternalServerError": {
        "message": "An internal error has occurred.",
        "status": 500
    }
}
