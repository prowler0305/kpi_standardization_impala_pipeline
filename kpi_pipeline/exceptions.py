class InvalidJsonFormat(Exception):
    def __init__(self, error_data):
        self.error_data = error_data


class MethodologyTypeMissing(Exception):
    """Exception raised when the details of a methodology type is missing from a Kpi Definition"""
    def __init__(self, kpi_id, methodology_id):
        self.kpi_id = kpi_id
        self.methodology_id = methodology_id
        self.message = f"KPI Definition {self.kpi_id} is missing methodology type data. " \
                       f"Methodology ID defined: {self.methodology_id}"
        super().__init__(self.message)

    def __str__(self):
        return self.message


class WriteAttributeError(Exception):
    """Custom Exception to be raised when trying to mutate a read-only class attribute property"""
    pass


class RetrieveSourceDataError(Exception):
    """
    Exception thrown by the lower level database interface method indicating the sql statement asked to be executed
    failed in some way in which the specific exception was caught by SQLAlchemy.
    """
    pass
