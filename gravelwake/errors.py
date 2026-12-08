class RequestError(Exception):
    def __init__(self, message, status=400, **details):
        super().__init__(message)
        self.status = status
        self.details = details


class VolumeError(Exception):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code
