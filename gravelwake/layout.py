import re
from uuid import uuid4

CATALOG = "catalog.gwc"
LOG_NAME = re.compile(r"log-[0-9a-f]{32}\.gwl\Z")
RUN_NAME = re.compile(r"run-[0-9a-f]{32}\.gws\Z")
STAGING_NAME = re.compile(r"\.gw-stage-[a-z0-9_]{8}\Z")


def new_log():
    return f"log-{uuid4().hex}.gwl"


def new_run():
    return f"run-{uuid4().hex}.gws"


def owned(name):
    return bool(LOG_NAME.fullmatch(name) or RUN_NAME.fullmatch(name)
                or STAGING_NAME.fullmatch(name))
