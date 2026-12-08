from pathlib import Path

from .encoding import decode

_FIXTURES = Path(__file__).resolve().parent.parent / "fixtures"


def transect():
    return decode((_FIXTURES / "transect.json").read_bytes())
