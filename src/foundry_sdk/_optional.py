"""Keep native TL operations opt-in for remote clients."""

from importlib.util import find_spec

from .errors import GatewayError


def has_legithon() -> bool:
    return find_spec("legithon") is not None


def require_legithon() -> None:
    if not has_legithon():
        raise GatewayError("This operation requires the Legithon wheel matching your Gateway")
