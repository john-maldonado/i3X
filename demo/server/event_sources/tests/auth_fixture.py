"""Uniform authenticated fixture for the disposable black-box conformance server."""

import hmac
import os

from event_sources.security import EventAccess


def authenticate(request):
    authorization = request.headers.get("authorization", "")
    scheme, _, token = authorization.partition(" ")
    if scheme.lower() != "bearer" or not token or not token.isascii():
        return None
    for variable, principal in (("I3X_TEST_TOKEN", "conformance-primary"),
                                ("I3X_TEST_OTHER_TOKEN", "conformance-other")):
        expected = os.environ.get(variable)
        if expected and hmac.compare_digest(token.encode(), expected.encode()):
            return EventAccess(principal)
    return None
