"""Bridge trusted deployment authentication to the demo's HTTP and SSE paths."""

import asyncio
from contextlib import suppress
from importlib import import_module
from inspect import isawaitable

from starlette._utils import get_route_path
from starlette.requests import Request
from starlette.responses import JSONResponse

from .event_interface import EventProviderConfigurationError, EventProviderError
from .security import EventAccess


def configure_security(settings):
    if settings is None:
        return None
    if not isinstance(settings, dict):
        raise EventProviderConfigurationError("security must configure an authenticator")
    try:
        module, name = settings["authenticator"].split(":")
        authenticator = getattr(import_module(module), name)
    except (KeyError, ValueError, ImportError, AttributeError, TypeError) as exc:
        raise EventProviderConfigurationError("Cannot load the configured security authenticator") from exc
    require_https = settings.get("require_https", True)
    if not callable(authenticator) or not isinstance(require_https, bool):
        raise EventProviderConfigurationError("Invalid authenticator or require_https setting")
    return authenticator, require_https


async def authenticate(request):
    authenticator, require_https = request.app.state.http_security
    if require_https and request.url.scheme != "https":
        raise EventProviderError(403, "FORBIDDEN", "HTTPS is required")
    result = await asyncio.to_thread(authenticator, request)
    if isawaitable(result):
        result = await result
    if result is None:
        raise EventProviderError(401, "UNAUTHENTICATED", "Authentication is required")
    if not isinstance(result, EventAccess):
        raise TypeError("Authenticator must return EventAccess or None")
    return result


async def check_delivery_grant(request):
    original = getattr(request.state, "event_access", None)
    if original is not None and await authenticate(request) != original:
        raise EventProviderError(403, "FORBIDDEN", "Delivery authorization has changed")


class AuthenticationMiddleware:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope["app"].state.http_security is None:
            return await self.app(scope, receive, send)
        path = get_route_path(scope)
        if path == "/info" and scope["method"] in ("HEAD", "GET"):
            return await self.app(scope, receive, send)
        try:
            access = await authenticate(Request(scope))
        except EventProviderError as exc:
            detail = {"title": "Unauthorized" if exc.status == 401 else "Forbidden",
                      "status": exc.status, "detail": exc.detail}
            if path.startswith("/event"):
                detail["code"] = exc.code
            response = JSONResponse({"success": False, "responseDetail": detail}, status_code=exc.status)
            return await response(scope, receive, send)
        scope.setdefault("state", {})["event_access"] = access
        await self.app(scope, receive, send)


async def authorized_frames(request, frames):
    """Renew the original grant while idle and before releasing each buffered frame."""
    original = getattr(request.state, "event_access", None)
    pending = None
    try:
        if original is None:
            async for frame in frames:
                yield frame
            return
        while True:
            if pending is None:
                pending = asyncio.ensure_future(anext(frames))
            done, _ = await asyncio.wait((pending,), timeout=1.0)
            await check_delivery_grant(request)
            if done:
                frame = pending.result()
                pending = None
                yield frame
    except StopAsyncIteration:
        return
    except EventProviderError as exc:
        if exc.status not in (401, 403, 409):
            raise
    finally:
        if pending is not None:
            pending.cancel()
            with suppress(asyncio.CancelledError, StopAsyncIteration, EventProviderError):
                await pending
        if hasattr(frames, "aclose"):
            await frames.aclose()
