"""HTTP adapter for Industrial Events catalog and immutable occurrences."""

from typing import List, Optional, Tuple

from fastapi import APIRouter, Depends, Query, Request

from event_sources.revisions import QueryRevision
from event_sources.event_interface import EventProviderError
from event_sources.security import ALL, Scope
from event_sources.models import (
    EventDeclarationResponseModel,
    EventErrorResponseModel,
    EventPageModel,
    EventQueryModel,
    EventResponseModel,
    EventTypeResponseModel,
    PublishEventModel,
    PublishReceiptModel,
    event_query_dict,
    event_request_dict,
    validate_event_id,
)
from models import SuccessResponse
from .utils import success_response


events = APIRouter(prefix="", tags=["Industrial Events"])

EVENT_ERROR_RESPONSES = {
    status: {"model": EventErrorResponseModel, "description": description}
    for status, description in {
        400: "Malformed request",
        401: "Unauthenticated",
        403: "Forbidden",
        404: "Not found",
        409: "Conflict",
        410: "History or cursor unavailable",
        422: "Invalid event schema, type, declaration, filter, or cursor",
        429: "Rate limited",
        500: "Internal error",
        501: "Capability unsupported",
        503: "Temporarily unavailable",
    }.items()
}


def get_event_provider(request: Request):
    access = getattr(request.state, "event_access", None)
    if access is not None:
        access.scope.require_operation(request.scope["route"].operation_id)
    provider = getattr(request.app.state, "event_provider", None)
    if provider is None:
        raise EventProviderError(
            501,
            "CAPABILITY_UNSUPPORTED",
            "Industrial Events extension is not enabled",
        )
    if access is not None and access.scope != ALL and not getattr(provider, "supports_event_policy", False):
        raise EventProviderError(403, "FORBIDDEN", "Provider cannot enforce the deployment policy")
    return provider


def get_event_security_context(request: Request) -> Tuple[str, Scope]:
    access = getattr(request.state, "event_access", None)
    if access is not None:
        return access.principal_id, access.scope
    context = getattr(request.app.state, "event_security_context", {})
    return (
        context.get("principal_id", "anonymous-development"),
        context.get("scope_id", "development-all"),
    )


@events.get(
    "/eventtypes",
    operation_id="listEventTypes",
    response_model=SuccessResponse[List[EventTypeResponseModel]],
    response_model_exclude_none=True,
    responses=EVENT_ERROR_RESPONSES,
)
async def list_event_types(
    request: Request,
    namespaceUri: Optional[str] = Query(default=None, min_length=1),
    elementId: Optional[str] = Query(default=None, min_length=1),
    version: Optional[QueryRevision] = Query(default=None),
    provider=Depends(get_event_provider),
):
    principal_id, scope_id = get_event_security_context(request)
    result = await provider.list_event_types(
        namespace_uri=namespaceUri,
        element_id=elementId,
        version=version,
        principal_id=principal_id,
        scope_id=scope_id,
    )
    return success_response(result)


@events.get(
    "/eventdeclarations",
    operation_id="listEventDeclarations",
    response_model=SuccessResponse[List[EventDeclarationResponseModel]],
    response_model_exclude_none=True,
    responses=EVENT_ERROR_RESPONSES,
)
async def list_event_declarations(
    request: Request,
    relatedElementId: Optional[str] = Query(default=None, min_length=1),
    templateForTypeElementId: Optional[str] = Query(default=None, min_length=1),
    eventTypeId: Optional[str] = Query(default=None, min_length=1),
    declarationId: Optional[str] = Query(default=None, min_length=1),
    status: Optional[str] = Query(default=None, pattern="^(active|retired)$"),
    provider=Depends(get_event_provider),
):
    principal_id, scope_id = get_event_security_context(request)
    filters = {
        "relatedElementId": relatedElementId,
        "templateForTypeElementId": templateForTypeElementId,
        "eventTypeId": eventTypeId,
        "declarationId": declarationId,
        "status": status,
    }
    result = await provider.list_event_declarations(
        filters=filters,
        principal_id=principal_id,
        scope_id=scope_id,
    )
    return success_response(result)


@events.post(
    "/events",
    operation_id="publishEvent",
    response_model=SuccessResponse[PublishReceiptModel],
    responses=EVENT_ERROR_RESPONSES,
)
async def publish_event(
    request: Request,
    event: PublishEventModel,
    provider=Depends(get_event_provider),
):
    principal_id, scope_id = get_event_security_context(request)
    receipt = await provider.publish_event(
        event_request_dict(event),
        principal_id=principal_id,
        scope_id=scope_id,
    )
    return success_response(receipt)


@events.post(
    "/events/query",
    operation_id="queryEvents",
    response_model=SuccessResponse[EventPageModel],
    response_model_exclude_none=True,
    responses=EVENT_ERROR_RESPONSES,
)
async def query_events(
    request: Request,
    query: EventQueryModel,
    provider=Depends(get_event_provider),
):
    principal_id, scope_id = get_event_security_context(request)
    page = await provider.query_events(
        event_query_dict(query),
        principal_id=principal_id,
        scope_id=scope_id,
    )
    return success_response(page)


@events.get(
    "/events/{eventId}",
    operation_id="getEvent",
    response_model=SuccessResponse[EventResponseModel],
    response_model_exclude_none=True,
    responses=EVENT_ERROR_RESPONSES,
)
async def get_event(
    eventId: str,
    request: Request,
    provider=Depends(get_event_provider),
):
    try:
        event_id = validate_event_id(eventId)
    except ValueError as error:
        raise EventProviderError(400, "INVALID_REQUEST", str(error)) from error
    principal_id, scope_id = get_event_security_context(request)
    result = await provider.get_event(
        event_id,
        principal_id=principal_id,
        scope_id=scope_id,
    )
    if result is None:
        raise EventProviderError(404, "NOT_FOUND", "Event was not found")
    return success_response(result)
