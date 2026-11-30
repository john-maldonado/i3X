"""HTTP adapter for reliable Industrial Events subscriptions."""

import json
from typing import List

from fastapi import APIRouter, Depends, Request
from fastapi.encoders import jsonable_encoder
from fastapi.responses import StreamingResponse

from event_sources.models import (
    EventAcknowledgeModel,
    EventBatchModel,
    EventClientModel,
    EventRegisterModel,
    EventRegistrationModel,
    EventSubscriptionCreateModel,
    EventSubscriptionKeyModel,
    EventSubscriptionModel,
    EventSyncModel,
    EventUnregisterModel,
    event_wire_dict,
)
from event_sources.auth_http import authorized_frames, check_delivery_grant
from models import SuccessResponse
from .events import (
    EVENT_ERROR_RESPONSES,
    get_event_provider,
    get_event_security_context,
)
from .utils import success_response


event_subscriptions = APIRouter(prefix="", tags=["Industrial Event Subscriptions"])
SSE_RESPONSE_HEADERS = {
    "Cache-Control": "no-cache",
    "Content-Encoding": "identity",
    "X-Accel-Buffering": "no",
}


def encode_sse_frame(frame) -> str:
    data = json.dumps(
        jsonable_encoder(frame["data"]),
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return f"event: {frame['event']}\ndata: {data}\n\n"


@event_subscriptions.post(
    "/eventsubscriptions",
    operation_id="createEventSubscription",
    response_model=SuccessResponse[EventSubscriptionModel],
    response_model_exclude_none=True,
    response_model_exclude_unset=True,
    responses=EVENT_ERROR_RESPONSES,
)
async def create_event_subscription(
    request: Request,
    body: EventSubscriptionCreateModel,
    provider=Depends(get_event_provider),
):
    principal_id, scope_id = get_event_security_context(request)
    result = await provider.create_subscription(
        event_wire_dict(body), principal_id=principal_id, scope_id=scope_id
    )
    return success_response(result)


@event_subscriptions.post(
    "/eventsubscriptions/list",
    operation_id="listEventSubscriptions",
    response_model=SuccessResponse[List[EventSubscriptionModel]],
    response_model_exclude_none=True,
    response_model_exclude_unset=True,
    responses=EVENT_ERROR_RESPONSES,
)
async def list_event_subscriptions(
    request: Request,
    body: EventClientModel,
    provider=Depends(get_event_provider),
):
    principal_id, scope_id = get_event_security_context(request)
    result = await provider.list_subscriptions(
        body.clientId, principal_id=principal_id, scope_id=scope_id
    )
    return success_response(result)


@event_subscriptions.post(
    "/eventsubscriptions/register",
    operation_id="registerEvents",
    response_model=SuccessResponse[EventRegistrationModel],
    response_model_exclude_none=True,
    response_model_exclude_unset=True,
    responses=EVENT_ERROR_RESPONSES,
)
async def register_events(
    request: Request,
    body: EventRegisterModel,
    provider=Depends(get_event_provider),
):
    principal_id, scope_id = get_event_security_context(request)
    result = await provider.register(
        event_wire_dict(body), principal_id=principal_id, scope_id=scope_id
    )
    return success_response(result)


@event_subscriptions.post(
    "/eventsubscriptions/unregister",
    operation_id="unregisterEvents",
    response_model=SuccessResponse[None],
    responses=EVENT_ERROR_RESPONSES,
)
async def unregister_events(
    request: Request,
    body: EventUnregisterModel,
    provider=Depends(get_event_provider),
):
    principal_id, scope_id = get_event_security_context(request)
    await provider.unregister(
        event_wire_dict(body), principal_id=principal_id, scope_id=scope_id
    )
    return success_response(None)


@event_subscriptions.post(
    "/eventsubscriptions/acknowledge",
    operation_id="acknowledgeEvents",
    response_model=SuccessResponse[None],
    responses=EVENT_ERROR_RESPONSES,
)
async def acknowledge_events(
    request: Request,
    body: EventAcknowledgeModel,
    provider=Depends(get_event_provider),
):
    principal_id, scope_id = get_event_security_context(request)
    await provider.acknowledge(
        event_wire_dict(body), principal_id=principal_id, scope_id=scope_id
    )
    return success_response(None)


@event_subscriptions.post(
    "/eventsubscriptions/sync",
    operation_id="syncEventSubscription",
    response_model=SuccessResponse[EventBatchModel],
    response_model_exclude_none=True,
    responses=EVENT_ERROR_RESPONSES,
)
async def sync_event_subscription(
    request: Request,
    body: EventSyncModel,
    provider=Depends(get_event_provider),
):
    principal_id, scope_id = get_event_security_context(request)
    result = await provider.sync(
        event_wire_dict(body), principal_id=principal_id, scope_id=scope_id
    )
    await check_delivery_grant(request)
    return success_response(result)


@event_subscriptions.post(
    "/eventsubscriptions/stream",
    operation_id="streamEventSubscription",
    response_class=StreamingResponse,
    responses={**EVENT_ERROR_RESPONSES, 200: {"content": {"text/event-stream": {"schema": {"type": "string"}}}}},
)
async def stream_event_subscription(
    request: Request,
    body: EventSubscriptionKeyModel,
    provider=Depends(get_event_provider),
):
    principal_id, scope_id = get_event_security_context(request)
    frames = await provider.stream(
        event_wire_dict(body), principal_id=principal_id, scope_id=scope_id
    )

    async def encode_frames():
        async for frame in authorized_frames(request, frames):
            yield encode_sse_frame(frame)

    return StreamingResponse(
        encode_frames(),
        media_type="text/event-stream",
        headers=SSE_RESPONSE_HEADERS,
    )


@event_subscriptions.post(
    "/eventsubscriptions/delete",
    operation_id="deleteEventSubscription",
    response_model=SuccessResponse[None],
    responses=EVENT_ERROR_RESPONSES,
)
async def delete_event_subscription(
    request: Request,
    body: EventSubscriptionKeyModel,
    provider=Depends(get_event_provider),
):
    principal_id, scope_id = get_event_security_context(request)
    await provider.delete_subscription(
        event_wire_dict(body), principal_id=principal_id, scope_id=scope_id
    )
    return success_response(None)
