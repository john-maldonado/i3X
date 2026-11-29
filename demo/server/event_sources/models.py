"""Pydantic wire models for Industrial Events v0.4."""

from datetime import datetime
from typing import Any, Dict, List, Optional

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
    model_validator,
)


def validate_event_id(value: str) -> str:
    if not value or value != value.strip():
        raise ValueError("eventId must not be empty or have boundary whitespace")
    if "/" in value:
        raise ValueError("eventId must not contain '/'")
    if any(not character.isprintable() for character in value):
        raise ValueError("eventId must contain only printable characters")
    return value


class EventWireModel(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)


class EventTypeRefModel(EventWireModel):
    elementId: str = Field(min_length=1)
    version: str = Field(min_length=1)


class EventReferenceModel(EventWireModel):
    relationshipTypeElementId: str = Field(min_length=1)
    targetElementId: str = Field(min_length=1)


class EventTypeResponseModel(EventWireModel):
    elementId: str = Field(min_length=1)
    namespaceUri: str = Field(min_length=1)
    sourceTypeId: str = Field(min_length=1)
    displayName: str = Field(min_length=1)
    version: str = Field(min_length=1)
    baseType: Optional[EventTypeRefModel] = None
    abstract: bool = False
    event_schema: Dict[str, Any] = Field(alias="schema")


class EventDeclarationResponseModel(EventWireModel):
    elementId: str = Field(min_length=1)
    displayName: str = Field(min_length=1)
    eventTypeId: str = Field(min_length=1)
    supportedVersions: List[str]
    status: str
    references: List[EventReferenceModel] = Field(default_factory=list)
    templateForTypeElementId: Optional[str] = None
    inheritedFrom: Optional[str] = None
    instanceElementId: Optional[str] = None


class PublishEventModel(EventWireModel):
    eventId: str = Field(min_length=1)
    eventType: EventTypeRefModel
    occurredAt: AwareDatetime
    source: str = Field(min_length=1)
    declarationId: Optional[str] = Field(default=None, min_length=1)
    references: List[EventReferenceModel] = Field(default_factory=list)
    correlationId: Optional[str] = Field(default=None, min_length=1)
    causationId: Optional[str] = Field(default=None, min_length=1)
    payload: Dict[str, Any]

    @model_validator(mode="before")
    @classmethod
    def optional_members_cannot_be_null(cls, value):
        if isinstance(value, dict):
            for name in (
                "declarationId",
                "references",
                "correlationId",
                "causationId",
            ):
                if name in value and value[name] is None:
                    raise ValueError(f"{name} may be omitted but must not be null")
        return value

    @field_validator("eventId")
    @classmethod
    def event_id_is_path_safe(cls, value: str) -> str:
        return validate_event_id(value)


class EventResponseModel(PublishEventModel):
    recordedAt: AwareDatetime


class PublishReceiptModel(EventWireModel):
    eventId: str = Field(min_length=1)
    recordedAt: AwareDatetime
    duplicate: bool

    @field_validator("eventId")
    @classmethod
    def event_id_is_path_safe(cls, value: str) -> str:
        return validate_event_id(value)


class EventErrorDetailModel(EventWireModel):
    title: str
    status: int
    detail: str
    code: str


class EventErrorResponseModel(EventWireModel):
    success: bool = False
    responseDetail: EventErrorDetailModel


def event_request_dict(event: PublishEventModel) -> Dict[str, Any]:
    """Return a JSON-compatible request preserving omitted optional members."""

    return event.model_dump(
        mode="json",
        by_alias=True,
        exclude_unset=True,
        exclude_none=True,
    )
