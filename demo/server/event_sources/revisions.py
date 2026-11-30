"""Event schema revisions, independent of the core object version convention."""

from typing import Annotated

from pydantic import BeforeValidator, Field


MAX_REVISION = 2_147_483_647


def revision(value: object) -> int:
    # JSON Schema integer includes numbers such as 1.0. Python bool is an int.
    if type(value) is float and value.is_integer():
        value = int(value)
    if type(value) is not int or not 1 <= value <= MAX_REVISION:
        raise ValueError(
            "event schema version must be a JSON integer between 1 and 2147483647"
        )
    return value


def query_revision(value: object) -> int:
    if isinstance(value, str) and value.isascii() and value.isdecimal():
        digits = value.lstrip("0")
        if 0 < len(digits) <= 10:
            return revision(int(digits))
    return revision(value)


SchemaRevision = Annotated[int, Field(ge=1, le=MAX_REVISION), BeforeValidator(revision)]
QueryRevision = Annotated[
    int, Field(ge=1, le=MAX_REVISION), BeforeValidator(query_revision)
]
