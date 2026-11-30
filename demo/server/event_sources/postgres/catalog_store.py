"""Transactional reconciliation of immutable catalog definitions."""

from psycopg.types.json import Jsonb

from ..catalog import EventCatalog
from ..filtering import json_equal
from ..event_interface import EventProviderConfigurationError


def _changed(kind: str, identifier: str) -> EventProviderConfigurationError:
    return EventProviderConfigurationError(
        f"Immutable {kind} definition changed for {identifier}"
    )


def reconcile_catalog(connection, catalog: EventCatalog) -> None:
    """Apply catalog configuration while preserving immutable identities.

    The stream-head lock serializes catalog acceptance changes with publication.
    Type versions are immutable. Declaration identity/type/inheritance fields are
    immutable, while display name, active/retired status, references, and currently
    supported versions may evolve for future publication.
    """

    with connection.transaction():
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT last_position FROM i3x_events.stream_head "
                "WHERE singleton = true FOR UPDATE"
            )
            if cursor.fetchone() is None:
                raise EventProviderConfigurationError(
                    "Industrial event stream_head singleton is missing"
                )

            # A catalog is an unordered import. Compare every new assignment
            # with the previous committed high-water revision, not with siblings
            # in this transaction (which are traversed in inheritance order).
            cursor.execute(
                "SELECT element_id, MAX(version) FROM i3x_events.event_type_version "
                "GROUP BY element_id"
            )
            previous_maximum = dict(cursor.fetchall())
            for event_type in catalog.event_types:
                cursor.execute(
                    "SELECT namespace_uri, source_type_id "
                    "FROM i3x_events.event_type WHERE element_id = %s",
                    (event_type.element_id,),
                )
                existing_type = cursor.fetchone()
                stable = (event_type.namespace_uri, event_type.source_type_id)
                if existing_type is None:
                    cursor.execute(
                        "INSERT INTO i3x_events.event_type "
                        "(element_id, namespace_uri, source_type_id) VALUES (%s, %s, %s)",
                        (event_type.element_id, *stable),
                    )
                elif existing_type != stable:
                    raise _changed("event type", event_type.element_id)

                base_id = event_type.base_type[0] if event_type.base_type else None
                base_version = event_type.base_type[1] if event_type.base_type else None
                cursor.execute(
                    "SELECT display_name, abstract, base_element_id, base_version, "
                    "effective_schema FROM i3x_events.event_type_version "
                    "WHERE element_id = %s AND version = %s",
                    (event_type.element_id, event_type.version),
                )
                existing_version = cursor.fetchone()
                version_state = (
                    event_type.display_name,
                    event_type.abstract,
                    base_id,
                    base_version,
                    event_type.effective_schema,
                )
                if existing_version is None:
                    if (
                        event_type.version <= previous_maximum.get(event_type.element_id, 0)
                        and not event_type.historical_import
                    ):
                        raise EventProviderConfigurationError(
                            f"New revision {event_type.element_id}@{event_type.version} "
                            "must exceed the previous maximum"
                        )
                    cursor.execute(
                        "INSERT INTO i3x_events.event_type_version "
                        "(element_id, version, display_name, abstract, base_element_id, "
                        "base_version, effective_schema) VALUES (%s, %s, %s, %s, %s, %s, %s)",
                        (
                            event_type.element_id,
                            event_type.version,
                            event_type.display_name,
                            event_type.abstract,
                            base_id,
                            base_version,
                            Jsonb(event_type.effective_schema),
                        ),
                    )
                elif existing_version[:4] != version_state[:4] or not json_equal(
                    existing_version[4], version_state[4]
                ):
                    raise _changed(
                        "event type version",
                        f"{event_type.element_id}@{event_type.version}",
                    )

            for declaration in catalog.declarations:
                cursor.execute(
                    "SELECT event_type_id, template_for_type_element_id, inherited_from, "
                    "instance_element_id FROM i3x_events.declaration WHERE element_id = %s",
                    (declaration.element_id,),
                )
                existing_declaration = cursor.fetchone()
                identity = (
                    declaration.event_type_id,
                    declaration.template_for_type_element_id,
                    declaration.inherited_from,
                    declaration.instance_element_id,
                )
                if existing_declaration is None:
                    cursor.execute(
                        "INSERT INTO i3x_events.declaration "
                        "(element_id, display_name, event_type_id, status, "
                        "template_for_type_element_id, inherited_from, instance_element_id, "
                        "references_json) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
                        (
                            declaration.element_id,
                            declaration.display_name,
                            declaration.event_type_id,
                            declaration.status,
                            declaration.template_for_type_element_id,
                            declaration.inherited_from,
                            declaration.instance_element_id,
                            Jsonb(list(declaration.references)),
                        ),
                    )
                elif existing_declaration != identity:
                    raise _changed("declaration", declaration.element_id)
                else:
                    cursor.execute(
                        "UPDATE i3x_events.declaration SET display_name = %s, status = %s, "
                        "references_json = %s WHERE element_id = %s",
                        (
                            declaration.display_name,
                            declaration.status,
                            Jsonb(list(declaration.references)),
                            declaration.element_id,
                        ),
                    )

                cursor.execute(
                    "DELETE FROM i3x_events.declaration_version WHERE declaration_id = %s",
                    (declaration.element_id,),
                )
                for version in declaration.supported_versions:
                    cursor.execute(
                        "INSERT INTO i3x_events.declaration_version "
                        "(declaration_id, event_type_id, version) VALUES (%s, %s, %s)",
                        (declaration.element_id, declaration.event_type_id, version),
                    )
