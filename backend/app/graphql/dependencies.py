"""GraphQL security extensions: query depth, alias limits, and introspection control."""

from typing import Dict, List

from graphql import GraphQLError
from graphql.language import (
    FieldNode,
    FragmentDefinitionNode,
    FragmentSpreadNode,
    InlineFragmentNode,
    OperationDefinitionNode,
    SelectionSetNode,
)
from strawberry.extensions import SchemaExtension

from app.core.config import Settings, get_settings


def _measure_selection_set(
    selection_set: SelectionSetNode,
    fragments: Dict[str, FragmentDefinitionNode],
    *,
    depth: int,
    visited_fragments: set[str],
    counters: Dict[str, int],
) -> None:
    if depth > counters["max_depth"]:
        counters["max_depth"] = depth

    for selection in selection_set.selections:
        if isinstance(selection, FieldNode):
            if selection.alias is not None:
                counters["aliases"] += 1
            if selection.name.value in ("__schema", "__type"):
                counters["introspection"] = 1
            if selection.selection_set is not None:
                _measure_selection_set(
                    selection.selection_set,
                    fragments,
                    depth=depth + 1,
                    visited_fragments=visited_fragments,
                    counters=counters,
                )
        elif isinstance(selection, InlineFragmentNode):
            if selection.selection_set is not None:
                _measure_selection_set(
                    selection.selection_set,
                    fragments,
                    depth=depth,
                    visited_fragments=visited_fragments,
                    counters=counters,
                )
        elif isinstance(selection, FragmentSpreadNode):
            frag_name = selection.name.value
            if frag_name in visited_fragments:
                continue
            frag = fragments.get(frag_name)
            if frag is not None and frag.selection_set is not None:
                visited_fragments.add(frag_name)
                _measure_selection_set(
                    frag.selection_set,
                    fragments,
                    depth=depth,
                    visited_fragments=visited_fragments,
                    counters=counters,
                )
                visited_fragments.discard(frag_name)


class NeurogridSecurityExtension(SchemaExtension):
    """Enforces query depth, alias complexity, and production introspection limits."""

    def on_validate(self):
        context = self.execution_context.context
        settings: Settings = getattr(context, "settings", None) or get_settings()

        document = self.execution_context.graphql_document
        if document is not None:
            fragments: Dict[str, FragmentDefinitionNode] = {
                defn.name.value: defn
                for defn in document.definitions
                if isinstance(defn, FragmentDefinitionNode)
            }

            counters = {"max_depth": 0, "aliases": 0, "introspection": 0}
            for defn in document.definitions:
                if (
                    isinstance(defn, OperationDefinitionNode)
                    and defn.selection_set is not None
                ):
                    _measure_selection_set(
                        defn.selection_set,
                        fragments,
                        depth=1,
                        visited_fragments=set(),
                        counters=counters,
                    )

            errors: List[GraphQLError] = list(
                self.execution_context.pre_execution_errors or []
            )

            if (
                counters["introspection"]
                and settings.APP_ENV == "production"
                and not settings.GRAPHQL_ALLOW_INTROSPECTION_IN_PRODUCTION
            ):
                errors.append(
                    GraphQLError("GraphQL introspection is disabled in production.")
                )

            if counters["max_depth"] > settings.GRAPHQL_MAX_QUERY_DEPTH:
                errors.append(
                    GraphQLError(
                        f"Query depth {counters['max_depth']} exceeds maximum allowed depth of "
                        f"{settings.GRAPHQL_MAX_QUERY_DEPTH}."
                    )
                )

            if counters["aliases"] > settings.GRAPHQL_MAX_ALIASES:
                errors.append(
                    GraphQLError(
                        f"Query alias count {counters['aliases']} exceeds maximum allowed aliases of "
                        f"{settings.GRAPHQL_MAX_ALIASES}."
                    )
                )

            if errors:
                self.execution_context.pre_execution_errors = errors
        yield
