"""Strawberry GraphQL schema and FastAPI router factory for NEUROGRID."""

import strawberry
from strawberry.fastapi import GraphQLRouter

from app.core.config import Settings, get_settings
from app.graphql.context import get_graphql_context
from app.graphql.dependencies import NeurogridSecurityExtension
from app.graphql.mutations import Mutation
from app.graphql.queries import Query
from app.graphql.subscriptions import Subscription

schema = strawberry.Schema(
    query=Query,
    mutation=Mutation,
    subscription=Subscription,
    extensions=[NeurogridSecurityExtension],
)


def create_graphql_router(settings: Settings | None = None) -> GraphQLRouter:
    """Create the FastAPI GraphQLRouter with dev-only GraphiQL IDE."""
    resolved_settings = settings or get_settings()
    graphql_ide = "graphiql" if resolved_settings.is_development else None
    return GraphQLRouter(
        schema,
        context_getter=get_graphql_context,
        graphql_ide=graphql_ide,
    )
