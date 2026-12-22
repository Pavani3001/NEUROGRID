"""Centralized GraphQL error classification and safe error sanitization."""

import logging
import uuid
from typing import Any, Optional

import strawberry
from pydantic import ValidationError
from sqlalchemy.exc import IntegrityError, SQLAlchemyError

from app.core.database import DatabaseNotConfiguredError
from app.core.exceptions import AppError, NotFoundError
from app.orchestration.schemas import WorkflowValidationError

logger = logging.getLogger("neurogrid.graphql.errors")


@strawberry.type
class GraphQLErrorDetail:
    """Structured, secret-safe error payload returned in GraphQL responses."""

    code: str
    message: str
    field: Optional[str] = None
    correlation_id: Optional[str] = None


class GraphQLServiceError(Exception):
    """Domain-safe GraphQL error carrying a structured code and safe message."""

    def __init__(
        self,
        message: str,
        *,
        code: str = "bad_request",
        field: Optional[str] = None,
        correlation_id: Optional[uuid.UUID] = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.code = code
        self.field = field
        self.correlation_id = str(correlation_id) if correlation_id else None


def map_exception_to_error_detail(
    exc: Exception,
    *,
    correlation_id: Optional[uuid.UUID] = None,
) -> GraphQLErrorDetail:
    """Map an internal exception to a safe GraphQLErrorDetail without leaking internals."""
    corr_str = str(correlation_id) if correlation_id else None

    if isinstance(exc, GraphQLServiceError):
        return GraphQLErrorDetail(
            code=exc.code,
            message=exc.message,
            field=exc.field,
            correlation_id=exc.correlation_id or corr_str,
        )
    if isinstance(exc, NotFoundError):
        return GraphQLErrorDetail(
            code="not_found",
            message=exc.message,
            correlation_id=corr_str,
        )
    if isinstance(exc, PermissionError):
        return GraphQLErrorDetail(
            code="unauthorized",
            message=str(exc) or "Unauthorized operation.",
            correlation_id=corr_str,
        )
    if isinstance(exc, WorkflowValidationError):
        return GraphQLErrorDetail(
            code="workflow_validation_error",
            message=str(exc),
            correlation_id=corr_str,
        )
    if isinstance(exc, ValidationError):
        return GraphQLErrorDetail(
            code="validation_error",
            message="Input failed schema validation.",
            correlation_id=corr_str,
        )
    if isinstance(exc, ValueError):
        return GraphQLErrorDetail(
            code="invalid_input",
            message=str(exc),
            correlation_id=corr_str,
        )
    if isinstance(exc, DatabaseNotConfiguredError):
        logger.warning(
            "Database not configured during GraphQL operation (correlation_id=%s)",
            corr_str,
        )
        return GraphQLErrorDetail(
            code="database_unavailable",
            message="Database is not configured.",
            correlation_id=corr_str,
        )
    if isinstance(exc, IntegrityError):
        orig = getattr(exc, "orig", None)
        sqlstate = getattr(orig, "sqlstate", None) or getattr(orig, "pgcode", None)
        constraint = getattr(orig, "constraint_name", None)
        logger.warning(
            "Database integrity error during GraphQL operation (sqlstate=%s, constraint=%s, correlation_id=%s)",
            sqlstate,
            constraint,
            corr_str,
        )
        if sqlstate == "23505":
            return GraphQLErrorDetail(
                code="conflict",
                message="A record with that name or unique value already exists.",
                correlation_id=corr_str,
            )
        if sqlstate in ("23514", "23502"):
            return GraphQLErrorDetail(
                code="invalid_input",
                message="Input violates a database constraint.",
                correlation_id=corr_str,
            )
        if sqlstate == "23503":
            return GraphQLErrorDetail(
                code="invalid_input",
                message="Referenced record does not exist.",
                correlation_id=corr_str,
            )
        return GraphQLErrorDetail(
            code="database_constraint_error",
            message="A database constraint was violated.",
            correlation_id=corr_str,
        )
    if isinstance(exc, SQLAlchemyError):
        logger.error(
            "Database error during GraphQL operation (%s, correlation_id=%s)",
            type(exc).__name__,
            corr_str,
        )
        return GraphQLErrorDetail(
            code="database_error",
            message="A database operation failed.",
            correlation_id=corr_str,
        )
    if isinstance(exc, AppError):
        logger.warning(
            "Application error [%s] in GraphQL (correlation_id=%s): %s",
            exc.code,
            corr_str,
            exc.message,
        )
        return GraphQLErrorDetail(
            code=exc.code,
            message=exc.message,
            correlation_id=corr_str,
        )

    logger.error(
        "Unexpected error in GraphQL resolver (%s, correlation_id=%s)",
        type(exc).__name__,
        corr_str,
    )
    return GraphQLErrorDetail(
        code="internal_error",
        message="An unexpected internal error occurred.",
        correlation_id=corr_str,
    )


def raise_safe_graphql_error(
    exc: Exception, *, correlation_id: Optional[uuid.UUID] = None
) -> Any:
    """Convert any exception into a safe GraphQLServiceError without exposing secrets."""
    detail = map_exception_to_error_detail(exc, correlation_id=correlation_id)
    raise GraphQLServiceError(
        detail.message,
        code=detail.code,
        field=detail.field,
        correlation_id=correlation_id,
    )
