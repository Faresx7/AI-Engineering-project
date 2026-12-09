"""Shared SQL literal rendering helpers for PostgreSQL CHECK constraints.

Brief:
    Provides safe, escaped SQL fragment builders used across ORM table
    definitions to synchronize allowed values from ``src.rag.constants``
    with database-level CHECK constraints and partial indexes.

Raises:
    ValueError: If an empty tuple is passed to ``sql_list``.
"""
from __future__ import annotations


# #############################################################################
# SQL LITERAL HELPERS
# #############################################################################


def sql_list(values: tuple[str, ...]) -> str:
    """Render a non-empty tuple of strings as escaped SQL string literals.

    Args:
        values (tuple[str, ...]): Non-empty tuple of string values.

    Returns:
        str: Comma-separated single-quoted SQL literals.

    Raises:
        ValueError: If values is empty, which would generate invalid SQL.
    """

    if not values:
        raise ValueError("values must not be empty when building a SQL literal list")

    escaped_values: list[str] = []

    for value in values:
        safe_value = value.replace("'", "''")
        escaped_values.append(f"'{safe_value}'")

    return ", ".join(escaped_values)


def sql_text_array(values: tuple[str, ...]) -> str:
    """Render a tuple of strings as a PostgreSQL ``ARRAY[...]::text[]`` literal.

    Args:
        values (tuple[str, ...]): Tuple of string values (may be empty).

    Returns:
        str: Typed PostgreSQL text array literal.
    """

    if not values:
        return "ARRAY[]::text[]"

    return f"ARRAY[{sql_list(values)}]::text[]"
