"""Transport-neutral dispatcher for the local Champion research adapter."""

from __future__ import annotations

import inspect
from datetime import date
from typing import Any

from .schemas import MAX_DATE_SPAN_DAYS, MAX_ROWS, TOOL_DEFINITION_BY_NAME, TOOL_DEFINITIONS
from .service import ResearchService


class MCPDispatchError(ValueError):
    """A client-safe protocol or validation error."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message

    def as_result(self) -> dict[str, Any]:
        return {"ok": False, "error": {"code": self.code, "message": self.message}}


class ResearchMCPDispatcher:
    """Dispatch validated tool calls to a supplied read-only research service."""

    def __init__(self, service: ResearchService) -> None:
        self._service = service

    @staticmethod
    def list_tools() -> list[dict[str, Any]]:
        return [dict(tool, inputSchema=dict(tool["inputSchema"])) for tool in TOOL_DEFINITIONS]

    async def dispatch(self, name: str, arguments: dict[str, Any] | None = None) -> dict[str, Any]:
        try:
            validated = self._validate(name, arguments)
            try:
                method = getattr(self._service, name)
            except AttributeError as exc:
                raise MCPDispatchError(
                    "service_not_configured", f"Research service does not implement: {name}"
                ) from exc
            result = method(**validated)
            if inspect.isawaitable(result):
                result = await result
            return {"ok": True, "tool": name, "result": result}
        except MCPDispatchError as exc:
            return exc.as_result()
        except ValueError as exc:  # repository rejected a bounded input
            return MCPDispatchError("invalid_arguments", str(exc)).as_result()
        except Exception:  # never leak internals or kill the server loop
            return MCPDispatchError("internal_error", "Research query failed").as_result()

    @staticmethod
    def _validate(name: str, arguments: dict[str, Any] | None) -> dict[str, Any]:
        tool = TOOL_DEFINITION_BY_NAME.get(name)
        if tool is None:
            raise MCPDispatchError("unknown_tool", f"Unknown research tool: {name}")
        if not isinstance(arguments, dict):
            raise MCPDispatchError("invalid_arguments", "Tool arguments must be a JSON object")
        schema = tool["inputSchema"]
        required = set(schema.get("required", []))
        unknown = set(arguments) - set(schema.get("properties", {}))
        missing = required - set(arguments)
        if unknown:
            raise MCPDispatchError("invalid_arguments", f"Unknown argument(s): {sorted(unknown)}")
        if missing:
            raise MCPDispatchError("invalid_arguments", f"Missing argument(s): {sorted(missing)}")
        for field, definition in schema.get("properties", {}).items():
            if field not in arguments:
                continue
            value = arguments[field]
            expected_type = definition.get("type")
            if expected_type == "string" and (not isinstance(value, str) or not value):
                raise MCPDispatchError("invalid_arguments", f"{field} must be a non-empty string")
            if expected_type == "object" and not isinstance(value, dict):
                raise MCPDispatchError("invalid_arguments", f"{field} must be an object")
        if "limit" in arguments and (
            not isinstance(arguments["limit"], int)
            or isinstance(arguments["limit"], bool)
            or not 1 <= arguments["limit"] <= MAX_ROWS
        ):
            raise MCPDispatchError(
                "invalid_arguments", f"limit must be an integer from 1 to {MAX_ROWS}"
            )
        for field in ("start_date", "end_date"):
            if field in arguments:
                try:
                    arguments[field] = date.fromisoformat(arguments[field])
                except (TypeError, ValueError) as exc:
                    raise MCPDispatchError(
                        "invalid_arguments", f"{field} must be an ISO date"
                    ) from exc
        if "start_date" in arguments and "end_date" in arguments:
            if arguments["end_date"] < arguments["start_date"]:
                raise MCPDispatchError("invalid_arguments", "end_date must not precede start_date")
            if (arguments["end_date"] - arguments["start_date"]).days > MAX_DATE_SPAN_DAYS:
                raise MCPDispatchError(
                    "invalid_arguments", f"date range cannot exceed {MAX_DATE_SPAN_DAYS} days"
                )
        if name == "screen_peers":
            allowed_filters = {"sector", "industry", "min_market_cap", "max_market_cap"}
            unknown_filters = set(arguments["filters"]) - allowed_filters
            if unknown_filters:
                raise MCPDispatchError(
                    "invalid_arguments", f"Unknown filter(s): {sorted(unknown_filters)}"
                )
            for field in ("sector", "industry"):
                if field in arguments["filters"] and not isinstance(
                    arguments["filters"][field], str
                ):
                    raise MCPDispatchError("invalid_arguments", f"filters.{field} must be a string")
            for field in ("min_market_cap", "max_market_cap"):
                if field in arguments["filters"] and (
                    not isinstance(arguments["filters"][field], int | float)
                    or isinstance(arguments["filters"][field], bool)
                    or arguments["filters"][field] < 0
                ):
                    raise MCPDispatchError(
                        "invalid_arguments", f"filters.{field} must be a non-negative number"
                    )
        if name == "screen_stocks":
            filters = arguments.get("filters", {})
            for key, value in filters.items():
                if key in ("above_sma_200", "include_suspect_prices"):
                    if not isinstance(value, bool):
                        raise MCPDispatchError(
                            "invalid_arguments", f"filters.{key} must be a boolean"
                        )
                elif key == "sector":
                    if not isinstance(value, str) or not value:
                        raise MCPDispatchError(
                            "invalid_arguments", "filters.sector must be a string"
                        )
                elif isinstance(value, bool) or not isinstance(value, int | float):
                    raise MCPDispatchError("invalid_arguments", f"filters.{key} must be a number")
        return arguments
