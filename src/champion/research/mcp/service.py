"""Service boundary consumed by the local research adapter.

Implementations belong outside this package.  The adapter deliberately knows
only typed operation names and never receives a database connection or SQL.
"""

from __future__ import annotations

from typing import Any, Protocol


class ResearchService(Protocol):
    """Minimal service contract for governed, read-only research operations."""

    async def resolve_instrument(self, **arguments: Any) -> Any:
        ...

    async def get_price_history(self, **arguments: Any) -> Any:
        ...

    async def get_financials(self, **arguments: Any) -> Any:
        ...

    async def get_corporate_actions(self, **arguments: Any) -> Any:
        ...

    async def get_index_constituents(self, **arguments: Any) -> Any:
        ...

    async def screen_peers(self, **arguments: Any) -> Any:
        ...

    async def screen_stocks(self, **arguments: Any) -> Any:
        ...

    async def get_macro_series(self, **arguments: Any) -> Any:
        ...

    async def get_data_lineage(self, **arguments: Any) -> Any:
        ...
