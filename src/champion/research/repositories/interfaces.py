"""Typed interfaces for read-only investment research data access."""

from __future__ import annotations

from abc import ABC, abstractmethod
from datetime import date
from typing import Any

from champion.research.contracts import ResearchEnvelope


class ResearchRepository(ABC):
    """Application-facing, read-only research repository contract."""

    @abstractmethod
    def get_prices(
        self,
        symbol: str,
        *,
        from_date: date | None = None,
        to_date: date | None = None,
        limit: int = 500,
    ) -> ResearchEnvelope[list[dict[str, Any]]]:
        """Return normalized OHLC rows for a symbol."""

    @abstractmethod
    def get_financials(
        self,
        symbol: str,
        *,
        statement_type: str | None = None,
        from_date: date | None = None,
        to_date: date | None = None,
        limit: int = 100,
    ) -> ResearchEnvelope[list[dict[str, Any]]]:
        """Return normalized quarterly financial rows."""

    @abstractmethod
    def get_corporate_actions(
        self,
        symbol: str | None = None,
        *,
        from_date: date | None = None,
        to_date: date | None = None,
        limit: int = 500,
    ) -> ResearchEnvelope[list[dict[str, Any]]]:
        """Return corporate action events."""

    @abstractmethod
    def get_indices(
        self,
        index_name: str | None = None,
        *,
        as_of_date: date | None = None,
        limit: int = 500,
    ) -> ResearchEnvelope[list[dict[str, Any]]]:
        """Return index constituents, optionally as of a date."""

    @abstractmethod
    def get_metadata(self) -> ResearchEnvelope[dict[str, Any]]:
        """Describe the governed datasets exposed by this repository."""

    @abstractmethod
    def get_indicators(
        self,
        symbol: str,
        *,
        indicator: str,
        period: int,
        from_date: date | None = None,
        to_date: date | None = None,
        limit: int = 500,
    ) -> ResearchEnvelope[list[dict[str, Any]]]:
        """Return an allowlisted technical indicator series."""
