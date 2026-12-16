"""Read-only repositories for the governed research data surface."""

from champion.research.repositories.clickhouse import ClickHouseResearchRepository
from champion.research.repositories.interfaces import ResearchRepository

__all__ = ["ClickHouseResearchRepository", "ResearchRepository"]
