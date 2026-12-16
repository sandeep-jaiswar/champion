"""Local, transport-neutral MCP-style adapter for Champion research services."""

from .dispatcher import ResearchMCPDispatcher
from .schemas import TOOL_DEFINITIONS
from .service import ResearchService

__all__ = ["ResearchMCPDispatcher", "ResearchService", "TOOL_DEFINITIONS"]
