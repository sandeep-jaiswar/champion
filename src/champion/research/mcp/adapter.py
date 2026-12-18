"""Bridge between the MCP dispatcher's tool arguments and the read-only repository.

Only tools backed by real Champion datasets are implemented; the dispatcher
reports ``service_not_configured`` for the rest instead of faking data.
"""

from __future__ import annotations

from typing import Any

from champion.research.repositories.interfaces import ResearchRepository


class RepositoryResearchAdapter:
    def __init__(self, repository: ResearchRepository) -> None:
        self._repo = repository

    @staticmethod
    def _dump(envelope: Any) -> dict[str, Any]:
        return envelope.model_dump(mode="json")

    def get_price_history(self, symbol, start_date, end_date, limit=250):
        return self._dump(
            self._repo.get_prices(symbol, from_date=start_date, to_date=end_date, limit=limit)
        )

    def get_financials(self, symbol, limit=20):
        return self._dump(self._repo.get_financials(symbol, limit=limit))

    def get_corporate_actions(self, symbol, start_date, end_date, limit=250):
        return self._dump(
            self._repo.get_corporate_actions(
                symbol, from_date=start_date, to_date=end_date, limit=limit
            )
        )

    def get_index_constituents(self, index_name, limit=500):
        return self._dump(self._repo.get_indices(index_name=index_name, limit=limit))

    def resolve_instrument(self, query):
        return self._dump(self._repo.resolve_instrument(query))

    def screen_peers(self, filters, limit=50):
        return self._dump(self._repo.screen_peers(filters, limit=limit))

    def screen_stocks(self, style="blend", filters=None, limit=25):
        return self._dump(self._repo.screen_stocks(style, filters, limit=limit))

    def get_macro_series(self, series, start_date, end_date, limit=500):
        return self._dump(
            self._repo.get_macro_series(series, from_date=start_date, to_date=end_date, limit=limit)
        )

    def get_data_lineage(self, dataset):
        return self._dump(self._repo.get_lineage(dataset))
