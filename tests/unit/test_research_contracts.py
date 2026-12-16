from datetime import UTC, datetime
from uuid import uuid4

import pytest
from champion.research.contracts import (
    ResearchEnvelope,
    ResearchLineage,
    ResearchMeta,
)
from pydantic import ValidationError


def test_research_envelope_is_reproducible_and_versioned() -> None:
    request_id = uuid4()
    envelope = ResearchEnvelope[dict](
        data={"symbol": "INFY"},
        meta={
            "request_id": request_id,
            "data_as_of": "2026-12-15",
            "result_count": 1,
        },
        lineage=[
            ResearchLineage(
                source="champion",
                dataset="normalized_equity_ohlc",
                dataset_version="2026-12-15",
                retrieved_at=datetime.now(UTC),
            )
        ],
    )

    assert envelope.meta.request_id == request_id
    assert envelope.meta.schema_version == "research.v1"
    assert envelope.lineage[0].dataset == "normalized_equity_ohlc"


def test_research_contracts_reject_unknown_fields() -> None:
    with pytest.raises(ValidationError):
        ResearchMeta(request_id=uuid4(), unexpected="not-allowed")
