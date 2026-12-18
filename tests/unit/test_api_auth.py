"""Authentication regression tests."""

import pytest
from champion.api.config import APISettings
from champion.api.dependencies import verify_token
from champion.api.routers.auth import create_access_token
from fastapi import HTTPException
from fastapi.security import HTTPAuthorizationCredentials


def test_jwt_round_trip_uses_pyjwt() -> None:
    """Tokens issued by the API can be validated by its dependency."""
    settings = APISettings(jwt_secret_key="test-secret")
    token = create_access_token({"sub": "demo"}, settings)

    token_data = verify_token(
        credentials=HTTPAuthorizationCredentials(scheme="Bearer", credentials=token),
        settings=settings,
    )

    assert token_data.username == "demo"


def test_invalid_jwt_is_rejected() -> None:
    """Malformed or forged tokens remain unauthorized after the migration."""
    settings = APISettings(jwt_secret_key="test-secret")

    with pytest.raises(HTTPException) as error:
        verify_token(
            credentials=HTTPAuthorizationCredentials(
                scheme="Bearer", credentials="not-a-valid-token"
            ),
            settings=settings,
        )

    assert error.value.status_code == 401
