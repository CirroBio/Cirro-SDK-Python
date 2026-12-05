"""
Fixtures for read-only integration tests against a live Cirro instance.

The tests are skipped unless these environment variables are set:

    CIRRO_BASE_URL       e.g. dev.cirro.bio
    CIRRO_CLIENT_ID      OAuth client ID of an app registration
    CIRRO_CLIENT_SECRET  OAuth client secret of an app registration

Optional:

    CIRRO_PROJECT_ID     Project to use for project-scoped methods (defaults to the first project returned)
"""

import os

import pytest

from cirro import CirroApi
from cirro.auth import ClientCredentialsAuth
from cirro.config import AppConfig

REQUIRED_ENV_VARS = ("CIRRO_BASE_URL", "CIRRO_CLIENT_ID", "CIRRO_CLIENT_SECRET")


def pytest_collection_modifyitems(config, items):
    missing = [name for name in REQUIRED_ENV_VARS if not os.environ.get(name)]
    for item in items:
        if "integration" not in item.keywords:
            continue
        if missing:
            item.add_marker(pytest.mark.skip(reason=f"Integration tests need {', '.join(missing)}"))


@pytest.fixture(scope="session")
def cirro() -> CirroApi:
    base_url = os.environ["CIRRO_BASE_URL"]
    config = AppConfig(base_url=base_url)
    auth_info = ClientCredentialsAuth(
        os.environ["CIRRO_CLIENT_ID"],
        os.environ["CIRRO_CLIENT_SECRET"],
        auth_endpoint=config.auth_endpoint,
    )
    return CirroApi(auth_info=auth_info, base_url=base_url, user_agent="Cirro SDK (integration tests)")


@pytest.fixture(scope="session")
def project_id(cirro: CirroApi) -> str:
    configured = os.environ.get("CIRRO_PROJECT_ID")
    if configured:
        return configured

    projects = cirro.projects.list()
    if not projects:
        pytest.skip("The credentials do not have access to any projects")
    return projects[0].id
