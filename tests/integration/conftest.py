"""
Fixtures for read-only integration tests against a live Cirro instance.

The tests are skipped unless these environment variables are set:

    CIRRO_BASE_URL       e.g. dev.cirro.bio
    CIRRO_CLIENT_ID      OAuth client ID of an app registration
    CIRRO_CLIENT_SECRET  OAuth client secret of an app registration

Optional:

    CIRRO_PROJECT_ID     Project to use for project-scoped methods (defaults to the first project returned)
    CIRRO_INTEGRATION_VERBOSE
                         Set to 1 to get the normal pytest failure output. Only do this locally (see below).

These tests run from a public repository, so the logs are public too. The data returned by the instance
(names, IDs, emails, error messages from the API) must not end up in them, so by default the failure report
of each test is replaced with the exception type and the location it was raised from, and captured
stdout/stderr/logging is dropped. Exception messages and assertion values are never printed.
To see the full detail of a failure, re-run it locally with CIRRO_INTEGRATION_VERBOSE=1.
"""

import os
import traceback
from pathlib import Path
from typing import List

import pytest

from cirro import CirroApi
from cirro.auth import ClientCredentialsAuth
from cirro.config import AppConfig

REQUIRED_ENV_VARS = ("CIRRO_BASE_URL", "CIRRO_CLIENT_ID", "CIRRO_CLIENT_SECRET")

_VERBOSE = os.environ.get("CIRRO_INTEGRATION_VERBOSE") == "1"
_REPO_ROOT = Path(__file__).resolve().parents[2]
_MAX_FRAMES = 8


def pytest_collection_modifyitems(config, items):
    missing = [name for name in REQUIRED_ENV_VARS if not os.environ.get(name)]
    for item in items:
        if "integration" not in item.keywords:
            continue
        if missing:
            item.add_marker(pytest.mark.skip(reason=f"Integration tests need {', '.join(missing)}"))


def _short_path(filename: str) -> str:
    parts = Path(filename).parts
    if "site-packages" in parts:
        parts = parts[parts.index("site-packages") + 1:]
    else:
        try:
            parts = Path(filename).relative_to(_REPO_ROOT).parts
        except ValueError:
            pass
    return "/".join(parts)


def _describe_exception(exc: BaseException, indent: str = "", seen: set = None) -> List[str]:
    """
    Describes an exception using only things that are already public:
    its type, the HTTP status code (if any) and the code locations of its traceback.
    The message is left out on purpose, it can contain data from the API response.
    """
    seen = seen if seen is not None else set()
    if id(exc) in seen:
        return []
    seen.add(id(exc))

    header = f"{indent}{type(exc).__name__}"
    status_code = getattr(exc, "status_code", None)
    if isinstance(status_code, int):
        header += f" (HTTP {status_code})"
    lines = [header]
    for frame in traceback.extract_tb(exc.__traceback__, limit=-_MAX_FRAMES):
        lines.append(f"{indent}  at {_short_path(frame.filename)}:{frame.lineno} in {frame.name}")

    if isinstance(exc, BaseExceptionGroup):
        for sub_exception in exc.exceptions:
            lines.extend(_describe_exception(sub_exception, indent + "    ", seen))

    cause = exc.__cause__ or (None if exc.__suppress_context__ else exc.__context__)
    if cause is not None:
        lines.append(f"{indent}caused by:")
        lines.extend(_describe_exception(cause, indent, seen))
    return lines


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item, call):
    outcome = yield
    report = outcome.get_result()
    if _VERBOSE or "integration" not in item.keywords:
        return

    # Captured stdout, stderr and logging
    report.sections = []
    if report.failed and call.excinfo is not None:
        lines = _describe_exception(call.excinfo.value)
        lines.append("(output redacted, re-run locally with CIRRO_INTEGRATION_VERBOSE=1 for the detail)")
        report.longrepr = "\n".join(lines)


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
