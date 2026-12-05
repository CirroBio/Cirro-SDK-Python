"""
Read-only integration tests that call the list/get methods of the SDK services against a live Cirro instance.

The goal is to catch mismatches between what the API returns and what the SDK and its API client can parse
(e.g. a field that comes back as null when the spec says it is not nullable).
Only methods that read data are called, nothing is created, changed or deleted.

See conftest.py for the environment variables needed to run these.
"""

from typing import Any, Callable, List

import pytest
from cirro_api_client.v1.errors import ForbiddenException

from cirro import CirroApi

pytestmark = pytest.mark.integration

# Number of items to fetch the detail of (e.g. dataset detail for the first N datasets)
DETAIL_SAMPLE_SIZE = 20


def _call(method: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
    """Calls a service method, skipping the test if the credentials are not permitted to use it."""
    try:
        result = method(*args, **kwargs)
    except ForbiddenException as e:
        pytest.skip(f"Credentials are not permitted to call this method: {e}")
    assert result is not None
    return result


def _check_details(items: List[Any], get_detail: Callable[[Any], Any]):
    """
    Loads the detail of the first few items, and checks it has the same ID as the listed item.
    All failures are collected, so that one bad item does not hide the others.
    """
    if not items:
        pytest.skip("Nothing to load the details of")

    failures = {}
    for item in items[:DETAIL_SAMPLE_SIZE]:
        try:
            detail = get_detail(item)
            assert detail is not None
            assert detail.id == item.id
        except ForbiddenException:
            continue
        except Exception as e:
            failures[item.id] = repr(e)

    assert not failures, f"Failed to load {len(failures)} items: {failures}"


# Methods that are not scoped to a project
GLOBAL_METHODS = {
    "projects.list": lambda cirro: cirro.projects.list(),
    "processes.list": lambda cirro: cirro.processes.list(),
    "processes.list[include_archived]": lambda cirro: cirro.processes.list(include_archived=True),
    "references.get_types": lambda cirro: cirro.references.get_types(),
    "billing.list": lambda cirro: cirro.billing.list(),
    "workspaces.list_environments": lambda cirro: cirro.workspaces.list_environments(),
    "dashboards.list_templates": lambda cirro: cirro.dashboards.list_templates(),
    "metrics.get_all_metrics": lambda cirro: cirro.metrics.get_all_metrics(),
    "users.list": lambda cirro: cirro.users.list(),
}

# Methods that are scoped to a project
PROJECT_METHODS = {
    "projects.get": lambda cirro, project_id: cirro.projects.get(project_id),
    "projects.get_users": lambda cirro, project_id: cirro.projects.get_users(project_id),
    "datasets.list": lambda cirro, project_id: cirro.datasets.list(project_id),
    "metadata.get_project_samples": lambda cirro, project_id: cirro.metadata.get_project_samples(project_id),
    "metadata.get_project_schema": lambda cirro, project_id: cirro.metadata.get_project_schema(project_id),
    "compute_environments.list_environments_for_project":
        lambda cirro, project_id: cirro.compute_environments.list_environments_for_project(project_id),
    "dashboards.list": lambda cirro, project_id: cirro.dashboards.list(project_id),
    "shares.list": lambda cirro, project_id: cirro.shares.list(project_id),
    "workspaces.list": lambda cirro, project_id: cirro.workspaces.list(project_id),
    "sheets.list": lambda cirro, project_id: cirro.sheets.list(project_id),
    "references.get_for_project": lambda cirro, project_id: cirro.references.get_for_project(project_id),
    "metrics.get_for_project": lambda cirro, project_id: cirro.metrics.get_for_project(project_id),
    "execution.get_project_summary": lambda cirro, project_id: cirro.execution.get_project_summary(project_id),
}


@pytest.mark.parametrize("method", GLOBAL_METHODS.values(), ids=GLOBAL_METHODS.keys())
def test_global_method(cirro: CirroApi, method: Callable[[CirroApi], Any]):
    _call(method, cirro)


@pytest.mark.parametrize("method", PROJECT_METHODS.values(), ids=PROJECT_METHODS.keys())
def test_project_method(cirro: CirroApi, project_id: str, method: Callable[[CirroApi, str], Any]):
    _call(method, cirro, project_id)


def test_dataset_details(cirro: CirroApi, project_id: str):
    datasets = _call(cirro.datasets.list, project_id)
    _check_details(datasets, lambda dataset: cirro.datasets.get(project_id, dataset.id))


def test_dataset_assets_listing(cirro: CirroApi, project_id: str):
    datasets = _call(cirro.datasets.list, project_id)
    if not datasets:
        pytest.skip("Project has no datasets")

    _call(cirro.datasets.get_assets_listing, project_id, datasets[0].id)


def test_process_details(cirro: CirroApi):
    processes = _call(cirro.processes.list)
    _check_details(processes, lambda process: cirro.processes.get(process.id))


def test_process_parameter_spec(cirro: CirroApi):
    processes = _call(cirro.processes.list)
    if not processes:
        pytest.skip("No processes available")

    _call(cirro.processes.get_parameter_spec, processes[0].id)


def test_dashboard_details(cirro: CirroApi, project_id: str):
    dashboards = _call(cirro.dashboards.list, project_id)
    _check_details(dashboards, lambda dashboard: cirro.dashboards.get(project_id, dashboard.id))


def test_share_details(cirro: CirroApi, project_id: str):
    shares = _call(cirro.shares.list, project_id)
    _check_details(shares, lambda share: cirro.shares.get(project_id, share.id))


def test_workspace_details(cirro: CirroApi, project_id: str):
    workspaces = _call(cirro.workspaces.list, project_id)
    _check_details(workspaces, lambda workspace: cirro.workspaces.get(project_id, workspace.id))


def test_sheet_details(cirro: CirroApi, project_id: str):
    sheets = _call(cirro.sheets.list, project_id)
    _check_details(sheets, lambda sheet: cirro.sheets.get(project_id, sheet.id))


def test_sheet_jobs(cirro: CirroApi, project_id: str):
    sheets = _call(cirro.sheets.list, project_id)
    if not sheets:
        pytest.skip("Project has no sheets")

    _call(cirro.sheets.list_jobs, project_id, sheets[0].id)
