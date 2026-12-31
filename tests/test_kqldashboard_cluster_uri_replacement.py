# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Tests for KQL Dashboard cluster URI replacement."""

import json
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from fabric_cicd._common._exceptions import ParsingError
from fabric_cicd._common._file import File
from fabric_cicd._common._item import Item
from fabric_cicd._items._kqldashboard import replace_cluster_uri
from fabric_cicd.constants import DEFAULT_GUID, ItemType

DATABASE_LOGICAL_ID = "11111111-1111-1111-1111-111111111111"
DATABASE_GUID = "22222222-2222-2222-2222-222222222222"
OTHER_DATABASE_GUID = "33333333-3333-3333-3333-333333333333"


def create_dashboard_file(tmp_path, content):
    """Create a KQL Dashboard definition file for testing."""
    dashboard_path = tmp_path / "RealTimeDashboard.json"
    dashboard_path.write_text(json.dumps(content), encoding="utf-8")
    return File(tmp_path, dashboard_path)


def create_data_source(name, database=DATABASE_LOGICAL_ID, cluster_uri=""):
    """Create a dashboard data source."""
    return {"kind": "kusto-trident", "clusterUri": cluster_uri, "name": name, "database": database}


def create_workspace(repository_databases, deployed_databases):
    """Create a minimal workspace from {name: logical ID} and {name: GUID} KQL Database mappings."""
    item_type = ItemType.KQL_DATABASE.value
    endpoint = MagicMock()
    endpoint.invoke.side_effect = lambda method, url: {  # noqa: ARG005
        "body": {"properties": {"queryServiceUri": f"https://{url.rsplit('/', 1)[-1]}.kusto.fabric.microsoft.com"}}
    }
    return SimpleNamespace(
        repository_items={
            item_type: {
                name: Item(type=item_type, name=name, description="", guid="", logical_id=logical_id)
                for name, logical_id in repository_databases.items()
            }
        },
        deployed_items={
            item_type: {
                name: Item(type=item_type, name=name, description="", guid=guid)
                for name, guid in deployed_databases.items()
            }
        },
        endpoint=endpoint,
        base_api_url="https://api.fabric.microsoft.com/v1/workspaces/workspace-id",
    )


def replace_and_get_uri(workspace, tmp_path, data_source):
    """Run the replacement for one data source and return the resulting cluster URI."""
    file_obj = create_dashboard_file(tmp_path, {"dataSources": [data_source]})
    return json.loads(replace_cluster_uri(workspace, file_obj))["dataSources"][0]["clusterUri"]


def test_replace_cluster_uri_resolves_renamed_data_source(tmp_path):
    """The database is found by logical ID when the data source has a different display name."""
    workspace = create_workspace({"TestDatabase": DATABASE_LOGICAL_ID}, {"TestDatabase": DATABASE_GUID})

    uri = replace_and_get_uri(workspace, tmp_path, create_data_source("My data source"))

    assert uri == f"https://{DATABASE_GUID}.kusto.fabric.microsoft.com"


def test_replace_cluster_uri_prefers_logical_id_over_data_source_name(tmp_path):
    """A data source named after another database still resolves to the database it references."""
    workspace = create_workspace(
        {"TestDatabase": DATABASE_LOGICAL_ID},
        {"TestDatabase": DATABASE_GUID, "OtherDatabase": OTHER_DATABASE_GUID},
    )

    uri = replace_and_get_uri(workspace, tmp_path, create_data_source("OtherDatabase"))

    assert uri == f"https://{DATABASE_GUID}.kusto.fabric.microsoft.com"


@pytest.mark.parametrize(
    ("repository_databases", "database"),
    [
        ({}, DATABASE_LOGICAL_ID),
        ({"OtherDatabase": DEFAULT_GUID}, DEFAULT_GUID),
    ],
    ids=["database_not_in_repository", "placeholder_logical_id"],
)
def test_replace_cluster_uri_falls_back_to_data_source_name(tmp_path, repository_databases, database):
    """The data source name is used when the logical ID does not identify a repository database."""
    workspace = create_workspace(
        repository_databases, {"TestDatabase": DATABASE_GUID, "OtherDatabase": OTHER_DATABASE_GUID}
    )

    uri = replace_and_get_uri(workspace, tmp_path, create_data_source("TestDatabase", database=database))

    assert uri == f"https://{DATABASE_GUID}.kusto.fabric.microsoft.com"


def test_replace_cluster_uri_raises_for_undeployed_database(tmp_path):
    """The error names the referenced database, not the data source, when it is not deployed."""
    workspace = create_workspace({"TestDatabase": DATABASE_LOGICAL_ID}, {})

    with pytest.raises(ParsingError, match="name 'TestDatabase' as it is not yet deployed"):
        replace_and_get_uri(workspace, tmp_path, create_data_source("My data source"))

    workspace.endpoint.invoke.assert_not_called()


def test_replace_cluster_uri_preserves_existing_uri(tmp_path):
    """A populated cluster URI is returned unchanged without calling Fabric."""
    workspace = create_workspace({"TestDatabase": DATABASE_LOGICAL_ID}, {"TestDatabase": DATABASE_GUID})
    existing_uri = "https://existing.kusto.fabric.microsoft.com"

    uri = replace_and_get_uri(workspace, tmp_path, create_data_source("TestDatabase", cluster_uri=existing_uri))

    assert uri == existing_uri
    workspace.endpoint.invoke.assert_not_called()


def test_replace_cluster_uri_without_data_sources(tmp_path):
    """A dashboard definition without data sources is left unchanged."""
    content = {"title": "Empty dashboard"}

    result = replace_cluster_uri(create_workspace({}, {}), create_dashboard_file(tmp_path, content))

    assert json.loads(result) == content
