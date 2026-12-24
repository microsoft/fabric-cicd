# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Tests for the publish order of Dataflows that read from another Dataflow."""

import json
from unittest.mock import MagicMock, patch

import pytest
import yaml
from fixtures.credentials import DummyTokenCredential

from fabric_cicd._items._dataflowgen2 import DataflowPublisher
from fabric_cicd.fabric_workspace import FabricWorkspace

SOURCE_WORKSPACE_ID = "aaaaaaaa-1111-2222-3333-444444444444"
SOURCE_DATAFLOW_ID = "bbbbbbbb-1111-2222-3333-444444444444"
SOURCE_LOGICAL_ID = "cccccccc-1111-2222-3333-444444444444"
DEPENDENT_LOGICAL_ID = "dddddddd-1111-2222-3333-444444444444"

SOURCE_MASHUP = "section Section1;\nshared Table = 1;\n"
DEPENDENT_MASHUP = f"""section Section1;
shared Table = let
  Source = PowerPlatform.Dataflows([]),
  Workspace = Source{{[workspaceId = "{SOURCE_WORKSPACE_ID}"]}}[Data],
  Dataflow = Workspace{{[dataflowId = "{SOURCE_DATAFLOW_ID}"]}}[Data]
in
  Dataflow;
"""


def write_dataflow(repository_directory, name, logical_id, mashup):
    item_dir = repository_directory / f"{name}.Dataflow"
    item_dir.mkdir()
    platform = {"metadata": {"type": "Dataflow", "displayName": name}, "config": {"logicalId": logical_id}}
    (item_dir / ".platform").write_text(json.dumps(platform), encoding="utf-8")
    (item_dir / "mashup.pq").write_text(mashup, encoding="utf-8")


@pytest.fixture
def make_workspace(tmp_path):
    """Load a repository where the dependent Dataflow comes before its source."""

    def _make_workspace(replace_value):
        write_dataflow(tmp_path, "Dependent", DEPENDENT_LOGICAL_ID, DEPENDENT_MASHUP)
        write_dataflow(tmp_path, "Source", SOURCE_LOGICAL_ID, SOURCE_MASHUP)
        parameters = {"find_replace": [{"find_value": SOURCE_DATAFLOW_ID, "replace_value": replace_value}]}
        (tmp_path / "parameter.yml").write_text(yaml.safe_dump(parameters), encoding="utf-8")

        endpoint = MagicMock()
        endpoint.invoke.return_value = {"header": {}, "body": {"value": []}}
        with patch("fabric_cicd.fabric_workspace.FabricEndpoint", return_value=endpoint):
            workspace = FabricWorkspace(
                workspace_id="12345678-1234-5678-abcd-1234567890ab",
                environment="PROD",
                repository_directory=str(tmp_path),
                item_type_in_scope=["Dataflow"],
                token_credential=DummyTokenCredential(),
            )
        workspace._refresh_repository_items()
        # The order in which folders are listed depends on the file system
        dataflows = workspace.repository_items["Dataflow"]
        workspace.repository_items["Dataflow"] = {name: dataflows[name] for name in ("Dependent", "Source")}
        return workspace

    return _make_workspace


@pytest.mark.parametrize("environment_key", ["PROD", "_ALL_", "_all_"])
def test_source_dataflow_is_published_first(make_workspace, environment_key):
    """The dependency is tracked whether replace_value uses the target environment or _ALL_."""
    workspace = make_workspace({environment_key: "$items.Dataflow.Source.$id"})
    # Nothing has processed the parameter yet, which would rename the _ALL_ key in place
    assert list(workspace.environment_parameter["find_replace"][0]["replace_value"]) == [environment_key]

    with patch.object(workspace, "_publish_item") as publish_item:
        DataflowPublisher(workspace).publish_all()

    assert [call.kwargs["item_name"] for call in publish_item.call_args_list] == ["Source", "Dependent"]
    assert workspace.dataflow_dependencies == {
        "Dependent": {
            "source_name": "Source",
            "source_workspace_id": SOURCE_WORKSPACE_ID,
            "source_id": SOURCE_DATAFLOW_ID,
        }
    }
