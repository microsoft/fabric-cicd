# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

import base64
import json
import re
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event, Lock
from unittest.mock import MagicMock, patch

import pytest
import yaml
from fixtures.credentials import DummyTokenCredential

from fabric_cicd import configure_fabric_fqdn
from fabric_cicd._common._exceptions import ParsingError
from fabric_cicd._common._item import Item
from fabric_cicd._items._datapipeline import DataPipelinePublisher
from fabric_cicd._parameter._utils import extract_replace_value
from fabric_cicd.fabric_workspace import FabricWorkspace, constants


@pytest.fixture
def mock_endpoint():
    """Mock FabricEndpoint to avoid real API calls."""
    mock = MagicMock()

    def mock_invoke(method, url, body=None, **_kwargs):
        if method == "POST" and url.endswith("/items"):
            return {
                "body": {
                    "id": "mock-item-id-12345",
                    "workspaceId": "mock-workspace-id",
                    "displayName": body.get("displayName", "Test Item") if body else "Test Item",
                    "type": body.get("type", "Unknown") if body else "Unknown",
                }
            }
        if method == "POST" and "updateDefinition" in url:
            return {"body": {"message": "Definition updated successfully"}}
        if method == "PATCH" and "items/" in url:
            return {"body": {"message": "Item metadata updated successfully"}}
        return {"body": {"value": []}}

    mock.invoke.side_effect = mock_invoke
    return mock


@pytest.fixture
def temp_workspace_dir():
    """Create a temporary directory structure for testing."""
    with tempfile.TemporaryDirectory() as temp_dir:
        yield Path(temp_dir)


@pytest.fixture
def valid_workspace_id():
    """Return a valid workspace ID in GUID format."""
    return "12345678-1234-5678-abcd-1234567890ab"


def create_test_item(item_type):
    """Create a minimal item for workspace ID replacement tests."""
    return Item(type=item_type, name="TestItem", description="", guid="")


@pytest.fixture
def utf8_test_chars():
    """Provide sample UTF-8 characters for testing."""
    return {"nordic": "Ö æ ø", "european": "ñ é ü ß ç", "asian": "你好", "mixed": "ñ é ü ß ç 你好"}


def create_parameter_file(dir_path, utf8_chars):
    """Create a parameter file with UTF-8 characters."""
    parameter_file_path = dir_path / "parameter.yml"
    parameter_content = {
        "find_replace": [
            {
                "find_value": f"Production {utf8_chars['mixed']}",
                "replace_value": {
                    utf8_chars["nordic"]: "12345678-1234-5678-abcd-1234567890ab",
                    utf8_chars["asian"]: "21345678-1234-5678-abcd-1234567890ab",
                },
            }
        ]
    }

    with parameter_file_path.open("w", encoding="utf-8") as f:
        yaml.dump(parameter_content, f, allow_unicode=True)

    return parameter_content


def create_platform_metadata(dir_path, utf8_chars):
    """Create a .platform metadata file with UTF-8 characters."""
    item_dir = dir_path / "test_item"
    item_dir.mkdir(parents=True, exist_ok=True)
    platform_file_path = item_dir / ".platform"
    metadata_content = {
        "metadata": {
            "type": "Notebook",
            "displayName": f"Test Notebook with {utf8_chars['nordic']}",
            "description": f"Description with {utf8_chars['mixed']}",
        },
        "config": {"logicalId": "test-logical-id"},
    }

    with platform_file_path.open("w", encoding="utf-8") as f:
        json.dump(metadata_content, f, ensure_ascii=False)

    with (item_dir / "dummy.txt").open("w", encoding="utf-8") as f:
        f.write("Dummy file")

    return metadata_content


@pytest.fixture
def patched_fabric_workspace(mock_endpoint):
    """Return a factory function to create a patched FabricWorkspace."""

    def _create_workspace(workspace_id, repository_directory, item_type_in_scope=None, **kwargs):
        fabric_endpoint_patch = patch("fabric_cicd.fabric_workspace.FabricEndpoint", return_value=mock_endpoint)
        refresh_items_patch = patch.object(
            FabricWorkspace, "_refresh_deployed_items", new=lambda self: setattr(self, "deployed_items", {})
        )
        refresh_folders_patch = patch.object(
            FabricWorkspace, "_refresh_deployed_folders", new=lambda self: setattr(self, "deployed_folders", {})
        )

        with fabric_endpoint_patch, refresh_items_patch, refresh_folders_patch:
            workspace = FabricWorkspace(
                workspace_id=workspace_id,
                repository_directory=repository_directory,
                item_type_in_scope=item_type_in_scope,
                token_credential=DummyTokenCredential(),
                **kwargs,
            )
            # Call refresh methods to populate workspace data
            workspace._refresh_deployed_folders()
            workspace._refresh_repository_folders()
            workspace._refresh_deployed_items()
            workspace._refresh_repository_items()

            return workspace

    return _create_workspace


def test_parameter_file_with_utf8_chars(
    temp_workspace_dir, patched_fabric_workspace, valid_workspace_id, utf8_test_chars
):
    """Test that parameter file with UTF-8 characters is read correctly."""
    create_parameter_file(temp_workspace_dir, utf8_test_chars)
    with patch.object(FabricWorkspace, "_refresh_repository_items"):
        workspace = patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            item_type_in_scope=["Environment"],
        )

    key1 = f"Production {utf8_test_chars['mixed']}"
    key2 = utf8_test_chars["nordic"]
    key3 = utf8_test_chars["asian"]

    for param_dict in workspace.environment_parameter.get("find_replace"):
        assert key1 == param_dict["find_value"]
        assert key2 in param_dict["replace_value"]
        assert key3 in param_dict["replace_value"]


def test_platform_metadata_with_utf8_chars(
    temp_workspace_dir, patched_fabric_workspace, valid_workspace_id, utf8_test_chars
):
    """Test that .platform metadata file with UTF-8 characters is read correctly."""
    create_platform_metadata(temp_workspace_dir, utf8_test_chars)
    with patch.object(FabricWorkspace, "_refresh_parameter_file"):
        workspace = patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            item_type_in_scope=["Notebook"],
        )

    item_name = f"Test Notebook with {utf8_test_chars['nordic']}"
    item = workspace.repository_items["Notebook"][item_name]

    assert "Notebook" in workspace.repository_items
    assert item_name in workspace.repository_items["Notebook"]
    assert item.name == item_name
    assert item.description == f"Description with {utf8_test_chars['mixed']}"


def test_environment_param_with_utf8_chars(
    temp_workspace_dir, patched_fabric_workspace, valid_workspace_id, utf8_test_chars
):
    """Test that environment parameter with UTF-8 characters is preserved."""
    with patch.object(FabricWorkspace, "_refresh_repository_items"):
        workspace = patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            item_type_in_scope=["Environment"],
            environment=utf8_test_chars["nordic"],
        )

    assert workspace.environment == utf8_test_chars["nordic"]


def test_workspace_id_replacement_in_json(patched_fabric_workspace, valid_workspace_id, temp_workspace_dir):
    """Test that workspace IDs are properly replaced in JSON files (like pipeline-content.json)."""
    # JSON content with workspace ID that should be replaced
    json_content = """{
  "properties": {
    "activities": [
      {
        "type": "TridentNotebook",
        "typeProperties": {
          "notebookId": "99b570c5-0c79-9dc4-4c9b-fa16c621384c",
          "workspaceId": "00000000-0000-0000-0000-000000000000"
        }
      }
    ]
  }
}"""

    with patch.object(FabricWorkspace, "_refresh_repository_items"):
        workspace = patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            item_type_in_scope=["DataPipeline"],
        )

    # Test the workspace ID replacement function
    result = workspace._replace_workspace_ids(json_content, create_test_item("DataPipeline"))

    # Verify that the default workspace ID was replaced with the target workspace ID
    assert "00000000-0000-0000-0000-000000000000" not in result
    assert valid_workspace_id in result
    assert '"workspaceId": "' + valid_workspace_id + '"' in result


@pytest.fixture
def semantic_refresh_pipeline(temp_workspace_dir, patched_fabric_workspace, valid_workspace_id):
    """Create a pipeline and deployed semantic model for refresh rebinding tests."""
    workspace = patched_fabric_workspace(valid_workspace_id, str(temp_workspace_dir))
    pipeline_dir = temp_workspace_dir / "Refresh.DataPipeline"
    pipeline_dir.mkdir()
    definition = {
        "properties": {
            "activities": [
                {
                    "name": "Refresh model",
                    "type": "PBISemanticModelRefresh",
                    "typeProperties": {
                        "groupId": constants.DEFAULT_GUID,
                        "datasetId": "11111111-1111-4111-8111-111111111111",
                    },
                    "externalReferences": {"connection": constants.DEFAULT_GUID},
                }
            ]
        }
    }
    (pipeline_dir / "pipeline-content.json").write_text(json.dumps(definition), encoding="utf-8")
    pipeline = Item(
        "DataPipeline", "Refresh", "", "", logical_id="22222222-2222-4222-8222-222222222222", path=pipeline_dir
    )
    pipeline.collect_item_files()
    model = Item(
        "SemanticModel",
        "Model",
        "",
        "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
        logical_id="11111111-1111-4111-8111-111111111111",
    )
    workspace.repository_items = {"DataPipeline": {pipeline.name: pipeline}, "SemanticModel": {model.name: model}}
    return workspace, pipeline, definition


@pytest.mark.parametrize("pipeline_guid", ["", "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"])
@pytest.mark.parametrize("nested", [False, True])
def test_publish_semantic_refresh_rebinds_workspace_and_model(semantic_refresh_pipeline, pipeline_guid, nested):
    """Exercise logical IDs, parameters, and workspace IDs in the actual API payload."""
    workspace, pipeline, definition = semantic_refresh_pipeline
    activities = definition["properties"]["activities"]
    expected_refresh = activities[0]
    if nested:
        activities = [
            {
                "type": "ForEach",
                "typeProperties": {
                    "activities": [{"type": "Switch", "typeProperties": {"cases": [{"activities": activities}]}}]
                },
            }
        ]
    activities.append({"type": "TridentNotebook", "typeProperties": {"workspaceId": constants.DEFAULT_GUID}})
    definition["properties"]["activities"] = activities
    pipeline.item_files[0].contents = json.dumps(definition)
    pipeline.guid = pipeline_guid
    workspace.environment = "TEST"
    workspace.environment_parameter = {
        "find_replace": [{"find_value": "Refresh model", "replace_value": {"TEST": "Refresh target model"}}]
    }

    DataPipelinePublisher(workspace).publish_one(pipeline.name, pipeline)

    request = workspace.endpoint.invoke.call_args.kwargs
    expected_url = (
        f"{workspace.base_api_url}/items/{pipeline_guid}/updateDefinition?updateMetadata=True"
        if pipeline_guid
        else f"{workspace.base_api_url}/items"
    )
    assert request["url"] == expected_url
    part = next(p for p in request["body"]["definition"]["parts"] if p["path"] == "pipeline-content.json")
    published = json.loads(base64.b64decode(part["payload"]))
    expected_refresh["name"] = "Refresh target model"
    expected_refresh["typeProperties"]["groupId"] = workspace.workspace_id
    expected_refresh["typeProperties"]["datasetId"] = workspace.repository_items["SemanticModel"]["Model"].guid

    activities[-1]["typeProperties"]["workspaceId"] = workspace.workspace_id
    assert published == definition


def test_publish_semantic_refresh_preserves_other_references(semantic_refresh_pipeline):
    """Test that explicit group IDs, expressions, and unrelated default GUIDs remain unchanged."""
    workspace, pipeline, definition = semantic_refresh_pipeline
    refresh = definition["properties"]["activities"][0]
    activities = []
    for group_id in (
        "cccccccc-cccc-4ccc-8ccc-cccccccccccc",
        "@pipeline().parameters.workspace",
        {"type": "Expression", "value": constants.DEFAULT_GUID},
        {"type": "Expression", "value": "@pipeline().parameters.workspace"},
        None,
    ):
        activity = json.loads(json.dumps(refresh))
        activity["typeProperties"]["groupId"] = group_id
        activities.append(activity)
    activities.append({"type": "PBISemanticModelRefresh", "typeProperties": {}})
    definition["properties"]["activities"] = activities
    definition["properties"]["parameters"] = {"otherId": {"defaultValue": constants.DEFAULT_GUID}}
    pipeline.item_files[0].contents = json.dumps(definition)
    expected = json.loads(
        json.dumps(definition).replace(
            refresh["typeProperties"]["datasetId"], workspace.repository_items["SemanticModel"]["Model"].guid
        )
    )

    DataPipelinePublisher(workspace).publish_one(pipeline.name, pipeline)

    part = workspace.endpoint.invoke.call_args.kwargs["body"]["definition"]["parts"][0]
    assert json.loads(base64.b64decode(part["payload"])) == expected


@pytest.mark.parametrize("item_type", ["DataPipeline", "Notebook", "SemanticModel", "Reflex"])
def test_group_id_workspace_replacement_is_scoped_to_datapipelines(semantic_refresh_pipeline, item_type):
    """Test that only DataPipeline group IDs change while existing workspace replacement is preserved."""
    workspace, _pipeline, _definition = semantic_refresh_pipeline
    content = {
        "groupId": constants.DEFAULT_GUID,
        "nested": {"groupId": constants.DEFAULT_GUID},
        "expression": {"groupId": {"type": "Expression", "value": constants.DEFAULT_GUID}},
        "connection": constants.DEFAULT_GUID,
        "workspaceId": constants.DEFAULT_GUID,
    }
    raw_content = json.dumps(content, indent=2)

    result = workspace._replace_workspace_ids(raw_content, create_test_item(item_type))

    content["workspaceId"] = workspace.workspace_id
    if item_type == "DataPipeline":
        content["groupId"] = workspace.workspace_id
        content["nested"]["groupId"] = workspace.workspace_id
    assert result == json.dumps(content, indent=2)


def test_group_id_workspace_replacement_requires_exact_key(semantic_refresh_pipeline):
    """Test that groupId matching excludes lookalike keys without changing legacy workspace matching."""
    workspace, pipeline, _definition = semantic_refresh_pipeline
    content = dict.fromkeys(
        ["groupId", "notgroupId", "mygroupId", "my-groupId", "prefix.groupId", " groupId", "notworkspaceId"],
        constants.DEFAULT_GUID,
    )

    result = workspace._replace_workspace_ids(json.dumps(content), pipeline)

    content["groupId"] = workspace.workspace_id
    content["notworkspaceId"] = workspace.workspace_id
    assert json.loads(result) == content


def test_bulk_semantic_refresh_preserves_references_for_service_resolution(semantic_refresh_pipeline):
    """Test that bulk preparation leaves workspace and logical model references for the service."""
    workspace, pipeline, definition = semantic_refresh_pipeline
    parts = workspace._prepare_bulk_item_parts(pipeline, DataPipelinePublisher(workspace))
    published = json.loads(base64.b64decode(parts[0]["payload"]))
    assert published == definition


def test_workspace_id_replacement_in_reflex_definition(
    patched_fabric_workspace, valid_workspace_id, temp_workspace_dir
):
    """Test replacement of a workspace ID embedded in an escaped Reflex action definition."""
    reflex_content = (
        r'{"name":"FabricItemBinding","arguments":['
        r"{\"name\":\"workspaceId\",\"type\":\"string\","
        r"\"value\":\"00000000-0000-0000-0000-000000000000\"}]}"
    )

    with patch.object(FabricWorkspace, "_refresh_repository_items"):
        workspace = patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            item_type_in_scope=["Reflex"],
        )

    assert constants.DEFAULT_GUID in workspace._replace_workspace_ids(reflex_content, create_test_item("Notebook"))

    result = workspace._replace_workspace_ids(reflex_content, create_test_item("Reflex"))

    assert constants.DEFAULT_GUID not in result
    assert rf"\"value\":\"{valid_workspace_id}\"" in result


@pytest.mark.parametrize(
    "content",
    [
        "{}",
        '{\n  "dependencies": [{"FolderObjectId": "00000000-0000-0000-0000-000000000000"}],\n'
        '  "workspaceId": "00000000-0000-0000-0000-000000000000"\n}\n',
    ],
    ids=["empty-definition", "preserve-folder-reference"],
)
def test_workspace_id_replacement_in_graph_query_set_definition(
    patched_fabric_workspace, valid_workspace_id, temp_workspace_dir, content
):
    """Preserve FolderObjectId and formatting while replacing ordinary workspace references."""
    with patch.object(FabricWorkspace, "_refresh_repository_items"):
        workspace = patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            item_type_in_scope=["GraphQuerySet"],
        )

    result = workspace._replace_workspace_ids(content, create_test_item("GraphQuerySet"))

    assert result == content.replace(
        f'"workspaceId": "{constants.DEFAULT_GUID}"',
        f'"workspaceId": "{valid_workspace_id}"',
    )


def test_workspace_id_replacement_in_python(patched_fabric_workspace, valid_workspace_id, temp_workspace_dir):
    """Test that workspace IDs are properly replaced in Python files (like notebook-content.py)."""
    # Python content with workspace ID that should be replaced (as in notebook metadata)
    python_content = """# META {
# META   "dependencies": {
# META     "environment": {
# META       "environmentId": "a277ea4a-e87f-8537-4ce0-39db11d4aade",
# META       "workspaceId": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }"""

    with patch.object(FabricWorkspace, "_refresh_repository_items"):
        workspace = patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            item_type_in_scope=["Notebook"],
        )

    # Test the workspace ID replacement function
    result = workspace._replace_workspace_ids(python_content, create_test_item("Notebook"))

    # Verify that the default workspace ID was replaced with the target workspace ID
    assert "00000000-0000-0000-0000-000000000000" not in result
    assert valid_workspace_id in result
    assert 'workspaceId": "' + valid_workspace_id + '"' in result


def test_workspace_id_replacement_eventstream_json(patched_fabric_workspace, valid_workspace_id, temp_workspace_dir):
    """Test workspace ID replacement in Eventstream JSON files with multiple occurrences."""
    eventstream_content = """{
  "destinations": [
    {
      "name": "DataActivator",
      "type": "Activator",
      "properties": {
        "workspaceId": "00000000-0000-0000-0000-000000000000",
        "itemId": "c3bf82de-14b6-af39-4852-dda67eccd7c0"
      }
    },
    {
      "name": "Lakehouse",
      "type": "Lakehouse",
      "properties": {
        "workspaceId": "00000000-0000-0000-0000-000000000000",
        "itemId": "c916eeb0-dd6a-ae32-4f4f-966d2414b239"
      }
    },
    {
      "name": "Eventhouse",
      "type": "Eventhouse",
      "properties": {
        "workspaceId": "00000000-0000-0000-0000-000000000000",
        "itemId": "a51e98dd-5993-8e1c-443f-02aa53d4db74"
      }
    }
  ]
}"""

    with patch.object(FabricWorkspace, "_refresh_repository_items"):
        workspace = patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            item_type_in_scope=["Eventstream"],
        )

    result = workspace._replace_workspace_ids(eventstream_content, create_test_item("Eventstream"))

    # Verify all three workspace IDs were replaced
    assert "00000000-0000-0000-0000-000000000000" not in result
    assert result.count(f'"workspaceId": "{valid_workspace_id}"') == 3


def test_workspace_id_replacement_yaml_format(patched_fabric_workspace, valid_workspace_id, temp_workspace_dir):
    """Test workspace ID replacement in YAML-style formats."""
    yaml_content = """
configuration:
  lakehouse:
    default_lakehouse_workspace_id: "00000000-0000-0000-0000-000000000000"
  environment:
    workspaceId = "00000000-0000-0000-0000-000000000000"
  other:
    workspace: "00000000-0000-0000-0000-000000000000"
"""

    with patch.object(FabricWorkspace, "_refresh_repository_items"):
        workspace = patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            item_type_in_scope=["Environment"],
        )

    result = workspace._replace_workspace_ids(yaml_content, create_test_item("Environment"))

    # Verify all different property name formats are replaced
    assert "00000000-0000-0000-0000-000000000000" not in result
    assert f'default_lakehouse_workspace_id: "{valid_workspace_id}"' in result
    assert f'workspaceId = "{valid_workspace_id}"' in result
    assert f'workspace: "{valid_workspace_id}"' in result


def test_workspace_id_replacement_mixed_formats(patched_fabric_workspace, valid_workspace_id, temp_workspace_dir):
    """Test workspace ID replacement with mixed JSON and YAML formats in same content."""
    mixed_content = """{
  "pipeline": {
    "properties": {
      "workspaceId": "00000000-0000-0000-0000-000000000000"
    }
  },
  "configuration": {
    "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000",
    "workspace" = "00000000-0000-0000-0000-000000000000"
  }
}"""

    with patch.object(FabricWorkspace, "_refresh_repository_items"):
        workspace = patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            item_type_in_scope=["DataPipeline"],
        )

    result = workspace._replace_workspace_ids(mixed_content, create_test_item("DataPipeline"))

    # Verify all formats are replaced correctly
    assert "00000000-0000-0000-0000-000000000000" not in result
    assert f'"workspaceId": "{valid_workspace_id}"' in result
    assert f'"default_lakehouse_workspace_id": "{valid_workspace_id}"' in result
    assert f'"workspace" = "{valid_workspace_id}"' in result


def test_workspace_id_replacement_whitespace_variations(
    patched_fabric_workspace, valid_workspace_id, temp_workspace_dir
):
    """Test workspace ID replacement with various whitespace patterns."""
    whitespace_content = """
{
  "test1": {
    "workspaceId":"00000000-0000-0000-0000-000000000000"
  },
  "test2": {
    "workspaceId"  :  "00000000-0000-0000-0000-000000000000"
  },
  "test3": {
    workspaceId   =   "00000000-0000-0000-0000-000000000000"
  },
  "test4": {
    "workspace"    :    "00000000-0000-0000-0000-000000000000"
  }
}
"""

    with patch.object(FabricWorkspace, "_refresh_repository_items"):
        workspace = patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            item_type_in_scope=["DataPipeline"],
        )

    result = workspace._replace_workspace_ids(whitespace_content, create_test_item("DataPipeline"))

    # Verify all whitespace variations are handled
    assert "00000000-0000-0000-0000-000000000000" not in result
    assert result.count(valid_workspace_id) == 4


def test_workspace_id_replacement_non_default_values_preserved(
    patched_fabric_workspace, valid_workspace_id, temp_workspace_dir
):
    """Test that non-default workspace IDs are NOT replaced (regression test)."""
    # Use a different workspace ID that should not be replaced
    other_workspace_id = "12345678-1234-1234-1234-123456789012"
    content_with_other_id = f'''{{
  "properties": {{
    "activities": [
      {{
        "type": "TridentNotebook",
        "typeProperties": {{
          "workspaceId": "{other_workspace_id}",
          "notebookId": "99b570c5-0c79-9dc4-4c9b-fa16c621384c"
        }}
      }},
      {{
        "type": "TridentNotebook",
        "typeProperties": {{
          "workspaceId": "00000000-0000-0000-0000-000000000000",
          "notebookId": "88a570c5-0c79-9dc4-4c9b-fa16c621384c"
        }}
      }}
    ]
  }}
}}'''

    with patch.object(FabricWorkspace, "_refresh_repository_items"):
        workspace = patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            item_type_in_scope=["DataPipeline"],
        )

    result = workspace._replace_workspace_ids(content_with_other_id, create_test_item("DataPipeline"))

    # Verify only default workspace ID was replaced, other ID preserved
    assert "00000000-0000-0000-0000-000000000000" not in result
    assert other_workspace_id in result  # This should be preserved
    assert result.count(valid_workspace_id) == 1  # Only one replacement
    assert result.count(other_workspace_id) == 1  # Original preserved


def test_workspace_id_replacement_edge_cases(patched_fabric_workspace, valid_workspace_id, temp_workspace_dir):
    """Test workspace ID replacement edge cases and current regex behavior."""
    edge_cases_content = """
// Comment with workspaceId: "00000000-0000-0000-0000-000000000000" - this gets replaced due to current regex
{
  "validCase1": {
    "workspaceId": "00000000-0000-0000-0000-000000000000"
  },
  "validCase2": {
    "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000"
  },
  "invalidCase1": {
    "workspaceIdNot": "00000000-0000-0000-0000-000000000000"
  },
  "invalidCase2": {
    "notworkspaceId": "00000000-0000-0000-0000-000000000000"
  },
  "validCase3": {
    workspace: "00000000-0000-0000-0000-000000000000"
  }
}
"""

    with patch.object(FabricWorkspace, "_refresh_repository_items"):
        workspace = patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            item_type_in_scope=["DataPipeline"],
        )

    result = workspace._replace_workspace_ids(edge_cases_content, create_test_item("DataPipeline"))

    # Current regex behavior: matches comments and partial matches like "notworkspaceId"
    # This documents the current behavior for regression testing
    assert result.count(valid_workspace_id) == 5  # comment, validCase1, validCase2, invalidCase2, validCase3
    assert '"workspaceIdNot": "00000000-0000-0000-0000-000000000000"' in result  # Should not be replaced (prefix case)
    assert f'"notworkspaceId": "{valid_workspace_id}"' in result  # Gets replaced (suffix matches workspaceId)
    assert f'// Comment with workspaceId: "{valid_workspace_id}"' in result  # Comment gets replaced


def test_workspace_id_replacement_comprehensive_item_types(
    patched_fabric_workspace, valid_workspace_id, temp_workspace_dir
):
    """Test workspace ID replacement across different item type contexts."""
    # Test content that might appear in different item types
    comprehensive_content = """
{
  "notebook": {
    "metadata": {
      "environment": {
        "workspaceId": "00000000-0000-0000-0000-000000000000"
      }
    }
  },
  "pipeline": {
    "activities": [{
      "typeProperties": {
        "workspaceId": "00000000-0000-0000-0000-000000000000"
      }
    }]
  },
  "eventstream": {
    "destinations": [{
      "properties": {
        "workspaceId": "00000000-0000-0000-0000-000000000000"
      }
    }]
  },
  "lakehouse": {
    "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000"
  },
  "environment": {
    "workspace": "00000000-0000-0000-0000-000000000000"
  }
}
"""

    # Test with different item types to ensure the replacement works regardless of item type context
    item_types_to_test = ["Notebook", "DataPipeline", "Eventstream", "Lakehouse", "Environment"]

    for item_type in item_types_to_test:
        with patch.object(FabricWorkspace, "_refresh_repository_items"):
            workspace = patched_fabric_workspace(
                workspace_id=valid_workspace_id,
                repository_directory=str(temp_workspace_dir),
                item_type_in_scope=[item_type],
            )

        result = workspace._replace_workspace_ids(comprehensive_content, create_test_item(item_type))

        # Verify all workspace IDs are replaced regardless of item type context
        assert "00000000-0000-0000-0000-000000000000" not in result, f"Failed for item type: {item_type}"
        assert result.count(valid_workspace_id) == 5, f"Incorrect replacement count for item type: {item_type}"


def test_environment_parameter_replacement_issue(patched_fabric_workspace, temp_workspace_dir, valid_workspace_id):
    """Test that parameter replacement works correctly with different environment values.

    This test ensures that the issue where parameter replacement doesn't work when
    environment defaults to 'N/A' is properly handled.
    """
    # Create parameter.yml file with environment-specific replacements
    parameter_content = """
find_replace:
    - find_value: "test-guid-to-replace"
      replace_value:
        PPE: "ppe-replacement-value"
        PROD: "prod-replacement-value"
      item_type: "Notebook"
      item_name: ["Test Notebook"]
"""

    # Create notebook structure
    notebook_dir = temp_workspace_dir / "Test Notebook.Notebook"
    notebook_dir.mkdir(parents=True)

    notebook_content = 'test_value = "test-guid-to-replace"'

    # Write files
    (temp_workspace_dir / "parameter.yml").write_text(parameter_content)
    (notebook_dir / "notebook-content.py").write_text(notebook_content)

    from fabric_cicd._common._file import File
    from fabric_cicd._common._item import Item

    # Test 1: Without environment parameter (defaults to 'N/A')
    with patch.object(FabricWorkspace, "_refresh_repository_items"):
        workspace_no_env = patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            item_type_in_scope=["Notebook"],
        )

    # Test 2: With environment parameter (PPE)
    with patch.object(FabricWorkspace, "_refresh_repository_items"):
        workspace_with_env = patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            item_type_in_scope=["Notebook"],
            environment="PPE",
        )

    # Create test objects for parameter replacement
    test_item = Item(type="Notebook", name="Test Notebook", description="", guid="test-guid", path=notebook_dir)
    test_file = File(item_path=notebook_dir, file_path=notebook_dir / "notebook-content.py")

    # Test parameter replacement with default environment
    replaced_content_no_env = workspace_no_env._replace_parameters(test_file, test_item)

    # Test parameter replacement with specific environment
    replaced_content_with_env = workspace_with_env._replace_parameters(test_file, test_item)

    # Assertions
    # With default environment ('N/A'), replacement should NOT occur
    assert "test-guid-to-replace" in replaced_content_no_env, "Original value should remain when environment is N/A"
    assert "ppe-replacement-value" not in replaced_content_no_env, (
        "Replacement should not occur with default environment"
    )

    # With specific environment (PPE), replacement SHOULD occur
    assert "test-guid-to-replace" not in replaced_content_with_env, (
        "Original value should be replaced when environment matches"
    )
    assert "ppe-replacement-value" in replaced_content_with_env, "Replacement should occur with matching environment"


def test_environment_parameter_replacement_ignore_case(
    patched_fabric_workspace, temp_workspace_dir, valid_workspace_id
):
    """Test that find_replace with ignore_case performs case-insensitive replacement."""
    parameter_content = """
find_replace:
    - find_value: "MyDevServer"
      replace_value:
        PPE: "my-ppe-server"
        PROD: "my-prod-server"
      ignore_case: "true"
"""

    notebook_dir = temp_workspace_dir / "Test Notebook.Notebook"
    notebook_dir.mkdir(parents=True)

    # Content has different casing than find_value
    notebook_content = 'server = "MYDEVSERVER"\nbackup = "mydevserver"'

    (temp_workspace_dir / "parameter.yml").write_text(parameter_content)
    (notebook_dir / "notebook-content.py").write_text(notebook_content)

    from fabric_cicd._common._file import File
    from fabric_cicd._common._item import Item

    with patch.object(FabricWorkspace, "_refresh_repository_items"):
        workspace = patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            item_type_in_scope=["Notebook"],
            environment="PPE",
        )

    test_item = Item(type="Notebook", name="Test Notebook", description="", guid="test-guid", path=notebook_dir)
    test_file = File(item_path=notebook_dir, file_path=notebook_dir / "notebook-content.py")

    result = workspace._replace_parameters(test_file, test_item)

    # Both case variants should be replaced
    assert "MYDEVSERVER" not in result
    assert "mydevserver" not in result
    assert result.count("my-ppe-server") == 2


def test_environment_parameter_replacement_ignore_case_regex(
    patched_fabric_workspace, temp_workspace_dir, valid_workspace_id
):
    """Test that find_replace with ignore_case and is_regex performs case-insensitive regex replacement."""
    parameter_content = """
find_replace:
    - find_value: server_name="([^"]+)"
      replace_value:
        PPE: "ppe-server.database.windows.net"
      is_regex: "true"
      ignore_case: "true"
"""

    notebook_dir = temp_workspace_dir / "Test Notebook.Notebook"
    notebook_dir.mkdir(parents=True)

    # Content has different casing than regex pattern
    notebook_content = 'SERVER_NAME="dev-server.database.windows.net"'

    (temp_workspace_dir / "parameter.yml").write_text(parameter_content)
    (notebook_dir / "notebook-content.py").write_text(notebook_content)

    from fabric_cicd._common._file import File
    from fabric_cicd._common._item import Item

    with patch.object(FabricWorkspace, "_refresh_repository_items"):
        workspace = patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            item_type_in_scope=["Notebook"],
            environment="PPE",
        )

    test_item = Item(type="Notebook", name="Test Notebook", description="", guid="test-guid", path=notebook_dir)
    test_file = File(item_path=notebook_dir, file_path=notebook_dir / "notebook-content.py")

    result = workspace._replace_parameters(test_file, test_item)

    # Regex captured group should be replaced, surrounding text preserved
    assert "dev-server.database.windows.net" not in result
    assert 'SERVER_NAME="ppe-server.database.windows.net"' in result


def test_key_value_replace_notebook_py_not_treated_as_yaml(
    patched_fabric_workspace, temp_workspace_dir, valid_workspace_id
):
    """Ensure non-YAML files are not impacted by YAML parameterization even when their content parses as YAML."""
    parameter_content = """
key_value_replace:
    - find_key: $.*
      replace_value:
        PPE: replaced-value
      item_type: Notebook
"""

    notebook_dir = temp_workspace_dir / "Test Notebook.Notebook"
    notebook_dir.mkdir(parents=True)

    # Uncommented code parses as a YAML mapping; everything else is a YAML comment
    notebook_content = (
        "# Fabric notebook source\n\n"
        "# CELL ********************\n\n"
        'for p in ["a", "b"]:\n'
        "    spark.conf.set(p, globals()[p])\n"
    )

    (temp_workspace_dir / "parameter.yml").write_text(parameter_content)
    (notebook_dir / "notebook-content.py").write_text(notebook_content)

    from fabric_cicd._common._file import File
    from fabric_cicd._common._item import Item

    with patch.object(FabricWorkspace, "_refresh_repository_items"):
        workspace = patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            item_type_in_scope=["Notebook"],
            environment="PPE",
        )

    test_item = Item(type="Notebook", name="Test Notebook", description="", guid="test-guid", path=notebook_dir)
    test_file = File(item_path=notebook_dir, file_path=notebook_dir / "notebook-content.py")

    result = workspace._replace_parameters(test_file, test_item)

    # Notebook content is returned unchanged: prologue and cell markers preserved
    assert result == notebook_content


def test_key_value_replace_yaml_extension_still_applied(
    patched_fabric_workspace, temp_workspace_dir, valid_workspace_id
):
    """Ensures the YAML allow-list still dispatches genuine .yml files through the YAML path."""
    parameter_content = """
key_value_replace:
    - find_key: $.driver_cores
      replace_value:
        PPE: 16
"""

    env_dir = temp_workspace_dir / "Test Environment.Environment" / "Setting"
    env_dir.mkdir(parents=True)

    yaml_content = "enable_native_execution_engine: false\ndriver_cores: 8\n"

    (temp_workspace_dir / "parameter.yml").write_text(parameter_content)
    (env_dir / "Sparkcompute.yml").write_text(yaml_content)

    from fabric_cicd._common._file import File
    from fabric_cicd._common._item import Item

    with patch.object(FabricWorkspace, "_refresh_repository_items"):
        workspace = patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            item_type_in_scope=["Environment"],
            environment="PPE",
        )

    item_dir = temp_workspace_dir / "Test Environment.Environment"
    test_item = Item(type="Environment", name="Test Environment", description="", guid="test-guid", path=item_dir)
    test_file = File(item_path=item_dir, file_path=env_dir / "Sparkcompute.yml")

    result = workspace._replace_parameters(test_file, test_item)

    # .yml is in the allow-list, so the replacement is applied
    import yaml as _yaml

    assert _yaml.safe_load(result)["driver_cores"] == 16


def test_empty_logical_id_validation(temp_workspace_dir, patched_fabric_workspace, valid_workspace_id):
    """Test that empty logical IDs raise a ParsingError during repository refresh."""
    from fabric_cicd._common._exceptions import ParsingError

    # Create a .platform file with empty logical ID
    item_dir = temp_workspace_dir / "TestItem.Notebook"
    item_dir.mkdir(parents=True, exist_ok=True)
    platform_file_path = item_dir / ".platform"

    metadata_content = {
        "metadata": {
            "type": "Notebook",
            "displayName": "Test Item with Empty Logical ID",
            "description": "Test item for empty logical ID validation",
        },
        "config": {"logicalId": ""},  # Empty logical ID
    }

    with platform_file_path.open("w", encoding="utf-8") as f:
        json.dump(metadata_content, f, ensure_ascii=False)

    # Create a dummy content file
    with (item_dir / "dummy.txt").open("w", encoding="utf-8") as f:
        f.write("Dummy file content")

    # Test that ParsingError is raised when trying to refresh repository items
    with pytest.raises(ParsingError) as exc_info:
        patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            item_type_in_scope=["Notebook"],
        )

    # Verify the error message contains the expected information
    assert "logicalId cannot be empty" in str(exc_info.value)
    assert str(platform_file_path) in str(exc_info.value)


def test_whitespace_only_logical_id_validation(temp_workspace_dir, patched_fabric_workspace, valid_workspace_id):
    """Test that logical IDs with only whitespace raise a ParsingError."""
    from fabric_cicd._common._exceptions import ParsingError

    # Create a .platform file with whitespace-only logical ID
    item_dir = temp_workspace_dir / "TestItem.Notebook"
    item_dir.mkdir(parents=True, exist_ok=True)
    platform_file_path = item_dir / ".platform"

    metadata_content = {
        "metadata": {
            "type": "Notebook",
            "displayName": "Test Item with Whitespace Logical ID",
            "description": "Test item for whitespace logical ID validation",
        },
        "config": {"logicalId": "   "},  # Whitespace-only logical ID
    }

    with platform_file_path.open("w", encoding="utf-8") as f:
        json.dump(metadata_content, f, ensure_ascii=False)

    # Create a dummy content file
    with (item_dir / "dummy.txt").open("w", encoding="utf-8") as f:
        f.write("Dummy file content")

    # Test that ParsingError is raised when trying to refresh repository items
    with pytest.raises(ParsingError) as exc_info:
        patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            item_type_in_scope=["Notebook"],
        )

    # Verify the error message
    assert "logicalId cannot be empty" in str(exc_info.value)


def test_valid_logical_id_works_correctly(temp_workspace_dir, patched_fabric_workspace, valid_workspace_id):
    """Test that valid logical IDs continue to work correctly after adding validation."""
    # Create a .platform file with valid logical ID
    item_dir = temp_workspace_dir / "TestItem.Notebook"
    item_dir.mkdir(parents=True, exist_ok=True)
    platform_file_path = item_dir / ".platform"

    metadata_content = {
        "metadata": {
            "type": "Notebook",
            "displayName": "Test Item with Valid Logical ID",
            "description": "Test item for valid logical ID verification",
        },
        "config": {"logicalId": "valid-logical-id-123"},  # Valid logical ID
    }

    with platform_file_path.open("w", encoding="utf-8") as f:
        json.dump(metadata_content, f, ensure_ascii=False)

    # Create a dummy content file
    with (item_dir / "dummy.txt").open("w", encoding="utf-8") as f:
        f.write("Dummy file content")

    # This should work without raising any exception
    workspace = patched_fabric_workspace(
        workspace_id=valid_workspace_id, repository_directory=str(temp_workspace_dir), item_type_in_scope=["Notebook"]
    )

    # Verify the item was loaded correctly (validation happens automatically during refresh)
    assert "Notebook" in workspace.repository_items
    assert "Test Item with Valid Logical ID" in workspace.repository_items["Notebook"]
    assert (
        workspace.repository_items["Notebook"]["Test Item with Valid Logical ID"].logical_id == "valid-logical-id-123"
    )


def test_empty_logical_id_validation_during_publish(temp_workspace_dir, patched_fabric_workspace, valid_workspace_id):
    """Test that empty logical IDs are caught during workspace initialization."""
    from fabric_cicd._common._exceptions import ParsingError

    # Create a .platform file with empty logical ID
    item_dir = temp_workspace_dir / "TestItem.Notebook"
    item_dir.mkdir(parents=True, exist_ok=True)
    platform_file_path = item_dir / ".platform"

    metadata_content = {
        "metadata": {
            "type": "Notebook",
            "displayName": "Test Item with Empty Logical ID",
            "description": "Test item for empty logical ID validation during publish",
        },
        "config": {"logicalId": ""},  # Empty logical ID
    }

    with platform_file_path.open("w", encoding="utf-8") as f:
        json.dump(metadata_content, f, ensure_ascii=False)

    # Create a dummy content file
    with (item_dir / "dummy.txt").open("w", encoding="utf-8") as f:
        f.write("Dummy file content")

    # Test that ParsingError is raised during workspace initialization
    with pytest.raises(ParsingError) as exc_info:
        patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            item_type_in_scope=["Notebook"],
        )

    # Verify the error message contains the expected information
    assert "logicalId cannot be empty" in str(exc_info.value)
    assert str(platform_file_path) in str(exc_info.value)


def test_multiple_empty_logical_ids_validation(temp_workspace_dir, patched_fabric_workspace, valid_workspace_id):
    """Test that multiple empty logical IDs are all reported at once."""
    from fabric_cicd._common._exceptions import ParsingError

    # Create multiple .platform files with empty logical IDs
    item_dirs = ["TestItem1.Notebook", "TestItem2.Notebook", "TestItem3.Environment"]
    platform_file_paths = []

    for item_dir_name in item_dirs:
        item_dir = temp_workspace_dir / item_dir_name
        item_dir.mkdir(parents=True, exist_ok=True)
        platform_file_path = item_dir / ".platform"
        platform_file_paths.append(platform_file_path)

        item_type = "Notebook" if "Notebook" in item_dir_name else "Environment"
        metadata_content = {
            "metadata": {
                "type": item_type,
                "displayName": f"Test Item {item_dir_name}",
                "description": "Test item for multiple empty logical ID validation",
            },
            "config": {"logicalId": ""},  # Empty logical ID
        }

        with platform_file_path.open("w", encoding="utf-8") as f:
            json.dump(metadata_content, f, ensure_ascii=False)

        # Create a dummy content file
        with (item_dir / "dummy.txt").open("w", encoding="utf-8") as f:
            f.write("Dummy file content")

    # Test that ParsingError is raised when trying to refresh repository items
    with pytest.raises(ParsingError) as exc_info:
        patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            item_type_in_scope=["Notebook", "Environment"],
        )

    # Verify the error message contains information about all empty logical IDs
    error_message = str(exc_info.value)
    assert "logicalId cannot be empty in the following files:" in error_message
    for platform_file_path in platform_file_paths:
        assert str(platform_file_path) in error_message


def test_single_empty_logical_id_validation_message(temp_workspace_dir, patched_fabric_workspace, valid_workspace_id):
    """Test that a single empty logical ID shows the original error format."""
    from fabric_cicd._common._exceptions import ParsingError

    # Create a .platform file with empty logical ID
    item_dir = temp_workspace_dir / "TestItem.Notebook"
    item_dir.mkdir(parents=True, exist_ok=True)
    platform_file_path = item_dir / ".platform"

    metadata_content = {
        "metadata": {
            "type": "Notebook",
            "displayName": "Test Item with Empty Logical ID",
            "description": "Test item for single empty logical ID validation",
        },
        "config": {"logicalId": ""},  # Empty logical ID
    }

    with platform_file_path.open("w", encoding="utf-8") as f:
        json.dump(metadata_content, f, ensure_ascii=False)

    # Create a dummy content file
    with (item_dir / "dummy.txt").open("w", encoding="utf-8") as f:
        f.write("Dummy file content")

    # Test that ParsingError is raised when trying to refresh repository items
    with pytest.raises(ParsingError) as exc_info:
        patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            item_type_in_scope=["Notebook"],
        )

    # Verify the error message uses single file format (not "following files:")
    error_message = str(exc_info.value)
    assert "logicalId cannot be empty in " in error_message
    assert "following files:" not in error_message
    assert str(platform_file_path) in error_message


def create_platform_item(base_path, folder, name, item_type, logical_id):
    """Create an item folder with a .platform file and a content file."""
    item_dir = base_path / folder / f"{name}.{item_type}"
    item_dir.mkdir(parents=True, exist_ok=True)
    metadata_content = {
        "metadata": {"type": item_type, "displayName": name},
        "config": {"logicalId": logical_id},
    }
    with (item_dir / ".platform").open("w", encoding="utf-8") as f:
        json.dump(metadata_content, f, ensure_ascii=False)
    with (item_dir / "dummy.txt").open("w", encoding="utf-8") as f:
        f.write("Dummy file content")


@pytest.mark.parametrize(
    "logical_ids",
    [
        ("11111111-1111-1111-1111-111111111111", "22222222-2222-2222-2222-222222222222"),
        (constants.DEFAULT_GUID, constants.DEFAULT_GUID),
    ],
    ids=["unique_logical_ids", "default_logical_ids"],
)
def test_duplicate_item_name_validation(temp_workspace_dir, patched_fabric_workspace, valid_workspace_id, logical_ids):
    """Test that two items with the same type and name raise a ParsingError naming both folders."""
    from fabric_cicd._common._exceptions import ParsingError

    create_platform_item(temp_workspace_dir, "sales", "nb_report", "Notebook", logical_ids[0])
    create_platform_item(temp_workspace_dir, "finance", "nb_report", "Notebook", logical_ids[1])

    with pytest.raises(ParsingError) as exc_info:
        patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            item_type_in_scope=["Notebook"],
        )

    error_message = str(exc_info.value)
    assert "Duplicate item 'nb_report.Notebook' found in " in error_message
    assert "/sales/nb_report.Notebook" in error_message
    assert "/finance/nb_report.Notebook" in error_message


def test_multiple_duplicate_item_names_validation(temp_workspace_dir, patched_fabric_workspace, valid_workspace_id):
    """Test that every duplicate type and name is reported at once."""
    from fabric_cicd._common._exceptions import ParsingError

    create_platform_item(temp_workspace_dir, "a", "nb_report", "Notebook", "11111111-1111-1111-1111-111111111111")
    create_platform_item(temp_workspace_dir, "b", "nb_report", "Notebook", "22222222-2222-2222-2222-222222222222")
    create_platform_item(temp_workspace_dir, "a", "env_spark", "Environment", "33333333-3333-3333-3333-333333333333")
    create_platform_item(temp_workspace_dir, "b", "env_spark", "Environment", "44444444-4444-4444-4444-444444444444")

    with pytest.raises(ParsingError) as exc_info:
        patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            item_type_in_scope=["Notebook", "Environment"],
        )

    error_message = str(exc_info.value)
    assert "Duplicate items found:" in error_message
    assert "'nb_report.Notebook'" in error_message
    assert "'env_spark.Environment'" in error_message


def test_same_item_name_different_type_works_correctly(
    temp_workspace_dir, patched_fabric_workspace, valid_workspace_id
):
    """Test that items with the same name and a different type are both loaded."""
    create_platform_item(temp_workspace_dir, "a", "sales", "Notebook", "11111111-1111-1111-1111-111111111111")
    create_platform_item(temp_workspace_dir, "b", "sales", "Environment", "22222222-2222-2222-2222-222222222222")

    workspace = patched_fabric_workspace(
        workspace_id=valid_workspace_id,
        repository_directory=str(temp_workspace_dir),
        item_type_in_scope=["Notebook", "Environment"],
    )

    assert "sales" in workspace.repository_items["Notebook"]
    assert "sales" in workspace.repository_items["Environment"]


def test_duplicate_item_name_out_of_scope_is_ignored(temp_workspace_dir, patched_fabric_workspace, valid_workspace_id):
    """Test that duplicates in an item type that is not in scope do not fail the repository refresh."""
    create_platform_item(temp_workspace_dir, "a", "env_spark", "Environment", "11111111-1111-1111-1111-111111111111")
    create_platform_item(temp_workspace_dir, "b", "env_spark", "Environment", "22222222-2222-2222-2222-222222222222")
    create_platform_item(temp_workspace_dir, "a", "nb_report", "Notebook", "33333333-3333-3333-3333-333333333333")

    workspace = patched_fabric_workspace(
        workspace_id=valid_workspace_id,
        repository_directory=str(temp_workspace_dir),
        item_type_in_scope=["Notebook"],
    )

    assert "nb_report" in workspace.repository_items["Notebook"]


def test_duplicate_item_name_reports_only_types_in_scope(
    temp_workspace_dir, patched_fabric_workspace, valid_workspace_id
):
    """Test that the error lists duplicates of item types in scope and leaves out the others."""
    from fabric_cicd._common._exceptions import ParsingError

    create_platform_item(temp_workspace_dir, "a", "nb_report", "Notebook", "11111111-1111-1111-1111-111111111111")
    create_platform_item(temp_workspace_dir, "b", "nb_report", "Notebook", "22222222-2222-2222-2222-222222222222")
    create_platform_item(temp_workspace_dir, "a", "env_spark", "Environment", "33333333-3333-3333-3333-333333333333")
    create_platform_item(temp_workspace_dir, "b", "env_spark", "Environment", "44444444-4444-4444-4444-444444444444")

    with pytest.raises(ParsingError) as exc_info:
        patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            item_type_in_scope=["Notebook"],
        )

    error_message = str(exc_info.value)
    assert "'nb_report.Notebook'" in error_message
    assert "env_spark" not in error_message


def test_fabric_workspace_with_none_item_types_defaults_to_all(
    temp_workspace_dir, patched_fabric_workspace, valid_workspace_id
):
    """Test that FabricWorkspace works correctly when initialized with None item_type_in_scope (defaults to all available types)."""
    # Create a sample item to test with
    item_dir = temp_workspace_dir / "TestNotebook.Notebook"
    item_dir.mkdir(parents=True, exist_ok=True)
    platform_file_path = item_dir / ".platform"

    metadata_content = {
        "metadata": {
            "type": "Notebook",
            "displayName": "Test Notebook",
            "description": "Test notebook for None item types test",
        },
        "config": {"logicalId": "test-logical-id-none"},
    }

    with platform_file_path.open("w", encoding="utf-8") as f:
        json.dump(metadata_content, f, ensure_ascii=False)

    # Create a dummy content file
    with (item_dir / "dummy.txt").open("w", encoding="utf-8") as f:
        f.write("Dummy file content")

    # Test that workspace initializes correctly with None (default behavior)
    workspace = patched_fabric_workspace(
        workspace_id=valid_workspace_id,
        repository_directory=str(temp_workspace_dir),  # item_type_in_scope=None (default)
    )

    # Verify that item_type_in_scope was expanded to all available types
    import fabric_cicd.constants as constants

    expected_types = list(constants.ACCEPTED_ITEM_TYPES)
    assert set(workspace.item_type_in_scope) == set(expected_types), (
        f"Expected all item types, got {workspace.item_type_in_scope}"
    )

    # Verify that the notebook item was loaded correctly
    assert "Notebook" in workspace.repository_items
    assert "Test Notebook" in workspace.repository_items["Notebook"]


def test_parameter_file_path_types(temp_workspace_dir, patched_fabric_workspace, valid_workspace_id):
    """Test different path types for parameter_file_path in FabricWorkspace."""

    # Absolute path - accepted
    param_file = temp_workspace_dir / "parameters.yml"
    param_file.write_text("""
find_replace:
  - find_value: "test-value"
    replace_value:
      DEV: "dev-replacement"
""")

    workspace = patched_fabric_workspace(
        workspace_id=valid_workspace_id,
        repository_directory=str(temp_workspace_dir),
        parameter_file_path=str(param_file),
    )

    assert workspace.parameter_file_path == str(param_file)

    # Relative path - now resolved against repository directory but file doesn't exist
    # This should not raise an exception now, it's handled gracefully
    workspace = patched_fabric_workspace(
        workspace_id=valid_workspace_id,
        repository_directory=str(temp_workspace_dir),
        parameter_file_path="relative/path/parameters.yml",
    )

    # The workspace should be created successfully but with empty parameters
    assert workspace is not None
    assert hasattr(workspace, "environment_parameter")
    assert not workspace.environment_parameter


def test_parameter_file_path_none(temp_workspace_dir, patched_fabric_workspace, valid_workspace_id):
    """Test None cases for parameter_file_path in FabricWorkspace."""
    # Create a workspace with parameter_file_path set to None
    workspace = patched_fabric_workspace(
        workspace_id=valid_workspace_id, repository_directory=str(temp_workspace_dir), parameter_file_path=None
    )
    assert workspace.parameter_file_path is None

    # Create a workspace without parameter_file_path provided
    workspace = patched_fabric_workspace(workspace_id=valid_workspace_id, repository_directory=str(temp_workspace_dir))
    assert workspace.parameter_file_path is None


def test_skip_parameterization_prevents_parameter_yml_auto_discovery(
    temp_workspace_dir, patched_fabric_workspace, valid_workspace_id
):
    """When skip_parameterization=True (config 'parameter' field absent), a parameter.yml
    present in the repository directory must NOT be loaded — _refresh_parameter_file must
    not be called at all, and environment_parameter must remain empty."""
    # Create a parameter.yml in the repo — it must NOT be picked up
    param_file = temp_workspace_dir / "parameter.yml"
    param_file.write_text("find_replace:\n  - find_value: 'secret'\n    replace_value:\n      DEV: 'replaced'\n")
    assert param_file.exists()

    workspace = patched_fabric_workspace(
        workspace_id=valid_workspace_id,
        repository_directory=str(temp_workspace_dir),
        skip_parameterization=True,
    )

    # environment_parameter must be empty — parameter.yml was not auto-discovered
    assert workspace.environment_parameter == {}


def test_skip_parameterization_false_loads_explicit_parameter_file(
    temp_workspace_dir, patched_fabric_workspace, valid_workspace_id
):
    """When skip_parameterization=False (default) and an explicit parameter_file_path is
    given, the parameter file IS loaded and parameterization IS applied."""
    param_file = temp_workspace_dir / "my_params.yml"
    param_file.write_text("find_replace:\n  - find_value: 'secret'\n    replace_value:\n      DEV: 'replaced'\n")

    workspace = patched_fabric_workspace(
        workspace_id=valid_workspace_id,
        repository_directory=str(temp_workspace_dir),
        parameter_file_path=str(param_file),
        environment="DEV",
        skip_parameterization=False,
    )

    # Parameterization must be populated — the explicit file was loaded
    assert "find_replace" in workspace.environment_parameter


def test_parameter_file_path_with_environment(temp_workspace_dir, patched_fabric_workspace, valid_workspace_id):
    """Test that FabricWorkspace works with both parameter_file_path and environment."""
    param_file = temp_workspace_dir / "dev_parameters.yml"
    param_file.write_text("""
find_replace:
  - find_value: "test-value"
    replace_value:
      DEV: "dev-replacement"
""")

    workspace = patched_fabric_workspace(
        workspace_id=valid_workspace_id,
        repository_directory=str(temp_workspace_dir),
        parameter_file_path=str(param_file),
        environment="DEV",
    )

    assert workspace.parameter_file_path == str(param_file)
    assert workspace.environment == "DEV"


def test_parameter_file_path_backward_compatibility(temp_workspace_dir, patched_fabric_workspace, valid_workspace_id):
    """Test that existing code without parameter_file_path continues to work."""
    workspace = patched_fabric_workspace(
        workspace_id=valid_workspace_id,
        repository_directory=str(temp_workspace_dir),
        item_type_in_scope=["Notebook"],
        environment="PROD",
    )

    # Should work as before without parameter_file_path
    assert workspace.parameter_file_path is None
    assert workspace.environment == "PROD"
    assert workspace.item_type_in_scope == ["Notebook"]


def test_parameter_file_path_integration_with_parameter_class(
    temp_workspace_dir, patched_fabric_workspace, valid_workspace_id
):
    """Test that parameter_file_path integrates correctly with Parameter class."""
    param_file = temp_workspace_dir / "test_parameters.yml"
    param_content = """
find_replace:
  - find_value: "test-value"
    replace_value:
      DEV: "dev-replacement"
      PROD: "prod-replacement"
"""
    param_file.write_text(param_content)

    workspace = patched_fabric_workspace(
        workspace_id=valid_workspace_id,
        repository_directory=str(temp_workspace_dir),
        parameter_file_path=str(param_file),
        environment="DEV",
    )

    # The workspace should use the parameter file path
    assert workspace.parameter_file_path == str(param_file)

    # The parameter data should be loaded correctly
    # (Note: This is testing the integration, actual Parameter behavior tested separately)
    assert hasattr(workspace, "environment_parameter")
    assert "find_replace" in workspace.environment_parameter


def test_parameter_file_path_invalid_type_rejected(temp_workspace_dir, patched_fabric_workspace, valid_workspace_id):
    """Test that FabricWorkspace handles invalid types for parameter_file_path."""
    # This should not raise an exception now since Parameter handles the error internally
    workspace = patched_fabric_workspace(
        workspace_id=valid_workspace_id,
        repository_directory=str(temp_workspace_dir),
        parameter_file_path=123,  # Invalid type
    )

    # The workspace should be created, but parameter loading should fail silently
    assert workspace is not None
    assert hasattr(workspace, "environment_parameter")
    # Environment parameter should be empty since the parameter file path was invalid
    assert not workspace.environment_parameter


def test_no_token_credential_raises_error(temp_workspace_dir, valid_workspace_id):
    """Test that constructing FabricWorkspace without token_credential raises TypeError."""

    # Create a simple platform file so directory validation passes
    notebook_dir = temp_workspace_dir / "Test Notebook"
    notebook_dir.mkdir()
    platform_file = notebook_dir / ".platform"
    platform_content = {
        "metadata": {"type": "Notebook", "displayName": "Test Notebook"},
        "config": {"logicalId": "12345678-1234-5678-abcd-1234567890ab"},
    }
    with platform_file.open("w", encoding="utf-8") as f:
        json.dump(platform_content, f)

    with pytest.raises(TypeError) as exc_info:
        FabricWorkspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
        )

    assert "token_credential" in str(exc_info.value)


def test_base_api_url_kwarg_raises_error(temp_workspace_dir, valid_workspace_id):
    """Test that passing base_api_url as kwarg raises an error."""
    from fabric_cicd._common._exceptions import InputError

    # Create a simple platform file
    notebook_dir = temp_workspace_dir / "Test Notebook"
    notebook_dir.mkdir()
    platform_file = notebook_dir / ".platform"
    platform_content = {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/gitIntegration/platformProperties/2.0.0/schema.json",
        "metadata": {"type": "Notebook", "displayName": "Test Notebook"},
        "config": {"version": "2.0", "logicalId": "12345678-1234-5678-abcd-1234567890ab"},
    }

    with platform_file.open("w", encoding="utf-8") as f:
        json.dump(platform_content, f)

    # Test that base_api_url kwarg raises InputError
    with patch("fabric_cicd.fabric_workspace.FabricEndpoint"):
        with pytest.raises(InputError) as exc_info:
            FabricWorkspace(
                workspace_id=valid_workspace_id,
                repository_directory=str(temp_workspace_dir),
                base_api_url="https://custom.api.url",
                token_credential=DummyTokenCredential(),
            )

        # Verify the error message contains the expected text
        assert "base_api_url is no longer supported" in str(exc_info.value)
        assert "constants.DEFAULT_API_ROOT_URL" in str(exc_info.value)


def test_resolve_workspace_name(patched_fabric_workspace, valid_workspace_id, temp_workspace_dir):
    """Tests _resolve_workspace_name resolves display name from workspace ID."""
    mock_endpoint = MagicMock()
    mock_endpoint.invoke.return_value = {
        "body": {
            "id": "mock-workspace-id",
            "displayName": "My Workspace [DEV]",
        }
    }

    with patch("fabric_cicd.fabric_workspace.FabricEndpoint", return_value=mock_endpoint):
        workspace = patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
        )

    workspace.endpoint = mock_endpoint
    result = workspace._resolve_workspace_name()
    assert result == "My Workspace [DEV]"


def test_resolve_workspace_name_not_found(patched_fabric_workspace, valid_workspace_id, temp_workspace_dir):
    """Tests _resolve_workspace_name raises InputError when displayName not in response."""
    from fabric_cicd._common._exceptions import InputError

    mock_endpoint = MagicMock()
    mock_endpoint.invoke.return_value = {"body": {}}

    with patch("fabric_cicd.fabric_workspace.FabricEndpoint", return_value=mock_endpoint):
        workspace = patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
        )

    workspace.endpoint = mock_endpoint
    with pytest.raises(InputError, match="Workspace name could not be resolved from workspace ID"):
        workspace._resolve_workspace_name()


def test_lookup_item_attribute(patched_fabric_workspace, valid_workspace_id, temp_workspace_dir):
    """Test that _lookup_item_attribute correctly finds items in another workspace."""
    # Mock endpoint response for workspace items
    mock_endpoint = MagicMock()

    # Ensure the mock response exactly matches what's expected
    mock_response = {
        "body": {
            "value": [
                {"id": "item-id-1234", "type": "Notebook", "displayName": "Test Notebook"},
                {"id": "item-id-5678", "type": "DataPipeline", "displayName": "Test Pipeline"},
            ]
        }
    }
    mock_endpoint.invoke.return_value = mock_response

    # Create a workspace with our mocked endpoint
    with patch("fabric_cicd.fabric_workspace.FabricEndpoint", return_value=mock_endpoint):
        workspace = patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            item_type_in_scope=["Notebook", "DataPipeline"],
        )

        # Replace the endpoint attribute to ensure our mock is being used
        workspace.endpoint = mock_endpoint

        # Test finding an existing item
        item_id = workspace._lookup_item_attribute("target-workspace-id", "Notebook", "Test Notebook", "id")
        assert item_id == "item-id-1234"

        # Test API was called with correct parameters
        mock_endpoint.invoke.assert_called_with(
            method="GET", url=f"{constants.DEFAULT_API_ROOT_URL}/v1/workspaces/target-workspace-id/items"
        )

        # Test finding a different item type
        item_id = workspace._lookup_item_attribute("target-workspace-id", "DataPipeline", "Test Pipeline", "id")
        assert item_id == "item-id-5678"

        # Test item not found - should raise InputError
        from fabric_cicd._common._exceptions import InputError

        with pytest.raises(InputError) as exc_info:
            workspace._lookup_item_attribute("target-workspace-id", "Notebook", "Non-Existent Notebook", "id")

        assert "Failed to look up item in workspace" in str(exc_info.value)
        assert "target-workspace-id" in str(exc_info.value)
        assert "Notebook" in str(exc_info.value)
        assert "Non-Existent Notebook" in str(exc_info.value)

        # Test item type not found - should raise InputError
        with pytest.raises(InputError) as exc_info:
            workspace._lookup_item_attribute("target-workspace-id", "NonExistentType", "Test Item", "id")

        assert "Failed to look up item in workspace" in str(exc_info.value)
        assert "target-workspace-id" in str(exc_info.value)
        assert "NonExistentType" in str(exc_info.value)
        assert "Test Item" in str(exc_info.value)


def test_kqldatabase_folder_regex_root_eventhouse():
    """KQLDatabase under top-level Eventhouse .children: group(1) is empty string."""
    pattern = re.compile(constants.KQL_DATABASE_FOLDER_PATH_REGEX)
    relative_path = "/SampleEventhouse.Eventhouse/.children/TaxiDB.KQLDatabase"
    match = pattern.match(relative_path)
    assert match is not None, "Regex should match a top-level Eventhouse .children path"
    assert match.group(1) == "", "Expected empty string for group(1) when Eventhouse is at repository root"


def test_kqldatabase_folder_regex_nested_subfolder():
    """KQLDatabase nested under a subfolder before Eventhouse: group(1) captures the subfolder path."""
    pattern = re.compile(constants.KQL_DATABASE_FOLDER_PATH_REGEX)
    relative_path = "/subfolder/EventhouseName.Eventhouse/.children/DB.KQLDatabase"
    match = pattern.match(relative_path)
    assert match is not None, "Regex should match nested Eventhouse .children path"
    assert match.group(1) == "/subfolder", "Expected '/subfolder' captured as the parent path"


def test_kqldatabase_folder_regex_no_match_edge_case():
    """Edge case: paths that do not follow the Eventhouse/.children pattern should not match."""
    pattern = re.compile(constants.KQL_DATABASE_FOLDER_PATH_REGEX)
    # Missing '.Eventhouse/.children' sequence
    bad_paths = [
        "/SomeFolder/TaxiDB.KQLDatabase",  # no Eventhouse container
        "/Another.Eventhouse/TaxiDB.KQLDatabase",  # missing '.children'
        "/prefix/.children/TaxiDB.KQLDatabase",  # missing Eventhouse segment
    ]
    for p in bad_paths:
        assert pattern.match(p) is None, f"Regex should not match path: {p}"


def test_get_item_attribute_caching_basic(patched_fabric_workspace, valid_workspace_id, temp_workspace_dir):
    """Test that _get_item_attribute caches results and returns expected values."""
    mock_endpoint = MagicMock()

    # Mock response for Lakehouse sqlendpoint attribute
    mock_response = {"body": {"properties": {"sqlEndpointProperties": {"connectionString": "test-connection-string"}}}}
    mock_endpoint.invoke.return_value = mock_response

    # Create workspace with mocked endpoint
    with patch("fabric_cicd.fabric_workspace.FabricEndpoint", return_value=mock_endpoint):
        workspace = patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
        )
        workspace.endpoint = mock_endpoint

        # Test fetching an attribute
        result = workspace._get_item_attribute(
            workspace_id="test-workspace-id",
            item_type="Lakehouse",
            item_guid="test-item-guid",
            item_name="Test Lakehouse",
            attribute_name="sqlendpoint",
        )

        # Verify the result is as expected
        assert result == "test-connection-string"

        # Verify API was called once
        assert mock_endpoint.invoke.call_count == 1
        mock_endpoint.invoke.assert_called_with(
            method="GET",
            url=f"{constants.DEFAULT_API_ROOT_URL}/v1/workspaces/test-workspace-id/lakehouses/test-item-guid",
        )


def test_get_item_attribute_mirrored_database(patched_fabric_workspace, valid_workspace_id, temp_workspace_dir):
    """Test that _get_item_attribute resolves sqlendpoint and sqlendpointid for MirroredDatabase items."""
    mock_endpoint = MagicMock()

    # Mock response mirrors the Fabric "Get Mirrored Database" API shape
    mock_response = {
        "body": {
            "properties": {
                "sqlEndpointProperties": {
                    "connectionString": "mirrored-connection-string",
                    "id": "mirrored-endpoint-id",
                }
            }
        }
    }
    mock_endpoint.invoke.return_value = mock_response

    with patch("fabric_cicd.fabric_workspace.FabricEndpoint", return_value=mock_endpoint):
        workspace = patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
        )
        workspace.endpoint = mock_endpoint

        sqlendpoint = workspace._get_item_attribute(
            workspace_id="test-workspace-id",
            item_type="MirroredDatabase",
            item_guid="test-item-guid",
            item_name="Test Mirrored Database",
            attribute_name="sqlendpoint",
        )
        sqlendpointid = workspace._get_item_attribute(
            workspace_id="test-workspace-id",
            item_type="MirroredDatabase",
            item_guid="test-item-guid",
            item_name="Test Mirrored Database",
            attribute_name="sqlendpointid",
        )

        # Both attributes resolve from the mirrored database's sqlEndpointProperties
        assert sqlendpoint == "mirrored-connection-string"
        assert sqlendpointid == "mirrored-endpoint-id"

        # Endpoint is queried via the (case-insensitive) mirroreddatabases collection segment
        mock_endpoint.invoke.assert_called_with(
            method="GET",
            url=f"{constants.DEFAULT_API_ROOT_URL}/v1/workspaces/test-workspace-id/mirroreddatabases/test-item-guid",
        )


@pytest.mark.parametrize(
    "server_fqdn",
    [
        "test-sql-server.database.fabric.microsoft.com,1433",
        "test-sql-server.database.fabric.microsoft.com,1433,unexpected",
    ],
)
def test_get_item_attribute_sqldatabase_host_strips_port(
    patched_fabric_workspace, valid_workspace_id, temp_workspace_dir, server_fqdn
):
    """Test that _get_item_attribute returns only the host for the sqlendpointfqdn attribute."""
    mock_endpoint = MagicMock()

    # Mock response mirrors the Fabric "Get SQL Database" API shape (serverFqdn includes the port)
    mock_endpoint.invoke.return_value = {"body": {"properties": {"serverFqdn": server_fqdn}}}

    with patch("fabric_cicd.fabric_workspace.FabricEndpoint", return_value=mock_endpoint):
        workspace = patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
        )
        workspace.endpoint = mock_endpoint

        sqlendpoint = workspace._get_item_attribute(
            workspace_id="test-workspace-id",
            item_type="SQLDatabase",
            item_guid="test-item-guid",
            item_name="Test SQL Database",
            attribute_name="sqlendpoint",
        )
        sqlendpointfqdn = workspace._get_item_attribute(
            workspace_id="test-workspace-id",
            item_type="SQLDatabase",
            item_guid="test-item-guid",
            item_name="Test SQL Database",
            attribute_name="sqlendpointfqdn",
        )

        # sqlendpoint keeps the port; sqlendpointfqdn strips it
        assert sqlendpoint == server_fqdn
        assert sqlendpointfqdn == "test-sql-server.database.fabric.microsoft.com"
        assert mock_endpoint.invoke.call_count == 1


def test_get_item_attribute_caching_prevents_api_call(patched_fabric_workspace, valid_workspace_id, temp_workspace_dir):
    """Test that fetching the same attribute again uses cache and doesn't make API call."""
    mock_endpoint = MagicMock()

    # Mock response for Lakehouse sqlendpoint attribute
    mock_response = {"body": {"properties": {"sqlEndpointProperties": {"connectionString": "test-connection-string"}}}}
    mock_endpoint.invoke.return_value = mock_response

    # Create workspace with mocked endpoint
    with patch("fabric_cicd.fabric_workspace.FabricEndpoint", return_value=mock_endpoint):
        workspace = patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
        )
        workspace.endpoint = mock_endpoint

        # First call - should make API call
        result1 = workspace._get_item_attribute(
            workspace_id="test-workspace-id",
            item_type="Lakehouse",
            item_guid="test-item-guid",
            item_name="Test Lakehouse",
            attribute_name="sqlendpoint",
        )

        # Second call with same parameters - should use cache
        result2 = workspace._get_item_attribute(
            workspace_id="test-workspace-id",
            item_type="Lakehouse",
            item_guid="test-item-guid",
            item_name="Test Lakehouse",
            attribute_name="sqlendpoint",
        )

        # Verify results are the same
        assert result1 == result2 == "test-connection-string"

        # Verify API was called only once (cached on second call)
        assert mock_endpoint.invoke.call_count == 1


def test_get_item_attribute_different_cache_keys(patched_fabric_workspace, valid_workspace_id, temp_workspace_dir):
    """Test that different cache keys don't collide and each makes separate API calls."""
    mock_endpoint = MagicMock()

    # Mock response for different item types
    def mock_invoke_side_effect(*args, **kwargs):
        url = kwargs.get("url", args[1] if len(args) > 1 else "")
        if "lakehouses" in url:
            return {
                "body": {
                    "properties": {
                        "sqlEndpointProperties": {
                            "id": "endpoint-id-123",
                            "connectionString": "lakehouse-connection-string",
                        }
                    }
                }
            }
        if "warehouses" in url:
            return {"body": {"properties": {"connectionString": "warehouse-connection-string"}}}
        if "eventhouses" in url:
            return {"body": {"properties": {"queryServiceUri": "eventhouse-query-uri"}}}
        return {"body": {}}

    mock_endpoint.invoke.side_effect = mock_invoke_side_effect

    # Create workspace with mocked endpoint
    with patch("fabric_cicd.fabric_workspace.FabricEndpoint", return_value=mock_endpoint):
        workspace = patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
        )
        workspace.endpoint = mock_endpoint

        # Test different combinations to ensure no cache collisions

        # Different item types
        lakehouse_result = workspace._get_item_attribute("ws1", "Lakehouse", "guid1", "name1", "sqlendpoint")
        warehouse_result = workspace._get_item_attribute("ws1", "Warehouse", "guid1", "name1", "sqlendpoint")
        eventhouse_result = workspace._get_item_attribute("ws1", "Eventhouse", "guid1", "name1", "queryserviceuri")

        # Different workspace IDs
        lakehouse_ws2_result = workspace._get_item_attribute("ws2", "Lakehouse", "guid1", "name1", "sqlendpoint")

        # Different item GUIDs
        lakehouse_guid2_result = workspace._get_item_attribute("ws1", "Lakehouse", "guid2", "name1", "sqlendpoint")

        # Different item names
        lakehouse_name2_result = workspace._get_item_attribute("ws1", "Lakehouse", "guid1", "name2", "sqlendpoint")

        # Different attributes
        lakehouse_sqlendpointid_result = workspace._get_item_attribute(
            "ws1", "Lakehouse", "guid1", "name1", "sqlendpointid"
        )

        # Verify all results are different and correct
        assert lakehouse_result == "lakehouse-connection-string"
        assert warehouse_result == "warehouse-connection-string"
        assert eventhouse_result == "eventhouse-query-uri"
        assert lakehouse_ws2_result == "lakehouse-connection-string"  # Same API response
        assert lakehouse_guid2_result == "lakehouse-connection-string"  # Same API response
        assert lakehouse_name2_result == "lakehouse-connection-string"  # Same API response

        # Mock the API to return different values for sqlendpointid
        def mock_invoke_side_effect_extended(*args, **kwargs):
            url = kwargs.get("url", args[1] if len(args) > 1 else "")
            if "lakehouses" in url:
                if "guid1" in url:
                    return {
                        "body": {
                            "properties": {
                                "sqlEndpointProperties": {
                                    "id": "endpoint-id-123",
                                    "connectionString": "lakehouse-connection-string",
                                }
                            }
                        }
                    }
                # guid2
                return {
                    "body": {
                        "properties": {
                            "sqlEndpointProperties": {
                                "id": "endpoint-id-456",
                                "connectionString": "lakehouse-connection-string-2",
                            }
                        }
                    }
                }
            return {"body": {}}

        mock_endpoint.invoke.side_effect = mock_invoke_side_effect_extended

        # Fetch sqlendpointid for guid1
        lakehouse_sqlendpointid_result = workspace._get_item_attribute(
            "ws1", "Lakehouse", "guid1", "name1", "sqlendpointid"
        )
        assert lakehouse_sqlendpointid_result == "endpoint-id-123"

        # Verify API was called for each unique cache key
        # We expect 7 calls: 3 initial + 1 for ws2 + 1 for guid2 + 1 for name2 + 1 for sqlendpointid
        assert mock_endpoint.invoke.call_count == 7


def test_get_item_attribute_edge_cases(patched_fabric_workspace, valid_workspace_id, temp_workspace_dir):
    """Test edge cases for _get_item_attribute to ensure cache doesn't introduce regressions."""
    mock_endpoint = MagicMock()
    mock_endpoint.invoke.return_value = {"body": {}}

    # Create workspace with mocked endpoint
    with patch("fabric_cicd.fabric_workspace.FabricEndpoint", return_value=mock_endpoint):
        workspace = patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
        )
        workspace.endpoint = mock_endpoint

        # Test empty item_guid - should return empty string without API call
        result = workspace._get_item_attribute("ws1", "Lakehouse", "", "name1", "sqlendpoint")
        assert result == ""
        assert mock_endpoint.invoke.call_count == 0  # No API call made

        # Test None item_guid - should return empty string without API call
        result = workspace._get_item_attribute("ws1", "Lakehouse", None, "name1", "sqlendpoint")
        assert result == ""
        assert mock_endpoint.invoke.call_count == 0  # No API call made

        # Test unsupported item type - should return empty string without API call
        result = workspace._get_item_attribute("ws1", "UnsupportedType", "guid1", "name1", "someattr")
        assert result == ""
        assert mock_endpoint.invoke.call_count == 0  # No API call made


def test_dynamic_find_value_does_not_trigger_attribute_collection(temp_workspace_dir, valid_workspace_id):
    """A cross-workspace variable in find_value does not require current-workspace item attributes."""
    # Create a parameter file with dynamic replacement variable in find_value
    param_file = temp_workspace_dir / "parameter.yml"
    param_file.write_text(
        yaml.safe_dump({
            "find_replace": [
                {
                    "find_value": "$workspace.source_ws.$items.Lakehouse.MyLakehouse.$id",
                    "replace_value": {"PPE": "replacement-id"},
                }
            ]
        }),
        encoding="utf-8",
    )

    # Create a minimal item so workspace init succeeds
    item_dir = temp_workspace_dir / "MyNotebook.Notebook"
    item_dir.mkdir()
    platform = item_dir / ".platform"
    platform.write_text(
        json.dumps({
            "metadata": {"type": "Notebook", "displayName": "MyNotebook", "description": ""},
            "config": {"logicalId": "nb-001"},
        }),
        encoding="utf-8",
    )

    mock_ep = MagicMock()

    items_response = {
        "body": {
            "value": [
                {
                    "type": "Lakehouse",
                    "displayName": "TestLH",
                    "description": "",
                    "id": "lh-guid-001",
                    "folderId": "",
                }
            ],
            "capacityId": "test-cap",
        }
    }
    lakehouse_detail = {
        "body": {"properties": {"sqlEndpointProperties": {"connectionString": "server.db", "id": "sqlep-id"}}}
    }

    def mock_invoke(method, url, **_kwargs):
        if method == "GET" and url.endswith("/items"):
            return items_response
        if method == "GET" and "lakehouses/" in url:
            return lakehouse_detail
        return {"body": {"value": [], "capacityId": "test-cap"}}

    mock_ep.invoke.side_effect = mock_invoke

    with (
        patch("fabric_cicd.fabric_workspace.FabricEndpoint", return_value=mock_ep),
        patch.object(
            FabricWorkspace, "_refresh_deployed_folders", new=lambda self: setattr(self, "deployed_folders", {})
        ),
    ):
        workspace = FabricWorkspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            item_type_in_scope=["Notebook"],
            environment="PPE",
            token_credential=DummyTokenCredential(),
        )

        assert workspace.contains_param_item_vars is False

        workspace._refresh_deployed_items()

        # Cross-workspace find values do not require current-workspace item attributes
        lakehouse_calls = [c for c in mock_ep.invoke.call_args_list if "lakehouses/" in str(c)]
        assert lakehouse_calls == []

        assert workspace.workspace_items["Lakehouse"]["TestLH"]["sqlendpoint"] == ""
        assert workspace.workspace_items["Lakehouse"]["TestLH"]["sqlendpointid"] == ""


def test_items_resolution_uses_complete_inventory_during_refresh(temp_workspace_dir, valid_workspace_id, mock_endpoint):
    """Verify item references use the previous complete snapshot until the refresh finishes."""
    items = [
        {"type": "Lakehouse", "displayName": "TestLH", "description": "", "id": "lakehouse-id"},
        {"type": "Notebook", "displayName": "TestNB", "description": "", "id": "notebook-id"},
    ]
    mock_endpoint.invoke.return_value = {"body": {"value": items}}
    mock_endpoint.invoke.side_effect = None

    with patch("fabric_cicd.fabric_workspace.FabricEndpoint", return_value=mock_endpoint):
        workspace = FabricWorkspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            token_credential=DummyTokenCredential(),
        )
    workspace._refresh_deployed_items()
    original_inventory = workspace._get_item_inventory()
    workspace.contains_param_item_vars = True
    items.append({"type": "Notebook", "displayName": "NewNB", "description": "", "id": "new-notebook-id"})
    collecting_attributes = Event()
    finish_refresh = Event()

    def get_item_attribute(*_args, **_kwargs):
        """Pause metadata collection so the test can read the previous snapshot."""
        collecting_attributes.set()
        assert finish_refresh.wait(timeout=10)
        return "endpoint"

    with (
        patch.object(workspace, "_get_item_attribute", side_effect=get_item_attribute),
        ThreadPoolExecutor(max_workers=2) as executor,
    ):
        refresh = executor.submit(workspace._refresh_deployed_items)
        try:
            assert collecting_attributes.wait(timeout=5)
            assert workspace.deployed_items["Notebook"]["TestNB"].guid == "notebook-id"
            resolve = executor.submit(extract_replace_value, workspace, "$items.Notebook.TestNB.$id")
            assert resolve.result(timeout=5) == "notebook-id"
            assert workspace._get_item_inventory() is original_inventory
        finally:
            finish_refresh.set()
        refresh.result(timeout=5)

    deployed_items, workspace_items = workspace._get_item_inventory()
    assert deployed_items["Notebook"]["NewNB"].guid == workspace_items["Notebook"]["NewNB"]["id"] == "new-notebook-id"
    assert extract_replace_value(workspace, "$items.Notebook.NewNB.$id") == "new-notebook-id"


def test_failed_inventory_refresh_preserves_snapshot_and_refresh_lock(
    temp_workspace_dir,
    valid_workspace_id,
    mock_endpoint,
):
    """Verify a failed refresh leaves the snapshot intact and releases the refresh lock."""
    with patch("fabric_cicd.fabric_workspace.FabricEndpoint", return_value=mock_endpoint):
        workspace = FabricWorkspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            token_credential=DummyTokenCredential(),
        )

    workspace.deployed_items = {"Notebook": {"A": Item("Notebook", "A", "", "a-guid")}}
    workspace.workspace_items = {"Notebook": {"A": {"id": "a-guid"}}}
    original_inventory = workspace._get_item_inventory()

    with (
        patch.object(workspace, "_build_item_inventory", side_effect=RuntimeError("refresh failed")),
        pytest.raises(RuntimeError, match="refresh failed"),
    ):
        workspace._refresh_deployed_items()

    assert workspace._get_item_inventory() is original_inventory

    replacement = (
        {"Notebook": {"B": Item("Notebook", "B", "", "b-guid")}},
        {"Notebook": {"B": {"id": "b-guid"}}},
    )
    with patch.object(workspace, "_build_item_inventory", return_value=replacement):
        workspace._refresh_deployed_items()

    assert workspace._get_item_inventory() == replacement


def test_concurrent_refreshes_are_serialized(
    temp_workspace_dir,
    valid_workspace_id,
    mock_endpoint,
):
    """Verify a second refresh cannot start building while the first holds the refresh lock."""
    with patch("fabric_cicd.fabric_workspace.FabricEndpoint", return_value=mock_endpoint):
        workspace = FabricWorkspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            token_credential=DummyTokenCredential(),
        )

    first_build_started = Event()
    finish_first_build = Event()
    second_build_started = Event()
    refresh_lock = _SignalingLock()
    build_count = 0

    def build_inventory():
        """Hold the first build open and record when the second build starts."""
        nonlocal build_count
        build_count += 1
        if build_count == 1:
            first_build_started.set()
            assert finish_first_build.wait(timeout=10)
        else:
            second_build_started.set()
        return ({}, {})

    with (
        patch.object(workspace, "_build_item_inventory", side_effect=build_inventory),
        patch.object(workspace, "_item_inventory_refresh_lock", refresh_lock),
        ThreadPoolExecutor(max_workers=2) as executor,
    ):
        first = executor.submit(workspace._refresh_deployed_items)
        try:
            assert first_build_started.wait(timeout=5)
            second = executor.submit(workspace._refresh_deployed_items)
            assert refresh_lock.waiting.wait(timeout=5), "Second refresh did not contend for the refresh lock"
            assert not second_build_started.is_set()
        finally:
            finish_first_build.set()

        first.result(timeout=5)
        second.result(timeout=5)

    assert build_count == 2
    assert second_build_started.is_set()


class _SignalingLock:
    """Lock that signals when a caller has to wait for it."""

    def __init__(self):
        """Initialize the lock and its contention event."""
        self._lock = Lock()
        self.waiting = Event()

    def __enter__(self):
        """Acquire the lock, signaling if another caller already holds it."""
        if not self._lock.acquire(blocking=False):
            self.waiting.set()
            self._lock.acquire()
        return self

    def __exit__(self, *_args):
        """Release the lock when leaving the context."""
        self._lock.release()


def test_concurrent_attribute_misses_share_one_refresh(temp_workspace_dir, valid_workspace_id, mock_endpoint):
    """Verify concurrent misses reuse the first refresh when it supplies the missing value."""
    with patch("fabric_cicd.fabric_workspace.FabricEndpoint", return_value=mock_endpoint):
        workspace = FabricWorkspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            token_credential=DummyTokenCredential(),
        )
    workspace._item_inventory_refresh_lock = _SignalingLock()
    refreshed_inventory = (
        {"Lakehouse": {"NewLH": Item("Lakehouse", "NewLH", "", "lakehouse-id")}},
        {"Lakehouse": {"NewLH": {"id": "lakehouse-id"}}},
    )
    build_started = Event()
    finish_build = Event()

    def build_inventory():
        """Pause the build so the second lookup can contend for the refresh lock."""
        build_started.set()
        assert finish_build.wait(timeout=10)
        return refreshed_inventory

    variable = "$items.Lakehouse.NewLH.$id"
    with (
        patch.object(workspace, "_build_item_inventory", side_effect=build_inventory) as build,
        ThreadPoolExecutor(max_workers=2) as executor,
    ):
        first = executor.submit(extract_replace_value, workspace, variable)
        try:
            assert build_started.wait(timeout=5)
            second = executor.submit(extract_replace_value, workspace, variable)
            assert workspace._item_inventory_refresh_lock.waiting.wait(timeout=5)
        finally:
            finish_build.set()

        assert first.result(timeout=5) == "lakehouse-id"
        assert second.result(timeout=5) == "lakehouse-id"

    build.assert_called_once()
    assert workspace._get_item_inventory() is refreshed_inventory


def test_attribute_miss_rebuilds_when_value_is_still_absent(temp_workspace_dir, valid_workspace_id, mock_endpoint):
    """Verify an empty attribute triggers a rebuild before the lookup reports it missing."""
    with patch("fabric_cicd.fabric_workspace.FabricEndpoint", return_value=mock_endpoint):
        workspace = FabricWorkspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            token_credential=DummyTokenCredential(),
        )
    workspace.workspace_items = {"Lakehouse": {"PendingLH": {"id": "lakehouse-id", "sqlendpoint": ""}}}

    with (
        patch.object(workspace, "_build_item_inventory", return_value=({}, workspace.workspace_items)) as build,
        pytest.raises(
            ParsingError,
            match=re.escape("Value does not exist for attribute 'sqlendpoint' in the Lakehouse item 'PendingLH'"),
        ),
    ):
        extract_replace_value(workspace, "$items.Lakehouse.PendingLH.$sqlendpoint")

    build.assert_called_once()


def test_refresh_deployed_items_tolerates_missing_sqlendpoint(temp_workspace_dir, valid_workspace_id, caplog):
    """A newly provisioned lakehouse (e.g. Dataflow Gen2 staging lakehouse)
    with an unpopulated SQL endpoint must not fail the deployed-items refresh."""

    param_file = temp_workspace_dir / "parameter.yml"
    param_file.write_text(
        yaml.safe_dump({
            "find_replace": [
                {
                    "find_value": "old-endpoint",
                    "replace_value": {"PPE": "$items.Lakehouse.MyLakehouse.$sqlendpoint"},
                }
            ]
        }),
        encoding="utf-8",
    )

    item_dir = temp_workspace_dir / "MyNotebook.Notebook"
    item_dir.mkdir()
    platform = item_dir / ".platform"
    platform.write_text(
        json.dumps({
            "metadata": {"type": "Notebook", "displayName": "MyNotebook", "description": ""},
            "config": {"logicalId": "nb-001"},
        }),
        encoding="utf-8",
    )

    mock_ep = MagicMock()

    items_response = {
        "body": {
            "value": [
                {
                    "type": "Lakehouse",
                    "displayName": "StagingLakehouseForDataflows_20260318145744",
                    "description": "",
                    "id": "staging-lh-guid",
                    "folderId": "",
                }
            ],
            "capacityId": "test-cap",
        }
    }
    # SQL endpoint never becomes available (simulates eventual consistency window)
    lakehouse_detail = {"body": {"properties": {"sqlEndpointProperties": {"connectionString": "", "id": ""}}}}

    def mock_invoke(method, url, **_kwargs):
        if method == "GET" and url.endswith("/items"):
            return items_response
        if method == "GET" and "lakehouses/" in url:
            return lakehouse_detail
        return {"body": {"value": [], "capacityId": "test-cap"}}

    mock_ep.invoke.side_effect = mock_invoke

    with (
        patch("fabric_cicd.fabric_workspace.FabricEndpoint", return_value=mock_ep),
        patch.object(
            FabricWorkspace, "_refresh_deployed_folders", new=lambda self: setattr(self, "deployed_folders", {})
        ),
    ):
        workspace = FabricWorkspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            item_type_in_scope=["Notebook"],
            environment="PPE",
            token_credential=DummyTokenCredential(),
        )

        assert workspace.contains_param_item_vars is True

        # Should not raise even though the staging lakehouse SQL endpoint is unresolved
        with caplog.at_level("WARNING"):
            workspace._refresh_deployed_items()

        staging = workspace.workspace_items["Lakehouse"]["StagingLakehouseForDataflows_20260318145744"]
        assert staging["sqlendpoint"] == ""
        assert staging["sqlendpointid"] == ""
        assert "Attribute value not found" in caplog.text


def test_static_params_skip_attribute_collection(temp_workspace_dir, valid_workspace_id):
    """When only static parameters are present, _refresh_deployed_items skips extra attribute calls."""
    # Create a parameter file with only static values
    param_file = temp_workspace_dir / "parameter.yml"
    param_file.write_text(
        """
find_replace:
  - find_value: "old-connection"
    replace_value:
      PPE: "new-connection"
""",
        encoding="utf-8",
    )

    item_dir = temp_workspace_dir / "MyNotebook.Notebook"
    item_dir.mkdir()
    platform = item_dir / ".platform"
    platform.write_text(
        json.dumps({
            "metadata": {"type": "Notebook", "displayName": "MyNotebook", "description": ""},
            "config": {"logicalId": "nb-001"},
        }),
        encoding="utf-8",
    )

    mock_ep = MagicMock()

    items_response = {
        "body": {
            "value": [
                {
                    "type": "Lakehouse",
                    "displayName": "TestLH",
                    "description": "",
                    "id": "lh-guid-001",
                    "folderId": "",
                }
            ],
            "capacityId": "test-cap",
        }
    }

    def mock_invoke(method, url, **_kwargs):
        if method == "GET" and url.endswith("/items"):
            return items_response
        return {"body": {"value": [], "capacityId": "test-cap"}}

    mock_ep.invoke.side_effect = mock_invoke

    with (
        patch("fabric_cicd.fabric_workspace.FabricEndpoint", return_value=mock_ep),
        patch.object(
            FabricWorkspace, "_refresh_deployed_folders", new=lambda self: setattr(self, "deployed_folders", {})
        ),
    ):
        workspace = FabricWorkspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            item_type_in_scope=["Notebook"],
            environment="PPE",
            token_credential=DummyTokenCredential(),
        )

        assert workspace.contains_param_item_vars is False

        # Now call _refresh_deployed_items
        workspace._refresh_deployed_items()

        # Verify NO lakehouse detail API calls were made
        lakehouse_calls = [c for c in mock_ep.invoke.call_args_list if "lakehouses/" in str(c)]
        assert len(lakehouse_calls) == 0

        # workspace_items should have empty attribute values
        assert workspace.workspace_items["Lakehouse"]["TestLH"]["sqlendpoint"] == ""
        assert workspace.workspace_items["Lakehouse"]["TestLH"]["sqlendpointid"] == ""


def test_get_item_attribute_unsupported_and_empty(patched_fabric_workspace, valid_workspace_id, temp_workspace_dir):
    """Test edge cases: unsupported attribute and empty attribute value."""
    mock_endpoint = MagicMock()
    mock_endpoint.invoke.return_value = {"body": {}}

    with patch("fabric_cicd.fabric_workspace.FabricEndpoint", return_value=mock_endpoint):
        workspace = patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
        )
        workspace.endpoint = mock_endpoint

        # Test unsupported attribute for supported item type - should return empty string without API call
        result = workspace._get_item_attribute("ws1", "Lakehouse", "guid1", "name1", "unsupportedattr")
        assert result == ""
        assert mock_endpoint.invoke.call_count == 0  # No API call made

        # Test valid call that results in empty attribute value - should raise InputError
        mock_endpoint.invoke.return_value = {
            "body": {
                "properties": {
                    "sqlEndpointProperties": {
                        "connectionString": ""  # Empty value
                    }
                }
            }
        }

        from fabric_cicd._common._exceptions import InputError

        with pytest.raises(InputError) as exc_info:
            workspace._get_item_attribute("ws1", "Lakehouse", "guid1", "name1", "sqlendpoint")

        assert "Attribute value not found" in str(exc_info.value)
        assert "Lakehouse" in str(exc_info.value)
        assert "name1" in str(exc_info.value)

        # Verify the error case was not cached
        with pytest.raises(InputError):
            workspace._get_item_attribute("ws1", "Lakehouse", "guid1", "name1", "sqlendpoint")
        # Should still be only 1 API call per lookup (cached error not stored)
        assert mock_endpoint.invoke.call_count == 2


def test_get_item_attribute_not_required_returns_empty(
    patched_fabric_workspace, valid_workspace_id, temp_workspace_dir, caplog
):
    """When required=False, an unresolved attribute returns '' with a warning instead of raising."""
    mock_endpoint = MagicMock()
    mock_endpoint.invoke.return_value = {"body": {"properties": {"sqlEndpointProperties": {"connectionString": ""}}}}

    with patch("fabric_cicd.fabric_workspace.FabricEndpoint", return_value=mock_endpoint):
        workspace = patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
        )
        workspace.endpoint = mock_endpoint

        with caplog.at_level("WARNING"):
            result = workspace._get_item_attribute(
                "ws1", "Lakehouse", "StagingLakehouseForDataflows_1", "name1", "sqlendpoint", required=False
            )

        assert result == ""
        assert mock_endpoint.invoke.call_count == 1
        assert "Attribute value not found" in caplog.text


def test_multiple_items_with_default_guid_logical_id(temp_workspace_dir, patched_fabric_workspace, valid_workspace_id):
    """Test that multiple items with DEFAULT_GUID as logical ID don't raise a duplicate error."""
    # Create multiple items all using the default GUID (export API scenario)
    default_guid = constants.DEFAULT_GUID

    for i, item_dir_name in enumerate(["Notebook1.Notebook", "Notebook2.Notebook", "Pipeline1.DataPipeline"]):
        item_dir = temp_workspace_dir / item_dir_name
        item_dir.mkdir(parents=True, exist_ok=True)

        item_type = "Notebook" if "Notebook" in item_dir_name else "DataPipeline"
        metadata_content = {
            "metadata": {
                "type": item_type,
                "displayName": f"Item {i}",
                "description": "",
            },
            "config": {"logicalId": default_guid},
        }

        with (item_dir / ".platform").open("w", encoding="utf-8") as f:
            json.dump(metadata_content, f, ensure_ascii=False)

        with (item_dir / "dummy.txt").open("w", encoding="utf-8") as f:
            f.write("Dummy file content")

    # Should NOT raise any error
    workspace = patched_fabric_workspace(
        workspace_id=valid_workspace_id,
        repository_directory=str(temp_workspace_dir),
        item_type_in_scope=["Notebook", "DataPipeline"],
    )

    # Verify all items were loaded
    assert "Notebook" in workspace.repository_items
    assert len(workspace.repository_items["Notebook"]) == 2
    assert "DataPipeline" in workspace.repository_items
    assert len(workspace.repository_items["DataPipeline"]) == 1


def test_duplicate_non_default_logical_id_raises_error(
    temp_workspace_dir, patched_fabric_workspace, valid_workspace_id
):
    """Test that duplicate non-default logical IDs still raise an error."""
    from fabric_cicd._common._exceptions import FailedPublishedItemStatusError

    duplicate_logical_id = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"

    for i, item_dir_name in enumerate(["Notebook1.Notebook", "Notebook2.Notebook"]):
        item_dir = temp_workspace_dir / item_dir_name
        item_dir.mkdir(parents=True, exist_ok=True)

        metadata_content = {
            "metadata": {
                "type": "Notebook",
                "displayName": f"Duplicate Item {i}",
                "description": "",
            },
            "config": {"logicalId": duplicate_logical_id},
        }

        with (item_dir / ".platform").open("w", encoding="utf-8") as f:
            json.dump(metadata_content, f, ensure_ascii=False)

        with (item_dir / "dummy.txt").open("w", encoding="utf-8") as f:
            f.write("Dummy file content")

    with pytest.raises(FailedPublishedItemStatusError) as exc_info:
        patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            item_type_in_scope=["Notebook"],
        )

    assert "Duplicate logicalId" in str(exc_info.value)
    assert duplicate_logical_id in str(exc_info.value)


def test_replace_logical_ids_skips_default_guid(temp_workspace_dir, patched_fabric_workspace, valid_workspace_id):
    """Test that _replace_logical_ids skips items with DEFAULT_GUID as their logical ID."""
    from fabric_cicd._common._item import Item

    with patch.object(FabricWorkspace, "_refresh_repository_items"):
        workspace = patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            item_type_in_scope=["Notebook"],
        )

    # Set up repository items with DEFAULT_GUID logical IDs
    workspace.repository_items = {
        "Notebook": {
            "Notebook1": Item(
                type="Notebook",
                name="Notebook1",
                description="",
                guid="actual-guid-1111",
                logical_id=constants.DEFAULT_GUID,
            ),
            "Notebook2": Item(
                type="Notebook",
                name="Notebook2",
                description="",
                guid="actual-guid-2222",
                logical_id=constants.DEFAULT_GUID,
            ),
        }
    }

    # File content containing the default GUID (e.g., as a workspace ID placeholder)
    raw_file = f'{{"workspaceId": "{constants.DEFAULT_GUID}"}}'

    result = workspace._replace_logical_ids(raw_file)

    # DEFAULT_GUID should NOT have been replaced by any item GUID
    assert constants.DEFAULT_GUID in result
    assert "actual-guid-1111" not in result
    assert "actual-guid-2222" not in result


def test_replace_logical_ids_replaces_non_default_guid(
    temp_workspace_dir, patched_fabric_workspace, valid_workspace_id
):
    """Test that _replace_logical_ids still replaces non-default logical IDs correctly."""
    from fabric_cicd._common._item import Item

    with patch.object(FabricWorkspace, "_refresh_repository_items"):
        workspace = patched_fabric_workspace(
            workspace_id=valid_workspace_id,
            repository_directory=str(temp_workspace_dir),
            item_type_in_scope=["Notebook"],
        )

    logical_id = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
    item_guid = "11111111-2222-3333-4444-555555555555"

    workspace.repository_items = {
        "Notebook": {
            "MyNotebook": Item(
                type="Notebook",
                name="MyNotebook",
                description="",
                guid=item_guid,
                logical_id=logical_id,
            ),
        }
    }

    raw_file = f'{{"notebookId": "{logical_id}"}}'
    result = workspace._replace_logical_ids(raw_file)

    assert logical_id not in result
    assert item_guid in result


def test_mix_of_default_and_non_default_logical_ids(temp_workspace_dir, patched_fabric_workspace, valid_workspace_id):
    """Test repository with a mix of DEFAULT_GUID and unique logical IDs."""
    unique_logical_id = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"

    # Item 1: export API item with default GUID
    item_dir_1 = temp_workspace_dir / "ExportedNotebook.Notebook"
    item_dir_1.mkdir(parents=True, exist_ok=True)
    metadata_1 = {
        "metadata": {"type": "Notebook", "displayName": "Exported Notebook", "description": ""},
        "config": {"logicalId": constants.DEFAULT_GUID},
    }
    with (item_dir_1 / ".platform").open("w", encoding="utf-8") as f:
        json.dump(metadata_1, f)
    with (item_dir_1 / "dummy.txt").open("w", encoding="utf-8") as f:
        f.write("content")

    # Item 2: git integration item with unique logical ID
    item_dir_2 = temp_workspace_dir / "GitNotebook.Notebook"
    item_dir_2.mkdir(parents=True, exist_ok=True)
    metadata_2 = {
        "metadata": {"type": "Notebook", "displayName": "Git Notebook", "description": ""},
        "config": {"logicalId": unique_logical_id},
    }
    with (item_dir_2 / ".platform").open("w", encoding="utf-8") as f:
        json.dump(metadata_2, f)
    with (item_dir_2 / "dummy.txt").open("w", encoding="utf-8") as f:
        f.write("content")

    # Item 3: another export API item with default GUID
    item_dir_3 = temp_workspace_dir / "ExportedPipeline.DataPipeline"
    item_dir_3.mkdir(parents=True, exist_ok=True)
    metadata_3 = {
        "metadata": {"type": "DataPipeline", "displayName": "Exported Pipeline", "description": ""},
        "config": {"logicalId": constants.DEFAULT_GUID},
    }
    with (item_dir_3 / ".platform").open("w", encoding="utf-8") as f:
        json.dump(metadata_3, f)
    with (item_dir_3 / "dummy.txt").open("w", encoding="utf-8") as f:
        f.write("content")

    # Should NOT raise any error
    workspace = patched_fabric_workspace(
        workspace_id=valid_workspace_id,
        repository_directory=str(temp_workspace_dir),
        item_type_in_scope=["Notebook", "DataPipeline"],
    )

    assert len(workspace.repository_items["Notebook"]) == 2
    assert len(workspace.repository_items["DataPipeline"]) == 1
    assert workspace.repository_items["Notebook"]["Exported Notebook"].logical_id == constants.DEFAULT_GUID
    assert workspace.repository_items["Notebook"]["Git Notebook"].logical_id == unique_logical_id
    assert workspace.repository_items["DataPipeline"]["Exported Pipeline"].logical_id == constants.DEFAULT_GUID


def test_publish_variable_library_only_calls_replace_parameters(
    temp_workspace_dir, patched_fabric_workspace, valid_workspace_id
):
    """Test that Variable Library items only have _replace_parameters called, not logical ID or workspace ID replacement."""
    workspace = patched_fabric_workspace(valid_workspace_id, str(temp_workspace_dir))

    mock_file = MagicMock()
    mock_file.relative_path = "valueSets/Default.json"
    mock_file.type = "text"
    mock_file.file_path = Path("valueSets/Default.json")
    mock_file.contents = '{"key": "value", "workspace": "00000000-0000-0000-0000-000000000000"}'
    mock_file.base64_payload = {"path": "valueSets/Default.json", "payloadType": "InlineBase64"}

    mock_item = MagicMock()
    mock_item.guid = None
    mock_item.folder_id = ""
    mock_item.folder_path = ""
    mock_item.description = ""
    mock_item.logical_id = "test-logical-id"
    mock_item.item_files = [mock_file]
    mock_item.skip_publish = False
    mock_item.type = "VariableLibrary"
    mock_item.name = "TestVars"

    workspace.repository_items = {"VariableLibrary": {"TestVars": mock_item}}
    workspace.deployed_items = {}

    with (
        patch.object(workspace, "_replace_logical_ids", wraps=workspace._replace_logical_ids) as mock_logical,
        patch.object(workspace, "_replace_parameters", side_effect=lambda file, _: file.contents) as mock_params,
        patch.object(workspace, "_replace_workspace_ids", wraps=workspace._replace_workspace_ids) as mock_ws,
    ):
        workspace._publish_item(item_name="TestVars", item_type="VariableLibrary")

        # _replace_parameters should be called
        mock_params.assert_called_once()
        # _replace_logical_ids and _replace_workspace_ids should NOT be called
        mock_logical.assert_not_called()
        mock_ws.assert_not_called()


@pytest.mark.parametrize(
    ("item_type", "item_name", "relative_path"),
    [
        ("Notebook", "TestNotebook", "notebook-content.py"),
        ("DataPipeline", "TestPipeline", "pipeline-content.json"),
    ],
)
def test_publish_non_variable_library_calls_all_replacements(
    temp_workspace_dir,
    patched_fabric_workspace,
    valid_workspace_id,
    item_type,
    item_name,
    relative_path,
):
    """Test that standard item types go through the full replacement pipeline."""
    workspace = patched_fabric_workspace(valid_workspace_id, str(temp_workspace_dir))

    mock_file = MagicMock()
    mock_file.relative_path = relative_path
    mock_file.type = "text"
    mock_file.file_path = Path(relative_path)
    mock_file.contents = f'{{"workspaceId": "{constants.DEFAULT_GUID}"}}'
    mock_file.base64_payload = {"path": relative_path, "payloadType": "InlineBase64"}

    mock_item = MagicMock()
    mock_item.guid = None
    mock_item.folder_id = ""
    mock_item.folder_path = ""
    mock_item.description = ""
    mock_item.logical_id = "test-logical-id"
    mock_item.item_files = [mock_file]
    mock_item.skip_publish = False
    mock_item.type = item_type
    mock_item.name = item_name

    workspace.repository_items = {item_type: {item_name: mock_item}}
    workspace.deployed_items = {}

    with (
        patch.object(workspace, "_replace_logical_ids", side_effect=lambda x: x) as mock_logical,
        patch.object(workspace, "_replace_parameters", side_effect=lambda file, _: file.contents) as mock_params,
        patch.object(workspace, "_replace_workspace_ids", side_effect=lambda contents, _item_obj: contents) as mock_ws,
    ):
        workspace._publish_item(item_name=item_name, item_type=item_type)

        # All three replacement methods should be called
        mock_logical.assert_called_once()
        mock_params.assert_called_once()
        mock_ws.assert_called_once_with(mock_file.contents, mock_item)


@pytest.mark.parametrize("plan_guid", ["", "deployed-plan-id"])
@pytest.mark.parametrize("references_deployed", [False, True])
def test_publish_deployment_plan_preserves_logical_references(
    temp_workspace_dir, patched_fabric_workspace, valid_workspace_id, plan_guid, references_deployed
):
    workspace = patched_fabric_workspace(valid_workspace_id, str(temp_workspace_dir))
    notebook_id = "99b570c5-0c79-9dc4-4c9b-fa16c621384c"
    pipeline_id = "70a8992d-af56-801f-4046-ad0813bac453"
    plan_content = {
        "version": "1.0.0",
        "groups": [
            {
                "name": "Original group",
                "logicalId": notebook_id,
                "postActions": [{"name": "Run pipeline", "job": {"type": "Execute", "logicalId": pipeline_id}}],
            }
        ],
    }
    plan_dir = temp_workspace_dir / "Plan.DeploymentPlan"
    plan_dir.mkdir()
    (plan_dir / "plan.yml").write_text(yaml.safe_dump(plan_content), encoding="utf-8")
    plan = Item(
        constants.ItemType.DEPLOYMENT_PLAN.value, "Plan", "", plan_guid, logical_id="plan-logical-id", path=plan_dir
    )
    plan.collect_item_files()
    workspace.repository_items = {
        constants.ItemType.DEPLOYMENT_PLAN.value: {plan.name: plan},
        constants.ItemType.NOTEBOOK.value: {
            "Notebook": Item(
                constants.ItemType.NOTEBOOK.value,
                "Notebook",
                "",
                "deployed-notebook-id" if references_deployed else "",
                logical_id=notebook_id,
            )
        },
        constants.ItemType.DATA_PIPELINE.value: {
            "Pipeline": Item(
                constants.ItemType.DATA_PIPELINE.value,
                "Pipeline",
                "",
                "deployed-pipeline-id" if references_deployed else "",
                logical_id=pipeline_id,
            )
        },
    }
    workspace.environment = "TEST"
    workspace.environment_parameter = {
        "find_replace": [{"find_value": "Original group", "replace_value": {"TEST": "Renamed group"}}]
    }

    workspace._publish_item(item_name=plan.name, item_type=plan.type)

    request = workspace.endpoint.invoke.call_args.kwargs
    expected_url = (
        f"{workspace.base_api_url}/items/{plan_guid}/updateDefinition?updateMetadata=True"
        if plan_guid
        else f"{workspace.base_api_url}/items"
    )
    assert request["method"] == "POST"
    assert request["url"] == expected_url
    part = next(part for part in request["body"]["definition"]["parts"] if part["path"] == "plan.yml")
    published_plan = yaml.safe_load(base64.b64decode(part["payload"]))
    plan_content["groups"][0]["name"] = "Renamed group"
    assert published_plan == plan_content


def test_publish_reflex_enables_reflex_workspace_id_replacement(
    temp_workspace_dir, patched_fabric_workspace, valid_workspace_id
):
    """Test that Reflex definitions enable the Reflex-specific workspace ID replacement."""
    workspace = patched_fabric_workspace(valid_workspace_id, str(temp_workspace_dir))

    mock_file = MagicMock()
    mock_file.relative_path = "ReflexEntities.json"
    mock_file.type = "text"
    mock_file.file_path = Path("ReflexEntities.json")
    mock_file.contents = "activator definition"
    mock_file.base64_payload = {"path": "ReflexEntities.json", "payloadType": "InlineBase64"}

    mock_item = MagicMock()
    mock_item.guid = None
    mock_item.folder_id = ""
    mock_item.description = ""
    mock_item.logical_id = "test-logical-id"
    mock_item.item_files = [mock_file]
    mock_item.skip_publish = False

    workspace.repository_items = {"Reflex": {"TestActivator": mock_item}}
    workspace.deployed_items = {}

    with (
        patch.object(workspace, "_replace_logical_ids", side_effect=lambda contents: contents),
        patch.object(workspace, "_replace_parameters", side_effect=lambda file, _: file.contents),
        patch.object(workspace, "_replace_workspace_ids", side_effect=lambda contents, _item_obj: contents) as mock_ws,
    ):
        workspace._publish_item(item_name="TestActivator", item_type="Reflex")

        mock_ws.assert_called_once_with("activator definition", mock_item)


def test_api_root_url_snapshot_is_not_retargeted_by_second_configure_call(
    temp_workspace_dir, patched_fabric_workspace, monkeypatch
):
    """Test that a constructed FabricWorkspace retains its snapshotted URL
    even if configure_fabric_fqdn is called again for a different workspace."""
    workspace_id_a = "f953f3da-c5f0-4e36-a644-c85933e35e2f"
    workspace_id_b = "a1b2c3d4-e5f6-7890-abcd-ef1234567890"

    # Reset globals to defaults before test
    monkeypatch.setattr(constants, "DEFAULT_API_ROOT_URL", "https://api.powerbi.com")
    monkeypatch.setattr(constants, "FABRIC_API_ROOT_URL", "https://api.fabric.microsoft.com")

    # Configure for workspace a and construct it
    configure_fabric_fqdn(workspace_id_a)
    expected_fqdn_a = constants.DEFAULT_API_ROOT_URL  # snapshot what was set

    with patch.object(FabricWorkspace, "_refresh_repository_items"):
        workspace_a = patched_fabric_workspace(
            workspace_id=workspace_id_a,
            repository_directory=str(temp_workspace_dir),
        )

    # Now configure for workspace b
    configure_fabric_fqdn(workspace_id_b)

    # workspace_a should still use fqdn_a, not fqdn_b
    assert workspace_a._api_root_url == expected_fqdn_a
    assert workspace_a.base_api_url.startswith(expected_fqdn_a)
