# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Tests for bulk publish feature: flag validation, fallback logic, item preparation, and end-to-end bulk flow."""

import base64
import io
import json
import re
import tempfile
import zipfile
from contextlib import contextmanager, nullcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from fixtures.credentials import DummyTokenCredential

import fabric_cicd.publish as publish
from fabric_cicd import constants
from fabric_cicd._common._exceptions import FailedPublishedItemStatusError, InputError
from fabric_cicd._common._item import Item
from fabric_cicd._items._base_publisher import ItemPublisher
from fabric_cicd._items._bulk_publish_utils import (
    _get_referencing_item_keys,
    build_dynamic_variable_dependency_graph,
    build_logical_id_links,
    compute_publish_batches,
    get_async_attributes_to_wait_for,
    get_bulk_publish_fallback_reasons,
    has_unfiltered_items_variable,
    validate_bulk_item_logical_ids,
    validate_bulk_publish,
)
from fabric_cicd._items._deploymentplans import set_deployment_plan
from fabric_cicd._items._mirroredazuredatabrickscatalog import MirroredAzureDatabricksCatalogPublisher
from fabric_cicd.constants import FeatureFlag, ItemType
from fabric_cicd.fabric_workspace import FabricWorkspace

# =============================================================================
# Shared Fixtures and Helpers
# =============================================================================

VALID_WORKSPACE_ID = "12345678-1234-5678-abcd-1234567890ab"


@pytest.fixture
def mock_endpoint():
    """Mock FabricEndpoint to avoid real API calls."""
    mock = MagicMock()

    def mock_invoke(method, url, **_kwargs):
        if method == "GET" and "workspaces" in url and not url.endswith("/items"):
            return {"body": {"value": [], "capacityId": "test-capacity"}}
        if method == "GET" and url.endswith("/items"):
            return {"body": {"value": []}}
        if method == "POST" and "bulkImportDefinitions" in url:
            return {"body": {"importItemDefinitionsDetails": []}}
        if method == "POST" and url.endswith("/folders"):
            return {"body": {"id": "mock-folder-id"}}
        if method == "POST" and url.endswith("/items"):
            return {"body": {"id": "mock-item-id", "workspaceId": "mock-workspace-id"}}
        return {"body": {"value": [], "capacityId": "test-capacity"}}

    mock.invoke.side_effect = mock_invoke
    return mock


@pytest.fixture
def temp_workspace_dir():
    """Create a temporary directory for test workspaces."""
    with tempfile.TemporaryDirectory() as temp_dir:
        yield Path(temp_dir)


@pytest.fixture
def bulk_publish_flags():
    """Enable bulk publish feature flags and restore after test."""
    original_flags = constants.FEATURE_FLAG.copy()
    constants.FEATURE_FLAG.add(FeatureFlag.ENABLE_EXPERIMENTAL_FEATURES.value)
    constants.FEATURE_FLAG.add(FeatureFlag.ENABLE_BULK_PUBLISH.value)
    constants.FEATURE_FLAG.discard(FeatureFlag.ENABLE_WAREHOUSE_DEFINITION_PUBLISH.value)
    constants.FEATURE_FLAG.discard(FeatureFlag.ENABLE_SQLDATABASE_DEFINITION_PUBLISH.value)
    constants.FEATURE_FLAG.discard(FeatureFlag.ENABLE_LAKEHOUSE_DEFINITION_PUBLISH.value)
    yield
    constants.FEATURE_FLAG.clear()
    constants.FEATURE_FLAG.update(original_flags)


@contextmanager
def extra_flags(*flags):
    """Context manager to temporarily add feature flags and restore on exit."""
    original = constants.FEATURE_FLAG.copy()
    for flag in flags:
        constants.FEATURE_FLAG.add(flag.value if hasattr(flag, "value") else flag)
    try:
        yield
    finally:
        constants.FEATURE_FLAG.clear()
        constants.FEATURE_FLAG.update(original)


def create_test_item_dir(base_path: Path, folder, name: str, item_type: str, logical_id: str) -> Path:
    """Helper to create a test item with .platform file."""
    item_dir = base_path / folder / f"{name}.{item_type}" if folder else base_path / f"{name}.{item_type}"
    item_dir.mkdir(parents=True, exist_ok=True)

    platform_file = item_dir / ".platform"
    metadata = {
        "metadata": {
            "type": item_type,
            "displayName": name,
            "description": f"Test {item_type}",
        },
        "config": {"logicalId": logical_id},
    }
    with platform_file.open("w", encoding="utf-8") as f:
        json.dump(metadata, f)

    with (item_dir / "dummy.txt").open("w", encoding="utf-8") as f:
        f.write("Dummy file content")

    if item_type == "DeploymentPlan":
        (item_dir / "plan.yml").write_text("version: 1.0.0\ngroups: []\n", encoding="utf-8")

    return item_dir


def create_parameter_file(base_path: Path, content: str) -> Path:
    """Helper to create a parameter.yml file."""
    param_file = base_path / "parameter.yml"
    param_file.write_text(content, encoding="utf-8")
    return param_file


def create_warehouse_dir(
    base_path: Path,
    *,
    name="TestWarehouse",
    folder=None,
    has_project=True,
    creation_payload=None,
    logical_id="wh-id-001",
) -> Path:
    """Create a Warehouse definition with explicit project and creation-payload settings."""
    item_dir = create_test_item_dir(base_path, folder, name, "Warehouse", logical_id)
    platform_file = item_dir / ".platform"
    metadata = json.loads(platform_file.read_text(encoding="utf-8"))
    metadata["metadata"]["creationPayload"] = creation_payload
    platform_file.write_text(json.dumps(metadata), encoding="utf-8")
    if has_project:
        (item_dir / "Warehouse.sqlproj").write_text("<Project />", encoding="utf-8")
    return item_dir


@contextmanager
def patched_workspace(mock_endpoint, temp_workspace_dir, item_type_in_scope=None, environment="N/A"):
    """Create a FabricWorkspace with standard mocks applied.

    Yields:
        The configured FabricWorkspace instance.
    """
    if item_type_in_scope is None:
        item_type_in_scope = ["Notebook"]
    with (
        patch("fabric_cicd.fabric_workspace.FabricEndpoint", return_value=mock_endpoint),
        patch.object(FabricWorkspace, "_refresh_deployed_items", new=lambda self: setattr(self, "deployed_items", {})),
        patch.object(
            FabricWorkspace, "_refresh_deployed_folders", new=lambda self: setattr(self, "deployed_folders", {})
        ),
    ):
        workspace = FabricWorkspace(
            workspace_id=VALID_WORKSPACE_ID,
            repository_directory=str(temp_workspace_dir),
            item_type_in_scope=item_type_in_scope,
            environment=environment,
            token_credential=DummyTokenCredential(),
        )
        yield workspace


def capture_bulk_bodies(mock_endpoint):
    """Wrap mock_endpoint to capture bulkImportDefinitions POST bodies. Returns the capture list."""
    bodies = []
    original = mock_endpoint.invoke.side_effect

    def capturing(method, url, **kwargs):
        if method == "POST" and "bulkImportDefinitions" in url:
            bodies.append(kwargs.get("body", {}))
        return original(method, url, **kwargs)

    mock_endpoint.invoke.side_effect = capturing
    return bodies


def set_bulk_response(mock_endpoint, details, *, header=None, status_code=None):
    """Override mock_endpoint to return a specific bulkImportDefinitions response."""
    original = mock_endpoint.invoke.side_effect

    def custom(method, url, **kwargs):
        if method == "POST" and "bulkImportDefinitions" in url:
            resp = {"body": {"importItemDefinitionsDetails": details}}
            if header is not None:
                resp["header"] = header
            if status_code is not None:
                resp["status_code"] = status_code
            return resp
        return original(method, url, **kwargs)

    mock_endpoint.invoke.side_effect = custom


def get_bulk_part_content(bulk_body, path_substring):
    """Decode and return the text content of the first definition part matching path_substring."""
    parts = bulk_body["definitionParts"]
    matching = [p for p in parts if path_substring in p.get("path", "")]
    assert len(matching) == 1, f"Expected 1 part matching '{path_substring}', found {len(matching)}"
    return base64.b64decode(matching[0]["payload"]).decode("utf-8")


def get_bulk_part_names(bulk_body):
    """Return the set of item names found in the definition parts paths."""
    paths = [p["path"] for p in bulk_body["definitionParts"]]
    names = set()
    for p in paths:
        segments = [s for s in p.split("/") if s]
        if len(segments) >= 2:
            names.add(segments[-2].split(".")[0])
    return names


# =============================================================================
# Feature Flag Validation Tests
# =============================================================================


class TestBulkPublishFeatureFlags:
    """Tests for bulk publish feature flag validation."""

    def test_bulk_publish_requires_experimental_flag(self, mock_endpoint, temp_workspace_dir):
        """Bulk publish without enable_experimental_features raises InputError."""
        with extra_flags(FeatureFlag.ENABLE_BULK_PUBLISH):
            create_test_item_dir(temp_workspace_dir, None, "TestNotebook", "Notebook", "nb-id-001")
            with (
                patched_workspace(mock_endpoint, temp_workspace_dir) as workspace,
                pytest.raises(InputError, match="requires 'enable_experimental_features'"),
            ):
                publish.publish_all_items(workspace)

    @pytest.mark.usefixtures("bulk_publish_flags")
    def test_bulk_publish_enabled_with_both_flags(self, mock_endpoint, temp_workspace_dir):
        """Bulk publish is enabled when both feature flags are set with supported item types."""
        create_test_item_dir(temp_workspace_dir, None, "TestNotebook", "Notebook", "nb-id-001")

        with (
            patched_workspace(mock_endpoint, temp_workspace_dir) as workspace,
            patch.object(ItemPublisher, "publish_all_bulk", return_value=[]) as mock_bulk,
        ):
            publish.publish_all_items(workspace)

            assert workspace.bulk_publish_enabled is True
            mock_bulk.assert_called_once_with(workspace)


# =============================================================================
# Fallback Logic Tests
# =============================================================================


@pytest.mark.parametrize(
    "logical_id",
    [
        pytest.param(None, id="empty-repository"),
        pytest.param("valid-warehouse-id", id="valid-ids"),
        pytest.param(constants.DEFAULT_GUID, id="placeholder-in-later-type"),
    ],
)
def test_bulk_logical_id_validation_checks_later_item_types(logical_id):
    """Validation scans every type and reports the item with a placeholder logical ID."""
    workspace = SimpleNamespace(
        repository_items=(
            {
                "Notebook": {"First": Item("Notebook", "First", "", "", logical_id="valid-notebook-id")},
                "Warehouse": {"Second": Item("Warehouse", "Second", "", "", logical_id=logical_id)},
            }
            if logical_id is not None
            else {}
        )
    )
    if logical_id == constants.DEFAULT_GUID:
        with pytest.raises(InputError, match=r"Second\.Warehouse.*default logicalId"):
            validate_bulk_item_logical_ids(workspace)
    else:
        assert validate_bulk_item_logical_ids(workspace) is None


def test_bulk_publish_validation_checks_logical_ids_before_source_pause(mocker):
    """General bulk validation precedes Eventstream-specific validation."""
    workspace = SimpleNamespace()
    validations = mocker.Mock()
    mocker.patch(
        "fabric_cicd._items._bulk_publish_utils.validate_bulk_item_logical_ids",
        side_effect=validations.logical_ids,
    )
    mocker.patch(
        "fabric_cicd._items._bulk_publish_utils.validate_bulk_eventstream_source_pause",
        side_effect=validations.source_pause,
    )

    assert validate_bulk_publish(workspace) is None
    assert validations.mock_calls == [mocker.call.logical_ids(workspace), mocker.call.source_pause(workspace)]


@pytest.mark.parametrize(
    ("unsupported_types", "contains_item_vars", "unfiltered", "expected_reasons"),
    [
        pytest.param([], False, False, [], id="no-restrictions"),
        pytest.param([], True, False, [], id="filtered-variables"),
        pytest.param(
            [],
            True,
            True,
            [
                "parameter file contains $items.* replace_value entries without an item_type, "
                "item_name, or file_path filter; add at least one filter to each to enable bulk publish."
            ],
            id="unfiltered-variables",
        ),
        pytest.param(
            ["Notebook"],
            True,
            True,
            ["unsupported item types: Notebook"],
            id="unsupported-types-take-precedence",
        ),
    ],
)
def test_get_bulk_publish_fallback_reasons(
    monkeypatch, unsupported_types, contains_item_vars, unfiltered, expected_reasons
):
    """The helper returns reasons without setting the mode and skips irrelevant variable checks."""
    monkeypatch.setattr(constants, "BULK_UNSUPPORTED_ITEM_TYPES", unsupported_types)
    workspace = SimpleNamespace(
        item_type_in_scope=["Notebook"],
        contains_param_item_vars=contains_item_vars,
        bulk_publish_enabled=False,
    )
    with patch(
        "fabric_cicd._items._bulk_publish_utils.has_unfiltered_items_variable", return_value=unfiltered
    ) as check_variables:
        assert get_bulk_publish_fallback_reasons(workspace) == expected_reasons

    if contains_item_vars and not unsupported_types:
        check_variables.assert_called_once_with(workspace)
    else:
        check_variables.assert_not_called()
    assert workspace.bulk_publish_enabled is False


@pytest.mark.usefixtures("bulk_publish_flags")
class TestBulkPublishFallback:
    """Tests for conditions that cause fallback to standard publishing."""

    @pytest.mark.parametrize("definition_enabled", [False, True])
    @pytest.mark.parametrize("has_sql_project", [False, True])
    @pytest.mark.parametrize("deployed", [False, True])
    def test_sqldatabase_bulk_requires_enabled_sql_project(
        self, mock_endpoint, temp_workspace_dir, definition_enabled, has_sql_project, deployed
    ):
        """Only opted-in SQL projects use bulk; shell-only items use standard publishing."""
        if definition_enabled:
            constants.FEATURE_FLAG.add(FeatureFlag.ENABLE_SQLDATABASE_DEFINITION_PUBLISH.value)
        item_dir = create_test_item_dir(
            temp_workspace_dir, "Databases", "TestSQLDatabase", "SQLDatabase", VALID_WORKSPACE_ID
        )
        if has_sql_project:
            (item_dir / "sqldb.sqlproj").write_text("<Project />", encoding="utf-8")
        bodies = capture_bulk_bodies(mock_endpoint)
        with patched_workspace(mock_endpoint, temp_workspace_dir, item_type_in_scope=["SQLDatabase"]) as workspace:
            workspace._refresh_repository_items()
            item = workspace.repository_items["SQLDatabase"]["TestSQLDatabase"]
            if deployed:
                item.guid = "existing-database-id"
            with patch.object(workspace, "_refresh_repository_items"):
                publish.publish_all_items(workspace)

            expected_bulk = definition_enabled and has_sql_project
            assert workspace.bulk_publish_enabled is expected_bulk
            if expected_bulk:
                assert len(bodies) == 1
                assert get_bulk_part_names(bodies[0]) == {"TestSQLDatabase"}
                assert any(part["path"].endswith("/sqldb.sqlproj") for part in bodies[0]["definitionParts"])
                return

            assert bodies == []
            item_calls = [
                call.kwargs
                for call in mock_endpoint.invoke.call_args_list
                if call.kwargs.get("method") in {"POST", "PATCH"} and "/items" in call.kwargs["url"]
            ]
            assert len(item_calls) == 1
            request = item_calls[0]
            assert request["method"] == ("PATCH" if deployed else "POST")
            assert "definition" not in request["body"]
            if not deployed:
                assert request["body"]["folderId"] == "mock-folder-id"

    @pytest.mark.parametrize("selection", ["items", "name", "folder_exclude", "folder_include", "absent"])
    def test_unselected_sqldatabase_does_not_force_fallback(self, mock_endpoint, temp_workspace_dir, selection):
        """An absent or excluded SQL Database does not prevent other items from using bulk."""
        if selection != "absent":
            create_test_item_dir(temp_workspace_dir, "Databases", "TestSQLDatabase", "SQLDatabase", "db-id")
        create_test_item_dir(temp_workspace_dir, None, "TestNotebook", "Notebook", "nb-id")
        options = {
            "items": {"items_to_include": ["TestNotebook.Notebook"]},
            "name": {"item_name_exclude_regex": "^TestSQLDatabase$"},
            "folder_exclude": {"folder_path_exclude_regex": "^/Databases$"},
            "folder_include": {"folder_path_to_include": ["/OtherFolder"]},
            "absent": {},
        }
        bodies = capture_bulk_bodies(mock_endpoint)
        with (
            extra_flags(
                FeatureFlag.ENABLE_ITEMS_TO_INCLUDE,
                FeatureFlag.ENABLE_EXCLUDE_FOLDER,
                FeatureFlag.ENABLE_INCLUDE_FOLDER,
            ),
            patched_workspace(
                mock_endpoint, temp_workspace_dir, item_type_in_scope=["SQLDatabase", "Notebook"]
            ) as workspace,
        ):
            publish.publish_all_items(workspace, **options[selection])
            assert workspace.bulk_publish_enabled is True
            assert len(bodies) == 1
            assert get_bulk_part_names(bodies[0]) == {"TestNotebook"}

    @pytest.mark.parametrize(
        ("unsupported_types", "expected_bulk"),
        [
            pytest.param([], True, id="dbt-supported"),
            pytest.param(["DataBuildToolJob"], False, id="static-restriction"),
            pytest.param(["Warehouse"], True, id="restriction-outside-scope"),
        ],
    )
    def test_static_restrictions_apply_only_to_types_in_scope(
        self, mock_endpoint, temp_workspace_dir, monkeypatch, unsupported_types, expected_bulk
    ):
        """DBT-only deployments use bulk unless a scoped type is explicitly restricted."""
        monkeypatch.setattr(constants, "BULK_UNSUPPORTED_ITEM_TYPES", unsupported_types)
        create_test_item_dir(temp_workspace_dir, None, "TestJob", "DataBuildToolJob", "job-id-001")
        bodies = capture_bulk_bodies(mock_endpoint)

        with patched_workspace(mock_endpoint, temp_workspace_dir, item_type_in_scope=["DataBuildToolJob"]) as workspace:
            publish.publish_all_items(workspace)
            assert workspace.bulk_publish_enabled is expected_bulk
            assert bool(bodies) is expected_bulk

    @pytest.mark.parametrize(
        ("definition_enabled", "has_project", "creation_payload", "expected_bulk"),
        [
            pytest.param(False, True, None, False, id="definition-disabled"),
            pytest.param(True, False, None, False, id="no-project"),
            pytest.param(True, True, {}, False, id="empty-creation-payload"),
            pytest.param(
                True, True, {"defaultCollation": "Latin1_General_100_BIN2_UTF8"}, False, id="creation-payload"
            ),
            pytest.param(True, True, None, True, id="full-definition"),
        ],
    )
    def test_warehouse_fallback_uses_publish_settings(
        self, mock_endpoint, temp_workspace_dir, definition_enabled, has_project, creation_payload, expected_bulk
    ):
        """Only full-definition Warehouses can use bulk; fallback preserves standard folder placement."""
        if definition_enabled:
            constants.FEATURE_FLAG.add(FeatureFlag.ENABLE_WAREHOUSE_DEFINITION_PUBLISH.value)
        item_dir = create_warehouse_dir(
            temp_workspace_dir, folder="Warehouses", has_project=has_project, creation_payload=creation_payload
        )
        (item_dir / ".gitignore").write_text("bin/\nobj/\n", encoding="utf-8")
        sql_dir = item_dir / "dbo"
        sql_dir.mkdir()
        (sql_dir / ".gitignore").write_text("local.sql\n", encoding="utf-8")
        (sql_dir / ".gitignore.sql").write_text("-- SQL asset", encoding="utf-8")
        bodies = capture_bulk_bodies(mock_endpoint)

        with patched_workspace(mock_endpoint, temp_workspace_dir, item_type_in_scope=["Warehouse"]) as workspace:
            publish.publish_all_items(workspace)

            assert workspace.bulk_publish_enabled is expected_bulk
            assert bool(bodies) is expected_bulk
            if expected_bulk:
                assert {part["path"] for part in bodies[0]["definitionParts"]} == {
                    "/Warehouses/TestWarehouse.Warehouse/.platform",
                    "/Warehouses/TestWarehouse.Warehouse/dummy.txt",
                    "/Warehouses/TestWarehouse.Warehouse/Warehouse.sqlproj",
                    "/Warehouses/TestWarehouse.Warehouse/dbo/.gitignore.sql",
                }
                assert not any(
                    call.kwargs.get("method") == "POST" and call.kwargs["url"].endswith("/folders")
                    for call in mock_endpoint.invoke.call_args_list
                )
            else:
                item_calls = [
                    call
                    for call in mock_endpoint.invoke.call_args_list
                    if call.kwargs.get("method") == "POST" and call.kwargs["url"].endswith("/items")
                ]
                assert len(item_calls) == 1
                assert "definition" not in item_calls[0].kwargs["body"]
                assert item_calls[0].kwargs["body"]["folderId"] == "mock-folder-id"

    @pytest.mark.parametrize("selection", ["items", "name", "folder_exclude", "folder_include"])
    def test_unselected_shell_only_warehouse_does_not_force_fallback(
        self, mock_endpoint, temp_workspace_dir, selection
    ):
        """Unselected shell-only Warehouses do not block publishing the remaining items in bulk."""
        create_test_item_dir(temp_workspace_dir, "Warehouses", "ShellWarehouse", "Warehouse", "wh-id-001")
        create_test_item_dir(temp_workspace_dir, None, "TestNotebook", "Notebook", "nb-id-001")
        options = {
            "items": {"items_to_include": ["TestNotebook.Notebook"]},
            "name": {"item_name_exclude_regex": "^ShellWarehouse$"},
            "folder_exclude": {"folder_path_exclude_regex": "^/Warehouses$"},
            "folder_include": {"folder_path_to_include": ["/OtherFolder"]},
        }
        bodies = capture_bulk_bodies(mock_endpoint)

        with (
            extra_flags(
                FeatureFlag.ENABLE_ITEMS_TO_INCLUDE,
                FeatureFlag.ENABLE_EXCLUDE_FOLDER,
                FeatureFlag.ENABLE_INCLUDE_FOLDER,
            ),
            patched_workspace(
                mock_endpoint, temp_workspace_dir, item_type_in_scope=["Warehouse", "Notebook"]
            ) as workspace,
        ):
            publish.publish_all_items(workspace, **options[selection])

            assert workspace.bulk_publish_enabled is True
            assert len(bodies) == 1
            assert get_bulk_part_names(bodies[0]) == {"TestNotebook"}

    def test_warehouse_restrictions_are_local_to_each_decision(self, mock_endpoint, temp_workspace_dir):
        """A shell-only Warehouse blocks both coupled types without mutating static restrictions."""
        create_warehouse_dir(temp_workspace_dir, name="FullWarehouse", logical_id="full-id")
        create_warehouse_dir(temp_workspace_dir, name="ShellWarehouse", has_project=False, logical_id="shell-id")
        original_restrictions = constants.BULK_UNSUPPORTED_ITEM_TYPES.copy()

        with (
            extra_flags(FeatureFlag.ENABLE_WAREHOUSE_DEFINITION_PUBLISH),
            patched_workspace(
                mock_endpoint, temp_workspace_dir, item_type_in_scope=["Warehouse", "DataBuildToolJob"]
            ) as workspace,
        ):
            workspace._refresh_repository_items()
            assert get_bulk_publish_fallback_reasons(workspace) == [
                "unsupported item types: DataBuildToolJob, Warehouse"
            ]

            workspace.items_to_include = ["FullWarehouse.Warehouse"]
            assert get_bulk_publish_fallback_reasons(workspace) == []
            assert original_restrictions == constants.BULK_UNSUPPORTED_ITEM_TYPES

    @pytest.mark.parametrize("definition_enabled", [False, True])
    def test_warehouse_fallback_precedes_bulk_logical_id_validation(
        self, mock_endpoint, temp_workspace_dir, definition_enabled
    ):
        """Placeholder IDs are rejected only if the final mode is bulk."""
        if definition_enabled:
            constants.FEATURE_FLAG.add(FeatureFlag.ENABLE_WAREHOUSE_DEFINITION_PUBLISH.value)
        create_warehouse_dir(temp_workspace_dir, logical_id=constants.DEFAULT_GUID)

        with patched_workspace(mock_endpoint, temp_workspace_dir, item_type_in_scope=["Warehouse"]) as workspace:
            if definition_enabled:
                with pytest.raises(InputError, match="default logicalId"):
                    publish.publish_all_items(workspace)
                assert not any(call.kwargs.get("method") == "POST" for call in mock_endpoint.invoke.call_args_list)
            else:
                publish.publish_all_items(workspace)
                assert workspace.bulk_publish_enabled is False

    @pytest.mark.parametrize("initial_definition_enabled", [False, True])
    def test_bulk_mode_is_recomputed_when_warehouse_flag_changes(
        self, mock_endpoint, temp_workspace_dir, initial_definition_enabled
    ):
        """Reusing a workspace must not retain a previous bulk decision."""
        create_warehouse_dir(temp_workspace_dir)
        if initial_definition_enabled:
            constants.FEATURE_FLAG.add(FeatureFlag.ENABLE_WAREHOUSE_DEFINITION_PUBLISH.value)
        bodies = capture_bulk_bodies(mock_endpoint)

        with patched_workspace(mock_endpoint, temp_workspace_dir, item_type_in_scope=["Warehouse"]) as workspace:
            publish.publish_all_items(workspace)
            assert workspace.bulk_publish_enabled is initial_definition_enabled

            if initial_definition_enabled:
                constants.FEATURE_FLAG.discard(FeatureFlag.ENABLE_WAREHOUSE_DEFINITION_PUBLISH.value)
            else:
                constants.FEATURE_FLAG.add(FeatureFlag.ENABLE_WAREHOUSE_DEFINITION_PUBLISH.value)
            publish.publish_all_items(workspace)

            assert workspace.bulk_publish_enabled is not initial_definition_enabled
            assert len(bodies) == 1

    @pytest.mark.parametrize(
        "param_yaml",
        [
            'find_replace:\n  - find_value: "some-id"\n    replace_value:\n      PPE: "$items.Notebook.TestNotebook.$id"\n',
            'key_value_replace:\n  - find_key: "$.some.path"\n    replace_value:\n      PPE: "$items.Notebook.TestNotebook.$id"\n',
        ],
        ids=["find_replace", "key_value_replace"],
    )
    def test_fallback_on_unfiltered_items_variable(self, mock_endpoint, temp_workspace_dir, param_yaml):
        """Bulk falls back only when an $items.* replace_value has no item_type/item_name/file_path filter."""
        create_test_item_dir(temp_workspace_dir, None, "TestNotebook", "Notebook", "nb-id-001")
        create_parameter_file(temp_workspace_dir, param_yaml)

        with (
            patched_workspace(mock_endpoint, temp_workspace_dir, environment="PPE") as workspace,
            patch("fabric_cicd._items._notebook.NotebookPublisher", return_value=MagicMock()),
        ):
            publish.publish_all_items(workspace)
            assert workspace.bulk_publish_enabled is False
            assert workspace.contains_param_item_vars is True

    @pytest.mark.parametrize(
        ("param_yaml", "contains_item_var"),
        [
            # Filtered current-workspace $items.* -> supported via staged publishing
            (
                'find_replace:\n  - find_value: "some-id"\n    item_type: "Notebook"\n    replace_value:\n      PPE: "$items.Notebook.TestNotebook.$id"\n',
                True,
            ),
            # $workspace.* -> resolved upfront, no dependency
            ('find_replace:\n  - find_value: "some-id"\n    replace_value:\n      PPE: "$workspace.$id"\n', False),
            # Cross-workspace item variable -> targets another workspace, resolved upfront
            (
                'find_replace:\n  - find_value: "some-id"\n    replace_value:\n      PPE: "$workspace.other_ws.$items.Notebook.some_item.$id"\n',
                False,
            ),
            # Dynamic find_value -> resolved upfront, does not gate bulk
            (
                'find_replace:\n  - find_value: "$workspace.source_ws.$items.Notebook.some_lakehouse.$id"\n    replace_value:\n      PPE: "replacement-id"\n',
                False,
            ),
        ],
        ids=["filtered_items", "workspace_var", "cross_workspace_item", "dynamic_find_value"],
    )
    def test_no_fallback_on_supported_dynamic_variables(
        self, mock_endpoint, temp_workspace_dir, param_yaml, contains_item_var
    ):
        """Bulk stays enabled for $workspace.*, cross-workspace, dynamic find_value, and filtered $items.* vars."""
        create_test_item_dir(temp_workspace_dir, None, "TestNotebook", "Notebook", "nb-id-001")
        create_parameter_file(temp_workspace_dir, param_yaml)

        with (
            patched_workspace(mock_endpoint, temp_workspace_dir, environment="PPE") as workspace,
            patch.object(ItemPublisher, "publish_all_bulk", return_value=[]),
        ):
            publish.publish_all_items(workspace)
            assert workspace.bulk_publish_enabled is True
            assert workspace.contains_param_item_vars is contains_item_var

    def test_no_fallback_without_dynamic_variables(self, mock_endpoint, temp_workspace_dir):
        """Bulk publish remains enabled when parameter file has no dynamic replacement variables."""
        create_test_item_dir(temp_workspace_dir, None, "TestNotebook", "Notebook", "nb-id-001")
        create_parameter_file(
            temp_workspace_dir,
            """
find_replace:
  - find_value: "old-connection-string"
    replace_value:
      PPE: "new-connection-string"
""",
        )

        with (
            patched_workspace(mock_endpoint, temp_workspace_dir, environment="PPE") as workspace,
            patch.object(ItemPublisher, "publish_all_bulk", return_value=[]),
        ):
            publish.publish_all_items(workspace)
            assert workspace.bulk_publish_enabled is True
            assert workspace.contains_param_item_vars is False

    def test_item_name_exclude_regex_supported_in_bulk(self, mock_endpoint, temp_workspace_dir, caplog):
        """item_name_exclude_regex does not cause fallback -- filtering is applied in bulk Phase 1."""
        with extra_flags(FeatureFlag.ENABLE_ITEMS_TO_INCLUDE):
            create_test_item_dir(temp_workspace_dir, None, "TestNotebook", "Notebook", "nb-id-001")

            with patched_workspace(mock_endpoint, temp_workspace_dir) as workspace:
                publish.publish_all_items(workspace, item_name_exclude_regex="Test.*")

                assert workspace.bulk_publish_enabled is True
                assert workspace.publish_item_name_exclude_regex == "Test.*"
                assert not any("Falling back to standard deployment" in r.message for r in caplog.records)


# =============================================================================
# Bulk Item Count Limit Tests
# =============================================================================


@pytest.mark.usefixtures("bulk_publish_flags")
class TestBulkPublishItemCountLimit:
    """Tests for the bulk publish item count limit."""

    def test_exceeding_item_count_limit_raises_error(self, mock_endpoint, temp_workspace_dir):
        """Exceeding BULK_ITEM_COUNT_LIMIT raises InputError."""
        for i in range(constants.BULK_ITEM_COUNT_LIMIT + 1):
            create_test_item_dir(temp_workspace_dir, None, f"Notebook{i}", "Notebook", f"nb-id-{i:04d}")

        with (
            patched_workspace(mock_endpoint, temp_workspace_dir) as workspace,
            pytest.raises(InputError, match="exceeds the API limit"),
        ):
            publish.publish_all_items(workspace)


# =============================================================================
# Bulk Publish End-to-End (Integration-Style) Tests
# =============================================================================


@pytest.mark.usefixtures("bulk_publish_flags")
class TestBulkPublishEndToEnd:
    """Integration-style tests for the bulk publish flow with mocked API."""

    @pytest.mark.parametrize("definition_enabled", [False, True], ids=["flag-off", "flag-on"])
    def test_lakehouse_full_definition_ignores_standard_publish_flag(
        self, mock_endpoint, temp_workspace_dir, definition_enabled
    ):
        """Bulk always sends all repository definition files without standard-only transformations."""
        if definition_enabled:
            constants.FEATURE_FLAG.add(FeatureFlag.ENABLE_LAKEHOUSE_DEFINITION_PUBLISH.value)
        item_dir = create_test_item_dir(temp_workspace_dir, None, "TestLH", "Lakehouse", "lh-id-001")
        definitions = {
            "lakehouse.metadata.json": {"defaultSchema": "dbo"},
            "alm.settings.json": {
                "version": "1.0.1",
                "objectTypes": [
                    {"name": "Shortcuts", "state": "Enabled"},
                    {"name": "DataAccessRoles", "state": "Enabled"},
                ],
            },
            "data-access-roles.json": [{"name": "Reader"}],
            "shortcuts.metadata.json": [{"name": "Shortcut", "path": "/Tables"}],
        }
        for name, contents in definitions.items():
            (item_dir / name).write_text(json.dumps(contents), encoding="utf-8")
        set_bulk_response(
            mock_endpoint,
            [
                {
                    "itemType": "Lakehouse",
                    "itemDisplayName": "TestLH",
                    "itemId": "lh-guid-001",
                    "operationType": "Create",
                },
            ],
        )
        bodies = capture_bulk_bodies(mock_endpoint)

        with patched_workspace(mock_endpoint, temp_workspace_dir, item_type_in_scope=["Lakehouse"]) as workspace:
            with patch.object(workspace, "_publish_item") as standard_publish:
                publish.publish_all_items(workspace)

            assert workspace.bulk_publish_enabled is True
            standard_publish.assert_not_called()
            assert workspace.repository_items["Lakehouse"]["TestLH"].guid == "lh-guid-001"

        assert len(bodies) == 1
        assert {part["path"] for part in bodies[0]["definitionParts"]} == {
            f"/TestLH.Lakehouse/{name}" for name in {".platform", "dummy.txt", *definitions}
        }
        for name, contents in definitions.items():
            assert json.loads(get_bulk_part_content(bodies[0], f"/{name}")) == contents

    def test_bulk_publish_assigns_guids_from_response(self, mock_endpoint, temp_workspace_dir):
        """Bulk publish assigns item GUIDs from the API response."""
        create_test_item_dir(temp_workspace_dir, None, "TestNotebook", "Notebook", "nb-id-001")
        set_bulk_response(
            mock_endpoint,
            [
                {
                    "itemType": "Notebook",
                    "itemDisplayName": "TestNotebook",
                    "itemId": "returned-guid-001",
                    "operationType": "Create",
                },
            ],
        )

        with patched_workspace(mock_endpoint, temp_workspace_dir) as workspace:
            publish.publish_all_items(workspace)
            assert workspace.repository_items["Notebook"]["TestNotebook"].guid == "returned-guid-001"

    def test_bulk_publish_multiple_types_single_call(self, mock_endpoint, temp_workspace_dir):
        """Bulk publish sends all item types in a single POST with allowPairingByName."""
        create_test_item_dir(temp_workspace_dir, None, "NB1", "Notebook", "nb-id-001")
        create_test_item_dir(temp_workspace_dir, None, "NB2", "Notebook", "nb-id-002")
        create_test_item_dir(temp_workspace_dir, None, "DP1", "DataPipeline", "dp-id-001")
        bodies = capture_bulk_bodies(mock_endpoint)

        with patched_workspace(
            mock_endpoint, temp_workspace_dir, item_type_in_scope=["Notebook", "DataPipeline"]
        ) as workspace:
            publish.publish_all_items(workspace)

            assert len(bodies) == 1
            assert bodies[0]["options"]["allowPairingByName"] is True
            names = get_bulk_part_names(bodies[0])
            assert names == {"NB1", "NB2", "DP1"}
            assert len(bodies[0]["definitionParts"]) >= 6

    def test_bulk_publish_empty_workspace_no_api_call(self, mock_endpoint, temp_workspace_dir):
        """Bulk publish with no items in repository completes without calling the bulk API."""
        bodies = capture_bulk_bodies(mock_endpoint)

        with patched_workspace(mock_endpoint, temp_workspace_dir) as workspace:
            publish.publish_all_items(workspace)

            assert len(bodies) == 0


# =============================================================================
# Bulk Publish with Parameterization Tests
# =============================================================================


@pytest.mark.usefixtures("bulk_publish_flags")
class TestBulkPublishParameterization:
    """Tests for file content replacement applied during bulk publish."""

    def test_static_parameters_applied_in_bulk_mode(self, mock_endpoint, temp_workspace_dir):
        """Static find_replace parameters are applied to file content in the bulk payload."""
        item_dir = create_test_item_dir(temp_workspace_dir, None, "TestNotebook", "Notebook", "nb-id-001")
        content_file = item_dir / "notebook-content.py"
        content_file.write_text("connection = 'old-connection-string'", encoding="utf-8")

        create_parameter_file(
            temp_workspace_dir,
            """
find_replace:
  - find_value: "old-connection-string"
    replace_value:
      PPE: "new-connection-string"
""",
        )
        bodies = capture_bulk_bodies(mock_endpoint)

        with patched_workspace(mock_endpoint, temp_workspace_dir, environment="PPE") as workspace:
            publish.publish_all_items(workspace)

            assert len(bodies) == 1
            content = get_bulk_part_content(bodies[0], "notebook-content")
            assert "new-connection-string" in content
            assert "old-connection-string" not in content

    def test_spark_pool_parameters_applied_in_bulk_mode(self, mock_endpoint, temp_workspace_dir):
        """Spark pool instance_pool_id is replaced in Environment files during bulk publish."""
        item_dir = create_test_item_dir(temp_workspace_dir, None, "TestEnv", "Environment", "env-id-001")
        setting_dir = item_dir / "Setting"
        setting_dir.mkdir()
        sparkcompute = setting_dir / "Sparkcompute.yml"
        sparkcompute.write_text("instance_pool_id: old-pool-id\nautopause_enabled: true\n", encoding="utf-8")

        create_parameter_file(
            temp_workspace_dir,
            """
spark_pool:
  - instance_pool_id: "old-pool-id"
    replace_value:
      PPE:
        type: "Workspace"
        name: "my-pool"
""",
        )

        set_bulk_response(
            mock_endpoint,
            [
                {
                    "itemType": "Environment",
                    "itemDisplayName": "TestEnv",
                    "itemId": "env-guid-001",
                    "operationType": "Create",
                },
            ],
        )
        bodies = capture_bulk_bodies(mock_endpoint)
        publish_calls = []
        original = mock_endpoint.invoke.side_effect

        def with_env_hooks(method, url, **kwargs):
            if method == "POST" and "staging/publish" in url:
                publish_calls.append(url)
                return {"body": {}}
            return original(method, url, **kwargs)

        mock_endpoint.invoke.side_effect = with_env_hooks

        with (
            patched_workspace(
                mock_endpoint, temp_workspace_dir, item_type_in_scope=["Environment"], environment="PPE"
            ) as workspace,
            patch.object(
                FabricWorkspace,
                "_get_workspace_pools",
                return_value=[{"name": "my-pool", "type": "Workspace", "id": "new-pool-guid"}],
            ),
        ):
            publish.publish_all_items(workspace)

            content = get_bulk_part_content(bodies[0], "Sparkcompute")
            assert "new-pool-guid" in content
            assert "old-pool-id" not in content
            assert len(publish_calls) == 1


# =============================================================================
# Bulk Publish Post-Publish Hook Tests
# =============================================================================


@pytest.mark.usefixtures("bulk_publish_flags")
class TestBulkPublishPostPublishHooks:
    """Tests for post-publish hooks that fire after bulk upload."""

    def test_semantic_model_binding_applied_in_bulk_mode(self, mock_endpoint, temp_workspace_dir):
        """Semantic model binding post-publish hook fires after bulk publish."""
        create_test_item_dir(temp_workspace_dir, None, "TestModel", "SemanticModel", "sm-id-001")

        create_parameter_file(
            temp_workspace_dir,
            """
semantic_model_binding:
  default:
    connection_id:
      PPE: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
""",
        )

        bind_calls = []
        original = mock_endpoint.invoke.side_effect

        def sm_invoke(method, url, **kwargs):
            if method == "POST" and "bindConnection" in url:
                bind_calls.append(url)
                return {"body": {}}
            if method == "GET" and "/connections" in url and "items" in url:
                return {
                    "body": {
                        "value": [
                            {
                                "id": "old-conn-id",
                                "connectivityType": "ShareableCloud",
                                "connectionDetails": {"type": "SQL", "path": "old.server"},
                            },
                        ]
                    }
                }
            if method == "GET" and "connections" in url and "items" not in url:
                return {
                    "body": {
                        "value": [
                            {
                                "id": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
                                "connectivityType": "ShareableCloud",
                                "connectionDetails": {"type": "SQL", "path": "server.database"},
                            },
                        ]
                    }
                }
            if method == "POST" and "bulkImportDefinitions" in url:
                return {
                    "body": {
                        "importItemDefinitionsDetails": [
                            {
                                "itemType": "SemanticModel",
                                "itemDisplayName": "TestModel",
                                "itemId": "sm-guid-001",
                                "operationType": "Create",
                            },
                        ]
                    }
                }
            return original(method, url, **kwargs)

        mock_endpoint.invoke.side_effect = sm_invoke

        with patched_workspace(
            mock_endpoint, temp_workspace_dir, item_type_in_scope=["SemanticModel"], environment="PPE"
        ) as workspace:
            publish.publish_all_items(workspace)

            assert len(bind_calls) == 1, "bindConnection API should be called exactly once"

    def test_strict_semantic_model_binding_raises_after_bulk_publish(self, mock_endpoint, temp_workspace_dir):
        """With the strict binding flag, a binding failure raises after the bulk import already published the model."""
        create_test_item_dir(temp_workspace_dir, None, "TestModel", "SemanticModel", "sm-id-001")

        create_parameter_file(
            temp_workspace_dir,
            """
semantic_model_binding:
  default:
    connection_id:
      PPE: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
""",
        )

        bulk_calls = []
        original = mock_endpoint.invoke.side_effect

        def sm_invoke(method, url, **kwargs):
            if method == "GET" and "connections" in url and "items" not in url:
                return {"body": {"value": []}}
            if method == "POST" and "bulkImportDefinitions" in url:
                bulk_calls.append(url)
                return {
                    "body": {
                        "importItemDefinitionsDetails": [
                            {
                                "itemType": "SemanticModel",
                                "itemDisplayName": "TestModel",
                                "itemId": "sm-guid-001",
                                "operationType": "Create",
                            },
                        ]
                    }
                }
            return original(method, url, **kwargs)

        mock_endpoint.invoke.side_effect = sm_invoke

        with (
            extra_flags(FeatureFlag.ENABLE_STRICT_SEMANTIC_MODEL_BINDING),
            patched_workspace(
                mock_endpoint, temp_workspace_dir, item_type_in_scope=["SemanticModel"], environment="PPE"
            ) as workspace,
            pytest.raises(FailedPublishedItemStatusError, match="aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"),
        ):
            publish.publish_all_items(workspace)

        assert len(bulk_calls) == 1, "the model is published before the binding error is raised"

    def test_variable_library_value_set_activated_in_bulk_mode(self, mock_endpoint, temp_workspace_dir):
        """Variable library value set is activated via post_publish_all hook after bulk publish."""
        item_dir = create_test_item_dir(temp_workspace_dir, None, "TestVarLib", "VariableLibrary", "vl-id-001")
        settings = {"valueSetsOrder": ["Default value set", "PPE", "PROD"]}
        (item_dir / "settings.json").write_text(json.dumps(settings), encoding="utf-8")

        patch_calls = []

        set_bulk_response(
            mock_endpoint,
            [
                {
                    "itemType": "VariableLibrary",
                    "itemDisplayName": "TestVarLib",
                    "itemId": "vl-guid-001",
                    "operationType": "Create",
                },
            ],
        )
        bulk_side_effect = mock_endpoint.invoke.side_effect

        def with_varlib_hooks(method, url, **kwargs):
            if method == "PATCH" and "VariableLibraries" in url:
                patch_calls.append(kwargs.get("body", {}))
                return {"body": {}}
            return bulk_side_effect(method, url, **kwargs)

        mock_endpoint.invoke.side_effect = with_varlib_hooks

        with patched_workspace(
            mock_endpoint, temp_workspace_dir, item_type_in_scope=["VariableLibrary"], environment="PPE"
        ) as workspace:
            publish.publish_all_items(workspace)

            assert len(patch_calls) == 1
            assert patch_calls[0]["properties"]["activeValueSetName"] == "PPE"

    def test_lakehouse_shortcuts_published_after_bulk_upload(self, mock_endpoint, temp_workspace_dir):
        """Lakehouse shortcuts are published via post_publish_all Phase 3 after bulk import."""
        with extra_flags(FeatureFlag.ENABLE_SHORTCUT_PUBLISH):
            item_dir = create_test_item_dir(temp_workspace_dir, None, "TestLH", "Lakehouse", "lh-id-001")
            shortcuts_data = [
                {
                    "name": "my_shortcut",
                    "path": "/Tables",
                    "target": {
                        "type": "OneLake",
                        "oneLake": {
                            "path": "Tables/src",
                            "itemId": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
                            "workspaceId": VALID_WORKSPACE_ID,
                            "artifactType": "Lakehouse",
                        },
                    },
                }
            ]
            (item_dir / "shortcuts.metadata.json").write_text(json.dumps(shortcuts_data), encoding="utf-8")

            shortcut_calls = []
            original = mock_endpoint.invoke.side_effect

            def lakehouse_invoke(method, url, **kwargs):
                if method == "POST" and "shortcuts" in url:
                    shortcut_calls.append(kwargs.get("body", {}))
                    return {"body": {"name": "shortcut", "path": "/Tables"}}
                if method == "GET" and "shortcuts" in url:
                    return {"body": {"value": []}, "header": {}}
                if method == "POST" and "bulkImportDefinitions" in url:
                    return {
                        "body": {
                            "importItemDefinitionsDetails": [
                                {
                                    "itemType": "Lakehouse",
                                    "itemDisplayName": "TestLH",
                                    "itemId": "lh-guid-001",
                                    "operationType": "Create",
                                },
                            ]
                        }
                    }
                return original(method, url, **kwargs)

            mock_endpoint.invoke.side_effect = lakehouse_invoke

            with patched_workspace(mock_endpoint, temp_workspace_dir, item_type_in_scope=["Lakehouse"]) as workspace:
                publish.publish_all_items(workspace)

                assert len(shortcut_calls) == 1
                assert shortcut_calls[0]["name"] == "my_shortcut"


# =============================================================================
# Bulk Publish Selective Deployment Filtering Tests
# =============================================================================


@pytest.mark.usefixtures("bulk_publish_flags")
class TestBulkPublishSelectiveFiltering:
    """Tests that selective deployment filters actually exclude items from the bulk API call."""

    def test_item_name_exclude_regex_filters_in_bulk(self, mock_endpoint, temp_workspace_dir):
        """Items matching item_name_exclude_regex are excluded from the bulk API call."""
        create_test_item_dir(temp_workspace_dir, None, "KeepNotebook", "Notebook", "nb-id-001")
        create_test_item_dir(temp_workspace_dir, None, "ExcludeMe", "Notebook", "nb-id-002")
        create_test_item_dir(temp_workspace_dir, None, "ExcludeAlso", "Notebook", "nb-id-003")
        bodies = capture_bulk_bodies(mock_endpoint)

        with patched_workspace(mock_endpoint, temp_workspace_dir) as workspace:
            publish.publish_all_items(workspace, item_name_exclude_regex="^Exclude.*")

            names = get_bulk_part_names(bodies[0])
            assert "KeepNotebook" in names
            assert "ExcludeMe" not in names
            assert "ExcludeAlso" not in names

    def test_items_to_include_filters_in_bulk(self, mock_endpoint, temp_workspace_dir):
        """Only items in the items_to_include list are sent to the bulk API call."""
        with extra_flags(FeatureFlag.ENABLE_ITEMS_TO_INCLUDE):
            create_test_item_dir(temp_workspace_dir, None, "IncludedNB", "Notebook", "nb-id-001")
            create_test_item_dir(temp_workspace_dir, None, "ExcludedNB", "Notebook", "nb-id-002")
            create_test_item_dir(temp_workspace_dir, None, "IncludedDP", "DataPipeline", "dp-id-001")
            bodies = capture_bulk_bodies(mock_endpoint)

            with patched_workspace(
                mock_endpoint, temp_workspace_dir, item_type_in_scope=["Notebook", "DataPipeline"]
            ) as workspace:
                publish.publish_all_items(
                    workspace,
                    items_to_include=["IncludedNB.Notebook", "IncludedDP.DataPipeline"],
                )

                names = get_bulk_part_names(bodies[0])
                assert names == {"IncludedNB", "IncludedDP"}

    def test_folder_path_exclude_regex_filters_in_bulk(self, mock_endpoint, temp_workspace_dir):
        """Items in excluded folders are omitted from the bulk API call."""
        with extra_flags(FeatureFlag.ENABLE_EXCLUDE_FOLDER):
            create_test_item_dir(temp_workspace_dir, "keep_folder", "KeepNB", "Notebook", "nb-id-001")
            create_test_item_dir(temp_workspace_dir, "exclude_folder", "DropNB", "Notebook", "nb-id-002")
            bodies = capture_bulk_bodies(mock_endpoint)

            with patched_workspace(mock_endpoint, temp_workspace_dir) as workspace:
                publish.publish_all_items(workspace, folder_path_exclude_regex="^/exclude_folder")

                names = get_bulk_part_names(bodies[0])
                assert names == {"KeepNB"}

    def test_folder_path_exclude_regex_cascades_to_descendants_in_bulk(self, mock_endpoint, temp_workspace_dir):
        """Excluding a parent folder also excludes items in descendant folders."""
        with extra_flags(FeatureFlag.ENABLE_EXCLUDE_FOLDER):
            create_test_item_dir(temp_workspace_dir, None, "RootNB", "Notebook", "nb-id-001")
            create_test_item_dir(temp_workspace_dir, "parent/child", "ChildNB", "Notebook", "nb-id-002")
            bodies = capture_bulk_bodies(mock_endpoint)

            with patched_workspace(mock_endpoint, temp_workspace_dir) as workspace:
                publish.publish_all_items(workspace, folder_path_exclude_regex="^/parent")

                names = get_bulk_part_names(bodies[0])
                assert names == {"RootNB"}

    def test_folder_path_to_include_filters_in_bulk(self, mock_endpoint, temp_workspace_dir):
        """Only items in included folders are sent to the bulk API call."""
        with extra_flags(FeatureFlag.ENABLE_INCLUDE_FOLDER):
            create_test_item_dir(temp_workspace_dir, "included_folder", "IncNB", "Notebook", "nb-id-001")
            create_test_item_dir(temp_workspace_dir, "other_folder", "OtherNB", "Notebook", "nb-id-002")
            bodies = capture_bulk_bodies(mock_endpoint)

            with patched_workspace(mock_endpoint, temp_workspace_dir) as workspace:
                publish.publish_all_items(workspace, folder_path_to_include=["/included_folder"])

                names = get_bulk_part_names(bodies[0])
                assert names == {"IncNB"}

    def test_combined_item_exclude_and_folder_exclude_in_bulk(self, mock_endpoint, temp_workspace_dir):
        """item_name_exclude_regex and folder_path_exclude_regex work together in bulk mode."""
        with extra_flags(FeatureFlag.ENABLE_EXCLUDE_FOLDER):
            create_test_item_dir(temp_workspace_dir, "good_folder", "KeepNB", "Notebook", "nb-id-001")
            create_test_item_dir(temp_workspace_dir, "good_folder", "DropByName", "Notebook", "nb-id-002")
            create_test_item_dir(temp_workspace_dir, "bad_folder", "DropByFolder", "Notebook", "nb-id-003")
            bodies = capture_bulk_bodies(mock_endpoint)

            with patched_workspace(mock_endpoint, temp_workspace_dir) as workspace:
                publish.publish_all_items(
                    workspace,
                    item_name_exclude_regex="^DropByName$",
                    folder_path_exclude_regex="^/bad_folder",
                )

                names = get_bulk_part_names(bodies[0])
                assert names == {"KeepNB"}

    def test_all_items_excluded_skips_bulk_api_call(self, mock_endpoint, temp_workspace_dir):
        """When all items are excluded by filters, no bulk API call is made."""
        create_test_item_dir(temp_workspace_dir, None, "OnlyItem", "Notebook", "nb-id-001")
        bodies = capture_bulk_bodies(mock_endpoint)

        with patched_workspace(mock_endpoint, temp_workspace_dir) as workspace:
            publish.publish_all_items(workspace, item_name_exclude_regex="^OnlyItem$")

            assert workspace.bulk_publish_enabled is True
            assert len(bodies) == 0


# =============================================================================
# Bulk Publish Logical ID and Workspace ID Preservation Tests
# =============================================================================


@pytest.mark.usefixtures("bulk_publish_flags")
class TestBulkPublishIdPreservation:
    """Tests that logical IDs and workspace IDs are preserved in the bulk payload (API resolves them)."""

    def test_logical_ids_preserved_in_bulk_payload(self, mock_endpoint, temp_workspace_dir):
        """Logical IDs in file content are sent as-is to bulk API (not replaced with GUIDs)."""
        create_test_item_dir(temp_workspace_dir, None, "RefPipeline", "DataPipeline", "dp-logical-id-001")
        item_dir = create_test_item_dir(temp_workspace_dir, None, "TestNotebook", "Notebook", "nb-logical-id-001")
        (item_dir / "notebook-content.py").write_text(
            'pipeline_ref = "dp-logical-id-001"  # reference to RefPipeline', encoding="utf-8"
        )

        set_bulk_response(
            mock_endpoint,
            [
                {
                    "itemType": "Notebook",
                    "itemDisplayName": "TestNotebook",
                    "itemId": "nb-guid-001",
                    "operationType": "Create",
                },
                {
                    "itemType": "DataPipeline",
                    "itemDisplayName": "RefPipeline",
                    "itemId": "dp-guid-001",
                    "operationType": "Create",
                },
            ],
        )
        bodies = capture_bulk_bodies(mock_endpoint)

        with patched_workspace(
            mock_endpoint, temp_workspace_dir, item_type_in_scope=["Notebook", "DataPipeline"]
        ) as workspace:
            publish.publish_all_items(workspace)

            content = get_bulk_part_content(bodies[0], "notebook-content")
            assert "dp-logical-id-001" in content, "Logical ID should be preserved"
            assert "dp-guid-001" not in content, "Logical ID should NOT be replaced with GUID"

    def test_workspace_id_placeholder_preserved_in_bulk_payload(self, mock_endpoint, temp_workspace_dir):
        """Default workspace ID placeholder (00000000-...) is preserved in bulk payload (API handles it)."""
        item_dir = create_test_item_dir(temp_workspace_dir, None, "TestNotebook", "Notebook", "nb-logical-id-001")
        (item_dir / "notebook-content.py").write_text(
            'workspace_ref = "00000000-0000-0000-0000-000000000000"  # placeholder', encoding="utf-8"
        )
        bodies = capture_bulk_bodies(mock_endpoint)

        with patched_workspace(mock_endpoint, temp_workspace_dir) as workspace:
            publish.publish_all_items(workspace)

            content = get_bulk_part_content(bodies[0], "notebook-content")
            assert "00000000-0000-0000-0000-000000000000" in content, "Default GUID should be preserved"
            assert VALID_WORKSPACE_ID not in content, "Workspace ID should NOT be substituted"


# =============================================================================
# Bulk Publish Response Collection Tests
# =============================================================================


@pytest.mark.usefixtures("bulk_publish_flags")
class TestBulkPublishResponseCollection:
    """Tests for enable_response_collection feature flag with bulk publish mode."""

    def test_response_collection_populates_responses_in_bulk(self, mock_endpoint, temp_workspace_dir):
        """enable_response_collection populates workspace.responses with per-item details from bulk import."""
        with extra_flags(FeatureFlag.ENABLE_RESPONSE_COLLECTION):
            create_test_item_dir(temp_workspace_dir, None, "NB1", "Notebook", "nb-id-001")
            create_test_item_dir(temp_workspace_dir, None, "DP1", "DataPipeline", "dp-id-001")

            set_bulk_response(
                mock_endpoint,
                [
                    {
                        "itemType": "Notebook",
                        "itemDisplayName": "NB1",
                        "itemId": "nb-guid-001",
                        "operationType": "Create",
                    },
                    {
                        "itemType": "DataPipeline",
                        "itemDisplayName": "DP1",
                        "itemId": "dp-guid-001",
                        "operationType": "Update",
                    },
                ],
                header={"x-request-id": "req-123"},
                status_code=200,
            )

            with patched_workspace(
                mock_endpoint, temp_workspace_dir, item_type_in_scope=["Notebook", "DataPipeline"]
            ) as workspace:
                result = publish.publish_all_items(workspace)

                assert result is not None

                nb_resp = result["Notebook"]["NB1"]
                assert nb_resp["body"]["itemId"] == "nb-guid-001"
                assert nb_resp["body"]["operationType"] == "Create"
                assert nb_resp["header"] == {"x-request-id": "req-123"}
                assert nb_resp["status_code"] == 200

                assert result["DataPipeline"]["DP1"]["body"]["operationType"] == "Update"

    def test_no_response_collection_without_flag_in_bulk(self, mock_endpoint, temp_workspace_dir):
        """Without enable_response_collection, publish_all_items returns None and responses stay None."""
        create_test_item_dir(temp_workspace_dir, None, "NB1", "Notebook", "nb-id-001")
        set_bulk_response(
            mock_endpoint,
            [
                {"itemType": "Notebook", "itemDisplayName": "NB1", "itemId": "nb-guid-001", "operationType": "Create"},
            ],
        )

        with patched_workspace(mock_endpoint, temp_workspace_dir) as workspace:
            result = publish.publish_all_items(workspace)

            assert result is None
            assert workspace.responses is None

    def test_response_collection_empty_when_all_items_filtered(self, mock_endpoint, temp_workspace_dir):
        """Response collection returns None when all items are filtered out (empty dict is falsy)."""
        with extra_flags(FeatureFlag.ENABLE_RESPONSE_COLLECTION):
            create_test_item_dir(temp_workspace_dir, None, "FilteredNB", "Notebook", "nb-id-001")

            with patched_workspace(mock_endpoint, temp_workspace_dir) as workspace:
                result = publish.publish_all_items(workspace, item_name_exclude_regex="^FilteredNB$")

                assert result is None


# =============================================================================
# Dependency Graph Construction
# =============================================================================


def _graph_workspace(environment_parameter, deployed_items, repository_items):
    """Minimal workspace stub for dependency-graph helpers."""
    return SimpleNamespace(
        environment="PPE",
        environment_parameter=environment_parameter,
        deployed_items=deployed_items,
        repository_items=repository_items,
        repository_directory=Path(),
    )


def _repo_item(path=None):
    return SimpleNamespace(path=path)


class TestGetReferencingItemKeys:
    """Tests for matching repository items against parameter filters."""

    def test_no_filters_returns_all_items(self):
        """Return every repository item when no parameter filters are provided."""
        repo = {
            "Notebook": {"Shared": _repo_item(), "NotebookOnly": _repo_item()},
            "DataPipeline": {"Shared": _repo_item()},
        }

        assert _get_referencing_item_keys({}, repo, Path()) == [
            "Notebook.Shared",
            "Notebook.NotebookOnly",
            "DataPipeline.Shared",
        ]

    def test_list_filters_match_any_value_in_each_filter(self):
        """Match any listed value within each filter while requiring all filters to match."""
        repo = {
            "Notebook": {"Shared": _repo_item(), "NotebookOnly": _repo_item()},
            "DataPipeline": {"Shared": _repo_item(), "PipelineOnly": _repo_item()},
            "Lakehouse": {"Shared": _repo_item()},
        }
        filters = {
            "item_type": ["Notebook", "DataPipeline"],
            "item_name": ["Shared", "PipelineOnly"],
        }

        assert _get_referencing_item_keys(filters, repo, Path()) == [
            "Notebook.Shared",
            "DataPipeline.Shared",
            "DataPipeline.PipelineOnly",
        ]

    def test_name_filter_matches_same_name_across_types(self):
        """Match items sharing a name across different item types."""
        repo = {
            "Notebook": {"Shared": _repo_item()},
            "DataPipeline": {"Shared": _repo_item()},
        }

        assert _get_referencing_item_keys({"item_name": "Shared"}, repo, Path()) == [
            "Notebook.Shared",
            "DataPipeline.Shared",
        ]

    def test_path_filter_returns_containing_item(self, tmp_path):
        """Resolve a matching file path to its containing repository item."""
        notebook_path = tmp_path / "Shared.Notebook"
        pipeline_path = tmp_path / "Load.DataPipeline"
        notebook_path.mkdir()
        pipeline_path.mkdir()
        (notebook_path / "content.py").write_text("", encoding="utf-8")
        (pipeline_path / "content.json").write_text("{}", encoding="utf-8")
        repo = {
            "Notebook": {"Shared": _repo_item(notebook_path)},
            "DataPipeline": {"Load": _repo_item(pipeline_path)},
        }

        result = _get_referencing_item_keys({"file_path": "Shared.Notebook/content.py"}, repo, tmp_path.resolve(), {})

        assert result == ["Notebook.Shared"]

    def test_all_filters_must_match_same_item(self, tmp_path):
        """Require type, name, and file-path filters to match the same item."""
        shared_path = tmp_path / "Shared.Notebook"
        other_path = tmp_path / "Other.Notebook"
        shared_path.mkdir()
        other_path.mkdir()
        (shared_path / "content.py").write_text("", encoding="utf-8")
        repo = {
            "Notebook": {
                "Shared": _repo_item(shared_path),
                "Other": _repo_item(other_path),
            }
        }

        result = _get_referencing_item_keys(
            {
                "item_type": "Notebook",
                "item_name": ["Shared", "Other"],
                "file_path": "Shared.Notebook/content.py",
            },
            repo,
            tmp_path.resolve(),
            {},
        )

        assert result == ["Notebook.Shared"]

    def test_multiple_paths_match_items_of_different_types(self, tmp_path):
        """Resolve multiple file paths to matching items across item types."""
        notebook_path = tmp_path / "Shared.Notebook"
        pipeline_path = tmp_path / "Load.DataPipeline"
        notebook_path.mkdir()
        pipeline_path.mkdir()
        (notebook_path / "content.py").write_text("", encoding="utf-8")
        (pipeline_path / "content.json").write_text("{}", encoding="utf-8")
        repo = {
            "Notebook": {"Shared": _repo_item(notebook_path)},
            "DataPipeline": {"Load": _repo_item(pipeline_path)},
        }

        result = _get_referencing_item_keys(
            {
                "file_path": [
                    "Shared.Notebook/content.py",
                    "Load.DataPipeline/content.json",
                ]
            },
            repo,
            tmp_path.resolve(),
            {},
        )

        assert result == ["Notebook.Shared", "DataPipeline.Load"]

    def test_type_and_path_must_match_same_item(self, tmp_path):
        """Reject a path match when its containing item has the wrong type."""
        notebook_path = tmp_path / "Shared.Notebook"
        pipeline_path = tmp_path / "Load.DataPipeline"
        notebook_path.mkdir()
        pipeline_path.mkdir()
        (pipeline_path / "content.json").write_text("{}", encoding="utf-8")
        repo = {
            "Notebook": {"Shared": _repo_item(notebook_path)},
            "DataPipeline": {"Load": _repo_item(pipeline_path)},
        }

        result = _get_referencing_item_keys(
            {"item_type": "Notebook", "file_path": "Load.DataPipeline/content.json"},
            repo,
            tmp_path.resolve(),
            {},
        )

        assert result == []

    def test_missing_path_returns_no_items(self, tmp_path):
        """Return no matching items when the filtered file does not exist."""
        notebook_path = tmp_path / "Shared.Notebook"
        notebook_path.mkdir()
        repo = {"Notebook": {"Shared": _repo_item(notebook_path)}}

        result = _get_referencing_item_keys({"file_path": "Shared.Notebook/missing.py"}, repo, tmp_path.resolve(), {})

        assert result == []


class TestBulkPublishDependencyGraph:
    """Tests for build_dynamic_variable_dependency_graph and has_unfiltered_items_variable."""

    def test_edge_created_for_new_referenced_item(self):
        """A filtered $items.* ref to an item new in the batch produces a dependency edge."""
        env = {
            "find_replace": [
                {"item_type": "DataPipeline", "replace_value": {"PPE": "$items.Lakehouse.LH.$id"}},
            ]
        }
        repo = {"DataPipeline": {"PL": _repo_item()}, "Lakehouse": {"LH": _repo_item()}}
        ws = _graph_workspace(env, deployed_items={}, repository_items=repo)

        edges = build_dynamic_variable_dependency_graph(ws, {"DataPipeline.PL", "Lakehouse.LH"})

        assert edges == [("DataPipeline.PL", "Lakehouse.LH")]

    def test_no_edge_when_referenced_item_already_deployed(self):
        """No edge when the referenced item is already deployed (resolvable in a single batch)."""
        env = {
            "find_replace": [
                {"item_type": "DataPipeline", "replace_value": {"PPE": "$items.Lakehouse.LH.$id"}},
            ]
        }
        repo = {"DataPipeline": {"PL": _repo_item()}, "Lakehouse": {"LH": _repo_item()}}
        ws = _graph_workspace(env, deployed_items={"Lakehouse": {"LH": {"id": "guid"}}}, repository_items=repo)

        assert build_dynamic_variable_dependency_graph(ws, {"DataPipeline.PL", "Lakehouse.LH"}) == []

    def test_excluded_undeployed_reference_raises_direct_error(self):
        """A published item cannot reference a prerequisite that is excluded and not deployed."""
        env = {
            "find_replace": [
                {"item_type": "DataPipeline", "replace_value": {"PPE": "$items.Lakehouse.LH.$id"}},
            ]
        }
        repo = {"DataPipeline": {"PL": _repo_item()}, "Lakehouse": {"LH": _repo_item()}}
        ws = _graph_workspace(env, deployed_items={}, repository_items=repo)

        with pytest.raises(
            InputError,
            match=re.escape("referenced item 'Lakehouse.LH' is excluded from this deployment and does not exist"),
        ):
            build_dynamic_variable_dependency_graph(ws, {"DataPipeline.PL"})

    def test_excluded_deployed_reference_is_resolvable(self):
        """An excluded prerequisite is valid when it already exists in the target workspace."""
        env = {
            "find_replace": [
                {"item_type": "DataPipeline", "replace_value": {"PPE": "$items.Lakehouse.LH.$id"}},
            ]
        }
        repo = {"DataPipeline": {"PL": _repo_item()}, "Lakehouse": {"LH": _repo_item()}}
        ws = _graph_workspace(env, deployed_items={"Lakehouse": {"LH": {"id": "guid"}}}, repository_items=repo)

        assert build_dynamic_variable_dependency_graph(ws, {"DataPipeline.PL"}) == []

    def test_missing_reference_ignored_when_rule_matches_no_published_item(self):
        """An unavailable reference is irrelevant when its parameter rule applies only to excluded items."""
        env = {
            "find_replace": [
                {"item_type": "Notebook", "replace_value": {"PPE": "$items.Lakehouse.LH.$id"}},
            ]
        }
        repo = {
            "DataPipeline": {"PL": _repo_item()},
            "Notebook": {"NB": _repo_item()},
            "Lakehouse": {"LH": _repo_item()},
        }
        ws = _graph_workspace(env, deployed_items={}, repository_items=repo)

        assert build_dynamic_variable_dependency_graph(ws, {"DataPipeline.PL"}) == []

    def test_no_edge_for_workspace_variable(self):
        """$workspace.* references never create dependency edges."""
        env = {"find_replace": [{"item_type": "DataPipeline", "replace_value": {"PPE": "$workspace.$id"}}]}
        repo = {"DataPipeline": {"PL": _repo_item()}}
        ws = _graph_workspace(env, deployed_items={}, repository_items=repo)

        assert build_dynamic_variable_dependency_graph(ws, {"DataPipeline.PL"}) == []

    def test_self_reference_does_not_create_dependency_edge(self):
        """An item referencing itself does not create a circular dependency."""
        env = {
            "find_replace": [
                {"item_type": "Lakehouse", "replace_value": {"PPE": "$items.Lakehouse.LH.$id"}},
            ]
        }
        repo = {"Lakehouse": {"LH": _repo_item()}}
        ws = _graph_workspace(env, deployed_items={}, repository_items=repo)

        assert build_dynamic_variable_dependency_graph(ws, {"Lakehouse.LH"}) == []

    def test_broad_filter_excludes_only_self_reference(self):
        """A broad rule drops its self-edge while retaining dependencies from other matching items."""
        env = {
            "find_replace": [
                {
                    "item_name": ["LH", "PL"],
                    "replace_value": {"PPE": "$items.Lakehouse.LH.$id"},
                },
            ]
        }
        repo = {"Lakehouse": {"LH": _repo_item()}, "DataPipeline": {"PL": _repo_item()}}
        ws = _graph_workspace(env, deployed_items={}, repository_items=repo)

        assert build_dynamic_variable_dependency_graph(ws, {"Lakehouse.LH", "DataPipeline.PL"}) == [
            ("DataPipeline.PL", "Lakehouse.LH")
        ]

    def test_key_value_replace_creates_dependency_edge(self):
        """A filtered key_value_replace item variable creates the same dependency as find_replace."""
        env = {
            "key_value_replace": [
                {"item_type": "DataPipeline", "replace_value": {"PPE": "$items.Lakehouse.LH.$id"}},
            ]
        }
        repo = {"DataPipeline": {"PL": _repo_item()}, "Lakehouse": {"LH": _repo_item()}}
        ws = _graph_workspace(env, deployed_items={}, repository_items=repo)

        assert build_dynamic_variable_dependency_graph(ws, {"DataPipeline.PL", "Lakehouse.LH"}) == [
            ("DataPipeline.PL", "Lakehouse.LH")
        ]

    def test_duplicate_parameter_rules_create_one_dependency_edge(self):
        """Equivalent rules across parameter sections do not duplicate an item dependency."""
        rule = {"item_type": "DataPipeline", "replace_value": {"PPE": "$items.Lakehouse.LH.$id"}}
        env = {"find_replace": [rule], "key_value_replace": [rule]}
        repo = {"DataPipeline": {"PL": _repo_item()}, "Lakehouse": {"LH": _repo_item()}}
        ws = _graph_workspace(env, deployed_items={}, repository_items=repo)

        assert build_dynamic_variable_dependency_graph(ws, {"DataPipeline.PL", "Lakehouse.LH"}) == [
            ("DataPipeline.PL", "Lakehouse.LH")
        ]

    def test_list_valued_item_type_filter_creates_edge(self):
        """A list-valued item_type filter matches any listed item type."""
        env = {
            "find_replace": [
                {"item_type": ["DataPipeline", "Notebook"], "replace_value": {"PPE": "$items.Lakehouse.LH.$id"}},
            ]
        }
        repo = {"DataPipeline": {"PL": _repo_item()}, "Lakehouse": {"LH": _repo_item()}}
        ws = _graph_workspace(env, deployed_items={}, repository_items=repo)

        assert build_dynamic_variable_dependency_graph(ws, {"DataPipeline.PL", "Lakehouse.LH"}) == [
            ("DataPipeline.PL", "Lakehouse.LH")
        ]

    def test_list_valued_item_name_filter_creates_edge(self):
        """A list-valued item_name filter matches any listed item name."""
        env = {
            "find_replace": [
                {"item_name": ["PL"], "replace_value": {"PPE": "$items.Lakehouse.LH.$id"}},
            ]
        }
        repo = {"DataPipeline": {"PL": _repo_item()}, "Lakehouse": {"LH": _repo_item()}}
        ws = _graph_workspace(env, deployed_items={}, repository_items=repo)

        assert build_dynamic_variable_dependency_graph(ws, {"DataPipeline.PL", "Lakehouse.LH"}) == [
            ("DataPipeline.PL", "Lakehouse.LH")
        ]

    def test_has_unfiltered_items_variable_true(self):
        """An $items.* replace_value with no filter is reported as unfiltered."""
        env = {"find_replace": [{"replace_value": {"PPE": "$items.Lakehouse.LH.$id"}}]}
        ws = _graph_workspace(env, deployed_items={}, repository_items={})

        assert has_unfiltered_items_variable(ws) is True

    def test_has_unfiltered_items_variable_false_when_filtered(self):
        """An $items.* replace_value carrying any filter is not reported as unfiltered."""
        env = {"find_replace": [{"item_type": "DataPipeline", "replace_value": {"PPE": "$items.Lakehouse.LH.$id"}}]}
        ws = _graph_workspace(env, deployed_items={}, repository_items={})

        assert has_unfiltered_items_variable(ws) is False

    def test_has_unfiltered_items_variable_false_for_workspace_var(self):
        """Unfiltered $workspace.* variables do not gate bulk publish."""
        env = {"find_replace": [{"replace_value": {"PPE": "$workspace.$id"}}]}
        ws = _graph_workspace(env, deployed_items={}, repository_items={})

        assert has_unfiltered_items_variable(ws) is False


# =============================================================================
# Publish Batch Computation (topological sort)
# =============================================================================


def _batch_ctx(key):
    """Build an (item_name, item, publisher) context tuple from a 'Type.Name' key."""
    item_type, item_name = key.split(".", 1)
    return (item_name, SimpleNamespace(type=item_type), object())


def _batch_keys(batches):
    """Reduce computed batches to a list of key sets for assertion."""
    return [{f"{item.type}.{name}" for name, item, _ in batch} for batch in batches]


def _ordered_batch_keys(batches):
    """Reduce computed batches to item keys while preserving batch and item order."""
    return [[f"{item.type}.{name}" for name, item, _ in batch] for batch in batches]


class TestComputePublishBatches:
    """Tests for compute_publish_batches."""

    def test_no_edges_single_batch(self):
        """Keep all items in one batch when there are no dependency edges."""
        items = [_batch_ctx("Notebook.A"), _batch_ctx("Notebook.B")]
        batches = compute_publish_batches(items, [])
        assert batches == [items]

    def test_oversized_single_batch_error_has_no_batch_number(self, monkeypatch):
        """Omit the batch number when reporting an oversized single batch."""
        monkeypatch.setattr(constants, "BULK_ITEM_COUNT_LIMIT", 1)
        items = [_batch_ctx("Notebook.A"), _batch_ctx("Notebook.B")]

        with pytest.raises(InputError) as exc_info:
            compute_publish_batches(items, [])

        assert "Bulk publish batch item count (2)" in str(exc_info.value)
        assert "batch 1" not in str(exc_info.value)

    def test_oversized_later_batch_error_includes_batch_number(self, monkeypatch):
        """Identify the oversized batch when publishing requires multiple stages."""
        monkeypatch.setattr(constants, "BULK_ITEM_COUNT_LIMIT", 1)
        items = [_batch_ctx("Lakehouse.Base"), _batch_ctx("Notebook.X"), _batch_ctx("Notebook.Y")]
        edges = [("Notebook.X", "Lakehouse.Base"), ("Notebook.Y", "Lakehouse.Base")]

        with pytest.raises(InputError, match=r"Bulk publish batch 2 item count \(2\)"):
            compute_publish_batches(items, edges)

    def test_linear_chain_produces_ordered_stages(self):
        """Schedule each item after its dependency in a linear chain."""
        items = [_batch_ctx("Notebook.A"), _batch_ctx("Lakehouse.B"), _batch_ctx("DataPipeline.C")]
        # C depends on B, B depends on A
        edges = [("DataPipeline.C", "Lakehouse.B"), ("Lakehouse.B", "Notebook.A")]
        assert _batch_keys(compute_publish_batches(items, edges)) == [
            {"Notebook.A"},
            {"Lakehouse.B"},
            {"DataPipeline.C"},
        ]

    def test_shared_dependency_schedules_dependents_in_later_stage(self):
        """Publish a shared dependency before batching its dependents together."""
        items = [_batch_ctx("Lakehouse.Base"), _batch_ctx("Notebook.X"), _batch_ctx("Notebook.Y")]
        edges = [("Notebook.X", "Lakehouse.Base"), ("Notebook.Y", "Lakehouse.Base")]
        result = _batch_keys(compute_publish_batches(items, edges))
        assert result[0] == {"Lakehouse.Base"}
        assert result[1] == {"Notebook.X", "Notebook.Y"}

    def test_circular_dependency_raises(self):
        """Reject circular dynamic-variable dependencies."""
        items = [_batch_ctx("Notebook.A"), _batch_ctx("Lakehouse.B")]
        edges = [("Notebook.A", "Lakehouse.B"), ("Lakehouse.B", "Notebook.A")]
        with pytest.raises(InputError, match="Circular dynamic variable dependency"):
            compute_publish_batches(items, edges)

    def test_linked_items_form_publish_unit_within_stage(self):
        """Keep logically linked items together after their external dependencies."""
        # Lakehouse.LH is referenced by a dynamic variable in Notebook.NB (LH must precede NB).
        # DataPipeline.PL references Notebook.NB by logical ID, so PL must ship with NB.
        items = [_batch_ctx("Lakehouse.LH"), _batch_ctx("Notebook.NB"), _batch_ctx("DataPipeline.PL")]
        dependency_edges = [("Notebook.NB", "Lakehouse.LH")]
        logical_id_links = [("DataPipeline.PL", "Notebook.NB")]
        result = _batch_keys(compute_publish_batches(items, dependency_edges, logical_id_links))
        assert result == [{"Lakehouse.LH"}, {"Notebook.NB", "DataPipeline.PL"}]

    def test_transitively_linked_items_share_stage_in_input_order(self):
        """Connected logical-ID links form one unit whose members retain their input order."""
        items = [
            _batch_ctx("Notebook.C"),
            _batch_ctx("Lakehouse.Base"),
            _batch_ctx("Notebook.A"),
            _batch_ctx("Notebook.B"),
        ]
        dependency_edges = [("Notebook.A", "Lakehouse.Base")]
        logical_id_links = [("Notebook.A", "Notebook.B"), ("Notebook.B", "Notebook.C")]

        assert _ordered_batch_keys(compute_publish_batches(items, dependency_edges, logical_id_links)) == [
            ["Lakehouse.Base"],
            ["Notebook.C", "Notebook.A", "Notebook.B"],
        ]

    def test_publish_unit_without_dependencies_yields_single_batch(self):
        """Publish logically linked items in one batch when no ordering dependencies exist."""
        items = [_batch_ctx("Notebook.NB"), _batch_ctx("DataPipeline.PL")]
        logical_id_links = [("DataPipeline.PL", "Notebook.NB")]
        result = _batch_keys(compute_publish_batches(items, [], logical_id_links))
        assert result == [{"Notebook.NB", "DataPipeline.PL"}]

    def test_dependency_within_publish_unit_raises(self):
        """Reject ordering dependencies between items that must share a publish unit."""
        # A dynamic-variable ordering edge within one publish unit is unsatisfiable in bulk.
        items = [_batch_ctx("Lakehouse.LH"), _batch_ctx("Notebook.NB")]
        dependency_edges = [("Notebook.NB", "Lakehouse.LH")]
        logical_id_links = [("Notebook.NB", "Lakehouse.LH")]
        with pytest.raises(InputError, match="logical-ID reference"):
            compute_publish_batches(items, dependency_edges, logical_id_links)


def _logical_ctx(key, logical_id, contents="", file_name="definition.json"):
    """Build an (item_name, item, publisher) tuple with a logical ID and one text file."""
    item_type, item_name = key.split(".", 1)
    text_file = SimpleNamespace(name=file_name, relative_path=file_name, type="text", contents=contents)
    item = SimpleNamespace(type=item_type, logical_id=logical_id, item_files=[text_file])
    return (item_name, item, object())


class TestBuildLogicalIdLinks:
    """Tests for build_logical_id_links."""

    def test_no_references_returns_empty(self):
        """Return no logical-ID links when item definitions contain no references."""
        items = [
            _logical_ctx("Notebook.A", "11111111-1111-1111-1111-111111111111", contents="no refs here"),
            _logical_ctx("Lakehouse.B", "22222222-2222-2222-2222-222222222222", contents="also nothing"),
        ]
        assert build_logical_id_links(items) == []

    def test_reference_detected_as_undirected_edge(self):
        """Link items when one definition references another item's logical ID."""
        pipeline_content = "referenced by 22222222-2222-2222-2222-222222222222 here"
        items = [
            _logical_ctx("Notebook.A", "11111111-1111-1111-1111-111111111111", contents="standalone"),
            _logical_ctx("Lakehouse.B", "22222222-2222-2222-2222-222222222222", contents="lakehouse body"),
            _logical_ctx("DataPipeline.C", "33333333-3333-3333-3333-333333333333", contents=pipeline_content),
        ]
        edges = build_logical_id_links(items)
        assert edges == [("DataPipeline.C", "Lakehouse.B")]

    def test_platform_file_is_not_scanned_for_references(self):
        """Ignore logical-ID references in platform metadata."""
        items = [
            _logical_ctx("Notebook.A", "11111111-1111-1111-1111-111111111111"),
            _logical_ctx(
                "Lakehouse.B",
                "22222222-2222-2222-2222-222222222222",
                contents="11111111-1111-1111-1111-111111111111",
                file_name=".platform",
            ),
        ]

        assert build_logical_id_links(items) == []

    def test_multiple_references_are_detected_once(self):
        """Collect distinct logical-ID links without duplicating repeated references."""
        pipeline_content = (
            "refs 11111111-1111-1111-1111-111111111111 and 22222222-2222-2222-2222-222222222222 "
            "and duplicate 22222222-2222-2222-2222-222222222222"
        )
        items = [
            _logical_ctx("Notebook.A", "11111111-1111-1111-1111-111111111111", contents="standalone"),
            _logical_ctx("Lakehouse.B", "22222222-2222-2222-2222-222222222222", contents="standalone"),
            _logical_ctx("DataPipeline.C", "33333333-3333-3333-3333-333333333333", contents=pipeline_content),
        ]

        assert set(build_logical_id_links(items)) == {
            ("DataPipeline.C", "Lakehouse.B"),
            ("DataPipeline.C", "Notebook.A"),
        }


# =============================================================================
# Staged Execution Loop (publish_all_bulk)
# =============================================================================


@pytest.mark.usefixtures("bulk_publish_flags")
class TestBulkPublishStagedExecution:
    """Tests that publish_all_bulk issues one bulk call per batch and refreshes between stages."""

    def _workspace_with_two_items(self):
        """MagicMock workspace whose Phase-1 collection yields two Notebook items."""
        base = SimpleNamespace(type="Notebook")
        dep = SimpleNamespace(type="Notebook")

        publisher = MagicMock()
        publisher.get_items_to_publish.return_value = {"base": base, "dep": dep}
        publisher.pre_publish_all.return_value = None
        publisher.post_publish_all.return_value = None
        publisher.has_async_publish_check = False

        ws = MagicMock()
        ws.deployment_plan = None
        ws.contains_param_item_vars = False  # skip graph build; batches are injected below
        ws._apply_publish_filters.return_value = False
        ws._dynamic_var_cache = {"$workspace.$id": "wsid", "$items.Notebook.base.$id": "stale"}
        return ws, publisher, base, dep

    def test_one_bulk_call_per_batch_with_refresh_between(self):
        """Publish each batch separately, refreshing deployed items and clearing item caches between stages."""
        ws, publisher, base, dep = self._workspace_with_two_items()
        two_batches = [[("base", base, publisher)], [("dep", dep, publisher)]]

        with (
            patch.object(ItemPublisher, "get_item_types_to_publish", return_value=[(1, ItemType.NOTEBOOK)]),
            patch.object(ItemPublisher, "create", return_value=publisher),
            patch.object(ItemPublisher, "_mark_skipped_items", return_value=[]),
            patch(
                "fabric_cicd._items._bulk_publish_utils.compute_publish_batches",
                return_value=two_batches,
            ),
        ):
            ItemPublisher.publish_all_bulk(ws)

        # One bulk API call per batch
        assert ws._publish_items.call_count == 2
        # Deployed items refreshed once, between the two batches
        assert ws._refresh_deployed_items.call_count == 1
        # Stale $items.* cache entry dropped between stages; $workspace.* entry retained
        assert ws._dynamic_var_cache == {"$workspace.$id": "wsid"}

    def test_single_batch_makes_no_refresh(self):
        """Preserve the dynamic-variable cache and skip refreshes for a single batch."""
        ws, publisher, base, dep = self._workspace_with_two_items()
        single_batch = [[("base", base, publisher), ("dep", dep, publisher)]]

        with (
            patch.object(ItemPublisher, "get_item_types_to_publish", return_value=[(1, ItemType.NOTEBOOK)]),
            patch.object(ItemPublisher, "create", return_value=publisher),
            patch.object(ItemPublisher, "_mark_skipped_items", return_value=[]),
            patch(
                "fabric_cicd._items._bulk_publish_utils.compute_publish_batches",
                return_value=single_batch,
            ),
        ):
            ItemPublisher.publish_all_bulk(ws)

        assert ws._publish_items.call_count == 1
        assert ws._refresh_deployed_items.call_count == 0
        # Cache untouched for a single batch
        assert ws._dynamic_var_cache == {"$workspace.$id": "wsid", "$items.Notebook.base.$id": "stale"}

    def test_waits_for_async_attribute_before_refresh(self):
        """A source item referenced downstream via an async attribute is waited on between stages."""
        base = SimpleNamespace(type="Lakehouse", guid="lh-guid")
        dep = SimpleNamespace(type="Notebook", guid="nb-guid")

        publisher = MagicMock()
        publisher.get_items_to_publish.return_value = {"base": base, "dep": dep}
        publisher.has_async_publish_check = False

        ws = MagicMock()
        ws.deployment_plan = None
        ws.contains_param_item_vars = True
        ws._apply_publish_filters.return_value = False
        ws._dynamic_var_cache = {}
        publisher.fabric_workspace_obj = ws
        publisher.wait_for_async_attributes.side_effect = lambda item_name, item, attributes: (
            ItemPublisher.wait_for_async_attributes(publisher, item_name, item, attributes)
        )

        two_batches = [[("base", base, publisher)], [("dep", dep, publisher)]]

        with (
            patch.object(ItemPublisher, "get_item_types_to_publish", return_value=[(1, ItemType.LAKEHOUSE)]),
            patch.object(ItemPublisher, "create", return_value=publisher),
            patch.object(ItemPublisher, "_mark_skipped_items", return_value=[]),
            patch(
                "fabric_cicd._items._bulk_publish_utils.build_dynamic_variable_dependency_graph",
                return_value=[],
            ),
            patch(
                "fabric_cicd._items._bulk_publish_utils.get_async_attributes_to_wait_for",
                return_value={"Lakehouse.base": {"sqlendpoint"}},
            ),
            patch(
                "fabric_cicd._items._bulk_publish_utils.compute_publish_batches",
                return_value=two_batches,
            ),
        ):
            ItemPublisher.publish_all_bulk(ws)

        # The source item's async attribute is awaited before the refresh feeds the next stage
        ws._wait_for_item_attribute_provisioning.assert_called_once_with("Lakehouse", "lh-guid", "base", "sqlendpoint")
        assert ws._refresh_deployed_items.call_count == 1
        staged_calls = [
            call[0]
            for call in ws.mock_calls
            if call[0] in {"_publish_items", "_wait_for_item_attribute_provisioning", "_refresh_deployed_items"}
        ]
        assert staged_calls == [
            "_publish_items",
            "_wait_for_item_attribute_provisioning",
            "_refresh_deployed_items",
            "_publish_items",
        ]

    def test_mirrored_catalog_uses_publisher_wait_hook_before_refresh(self):
        """Staged bulk publishing delegates async attribute waits to the item publisher."""
        catalog_type = ItemType.MIRRORED_AZURE_DATABRICKS_CATALOG.value
        catalog = SimpleNamespace(type=catalog_type, guid="catalog-guid")
        consumer = SimpleNamespace(type=ItemType.NOTEBOOK.value, guid="nb-guid")
        publisher = MagicMock()
        publisher.get_items_to_publish.return_value = {"Catalog": catalog, "Notebook": consumer}
        publisher.has_async_publish_check = False
        ws = MagicMock()
        ws.deployment_plan = None
        ws.contains_param_item_vars = True
        ws._apply_publish_filters.return_value = False
        publisher.fabric_workspace_obj = ws
        publisher.wait_for_async_attributes.side_effect = lambda item_name, item, attributes: (
            ItemPublisher.wait_for_async_attributes(publisher, item_name, item, attributes)
        )

        batches = [[("Catalog", catalog, publisher)], [("Notebook", consumer, publisher)]]

        with (
            patch.object(
                ItemPublisher,
                "get_item_types_to_publish",
                return_value=[(1, ItemType.MIRRORED_AZURE_DATABRICKS_CATALOG)],
            ),
            patch.object(ItemPublisher, "create", return_value=publisher),
            patch.object(ItemPublisher, "_mark_skipped_items", return_value=[]),
            patch(
                "fabric_cicd._items._bulk_publish_utils.build_dynamic_variable_dependency_graph",
                return_value=[],
            ),
            patch(
                "fabric_cicd._items._bulk_publish_utils.get_async_attributes_to_wait_for",
                return_value={"MirroredAzureDatabricksCatalog.Catalog": {"sqlendpointid", "sqlendpoint"}},
            ),
            patch("fabric_cicd._items._bulk_publish_utils.compute_publish_batches", return_value=batches),
        ):
            ItemPublisher.publish_all_bulk(ws)

        publisher.wait_for_async_attributes.assert_called_once_with(
            "Catalog", catalog, ["sqlendpoint", "sqlendpointid"]
        )
        assert publisher.fabric_workspace_obj._wait_for_item_attribute_provisioning.call_count == 2
        calls = publisher.fabric_workspace_obj._wait_for_item_attribute_provisioning.call_args_list
        assert [call.args[3] for call in calls] == ["sqlendpoint", "sqlendpointid"]

    def test_catalog_wait_shares_one_deadline_across_attributes(self):
        """Use one provisioning deadline for all requested catalog attributes."""
        workspace = SimpleNamespace(base_api_url="https://api/v1/workspaces/ws", endpoint=MagicMock())
        publisher = MirroredAzureDatabricksCatalogPublisher(workspace)
        item = SimpleNamespace(guid="catalog-guid")

        with patch.object(publisher, "_wait_for_attribute") as wait:
            publisher.wait_for_async_attributes("Catalog", item, ["sqlendpointid", "sqlendpoint"])

        assert [call.args[2] for call in wait.call_args_list] == ["sqlendpointid", "sqlendpoint"]
        assert wait.call_args_list[0].args[3] == wait.call_args_list[1].args[3]


# =============================================================================
# Async Attributes to Wait For (SQL endpoint / query URI)
# =============================================================================


class TestAsyncAttributesToWaitFor:
    """Map published items to asynchronously provisioned attributes that must be awaited."""

    def test_sqlendpoint_reference_mapped(self):
        """Map a SQL endpoint reference to the source item's required provisioning wait."""
        env = {"find_replace": [{"replace_value": {"PPE": "$items.Lakehouse.LH.$sqlendpoint"}}]}
        ws = _graph_workspace(env, deployed_items={}, repository_items={})
        assert get_async_attributes_to_wait_for(ws, {"Lakehouse.LH"}) == {"Lakehouse.LH": {"sqlendpoint"}}

    def test_id_attribute_is_not_async(self):
        """$id resolves immediately from the items list and needs no provisioning wait."""
        env = {"find_replace": [{"replace_value": {"PPE": "$items.Lakehouse.LH.$id"}}]}
        ws = _graph_workspace(env, deployed_items={}, repository_items={})
        assert get_async_attributes_to_wait_for(ws, {"Lakehouse.LH"}) == {}

    def test_reference_outside_publish_set_ignored(self):
        """Ignore async-attribute references to items outside the publish set."""
        env = {"find_replace": [{"replace_value": {"PPE": "$items.Lakehouse.LH.$sqlendpoint"}}]}
        ws = _graph_workspace(env, deployed_items={}, repository_items={})
        assert get_async_attributes_to_wait_for(ws, {"Notebook.NB"}) == {}

    def test_multiple_attributes_aggregated_per_source(self):
        """Group required async attributes by their source item."""
        env = {
            "find_replace": [
                {"replace_value": {"PPE": "$items.Lakehouse.LH.$sqlendpoint"}},
                {"replace_value": {"PPE": "$items.Lakehouse.LH.$sqlendpointid"}},
                {"replace_value": {"PPE": "$items.Eventhouse.EH.$queryserviceuri"}},
            ]
        }
        ws = _graph_workspace(env, deployed_items={}, repository_items={})
        assert get_async_attributes_to_wait_for(ws, {"Lakehouse.LH", "Eventhouse.EH"}) == {
            "Lakehouse.LH": {"sqlendpoint", "sqlendpointid"},
            "Eventhouse.EH": {"queryserviceuri"},
        }

    def test_cross_workspace_reference_ignored(self):
        """Cross-workspace items live in another workspace and impose no in-batch provisioning wait."""
        env = {"find_replace": [{"replace_value": {"PPE": "$workspace.other.$items.Lakehouse.LH.$sqlendpoint"}}]}
        ws = _graph_workspace(env, deployed_items={}, repository_items={})
        assert get_async_attributes_to_wait_for(ws, {"Lakehouse.LH"}) == {}


# =============================================================================
# Async Attribute Provisioning Wait (_wait_for_item_attribute_provisioning)
# =============================================================================


def _lakehouse_response(connection_string=None, provisioning_status=None):
    """Build a Lakehouse GET response with optional SQL endpoint connection string / status."""
    sql_props = {}
    if connection_string is not None:
        sql_props["connectionString"] = connection_string
    if provisioning_status is not None:
        sql_props["provisioningStatus"] = provisioning_status
    properties = {"sqlEndpointProperties": sql_props} if sql_props else {}
    return {"body": {"properties": properties}}


class TestWaitForItemAttributeProvisioning:
    """FabricWorkspace._wait_for_item_attribute_provisioning polls until an async attribute is ready."""

    def _fake_ws(self, endpoint):
        return SimpleNamespace(base_api_url="https://api/v1/workspaces/ws", endpoint=endpoint)

    def test_returns_immediately_when_attribute_present(self):
        """Stop polling after the first response when the requested attribute is available."""
        endpoint = MagicMock()
        endpoint.invoke.return_value = _lakehouse_response(connection_string="sql.endpoint.fabric")
        ws = self._fake_ws(endpoint)

        FabricWorkspace._wait_for_item_attribute_provisioning(ws, "Lakehouse", "guid-1", "LH", "sqlendpoint")

        assert endpoint.invoke.call_count == 1

    def test_polls_until_attribute_provisioned(self):
        """Retry provisioning checks until the requested attribute becomes available."""
        endpoint = MagicMock()
        endpoint.invoke.side_effect = [
            _lakehouse_response(provisioning_status="InProgress"),
            _lakehouse_response(connection_string="sql.endpoint.fabric"),
        ]
        ws = self._fake_ws(endpoint)

        with patch("fabric_cicd.fabric_workspace.handle_retry") as mock_retry:
            FabricWorkspace._wait_for_item_attribute_provisioning(ws, "Lakehouse", "guid-1", "LH", "sqlendpoint")

        assert endpoint.invoke.call_count == 2
        assert mock_retry.call_count == 1

    def test_catalog_deadline_reports_item_and_missing_attribute_without_claiming_failure(self, monkeypatch):
        """Report a provisioning timeout with item and attribute details, not a provisioning failure."""
        endpoint = MagicMock()
        endpoint.invoke.return_value = _lakehouse_response(provisioning_status="InProgress")
        ws = self._fake_ws(endpoint)
        now = 0.0

        def advance_to_deadline(delay):
            nonlocal now
            now += delay

        monkeypatch.setattr("fabric_cicd._items._mirroredazuredatabrickscatalog.time.monotonic", lambda: now)
        monkeypatch.setattr("fabric_cicd._items._mirroredazuredatabrickscatalog.time.sleep", advance_to_deadline)
        monkeypatch.setattr(constants, "RETRY_API_MAX_DURATION_SECONDS", 5)
        with (
            pytest.raises(
                TimeoutError,
                match="Timed out waiting for 'sqlendpointid' for MirroredAzureDatabricksCatalog 'Catalog' after 5",
            ) as exc_info,
        ):
            MirroredAzureDatabricksCatalogPublisher(ws).wait_for_async_attributes(
                "Catalog", SimpleNamespace(guid="guid-1"), ["sqlendpointid"]
            )

        assert "provisioning failed" not in str(exc_info.value)
        assert endpoint.invoke.call_count == 1

    def test_raises_on_failed_provisioning(self):
        """Raise a publish-status error when provisioning explicitly fails."""
        endpoint = MagicMock()
        endpoint.invoke.return_value = _lakehouse_response(provisioning_status="Failed")
        ws = self._fake_ws(endpoint)

        with pytest.raises(FailedPublishedItemStatusError):
            FabricWorkspace._wait_for_item_attribute_provisioning(ws, "Lakehouse", "guid-1", "LH", "sqlendpoint")

    def test_noop_for_empty_guid(self):
        """Skip provisioning checks when the item has no GUID."""
        endpoint = MagicMock()
        ws = self._fake_ws(endpoint)

        FabricWorkspace._wait_for_item_attribute_provisioning(ws, "Lakehouse", "", "LH", "sqlendpoint")

        endpoint.invoke.assert_not_called()

    def test_noop_for_unmapped_attribute(self):
        """Skip provisioning checks for attributes without an async-property mapping."""
        endpoint = MagicMock()
        ws = self._fake_ws(endpoint)

        # Notebook has no async-provisioned attribute mapping
        FabricWorkspace._wait_for_item_attribute_provisioning(ws, "Notebook", "guid-1", "NB", "sqlendpoint")

        endpoint.invoke.assert_not_called()


# =============================================================================
# Bulk Publish Item Definition Options (allowPurgeData) Tests
# =============================================================================


@pytest.mark.usefixtures("bulk_publish_flags")
class TestBulkPublishPurgeData:
    """Tests for the enable_purge_data feature flag in the bulk publish path."""

    def _make_model(self, temp_workspace_dir, mock_endpoint):
        create_test_item_dir(temp_workspace_dir, None, "TestModel", "SemanticModel", "sm-id-001")
        set_bulk_response(
            mock_endpoint,
            [
                {
                    "itemType": "SemanticModel",
                    "itemDisplayName": "TestModel",
                    "itemId": "sm-guid-001",
                    "operationType": "Update",
                },
            ],
        )
        return capture_bulk_bodies(mock_endpoint)

    def test_purge_data_flag_adds_item_options_by_logical_id(self, mock_endpoint, temp_workspace_dir):
        """With ENABLE_PURGE_DATA set, bulk body carries per-item allowPurgeData keyed by logicalId."""
        bodies = self._make_model(temp_workspace_dir, mock_endpoint)

        with (
            extra_flags(FeatureFlag.ENABLE_PURGE_DATA),
            patched_workspace(mock_endpoint, temp_workspace_dir, item_type_in_scope=["SemanticModel"]) as workspace,
        ):
            publish.publish_all_items(workspace)

        assert len(bodies) == 1
        options = bodies[0]["options"]
        assert options["allowPairingByName"] is True
        assert options["itemOptionsByLogicalId"] == [{"logicalId": "sm-id-001", "options": {"allowPurgeData": True}}]

    def test_no_purge_data_flag_omits_item_options_by_logical_id(self, mock_endpoint, temp_workspace_dir):
        """Without ENABLE_PURGE_DATA, bulk body has no itemOptionsByLogicalId key (unchanged from today)."""
        bodies = self._make_model(temp_workspace_dir, mock_endpoint)

        with patched_workspace(mock_endpoint, temp_workspace_dir, item_type_in_scope=["SemanticModel"]) as workspace:
            publish.publish_all_items(workspace)

        assert len(bodies) == 1
        options = bodies[0]["options"]
        assert options == {"allowPairingByName": True}
        assert "itemOptionsByLogicalId" not in options


@pytest.mark.usefixtures("bulk_publish_flags")
def test_appbackend_bulk_publish_payload(mock_endpoint, temp_workspace_dir):
    """Bulk mode stages AppBackend after the SemanticModel its connector references and keeps ZIP parts intact."""
    model_id = "cccccccc-cccc-4ccc-8ccc-cccccccccccc"
    app_id = "dddddddd-dddd-4ddd-8ddd-dddddddddddd"
    create_test_item_dir(temp_workspace_dir, None, "Sales", "SemanticModel", "22222222-2222-2222-2222-222222222222")
    app_dir = create_test_item_dir(
        temp_workspace_dir, None, "SalesApp", "AppBackend", "11111111-1111-1111-1111-111111111111"
    )
    (app_dir / "dummy.txt").unlink()
    (app_dir / "rayfin.yml").write_text(
        "connectors:\n  salesmodel:\n    config:\n      itemId: bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb\n",
        encoding="utf-8",
    )
    (app_dir / "frontend").mkdir()
    zip_buffer = io.BytesIO()
    with zipfile.ZipFile(zip_buffer, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("index.html", "<html></html>")
    (app_dir / "frontend" / "static-app.zip").write_bytes(zip_buffer.getvalue())
    create_parameter_file(
        temp_workspace_dir,
        "key_value_replace:\n"
        '  - find_key: "$.connectors.salesmodel.config.itemId"\n'
        "    item_type: AppBackend\n"
        "    replace_value:\n"
        '      PPE: "$items.SemanticModel.Sales.$id"\n',
    )

    deployed = []
    bodies = []
    guids = {"SemanticModel": model_id, "AppBackend": app_id}
    original_invoke = mock_endpoint.invoke.side_effect

    def invoke(method, url, **kwargs):
        if method == "GET" and url.endswith("/items"):
            return {"body": {"value": list(deployed)}}
        if method == "POST" and "bulkImportDefinitions" in url:
            bodies.append(kwargs["body"])
            details = []
            for item_folder in sorted({p["path"].split("/")[1] for p in kwargs["body"]["definitionParts"]}):
                name, item_type = item_folder.rsplit(".", 1)
                deployed.append({"id": guids[item_type], "type": item_type, "displayName": name, "description": ""})
                details.append({
                    "itemType": item_type,
                    "itemDisplayName": name,
                    "itemId": guids[item_type],
                    "operationType": "Create",
                })
            return {"body": {"importItemDefinitionsDetails": details}}
        return original_invoke(method, url, **kwargs)

    mock_endpoint.invoke.side_effect = invoke

    with (
        patch("fabric_cicd.fabric_workspace.FabricEndpoint", return_value=mock_endpoint),
        patch.object(
            FabricWorkspace, "_refresh_deployed_folders", new=lambda self: setattr(self, "deployed_folders", {})
        ),
    ):
        workspace = FabricWorkspace(
            workspace_id=VALID_WORKSPACE_ID,
            repository_directory=str(temp_workspace_dir),
            item_type_in_scope=["SemanticModel", "AppBackend"],
            environment="PPE",
            token_credential=DummyTokenCredential(),
        )
        with patch.object(workspace, "_publish_item") as standard_publish:
            publish.publish_all_items(workspace)

        assert workspace.bulk_publish_enabled is True
        standard_publish.assert_not_called()
        assert workspace.repository_items["AppBackend"]["SalesApp"].guid == app_id

    assert len(bodies) == 2
    assert get_bulk_part_names(bodies[0]) == {"Sales"}
    assert {p["path"] for p in bodies[1]["definitionParts"]} == {
        "/SalesApp.AppBackend/.platform",
        "/SalesApp.AppBackend/rayfin.yml",
        "/SalesApp.AppBackend/frontend/static-app.zip",
    }
    assert f"itemId: {model_id}" in get_bulk_part_content(bodies[1], "/rayfin.yml")
    zip_part = next(p for p in bodies[1]["definitionParts"] if p["path"].endswith("/static-app.zip"))
    assert base64.b64decode(zip_part["payload"]) == zip_buffer.getvalue()


@pytest.mark.usefixtures("bulk_publish_flags")
class TestBulkPublishDeploymentPlan:
    """Tests for explicit deployment plan selection through the public API."""

    @pytest.mark.parametrize("has_publishable_libraries", [True, False])
    @pytest.mark.parametrize(
        ("library_group", "environment", "expected_value_set"),
        [
            ("absent", "PROD", "PROD"),
            ("explicit", "PROD", "PPE"),
            ("fallback", "PROD", "PROD"),
            ("absent", "UNKNOWN", "Default value set"),
            ("no-plan", "PROD", "PROD"),
        ],
    )
    def test_library_definitions_and_activation_across_plan_publishes(
        self,
        mock_endpoint,
        temp_workspace_dir,
        has_publishable_libraries,
        library_group,
        environment,
        expected_value_set,
    ):
        """Verify activation order and single-pass replacement in each payload, with and without a plan."""
        library_dir = create_test_item_dir(
            temp_workspace_dir, None, "Vars", ItemType.VARIABLE_LIBRARY.value, "library-id"
        )
        (library_dir / "variables.json").write_text(
            '{"variables": [{"name": "endpoint", "type": "String", "value": "api"}]}', encoding="utf-8"
        )
        (library_dir / "settings.json").write_text('{"valueSetsOrder": ["DEV", "STAGE", "PPE"]}', encoding="utf-8")
        excluded_dir = create_test_item_dir(
            temp_workspace_dir, None, "Excluded", ItemType.VARIABLE_LIBRARY.value, "excluded-id"
        )
        (excluded_dir / "settings.json").write_text('{"valueSetsOrder": ["PROD"]}', encoding="utf-8")
        notebook_dir = create_test_item_dir(
            temp_workspace_dir, None, "Consumer", ItemType.NOTEBOOK.value, "notebook-id"
        )
        (notebook_dir / "notebook-content.py").write_text(
            'from notebookutils import variableLibrary\nendpoint = variableLibrary.getLibrary("Vars").endpoint\n',
            encoding="utf-8",
        )
        plan_dir = create_test_item_dir(temp_workspace_dir, None, "Plan", ItemType.DEPLOYMENT_PLAN.value, "plan-id")
        plan_contents = """
groups:
  - name: Consumer
    logicalId: notebook-id
    postActions:
      - job:
          logicalId: notebook-id
"""
        if library_group in {"explicit", "fallback"}:
            plan_contents += "  - name: Vars\n    logicalId: library-id\n"
            if library_group == "explicit":
                plan_contents += "    options:\n      - ActiveValueSetName: PPE\n"
        (plan_dir / "plan.yml").write_text(plan_contents, encoding="utf-8")
        create_parameter_file(
            temp_workspace_dir,
            """
find_replace:
  - find_value: api
    item_type: VariableLibrary
    replace_value:
      PROD: api-prod
      UNKNOWN: api-prod
  - find_value: STAGE
    item_type: VariableLibrary
    replace_value:
      PROD: PROD
""",
        )
        bodies = []
        events = []
        active_value_set = "DEV"
        original_invoke = mock_endpoint.invoke.side_effect

        def invoke(method, url, **kwargs):
            """Capture publish payloads and verify the active value set when the plan request is submitted."""
            nonlocal active_value_set
            body = kwargs.get("body", {})
            if method == "GET" and url.endswith("/folders"):
                return {"header": {}, "body": {"value": []}}
            if method == "PATCH" and "/VariableLibraries/" in url:
                assert url.endswith("/VariableLibraries/library-guid")
                active_value_set = body["properties"]["activeValueSetName"]
                events.append("activate")
                return {"body": {}}
            if method == "POST" and "bulkImportDefinitions" in url:
                bodies.append(body)
                executes_plan = "deploymentPlan" in body["options"]
                events.append("execute" if executes_plan else "publish")
                if executes_plan and has_publishable_libraries:
                    assert active_value_set == expected_value_set
                details = (
                    [
                        {
                            "itemType": ItemType.VARIABLE_LIBRARY.value,
                            "itemDisplayName": "Vars",
                            "itemId": "library-guid",
                            "operationType": "Create",
                        }
                    ]
                    if "Vars" in get_bulk_part_names(body)
                    else []
                )
                return {"body": {"importItemDefinitionsDetails": details}}
            return original_invoke(method, url, **kwargs)

        mock_endpoint.invoke.side_effect = invoke
        has_plan = library_group != "no-plan"
        with patch("fabric_cicd.fabric_workspace.FabricEndpoint", return_value=mock_endpoint):
            workspace = FabricWorkspace(
                workspace_id=VALID_WORKSPACE_ID,
                repository_directory=str(temp_workspace_dir),
                item_type_in_scope=[
                    ItemType.VARIABLE_LIBRARY.value,
                    ItemType.NOTEBOOK.value,
                    ItemType.DEPLOYMENT_PLAN.value,
                ],
                environment=environment,
                token_credential=DummyTokenCredential(),
            )
            publish.publish_all_items(
                workspace,
                deployment_plan="Plan" if has_plan else None,
                item_name_exclude_regex="^Excluded$" if has_publishable_libraries else "^(Excluded|Vars)$",
            )

        if has_publishable_libraries:
            assert events == (["publish", "activate", "execute"] if has_plan else ["publish", "activate"])
            assert len(bodies) == (2 if has_plan else 1)
            for body in bodies:
                contents = get_bulk_part_content(body, "/Vars.VariableLibrary/variables.json")
                definition = json.loads(contents)
                assert definition["variables"][0]["value"] == "api-prod"
                assert "api-prod-prod" not in contents
            assert workspace.repository_items[ItemType.VARIABLE_LIBRARY.value]["Vars"].guid == "library-guid"
            assert active_value_set == expected_value_set
            if has_plan:
                assert get_bulk_part_names(bodies[0]) == {"Vars"}
                assert "deploymentPlan" not in bodies[0]["options"]
        else:
            assert events == (["execute"] if has_plan else ["publish"])
            assert len(bodies) == 1
            assert "Vars" not in get_bulk_part_names(bodies[0])
        assert all("Excluded" not in get_bulk_part_names(body) for body in bodies)
        assert get_bulk_part_names(bodies[-1]) == (
            {"Vars", "Consumer", "Plan"} if has_publishable_libraries else {"Consumer", "Plan"}
        )
        if has_plan:
            assert bodies[-1]["options"]["deploymentPlan"] == {"logicalId": "plan-id", "referenceType": "ByLogicalId"}

    @pytest.mark.parametrize("plan_name", [None, "Missing", "Plan"], ids=["empty", "missing", "selected"])
    def test_resolves_plan_once(self, mock_endpoint, temp_workspace_dir, plan_name):
        """Resolve plan selection once per publish call, including absent and invalid selections."""
        if plan_name == "Plan":
            create_test_item_dir(temp_workspace_dir, None, "Plan", "DeploymentPlan", "plan-id")
        bodies = capture_bulk_bodies(mock_endpoint)
        expectation = (
            pytest.raises(InputError, match="must exist in the repository") if plan_name == "Missing" else nullcontext()
        )
        with (
            patched_workspace(mock_endpoint, temp_workspace_dir, item_type_in_scope=["DeploymentPlan"]) as ws,
            patch(
                "fabric_cicd._items._deploymentplans.set_deployment_plan", wraps=set_deployment_plan
            ) as mock_set_plan,
            expectation,
        ):
            publish.publish_all_items(ws, deployment_plan=plan_name)

        mock_set_plan.assert_called_once_with(ws)
        if plan_name == "Plan":
            assert len(bodies) == 1
            assert bodies[0]["options"]["deploymentPlan"] == {
                "logicalId": "plan-id",
                "referenceType": "ByLogicalId",
            }
        else:
            assert bodies == []

    @pytest.mark.parametrize("selection", ["out_of_scope", "filtered"])
    def test_applies_existing_plan_without_publishing_it(self, mock_endpoint, temp_workspace_dir, selection):
        """Execute an existing plan even when scope or filters exclude it from the publish payload."""
        create_test_item_dir(temp_workspace_dir, None, "Notebook", "Notebook", "notebook-id")
        create_test_item_dir(temp_workspace_dir, None, "Plan", "DeploymentPlan", "plan-id")
        target_plan = {
            "type": "DeploymentPlan",
            "displayName": "Plan",
            "description": "",
            "id": "target-item-id",
            "logicalId": None,
        }
        original_invoke = mock_endpoint.invoke.side_effect

        def invoke(method, url, **kwargs):
            if method == "GET" and url.endswith("/items"):
                return {"body": {"value": [target_plan]}}
            return original_invoke(method, url, **kwargs)

        mock_endpoint.invoke.side_effect = invoke
        bodies = capture_bulk_bodies(mock_endpoint)
        refresh_deployed_items = FabricWorkspace._refresh_deployed_items
        item_types = ["Notebook", "DeploymentPlan"] if selection == "filtered" else ["Notebook"]
        with (
            patched_workspace(mock_endpoint, temp_workspace_dir, item_type_in_scope=item_types) as ws,
            patch.object(ws, "_refresh_deployed_items", side_effect=lambda: refresh_deployed_items(ws)),
        ):
            publish.publish_all_items(
                ws, deployment_plan="Plan", item_name_exclude_regex="^Plan$" if selection == "filtered" else None
            )

        assert len(bodies) == 1
        assert get_bulk_part_names(bodies[0]) == {"Notebook"}
        assert bodies[0]["options"]["deploymentPlan"] == {
            "logicalId": "plan-id",
            "referenceType": "ByLogicalId",
        }

    def test_rejects_target_only_plan(self, mock_endpoint, temp_workspace_dir):
        """Reject plans present in the target workspace but missing from the repository."""
        create_test_item_dir(temp_workspace_dir, None, "Notebook", "Notebook", "notebook-id")
        bodies = capture_bulk_bodies(mock_endpoint)
        with (
            patched_workspace(mock_endpoint, temp_workspace_dir) as ws,
            patch.object(ws, "_refresh_deployed_items"),
        ):
            ws.deployed_items = {
                "DeploymentPlan": {
                    "Plan": Item("DeploymentPlan", "Plan", "", "target-item-id", logical_id="target-plan-id")
                }
            }
            with pytest.raises(InputError, match="must exist in the repository"):
                publish.publish_all_items(ws, deployment_plan="Plan")

        assert bodies == []

    def test_selects_plan_and_resets_selection_on_next_call(self, mock_endpoint, temp_workspace_dir):
        """Apply the named plan without retaining its selection for subsequent publish calls."""
        create_test_item_dir(temp_workspace_dir, None, "Plan", "DeploymentPlan", "plan-id")
        create_test_item_dir(temp_workspace_dir, None, "Other", "DeploymentPlan", "other-id")
        bodies = capture_bulk_bodies(mock_endpoint)

        with patched_workspace(mock_endpoint, temp_workspace_dir, item_type_in_scope=["DeploymentPlan"]) as ws:
            publish.publish_all_items(ws, deployment_plan="Other")
            publish.publish_all_items(ws)

        assert bodies[0]["options"] == {
            "allowPairingByName": True,
            "deploymentPlan": {"logicalId": "other-id", "referenceType": "ByLogicalId"},
        }
        assert bodies[1]["options"] == {"allowPairingByName": True}

    def test_rejects_missing_repository_plan(self, mock_endpoint, temp_workspace_dir):
        """Reject a missing repository plan before submitting a bulk request."""
        create_test_item_dir(temp_workspace_dir, None, "Plan", "DeploymentPlan", "plan-id")
        bodies = capture_bulk_bodies(mock_endpoint)

        with (
            patched_workspace(mock_endpoint, temp_workspace_dir, item_type_in_scope=["DeploymentPlan"]) as ws,
            pytest.raises(InputError, match="must exist in the repository"),
        ):
            publish.publish_all_items(ws, deployment_plan="Missing", item_name_exclude_regex="^Plan$")

        assert bodies == []

    @pytest.mark.parametrize("selection", ["out_of_scope", "filtered"])
    def test_sends_repository_only_plan_to_api(self, mock_endpoint, temp_workspace_dir, selection):
        """Submit a repository plan's logical ID even when the plan itself is not published."""
        create_test_item_dir(temp_workspace_dir, None, "Plan", "DeploymentPlan", "plan-id")
        create_test_item_dir(temp_workspace_dir, None, "Notebook", "Notebook", "notebook-id")
        bodies = capture_bulk_bodies(mock_endpoint)
        item_types = ["Notebook", "DeploymentPlan"] if selection == "filtered" else ["Notebook"]

        with patched_workspace(mock_endpoint, temp_workspace_dir, item_type_in_scope=item_types) as ws:
            publish.publish_all_items(
                ws, deployment_plan="Plan", item_name_exclude_regex="^Plan$" if selection == "filtered" else None
            )

        assert len(bodies) == 1
        assert get_bulk_part_names(bodies[0]) == {"Notebook"}
        assert bodies[0]["options"]["deploymentPlan"] == {"logicalId": "plan-id", "referenceType": "ByLogicalId"}

    @pytest.mark.parametrize(
        ("name", "message"),
        [
            ("", "non-empty string"),
            (" ", "non-empty string"),
            (123, "not of type string"),
            (False, "not of type string"),
        ],
    )
    def test_rejects_invalid_plan_name(self, mock_endpoint, temp_workspace_dir, name, message):
        """Reject blank and non-string plan names with the expected validation error."""
        with (
            patched_workspace(mock_endpoint, temp_workspace_dir) as ws,
            pytest.raises(InputError, match=message),
        ):
            publish.publish_all_items(ws, deployment_plan=name)

    def test_rejects_standard_publishing(self, mock_endpoint, temp_workspace_dir):
        """Reject plan execution in standard mode before publishing items or folders."""
        bodies = capture_bulk_bodies(mock_endpoint)
        with (
            extra_flags(),
            patched_workspace(mock_endpoint, temp_workspace_dir) as ws,
            patch.object(ws, "_publish_item") as mock_publish,
            patch.object(ws, "_publish_folders") as mock_publish_folders,
        ):
            constants.FEATURE_FLAG.discard(FeatureFlag.ENABLE_BULK_PUBLISH.value)
            with pytest.raises(InputError, match="requires bulk publishing"):
                publish.publish_all_items(ws, deployment_plan="Plan")

        mock_publish.assert_not_called()
        mock_publish_folders.assert_not_called()
        assert bodies == []

    @pytest.mark.parametrize("reason", ["unsupported_type", "unfiltered_variable"])
    def test_rejects_plan_when_bulk_falls_back_to_standard(self, mock_endpoint, temp_workspace_dir, reason):
        """Reject plan execution when bulk restrictions force a fallback to standard publishing."""
        item_type = "Warehouse" if reason == "unsupported_type" else "Notebook"
        create_test_item_dir(temp_workspace_dir, None, "TestItem", item_type, "item-id")
        if reason == "unfiltered_variable":
            create_parameter_file(
                temp_workspace_dir,
                'find_replace:\n  - find_value: "some-id"\n    replace_value:\n      PPE: "$items.Notebook.TestItem.$id"\n',
            )
        bodies = capture_bulk_bodies(mock_endpoint)

        with (
            patched_workspace(
                mock_endpoint, temp_workspace_dir, item_type_in_scope=[item_type], environment="PPE"
            ) as ws,
            patch.object(ws, "_publish_item") as mock_publish,
            patch.object(ws, "_publish_folders") as mock_publish_folders,
            pytest.raises(InputError, match="requires bulk publishing"),
        ):
            publish.publish_all_items(ws, deployment_plan="Plan")

        assert ws.bulk_publish_enabled is False
        assert ws.deployment_plan is None
        mock_publish.assert_not_called()
        mock_publish_folders.assert_not_called()
        assert bodies == []

    def test_rejects_multiple_batches_before_publishing(self, mock_endpoint, temp_workspace_dir):
        """Reject plans requiring multiple bulk batches before sending any publish request."""
        create_test_item_dir(temp_workspace_dir, None, "Plan", "DeploymentPlan", "plan-id")
        bodies = capture_bulk_bodies(mock_endpoint)
        with (
            patched_workspace(mock_endpoint, temp_workspace_dir, item_type_in_scope=["DeploymentPlan"]) as ws,
            patch(
                "fabric_cicd._items._bulk_publish_utils.compute_publish_batches",
                return_value=[[], []],
            ),
            pytest.raises(InputError, match="Cannot apply 'Plan' deployment plan across multiple bulk publish batches"),
        ):
            publish.publish_all_items(ws, deployment_plan="Plan")

        assert bodies == []
