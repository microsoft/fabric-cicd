# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Tests for shell-only and opt-in full definition Lakehouse publishing."""

import base64
import json
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from fixtures.credentials import DummyTokenCredential
from requests.exceptions import HTTPError

from fabric_cicd import append_feature_flag, constants, get_supported_feature_flags
from fabric_cicd._common._exceptions import ParameterFileError, PublishError
from fabric_cicd._common._item import Item
from fabric_cicd._items._lakehouse import LakehousePublisher
from fabric_cicd.constants import FeatureFlag, ItemType
from fabric_cicd.fabric_workspace import FabricWorkspace

VALID_WORKSPACE_ID = "12345678-1234-5678-abcd-1234567890ab"
LAKEHOUSE_NAME = "MyLakehouse"

PLATFORM = {
    "$schema": "https://developer.microsoft.com/json-schemas/fabric/gitIntegration/platformProperties/2.0.0/schema.json",
    "metadata": {"type": "Lakehouse", "displayName": LAKEHOUSE_NAME},
    "config": {"version": "2.0", "logicalId": "11111111-1111-1111-1111-111111111111"},
}

ALM_SETTINGS = {
    "version": "1.0.1",
    "objectTypes": [
        {
            "name": "Shortcuts",
            "state": "Enabled",
            "subObjectTypes": [
                {"name": "Shortcuts.OneLake", "state": "Enabled"},
                {"name": "Shortcuts.AdlsGen2", "state": "Enabled"},
            ],
        },
        {"name": "DataAccessRoles", "state": "Enabled"},
    ],
}

SHORTCUTS = [
    {
        "name": "MyShortcut",
        "path": "/Tables",
        "target": {
            "type": "OneLake",
            "oneLake": {
                "path": "Tables/source",
                "itemId": "00000000-0000-0000-0000-000000000000",
                "workspaceId": "00000000-0000-0000-0000-000000000000",
            },
        },
    }
]

DATA_ACCESS_ROLES = [
    {
        "name": "DefaultReader",
        "kind": "Policy",
        "decisionRules": [
            {
                "effect": "Permit",
                "permission": [
                    {"attributeName": "Action", "attributeValueIncludedIn": ["Read"]},
                    {"attributeName": "Path", "attributeValueIncludedIn": ["*"]},
                ],
            }
        ],
        "members": {
            "fabricItemMembers": [
                {
                    "itemAccess": ["ReadAll"],
                    "sourcePath": "00000000-0000-0000-0000-000000000000/00000000-0000-0000-0000-000000000000",
                }
            ]
        },
    }
]


@pytest.fixture
def mock_endpoint():
    """Mock FabricEndpoint capturing create, update definition, and metadata update calls."""
    mock = MagicMock()
    mock.calls = []

    def mock_invoke(method, url, body=None, **_kwargs):
        mock.calls.append({"method": method, "url": url, "body": body})
        if method == "POST" and url.endswith("/items"):
            return {"body": {"id": "new-lakehouse-guid"}}
        if method == "GET" and "/lakehouses/" in url:
            return {"body": {"properties": {"sqlEndpointProperties": {"provisioningStatus": "Success"}}}}
        if method == "GET" and url.endswith("/shortcuts"):
            return {"body": {"value": []}, "header": {}}
        return {"body": {}}

    mock.invoke.side_effect = mock_invoke
    return mock


@pytest.fixture
def workspace(mock_endpoint, tmp_path, monkeypatch):
    """Create a FabricWorkspace with mocked endpoint and no deployed items."""
    monkeypatch.setattr(constants, "FEATURE_FLAG", set())
    with (
        patch("fabric_cicd.fabric_workspace.FabricEndpoint", return_value=mock_endpoint),
        patch.object(FabricWorkspace, "_refresh_deployed_items", new=lambda self: setattr(self, "deployed_items", {})),
        patch.object(
            FabricWorkspace, "_refresh_deployed_folders", new=lambda self: setattr(self, "deployed_folders", {})
        ),
    ):
        ws = FabricWorkspace(
            workspace_id=VALID_WORKSPACE_ID,
            repository_directory=str(tmp_path),
            item_type_in_scope=[ItemType.LAKEHOUSE.value],
            token_credential=DummyTokenCredential(),
        )
        ws.deployed_items = {}
        ws.deployed_folders = {}
        yield ws


@pytest.fixture
def definition_workspace(workspace):
    """Opt in to full definitions through the public feature flag API."""
    append_feature_flag(FeatureFlag.ENABLE_LAKEHOUSE_DEFINITION_PUBLISH.value)
    return workspace


def _add_lakehouse(ws: FabricWorkspace, tmp_path: Path, files: dict, guid: str = "") -> Item:
    """Write the given files into a Lakehouse folder and register it in the workspace."""
    item_path = tmp_path / f"{LAKEHOUSE_NAME}.Lakehouse"
    item_path.mkdir(parents=True, exist_ok=True)
    for name, contents in files.items():
        (item_path / name).write_text(contents if isinstance(contents, str) else json.dumps(contents), encoding="utf-8")

    item = Item(
        type=ItemType.LAKEHOUSE.value,
        name=LAKEHOUSE_NAME,
        description="",
        guid=guid,
        logical_id=PLATFORM["config"]["logicalId"],
        path=item_path,
    )
    item.collect_item_files()
    ws.repository_items = {ItemType.LAKEHOUSE.value: {LAKEHOUSE_NAME: item}}
    return item


def _publish(ws: FabricWorkspace) -> None:
    item = ws.repository_items[ItemType.LAKEHOUSE.value][LAKEHOUSE_NAME]
    LakehousePublisher(ws).publish_one(LAKEHOUSE_NAME, item)


def _definition_call(mock_endpoint) -> dict:
    calls = [
        c
        for c in mock_endpoint.calls
        if c["method"] == "POST" and (c["url"].endswith("/items") or "updateDefinition" in c["url"])
    ]
    assert len(calls) == 1
    return calls[0]


def _parts(body: dict) -> dict:
    return {part["path"]: base64.b64decode(part["payload"]).decode("utf-8") for part in body["definition"]["parts"]}


@pytest.mark.parametrize("mode", ["standard", "standard-shell", "standard-nested", "bulk"])
def test_lakehouse_strict_shortcut_rule_validates_once_before_write(workspace, tmp_path, mock_endpoint, mode):
    constants.FEATURE_FLAG.add(FeatureFlag.ENABLE_SHORTCUT_PUBLISH.value)
    if mode in ("standard", "standard-nested"):
        constants.FEATURE_FLAG.add(FeatureFlag.ENABLE_LAKEHOUSE_DEFINITION_PUBLISH.value)
    workspace.bulk_publish_enabled = mode == "bulk"
    workspace.environment_parameter = {
        "key_value_replace": [
            {
                "find_key": "$[*].name",
                "replace_value": {"_ALL_": "$workspace.$id"},
                "match_policy": "strict",
                "item_name": LAKEHOUSE_NAME,
            }
        ]
    }
    shortcut_path = "shortcuts.metadata.json"
    if mode == "standard-nested":
        (tmp_path / f"{LAKEHOUSE_NAME}.Lakehouse" / "nested").mkdir(parents=True)
        shortcut_path = f"nested/{shortcut_path}"
    item = _add_lakehouse(
        workspace,
        tmp_path,
        {"lakehouse.metadata.json": {"defaultSchema": "dbo"}, shortcut_path: SHORTCUTS},
        guid="existing-guid",
    )
    publisher = LakehousePublisher(workspace)
    with patch("fabric_cicd._parameter._utils.extract_replace_value", return_value="renamed") as resolve:
        if mode == "bulk":
            workspace._publish_items([(item.name, item, publisher)])
        else:
            _publish(workspace)
        assert resolve.call_count == 1
        publisher.post_publish_all()
        assert resolve.call_count == 1
    shortcut_write = next(c for c in mock_endpoint.calls if c["method"] == "POST" and "/shortcuts?" in c["url"])
    assert shortcut_write["body"]["name"] == "renamed"


@pytest.mark.parametrize("bulk", [False, True], ids=["standard", "bulk"])
def test_lakehouse_strict_duplicate_blocks_first_write(workspace, tmp_path, mock_endpoint, bulk):
    constants.FEATURE_FLAG.update({
        FeatureFlag.ENABLE_SHORTCUT_PUBLISH.value,
        FeatureFlag.ENABLE_LAKEHOUSE_DEFINITION_PUBLISH.value,
    })
    workspace.bulk_publish_enabled = bulk
    workspace.environment_parameter = {
        "key_value_replace": [
            {
                "find_key": "$..name",
                "replace_value": {"_ALL_": "renamed"},
                "match_policy": "strict",
                "item_name": LAKEHOUSE_NAME,
            }
        ]
    }
    item = _add_lakehouse(
        workspace,
        tmp_path,
        {"lakehouse.metadata.json": {"name": "LH"}, "shortcuts.metadata.json": SHORTCUTS},
        guid="existing-guid",
    )
    original = [file.contents for file in item.item_files]
    publisher = LakehousePublisher(workspace)
    expected_error = r"found 2 matches.*Matching files:.*shortcuts\.metadata\.json"
    if bulk:
        with pytest.raises(ParameterFileError, match=expected_error):
            workspace._publish_items([(item.name, item, publisher)])
    else:
        with pytest.raises(PublishError) as exc_info:
            publisher.publish_all()
        [(name, error)] = exc_info.value.errors
        assert name == LAKEHOUSE_NAME
        assert isinstance(error, ParameterFileError)
        assert "found 2 matches" in str(error)
        assert "shortcuts.metadata.json (1)" in str(error)
    assert [file.contents for file in item.item_files] == original
    assert mock_endpoint.calls == []


def test_lakehouse_defers_lenient_shortcut_rule_after_last_strict_rule(workspace, tmp_path, mock_endpoint):
    constants.FEATURE_FLAG.add(FeatureFlag.ENABLE_SHORTCUT_PUBLISH.value)
    workspace.environment_parameter = {
        "key_value_replace": [
            {"find_key": "$[*].name", "replace_value": {"_ALL_": 17}, "match_policy": "strict"},
            {"find_key": "$[*].name", "replace_value": {"_ALL_": "$items.Lakehouse.MyLakehouse.$id"}},
        ]
    }
    item = _add_lakehouse(workspace, tmp_path, {"shortcuts.metadata.json": SHORTCUTS})
    with patch("fabric_cicd._parameter._utils.extract_replace_value", side_effect=lambda *_: item.guid) as resolve:
        _publish(workspace)
        resolve.assert_not_called()
        LakehousePublisher(workspace).post_publish_all()
        resolve.assert_called_once()
    shortcut_write = next(c for c in mock_endpoint.calls if c["method"] == "POST" and "/shortcuts?" in c["url"])
    assert shortcut_write["body"]["name"] == "new-lakehouse-guid"


def test_lakehouse_deploys_dynamic_shortcut_dependency_before_strict_validation(workspace, tmp_path, mock_endpoint):
    constants.FEATURE_FLAG.add(FeatureFlag.ENABLE_SHORTCUT_PUBLISH.value)
    dependency = "$items.Lakehouse.Source.$id"
    workspace.environment_parameter = {
        "key_value_replace": [
            {"find_key": "$[*].name", "replace_value": {"_ALL_": dependency}},
            {
                "find_key": "$[?(@.name == 'deployed-id')].path",
                "replace_value": {"_ALL_": "/Files"},
                "match_policy": "strict",
            },
        ]
    }
    item = _add_lakehouse(workspace, tmp_path, {"shortcuts.metadata.json": SHORTCUTS}, guid="existing-guid")
    original = item.item_files[0].contents
    workspace.workspace_items = {"Lakehouse": {}}
    with patch.object(workspace, "_refresh_deployed_items"):
        with pytest.raises(PublishError) as exc_info:
            LakehousePublisher(workspace).publish_all()
        assert "not found as a deployed Lakehouse" in str(exc_info.value.errors[0][1])
        assert mock_endpoint.calls == []
        assert item.item_files[0].contents == original


def test_lakehouse_definition_publish_flag_is_supported():
    """Expose the standard publishing opt-in through the public supported-feature list."""
    assert FeatureFlag.ENABLE_LAKEHOUSE_DEFINITION_PUBLISH.value in get_supported_feature_flags()


@pytest.mark.parametrize("deployed", [False, True], ids=["create", "update"])
@pytest.mark.parametrize("metadata", [None, {}, {"defaultSchema": "dbo"}], ids=["missing", "empty", "schemas"])
def test_default_publishing_is_shell_only(workspace, mock_endpoint, tmp_path, metadata, deployed):
    """Without the flag, definitions are ignored and schema-enabled creation is preserved."""
    files = {
        ".platform": PLATFORM,
        "alm.settings.json": "{not json",
        "data-access-roles.json": DATA_ACCESS_ROLES,
        "shortcuts.metadata.json": SHORTCUTS,
    }
    if metadata is not None:
        files["lakehouse.metadata.json"] = metadata
    item = _add_lakehouse(workspace, tmp_path, files, guid="existing-guid" if deployed else "")

    _publish(workspace)

    writes = [c for c in mock_endpoint.calls if c["method"] in {"POST", "PATCH"}]
    assert len(writes) == 1
    call = writes[0]
    expected_body = {"displayName": LAKEHOUSE_NAME, "description": ""}
    if deployed:
        assert call["method"] == "PATCH"
        assert call["url"].endswith("/items/existing-guid")
    else:
        assert call["method"] == "POST"
        assert call["url"].endswith("/items")
        expected_body.update({"type": ItemType.LAKEHOUSE.value, "folderId": ""})
        if metadata and "defaultSchema" in metadata:
            expected_body["creationPayload"] = {"enableSchemas": True}
        assert item.guid == "new-lakehouse-guid"
    assert call["body"] == expected_body
    assert any(c["method"] == "GET" and "/lakehouses/" in c["url"] for c in mock_endpoint.calls)


def test_create_sends_full_definition_without_creation_payload(definition_workspace, mock_endpoint, tmp_path):
    """New lakehouses are created with a definition; schemas are driven by lakehouse.metadata.json."""
    _add_lakehouse(
        definition_workspace,
        tmp_path,
        {
            ".platform": PLATFORM,
            "lakehouse.metadata.json": {"defaultSchema": "dbo"},
            "alm.settings.json": ALM_SETTINGS,
            "shortcuts.metadata.json": SHORTCUTS,
            "data-access-roles.json": DATA_ACCESS_ROLES,
        },
    )

    _publish(definition_workspace)

    call = _definition_call(mock_endpoint)
    assert call["url"].endswith("/items")
    assert "creationPayload" not in call["body"]
    parts = _parts(call["body"])
    assert set(parts) == {".platform", "lakehouse.metadata.json", "alm.settings.json", "data-access-roles.json"}
    assert json.loads(parts["lakehouse.metadata.json"]) == {"defaultSchema": "dbo"}
    assert json.loads(parts["data-access-roles.json"]) == DATA_ACCESS_ROLES
    assert definition_workspace.repository_items[ItemType.LAKEHOUSE.value][LAKEHOUSE_NAME].guid == "new-lakehouse-guid"


def test_update_uses_update_definition(definition_workspace, mock_endpoint, tmp_path):
    """Deployed lakehouses are updated via updateDefinition instead of a metadata-only PATCH."""
    _add_lakehouse(
        definition_workspace,
        tmp_path,
        {".platform": PLATFORM, "lakehouse.metadata.json": {}, "shortcuts.metadata.json": SHORTCUTS},
        guid="existing-guid",
    )

    _publish(definition_workspace)

    call = _definition_call(mock_endpoint)
    assert call["url"].endswith("/items/existing-guid/updateDefinition?updateMetadata=True")
    assert not any(c["method"] == "PATCH" for c in mock_endpoint.calls)
    assert "shortcuts.metadata.json" not in _parts(call["body"])


@pytest.mark.parametrize("deployed", [False, True], ids=["create", "update"])
@pytest.mark.parametrize(
    "alm_settings",
    [
        None,
        json.dumps(ALM_SETTINGS),
        json.dumps(ALM_SETTINGS).replace("Enabled", "Disabled"),
        json.dumps({"version": "1.0.1", "objectTypes": [{"name": "DataAccessRoles", "state": "Disabled"}]}),
    ],
    ids=["missing", "enabled", "disabled", "no-shortcuts-entry"],
)
def test_definition_preserves_repository_parts(definition_workspace, mock_endpoint, tmp_path, deployed, alm_settings):
    """Definition publishing forwards repository contents unchanged except for excluded shortcut metadata."""
    files = {
        ".platform": PLATFORM,
        "lakehouse.metadata.json": {},
        "data-access-roles.json": DATA_ACCESS_ROLES,
        "shortcuts.metadata.json": SHORTCUTS,
    }
    if alm_settings is not None:
        files["alm.settings.json"] = alm_settings
    _add_lakehouse(
        definition_workspace,
        tmp_path,
        files,
        guid="existing-guid" if deployed else "",
    )

    _publish(definition_workspace)

    parts = _parts(_definition_call(mock_endpoint)["body"])
    assert parts == {
        name: contents if isinstance(contents, str) else json.dumps(contents)
        for name, contents in files.items()
        if name != "shortcuts.metadata.json"
    }


@pytest.mark.parametrize("deployed", [False, True], ids=["create", "update"])
def test_alm_settings_preserve_parameter_replacements(definition_workspace, mock_endpoint, tmp_path, deployed):
    """Parameterized ALM settings are published without forced shortcut-state overrides."""
    definition_workspace.environment = "TEST"
    definition_workspace.environment_parameter = {
        "find_replace": [{"find_value": "Disabled", "replace_value": {"TEST": "Enabled"}}]
    }
    _add_lakehouse(
        definition_workspace,
        tmp_path,
        {
            ".platform": PLATFORM,
            "lakehouse.metadata.json": {},
            "alm.settings.json": json.dumps(ALM_SETTINGS).replace("Enabled", "Disabled"),
            "shortcuts.metadata.json": SHORTCUTS,
            "data-access-roles.json": DATA_ACCESS_ROLES,
        },
        guid="existing-guid" if deployed else "",
    )

    _publish(definition_workspace)

    parts = _parts(_definition_call(mock_endpoint)["body"])
    alm = json.loads(parts["alm.settings.json"])
    object_types = {obj["name"]: obj for obj in alm["objectTypes"]}
    assert object_types["DataAccessRoles"]["state"] == "Enabled"
    assert object_types["Shortcuts"]["state"] == "Enabled"
    assert all(sub["state"] == "Enabled" for sub in object_types["Shortcuts"]["subObjectTypes"])
    assert "shortcuts.metadata.json" not in parts
    assert FeatureFlag.ENABLE_SHORTCUT_PUBLISH.value not in constants.FEATURE_FLAG


@pytest.mark.parametrize("deployed", [False, True], ids=["create", "update"])
def test_missing_metadata_api_error_propagates(definition_workspace, mock_endpoint, tmp_path, deployed):
    """Missing metadata is sent as-is, leaving validation and failure reporting to Fabric."""
    _add_lakehouse(
        definition_workspace,
        tmp_path,
        {".platform": PLATFORM, "shortcuts.metadata.json": SHORTCUTS},
        guid="existing-guid" if deployed else "",
    )

    original_invoke = mock_endpoint.invoke.side_effect

    def reject_missing_metadata(method, url, **kwargs):
        response = original_invoke(method, url, **kwargs)
        if method == "POST":
            msg = "Missing required lakehouse.metadata.json"
            raise HTTPError(msg)
        return response

    mock_endpoint.invoke.side_effect = reject_missing_metadata
    with pytest.raises(HTTPError, match=r"Missing required lakehouse\.metadata\.json"):
        _publish(definition_workspace)

    parts = _parts(_definition_call(mock_endpoint)["body"])
    assert set(parts) == {".platform"}
    assert not any(c["method"] == "GET" and "/lakehouses/" in c["url"] for c in mock_endpoint.calls)


@pytest.mark.parametrize("definition_enabled", [False, True], ids=["shell", "definition"])
def test_skipped_lakehouse_does_not_check_sql_endpoint(workspace, mock_endpoint, tmp_path, definition_enabled):
    """Both publish modes check provisioning after publishing but leave filtered items untouched."""
    if definition_enabled:
        append_feature_flag(FeatureFlag.ENABLE_LAKEHOUSE_DEFINITION_PUBLISH.value)
    item = _add_lakehouse(workspace, tmp_path, {".platform": PLATFORM, "lakehouse.metadata.json": {}})

    _publish(workspace)
    assert any(c["method"] == "GET" and "/lakehouses/" in c["url"] for c in mock_endpoint.calls)

    mock_endpoint.calls.clear()
    item.skip_publish = True
    with patch.object(FabricWorkspace, "_apply_publish_filters", return_value=True):
        _publish(workspace)
    assert mock_endpoint.calls == []
