# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Tests that the Environment publish-state checks only look at the Environments selected for publishing."""

import json
from contextlib import contextmanager
from pathlib import Path
from typing import Optional
from unittest.mock import patch

import pytest
from fixtures.credentials import DummyTokenCredential

import fabric_cicd.publish as publish
from fabric_cicd import constants
from fabric_cicd.constants import FeatureFlag
from fabric_cicd.fabric_workspace import FabricWorkspace

WORKSPACE_ID = "12345678-1234-5678-abcd-1234567890ab"


class FakeFabric:
    """Fake Fabric API that reports a fixed publish state for each Environment."""

    def __init__(self, states: dict[str, str]):
        self.states = states
        self.submitted: list[str] = []
        self.guid_to_name: dict[str, str] = {}

    def invoke(self, method, url, **kwargs):
        body = kwargs.get("body") or {}
        if method == "POST" and "bulkImportDefinitions" in url:
            details = []
            for name in sorted(_bulk_item_names(body)):
                guid = f"guid-{name}"
                self.guid_to_name[guid] = name
                details.append({
                    "itemType": "Environment",
                    "itemDisplayName": name,
                    "itemId": guid,
                    "operationType": "Create",
                })
            return {"body": {"importItemDefinitionsDetails": details}}
        if method == "POST" and url.endswith("/items"):
            name = body["displayName"]
            guid = f"guid-{name}"
            self.guid_to_name[guid] = name
            return {"body": {"id": guid}}
        if method == "POST" and url.endswith("/folders"):
            return {"body": {"id": "folder-id"}}
        if method == "POST" and "/staging/publish" in url:
            guid = url.split("/environments/")[1].split("/")[0]
            self.submitted.append(self.guid_to_name[guid])
            return {"body": {}, "status_code": 202}
        if method == "GET" and url.endswith("/environments/"):
            value = [
                {"displayName": name, "properties": {"publishDetails": {"state": state}}}
                for name, state in self.states.items()
            ]
            return {"body": {"value": value}}
        return {"body": {"value": [], "capacityId": "capacity-id"}}


def _bulk_item_names(body: dict) -> set[str]:
    names = set()
    for part in body.get("definitionParts", []):
        segments = [s for s in part["path"].split("/") if s]
        if len(segments) >= 2:
            names.add(segments[-2].rsplit(".", 1)[0])
    return names


def _add_environment(root: Path, name: str, logical_id: str, folder: Optional[str] = None) -> None:
    item_dir = root / folder / f"{name}.Environment" if folder else root / f"{name}.Environment"
    item_dir.mkdir(parents=True)
    platform = {
        "metadata": {"type": "Environment", "displayName": name},
        "config": {"version": "2.0", "logicalId": logical_id},
    }
    (item_dir / ".platform").write_text(json.dumps(platform), encoding="utf-8")
    setting_dir = item_dir / "Setting"
    setting_dir.mkdir()
    (setting_dir / "Sparkcompute.yml").write_text("driver_cores: 4\n", encoding="utf-8")


@contextmanager
def _feature_flags(bulk: bool):
    original = constants.FEATURE_FLAG.copy()
    constants.FEATURE_FLAG.update({
        FeatureFlag.ENABLE_EXPERIMENTAL_FEATURES.value,
        FeatureFlag.ENABLE_ITEMS_TO_INCLUDE.value,
        FeatureFlag.ENABLE_EXCLUDE_FOLDER.value,
        FeatureFlag.ENABLE_INCLUDE_FOLDER.value,
    })
    if bulk:
        constants.FEATURE_FLAG.add(FeatureFlag.ENABLE_BULK_PUBLISH.value)
    try:
        yield
    finally:
        constants.FEATURE_FLAG.clear()
        constants.FEATURE_FLAG.update(original)


def _publish(root: Path, fabric: FakeFabric, bulk: bool, **filters) -> FabricWorkspace:
    with (
        _feature_flags(bulk),
        patch("fabric_cicd.fabric_workspace.FabricEndpoint", return_value=fabric),
        patch.object(FabricWorkspace, "_refresh_deployed_items", new=lambda self: setattr(self, "deployed_items", {})),
        patch.object(
            FabricWorkspace, "_refresh_deployed_folders", new=lambda self: setattr(self, "deployed_folders", {})
        ),
    ):
        workspace = FabricWorkspace(
            workspace_id=WORKSPACE_ID,
            repository_directory=str(root),
            item_type_in_scope=["Environment"],
            token_credential=DummyTokenCredential(),
        )
        try:
            publish.publish_all_items(workspace, **filters)
        finally:
            assert workspace.bulk_publish_enabled is bulk
    return workspace


MODES = [pytest.param(False, id="standard"), pytest.param(True, id="bulk")]


@pytest.mark.parametrize("bulk", MODES)
def test_name_regex_that_does_not_exclude_keeps_environment_checked(tmp_path, bulk):
    """item_name_exclude_regex matches from the start of the name, so 'Test' does not exclude 'LoadTest'."""
    _add_environment(tmp_path, "LoadTest", "00000000-0000-0000-0000-000000000001")
    fabric = FakeFabric({"LoadTest": "Failed"})

    with pytest.raises(Exception, match="Publish failed for Environment 'LoadTest'"):
        _publish(tmp_path, fabric, bulk, item_name_exclude_regex="Test")

    assert fabric.submitted == ["LoadTest"]


@pytest.mark.parametrize("bulk", MODES)
def test_items_to_include_with_other_letter_case_keeps_environment_checked(tmp_path, bulk):
    """items_to_include ignores letter case, so the publish check must too."""
    _add_environment(tmp_path, "LoadTest", "00000000-0000-0000-0000-000000000001")
    fabric = FakeFabric({"LoadTest": "Failed"})

    with pytest.raises(Exception, match="Publish failed for Environment 'LoadTest'"):
        _publish(tmp_path, fabric, bulk, items_to_include=["loadtest.Environment"])

    assert fabric.submitted == ["LoadTest"]


@pytest.mark.parametrize("bulk", MODES)
@pytest.mark.parametrize(
    "filters",
    [
        pytest.param({"folder_path_exclude_regex": "^/legacy"}, id="folder-exclude"),
        pytest.param({"folder_path_to_include": ["/current"]}, id="folder-include"),
        pytest.param({"item_name_exclude_regex": "^OldEnv$"}, id="name-exclude"),
        pytest.param({"items_to_include": ["NewEnv.Environment"]}, id="items-to-include"),
    ],
)
def test_filtered_out_environment_with_stale_failure_is_not_checked(tmp_path, bulk, filters):
    """A filtered-out Environment's old failed publish must not fail a run that published another Environment."""
    _add_environment(tmp_path, "NewEnv", "00000000-0000-0000-0000-000000000001", folder="current")
    _add_environment(tmp_path, "OldEnv", "00000000-0000-0000-0000-000000000002", folder="legacy")
    fabric = FakeFabric({"NewEnv": "Success", "OldEnv": "Failed"})

    workspace = _publish(tmp_path, fabric, bulk, **filters)

    assert fabric.submitted == ["NewEnv"]
    assert workspace.repository_items["Environment"]["OldEnv"].skip_publish is True


@pytest.mark.parametrize("bulk", MODES)
def test_published_environment_failure_is_reported_next_to_filtered_one(tmp_path, bulk):
    """The selected Environment's failure is still raised when a filtered-out one also has a failure."""
    _add_environment(tmp_path, "NewEnv", "00000000-0000-0000-0000-000000000001", folder="current")
    _add_environment(tmp_path, "OldEnv", "00000000-0000-0000-0000-000000000002", folder="legacy")
    fabric = FakeFabric({"OldEnv": "Failed", "NewEnv": "Failed"})

    with pytest.raises(Exception, match="Publish failed for Environment 'NewEnv'"):
        _publish(tmp_path, fabric, bulk, folder_path_exclude_regex="^/legacy")

    assert fabric.submitted == ["NewEnv"]
