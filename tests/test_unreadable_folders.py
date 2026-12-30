# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Tests that a repository folder that cannot be read stops the deployment instead of being skipped."""

import errno
import json
import os
import shutil
from pathlib import Path
from unittest.mock import patch
from urllib.parse import urlsplit

import pytest
from fixtures.credentials import DummyTokenCredential

from fabric_cicd import constants, publish_all_items, unpublish_all_orphan_items
from fabric_cicd._common._exceptions import ParsingError
from fabric_cicd._common._item import Item
from fabric_cicd.constants import FeatureFlag
from fabric_cicd.fabric_workspace import FabricWorkspace

WORKSPACE_ID = "12345678-1234-5678-abcd-1234567890ab"
WORKSPACE_PATH = f"/v1/workspaces/{WORKSPACE_ID}"
NOTEBOOKS = ("Finance/Sales", "Finance/Budget", "Ops/Alerts")


class RecordingEndpoint:
    """Serves a workspace that already contains the notebooks and records every request that changes it."""

    def __init__(self):
        self.changes = []

    def invoke(self, method, url, **_kwargs):
        path = urlsplit(url).path
        if method != "GET":
            self.changes.append((method, path.removeprefix(WORKSPACE_PATH)))
            return {"header": {}, "body": {"id": "new-id"}, "status_code": 200}
        if path == WORKSPACE_PATH:
            return {"header": {}, "body": {"capacityId": "capacity-id"}}
        if path == f"{WORKSPACE_PATH}/items":
            names = [notebook.split("/")[1] for notebook in NOTEBOOKS]
            items = [{"type": "Notebook", "displayName": n, "description": "", "id": f"{n}-id"} for n in names]
            return {"header": {}, "body": {"value": items}}
        return {"header": {}, "body": {"value": []}}


@pytest.fixture
def repository(tmp_path):
    """Create a repository with the notebooks, one of which has a subfolder."""
    for notebook in NOTEBOOKS:
        item_path = tmp_path / f"{notebook}.Notebook"
        item_path.mkdir(parents=True)
        name = notebook.split("/")[1]
        metadata = {
            "metadata": {"type": "Notebook", "displayName": name},
            "config": {"logicalId": f"{name}-logical-id"},
        }
        (item_path / ".platform").write_text(json.dumps(metadata), encoding="utf-8")
        (item_path / "notebook-content.py").write_text("print('hello')", encoding="utf-8")
    resources = tmp_path / "Finance" / "Sales.Notebook" / "resources"
    resources.mkdir()
    (resources / "helper.py").write_text("print('helper')", encoding="utf-8")
    return tmp_path


@pytest.fixture
def endpoint():
    return RecordingEndpoint()


def create_workspace(repository, endpoint):
    with patch("fabric_cicd.fabric_workspace.FabricEndpoint", return_value=endpoint):
        return FabricWorkspace(
            workspace_id=WORKSPACE_ID,
            repository_directory=str(repository),
            item_type_in_scope=["Notebook"],
            token_credential=DummyTokenCredential(),
        )


@pytest.fixture
def workspace(repository, endpoint):
    return create_workspace(repository, endpoint)


@pytest.fixture
def make_unreadable(monkeypatch):
    """Return a function that makes os.walk treat a folder as one it cannot list."""

    def _make_unreadable(folder):
        real_walk = os.walk

        def walk(top, topdown=True, onerror=None, followlinks=False):
            for root, dirs, files in real_walk(top, topdown, onerror, followlinks):
                if Path(root) != folder:
                    yield root, dirs, files
                    continue
                # Same as os.walk: report the error if asked to, and otherwise skip the folder silently
                dirs.clear()
                if onerror is not None:
                    onerror(PermissionError(errno.EACCES, "Permission denied", root))

        monkeypatch.setattr(os, "walk", walk)

    return _make_unreadable


@pytest.fixture(params=["Finance", "Finance/Sales.Notebook", "Finance/Sales.Notebook/resources"])
def unreadable_folder(request, repository, make_unreadable):
    """Make a workspace folder, an item folder or a subfolder of an item unreadable."""
    folder = repository / request.param
    make_unreadable(folder)
    return folder


@pytest.mark.parametrize("folders_enabled", [True, False], ids=["folders", "no-folders"])
def test_publish_stops_without_changes(workspace, endpoint, unreadable_folder, folders_enabled, monkeypatch):
    """Publishing stops with an error that names the folder, and nothing in the workspace is changed."""
    flags = set() if folders_enabled else {FeatureFlag.DISABLE_WORKSPACE_FOLDER_PUBLISH.value}
    monkeypatch.setattr(constants, "FEATURE_FLAG", flags)

    with pytest.raises(ParsingError) as error:
        publish_all_items(workspace)

    assert f"'{unreadable_folder}'" in str(error.value)
    assert endpoint.changes == []


def test_unpublish_stops_without_changes(workspace, endpoint, unreadable_folder):
    """Unpublishing stops with an error that names the folder, and no deployed item is deleted."""
    with pytest.raises(ParsingError) as error:
        unpublish_all_orphan_items(workspace)

    assert f"'{unreadable_folder}'" in str(error.value)
    assert endpoint.changes == []


def test_unpublish_still_deletes_removed_item(workspace, endpoint, repository):
    """Control: an item that was really removed from the repository is still unpublished."""
    shutil.rmtree(repository / "Ops" / "Alerts.Notebook")

    unpublish_all_orphan_items(workspace)

    assert endpoint.changes == [("DELETE", "/items/Alerts-id")]


def test_refresh_repository_folders_raises(workspace, repository, make_unreadable):
    """The scan for workspace folders does not skip a folder that it cannot read."""
    make_unreadable(repository / "Finance")

    with pytest.raises(ParsingError, match=r"Unable to read folder .*Finance': Permission denied"):
        workspace._refresh_repository_folders()


def test_collect_item_files_raises(repository, make_unreadable):
    """An item is not published without the files of a subfolder that cannot be read."""
    item_path = repository / "Finance" / "Sales.Notebook"
    make_unreadable(item_path / "resources")
    item = Item("Notebook", "Sales", "", "", path=item_path)

    with pytest.raises(ParsingError, match=r"Unable to read folder .*resources': Permission denied"):
        item.collect_item_files()


def test_item_name_filter_raises_when_workspace_is_created(repository, endpoint, unreadable_folder, caplog):
    """The check of an item_name filter reports the folder, not that the item was not found."""
    (repository / "parameter.yml").write_text(
        """
find_replace:
    - find_value: "hello"
      replace_value:
          _ALL_: "goodbye"
      item_name: "Sales"
""",
        encoding="utf-8",
    )

    with pytest.raises(ParsingError) as error:
        create_workspace(repository, endpoint)

    assert f"'{unreadable_folder}'" in str(error.value)
    assert constants.PARAMETER_MSGS["invalid item name"].format("Sales") not in caplog.text
