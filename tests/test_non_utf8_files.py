# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Tests that a text file that is not UTF-8 stops the deployment when it is used, and only then."""

import json
from unittest.mock import patch

import pytest
from fixtures.credentials import DummyTokenCredential

from fabric_cicd import constants, publish_all_items
from fabric_cicd._common._exceptions import FileTypeError, PublishError
from fabric_cicd._items._bulk_publish_utils import build_logical_id_links
from fabric_cicd.constants import FeatureFlag
from fabric_cicd.fabric_workspace import FabricWorkspace

WORKSPACE_ID = "12345678-1234-5678-abcd-1234567890ab"
LAKEHOUSE_METADATA = '{"defaultSchema": "dbo"}'
NOT_UTF8 = "# Umsätze".encode("utf-16")


class RecordingEndpoint:
    """Serves a workspace, empty by default, and records every request that changes it."""

    def __init__(self):
        self.changes = []
        self.items = []

    def invoke(self, method, url, body=None, **_kwargs):
        if method != "GET":
            self.changes.append(body)
            return {"header": {}, "body": {"id": "new-id"}, "status_code": 200}
        if "/lakehouses/" in url:
            sql_endpoint = {"provisioningStatus": "Success"}
            return {"header": {}, "body": {"properties": {"sqlEndpointProperties": sql_endpoint}}}
        items = self.items if url.endswith("/items") else []
        return {"header": {}, "body": {"capacityId": "capacity-id", "value": items}}


@pytest.fixture
def endpoint():
    return RecordingEndpoint()


@pytest.fixture(autouse=True)
def feature_flags(monkeypatch):
    """Give every test its own feature flags."""
    flags = set()
    monkeypatch.setattr(constants, "FEATURE_FLAG", flags)
    return flags


@pytest.fixture(params=["default", "bulk"])
def publish_mode(request, feature_flags):
    if request.param == "bulk":
        feature_flags.update({FeatureFlag.ENABLE_EXPERIMENTAL_FEATURES.value, FeatureFlag.ENABLE_BULK_PUBLISH.value})
    return request.param


def add_item(repository, item_type, files, name=None):
    """Add an item, by default named after its type, to the repository and return its folder."""
    name = name or f"My{item_type}"
    item_path = repository / f"{name}.{item_type}"
    metadata = {
        "metadata": {"type": item_type, "displayName": name},
        "config": {"logicalId": f"{name}-logical-id"},
    }
    for file_name, contents in {".platform": json.dumps(metadata).encode(), **files}.items():
        file_path = item_path / file_name
        file_path.parent.mkdir(parents=True, exist_ok=True)
        file_path.write_bytes(contents)
    return item_path


def publish(repository, endpoint, item_types, **options):
    with patch("fabric_cicd.fabric_workspace.FabricEndpoint", return_value=endpoint):
        workspace = FabricWorkspace(
            workspace_id=WORKSPACE_ID,
            repository_directory=str(repository),
            item_type_in_scope=item_types,
            token_credential=DummyTokenCredential(),
        )
        publish_all_items(workspace, **options)
    return workspace


def publish_error(repository, endpoint, item_types):
    """Publish, and return the FileTypeError that stopped it."""
    with pytest.raises((FileTypeError, PublishError)) as error:
        publish(repository, endpoint, item_types)
    if isinstance(error.value, PublishError):
        ((_label, file_error),) = error.value.errors
        assert isinstance(file_error, FileTypeError)
        return str(file_error)
    return str(error.value)


@pytest.mark.usefixtures("publish_mode")
@pytest.mark.parametrize("encoding", ["utf-16", "cp1252"])
def test_file_is_not_sent_empty(tmp_path, endpoint, encoding):
    """The error names the file, and nothing is sent."""
    item_path = add_item(tmp_path, "Notebook", {"notebook-content.py": "# Umsätze".encode(encoding)})

    message = publish_error(tmp_path, endpoint, ["Notebook"])

    assert f"'{item_path / 'notebook-content.py'}'" in message
    assert endpoint.changes == []


@pytest.mark.usefixtures("publish_mode")
def test_pipeline_content(tmp_path, endpoint):
    """The file that is read to find the order of the pipelines is named too."""
    item_path = add_item(tmp_path, "DataPipeline", {"pipeline-content.json": "{}".encode("utf-16")})

    message = publish_error(tmp_path, endpoint, ["DataPipeline"])

    assert f"'{item_path / 'pipeline-content.json'}'" in message
    assert endpoint.changes == []


def test_lakehouse_metadata(tmp_path, endpoint):
    """The file is not sent, but a lakehouse is not created without the schemas that it asks for."""
    item_path = add_item(tmp_path, "Lakehouse", {"lakehouse.metadata.json": LAKEHOUSE_METADATA.encode("utf-16")})

    message = publish_error(tmp_path, endpoint, ["Lakehouse"])

    assert f"'{item_path / 'lakehouse.metadata.json'}'" in message
    assert endpoint.changes == []


@pytest.mark.parametrize("shortcuts_enabled", [True, False], ids=["shortcuts", "no-shortcuts"])
def test_lakehouse_shortcuts(tmp_path, endpoint, feature_flags, shortcuts_enabled):
    """The shortcuts file only matters if shortcuts are published."""
    files = {"lakehouse.metadata.json": LAKEHOUSE_METADATA.encode(), "shortcuts.metadata.json": "[]".encode("utf-16")}
    item_path = add_item(tmp_path, "Lakehouse", files)

    if shortcuts_enabled:
        feature_flags.add(FeatureFlag.ENABLE_SHORTCUT_PUBLISH.value)
        message = publish_error(tmp_path, endpoint, ["Lakehouse"])
        assert f"'{item_path / 'shortcuts.metadata.json'}'" in message
    else:
        publish(tmp_path, endpoint, ["Lakehouse"])

    assert endpoint.changes[0]["creationPayload"] == {"enableSchemas": True}


@pytest.mark.usefixtures("publish_mode")
def test_unused_files_do_not_stop_the_deployment(tmp_path, endpoint):
    """A local cache file and a file of an item type that is not in scope are not used."""
    add_item(tmp_path, "SemanticModel", {"definition/model.tmdl": b"model Model", ".pbi/cache.abf": NOT_UTF8})
    add_item(tmp_path, "Notebook", {"notebook-content.py": NOT_UTF8})

    publish(tmp_path, endpoint, ["SemanticModel"])

    assert len(endpoint.changes) == 1


def test_deployed_lakehouse(tmp_path, endpoint):
    """The metadata file is only used to create a lakehouse, not to update one."""
    add_item(tmp_path, "Lakehouse", {"lakehouse.metadata.json": LAKEHOUSE_METADATA.encode("utf-16")})
    endpoint.items.append({"type": "Lakehouse", "displayName": "MyLakehouse", "description": "", "id": "lakehouse-id"})

    publish(tmp_path, endpoint, ["Lakehouse"])

    assert len(endpoint.changes) == 1


@pytest.mark.usefixtures("publish_mode")
def test_excluded_dataflow(tmp_path, endpoint):
    """The search for source dataflows does not stop for a file of a dataflow that is not published."""
    (tmp_path / "parameter.yml").write_text(
        """
find_replace:
    - find_value: "Sales"
      replace_value:
          _ALL_: "Finance"
""",
        encoding="utf-8",
    )
    add_item(tmp_path, "Dataflow", {"mashup.pq": b"section Section1;"})
    add_item(tmp_path, "Dataflow", {"mashup.pq": NOT_UTF8}, name="Excluded")

    publish(tmp_path, endpoint, ["Dataflow"], item_name_exclude_regex="^Excluded$")

    assert len(endpoint.changes) == 1


def test_logical_id_links_skip_excluded_files(tmp_path, endpoint):
    """The search for logical ID references in bulk publish does not read files that are not sent."""
    add_item(tmp_path, "SemanticModel", {"definition/model.tmdl": b"model Model", ".pbi/cache.abf": NOT_UTF8})
    add_item(tmp_path, "Notebook", {"notebook-content.py": b"print('hello')"})
    workspace = publish(tmp_path, endpoint, ["SemanticModel", "Notebook"])
    items = [(name, item, None) for by_name in workspace.repository_items.values() for name, item in by_name.items()]

    assert build_logical_id_links(items) == []
