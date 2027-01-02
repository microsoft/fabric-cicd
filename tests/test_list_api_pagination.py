# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Tests that results split over several pages by Fabric list APIs are read in full."""

from types import SimpleNamespace
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

import pytest
from fixtures.credentials import DummyTokenCredential

from fabric_cicd import constants
from fabric_cicd._common._exceptions import InputError
from fabric_cicd._common._fabric_endpoint import iter_response_pages
from fabric_cicd._items._environment import _check_environment_publish_state
from fabric_cicd._items._semanticmodel import get_connections
from fabric_cicd._items._shortcuts import list_deployed_shortcuts
from fabric_cicd.fabric_workspace import FabricWorkspace

WORKSPACE_ID = "12345678-1234-5678-abcd-1234567890ab"
API_ROOT_URL = constants.DEFAULT_API_ROOT_URL
WORKSPACE_PATH = f"/v1/workspaces/{WORKSPACE_ID}"


class PagedEndpoint:
    """Serves list APIs in the documented shape: URL-encoded token in the body, removed on the last page."""

    def __init__(self, pages_by_path):
        self.pages_by_path = pages_by_path
        self.urls = []

    def invoke(self, method, url, **_kwargs):
        assert method == "GET"
        self.urls.append(url)
        parts = urlsplit(url)
        pages = self.pages_by_path.get(parts.path, [[]])
        # parse_qs decodes the token once, as the API does
        token = parse_qs(parts.query).get("continuationToken", ["page=0"])[0]
        index = int(token.removeprefix("page="))
        body = {"value": pages[index]}
        if index + 1 < len(pages):
            body["continuationToken"] = f"page%3D{index + 1}"
            body["continuationUri"] = f"https://other-host.example.com{parts.path}?continuationToken=page%3D{index + 1}"
        return {"header": {}, "body": body}


def make_workspace(tmp_path, pages_by_path, **kwargs):
    endpoint = PagedEndpoint(pages_by_path)
    kwargs = kwargs or {"workspace_id": WORKSPACE_ID}
    with patch("fabric_cicd.fabric_workspace.FabricEndpoint", return_value=endpoint):
        workspace = FabricWorkspace(
            repository_directory=str(tmp_path), token_credential=DummyTokenCredential(), **kwargs
        )
    return workspace, endpoint


def item(name, item_type="Notebook"):
    return {"type": item_type, "displayName": name, "description": "", "id": f"{name}-id"}


class TestIterResponsePages:
    """Tests for the page iterator."""

    @pytest.mark.parametrize(
        ("url", "second_url"),
        [
            ("https://host/v1/items", "https://host/v1/items?continuationToken=page%3D1"),
            ("https://host/v1/items?type=Report", "https://host/v1/items?type=Report&continuationToken=page%3D1"),
        ],
    )
    def test_adds_token_to_original_url(self, url, second_url):
        """The token is encoded once and continuationUri, on another host, is not followed."""
        endpoint = PagedEndpoint({"/v1/items": [["a"], ["b"]]})

        pages = [response["body"]["value"] for response in iter_response_pages(endpoint, url)]

        assert pages == [["a"], ["b"]]
        assert endpoint.urls == [url, second_url]

    def test_encodes_raw_token(self):
        """A token that is not URL-encoded yet is encoded."""
        urls = []

        def invoke(method, url):  # noqa: ARG001
            urls.append(url)
            return {"body": {"continuationToken": "a+b/c="} if len(urls) == 1 else {"continuationToken": None}}

        assert len(list(iter_response_pages(SimpleNamespace(invoke=invoke), "https://host/v1/items"))) == 2
        assert urls[1] == "https://host/v1/items?continuationToken=a%2Bb%2Fc%3D"

    def test_requests_pages_lazily(self):
        """A page is only requested once the previous one has been consumed."""
        endpoint = PagedEndpoint({"/v1/items": [["a"], ["b"]]})

        next(iter_response_pages(endpoint, "https://host/v1/items"))

        assert len(endpoint.urls) == 1


class TestCallSites:
    """Each caller of a list API reads past the first page."""

    def test_deployed_items(self, tmp_path):
        workspace, _ = make_workspace(tmp_path, {f"{WORKSPACE_PATH}/items": [[item("First")], [item("Last")]]})

        workspace._refresh_deployed_items()

        assert list(workspace.deployed_items["Notebook"]) == ["First", "Last"]

    def test_deployed_folders_with_parent_on_another_page(self, tmp_path):
        child = {"id": "child-id", "displayName": "Child", "parentFolderId": "parent-id"}
        parent = {"id": "parent-id", "displayName": "Parent"}
        workspace, _ = make_workspace(tmp_path, {f"{WORKSPACE_PATH}/folders": [[child], [parent]]})

        workspace._refresh_deployed_folders()

        assert workspace.deployed_folders == {"/Parent/Child": "child-id", "/Parent": "parent-id"}

    def test_workspace_id_from_name(self, tmp_path):
        pages = [[{"displayName": "Other", "id": "other-id"}], [{"displayName": "Target", "id": WORKSPACE_ID}]]

        workspace, _ = make_workspace(tmp_path, {"/v1/workspaces": pages}, workspace_name="Target")

        assert workspace.workspace_id == WORKSPACE_ID

    def test_item_attribute(self, tmp_path):
        workspace, endpoint = make_workspace(
            tmp_path, {f"{WORKSPACE_PATH}/items": [[item("First")], [item("Second")], [item("Last")]]}
        )

        assert workspace._lookup_item_attribute(WORKSPACE_ID, "Notebook", "Second", "id") == "Second-id"
        # The third page is not needed
        assert len(endpoint.urls) == 2

        with pytest.raises(InputError, match="Failed to look up item"):
            workspace._lookup_item_attribute(WORKSPACE_ID, "Notebook", "Missing", "id")

    def test_workspace_pools(self, tmp_path):
        workspace, endpoint = make_workspace(
            tmp_path, {f"{WORKSPACE_PATH}/spark/pools": [[{"name": "First"}], [{"name": "Last"}]]}
        )

        assert workspace._get_workspace_pools() == [{"name": "First"}, {"name": "Last"}]
        # The second call uses the cache
        workspace._get_workspace_pools()
        assert len(endpoint.urls) == 2

    def test_shortcuts(self, tmp_path):
        pages = [[{"path": "Files", "name": "first"}], [{"path": "Tables", "name": "last"}]]
        workspace, _ = make_workspace(tmp_path, {f"{WORKSPACE_PATH}/items/lakehouse-id/shortcuts": pages})

        assert list_deployed_shortcuts(workspace, SimpleNamespace(guid="lakehouse-id")) == [
            "Files/first",
            "Tables/last",
        ]

    def test_connections(self, tmp_path):
        workspace, _ = make_workspace(tmp_path, {"/v1/connections": [[{"id": "first"}], [{"id": "last"}]]})

        assert list(get_connections(workspace)) == ["first", "last"]

    def test_environment_publish_state(self, tmp_path):
        def environment(name, state):
            return {"displayName": name, "properties": {"publishDetails": {"state": state}}}

        pages = [[environment("Other", "Success")], [environment("Env", "Failed")]]
        workspace, _ = make_workspace(tmp_path, {f"{WORKSPACE_PATH}/environments/": pages})
        workspace.repository_items = {"Environment": {"Env": object()}}

        with pytest.raises(Exception, match="Publish failed for Environment 'Env'"):
            _check_environment_publish_state(workspace, ["Env"])
