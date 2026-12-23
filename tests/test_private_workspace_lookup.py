# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Tests for looking up other workspaces and their items when deploying through a workspace-specific API root."""

import base64
import json
import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import Mock, patch

import pytest
from fixtures.credentials import DummyTokenCredential

from fabric_cicd import configure_fabric_fqdn, constants, publish_all_items
from fabric_cicd._common._exceptions import InputError, InvokeError, ParsingError, PublishError
from fabric_cicd._parameter._utils import extract_replace_value
from fabric_cicd.constants import FeatureFlag
from fabric_cicd.fabric_workspace import FabricWorkspace

TARGET_ID = "a1b2c3d4-1111-2222-3333-444455556666"
TARGET_ROOT = "https://a1b2c3d4111122223333444455556666.za1.w.api.fabric.microsoft.com"
OTHER_ID = "b7c8d9e0-7777-8888-9999-aaaabbbbcccc"
OTHER_ROOT = "https://b7c8d9e0777788889999aaaabbbbcccc.zb7.w.api.fabric.microsoft.com"
WAREHOUSE_ID = "c0ffee00-1234-4321-aaaa-0123456789ab"
SQL_ENDPOINT = "example.datawarehouse.fabric.microsoft.com"

PUBLIC_ROOT = "https://api.powerbi.com"
GENERAL_ROOT = "https://api.fabric.microsoft.com"
LIST_URL = f"{GENERAL_ROOT}/v1/workspaces?preferWorkspaceSpecificEndpoints=true"

TARGET_ENTRY = {"id": TARGET_ID, "displayName": "Target Workspace", "apiEndpoint": TARGET_ROOT}
OTHER_ENTRY = {"id": OTHER_ID, "displayName": "Shared Workspace", "apiEndpoint": OTHER_ROOT}

ID_VARIABLE = "$workspace.Shared Workspace.$id"
ITEM_ID_VARIABLE = "$workspace.Shared Workspace.$items.Warehouse.Sales.$id"
ITEM_SQL_VARIABLE = "$workspace.Shared Workspace.$items.Warehouse.Sales.$sqlendpoint"


class FakeEndpoint:
    """Answers GET requests by exact URL, records them in order, and rejects any URL that is not expected."""

    def __init__(self, responses):
        self.responses = responses
        self.urls = []

    def invoke(self, method, url, **_kwargs):
        self.urls.append(url)
        assert method == "GET"
        assert url in self.responses, f"Unexpected request: {url}"
        response = self.responses[url]
        if isinstance(response, Exception):
            raise response
        return {"header": {}, "body": response, "status_code": 200}


def items_url(root, workspace_id=OTHER_ID):
    return f"{root}/v1/workspaces/{workspace_id}/items"


def warehouse_url(root, workspace_id=OTHER_ID):
    return f"{root}/v1/workspaces/{workspace_id}/warehouses/{WAREHOUSE_ID}"


def item_responses(root, workspace_id=OTHER_ID):
    """Return the responses for a workspace holding a single Warehouse, served by the given root."""
    return {
        items_url(root, workspace_id): {
            "value": [{"id": WAREHOUSE_ID, "type": "Warehouse", "displayName": "Sales"}],
        },
        warehouse_url(root, workspace_id): {"id": WAREHOUSE_ID, "properties": {"connectionString": SQL_ENDPOINT}},
    }


@pytest.fixture
def private_root(monkeypatch):
    """Override only DEFAULT_API_ROOT_URL with the workspace-specific root of the target workspace."""
    monkeypatch.setattr(constants, "DEFAULT_API_ROOT_URL", TARGET_ROOT)
    monkeypatch.setattr(constants, "FABRIC_API_ROOT_URL", GENERAL_ROOT)


@pytest.fixture
def public_root(monkeypatch):
    """Use the default public API roots."""
    monkeypatch.setattr(constants, "DEFAULT_API_ROOT_URL", PUBLIC_ROOT)
    monkeypatch.setattr(constants, "FABRIC_API_ROOT_URL", GENERAL_ROOT)


@pytest.fixture
def create_workspace(tmp_path):
    """Return a factory that creates a FabricWorkspace on top of a FakeEndpoint."""

    def _create(responses, **kwargs):
        endpoint = FakeEndpoint(responses)
        if "workspace_name" not in kwargs:
            kwargs.setdefault("workspace_id", TARGET_ID)
        with patch("fabric_cicd.fabric_workspace.FabricEndpoint", return_value=endpoint):
            workspace = FabricWorkspace(
                repository_directory=str(tmp_path), token_credential=DummyTokenCredential(), **kwargs
            )
        return workspace, endpoint

    return _create


@pytest.mark.usefixtures("private_root")
class TestWorkspaceSpecificRoot:
    """Tests for deployments that run on a workspace-specific API root."""

    def test_workspace_id_is_resolved_through_general_root(self, create_workspace):
        workspace, endpoint = create_workspace({LIST_URL: {"value": [TARGET_ENTRY, OTHER_ENTRY]}})

        assert extract_replace_value(workspace, ID_VARIABLE) == OTHER_ID
        assert endpoint.urls == [LIST_URL]

    def test_configured_fabric_root_is_used_for_listing(self, create_workspace, monkeypatch):
        monkeypatch.setattr(constants, "FABRIC_API_ROOT_URL", "https://msitapi.fabric.microsoft.com")
        list_url = "https://msitapi.fabric.microsoft.com/v1/workspaces?preferWorkspaceSpecificEndpoints=true"
        workspace, endpoint = create_workspace({list_url: {"value": [OTHER_ENTRY]}})

        assert extract_replace_value(workspace, ID_VARIABLE) == OTHER_ID
        assert endpoint.urls == [list_url]

    @pytest.mark.parametrize("api_endpoint", [OTHER_ROOT, f"{OTHER_ROOT}/"], ids=["plain", "trailing_slash"])
    def test_item_requests_use_endpoint_of_other_workspace(self, create_workspace, api_endpoint):
        workspace, endpoint = create_workspace({
            LIST_URL: {"value": [TARGET_ENTRY, {**OTHER_ENTRY, "apiEndpoint": api_endpoint}]},
            **item_responses(OTHER_ROOT),
        })

        assert extract_replace_value(workspace, ITEM_ID_VARIABLE) == WAREHOUSE_ID
        assert endpoint.urls == [LIST_URL, items_url(OTHER_ROOT)]

        endpoint.urls.clear()
        assert extract_replace_value(workspace, ITEM_SQL_VARIABLE) == SQL_ENDPOINT
        assert endpoint.urls == [items_url(OTHER_ROOT), warehouse_url(OTHER_ROOT)]

    def test_listed_endpoint_is_used_instead_of_one_derived_from_id(self, create_workspace):
        shared_root = "https://shared.api.fabric.microsoft.com"
        workspace, endpoint = create_workspace({
            LIST_URL: {"value": [TARGET_ENTRY, {**OTHER_ENTRY, "apiEndpoint": shared_root}]},
            **item_responses(shared_root),
        })

        assert extract_replace_value(workspace, ITEM_SQL_VARIABLE) == SQL_ENDPOINT
        assert endpoint.urls == [LIST_URL, items_url(shared_root), warehouse_url(shared_root)]

    def test_workspaces_on_all_pages_are_found(self, create_workspace):
        """Test that each URL-encoded token from the body is passed on as is, together with the endpoint preference."""
        second_token = "LDEsMTAwMDAwLDA%3D"
        third_token = "LDIsMjAwMDAwLDA%3D"
        second_page_url = f"{LIST_URL}&continuationToken={second_token}"
        third_page_url = f"{LIST_URL}&continuationToken={third_token}"
        unrelated = {"id": "d0d0d0d0-0000-4000-8000-000000000001", "displayName": "Unrelated Workspace"}
        workspace, endpoint = create_workspace({
            LIST_URL: {
                "value": [TARGET_ENTRY],
                "continuationToken": second_token,
                "continuationUri": f"{GENERAL_ROOT}/v1/workspaces?continuationToken={second_token}",
            },
            second_page_url: {
                "value": [unrelated],
                "continuationToken": third_token,
                "continuationUri": f"{GENERAL_ROOT}/v1/workspaces?continuationToken={third_token}",
            },
            third_page_url: {"value": [OTHER_ENTRY], "continuationToken": None, "continuationUri": None},
            **item_responses(OTHER_ROOT),
        })
        expected_urls = [LIST_URL, second_page_url, third_page_url, items_url(OTHER_ROOT)]

        assert extract_replace_value(workspace, ITEM_ID_VARIABLE) == WAREHOUSE_ID
        assert endpoint.urls == expected_urls

        # A workspace from the first page is still known, without listing again
        assert extract_replace_value(workspace, "$workspace.Target Workspace.$id") == TARGET_ID
        assert endpoint.urls == expected_urls

    def test_unknown_workspace_name_raises_after_all_pages(self, create_workspace):
        second_page_url = f"{LIST_URL}&continuationToken=page2"
        workspace, endpoint = create_workspace({
            LIST_URL: {"value": [TARGET_ENTRY], "continuationToken": "page2"},
            second_page_url: {"value": [OTHER_ENTRY]},
        })

        with pytest.raises(InputError, match="Workspace ID could not be resolved from workspace name: Unknown"):
            extract_replace_value(workspace, "$workspace.Unknown.$items.Warehouse.Sales.$id")
        assert endpoint.urls == [LIST_URL, second_page_url]

    @pytest.mark.parametrize(
        "listed",
        [
            [{"id": OTHER_ID, "displayName": "Shared Workspace"}],
            [{"id": OTHER_ID, "displayName": "Shared Workspace", "apiEndpoint": None}],
            [TARGET_ENTRY],
        ],
        ids=["missing_endpoint", "null_endpoint", "id_not_listed"],
    )
    def test_item_requests_without_known_endpoint_use_general_root(self, create_workspace, listed):
        workspace, endpoint = create_workspace({LIST_URL: {"value": listed}, **item_responses(GENERAL_ROOT)})

        assert workspace._lookup_item_attribute(OTHER_ID, "Warehouse", "Sales", "sqlendpoint") == SQL_ENDPOINT
        assert endpoint.urls == [LIST_URL, items_url(GENERAL_ROOT), warehouse_url(GENERAL_ROOT)]

    @pytest.mark.parametrize(
        ("api_endpoint", "error"),
        [
            (OTHER_ROOT.replace("https://", "http://"), "must use HTTPS scheme"),
            ("https://api.contoso.com", "invalid hostname"),
            (f"{OTHER_ROOT}.contoso.com", "invalid hostname"),
            (f"{OTHER_ROOT}/v1", "without path components"),
        ],
        ids=["http", "foreign_host", "foreign_suffix", "path"],
    )
    def test_untrusted_endpoint_is_never_requested(self, create_workspace, api_endpoint, error):
        workspace, endpoint = create_workspace({
            LIST_URL: {"value": [TARGET_ENTRY, {**OTHER_ENTRY, "apiEndpoint": api_endpoint}]}
        })

        with pytest.raises(InputError, match=error):
            extract_replace_value(workspace, ITEM_ID_VARIABLE)
        assert endpoint.urls == [LIST_URL]

    def test_untrusted_endpoint_of_unrelated_workspace_is_ignored(self, create_workspace):
        unrelated = {
            "id": "d0d0d0d0-0000-4000-8000-000000000001",
            "displayName": "Unrelated Workspace",
            "apiEndpoint": "http://api.contoso.com/path",
        }
        workspace, endpoint = create_workspace({
            LIST_URL: {"value": [unrelated, OTHER_ENTRY]},
            **item_responses(OTHER_ROOT),
        })

        assert extract_replace_value(workspace, ITEM_ID_VARIABLE) == WAREHOUSE_ID
        assert endpoint.urls == [LIST_URL, items_url(OTHER_ROOT)]

    @pytest.mark.parametrize("workspace_id", [TARGET_ID, TARGET_ID.upper()], ids=["same_case", "other_case"])
    def test_target_workspace_items_use_target_root_without_listing(self, create_workspace, workspace_id):
        workspace, endpoint = create_workspace(item_responses(TARGET_ROOT, workspace_id))

        assert workspace._lookup_item_attribute(workspace_id, "Warehouse", "Sales", "sqlendpoint") == SQL_ENDPOINT
        assert endpoint.urls == [items_url(TARGET_ROOT, workspace_id), warehouse_url(TARGET_ROOT, workspace_id)]

    def test_upper_case_target_id_uses_target_root_without_listing(self, create_workspace):
        workspace, endpoint = create_workspace(item_responses(TARGET_ROOT, TARGET_ID), workspace_id=TARGET_ID.upper())

        assert workspace._lookup_item_attribute(TARGET_ID, "Warehouse", "Sales", "sqlendpoint") == SQL_ENDPOINT
        assert endpoint.urls == [items_url(TARGET_ROOT, TARGET_ID), warehouse_url(TARGET_ROOT, TARGET_ID)]

    def test_upper_case_id_of_other_workspace_uses_its_endpoint(self, create_workspace):
        workspace_id = OTHER_ID.upper()
        workspace, endpoint = create_workspace({
            LIST_URL: {"value": [TARGET_ENTRY, OTHER_ENTRY]},
            **item_responses(OTHER_ROOT, workspace_id),
        })

        assert workspace._lookup_item_attribute(workspace_id, "Warehouse", "Sales", "sqlendpoint") == SQL_ENDPOINT
        assert endpoint.urls == [LIST_URL, items_url(OTHER_ROOT, workspace_id), warehouse_url(OTHER_ROOT, workspace_id)]

    def test_target_workspace_referenced_by_name_uses_target_root_for_items(self, create_workspace):
        workspace, endpoint = create_workspace({
            LIST_URL: {"value": [TARGET_ENTRY, OTHER_ENTRY]},
            **item_responses(TARGET_ROOT, TARGET_ID),
        })

        variable = "$workspace.Target Workspace.$items.Warehouse.Sales.$id"
        assert extract_replace_value(workspace, variable) == WAREHOUSE_ID
        assert endpoint.urls == [LIST_URL, items_url(TARGET_ROOT, TARGET_ID)]

    def test_workspace_name_in_constructor_shares_list_with_later_lookups(self, create_workspace):
        workspace, endpoint = create_workspace(
            {LIST_URL: {"value": [TARGET_ENTRY, OTHER_ENTRY]}, **item_responses(OTHER_ROOT)},
            workspace_name="Target Workspace",
        )

        assert workspace.workspace_id == TARGET_ID
        assert endpoint.urls == [LIST_URL]

        assert extract_replace_value(workspace, ITEM_ID_VARIABLE) == WAREHOUSE_ID
        assert endpoint.urls == [LIST_URL, items_url(OTHER_ROOT)]

    def test_repeated_lookups_list_workspaces_once(self, create_workspace):
        workspace, endpoint = create_workspace({LIST_URL: {"value": [TARGET_ENTRY, OTHER_ENTRY]}})

        assert extract_replace_value(workspace, ID_VARIABLE) == OTHER_ID
        assert extract_replace_value(workspace, "$workspace.Target Workspace") == TARGET_ID
        for _ in range(2):
            with pytest.raises(InputError):
                extract_replace_value(workspace, "$workspace.Unknown.$id")
        assert endpoint.urls == [LIST_URL]

    def test_parallel_lookups_list_workspaces_once(self, create_workspace):
        workers = 8
        workspace, endpoint = create_workspace({
            LIST_URL: {"value": [TARGET_ENTRY, OTHER_ENTRY]},
            **item_responses(OTHER_ROOT),
        })
        invoke = endpoint.invoke
        barrier = threading.Barrier(workers)

        def slow_invoke(method, url, **kwargs):
            # Keep the listing in flight long enough for the other threads to ask for it too
            if url == LIST_URL:
                time.sleep(0.1)
            return invoke(method, url, **kwargs)

        def lookup(_):
            barrier.wait(timeout=10)
            return extract_replace_value(workspace, ITEM_ID_VARIABLE)

        with patch.object(endpoint, "invoke", side_effect=slow_invoke), ThreadPoolExecutor(workers) as executor:
            results = list(executor.map(lookup, range(workers)))

        assert results == [WAREHOUSE_ID] * workers
        assert endpoint.urls.count(LIST_URL) == 1
        assert endpoint.urls.count(items_url(OTHER_ROOT)) == workers

    def test_listing_error_propagates_and_is_not_cached(self, create_workspace):
        error = InvokeError("General API not reachable", logging.getLogger(__name__))
        workspace, endpoint = create_workspace({LIST_URL: error})

        with pytest.raises(InvokeError, match="General API not reachable"):
            workspace._resolve_workspace_id("Shared Workspace")
        with pytest.raises(ParsingError, match="General API not reachable"):
            extract_replace_value(workspace, ID_VARIABLE)
        assert endpoint.urls == [LIST_URL, LIST_URL]

        endpoint.responses[LIST_URL] = {"value": [OTHER_ENTRY]}
        assert workspace._resolve_workspace_id("Shared Workspace") == OTHER_ID
        assert endpoint.urls == [LIST_URL, LIST_URL, LIST_URL]

    def test_error_on_second_page_leaves_no_partial_list(self, create_workspace):
        second_page_url = f"{LIST_URL}&continuationToken=page2"
        workspace, endpoint = create_workspace({
            LIST_URL: {"value": [OTHER_ENTRY], "continuationToken": "page2"},
            second_page_url: InvokeError("Page failed", logging.getLogger(__name__)),
        })

        for _ in range(2):
            with pytest.raises(InvokeError, match="Page failed"):
                workspace._resolve_workspace_id("Shared Workspace")
        assert endpoint.urls == [LIST_URL, second_page_url] * 2

    def test_http_requests_with_real_endpoint(self, tmp_path):
        """Test the requests that leave the library when only the HTTP call is mocked."""
        token = "LDEsMTAwMDAwLDA%3D"
        second_page_url = f"{LIST_URL}&continuationToken={token}"
        fake = FakeEndpoint({
            LIST_URL: {"value": [TARGET_ENTRY], "continuationToken": token},
            second_page_url: {"value": [OTHER_ENTRY]},
            **item_responses(OTHER_ROOT),
        })

        def mock_request(method, url, **_kwargs):
            body = fake.invoke(method, url)["body"]
            return Mock(
                status_code=200,
                headers={"Content-Type": "application/json; charset=utf-8"},
                json=Mock(return_value=body),
                text="",
            )

        with patch("requests.request", side_effect=mock_request):
            workspace = FabricWorkspace(
                workspace_id=TARGET_ID, repository_directory=str(tmp_path), token_credential=DummyTokenCredential()
            )
            assert extract_replace_value(workspace, ITEM_SQL_VARIABLE) == SQL_ENDPOINT

        assert fake.urls == [LIST_URL, second_page_url, items_url(OTHER_ROOT), warehouse_url(OTHER_ROOT)]


class PublishEndpoint(FakeEndpoint):
    """Answers the requests of a publish and records the content of the published notebooks."""

    def __init__(self, workspaces):
        super().__init__({})
        self.workspaces = workspaces
        self.published = []

    def invoke(self, method, url, body=None, **_kwargs):
        self.urls.append(url)
        if method == "POST":
            parts = body["definition"]["parts"] if "definition" in body else body["definitionParts"]
            self.published.extend(
                base64.b64decode(part["payload"]).decode() for part in parts if "notebook-content" in part["path"]
            )
            return {"header": {}, "body": {"id": WAREHOUSE_ID}, "status_code": 200}
        if url in self.responses:
            return {"header": {}, "body": self.responses[url], "status_code": 200}
        value = self.workspaces if url in (LIST_URL, f"{PUBLIC_ROOT}/v1/workspaces") else []
        return {"header": {}, "body": {"value": value, "capacityId": "capacity"}, "status_code": 200}


@pytest.mark.usefixtures("private_root")
@pytest.mark.parametrize("bulk", [False, True], ids=["standard", "bulk"])
class TestRepeatedPublish:
    """Tests for calling publish_all_items more than once with the same FabricWorkspace."""

    @pytest.fixture
    def publish_workspace(self, tmp_path, monkeypatch, bulk):
        """Return a factory that creates a workspace with one notebook that references another workspace."""
        flags = {FeatureFlag.ENABLE_EXPERIMENTAL_FEATURES.value, FeatureFlag.ENABLE_BULK_PUBLISH.value}
        monkeypatch.setattr(constants, "FEATURE_FLAG", flags if bulk else set())

        notebook = tmp_path / "Report.Notebook"
        notebook.mkdir()
        platform = {
            "metadata": {"type": "Notebook", "displayName": "Report"},
            "config": {"version": "2.0", "logicalId": "d4e5f6a7-1234-4321-bbbb-0123456789ab"},
        }
        (notebook / ".platform").write_text(json.dumps(platform), encoding="utf-8")
        (notebook / "notebook-content.py").write_text("PLACEHOLDER", encoding="utf-8")

        def _create(workspaces, variable=ID_VARIABLE):
            (tmp_path / "parameter.yml").write_text(
                f'find_replace:\n  - find_value: "PLACEHOLDER"\n    replace_value:\n      DEV: "{variable}"\n',
                encoding="utf-8",
            )
            endpoint = PublishEndpoint(workspaces)
            with patch("fabric_cicd.fabric_workspace.FabricEndpoint", return_value=endpoint):
                workspace = FabricWorkspace(
                    workspace_id=TARGET_ID,
                    environment="DEV",
                    repository_directory=str(tmp_path),
                    item_type_in_scope=["Notebook"],
                    token_credential=DummyTokenCredential(),
                )
            return workspace, endpoint

        return _create

    def test_workspace_created_after_failed_publish_is_found(self, publish_workspace):
        workspace, endpoint = publish_workspace([TARGET_ENTRY])
        with pytest.raises((InputError, PublishError)):
            publish_all_items(workspace)
        assert endpoint.published == []

        endpoint.workspaces = [TARGET_ENTRY, OTHER_ENTRY]
        publish_all_items(workspace)

        assert endpoint.published == [OTHER_ID]

    def test_name_moved_to_another_workspace_resolves_to_new_id(self, publish_workspace):
        new_id = "e5f6a7b8-1234-4321-cccc-0123456789ab"
        workspace, endpoint = publish_workspace([TARGET_ENTRY, OTHER_ENTRY])
        publish_all_items(workspace)

        endpoint.workspaces = [TARGET_ENTRY, {**OTHER_ENTRY, "id": new_id}]
        publish_all_items(workspace)

        assert endpoint.published == [OTHER_ID, new_id]
        assert endpoint.urls.count(LIST_URL) == 2

    def test_changed_sql_endpoint_of_same_item_is_refreshed(self, publish_workspace):
        new_sql_endpoint = "new.datawarehouse.fabric.microsoft.com"
        workspace, endpoint = publish_workspace([TARGET_ENTRY, OTHER_ENTRY], ITEM_SQL_VARIABLE)
        endpoint.responses = item_responses(OTHER_ROOT)
        publish_all_items(workspace)

        endpoint.responses[warehouse_url(OTHER_ROOT)] = {"properties": {"connectionString": new_sql_endpoint}}
        publish_all_items(workspace)

        assert endpoint.published == [SQL_ENDPOINT, new_sql_endpoint]

    def test_changed_sql_endpoint_is_refreshed_on_public_root(self, publish_workspace, monkeypatch):
        monkeypatch.setattr(constants, "DEFAULT_API_ROOT_URL", PUBLIC_ROOT)
        new_sql_endpoint = "new.datawarehouse.fabric.microsoft.com"
        workspace, endpoint = publish_workspace([TARGET_ENTRY, OTHER_ENTRY], ITEM_SQL_VARIABLE)
        endpoint.responses = item_responses(PUBLIC_ROOT)
        publish_all_items(workspace)

        endpoint.responses[warehouse_url(PUBLIC_ROOT)] = {"properties": {"connectionString": new_sql_endpoint}}
        publish_all_items(workspace)

        assert endpoint.published == [SQL_ENDPOINT, new_sql_endpoint]
        assert LIST_URL not in endpoint.urls


class TestApiRootSnapshot:
    """Tests for which API roots an instance keeps."""

    @pytest.mark.usefixtures("public_root")
    def test_listing_uses_general_root_after_configure_fabric_fqdn(self, create_workspace):
        configure_fabric_fqdn(TARGET_ID)
        assert constants.FABRIC_API_ROOT_URL == TARGET_ROOT
        workspace, endpoint = create_workspace({
            LIST_URL: {"value": [TARGET_ENTRY, OTHER_ENTRY]},
            **item_responses(OTHER_ROOT),
        })

        assert extract_replace_value(workspace, ITEM_ID_VARIABLE) == WAREHOUSE_ID
        assert endpoint.urls == [LIST_URL, items_url(OTHER_ROOT)]

    @pytest.mark.usefixtures("private_root")
    def test_private_instance_ignores_later_constant_changes(self, create_workspace, monkeypatch):
        workspace, endpoint = create_workspace({
            LIST_URL: {"value": [TARGET_ENTRY, OTHER_ENTRY]},
            **item_responses(OTHER_ROOT),
            **item_responses(TARGET_ROOT, TARGET_ID),
        })
        monkeypatch.setattr(constants, "DEFAULT_API_ROOT_URL", PUBLIC_ROOT)
        monkeypatch.setattr(constants, "FABRIC_API_ROOT_URL", "https://msitapi.fabric.microsoft.com")

        assert extract_replace_value(workspace, ITEM_ID_VARIABLE) == WAREHOUSE_ID
        assert workspace._lookup_item_attribute(TARGET_ID, "Warehouse", "Sales", "id") == WAREHOUSE_ID
        assert endpoint.urls == [LIST_URL, items_url(OTHER_ROOT), items_url(TARGET_ROOT, TARGET_ID)]

    @pytest.mark.usefixtures("public_root")
    def test_public_instance_ignores_later_configure_fabric_fqdn(self, create_workspace):
        list_url = f"{PUBLIC_ROOT}/v1/workspaces"
        workspace, endpoint = create_workspace({list_url: {"value": [OTHER_ENTRY]}})
        configure_fabric_fqdn(TARGET_ID)

        assert extract_replace_value(workspace, ID_VARIABLE) == OTHER_ID
        assert endpoint.urls == [list_url]


@pytest.mark.usefixtures("public_root")
class TestPublicRoot:
    """Tests that deployments on a public API root keep their requests."""

    LIST_URL = f"{PUBLIC_ROOT}/v1/workspaces"

    def test_lookups_use_default_root_and_ignore_api_endpoint(self, create_workspace):
        workspace, endpoint = create_workspace({
            self.LIST_URL: {"value": [TARGET_ENTRY, OTHER_ENTRY]},
            **item_responses(PUBLIC_ROOT),
        })

        assert extract_replace_value(workspace, ITEM_SQL_VARIABLE) == SQL_ENDPOINT
        assert endpoint.urls == [self.LIST_URL, items_url(PUBLIC_ROOT), warehouse_url(PUBLIC_ROOT)]

    def test_repeated_name_lookups_request_again(self, create_workspace):
        workspace, endpoint = create_workspace({self.LIST_URL: {"value": [OTHER_ENTRY]}})

        for _ in range(2):
            assert extract_replace_value(workspace, ID_VARIABLE) == OTHER_ID
        assert endpoint.urls == [self.LIST_URL, self.LIST_URL]

    def test_unknown_workspace_name_raises(self, create_workspace):
        workspace, endpoint = create_workspace({self.LIST_URL: {"value": [OTHER_ENTRY]}})

        with pytest.raises(InputError, match="Workspace ID could not be resolved from workspace name: Unknown"):
            extract_replace_value(workspace, "$workspace.Unknown.$id")
        assert endpoint.urls == [self.LIST_URL]

    def test_workspace_name_in_constructor(self, create_workspace):
        workspace, endpoint = create_workspace(
            {self.LIST_URL: {"value": [OTHER_ENTRY, TARGET_ENTRY]}}, workspace_name="Target Workspace"
        )

        assert workspace.workspace_id == TARGET_ID
        assert endpoint.urls == [self.LIST_URL]
