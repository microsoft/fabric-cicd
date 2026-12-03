# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Eventstream source recovery in standard publishing and bulk compatibility checks."""

import base64
import json
from pathlib import Path
from threading import Barrier
from types import MethodType, SimpleNamespace
from unittest.mock import MagicMock

import pytest
from requests import Response

from fabric_cicd import constants, publish_all_items
from fabric_cicd._common._exceptions import InputError, InvokeError, PublishError
from fabric_cicd._common._fabric_endpoint import _format_invoke_log, handle_retry
from fabric_cicd._common._item import Item
from fabric_cicd._items._base_publisher import ItemPublisher
from fabric_cicd._items._environment import EnvironmentPublisher
from fabric_cicd._items._eventstream import EventstreamPublisher
from fabric_cicd.constants import FeatureFlag
from fabric_cicd.fabric_workspace import FabricWorkspace


class Deployment:
    def __init__(self):
        self.workspace = ws = MagicMock(spec=FabricWorkspace)
        ws.workspace_id = "ws"
        ws.base_api_url = "https://api.fabric.microsoft.com/v1/workspaces/ws"
        ws.repository_items = {}
        ws.deployed_items = {}
        ws.repository_folders = {}
        ws.responses = None
        ws.items_to_include = None
        ws.item_type_in_scope = ["Eventstream", "Environment", "Notebook", "SemanticModel"]
        ws.bulk_publish_enabled = False
        ws.deployment_plan = None
        ws.contains_param_item_vars = False
        ws.publish_item_name_exclude_regex = None
        ws.publish_folder_path_exclude_regex = None
        ws.publish_folder_path_to_include = None
        ws._dynamic_var_cache = {}
        ws.endpoint = MagicMock()
        for name in (
            "_publish_item",
            "_publish_items",
            "_prepare_bulk_item_parts",
            "_apply_publish_filters",
            "_apply_folder_path_filters",
        ):
            getattr(ws, name).side_effect = MethodType(getattr(FabricWorkspace, name), ws)
        ws.endpoint.invoke.side_effect = self.invoke
        self.sources = {}
        self.defined_sources = {}
        self.transitions = {}
        self.calls = []
        self.pause_errors = {}
        self.resume_errors = {}
        self.accept_pause_on_error = set()
        self.after_pause = {}
        self.remove_on_publish = set()
        self.publish_error = None
        self.on_pause = None
        self.clock = SimpleNamespace(now=0)

    def add_item(self, name="stream", item_type="Eventstream", *, new=False, sources=None):
        item = Item(
            name=name,
            type=item_type,
            description="",
            guid="" if new else f"{name}-guid",
            logical_id=f"{name}-logical",
            path=Path(f"{name}.{item_type}"),
        )
        self.workspace.repository_items.setdefault(item_type, {})[name] = item
        if item_type == "Eventstream" and not new:
            self.sources[item.guid] = sources if sources is not None else [self.source("source")]
            self.defined_sources[item.guid] = {s["id"] for s in self.sources[item.guid]}
        return item

    @staticmethod
    def source(source_id, status="Running", source_type="AzureEventHub"):
        return {"id": source_id, "name": source_id, "status": status, "type": source_type}

    @staticmethod
    def rejection(code="DataSourceOperationNotSupported"):
        response = Response()
        response.status_code = 400
        response.headers["x-ms-public-api-error-code"] = code
        return InvokeError(code, MagicMock(), _format_invoke_log(response, "POST", "pause-url", None))

    def invoke(self, method, url, **kwargs):
        self.calls.append((method, url, kwargs))
        if url.endswith("/topology"):
            guid = url.split("/")[-2]
            result = [s.copy() for s in self.sources[guid]]
            for source in self.sources[guid]:
                states = self.transitions.get((guid, source["id"]), [])
                if states:
                    source["status"] = states.pop(0)
            return {"body": {"sources": result}}
        if url.endswith(("/pause", "/resume")):
            guid, source_id, action = url.split("/")[-4], url.split("/")[-2], url.split("/")[-1]
            source = next(s for s in self.sources[guid] if s["id"] == source_id)
            if action == "pause":
                error = self.pause_errors.get(source_id)
                if error is None or source_id in self.accept_pause_on_error:
                    source["status"] = "Pausing"
                    self.transitions[guid, source_id] = [self.after_pause.get(source_id, "Paused")]
                if self.on_pause is not None:
                    self.on_pause()
            else:
                # The test service rejects resumes sent before asynchronous pause completion.
                assert source["status"] == "Paused"
                error = self.resume_errors.get(source_id)
                if error is None:
                    source["status"] = "Running"
            if error is not None:
                raise error
            return {"body": {}}
        if "updateDefinition" in url or url.endswith("/bulkImportDefinitions"):
            if self.publish_error is not None:
                raise self.publish_error
            for guid, sources in self.sources.items():
                self.sources[guid] = [s for s in sources if s["id"] not in self.remove_on_publish]
            return {"body": {"importItemDefinitionsDetails": []}}
        if url.endswith("/getDefinition"):
            guid = url.split("/")[-2]
            definition = json.dumps({"sources": [{"id": s} for s in self.defined_sources[guid]]})
            return {
                "body": {
                    "definition": {
                        "parts": [
                            {"path": "eventstream.json", "payload": base64.b64encode(definition.encode()).decode()}
                        ]
                    }
                }
            }
        if url.endswith("/items"):
            return {"body": {"id": "created-guid"}}
        if url.endswith("/workspaces/ws"):
            return {"body": {"capacityId": "capacity"}}
        if url.endswith(("/environments/", "/staging/publish?beta=False")):
            return {"body": {"value": []}}
        pytest.fail(f"Unexpected API call: {method} {url}")

    def run(self, mode="standard"):
        self.workspace.bulk_publish_enabled = mode == "bulk"
        if mode == "bulk":
            return ItemPublisher.publish_all_bulk(self.workspace)
        return EventstreamPublisher(self.workspace).publish_all()

    def actions(self, suffix):
        return [(url, kwargs) for _, url, kwargs in self.calls if url.endswith(suffix)]

    def imports(self):
        return [url for _, url, _ in self.calls if "updateDefinition" in url or url.endswith("/bulkImportDefinitions")]


@pytest.fixture
def deployment(monkeypatch, mocker):
    monkeypatch.setattr(
        constants,
        "FEATURE_FLAG",
        {
            FeatureFlag.ENABLE_EVENTSTREAM_SOURCE_PAUSE.value,
            FeatureFlag.ENABLE_EXPERIMENTAL_FEATURES.value,
            FeatureFlag.ENABLE_BULK_PUBLISH.value,
        },
    )
    d = Deployment()
    clock = d.clock

    def sleep(delay):
        clock.now += delay

    fake_time = SimpleNamespace(time=lambda: clock.now, sleep=sleep)
    mocker.patch("fabric_cicd._items._eventstream.time", fake_time)
    mocker.patch("fabric_cicd._common._fabric_endpoint.time", fake_time)
    return d


def test_pause_update_resume_and_preserve_inactive_sources(deployment):
    d = deployment
    item = d.add_item(
        sources=[
            d.source("hub"),
            d.source("sample", source_type="SampleData"),
            d.source("paused", "Paused"),
            d.source("stopped", "Stopped"),
        ]
    )
    d.run()

    assert [url.split("/")[-2] for url, _ in d.actions("/pause")] == ["hub", "sample"]
    assert [kwargs["body"] for _, kwargs in d.actions("/resume")] == [
        {"startType": "WhenLastStopped"},
        {"startType": "Now"},
    ]
    assert len(d.imports()) == 1
    calls = [url for _, url, _ in d.calls]
    pause_positions = [i for i, url in enumerate(calls) if url.endswith("/pause")]
    assert pause_positions[1] == pause_positions[0] + 1
    assert calls.index(d.actions("/pause")[-1][0]) < calls.index(d.imports()[0])
    assert calls.index(d.imports()[0]) < calls.index(d.actions("/resume")[0][0])
    assert calls[-1] == d.actions("/resume")[-1][0]
    assert {s["id"]: s["status"] for s in d.sources[item.guid]} == {
        "hub": "Running",
        "sample": "Running",
        "paused": "Paused",
        "stopped": "Stopped",
    }


@pytest.mark.parametrize("case", ["flag-off", "new", "empty"])
def test_no_source_calls_when_not_needed(deployment, case, mocker):
    d = deployment
    if case != "empty":
        d.add_item(new=case == "new")
    if case == "flag-off":
        constants.FEATURE_FLAG.discard(FeatureFlag.ENABLE_EVENTSTREAM_SOURCE_PAUSE.value)
        mocker.patch.object(
            EventstreamPublisher, "pause_sources", side_effect=AssertionError("source management invoked")
        )
    d.run()
    assert not any("/eventstreams/" in url for _, url, _ in d.calls)
    if case == "new":
        assert len(d.actions("/items")) == 1
    else:
        assert len(d.imports()) == (0 if case == "empty" else 1)


@pytest.mark.parametrize("filter_name", ["selection", "name", "folder-exclude", "folder-include"])
def test_filters_precede_all_source_side_effects(deployment, filter_name):
    d = deployment
    item = d.add_item()
    item.folder_path = "/excluded/child"
    if filter_name == "selection":
        d.workspace.items_to_include = ["different.Eventstream"]
    elif filter_name == "name":
        d.workspace.publish_item_name_exclude_regex = "^stream$"
    elif filter_name == "folder-exclude":
        d.workspace.publish_folder_path_exclude_regex = "^/excluded$"
    else:
        d.workspace.publish_folder_path_to_include = "/included"
    d.run()
    assert item.skip_publish
    assert not d.calls


@pytest.mark.parametrize(
    ("initial", "settled", "pauses"),
    [
        ("Updating", "Running", 1),
        ("Resuming", "Running", 1),
        ("Pausing", "Paused", 0),
    ],
)
def test_preexisting_transitions_settle_before_publish(deployment, initial, settled, pauses):
    d = deployment
    item = d.add_item(sources=[d.source("source", initial)])
    d.transitions[item.guid, "source"] = [settled]
    d.run()
    assert len(d.actions("/pause")) == pauses
    assert len(d.actions("/resume")) == pauses
    assert len(d.imports()) == 1


@pytest.mark.parametrize("stale_status", ["Running", "missing"])
def test_accepted_pause_waits_for_paused_despite_stale_topology(deployment, stale_status):
    d = deployment
    item = d.add_item()
    stale_returned = False

    def invoke(method, url, **kwargs):
        nonlocal stale_returned
        if d.actions("/pause") and url.endswith("/topology") and not stale_returned:
            stale_returned = True
            sources = [] if stale_status == "missing" else [d.source("source", stale_status)]
            return {"body": {"sources": sources}}
        return d.invoke(method, url, **kwargs)

    d.workspace.endpoint.invoke.side_effect = invoke
    d.run()
    assert len(d.imports()) == 1
    assert len(d.actions("/resume")) == 1
    assert d.sources[item.guid][0]["status"] == "Running"


@pytest.mark.parametrize(
    ("failed_source", "accepted", "resume_fails"),
    [
        ("first", False, False),
        ("second", False, False),
        ("second", True, False),
        ("second", True, True),
    ],
)
def test_partial_setup_failure_recovers_attempts_including_lost_responses(
    deployment, accepted, failed_source, resume_fails
):
    d = deployment
    item = d.add_item(sources=[d.source("first"), d.source("second"), d.source("unattempted")])
    error = RuntimeError("pause response lost") if accepted else d.rejection()
    d.pause_errors[failed_source] = error
    if accepted:
        d.accept_pause_on_error.add(failed_source)
    if resume_fails:
        d.resume_errors["first"] = RuntimeError("recovery rejected")
    with pytest.raises((PublishError, RuntimeError)) as caught:
        d.run()
    primary = caught.value.errors[0][1]
    assert primary is error
    assert not d.imports()
    attempted = ["first"] if failed_source == "first" else ["first", "second"]
    assert [url.split("/")[-2] for url, _ in d.actions("/pause")] == attempted
    expected_resumes = attempted if accepted else attempted[:-1]
    assert [url.split("/")[-2] for url, _ in d.actions("/resume")] == expected_resumes
    statuses = {source["id"]: source["status"] for source in d.sources[item.guid]}
    assert statuses["first"] == ("Paused" if resume_fails else "Running")
    assert statuses["second"] == "Running"
    assert statuses["unattempted"] == "Running"


@pytest.mark.parametrize("publish_fails", [False, True])
def test_attempt_all_recovery_and_preserve_primary_failure(deployment, publish_fails, caplog):
    d = deployment
    d.add_item(sources=[d.source("first"), d.source("second")])
    d.resume_errors["first"] = RuntimeError("resume rejected")
    if publish_fails:
        d.publish_error = RuntimeError("definition rejected")
    with pytest.raises((PublishError, RuntimeError)) as caught:
        d.run()
    if publish_fails:
        primary = caught.value.errors[0][1]
        assert primary is d.publish_error
    else:
        assert "Recover Eventstream" in str(caught.value) + str(caught.value.additional_info)
    assert [url.split("/")[-2] for url, _ in d.actions("/resume")] == ["first", "second"]
    assert "resume rejected" in caplog.text
    assert "resume it manually" in caplog.text
    assert len(d.imports()) == 1


def test_lost_pause_response_recovers_despite_delayed_transition(deployment, caplog):
    d = deployment
    item = d.add_item(sources=[d.source("first"), d.source("delayed"), d.source("unattempted")])
    error = RuntimeError("pause response lost")
    d.pause_errors["delayed"] = error
    d.accept_pause_on_error.add("delayed")

    def delay_pause_visibility():
        if d.actions("/pause")[-1][0].endswith("/delayed/pause"):
            d.sources[item.guid][1]["status"] = "Running"
            d.transitions[item.guid, "delayed"] = ["Running"] * 5 + ["Pausing", "Paused"]

    d.on_pause = delay_pause_visibility
    with pytest.raises((PublishError, RuntimeError)) as caught:
        d.run()
    primary = caught.value.errors[0][1]
    assert primary is error
    assert not d.imports()
    assert [url.split("/")[-2] for url, _ in d.actions("/resume")] == ["first", "delayed"]
    assert all(source["status"] == "Running" for source in d.sources[item.guid])
    assert d.clock.now > 0
    assert "resume it manually" not in caplog.text


@pytest.mark.parametrize("sibling_failure", ["request", "state"])
def test_accepted_pause_with_delayed_visibility_is_recovered_after_sibling_failure(deployment, sibling_failure, caplog):
    d = deployment
    item = d.add_item(sources=[d.source("delayed"), d.source("sibling")])
    if sibling_failure == "request":
        d.pause_errors["sibling"] = d.rejection()
    else:
        d.after_pause["sibling"] = "PauseFailed"

    def delay_pause_visibility():
        if d.actions("/pause")[-1][0].endswith("/delayed/pause"):
            d.sources[item.guid][0]["status"] = "Running"
            d.transitions[item.guid, "delayed"] = ["Running"] * 3 + ["Pausing", "Paused"]

    d.on_pause = delay_pause_visibility
    with pytest.raises(PublishError) as caught:
        d.run()
    if sibling_failure == "request":
        assert caught.value.errors[0][1] is d.pause_errors["sibling"]
    else:
        assert "Failed to pause" in str(caught.value.errors[0][1])
    assert not d.imports()
    assert [url.split("/")[-2] for url, _ in d.actions("/resume")] == ["delayed"]
    assert d.sources[item.guid][0]["status"] == "Running"
    assert "source 'delayed' failed" not in caplog.text


@pytest.mark.parametrize(
    ("initial", "settled"), [("Updating", "Paused"), ("Resuming", "Paused"), ("Resuming", "Running")]
)
def test_recovery_waits_for_temporary_states_to_settle(deployment, initial, settled):
    d = deployment
    item = d.add_item()

    def invoke(method, url, **kwargs):
        result = d.invoke(method, url, **kwargs)
        if "updateDefinition" in url:
            d.sources[item.guid][0]["status"] = initial
            d.transitions[item.guid, "source"] = [settled]
        return result

    d.workspace.endpoint.invoke.side_effect = invoke
    d.run()
    assert len(d.actions("/resume")) == (1 if settled == "Paused" else 0)
    assert d.sources[item.guid][0]["status"] == "Running"
    assert d.clock.now > 0


def test_definitive_rejection_preserves_error_without_waiting_or_recovery_warning(deployment, caplog):
    d = deployment
    d.add_item()
    error = d.rejection()
    d.pause_errors["source"] = error
    with pytest.raises(PublishError) as caught:
        d.run()
    assert caught.value.errors[0][1] is error
    assert d.clock.now == 0
    assert not d.actions("/resume")
    assert not d.imports()
    assert "resume it manually" not in caplog.text


@pytest.mark.parametrize("diagnostics", ["other-code", "absent", "malformed"])
def test_ambiguous_api_errors_remain_uncertain(deployment, monkeypatch, caplog, diagnostics):
    d = deployment
    d.add_item()
    error = d.rejection("InvalidRequest")
    if diagnostics == "absent":
        error.additional_info = None
    elif diagnostics == "malformed":
        error.additional_info = "Response Headers:\nnot-json"
    d.pause_errors["source"] = error
    monkeypatch.setattr(constants, "RETRY_MAX_DURATION_SECONDS", 3)
    with pytest.raises(PublishError) as caught:
        d.run()
    assert caught.value.errors[0][1] is error
    assert 3 <= d.clock.now < 23
    assert "resume it manually" in caplog.text


def test_uncertain_pause_remaining_running_reports_bounded_recovery_failure(deployment, monkeypatch, caplog):
    d = deployment
    item = d.add_item(sources=[d.source("first"), d.source("uncertain")])
    error = RuntimeError("pause response lost")
    d.pause_errors["uncertain"] = error
    monkeypatch.setattr(constants, "RETRY_MAX_DURATION_SECONDS", 3)
    with pytest.raises((PublishError, RuntimeError)) as caught:
        d.run()
    primary = caught.value.errors[0][1]
    assert primary is error
    assert not d.imports()
    assert [url.split("/")[-2] for url, _ in d.actions("/resume")] == ["first"]
    assert all(source["status"] == "Running" for source in d.sources[item.guid])
    assert 3 <= d.clock.now < 23
    assert "Maximum execution duration" in caplog.text
    assert "source 'uncertain'" in caplog.text
    assert "resume it manually" in caplog.text


def test_publish_failure_recovers_sources_without_retrying(deployment):
    d = deployment
    item = d.add_item()
    d.publish_error = RuntimeError("definition rejected")
    with pytest.raises((PublishError, RuntimeError)) as caught:
        d.run()
    primary = caught.value.errors[0][1]
    assert primary is d.publish_error
    assert len(d.imports()) == 1
    assert len(d.actions("/resume")) == 1
    assert d.sources[item.guid][0]["status"] == "Running"


@pytest.mark.parametrize("source_type", ["NewSourceType", None])
def test_source_types_are_not_filtered_by_the_library(deployment, source_type):
    d = deployment
    source = d.source("source", source_type=source_type)
    if source_type is None:
        del source["type"]
    d.add_item(sources=[source])
    d.run()
    assert len(d.actions("/pause")) == 1
    assert [kwargs["body"] for _, kwargs in d.actions("/resume")] == [{"startType": "WhenLastStopped"}]


@pytest.mark.parametrize("definition", ["removed", "replaced", "unchanged", "unreadable"])
def test_missing_source_requires_successfully_deployed_definition_confirmation(deployment, definition):
    d = deployment
    item = d.add_item(sources=[d.source("source"), d.source("sibling")])
    d.remove_on_publish.add("source")
    original_invoke = d.workspace.endpoint.invoke.side_effect

    def invoke(method, url, **kwargs):
        result = original_invoke(method, url, **kwargs)
        if "updateDefinition" in url:
            if definition in {"removed", "replaced"}:
                d.defined_sources[item.guid].remove("source")
            if definition == "replaced":
                d.sources[item.guid].append(d.source("replacement", "Paused"))
                d.defined_sources[item.guid].add("replacement")
        if definition == "unreadable" and url.endswith("/getDefinition"):
            msg = "definition unavailable"
            raise RuntimeError(msg)
        return result

    d.workspace.endpoint.invoke.side_effect = invoke
    if definition in {"removed", "replaced"}:
        d.run()
    else:
        with pytest.raises(PublishError) as caught:
            d.run()
        recovery_error = caught.value.errors[0][1]
        assert len(recovery_error.errors) == 1
        assert "source 'source'" in recovery_error.errors[0][0]
        assert ("missing" if definition == "unchanged" else "definition unavailable") in str(
            recovery_error.errors[0][1]
        )
    assert len(d.actions("/getDefinition")) == 1
    assert [url.split("/")[-2] for url, _ in d.actions("/resume")] == ["sibling"]
    if definition == "replaced":
        assert next(s for s in d.sources[item.guid] if s["id"] == "replacement")["status"] == "Paused"


def test_failed_update_does_not_excuse_missing_source_using_new_definition(deployment, caplog):
    d = deployment
    item = d.add_item(sources=[d.source("source"), d.source("sibling")])
    d.publish_error = RuntimeError("update response lost")

    def invoke(method, url, **kwargs):
        if "updateDefinition" in url:
            d.sources[item.guid] = [s for s in d.sources[item.guid] if s["id"] != "source"]
            d.defined_sources[item.guid].remove("source")
        return d.invoke(method, url, **kwargs)

    d.workspace.endpoint.invoke.side_effect = invoke
    with pytest.raises(PublishError) as caught:
        d.run()
    assert caught.value.errors[0][1] is d.publish_error
    assert not d.actions("/getDefinition")
    assert [url.split("/")[-2] for url, _ in d.actions("/resume")] == ["sibling"]
    assert "missing" in caplog.text


def test_recovery_read_failure_does_not_skip_other_sources(deployment):
    d = deployment
    d.add_item(sources=[d.source("first"), d.source("second")])
    failed = False

    def invoke(method, url, **kwargs):
        nonlocal failed
        if d.imports() and url.endswith("/topology") and not failed:
            failed = True
            msg = "topology unavailable"
            raise RuntimeError(msg)
        return d.invoke(method, url, **kwargs)

    d.workspace.endpoint.invoke.side_effect = invoke
    with pytest.raises(PublishError):
        d.run()
    assert [url.split("/")[-2] for url, _ in d.actions("/resume")] == ["second"]


def test_polling_timeout_is_bounded_and_prevents_definition_update(deployment, monkeypatch, mocker):
    d = deployment
    d.add_item(sources=[d.source("source", "Updating")])
    clock = d.clock
    monkeypatch.setattr(constants, "RETRY_MAX_DURATION_SECONDS", 3)
    retry = mocker.patch("fabric_cicd._items._eventstream.handle_retry", side_effect=handle_retry)
    with pytest.raises(Exception, match=r"Maximum execution duration|Failed to publish"):
        d.run()
    assert 3 <= clock.now < 23
    assert retry.call_args.kwargs["max_duration"] == 3
    assert not d.imports()
    assert not d.actions("/pause")


def test_terminal_pause_failure_aborts_and_is_reported(deployment, caplog):
    d = deployment
    d.add_item()
    d.after_pause["source"] = "PauseFailed"
    with pytest.raises((PublishError, RuntimeError)):
        d.run()
    assert not d.imports()
    assert "pausefailed" in caplog.text


def test_stuck_pause_does_not_skip_other_recovery(deployment, monkeypatch, caplog):
    d = deployment
    d.add_item(sources=[d.source("first"), d.source("second")])
    monkeypatch.setattr(constants, "RETRY_MAX_DURATION_SECONDS", 3)
    d.after_pause["second"] = "Pausing"
    with pytest.raises(Exception, match=r"Maximum execution duration|Failed to publish"):
        d.run()
    assert [url.split("/")[-2] for url, _ in d.actions("/resume")] == ["first"]
    assert not d.imports()
    assert "resume it manually" in caplog.text


def test_all_recovery_errors_are_reported(deployment):
    d = deployment
    d.add_item(sources=[d.source("first"), d.source("second")])
    d.resume_errors = {"first": RuntimeError("first resume failed"), "second": RuntimeError("second resume failed")}
    with pytest.raises(PublishError) as caught:
        d.run()
    recovery_error = caught.value.errors[0][1]
    assert len(recovery_error.errors) == 2
    assert "first" in recovery_error.additional_info
    assert "second" in recovery_error.additional_info
    assert "first resume failed" in recovery_error.additional_info
    assert "second resume failed" in recovery_error.additional_info


def test_parallel_standard_contexts_have_independent_attempt_tracking(deployment):
    d = deployment
    d.add_item("first", sources=[d.source("first-source")])
    d.add_item("second", sources=[d.source("second-source")])
    barrier = Barrier(2, timeout=5)
    d.on_pause = barrier.wait
    d.run("standard")
    assert {url.split("/")[-2] for url, _ in d.actions("/resume")} == {"first-source", "second-source"}


def stage_dependencies(deployment, mocker, edges):
    deployment.workspace.contains_param_item_vars = True
    mocker.patch("fabric_cicd._items._bulk_publish_utils.build_dynamic_variable_dependency_graph", return_value=edges)
    mocker.patch("fabric_cicd._items._bulk_publish_utils.get_async_attributes_to_wait_for", return_value={})


@pytest.mark.parametrize("flag_enabled", [False, True])
def test_bulk_without_eventstreams_never_enters_lifecycle(deployment, flag_enabled):
    d = deployment
    d.add_item("notebook", "Notebook")
    if not flag_enabled:
        constants.FEATURE_FLAG.discard(FeatureFlag.ENABLE_EVENTSTREAM_SOURCE_PAUSE.value)
    publish_all_items(d.workspace)
    assert len(d.imports()) == 1


@pytest.mark.parametrize("exclusion", ["selection", "name", "folder-exclude", "folder-include", "scope"])
def test_bulk_excluded_eventstreams_leave_unrelated_publishers_on_original_path(deployment, exclusion):
    d = deployment
    item = d.add_item()
    item.folder_path = "/excluded/child"
    d.add_item("notebook", "Notebook")
    selections = {}
    if exclusion == "selection":
        constants.FEATURE_FLAG.add(FeatureFlag.ENABLE_ITEMS_TO_INCLUDE.value)
        selections["items_to_include"] = ["NOTEBOOK.notebook"]
    elif exclusion == "name":
        selections["item_name_exclude_regex"] = "^stream$"
    elif exclusion == "folder-exclude":
        constants.FEATURE_FLAG.add(FeatureFlag.ENABLE_EXCLUDE_FOLDER.value)
        selections["folder_path_exclude_regex"] = "^/excluded$"
    elif exclusion == "folder-include":
        constants.FEATURE_FLAG.add(FeatureFlag.ENABLE_INCLUDE_FOLDER.value)
        selections["folder_path_to_include"] = ["/included"]
    else:
        d.workspace.item_type_in_scope = ["Notebook"]
    publish_all_items(d.workspace, **selections)
    assert len(d.imports()) == 1
    assert not any("/eventstreams/" in url for _, url, _ in d.calls)


@pytest.mark.parametrize("new", [False, True])
@pytest.mark.parametrize("entry_point", ["public", "bulk"])
def test_bulk_source_pause_is_rejected_before_any_publish_side_effects(deployment, mocker, new, entry_point):
    d = deployment
    d.add_item(new=new)
    d.add_item("environment", "Environment")
    pre = mocker.patch.object(EnvironmentPublisher, "pre_publish_all")
    post = mocker.patch.object(EnvironmentPublisher, "post_publish_all")
    publish = publish_all_items if entry_point == "public" else ItemPublisher.publish_all_bulk
    with pytest.raises(InputError, match=r"standard publishing only.*Disable 'enable_bulk_publish'"):
        publish(d.workspace)
    pre.assert_not_called()
    post.assert_not_called()
    d.workspace._publish_folders.assert_not_called()
    d.workspace._publish_item.assert_not_called()
    d.workspace._publish_items.assert_not_called()
    assert not any(method != "GET" for method, _, _ in d.calls)


def test_flag_off_bulk_failure_keeps_existing_post_publish_behavior(deployment, mocker):
    d = deployment
    d.add_item()
    d.add_item("env", "Environment")
    constants.FEATURE_FLAG.discard(FeatureFlag.ENABLE_EVENTSTREAM_SOURCE_PAUSE.value)
    d.publish_error = RuntimeError("import failed")
    post = mocker.patch.object(EnvironmentPublisher, "post_publish_all")
    with pytest.raises(RuntimeError, match="import failed"):
        d.run("bulk")
    post.assert_not_called()
    assert not any("/eventstreams/" in url for _, url, _ in d.calls)


def test_flag_off_standard_failure_keeps_existing_post_publish_behavior(deployment, mocker):
    d = deployment
    d.add_item()
    constants.FEATURE_FLAG.discard(FeatureFlag.ENABLE_EVENTSTREAM_SOURCE_PAUSE.value)
    d.publish_error = RuntimeError("update failed")
    pause = mocker.patch.object(EventstreamPublisher, "pause_sources")
    post = mocker.patch.object(EventstreamPublisher, "post_publish_all")
    with pytest.raises(PublishError) as caught:
        d.run("standard")
    assert caught.value.errors[0][1] is d.publish_error
    pause.assert_not_called()
    post.assert_called_once_with()
    assert len(d.imports()) == 1
    assert not any("/eventstreams/" in url for _, url, _ in d.calls)


@pytest.mark.parametrize("import_fails", [False, True])
def test_flag_off_bulk_batches_bypass_source_management(deployment, mocker, import_fails):
    d = deployment
    d.add_item("first", sources=[d.source("first-source")])
    d.add_item("second", sources=[d.source("second-source")])
    constants.FEATURE_FLAG.discard(FeatureFlag.ENABLE_EVENTSTREAM_SOURCE_PAUSE.value)
    stage_dependencies(d, mocker, [("Eventstream.second", "Eventstream.first")])
    pause = mocker.patch.object(EventstreamPublisher, "pause_sources")
    post = mocker.patch.object(EventstreamPublisher, "post_publish_all")
    original_invoke = d.workspace.endpoint.invoke.side_effect

    def invoke(method, url, **kwargs):
        if import_fails and len(d.imports()) == 1 and url.endswith("/bulkImportDefinitions"):
            d.publish_error = RuntimeError("second import failed")
        return original_invoke(method, url, **kwargs)

    d.workspace.endpoint.invoke.side_effect = invoke
    if import_fails:
        with pytest.raises(RuntimeError, match="second import failed"):
            d.run("bulk")
        post.assert_not_called()
    else:
        d.run("bulk")
        post.assert_called_once_with()
    pause.assert_not_called()
    assert len(d.imports()) == 2
    assert not any("/eventstreams/" in url for _, url, _ in d.calls)
    d.workspace._refresh_deployed_items.assert_called_once()


@pytest.mark.parametrize(("mode", "pause_enabled"), [("standard", False), ("standard", True), ("bulk", False)])
def test_public_publish_selects_compatible_mode_with_source_pause_flag(deployment, mode, pause_enabled):
    d = deployment
    d.add_item()
    if mode == "standard":
        constants.FEATURE_FLAG.discard(FeatureFlag.ENABLE_BULK_PUBLISH.value)
    if not pause_enabled:
        constants.FEATURE_FLAG.discard(FeatureFlag.ENABLE_EVENTSTREAM_SOURCE_PAUSE.value)
    publish_all_items(d.workspace)
    assert d.workspace.bulk_publish_enabled == (mode == "bulk")
    assert len(d.actions("/bulkImportDefinitions")) == (1 if mode == "bulk" else 0)
    assert len(d.actions("/pause")) == (1 if pause_enabled else 0)
    assert len(d.actions("/resume")) == (1 if pause_enabled else 0)


def test_bulk_fallback_to_standard_still_pauses_sources(deployment, mocker):
    d = deployment
    d.add_item()
    mocker.patch("fabric_cicd.publish.get_bulk_publish_fallback_reasons", return_value=["unsupported item types"])
    publish_all_items(d.workspace)
    assert not d.workspace.bulk_publish_enabled
    assert not d.actions("/bulkImportDefinitions")
    assert len(d.imports()) == 1
    assert len(d.actions("/pause")) == len(d.actions("/resume")) == 1
