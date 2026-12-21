# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Eventstream source recovery in standard publishing and bulk compatibility checks."""

import base64
import json
import logging
from pathlib import Path
from threading import Barrier
from types import MethodType, SimpleNamespace
from unittest.mock import MagicMock

import pytest
from requests import Response

from fabric_cicd import constants, publish_all_items
from fabric_cicd._common._exceptions import InputError, InvokeError, ParameterFileError, PublishError
from fabric_cicd._common._fabric_endpoint import _format_invoke_log, handle_retry
from fabric_cicd._common._file import File
from fabric_cicd._common._item import Item
from fabric_cicd._items._base_publisher import ItemPublisher
from fabric_cicd._items._bulk_publish_utils import validate_bulk_eventstream_source_pause
from fabric_cicd._items._environment import EnvironmentPublisher
from fabric_cicd._items._eventstream import EventstreamPublisher, _get_definition_source_ids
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
        ws.environment_parameter = {}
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
            "_prepare_item_payload",
            "_prepare_publish_files",
            "_prepare_bulk_item_parts",
            "_apply_publish_filters",
            "_apply_folder_path_filters",
        ):
            getattr(ws, name).side_effect = MethodType(getattr(FabricWorkspace, name), ws)
        ws.endpoint.invoke.side_effect = self.invoke
        self.sources = {}
        self.definitions = {}
        self.missing_on_publish = set()
        self.transitions = {}
        self.calls = []
        self.pause_errors = {}
        self.resume_errors = {}
        self.accept_pause_on_error = set()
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
            definition = json.dumps({"sources": self.sources[item.guid]})
            definition_file = File(item.path, item.path / "eventstream.json")
            definition_file.contents = definition
            item.item_files = [definition_file]
            self.definitions[item.guid] = definition
            self.workspace._replace_logical_ids.side_effect = lambda contents: contents
            self.workspace._replace_parameters.side_effect = lambda file, _item: file.contents
            self.workspace._replace_find_values.side_effect = (
                lambda contents, _file, item: self.workspace._replace_parameters(
                    SimpleNamespace(contents=contents), item
                )
            )
            self.workspace._replace_workspace_ids.side_effect = lambda contents, _item: contents
        return item

    @staticmethod
    def source(source_id, status="Running", source_type="AzureEventHub"):
        return {"id": source_id, "name": source_id, "status": status, "type": source_type}

    @staticmethod
    def rejection(code="DataSourceOperationNotSupported", status=400):
        response = Response()
        response.status_code = status
        response._content = json.dumps({"errorCode": code}).encode()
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
            source = next((s for s in self.sources[guid] if s["id"] == source_id), None)
            if source is None:
                error = self.rejection("None", status=404)
                raise error
            if action == "pause":
                error = self.pause_errors.get(source_id)
                if error is None or source_id in self.accept_pause_on_error:
                    source["status"] = "Paused"
                if self.on_pause is not None:
                    self.on_pause()
            else:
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
                self.sources[guid] = [
                    s for s in sources if s["id"] not in self.remove_on_publish | self.missing_on_publish
                ]
            if "updateDefinition" in url:
                guid = url.split("/")[-2]
                part = next(
                    part for part in kwargs["body"]["definition"]["parts"] if part["path"] == "eventstream.json"
                )
                self.definitions[guid] = base64.b64decode(part["payload"]).decode()
            return {"body": {"importItemDefinitionsDetails": []}}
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
    monkeypatch.delenv(constants.EnvVar.RETRY_DELAY_OVERRIDE_SECONDS.value, raising=False)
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
    mocker.patch.object(File, "__post_init__", return_value=None)
    clock = d.clock

    def sleep(delay):
        clock.now += delay

    fake_time = SimpleNamespace(time=lambda: clock.now, sleep=sleep)
    mocker.patch("fabric_cicd._common._fabric_endpoint.time", fake_time)
    mocker.patch("fabric_cicd._items._eventstream.time", fake_time)
    return d


def test_pause_update_resume_and_preserve_inactive_sources(deployment):
    """Pause running sources before updating and restore only the managed sources."""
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


def test_parameter_rejection_precedes_source_pause(deployment):
    """A strict parameterization failure must not pause or resume any live source."""
    d = deployment
    d.add_item(sources=[d.source("hub"), d.source("sample", source_type="SampleData")])
    d.workspace._prepare_publish_files.side_effect = ParameterFileError(
        "strict rule found no match", logging.getLogger(__name__)
    )

    with pytest.raises(PublishError):
        d.run()

    assert not any("/eventstreams/" in url for _, url, _ in d.calls)
    assert d.imports() == []


def test_payload_prepared_once_and_reused_after_pause(deployment):
    """The validated payload is published as-is after pausing, without reprocessing the files."""
    d = deployment
    d.add_item()
    d.run()

    assert d.workspace._prepare_publish_files.call_count == 1
    assert len(d.actions("/pause")) == 1
    assert len(d.imports()) == 1


@pytest.mark.parametrize("case", ["flag-off", "new", "empty"])
def test_no_source_calls_when_not_needed(deployment, case, mocker):
    """Bypass source management when disabled or no existing item needs it."""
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
    """Exclude filtered items before any topology reads or source mutations."""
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


@pytest.mark.parametrize("initial", ["Updating", "Resuming", "Pausing"])
def test_preexisting_transitions_are_not_managed_by_library(deployment, initial):
    """Leave sources already transitioning untouched rather than taking ownership."""
    d = deployment
    d.add_item(sources=[d.source("source", initial)])
    d.run()
    assert not d.actions("/pause")
    assert not d.actions("/resume")
    assert len(d.imports()) == 1
    assert len(d.actions("/topology")) == 1


@pytest.mark.parametrize("stale_status", ["Running", "missing"])
def test_successful_pause_requires_topology_confirmation(deployment, stale_status):
    """Require observed pause completion instead of trusting a successful response."""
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
    if stale_status == "missing":
        with pytest.raises(PublishError) as caught:
            d.run()
        assert "missing from topology" in str(caught.value.errors[0][1])
        assert not d.imports()
    else:
        d.run()
        assert len(d.imports()) == 1
        assert d.clock.now == 4
    assert len(d.actions("/resume")) == 1
    assert d.sources[item.guid][0]["status"] == "Running"
    assert stale_returned


@pytest.mark.parametrize("settles", [False, True])
@pytest.mark.parametrize("source_status", ["Pausing", "NewTransition"])
def test_pause_waits_for_paused_before_definition_update(deployment, settles, mocker, source_status):
    """Wait for Paused before updating, bounding waits and recovering siblings on timeout."""
    d = deployment
    item = d.add_item(sources=[d.source("source"), d.source("sibling")])
    mocker.patch("fabric_cicd.constants.RETRY_MAX_DURATION_SECONDS", 3)
    retry = mocker.patch("fabric_cicd._items._eventstream.handle_retry", wraps=handle_retry)

    def on_pause():
        if d.actions("/pause")[-1][0].endswith("/source/pause"):
            d.sources[item.guid][0]["status"] = source_status
            if settles:
                d.transitions[item.guid, "source"] = ["Paused"]

    d.on_pause = on_pause

    def invoke(method, url, **kwargs):
        if "updateDefinition" in url or url.endswith("/source/resume"):
            assert d.sources[item.guid][0]["status"] == "Paused"
        return d.invoke(method, url, **kwargs)

    d.workspace.endpoint.invoke.side_effect = invoke
    if settles:
        d.run()
        assert len(d.imports()) == 1
        assert d.clock.now == 4
        assert retry.call_count == 1
        assert retry.call_args.kwargs["max_duration"] == 3
        assert retry.call_args.kwargs["start_time"] == 0
    else:
        with pytest.raises(PublishError) as caught:
            d.run()
        assert type(caught.value.errors[0][1]) is Exception
        assert "Maximum execution duration (3 seconds) exceeded" in str(caught.value.errors[0][1])
        assert not d.imports()
        assert not any(url.endswith("/source/resume") for url, _ in d.actions("/resume"))
        assert [call.kwargs["response_retry_after"] for call in retry.call_args_list] == [5] * 4
        assert [call.kwargs["attempt"] for call in retry.call_args_list] == [1, 2, 1, 2]
        assert [call.kwargs["max_duration"] for call in retry.call_args_list] == [3] * 4
        assert [call.kwargs["start_time"] for call in retry.call_args_list] == [0, 0, 4, 4]
        assert d.clock.now == 8
    assert d.sources[item.guid][1]["status"] == "Running"


def test_unconfirmed_pause_still_running_warns_without_invalid_resume(deployment, caplog):
    """Warn when an accepted pause is unconfirmed and topology still reports Running."""
    d = deployment
    item = d.add_item(sources=[d.source("accepted"), d.source("failed")])
    d.pause_errors["failed"] = RuntimeError("sibling pause failed")

    def invoke(method, url, **kwargs):
        result = d.invoke(method, url, **kwargs)
        if url.endswith("/accepted/pause"):
            d.sources[item.guid][0]["status"] = "Running"
        return result

    d.workspace.endpoint.invoke.side_effect = invoke
    with pytest.raises(PublishError):
        d.run()
    assert not d.imports()
    assert not d.actions("/resume")
    assert f"Eventstream '{item.name}' source 'accepted' was not confirmed before recovery" in caplog.text
    assert "may pause later" in caplog.text


@pytest.mark.parametrize("phase", ["pause", "resume"])
def test_source_readiness_polling_caps_backoff_at_five_seconds(deployment, mocker, phase):
    """Keep pause and resume readiness checks responsive after the initial backoff."""
    d = deployment
    item = d.add_item()
    retry = mocker.patch("fabric_cicd._items._eventstream.handle_retry", wraps=handle_retry)

    def delay_readiness():
        d.sources[item.guid][0]["status"] = "Pausing"
        d.transitions[item.guid, "source"] = ["Pausing", "Pausing", "Paused"]

    if phase == "pause":
        d.on_pause = delay_readiness
    else:

        def invoke(method, url, **kwargs):
            result = d.invoke(method, url, **kwargs)
            if "updateDefinition" in url:
                delay_readiness()
            return result

        d.workspace.endpoint.invoke.side_effect = invoke

    d.run()
    assert [call.kwargs["attempt"] for call in retry.call_args_list] == [1, 2, 3]
    assert [call.kwargs["response_retry_after"] for call in retry.call_args_list] == [5] * 3
    assert d.clock.now == 4 + 5 + 5
    assert len(d.imports()) == 1
    assert len(d.actions("/resume")) == 1
    assert d.sources[item.guid][0]["status"] == "Running"


@pytest.mark.parametrize("delay", ["0", "0.5"])
def test_source_polling_honors_shared_retry_delay_override(deployment, monkeypatch, delay):
    """Use the shared retry-delay override when polling source readiness."""
    d = deployment
    item = d.add_item()
    monkeypatch.setenv(constants.EnvVar.RETRY_DELAY_OVERRIDE_SECONDS.value, delay)

    def on_pause():
        d.sources[item.guid][0]["status"] = "Pausing"
        d.transitions[item.guid, "source"] = ["Paused"]

    d.on_pause = on_pause
    d.run()
    assert d.clock.now == float(delay)
    assert len(d.imports()) == 1
    assert len(d.actions("/resume")) == 1


@pytest.mark.parametrize("source_status", ["Pausing", "NewTransition"])
def test_resume_waits_for_paused_after_update(deployment, source_status):
    """Wait for retained sources to settle after updating without resuming removed sources."""
    d = deployment
    item = d.add_item(sources=[d.source("removed"), d.source("source", source_type="SampleData"), d.source("sibling")])
    d.remove_on_publish.add("removed")
    d.workspace._replace_parameters.side_effect = lambda _file, _item: json.dumps({
        "sources": [d.source("source", source_type="SampleData"), d.source("sibling")]
    })
    original_invoke = d.workspace.endpoint.invoke.side_effect

    def invoke(method, url, **kwargs):
        if "updateDefinition" in url:
            result = original_invoke(method, url, **kwargs)
            d.sources[item.guid][0]["status"] = source_status
            d.transitions[item.guid, "source"] = ["Paused"]
            return result
        if url.endswith("/source/resume"):
            assert d.sources[item.guid][0]["status"] == "Paused"
        return original_invoke(method, url, **kwargs)

    d.workspace.endpoint.invoke.side_effect = invoke
    d.run()
    assert [url.split("/")[-2] for url, _ in d.actions("/resume")] == ["source", "sibling"]
    assert [kwargs["body"] for url, kwargs in d.actions("/resume") if url.endswith("/source/resume")] == [
        {"startType": "Now"}
    ]
    assert not d.actions("/getDefinition")
    assert d.clock.now == 4
    assert all(source["status"] == "Running" for source in d.sources[item.guid])


@pytest.mark.parametrize("status", ["PauseFailed", "Unknown", "Stopped", "NewTransition"])
def test_pause_confirmation_times_out_for_any_nonready_state(deployment, status, mocker):
    """Bound pause confirmation for every nonready state without blocking sibling recovery."""
    d = deployment
    item = d.add_item(sources=[d.source("source"), d.source("sibling")])
    mocker.patch("fabric_cicd.constants.RETRY_MAX_DURATION_SECONDS", 3)

    def on_pause():
        d.sources[item.guid][0]["status"] = status

    d.on_pause = on_pause
    with pytest.raises(PublishError) as caught:
        d.run()
    error = caught.value.errors[0][1]
    assert type(error) is Exception
    assert "Maximum execution duration (3 seconds) exceeded" in str(error)
    assert not d.imports()
    assert d.clock.now == (4 if status in {"PauseFailed", "Unknown"} else 8)
    assert d.sources[item.guid][1]["status"] == "Running"


@pytest.mark.parametrize("status", ["Unknown", "PauseFailed", "Resumed", "ResumeFailed"])
def test_recovery_accepts_valid_resume_states(deployment, status):
    """Resume immediately when topology reports an accepted recovery state."""
    d = deployment
    item = d.add_item()

    def invoke(method, url, **kwargs):
        result = d.invoke(method, url, **kwargs)
        if "updateDefinition" in url:
            d.sources[item.guid][0]["status"] = status
        if url.endswith("/source/resume"):
            assert result == {"body": {}}
        return result

    d.workspace.endpoint.invoke.side_effect = invoke
    d.run()
    assert len(d.actions("/resume")) == 1
    assert d.clock.now == 0


@pytest.mark.parametrize("publish_fails", [False, True])
@pytest.mark.parametrize("failure", ["timeout", "topology-read"])
@pytest.mark.parametrize("source_status", ["Pausing", "NewTransition"])
def test_nonready_resume_failure_recovers_sibling_and_preserves_publish_error(
    deployment, mocker, publish_fails, failure, caplog, source_status
):
    """Recover siblings after readiness failures while preserving the original update error."""
    d = deployment
    item = d.add_item(sources=[d.source("first"), d.source("sibling")])
    mocker.patch("fabric_cicd.constants.RETRY_MAX_DURATION_SECONDS", 4)
    if publish_fails:
        d.publish_error = RuntimeError("update response lost")

    topology_error = RuntimeError("topology unavailable")
    read_failed = False

    def invoke(method, url, **kwargs):
        nonlocal read_failed
        if "updateDefinition" in url:
            d.sources[item.guid][0]["status"] = source_status
        if failure == "topology-read" and url.endswith("/topology") and d.imports() and not read_failed:
            read_failed = True
            d.calls.append((method, url, kwargs))
            raise topology_error
        return d.invoke(method, url, **kwargs)

    d.workspace.endpoint.invoke.side_effect = invoke
    with pytest.raises(PublishError) as caught:
        d.run()
    primary = caught.value.errors[0][1]
    if publish_fails:
        assert primary is d.publish_error
    else:
        recovery_error = primary.errors[0][1]
        if failure == "timeout":
            assert type(recovery_error) is Exception
            assert "Maximum execution duration (4 seconds) exceeded" in str(recovery_error)
        else:
            assert recovery_error is topology_error
    assert d.clock.now == (4 if failure == "timeout" else 0)
    assert [url.split("/")[-2] for url, _ in d.actions("/resume")] == ["sibling"]
    assert d.sources[item.guid][1]["status"] == "Running"
    assert (
        "Maximum execution duration (4 seconds) exceeded" if failure == "timeout" else "topology unavailable"
    ) in caplog.text


@pytest.mark.parametrize(
    ("code", "status"),
    [
        ("DataSourceStatusConflict", 409),
        ("InvalidRequest", 409),
        ("InvalidRequest", 400),
        ("DataSourceStatusConflict", 400),
        ("None", 404),
    ],
)
def test_resume_does_not_retry_api_failures_after_valid_state(deployment, code, status, caplog):
    """Report rejected resumes once, advise manual recovery, and continue with siblings."""
    d = deployment
    d.add_item(sources=[d.source("first"), d.source("sibling")])
    error = d.rejection(code, status=status)
    d.resume_errors["first"] = error
    with pytest.raises(PublishError) as caught:
        d.run()
    assert caught.value.errors[0][1].errors[0][1] is error
    assert [url.split("/")[-2] for url, _ in d.actions("/resume")] == ["first", "sibling"]
    assert len(d.imports()) == 1
    assert "resume it manually" in caplog.text
    assert d.clock.now == 0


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
    """Recover all attempted pauses, including accepted requests whose responses were lost."""
    d = deployment
    item = d.add_item(sources=[d.source("first"), d.source("second"), d.source("unattempted")])
    error = RuntimeError("pause response lost") if accepted else d.rejection()
    d.pause_errors[failed_source] = error
    if accepted:
        d.accept_pause_on_error.add(failed_source)
    if resume_fails:
        d.resume_errors["first"] = RuntimeError("recovery rejected")
    with pytest.raises(PublishError) as caught:
        d.run()
    primary = caught.value.errors[0][1]
    assert primary is error
    assert not d.imports()
    attempted = ["first"] if failed_source == "first" else ["first", "second"]
    assert [url.split("/")[-2] for url, _ in d.actions("/pause")] == attempted
    expected_resumes = attempted if accepted else [source_id for source_id in attempted if source_id != failed_source]
    assert [url.split("/")[-2] for url, _ in d.actions("/resume")] == expected_resumes
    statuses = {source["id"]: source["status"] for source in d.sources[item.guid]}
    assert statuses["first"] == ("Paused" if resume_fails else "Running")
    assert statuses["second"] == "Running"
    assert statuses["unattempted"] == "Running"


@pytest.mark.parametrize("publish_fails", [False, True])
def test_attempt_all_recovery_and_preserve_primary_failure(deployment, publish_fails, caplog):
    """Continue recovery after a resume failure without masking an earlier update failure."""
    d = deployment
    d.add_item(sources=[d.source("first"), d.source("second")])
    d.resume_errors["first"] = RuntimeError("resume rejected")
    if publish_fails:
        d.publish_error = RuntimeError("definition rejected")
    with pytest.raises(PublishError) as caught:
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


def test_lost_pause_response_waits_for_paused_before_recovery(deployment, caplog):
    """Wait for an accepted pause with a lost response before attempting its recovery."""
    d = deployment
    item = d.add_item(sources=[d.source("first"), d.source("delayed"), d.source("unattempted")])
    error = RuntimeError("pause response lost")
    d.pause_errors["delayed"] = error
    d.accept_pause_on_error.add("delayed")

    def delay_pause_visibility():
        if d.actions("/pause")[-1][0].endswith("/delayed/pause"):
            d.sources[item.guid][1]["status"] = "Pausing"
            d.transitions[item.guid, "delayed"] = ["Pausing"] * 5 + ["Paused"]

    d.on_pause = delay_pause_visibility
    with pytest.raises(PublishError) as caught:
        d.run()
    primary = caught.value.errors[0][1]
    assert primary is error
    assert not d.imports()
    assert [url.split("/")[-2] for url, _ in d.actions("/resume")] == ["first", "delayed"]
    assert all(source["status"] == "Running" for source in d.sources[item.guid])
    assert d.clock.now > 0
    assert "resume it manually" not in caplog.text


def test_successful_pause_is_recovered_after_sibling_request_failure(deployment, caplog):
    """Recover a delayed successful pause even when a sibling pause request fails."""
    d = deployment
    item = d.add_item(sources=[d.source("delayed"), d.source("sibling")])
    d.pause_errors["sibling"] = d.rejection()

    def delay_pause_visibility():
        if d.actions("/pause")[-1][0].endswith("/delayed/pause"):
            d.sources[item.guid][0]["status"] = "Pausing"
            d.transitions[item.guid, "delayed"] = ["Pausing"] * 3 + ["Paused"]

    d.on_pause = delay_pause_visibility
    with pytest.raises(PublishError) as caught:
        d.run()
    assert caught.value.errors[0][1] is d.pause_errors["sibling"]
    assert not d.imports()
    assert [url.split("/")[-2] for url, _ in d.actions("/resume")] == ["delayed"]
    assert d.sources[item.guid][0]["status"] == "Running"
    assert "source 'delayed' failed" not in caplog.text


@pytest.mark.parametrize(
    ("initial", "settled"), [("Updating", "Paused"), ("Resuming", "Paused"), ("Resuming", "Running")]
)
def test_recovery_waits_for_temporary_states_to_settle(deployment, initial, settled):
    """Wait through temporary recovery states and avoid resuming an already running source."""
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
    assert len(d.actions("/resume")) == (0 if settled == "Running" else 1)
    assert d.sources[item.guid][0]["status"] == "Running"
    assert d.clock.now == 4


def test_pause_rejection_preserves_error_and_checks_running_state(deployment, caplog):
    """Abort on pause rejection and preserve its error without resuming a running source."""
    d = deployment
    d.add_item()
    error = d.rejection("InvalidRequest")
    d.pause_errors["source"] = error
    with pytest.raises(PublishError) as caught:
        d.run()
    assert caught.value.errors[0][1] is error
    assert d.clock.now == 0
    assert not d.actions("/resume")
    assert len(d.actions("/topology")) == 2
    assert not d.imports()
    assert "InvalidRequest" in caplog.text
    assert "resume it manually" not in caplog.text


@pytest.mark.parametrize("diagnostics", ["other-code", "absent", "malformed"])
def test_api_error_diagnostics_do_not_control_recovery(deployment, caplog, diagnostics):
    """Base recovery on topology rather than parsing optional API error diagnostics."""
    d = deployment
    d.add_item()
    error = d.rejection("InvalidRequest")
    if diagnostics == "absent":
        error.additional_info = None
    elif diagnostics == "malformed":
        error.additional_info = "Response Headers:\nnot-json"
    d.pause_errors["source"] = error
    d.accept_pause_on_error.add("source")
    with pytest.raises(PublishError) as caught:
        d.run()
    assert caught.value.errors[0][1] is error
    assert d.clock.now == 0
    assert len(d.actions("/resume")) == 1
    assert "resume it manually" not in caplog.text


def test_uncertain_pause_remaining_running_does_not_issue_invalid_resume(deployment, caplog):
    """Recover paused siblings but leave a still-running source alone after a lost response."""
    d = deployment
    item = d.add_item(sources=[d.source("first"), d.source("uncertain")])
    error = RuntimeError("pause response lost")
    d.pause_errors["uncertain"] = error
    with pytest.raises(PublishError) as caught:
        d.run()
    primary = caught.value.errors[0][1]
    assert primary is error
    assert not d.imports()
    assert [url.split("/")[-2] for url, _ in d.actions("/resume")] == ["first"]
    assert all(source["status"] == "Running" for source in d.sources[item.guid])
    assert d.clock.now == 0
    assert "source 'uncertain' was not confirmed before recovery" in caplog.text
    assert "resume it manually" not in caplog.text


def test_publish_failure_recovers_sources_without_retrying(deployment):
    """Recover paused sources after a rejected update without retrying that update."""
    d = deployment
    item = d.add_item()
    d.publish_error = RuntimeError("definition rejected")
    with pytest.raises(PublishError) as caught:
        d.run()
    primary = caught.value.errors[0][1]
    assert primary is d.publish_error
    assert len(d.imports()) == 1
    assert len(d.actions("/resume")) == 1
    assert d.sources[item.guid][0]["status"] == "Running"


@pytest.mark.parametrize("source_type", ["NewSourceType", None])
def test_source_types_are_not_filtered_by_the_library(deployment, source_type):
    """Manage unfamiliar or unspecified source types using the default resume policy."""
    d = deployment
    source = d.source("source", source_type=source_type)
    if source_type is None:
        del source["type"]
    d.add_item(sources=[source])
    d.run()
    assert len(d.actions("/pause")) == 1
    assert [kwargs["body"] for _, kwargs in d.actions("/resume")] == [{"startType": "WhenLastStopped"}]


@pytest.mark.parametrize("replaced", [False, True])
@pytest.mark.parametrize("source_name", ["Bicycles1", None])
def test_successful_update_skips_omitted_source_and_recovers_retained_source(deployment, replaced, source_name, caplog):
    """Use the processed submitted definition to skip removed sources and log their identity."""
    d = deployment
    caplog.set_level("DEBUG", logger="fabric_cicd._items._eventstream")
    item = d.add_item(
        sources=[d.source("source", source_type="SampleData"), d.source("sibling", source_type="SampleData")]
    )
    d.sources[item.guid][0]["name"] = source_name
    d.remove_on_publish.add("source")
    published_sources = [d.source("sibling")]
    if replaced:
        published_sources.append(d.source("replacement", "Paused"))
    d.workspace._replace_parameters.side_effect = lambda _file, _item: json.dumps({"sources": published_sources})
    assert "source" in {source["id"] for source in json.loads(item.item_files[0].contents)["sources"]}
    original_invoke = d.workspace.endpoint.invoke.side_effect

    def invoke(method, url, **kwargs):
        result = original_invoke(method, url, **kwargs)
        if "updateDefinition" in url and replaced:
            d.sources[item.guid].append(d.source("replacement", "Paused"))
        return result

    d.workspace.endpoint.invoke.side_effect = invoke
    d.run()
    assert not d.actions("/getDefinition")
    assert json.loads(d.definitions[item.guid])["sources"] == published_sources
    assert [url.split("/")[-2] for url, _ in d.actions("/resume")] == ["sibling"]
    assert d.sources[item.guid][0]["status"] == "Running"
    removal_records = [record for record in caplog.records if "skipping resume" in record.getMessage()]
    assert len(removal_records) == 1
    assert removal_records[0].levelname == "DEBUG"
    assert removal_records[0].getMessage() == (
        f"Eventstream '{item.name}' source '{source_name or 'source'}' was not found; skipping resume."
    )
    if replaced:
        assert next(s for s in d.sources[item.guid] if s["id"] == "replacement")["status"] == "Paused"


@pytest.mark.parametrize("missing_via", ["topology", "resume"])
def test_unexpectedly_missing_retained_source_is_reported_and_recovers_sibling(deployment, missing_via):
    """Report missing retained sources rather than treating topology or HTTP 404 as removal."""
    d = deployment
    d.add_item(sources=[d.source("source"), d.source("sibling")])
    if missing_via == "topology":
        d.missing_on_publish.add("source")
    else:
        d.resume_errors["source"] = d.rejection("None", status=404)
    with pytest.raises(PublishError) as caught:
        d.run()
    error = caught.value.errors[0][1].errors[0][1]
    if missing_via == "resume":
        assert isinstance(error, InvokeError)
        assert "Response Status: 404" in error.additional_info
        assert '"errorCode": "None"' in error.additional_info
    else:
        assert "missing from topology" in str(error)
    assert not d.actions("/getDefinition")
    assert [url.split("/")[-2] for url, _ in d.actions("/resume")] == (
        ["source", "sibling"] if missing_via == "resume" else ["sibling"]
    )


@pytest.mark.parametrize("contents", ["not-json", '{"sources": {}}', "{}", '{"sources": [{}]}'])
def test_invalid_submitted_definition_warns_and_recovers_all_sources(deployment, contents, caplog):
    """Recover every attempted source once if deletion detection cannot parse the definition."""
    d = deployment
    caplog.set_level("WARNING", logger="fabric_cicd._items._eventstream")
    d.add_item(sources=[d.source("source"), d.source("sibling")])
    d.workspace._replace_parameters.side_effect = lambda _file, _item: contents
    d.run()
    assert not d.actions("/getDefinition")
    assert [url.split("/")[-2] for url, _ in d.actions("/resume")] == ["source", "sibling"]
    assert caplog.text.count("Could not read the submitted definition") == 1
    assert "Attempting recovery for every source" in caplog.text
    assert "skipping resume" not in caplog.text


def test_definition_source_ids_match_case_insensitively(deployment):
    """Resume a retained source when its UUID casing differs in the definition."""
    d = deployment
    source_id = "aabbccdd-1234-4567-89ab-123456789abc"
    item = d.add_item(sources=[d.source(source_id)])
    d.workspace._replace_parameters.side_effect = lambda _file, _item: json.dumps({
        "sources": [d.source(source_id.upper())]
    })
    d.run()
    assert [url.split("/")[-2] for url, _ in d.actions("/resume")] == [source_id]
    assert d.sources[item.guid][0]["status"] == "Running"


def test_missing_submitted_definition_does_not_skip_recovery(deployment):
    """Attempt normal recovery when the processed definition file is unavailable."""
    d = deployment
    item = d.add_item(sources=[d.source("source"), d.source("sibling")])

    def invoke(method, url, **kwargs):
        result = d.invoke(method, url, **kwargs)
        if "updateDefinition" in url:
            item.item_files = []
        return result

    d.workspace.endpoint.invoke.side_effect = invoke
    d.run()
    assert not d.actions("/getDefinition")
    assert [url.split("/")[-2] for url, _ in d.actions("/resume")] == ["source", "sibling"]


@pytest.mark.parametrize("retained", [False, True])
def test_multiple_removed_sources_share_submitted_definition_ids(deployment, mocker, retained):
    """Parse submitted source IDs once, including when every source was removed."""
    d = deployment
    parse_ids = mocker.patch(
        "fabric_cicd._items._eventstream._get_definition_source_ids", wraps=_get_definition_source_ids
    )
    d.add_item(sources=[d.source("first"), d.source("second"), d.source("sibling")])
    d.remove_on_publish.update({"first", "second"})
    if not retained:
        d.remove_on_publish.add("sibling")
    d.workspace._replace_parameters.side_effect = lambda _file, _item: json.dumps({
        "sources": [d.source("sibling")] if retained else []
    })
    d.run()
    assert not d.actions("/getDefinition")
    assert parse_ids.call_count == 1
    assert [url.split("/")[-2] for url, _ in d.actions("/resume")] == (["sibling"] if retained else [])


def test_failed_update_preserves_error_when_missing_source_resume_fails(deployment, caplog):
    """Never infer removal after an uncertain update or mask its error during recovery."""
    d = deployment
    item = d.add_item(sources=[d.source("source"), d.source("sibling")])
    d.publish_error = RuntimeError("update response lost")
    d.workspace._replace_parameters.side_effect = lambda _file, _item: json.dumps({"sources": [d.source("sibling")]})

    def invoke(method, url, **kwargs):
        if "updateDefinition" in url:
            d.sources[item.guid] = [s for s in d.sources[item.guid] if s["id"] != "source"]
            d.definitions[item.guid] = item.item_files[0].contents
        return d.invoke(method, url, **kwargs)

    d.workspace.endpoint.invoke.side_effect = invoke
    with pytest.raises(PublishError) as caught:
        d.run()
    assert caught.value.errors[0][1] is d.publish_error
    assert not d.actions("/getDefinition")
    assert [url.split("/")[-2] for url, _ in d.actions("/resume")] == ["sibling"]
    assert "source 'source'" in caplog.text


def test_recovery_topology_read_failure_is_reported_and_sibling_is_recovered(deployment):
    """Report a failed recovery topology read and still recover the next source."""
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
    with pytest.raises(PublishError) as caught:
        d.run()
    assert "topology unavailable" in str(caught.value.errors[0][1].errors[0][1])
    assert failed
    assert not d.actions("/getDefinition")
    assert [url.split("/")[-2] for url, _ in d.actions("/resume")] == ["second"]


def test_topology_failure_prevents_definition_update(deployment):
    """Abort before pause requests or updates when initial topology discovery fails."""
    d = deployment
    d.add_item()
    error = RuntimeError("topology unavailable")
    d.workspace.endpoint.invoke.side_effect = error
    with pytest.raises(PublishError) as caught:
        d.run()
    assert caught.value.errors[0][1] is error
    assert not d.imports()
    assert not d.actions("/pause")


def test_all_recovery_errors_are_reported(deployment):
    """Aggregate every source recovery failure with its identity and error message."""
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
    """Keep pause-attempt tracking independent across concurrently published Eventstreams."""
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
    """Publish unrelated item types in bulk regardless of the source-pause flag."""
    d = deployment
    d.add_item("notebook", "Notebook")
    if not flag_enabled:
        constants.FEATURE_FLAG.discard(FeatureFlag.ENABLE_EVENTSTREAM_SOURCE_PAUSE.value)
    publish_all_items(d.workspace)
    assert len(d.imports()) == 1


@pytest.mark.parametrize("exclusion", ["selection", "name", "folder-exclude", "folder-include", "scope"])
def test_bulk_excluded_eventstreams_leave_unrelated_publishers_on_original_path(deployment, exclusion):
    """Allow unrelated bulk publishing when every Eventstream is excluded."""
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
@pytest.mark.parametrize("entry_point", ["public", "validation"])
def test_bulk_source_pause_is_rejected_before_any_publish_side_effects(deployment, mocker, new, entry_point):
    """Reject incompatible bulk source management before publisher hooks or mutations."""
    d = deployment
    d.add_item(new=new)
    d.add_item("environment", "Environment")
    pre = mocker.patch.object(EnvironmentPublisher, "pre_publish_all")
    post = mocker.patch.object(EnvironmentPublisher, "post_publish_all")
    publish = publish_all_items if entry_point == "public" else validate_bulk_eventstream_source_pause
    with pytest.raises(InputError, match=r"standard publishing only.*Disable 'enable_bulk_publish'"):
        publish(d.workspace)
    assert not d.workspace.bulk_publish_enabled
    pre.assert_not_called()
    post.assert_not_called()
    d.workspace._publish_folders.assert_not_called()
    d.workspace._publish_item.assert_not_called()
    d.workspace._publish_items.assert_not_called()
    assert not any(method != "GET" for method, _, _ in d.calls)


def test_flag_off_bulk_failure_keeps_existing_post_publish_behavior(deployment, mocker):
    """Preserve bulk failure behavior when Eventstream source management is disabled."""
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
    """Retain standard post-publish cleanup without source management when disabled."""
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
    """Keep dependency-batched bulk imports and their failure behavior free of source calls."""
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
    """Select compatible standard or bulk publishing based on the enabled feature flags."""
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
    """Apply source management when bulk eligibility checks fall back to standard publishing."""
    d = deployment
    d.add_item()
    mocker.patch("fabric_cicd.publish.get_bulk_publish_fallback_reasons", return_value=["unsupported item types"])
    publish_all_items(d.workspace)
    assert not d.workspace.bulk_publish_enabled
    assert not d.actions("/bulkImportDefinitions")
    assert len(d.imports()) == 1
    assert len(d.actions("/pause")) == len(d.actions("/resume")) == 1
