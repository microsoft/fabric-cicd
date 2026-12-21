# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Functions to process and deploy Eventstream item."""

import json
import logging
import time
from dataclasses import dataclass

from fabric_cicd import FabricWorkspace, constants
from fabric_cicd._common._exceptions import PublishError
from fabric_cicd._common._fabric_endpoint import handle_retry
from fabric_cicd._common._item import Item
from fabric_cicd._items._base_publisher import ItemPublisher
from fabric_cicd.constants import FeatureFlag, ItemType

logger = logging.getLogger(__name__)
_SOURCE_POLL_BASE_DELAY_SECONDS = 2


@dataclass
class _SourcePauseAttempt:
    """Track a pause request that may need recovery, including lost responses."""

    guid: str
    source: dict
    eventstream_name: str
    confirmed_paused: bool = False


def _get_topology_sources(fabric_workspace_obj: FabricWorkspace, eventstream_guid: str) -> list[dict]:
    """Return every source in the eventstream's topology."""
    response = fabric_workspace_obj.endpoint.invoke(
        method="GET",
        url=f"{fabric_workspace_obj.base_api_url}/eventstreams/{eventstream_guid}/topology",
    )
    return response["body"].get("sources", [])


def _pause_source(fabric_workspace_obj: FabricWorkspace, eventstream_guid: str, source: dict) -> None:
    """Pause a single eventstream source."""
    logger.info("%sPausing Eventstream source '%s'", constants.INDENT, source.get("name", source["id"]))
    fabric_workspace_obj.endpoint.invoke(
        method="POST",
        url=f"{fabric_workspace_obj.base_api_url}/eventstreams/{eventstream_guid}/sources/{source['id']}/pause",
    )


def _get_definition_source_ids(contents: str | bytes) -> set[str]:
    """Require an explicit source list before using the submitted definition to skip recovery."""
    sources = json.loads(contents)["sources"]
    if not isinstance(sources, list) or any(
        not isinstance(source, dict) or not isinstance(source.get("id"), str) or not source["id"] for source in sources
    ):
        msg = "Eventstream definition contains an invalid sources list"
        raise ValueError(msg)
    return {source["id"].lower() for source in sources}


def _wait_for_source_status(
    fabric_workspace_obj: FabricWorkspace, eventstream_guid: str, source: dict, ready_statuses: set[str]
) -> str:
    """Observe a usable source state within a bounded time before issuing the next operation."""
    start_time = time.time()
    label = f"Eventstream '{eventstream_guid}' source '{source.get('name') or source['id']}'"
    iteration = 1
    while True:
        current_source = next(
            (
                current
                for current in _get_topology_sources(fabric_workspace_obj, eventstream_guid)
                if current.get("id") == source["id"]
            ),
            None,
        )
        if current_source is None:
            msg = f"{label} is missing from topology; cannot confirm its state"
            raise RuntimeError(msg)
        status = current_source.get("status", "")
        if status.lower() in ready_statuses:
            return status.lower()
        # Cap readiness backoff so paused sources can resume promptly
        handle_retry(
            attempt=iteration,
            base_delay=_SOURCE_POLL_BASE_DELAY_SECONDS,
            response_retry_after=5,
            max_duration=constants.RETRY_MAX_DURATION_SECONDS,
            start_time=start_time,
            prepend_message=f"Waiting for {label} to reach {sorted(ready_statuses)}; current status: '{status}'.",
        )
        iteration += 1


def _resume_source(fabric_workspace_obj: FabricWorkspace, attempt: _SourcePauseAttempt) -> None:
    """Resume Sample Data from now and other sources from where they last stopped."""
    eventstream_guid, source = attempt.guid, attempt.source
    status = _wait_for_source_status(
        fabric_workspace_obj,
        eventstream_guid,
        source,
        {"unknown", "paused", "pausefailed", "resumed", "resumefailed", "running"},
    )
    if status == "running":
        if not attempt.confirmed_paused:
            logger.warning(
                "Pause for Eventstream '%s' source '%s' was not confirmed before recovery; "
                "the source still reports Running and may pause later. Check its state in Fabric.",
                attempt.eventstream_name or eventstream_guid,
                source.get("name") or source["id"],
            )
        return
    logger.info("%sResuming Eventstream source '%s'", constants.INDENT, source.get("name", source["id"]))
    fabric_workspace_obj.endpoint.invoke(
        method="POST",
        url=f"{fabric_workspace_obj.base_api_url}/eventstreams/{eventstream_guid}/sources/{source['id']}/resume",
        body={"startType": "Now" if source.get("type") == "SampleData" else "WhenLastStopped"},
    )


class EventstreamPublisher(ItemPublisher):
    """Publisher for Eventstream items."""

    item_type = ItemType.EVENTSTREAM.value

    def publish_one(self, item_name: str, item: Item) -> None:
        """Publish an Eventstream, optionally pausing sources and attempting to resume them even on failure."""
        if FeatureFlag.ENABLE_EVENTSTREAM_SOURCE_PAUSE.value not in constants.FEATURE_FLAG:
            super().publish_one(item_name, item)
            return
        attempted: list[_SourcePauseAttempt] = []
        pause_or_publish_failed = True
        workspace = self.fabric_workspace_obj
        # Validate parameterization before pausing so a rejected deployment never touches live sources.
        payload = workspace._prepare_item_payload(item_name, self.item_type)
        try:
            self.pause_sources([item], attempted)
            workspace._publish_item(item_name=item_name, item_type=self.item_type, prepared_payload=payload)
            pause_or_publish_failed = False
        finally:
            try:
                self.resume_sources(attempted, published_item=item if not pause_or_publish_failed else None)
            except PublishError:
                # Recovery errors are logged; keep the original pause or publish error if one exists
                if not pause_or_publish_failed:
                    raise

    def pause_sources(self, items: list[Item], attempted: list[_SourcePauseAttempt]) -> None:
        """Pause running sources and track which ones may need resuming.

        Add each source to the caller's list before requesting its pause, so the caller
        can attempt recovery even if this method fails or a pause response is lost.
        """
        for item in items:
            # Skip items not yet deployed
            if not item.guid:
                continue
            running_sources = [
                source
                for source in _get_topology_sources(self.fabric_workspace_obj, item.guid)
                if source.get("status", "").lower() == "running"
            ]
            item_attempts: list[_SourcePauseAttempt] = []
            for source in running_sources:
                # Track before requesting a pause so recovery can handle lost responses
                pause_attempt = _SourcePauseAttempt(item.guid, source, item.name)
                attempted.append(pause_attempt)
                item_attempts.append(pause_attempt)
                _pause_source(self.fabric_workspace_obj, item.guid, source)
            for pause_attempt in item_attempts:
                _wait_for_source_status(self.fabric_workspace_obj, item.guid, pause_attempt.source, {"paused"})
                pause_attempt.confirmed_paused = True

    def resume_sources(self, attempted: list[_SourcePauseAttempt], *, published_item: Item | None = None) -> None:
        """Attempt to resume each source whose pause was attempted, then report any failures."""
        errors: list[tuple[str, Exception]] = []
        source_ids: set[str] | None = None
        if published_item is not None and attempted:
            definition_file = next(
                (file for file in published_item.item_files if file.relative_path == "eventstream.json"),
                None,
            )
            if definition_file is not None:
                try:
                    source_ids = _get_definition_source_ids(definition_file.contents)
                except (KeyError, TypeError, ValueError) as error:
                    logger.warning(
                        "Could not read the submitted definition for Eventstream '%s' to identify removed sources: "
                        "%s. Attempting recovery for every source whose pause was attempted.",
                        published_item.name or (attempted[0].guid if attempted else ""),
                        error,
                    )
        for pause_attempt in attempted:
            guid, original_source = pause_attempt.guid, pause_attempt.source
            source_id = original_source["id"]
            try:
                if source_ids is not None and source_id.lower() not in source_ids:
                    logger.debug(
                        "Eventstream '%s' source '%s' was not found; skipping resume.",
                        published_item.name or guid,
                        original_source.get("name") or source_id,
                    )
                    continue
                _resume_source(self.fabric_workspace_obj, pause_attempt)
            except Exception as error:
                label = f"Recover Eventstream '{guid}' source '{source_id}'"
                errors.append((label, error))
                logger.error(
                    "%s failed: %s. Check the source in Fabric and resume it manually if needed.", label, error
                )
        if errors:
            # Report all recovery failures after every source has been checked
            raise PublishError(errors, logger) from errors[0][1]
