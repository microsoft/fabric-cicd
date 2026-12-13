# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Functions to process and deploy Eventstream item."""

import logging
from dataclasses import dataclass

from fabric_cicd import FabricWorkspace, constants
from fabric_cicd._common._exceptions import PublishError
from fabric_cicd._common._item import Item
from fabric_cicd._items._base_publisher import ItemPublisher
from fabric_cicd.constants import FeatureFlag, ItemType

logger = logging.getLogger(__name__)


@dataclass
class _SourcePauseAttempt:
    """Track a pause request that may need recovery, including lost responses."""

    guid: str
    source: dict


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


def _resume_source(fabric_workspace_obj: FabricWorkspace, eventstream_guid: str, source: dict) -> None:
    """Resume Sample Data from now and other sources from where they last stopped."""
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
        try:
            self.pause_sources([item], attempted)
            super().publish_one(item_name, item)
            pause_or_publish_failed = False
        finally:
            try:
                self.resume_sources(attempted)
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
            for source in running_sources:
                # Track before requesting a pause so recovery can handle lost responses
                pause_attempt = _SourcePauseAttempt(item.guid, source)
                attempted.append(pause_attempt)
                _pause_source(self.fabric_workspace_obj, item.guid, source)

    def resume_sources(self, attempted: list[_SourcePauseAttempt]) -> None:
        """Attempt to resume each source whose pause was attempted, then report any failures."""
        errors: list[tuple[str, Exception]] = []
        for pause_attempt in attempted:
            guid, original_source = pause_attempt.guid, pause_attempt.source
            source_id = original_source["id"]
            try:
                _resume_source(self.fabric_workspace_obj, guid, original_source)
            except Exception as error:
                # Keep recovering other sources even if this one fails
                label = f"Recover Eventstream '{guid}' source '{source_id}'"
                errors.append((label, error))
                logger.error(
                    "%s failed: %s. Check the source in Fabric and resume it manually if needed.", label, error
                )
        if errors:
            # Report all recovery failures after every source has been checked
            raise PublishError(errors, logger) from errors[0][1]
