# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Functions to process and deploy Lakehouse item."""

import json
import logging
from typing import Optional

import dpath

from fabric_cicd import FabricWorkspace, constants
from fabric_cicd._common._exceptions import FailedPublishedItemStatusError
from fabric_cicd._common._fabric_endpoint import handle_retry
from fabric_cicd._common._item import Item
from fabric_cicd._common._logging import log_header
from fabric_cicd._items._base_publisher import ItemPublisher
from fabric_cicd._items._shortcuts import ShortcutPublisher
from fabric_cicd.constants import FeatureFlag, ItemType

logger = logging.getLogger(__name__)

LAKEHOUSE_METADATA_FILE = "lakehouse.metadata.json"
DATA_ACCESS_ROLES_FILE = "data-access-roles.json"
ALM_SETTINGS_FILE = "alm.settings.json"
ALM_DATA_ACCESS_ROLES_OBJECT_TYPE = "DataAccessRoles"
ALM_STATE_ENABLED = "Enabled"
# Shortcuts are published separately via ShortcutPublisher, so they are excluded from the item definition
SHORTCUTS_EXCLUDE_PATH_REGEX = r"^shortcuts\.metadata\.json$"


def check_sqlendpoint_provision_status(fabric_workspace_obj: FabricWorkspace, item_obj: Item) -> None:
    """
    Check the SQL endpoint status of the published lakehouses

    Args:
        fabric_workspace_obj: The FabricWorkspace object containing the items to be published
        item_obj: The item object to check the SQL endpoint status for

    """
    iteration = 1

    while True:
        sql_endpoint_status = None

        response_state = fabric_workspace_obj.endpoint.invoke(
            method="GET", url=f"{fabric_workspace_obj.base_api_url}/lakehouses/{item_obj.guid}"
        )

        sql_endpoint_status = dpath.get(
            response_state, "body/properties/sqlEndpointProperties/provisioningStatus", default=None
        )

        if sql_endpoint_status == "Success":
            logger.info(f"{constants.INDENT}SQL Endpoint provisioned successfully")
            break

        if sql_endpoint_status == "Failed":
            msg = f"Cannot resolve SQL endpoint for lakehouse {item_obj.name}"
            raise FailedPublishedItemStatusError(msg, logger)

        handle_retry(
            attempt=iteration,
            base_delay=5,
            response_retry_after=30,
            prepend_message=f"{constants.INDENT}SQL Endpoint provisioning in progress",
        )
        iteration += 1


def is_data_access_roles_enabled(alm_settings_contents: Optional[str]) -> bool:
    """
    Returns True if the DataAccessRoles object type is Enabled in the given alm.settings.json contents.
    DataAccessRoles are disabled by default when ALM settings are absent.

    Args:
        alm_settings_contents: The raw alm.settings.json contents, or None if the file is absent
    """
    if not alm_settings_contents:
        return False
    try:
        alm_settings = json.loads(alm_settings_contents)
    except json.JSONDecodeError:
        return False
    object_types = alm_settings.get("objectTypes") if isinstance(alm_settings, dict) else None
    return any(
        isinstance(obj, dict)
        and obj.get("name") == ALM_DATA_ACCESS_ROLES_OBJECT_TYPE
        and str(obj.get("state", "")).lower() == ALM_STATE_ENABLED.lower()
        for obj in object_types or []
    )


class LakehousePublisher(ItemPublisher):
    """Publisher for Lakehouse items."""

    item_type = ItemType.LAKEHOUSE.value

    def publish_one(self, item_name: str, item: Item) -> None:
        """Publish a Lakehouse shell, or its full definition when explicitly enabled."""
        if FeatureFlag.ENABLE_LAKEHOUSE_DEFINITION_PUBLISH.value in constants.FEATURE_FLAG:
            self._publish_definition(item_name, item)
        else:
            creation_payload = next(
                (
                    {"enableSchemas": True}
                    for file in item.item_files
                    if file.relative_path == LAKEHOUSE_METADATA_FILE and "defaultSchema" in file.contents
                ),
                None,
            )
            self.fabric_workspace_obj._publish_item(
                item_name=item_name,
                item_type=self.item_type,
                shell_only_publish=True,
                creation_payload=creation_payload,
                skip_publish_logging=True,
            )

        if item.skip_publish:
            return

        check_sqlendpoint_provision_status(self.fabric_workspace_obj, item)

        logger.info(f"{constants.INDENT}Published Lakehouse '{item_name}'")

    def _publish_definition(self, item_name: str, item: Item) -> None:
        """Publish the full Lakehouse definition, excluding separately managed shortcuts."""
        files_by_path = {file.relative_path: file for file in item.item_files}
        alm_settings_file = files_by_path.get(ALM_SETTINGS_FILE)
        if DATA_ACCESS_ROLES_FILE in files_by_path and not is_data_access_roles_enabled(
            alm_settings_file.contents if alm_settings_file else None
        ):
            logger.debug(
                f"{DATA_ACCESS_ROLES_FILE} found for Lakehouse '{item_name}' but DataAccessRoles is not enabled in "
                f"the source {ALM_SETTINGS_FILE}; roles require it to be enabled in the final parameterized settings"
            )

        self.fabric_workspace_obj._publish_item(
            item_name=item_name,
            item_type=self.item_type,
            shell_only_publish=False,
            exclude_path=SHORTCUTS_EXCLUDE_PATH_REGEX,
            skip_publish_logging=True,
        )

    def post_publish_all(self) -> None:
        """Publish shortcuts after all lakehouses are published to protect interrelationships."""
        if FeatureFlag.ENABLE_SHORTCUT_PUBLISH.value in constants.FEATURE_FLAG:
            log_header(logger, "Publishing Lakehouse Shortcuts")
            for item_obj in self.fabric_workspace_obj.repository_items.get(self.item_type, {}).values():
                # Check if the item is published to avoid any post publish actions
                if not item_obj.skip_publish and item_obj.guid:
                    shortcut_publisher = ShortcutPublisher(self.fabric_workspace_obj, item_obj)
                    shortcut_publisher.publish_all()
