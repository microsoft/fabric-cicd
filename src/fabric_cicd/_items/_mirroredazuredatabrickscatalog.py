"""Functions to process and deploy Mirrored Azure Databricks Catalog items."""

import logging
import math
import os
import time
from typing import TYPE_CHECKING

import dpath

from fabric_cicd import constants
from fabric_cicd._common._exceptions import FailedPublishedItemStatusError
from fabric_cicd._items._base_publisher import ItemPublisher
from fabric_cicd.constants import ItemType

if TYPE_CHECKING:
    from fabric_cicd._common._item import Item

logger = logging.getLogger(__name__)


class MirroredAzureDatabricksCatalogPublisher(ItemPublisher):
    """Publisher for Mirrored Azure Databricks Catalog items."""

    item_type = ItemType.MIRRORED_AZURE_DATABRICKS_CATALOG.value

    def publish_one(self, item_name: str, _item: "Item") -> None:
        """Publish the catalog and wait for its SQL endpoint to be provisioned."""
        workspace = self.fabric_workspace_obj
        workspace._publish_item(item_name=item_name, item_type=self.item_type, skip_publish_logging=True)
        if _item.skip_publish:
            return

        self.wait_for_async_attributes(item_name, _item, ["sqlendpointid", "sqlendpoint"])

        logger.info(f"{constants.INDENT}Published {self.item_type} '{item_name}'")

    def wait_for_async_attributes(self, item_name: str, item: "Item", attribute_names: list[str]) -> None:
        """Wait for catalog SQL endpoint attributes under one shared deadline."""
        if not item.guid:
            return

        deadline = time.monotonic() + constants.RETRY_API_MAX_DURATION_SECONDS
        for attribute_name in attribute_names:
            self._wait_for_attribute(item_name, item.guid, attribute_name, deadline)

    def _wait_for_attribute(self, item_name: str, item_guid: str, attribute_name: str, deadline: float) -> None:
        property_path = constants.PROPERTY_PATH_ATTR_MAPPING.get(self.item_type, {}).get(attribute_name)
        if property_path is None:
            return

        workspace = self.fabric_workspace_obj
        item_url = f"{workspace.base_api_url}/{self.item_type.lower()}s/{item_guid}"
        iteration = 1

        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                timeout_message = (
                    f"Timed out waiting for '{attribute_name}' for {self.item_type} '{item_name}' "
                    f"after {constants.RETRY_API_MAX_DURATION_SECONDS} seconds."
                )
                raise TimeoutError(timeout_message)

            response = workspace.endpoint.invoke(method="GET", url=item_url, max_duration=max(1, math.ceil(remaining)))
            if dpath.get(response, property_path, default=""):
                logger.debug(
                    f"{constants.INDENT}Attribute '{attribute_name}' provisioned for {self.item_type} '{item_name}'"
                )
                return

            provisioning_status = dpath.get(
                response, "body/properties/sqlEndpointProperties/provisioningStatus", default=None
            )
            if provisioning_status == "Failed":
                message = f"Cannot resolve '{attribute_name}' for {self.item_type} '{item_name}' (provisioning failed)"
                raise FailedPublishedItemStatusError(message, logger)

            remaining = deadline - time.monotonic()
            if remaining <= 0:
                timeout_message = (
                    f"Timed out waiting for '{attribute_name}' for {self.item_type} '{item_name}' "
                    f"after {constants.RETRY_API_MAX_DURATION_SECONDS} seconds."
                )
                raise TimeoutError(timeout_message)

            retry_delay_override = os.environ.get(constants.EnvVar.RETRY_DELAY_OVERRIDE_SECONDS.value)
            delay = float(retry_delay_override) if retry_delay_override is not None else min(30.0, 5.0 * (2**iteration))
            delay = min(delay, remaining)
            delay_str = f"{delay:.0f}" if delay.is_integer() else f"{delay:.2f}"
            second_str = "second" if delay == 1 else "seconds"
            logger.info(
                f"{constants.INDENT}Waiting for '{attribute_name}' provisioning on {self.item_type} '{item_name}'. "
                f"Checking again in {delay_str} {second_str} (Attempt {iteration})..."
            )
            time.sleep(delay)
            iteration += 1
