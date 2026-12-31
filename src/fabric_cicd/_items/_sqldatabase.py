# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Functions to process and deploy SQL Database item."""

import json
import logging

from fabric_cicd import constants
from fabric_cicd._common._item import Item
from fabric_cicd._items._base_publisher import ItemPublisher
from fabric_cicd.constants import FeatureFlag, ItemType

logger = logging.getLogger(__name__)


class SQLDatabasePublisher(ItemPublisher):
    """Publisher for SQL Database items."""

    item_type = ItemType.SQL_DATABASE.value

    def publish_one(self, item_name: str, item: Item) -> None:
        """Publish a SQL Database shell, or its SQL project when explicitly enabled."""
        definition_enabled = FeatureFlag.ENABLE_SQLDATABASE_DEFINITION_PUBLISH.value in constants.FEATURE_FLAG
        shell_only = self._requires_shell_only_publish(item)
        creation_payload = next(
            (
                json.loads(file.contents)["metadata"].get("creationPayload")
                for file in item.item_files
                if file.relative_path == ".platform"
            ),
            None,
        )
        if definition_enabled and shell_only:
            logger.warning(f"SQLDatabase '{item_name}' will be published as shell-only: no SQL project is present")

        self.fabric_workspace_obj._publish_item(
            item_name=item_name,
            item_type=self.item_type,
            shell_only_publish=shell_only,
            creation_payload=creation_payload,
            exclude_path=constants.EXCLUDE_PATH_REGEX_MAPPING[self.item_type],
            api_format=constants.API_FORMAT_MAPPING[self.item_type],
            skip_publish_logging=True,
        )

        # Check if the item is published to avoid any post publish actions
        if item.skip_publish:
            return

        logger.info(f"{constants.INDENT}Published SQLDatabase '{item_name}'")

    @staticmethod
    def _requires_shell_only_publish(item: Item) -> bool:
        """Return whether the SQL Database cannot use definition publishing."""
        definition_enabled = FeatureFlag.ENABLE_SQLDATABASE_DEFINITION_PUBLISH.value in constants.FEATURE_FLAG
        has_sql_project = any(file.file_path.suffix.lower() == ".sqlproj" for file in item.item_files)
        return not definition_enabled or not has_sql_project
