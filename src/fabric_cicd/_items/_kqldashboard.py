# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Functions to process and deploy Real-Time Dashboard item."""

import json
import logging

from fabric_cicd import FabricWorkspace
from fabric_cicd._common._exceptions import ParsingError
from fabric_cicd._common._file import File
from fabric_cicd._common._item import Item
from fabric_cicd._items._base_publisher import ItemPublisher
from fabric_cicd.constants import DEFAULT_GUID, ItemType

logger = logging.getLogger(__name__)


def func_process_file(workspace_obj: FabricWorkspace, item_obj: Item, file_obj: File) -> str:
    """
    Custom file processing for KQL Dashboard items.

    Args:
        workspace_obj: The FabricWorkspace object.
        item_obj: The item object.
        file_obj: The file object.
    """
    # For KQL Dashboard, we do not need to process the file content
    return (
        replace_cluster_uri(workspace_obj, file_obj)
        if item_obj.type == ItemType.KQL_DASHBOARD.value
        else file_obj.contents
    )


def replace_cluster_uri(fabric_workspace_obj: FabricWorkspace, file_obj: File) -> str:
    """
    Replaces an empty cluster URI value in a Real-Time Dashboard item with the cluster URI associated
    with its KQL Database source in the raw file content.

    Args:
        fabric_workspace_obj: The FabricWorkspace object.
        file_obj: The file object.
    """
    # Create a dictionary from the raw file
    json_content_dict = json.loads(file_obj.contents)

    data_sources = json_content_dict.get("dataSources") or []

    # Get the KQL Database items from the deployed items
    database_items = fabric_workspace_obj.deployed_items.get(ItemType.KQL_DATABASE.value, {})

    # Map logical IDs to KQL Database names, skipping the placeholder used by items via export API
    database_names = {
        item.logical_id: item.name
        for item in fabric_workspace_obj.repository_items.get(ItemType.KQL_DATABASE.value, {}).values()
        if item.logical_id != DEFAULT_GUID
    }

    for data_source in data_sources:
        if not data_source:
            msg = "No data sources found in the KQL Dashboard item."
            raise ParsingError(msg, logger)
        if data_source.get("clusterUri") == "":
            # The data source name is a display name that can differ from the KQL Database name,
            # so only rely on it when the KQL Database is not in the repository
            database_item_name = database_names.get(data_source.get("database"), data_source.get("name"))
            database_item = database_items.get(database_item_name)

            if not database_item:
                msg = f"Cannot find the KQL Database source with name '{database_item_name}' as it is not yet deployed."
                raise ParsingError(msg, logger)

            database_item_guid = database_item.guid
            # Get the cluster URI of the KQL database
            kqldatabase_data = fabric_workspace_obj.endpoint.invoke(
                method="GET",
                url=f"{fabric_workspace_obj.base_api_url}/kqlDatabases/{database_item_guid}",
            )
            kqldatabase_cluster_uri = kqldatabase_data.get("body", {}).get("properties", {}).get("queryServiceUri")
            # Replace the cluster URI value
            if not kqldatabase_cluster_uri:
                msg = f"Cluster URI for KQL Database '{database_item_name}' is not found."
                raise ParsingError(msg, logger)

            data_source["clusterUri"] = kqldatabase_cluster_uri

    return json.dumps(json_content_dict, indent=2)


class KQLDashboardPublisher(ItemPublisher):
    """Publisher for KQL Dashboard items."""

    item_type = ItemType.KQL_DASHBOARD.value

    def publish_one(self, item_name: str, _item: Item) -> None:
        """Publish a single KQL Dashboard item."""
        self.fabric_workspace_obj._publish_item(
            item_name=item_name, item_type=self.item_type, func_process_file=func_process_file
        )

    def pre_publish_all(self) -> None:
        """Refresh deployed items to get KQL Database cluster URIs."""
        self.fabric_workspace_obj._refresh_deployed_items()
