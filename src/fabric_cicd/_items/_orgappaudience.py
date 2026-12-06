# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Functions to process and deploy Org App Audience item."""

from fabric_cicd._items._base_publisher import ItemPublisher, ParallelConfig
from fabric_cicd.constants import ItemType


class OrgAppAudiencePublisher(ItemPublisher):
    """Publish audiences sequentially to avoid conflicting updates to their parent app."""

    item_type = ItemType.ORG_APP_AUDIENCE.value
    parallel_config = ParallelConfig(enabled=False)
