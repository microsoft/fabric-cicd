# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Functions to process and deploy Org App Audience item."""

from fabric_cicd._items._base_publisher import ItemPublisher, ParallelConfig
from fabric_cicd.constants import ItemType


class OrgAppAudiencePublisher(ItemPublisher):
    """Publisher for Org App Audience items."""

    item_type = ItemType.ORG_APP_AUDIENCE.value
    # Sequentially publish to avoid conflicting updates to their parent app
    parallel_config = ParallelConfig(enabled=False)
