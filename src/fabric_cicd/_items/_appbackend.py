# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Functions to process and deploy App Backend item."""

from fabric_cicd._items._base_publisher import ItemPublisher
from fabric_cicd.constants import ItemType


class AppBackendPublisher(ItemPublisher):
    """Publisher for App Backend items."""

    item_type = ItemType.APP_BACKEND.value
