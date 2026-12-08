# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Functions to process and deploy Graph Query Set item."""

from fabric_cicd._items._base_publisher import ItemPublisher
from fabric_cicd.constants import ItemType


class GraphQuerySetPublisher(ItemPublisher):
    """Publisher for Graph Query Set items."""

    item_type = ItemType.GRAPH_QUERY_SET.value
