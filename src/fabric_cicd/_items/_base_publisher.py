# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Base interface for all item publishers."""

import logging
from abc import ABC, abstractmethod
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from typing import Callable, Optional

from fabric_cicd import constants
from fabric_cicd._common._exceptions import InputError, PublishError
from fabric_cicd._common._item import Item
from fabric_cicd._common._logging import log_header
from fabric_cicd.constants import PARALLEL_MAX_WORKERS, FeatureFlag, ItemType
from fabric_cicd.fabric_workspace import FabricWorkspace

logger = logging.getLogger(__name__)


@dataclass
class ParallelConfig:
    """Configuration for parallel execution behavior of a publisher.

    This dataclass controls how the base ItemPublisher.publish_all() method
    executes publish_one() calls - either in parallel or sequentially.

    Attributes:
        enabled: If True, publish_one calls run in parallel using ThreadPoolExecutor.
                 If False, items are published sequentially. Default is True.
        max_workers: Maximum number of concurrent threads. None means use ThreadPoolExecutor default.
        ordered_items_func: Optional callable that returns an ordered list of item names.
                           When provided, items are published sequentially in this order.
                           This takes precedence over `enabled=True`.
    """

    enabled: bool = True
    max_workers: Optional[int] = PARALLEL_MAX_WORKERS
    ordered_items_func: Optional[Callable[["ItemPublisher"], list[str]]] = None


class Publisher(ABC):
    """Base interface for all publishers."""

    def __init__(self, fabric_workspace_obj: "FabricWorkspace") -> None:
        """
        Initialize the publisher with a FabricWorkspace object.

        Args:
            fabric_workspace_obj: The FabricWorkspace object containing items to be published.
        """
        self.fabric_workspace_obj = fabric_workspace_obj

    @abstractmethod
    def publish_one(self, name: str, obj: object) -> None:
        """
        Publish a single object.

        Args:
            name: The name of the object to publish.
            obj: The object to publish.
        """
        raise NotImplementedError

    @abstractmethod
    def publish_all(self) -> None:
        """Publish all objects."""
        raise NotImplementedError


class ItemPublisher(Publisher):
    """
    Base interface for all item type publishers.

    Provides a default parallel publish_all() implementation that:
    - Executes publish_one() calls in parallel using ThreadPoolExecutor
    - Aggregates errors from all failed items into a single PublishError
    - Supports pre/post hooks via pre_publish_all() and post_publish_all()
    - Can be configured via the parallel_config class attribute

    Subclasses can customize behavior by:
    - Setting parallel_config to control parallelization
    - Overriding pre_publish_all() for setup before publishing
    - Overriding post_publish_all() for cleanup after publishing
    - Overriding get_items_to_publish() to filter or order items
    - Overriding get_unpublish_order() for dependency-aware unpublishing
    - Overriding post_publish_all_check() for async publish state verification

    Publish Lifecycle:
        1. pre_publish_all()
        2. get_items_to_publish()
        3. publish_one() - called for each item
        4. post_publish_all()
        5. post_publish_all_check() - if has_async_publish_check

    Unpublish Hook:
        - get_unpublish_order() - if has_dependency_tracking
    """

    # region Class Attributes

    item_type: str
    """Mandatory property to be set by each publisher subclass"""

    parallel_config: ParallelConfig = ParallelConfig()
    """Configuration for parallel execution - subclasses can override with their own ParallelConfig"""

    has_async_publish_check: bool = False
    """Set to True if this publisher implements post_publish_all_check() for async state verification"""

    has_dependency_tracking: bool = False
    """Set to True if this publisher implements get_unpublish_order() for dependency ordering"""

    # endregion

    # region Initialization & Factory

    def __init__(self, fabric_workspace_obj: "FabricWorkspace") -> None:
        """
        Initialize the publisher with a FabricWorkspace object.

        Args:
            fabric_workspace_obj: The FabricWorkspace object containing items to be published.
        """
        super().__init__(fabric_workspace_obj)

    @staticmethod
    def create(item_type: ItemType, fabric_workspace_obj: "FabricWorkspace") -> "ItemPublisher":
        """
        Factory method to create the appropriate publisher for a given item type.

        Args:
            item_type: The ItemType enum value for which to create a publisher.
            fabric_workspace_obj: The FabricWorkspace object containing items to be published.

        Returns:
            An instance of the appropriate ItemPublisher subclass.

        Raises:
            ValueError: If the item type is not supported.
        """
        from fabric_cicd._items._activator import ActivatorPublisher
        from fabric_cicd._items._apacheairflowjob import ApacheAirflowJobPublisher
        from fabric_cicd._items._appbackend import AppBackendPublisher
        from fabric_cicd._items._copyjob import CopyJobPublisher
        from fabric_cicd._items._cosmosdbdatabase import CosmosDBDatabasePublisher
        from fabric_cicd._items._dataagent import DataAgentPublisher
        from fabric_cicd._items._databuildtooljob import DataBuildToolJobPublisher
        from fabric_cicd._items._dataflowgen2 import DataflowPublisher
        from fabric_cicd._items._datapipeline import DataPipelinePublisher
        from fabric_cicd._items._deploymentplans import DeploymentPlanPublisher
        from fabric_cicd._items._environment import EnvironmentPublisher
        from fabric_cicd._items._eventhouse import EventhousePublisher
        from fabric_cicd._items._eventstream import EventstreamPublisher
        from fabric_cicd._items._graphmodel import GraphModelPublisher
        from fabric_cicd._items._graphqlapi import GraphQLApiPublisher
        from fabric_cicd._items._graphqueryset import GraphQuerySetPublisher
        from fabric_cicd._items._kqldashboard import KQLDashboardPublisher
        from fabric_cicd._items._kqldatabase import KQLDatabasePublisher
        from fabric_cicd._items._kqlqueryset import KQLQuerysetPublisher
        from fabric_cicd._items._lakehouse import LakehousePublisher
        from fabric_cicd._items._map import MapPublisher
        from fabric_cicd._items._mirroredazuredatabrickscatalog import MirroredAzureDatabricksCatalogPublisher
        from fabric_cicd._items._mirroreddatabase import MirroredDatabasePublisher
        from fabric_cicd._items._mlexperiment import MLExperimentPublisher
        from fabric_cicd._items._mounteddatafactory import MountedDataFactoryPublisher
        from fabric_cicd._items._notebook import NotebookPublisher
        from fabric_cicd._items._ontology import OntologyPublisher
        from fabric_cicd._items._orgapp import OrgAppPublisher
        from fabric_cicd._items._orgappaudience import OrgAppAudiencePublisher
        from fabric_cicd._items._paginatedreport import PaginatedReportPublisher
        from fabric_cicd._items._report import ReportPublisher
        from fabric_cicd._items._semanticmodel import SemanticModelPublisher
        from fabric_cicd._items._sparkjobdefinition import SparkJobDefinitionPublisher
        from fabric_cicd._items._sqldatabase import SQLDatabasePublisher
        from fabric_cicd._items._userdatafunction import UserDataFunctionPublisher
        from fabric_cicd._items._variablelibrary import VariableLibraryPublisher
        from fabric_cicd._items._warehouse import WarehousePublisher

        publisher_mapping = {
            ItemType.VARIABLE_LIBRARY: VariableLibraryPublisher,
            ItemType.WAREHOUSE: WarehousePublisher,
            ItemType.MIRRORED_DATABASE: MirroredDatabasePublisher,
            ItemType.MIRRORED_AZURE_DATABRICKS_CATALOG: MirroredAzureDatabricksCatalogPublisher,
            ItemType.LAKEHOUSE: LakehousePublisher,
            ItemType.SQL_DATABASE: SQLDatabasePublisher,
            ItemType.COSMOS_DB_DATABASE: CosmosDBDatabasePublisher,
            ItemType.ENVIRONMENT: EnvironmentPublisher,
            ItemType.USER_DATA_FUNCTION: UserDataFunctionPublisher,
            ItemType.EVENTHOUSE: EventhousePublisher,
            ItemType.SPARK_JOB_DEFINITION: SparkJobDefinitionPublisher,
            ItemType.NOTEBOOK: NotebookPublisher,
            ItemType.SEMANTIC_MODEL: SemanticModelPublisher,
            ItemType.REPORT: ReportPublisher,
            ItemType.PAGINATED_REPORT: PaginatedReportPublisher,
            ItemType.COPY_JOB: CopyJobPublisher,
            ItemType.DATA_BUILD_TOOL_JOB: DataBuildToolJobPublisher,
            ItemType.KQL_DATABASE: KQLDatabasePublisher,
            ItemType.KQL_QUERYSET: KQLQuerysetPublisher,
            ItemType.REFLEX: ActivatorPublisher,
            ItemType.EVENTSTREAM: EventstreamPublisher,
            ItemType.KQL_DASHBOARD: KQLDashboardPublisher,
            ItemType.DATAFLOW: DataflowPublisher,
            ItemType.DATA_PIPELINE: DataPipelinePublisher,
            ItemType.GRAPHQL_API: GraphQLApiPublisher,
            ItemType.APACHE_AIRFLOW_JOB: ApacheAirflowJobPublisher,
            ItemType.MOUNTED_DATA_FACTORY: MountedDataFactoryPublisher,
            ItemType.DATA_AGENT: DataAgentPublisher,
            ItemType.ML_EXPERIMENT: MLExperimentPublisher,
            ItemType.ONTOLOGY: OntologyPublisher,
            ItemType.MAP: MapPublisher,
            ItemType.GRAPH_MODEL: GraphModelPublisher,
            ItemType.GRAPH_QUERY_SET: GraphQuerySetPublisher,
            ItemType.APP_BACKEND: AppBackendPublisher,
            ItemType.ORG_APP: OrgAppPublisher,
            ItemType.ORG_APP_AUDIENCE: OrgAppAudiencePublisher,
            ItemType.DEPLOYMENT_PLAN: DeploymentPlanPublisher,
        }

        publisher_class = publisher_mapping.get(item_type)
        if publisher_class is None:
            msg = f"No publisher found for item type: {item_type}"
            raise ValueError(msg)

        return publisher_class(fabric_workspace_obj)

    @staticmethod
    def get_item_types_to_publish(fabric_workspace_obj: "FabricWorkspace") -> list[tuple[int, ItemType]]:
        """
        Get the ordered list of item types that should be published.

        Returns item types that are both in scope and have items in the repository,
        ordered according to SERIAL_ITEM_PUBLISH_ORDER.

        Args:
            fabric_workspace_obj: The FabricWorkspace object containing scope and repository info.

        Returns:
            List of (order_num, ItemType) tuples for item types that should be published.
        """
        result = []
        for order_num, item_type in constants.SERIAL_ITEM_PUBLISH_ORDER.items():
            if (
                item_type.value in fabric_workspace_obj.item_type_in_scope
                and item_type.value in fabric_workspace_obj.repository_items
            ):
                result.append((order_num, item_type))
        return result

    @staticmethod
    def get_item_types_to_unpublish(fabric_workspace_obj: "FabricWorkspace") -> list[str]:
        """
        Get the ordered list of item types that should be unpublished.

        Returns item types in reverse publish order that are in scope, have deployed items,
        and meet feature flag requirements. Logs warnings for skipped item types.

        Args:
            fabric_workspace_obj: The FabricWorkspace object containing scope and deployed items info.

        Returns:
            List of item type strings in the order they should be unpublished.
        """
        unpublish_order = []
        for item_type in reversed(list(constants.SERIAL_ITEM_PUBLISH_ORDER.values())):
            if (
                item_type.value in fabric_workspace_obj.item_type_in_scope
                and item_type.value in fabric_workspace_obj.deployed_items
            ):
                unpublish_flag = constants.UNPUBLISH_FLAG_MAPPING.get(item_type.value)
                # Append item_type if no feature flag is required or the corresponding flag is enabled
                if not unpublish_flag or unpublish_flag in constants.FEATURE_FLAG:
                    unpublish_order.append(item_type.value)
                elif unpublish_flag and unpublish_flag not in constants.FEATURE_FLAG:
                    # Log warning when unpublish is skipped due to missing feature flag
                    logger.warning(
                        f"Skipping unpublish for {item_type.value} items because the '{unpublish_flag}' feature flag is not enabled."
                    )
        return unpublish_order

    @staticmethod
    def get_orphaned_items(
        fabric_workspace_obj: "FabricWorkspace",
        item_type: str,
        item_name_exclude_regex: Optional[str] = None,
        items_to_include: Optional[list[str]] = None,
    ) -> list[str]:
        """
        Get the list of orphaned items that should be unpublished for a given item type.

        Orphaned items are those deployed but not present in the repository,
        filtered by exclusion regex or items_to_include list.

        Args:
            fabric_workspace_obj: The FabricWorkspace object containing deployed and repository items.
            item_type: The item type string to check for orphans.
            item_name_exclude_regex: Optional regex pattern to exclude items from unpublishing.
            items_to_include: Optional list of items in "name.type" format to include for unpublishing.

        Returns:
            List of item names that should be unpublished.
        """
        import re

        deployed_names = set(fabric_workspace_obj.deployed_items.get(item_type, {}).keys())
        repository_names = set(fabric_workspace_obj.repository_items.get(item_type, {}).keys())
        to_delete_set = deployed_names - repository_names

        if items_to_include is not None:
            # Filter to only items in the include list
            return [name for name in to_delete_set if f"{name}.{item_type}" in items_to_include]
        if item_name_exclude_regex:
            # Filter out items matching the exclude regex
            regex_pattern = re.compile(item_name_exclude_regex)
            return [name for name in to_delete_set if not regex_pattern.match(name)]
        return list(to_delete_set)

    @staticmethod
    def publish_all_bulk(fabric_workspace_obj: "FabricWorkspace") -> list["ItemPublisher"]:
        """
        Execute bulk publish across all item types in scope, using staged publish batches
        when dynamic replacement variable dependencies require it.

        Lifecycle:
            1. pre_publish_all() — per type
            2. get_items_to_publish() — per type, collect into one pool
            3. Build dependency graph from $items.* dynamic replacement variables
            4. Compute staged publish batches (topological sort)
            5. For each batch: _publish_items() → refresh deployed items between stages
            6. post_publish_all() — per type

        Returns:
            List of publishers that have async checks pending.
        """
        from fabric_cicd._items._bulk_publish_utils import (
            build_dynamic_variable_dependency_graph,
            build_logical_id_links,
            compute_publish_batches,
            get_async_attributes_to_wait_for,
        )
        from fabric_cicd._items._deploymentplans import set_deployment_plan
        from fabric_cicd._items._variablelibrary import VariableLibraryPublisher

        if (
            FeatureFlag.ENABLE_EVENTSTREAM_SOURCE_PAUSE.value in constants.FEATURE_FLAG
            and ItemType.EVENTSTREAM.value in fabric_workspace_obj.item_type_in_scope
        ):
            eventstream_publisher = ItemPublisher.create(ItemType.EVENTSTREAM, fabric_workspace_obj)
            if any(
                not fabric_workspace_obj._apply_publish_filters(item, name, ItemType.EVENTSTREAM.value)
                for name, item in eventstream_publisher.get_items_to_publish().items()
            ):
                msg = (
                    "The 'enable_eventstream_source_pause' feature flag supports standard publishing only. "
                    "Disable 'enable_bulk_publish' to deploy the selected Eventstreams with source pause/resume."
                )
                raise InputError(msg, logger)

        publishers: list[ItemPublisher] = []
        items_with_context: list[tuple[str, Item, ItemPublisher]] = []
        variable_libraries: list[tuple[str, Item, ItemPublisher]] = []
        skipped_items: list[str] = []

        # Phase 1: Pre-hooks + collect items with their publisher context
        for _order_num, item_type in ItemPublisher.get_item_types_to_publish(fabric_workspace_obj):
            publisher = ItemPublisher.create(item_type, fabric_workspace_obj)
            type_items = publisher.get_items_to_publish()

            # Filter 1: items_to_include — mark items not in the include list as skip_publish=True
            skipped = ItemPublisher._mark_skipped_items(fabric_workspace_obj, item_type.value, type_items)
            if skipped:
                logger.debug(f"Skipping {item_type.value} item(s) due to items_to_include filter: {skipped}")
                skipped_items.extend(f"{item_type.value}: {name}" for name in skipped)

            # Filter 2: publish filters (exclude_regex, folder_exclude_regex, folder_path_to_include)
            publishable_items = []
            for item_name, item in type_items.items():
                if fabric_workspace_obj._apply_publish_filters(item, item_name, item_type.value):
                    skipped_items.append(f"{item_type.value}: {item_name}")
                    continue
                publishable_items.append((item_name, item, publisher))

            # Skip pre-hooks and registration if no items will actually be published for this type
            if not publishable_items:
                continue

            publisher.pre_publish_all()
            items_with_context.extend(publishable_items)
            if item_type == ItemType.VARIABLE_LIBRARY:
                variable_libraries.extend(publishable_items)
            publishers.append(publisher)

        # Set the deployment plan, if specified
        deployment_plan_options, plan_variable_libraries = set_deployment_plan(fabric_workspace_obj)

        # Phase 2: Batched bulk API calls (publisher context used inside for per-item transforms)
        if items_with_context:
            if skipped_items:
                logger.info(f"Skipping {len(skipped_items)} item(s) due to publish filters")

            dependency_edges: list[tuple[str, str]] = []
            logical_id_links: list[tuple[str, str]] = []
            async_attributes_to_wait_for: dict[str, set[str]] = {}

            # Stage A: Build dynamic variable dependencies when parameter item variables are present; none yields a single batch
            if fabric_workspace_obj.contains_param_item_vars:
                publish_item_keys = {f"{item.type}.{item_name}" for item_name, item, _publisher in items_with_context}
                dependency_edges = build_dynamic_variable_dependency_graph(fabric_workspace_obj, publish_item_keys)
                async_attributes_to_wait_for = get_async_attributes_to_wait_for(fabric_workspace_obj, publish_item_keys)
                # Logical-ID references only matter once ordering splits items across stages
                if dependency_edges:
                    logical_id_links = build_logical_id_links(items_with_context)

            batches = compute_publish_batches(items_with_context, dependency_edges, logical_id_links)

            # Ensure that if a deployment plan is specified, all items are published in a single batch
            if fabric_workspace_obj.deployment_plan is not None and len(batches) > 1:
                msg = f"Cannot apply '{fabric_workspace_obj.deployment_plan}' deployment plan across multiple bulk publish batches. Remove it or adjust parameter dependencies to use a single batch."
                raise InputError(msg, logger)

            # Stage B: Activate libraries in scope before plan jobs can consume them, even without explicit plan references
            if deployment_plan_options and variable_libraries:
                logger.debug(
                    "Publishing Variable Libraries and activating value sets before executing Deployment Plan '%s': %s",
                    fabric_workspace_obj.deployment_plan,
                    [name for name, _item, _publisher in variable_libraries],
                )
                # Preserve the original contents of variable library files before activation to avoid double application of parameter replacements
                original_library_contents = [
                    (file, file.contents)
                    for _name, item, _publisher in variable_libraries
                    for file in item.item_files
                    if file.type == "text"
                ]
                try:
                    fabric_workspace_obj._publish_items(variable_libraries)
                    for publisher in publishers:
                        if isinstance(publisher, VariableLibraryPublisher):
                            publisher.post_publish_all(plan_variable_libraries)
                finally:
                    # Restore original library contents after activation
                    for file, contents in original_library_contents:
                        file.contents = contents

                # Remove the variable library post publish hook from running again after the subsequent batches complete
                publishers = [p for p in publishers if p.item_type != ItemType.VARIABLE_LIBRARY.value]

                # Clear item cache after Variable Library pre-publishing (only runs when main batch is a single batch and deployment plan is executed)
                fabric_workspace_obj._dynamic_var_cache = {
                    key: value
                    for key, value in fabric_workspace_obj._dynamic_var_cache.items()
                    if key.startswith("$workspace.")
                }
                log_header(logger, "Publishing Items in Bulk")

            # Stage C:Iterate over each batch and publish
            for batch_index, batch_items in enumerate(batches):
                if len(batches) > 1:
                    logger.info(f"Publishing batch {batch_index + 1}/{len(batches)}")
                    logger.debug(
                        "Publishing batch %s items: %s",
                        batch_index + 1,
                        [f"{item.type}: {item_name}" for item_name, item, _publisher in batch_items],
                    )

                fabric_workspace_obj._publish_items(
                    batch_items,
                    skipped_items=skipped_items if batch_index == 0 else None,
                    deployment_plan_options=deployment_plan_options,
                )

                # Refresh deployed items and invalidate cached $items.* values between batches
                if batch_index < len(batches) - 1:
                    # Wait for async attributes needed by later batches before refreshing
                    for item_name, item, publisher in batch_items:
                        attribute_names = sorted(async_attributes_to_wait_for.get(f"{item.type}.{item_name}", ()))
                        if attribute_names:
                            publisher.wait_for_async_attributes(item_name, item, attribute_names)

                    # Clear item cache between dependency batches (only runs when multiple batches, no deployment plan is executed)
                    fabric_workspace_obj._dynamic_var_cache = {
                        k: v for k, v in fabric_workspace_obj._dynamic_var_cache.items() if k.startswith("$workspace.")
                    }
                    fabric_workspace_obj._refresh_deployed_items()

        # Phase 3: Post-hooks per type
        for publisher in publishers:
            publisher.post_publish_all()

        return [p for p in publishers if p.has_async_publish_check]

    # endregion

    # region Public Methods

    def publish_all(self) -> None:
        """
        Execute the publish operation for this item type.

        1. Calls pre_publish_all() for any setup operations
        2. Gets items via get_items_to_publish() and applies publish filters
        3. Publishes items (parallel or sequential based on parallel_config)
        4. Calls post_publish_all() for any finalization
        5. Raises PublishError if any items failed, including a post_publish_all() error if that also failed

        The parallel_config class attribute controls execution:
        - If ordered_items_func is set: publishes in that order sequentially
        - If enabled=True: publishes in parallel
        - If enabled=False: publishes sequentially

        Raises:
            PublishError: If one or more items failed to publish. If post_publish_all() also
                raised, its error is in ``post_publish_error`` and in the message.
        """
        self.pre_publish_all()
        items = self.get_items_to_publish()

        # Mark excluded items as skip_publish=True so post_publish_all() hooks
        # can reliably skip them. Included items are left unchanged (False).
        skipped = self._mark_skipped_items(self.fabric_workspace_obj, self.item_type, items)
        if skipped:
            logger.info(f"Skipping {self.item_type} item(s) due to items_to_include filter: {skipped}")

        items = {
            name: item
            for name, item in items.items()
            if not self.fabric_workspace_obj._apply_publish_filters(item, name, self.item_type)
        }

        if not items:
            self.post_publish_all()
            return

        config = getattr(self.__class__, "parallel_config", ParallelConfig())

        if config.ordered_items_func is not None:
            order = config.ordered_items_func(self)
            errors = self._publish_items_ordered(items, order)
        elif config.enabled:
            errors = self._publish_items_parallel(items)
        else:
            errors = self._publish_items_sequential(items)

        try:
            self.post_publish_all()
        except Exception as e:
            # Keep the item failures in the exception
            if errors:
                raise PublishError(errors, logger, post_publish_error=e) from e
            raise

        if errors:
            raise PublishError(errors, logger)

    def publish_one(self, item_name: str, _item: "Item") -> None:
        """
        Publish a single item.

        Args:
            item_name: The name of the item to publish.
            _item: The Item object to publish.

        Default implementation publishes the item using _publish_item.
        Subclasses can override this method for custom publishing logic.
        """
        self.fabric_workspace_obj._publish_item(item_name=item_name, item_type=self.item_type)

    def get_definition_options(self, _item: "Item") -> Optional[dict]:
        """
        Item-type-specific updateDefinition / bulk-import options.

        Args:
            _item: The Item object being published.

        Returns:
            A dictionary of options to merge into the request body, or None.
            Default implementation returns None. Subclasses can override to
            provide item-type-specific options (e.g. Semantic Model allowPurgeData).
        """
        return None

    def get_items_to_publish(self) -> dict[str, "Item"]:
        """
        Get the items to publish for this item type.

        Returns:
            Dictionary mapping item names to Item objects, pre-filtered by
            items_to_include when set so that only relevant items are iterated.

        Subclasses can override to filter or transform the items.

        Note:
            The base implementation applies ``FabricWorkspace.items_to_include`` filtering.
            To override this method and preserve this behavior, call ``super().get_items_to_publish()``
            to keep ``items_to_include`` support, then apply any additional selection logic.

            Items NOT returned by this method will have ``skip_publish=True`` set on them
            by ``publish_all()`` before ``post_publish_all()`` is called. This ensures that
            ``post_publish_all()`` hooks (e.g. shortcut publishing, connection binding) can
            reliably use ``item.skip_publish`` to determine whether an item was published.
        """
        all_items = self.fabric_workspace_obj.repository_items.get(self.item_type, {})
        items_to_include = self.fabric_workspace_obj.items_to_include
        if items_to_include is None:
            return all_items
        normalized_include_set = {i.lower() for i in items_to_include}
        return {
            name: item
            for name, item in all_items.items()
            if f"{name}.{self.item_type}".lower() in normalized_include_set
        }

    def get_unpublish_order(self, items_to_unpublish: list[str]) -> list[str]:
        """
        Get the ordered list of item names based on dependencies for unpublishing.

        Args:
            items_to_unpublish: List of item names to be unpublished.

        Returns:
            List of item names in the order they should be unpublished (reverse dependency order).

        Default implementation returns items in their original order.
        Subclasses with dependency tracking should override for proper ordering.
        """
        return items_to_unpublish

    def pre_publish_all(self) -> None:
        """
        Hook called before publishing any items.

        Subclasses can override to perform setup, validation, or refresh operations.
        Default implementation does nothing.
        """
        pass

    def post_publish_all(self) -> None:
        """
        Hook called after all items have been published successfully.

        Subclasses can override to perform cleanup, binding, or finalization.
        Default implementation does nothing.
        """
        pass

    def post_publish_all_check(self) -> None:
        """
        Hook called after publish_all completes to verify async publish state.

        Subclasses can override this to check the state of asynchronous publish
        operations (e.g., Environment items that have async publish workflows).
        Default implementation does nothing.

        This method is called separately from publish_all() and should be invoked
        by the orchestration layer after all items of this type have been published.
        """
        pass

    def wait_for_async_attributes(self, item_name: str, item: Item, attribute_names: list[str]) -> None:
        """Wait for asynchronously provisioned attributes needed by later bulk publish batches."""
        for attribute_name in attribute_names:
            self.fabric_workspace_obj._wait_for_item_attribute_provisioning(
                item.type, item.guid, item_name, attribute_name
            )

    # endregion

    # region Publishing

    def _publish_items_parallel(self, items: dict[str, "Item"]) -> list[tuple[str, Exception]]:
        """
        Publish items in parallel using ThreadPoolExecutor.

        Args:
            items: Dictionary mapping item names to Item objects.

        Returns:
            List of (item_name, exception) tuples for failed items.
        """
        errors: list[tuple[str, Exception]] = []
        config = getattr(self.__class__, "parallel_config", ParallelConfig())

        with ThreadPoolExecutor(max_workers=config.max_workers) as executor:
            futures = {
                executor.submit(self.publish_one, item_name, item): (item_name, item)
                for item_name, item in items.items()
            }

            for future in as_completed(futures):
                item_name, _ = futures[future]
                try:
                    future.result()
                except Exception as e:
                    logger.error(f"Failed to publish {self.item_type} '{item_name}': {e}")
                    errors.append((item_name, e))

        return errors

    def _publish_items_sequential(self, items: dict[str, "Item"]) -> list[tuple[str, Exception]]:
        """
        Publish items sequentially.

        Args:
            items: Dictionary mapping item names to Item objects.

        Returns:
            List of (item_name, exception) tuples for failed items.
        """
        errors: list[tuple[str, Exception]] = []

        for item_name, item in items.items():
            try:
                self.publish_one(item_name, item)
            except Exception as e:
                logger.error(f"Failed to publish {self.item_type} '{item_name}': {e}")
                errors.append((item_name, e))

        return errors

    def _publish_items_ordered(self, items: dict[str, "Item"], order: list[str]) -> list[tuple[str, Exception]]:
        """
        Publish items in a specific order sequentially.

        Args:
            items: Dictionary mapping item names to Item objects.
            order: List of item names in the order they should be published.

        Returns:
            List of (item_name, exception) tuples for failed items.
        """
        errors: list[tuple[str, Exception]] = []

        for item_name in order:
            if item_name in items:
                item = items[item_name]
                try:
                    self.publish_one(item_name, item)
                except Exception as e:
                    logger.error(f"Failed to publish {self.item_type} '{item_name}': {e}")
                    errors.append((item_name, e))

        return errors

    @staticmethod
    def _mark_skipped_items(
        fabric_workspace_obj: "FabricWorkspace",
        item_type_value: str,
        items_to_publish: dict[str, "Item"],
    ) -> list[str]:
        """Mark repository items not in items_to_publish as skip_publish=True.

        Args:
            fabric_workspace_obj: The FabricWorkspace object containing repository items.
            item_type_value: The item type string value.
            items_to_publish: The filtered dict of items that will be published.

        Returns:
            List of skipped item names.
        """
        all_items = fabric_workspace_obj.repository_items.get(item_type_value, {})
        skipped = [name for name in all_items if name not in items_to_publish]
        for name in skipped:
            all_items[name].skip_publish = True
        return skipped

    # endregion
