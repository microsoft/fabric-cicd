# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Module for publishing and unpublishing Fabric workspace items."""

import logging
from typing import Optional

from azure.core.credentials import TokenCredential

import fabric_cicd._items as items
from fabric_cicd import constants
from fabric_cicd._common._config_utils import (
    config_overrides_scope,
    extract_publish_settings,
    extract_unpublish_settings,
    extract_workspace_settings,
    load_config_file,
)
from fabric_cicd._common._deployment_result import DeploymentResult, DeploymentStatus
from fabric_cicd._common._exceptions import InputError
from fabric_cicd._common._logging import log_header
from fabric_cicd._common._validate_input import (
    validate_deployment_plan,
    validate_environment,
    validate_fabric_workspace_obj,
    validate_folder_path_exclude_regex,
    validate_folder_path_to_include,
    validate_items_to_include,
    validate_shortcut_exclude_regex,
    validate_workspace_capacity,
)
from fabric_cicd._items._bulk_publish_utils import (
    get_bulk_publish_fallback_reasons,
    validate_bulk_publish,
)
from fabric_cicd.constants import FeatureFlag, ItemType
from fabric_cicd.fabric_workspace import FabricWorkspace

logger = logging.getLogger(__name__)


def publish_all_items(
    fabric_workspace_obj: FabricWorkspace,
    item_name_exclude_regex: Optional[str] = None,
    folder_path_exclude_regex: Optional[str] = None,
    folder_path_to_include: Optional[list[str]] = None,
    items_to_include: Optional[list[str]] = None,
    shortcut_exclude_regex: Optional[str] = None,
    deployment_plan: Optional[str] = None,
) -> Optional[dict]:
    """
    Publishes all items defined in the `item_type_in_scope` list of the given FabricWorkspace object.

    Args:
        fabric_workspace_obj: The FabricWorkspace object containing the items to be published.
        item_name_exclude_regex: Regex pattern to exclude specific items from being published.
        folder_path_exclude_regex: Regex pattern matched against folder paths (e.g., "/folder_name") to exclude folders and their items from being published.
        folder_path_to_include: List of folder paths in the format "/folder_name"; only the specified folders and their items will be published.
        items_to_include: List of items in the format "item_name.item_type" that should be published.
        shortcut_exclude_regex: Regex pattern to exclude specific shortcuts from being published in lakehouses.
        deployment_plan: Name of the Deployment Plan item in the repository directory to execute, either included in the publish batch or already present in the target workspace. Supported in bulk publish mode only.

    Returns:
        Dict containing all API responses if the ``enable_response_collection`` feature flag is enabled
        and at least one response was collected; otherwise, None.

    folder_path_exclude_regex:
        This is an experimental feature in fabric-cicd. Use at your own risk as selective deployments are
        not recommended due to item dependencies. Cannot be used together with ``folder_path_to_include``
        for the same environment. To enable this feature, see How To -> Optional Features for information
        on which flags to enable.

    folder_path_to_include:
        This is an experimental feature in fabric-cicd. Use at your own risk as selective deployments are
        not recommended due to item dependencies. Cannot be used together with ``folder_path_exclude_regex``
        for the same environment. To enable this feature, see How To -> Optional Features for information
        on which flags to enable.

    items_to_include:
        This is an experimental feature in fabric-cicd. Use at your own risk as selective deployments are
        not recommended due to item dependencies. To enable this feature, see How To -> Optional Features
        for information on which flags to enable.

    shortcut_exclude_regex:
        This is an experimental feature in fabric-cicd. Use at your own risk as selective shortcut deployments
        may result in missing data dependencies. To enable this feature, see How To -> Optional Features
        for information on which flags to enable.

    Examples:
        Basic usage
        >>> from fabric_cicd import FabricWorkspace, publish_all_items
        >>> from azure.identity import AzureCliCredential
        >>> workspace = FabricWorkspace(
        ...     workspace_id="your-workspace-id",
        ...     repository_directory="/path/to/repo",
        ...     item_type_in_scope=["Environment", "Notebook", "DataPipeline"],
        ...     token_credential=AzureCliCredential()  # or any other TokenCredential
        ... )
        >>> publish_all_items(workspace)

        With regex name exclusion
        >>> from fabric_cicd import FabricWorkspace, publish_all_items
        >>> from azure.identity import AzureCliCredential
        >>> workspace = FabricWorkspace(
        ...     workspace_id="your-workspace-id",
        ...     repository_directory="/path/to/repo",
        ...     item_type_in_scope=["Environment", "Notebook", "DataPipeline"],
        ...     token_credential=AzureCliCredential()  # or any other TokenCredential
        ... )
        >>> exclude_regex = ".*_do_not_publish"
        >>> publish_all_items(workspace, item_name_exclude_regex=exclude_regex)

        With folder exclusion
        >>> from fabric_cicd import FabricWorkspace, publish_all_items, append_feature_flag
        >>> from azure.identity import AzureCliCredential
        >>> append_feature_flag("enable_experimental_features")
        >>> append_feature_flag("enable_exclude_folder")
        >>> workspace = FabricWorkspace(
        ...     workspace_id="your-workspace-id",
        ...     repository_directory="/path/to/repo",
        ...     item_type_in_scope=["Environment", "Notebook", "DataPipeline"],
        ...     token_credential=AzureCliCredential()  # or any other TokenCredential
        ... )
        >>> folder_exclude_regex = "^/legacy"
        >>> publish_all_items(workspace, folder_path_exclude_regex=folder_exclude_regex)

        With folder inclusion
        >>> from fabric_cicd import FabricWorkspace, publish_all_items, append_feature_flag
        >>> from azure.identity import AzureCliCredential
        >>> append_feature_flag("enable_experimental_features")
        >>> append_feature_flag("enable_include_folder")
        >>> workspace = FabricWorkspace(
        ...     workspace_id="your-workspace-id",
        ...     repository_directory="/path/to/repo",
        ...     item_type_in_scope=["Environment", "Notebook", "DataPipeline"],
        ...     token_credential=AzureCliCredential()  # or any other TokenCredential
        ... )
        >>> folder_path_to_include = ["/subfolder"]
        >>> publish_all_items(workspace, folder_path_to_include=folder_path_to_include)

        With items to include
        >>> from fabric_cicd import FabricWorkspace, publish_all_items, append_feature_flag
        >>> from azure.identity import AzureCliCredential
        >>> append_feature_flag("enable_experimental_features")
        >>> append_feature_flag("enable_items_to_include")
        >>> workspace = FabricWorkspace(
        ...     workspace_id="your-workspace-id",
        ...     repository_directory="/path/to/repo",
        ...     item_type_in_scope=["Environment", "Notebook", "DataPipeline"],
        ...     token_credential=AzureCliCredential()  # or any other TokenCredential
        ... )
        >>> items_to_include = ["Hello World.Notebook", "Hello.Environment"]
        >>> publish_all_items(workspace, items_to_include=items_to_include)

        With shortcut exclusion
        >>> from fabric_cicd import FabricWorkspace, publish_all_items, append_feature_flag
        >>> from azure.identity import AzureCliCredential
        >>> append_feature_flag("enable_experimental_features")
        >>> append_feature_flag("enable_shortcut_exclude")
        >>> append_feature_flag("enable_shortcut_publish")
        >>> workspace = FabricWorkspace(
        ...     workspace_id="your-workspace-id",
        ...     repository_directory="/path/to/repo",
        ...     item_type_in_scope=["Lakehouse"],
        ...     token_credential=AzureCliCredential()  # or any other TokenCredential
        ... )
        >>> shortcut_exclude_regex = "^temp_.*"  # Exclude shortcuts starting with "temp_"
        >>> publish_all_items(workspace, shortcut_exclude_regex=shortcut_exclude_regex)

        With response collection
        >>> from fabric_cicd import FabricWorkspace, publish_all_items, append_feature_flag
        >>> from azure.identity import AzureCliCredential
        >>> append_feature_flag("enable_response_collection")
        >>> workspace = FabricWorkspace(
        ...     workspace_id="your-workspace-id",
        ...     repository_directory="/path/to/repo",
        ...     item_type_in_scope=["Environment", "Notebook", "DataPipeline"],
        ...     token_credential=AzureCliCredential()  # or any other TokenCredential
        ... )
        >>> responses = publish_all_items(workspace)
        >>> # Access all responses
        >>> print(responses)
        >>> # Access individual item response (dict with "header", "body", "status_code" keys)
        >>> notebook_response = workspace.responses["Notebook"]["Hello World"]
        >>> print(notebook_response["status_code"])  # e.g., 200

        With `get_changed_items` (deploy only git-changed items)
        >>> from fabric_cicd import FabricWorkspace, publish_all_items, get_changed_items
        >>> from azure.identity import AzureCliCredential
        >>> workspace = FabricWorkspace(
        ...     workspace_id="your-workspace-id",
        ...     repository_directory="/path/to/repo",
        ...     item_type_in_scope=["Notebook", "DataPipeline"],
        ...     token_credential=AzureCliCredential()  # or any other TokenCredential
        ... )
        >>> changed = get_changed_items(workspace.repository_directory)
        >>> if changed:
        ...     publish_all_items(workspace, items_to_include=changed)

        With a deployment plan
        >>> from fabric_cicd import FabricWorkspace, publish_all_items, append_feature_flag
        >>> from azure.identity import AzureCliCredential
        >>> append_feature_flag("enable_experimental_features")
        >>> append_feature_flag("enable_bulk_publish")
        >>> workspace = FabricWorkspace(
        ...     workspace_id="your-workspace-id",
        ...     repository_directory="/path/to/repo",
        ...     item_type_in_scope=["DeploymentPlan", "Notebook", "DataPipeline", "Lakehouse", "Environment"],
        ...     token_credential=AzureCliCredential()  # or any other TokenCredential
        ... )
        >>> publish_all_items(workspace, deployment_plan="deployment_plan_ppe")
    """
    fabric_workspace_obj = validate_fabric_workspace_obj(fabric_workspace_obj)

    # Reset per-call publish selections and flags
    fabric_workspace_obj.publish_item_name_exclude_regex = None
    fabric_workspace_obj.publish_folder_path_exclude_regex = None
    fabric_workspace_obj.publish_folder_path_to_include = None
    fabric_workspace_obj.items_to_include = None
    fabric_workspace_obj.shortcut_exclude_regex = None
    fabric_workspace_obj.deployment_plan = None
    fabric_workspace_obj.bulk_publish_enabled = False

    # Clear cached lookups so changes made to workspaces and items since a previous call are picked up
    fabric_workspace_obj._workspaces_cache = None
    fabric_workspace_obj._dynamic_var_cache = {}
    fabric_workspace_obj._item_attribute_cache = {}

    # Get the relevant feature flags for the current publish operation
    responses_enabled = FeatureFlag.ENABLE_RESPONSE_COLLECTION.value in constants.FEATURE_FLAG
    bulk_publish_requested = FeatureFlag.ENABLE_BULK_PUBLISH.value in constants.FEATURE_FLAG
    experimental_features_enabled = FeatureFlag.ENABLE_EXPERIMENTAL_FEATURES.value in constants.FEATURE_FLAG
    folders_publish_enabled = FeatureFlag.DISABLE_WORKSPACE_FOLDER_PUBLISH.value not in constants.FEATURE_FLAG

    # Initialize response collection if feature flag is enabled
    if responses_enabled:
        fabric_workspace_obj.responses = {}

    # Validate workspace capacity before proceeding with the publish operation
    validate_workspace_capacity(fabric_workspace_obj)

    # Apply selective deployment features (for folder-based filtering)
    if folders_publish_enabled:
        if folder_path_exclude_regex is not None and folder_path_to_include is not None:
            msg = "Cannot use both 'folder_path_exclude_regex' and 'folder_path_to_include' simultaneously. Choose one filtering strategy."
            raise InputError(msg, logger)

        if folder_path_exclude_regex is not None:
            validate_folder_path_exclude_regex(folder_path_exclude_regex)
            fabric_workspace_obj.publish_folder_path_exclude_regex = folder_path_exclude_regex

        if folder_path_to_include is not None:
            validate_folder_path_to_include(folder_path_to_include)
            fabric_workspace_obj.publish_folder_path_to_include = folder_path_to_include

    # Apply selective deployment features (for item-based filtering)
    if item_name_exclude_regex:
        logger.warning(
            "Using item_name_exclude_regex is risky as it can prevent needed dependencies from being deployed.  Use at your own risk."
        )
        fabric_workspace_obj.publish_item_name_exclude_regex = item_name_exclude_regex

    if items_to_include is not None:
        validate_items_to_include(items_to_include, operation=constants.OperationType.PUBLISH)
        fabric_workspace_obj.items_to_include = items_to_include

    if shortcut_exclude_regex:
        validate_shortcut_exclude_regex(shortcut_exclude_regex)
        fabric_workspace_obj.shortcut_exclude_regex = shortcut_exclude_regex

    # Refresh deployed and repository folders when folder-based publish is enabled
    if folders_publish_enabled:
        fabric_workspace_obj._refresh_deployed_folders()
        fabric_workspace_obj._refresh_repository_folders()

    # Refresh deployed and repository items
    fabric_workspace_obj._refresh_deployed_items()
    fabric_workspace_obj._refresh_repository_items()

    # Check if bulk publish can be enabled based on certain criteria
    if bulk_publish_requested:
        if not experimental_features_enabled:
            msg = "The 'enable_bulk_publish' feature flag requires 'enable_experimental_features' to be enabled."
            raise InputError(msg, logger)

        reasons = get_bulk_publish_fallback_reasons(fabric_workspace_obj)
        if reasons:
            logger.warning(f"Falling back to standard deployment. Reason: {'; '.join(reasons)}")
        else:
            validate_bulk_publish(fabric_workspace_obj)
            fabric_workspace_obj.bulk_publish_enabled = True

    # Validate plan selection after bulk eligibility is resolved, before any publishing
    if deployment_plan is not None:
        if not fabric_workspace_obj.bulk_publish_enabled:
            msg = "Executing a deployment plan requires bulk publishing. Use bulk publishing or omit the 'deployment_plan' parameter."
            raise InputError(msg, logger)
        fabric_workspace_obj.deployment_plan = validate_deployment_plan(deployment_plan)

    # Execute chosen publish mode
    if fabric_workspace_obj.bulk_publish_enabled:
        # Publish all items in bulk (experimental)
        log_header(logger, "Publishing Items in Bulk")
        publishers_with_async_check = items.ItemPublisher.publish_all_bulk(fabric_workspace_obj)
    else:
        # Publish workspace folders if folder-based publish is enabled
        if folders_publish_enabled:
            fabric_workspace_obj._publish_folders()

        # Publish items in the defined order synchronously (standard)
        total_item_types = len(constants.SERIAL_ITEM_PUBLISH_ORDER)
        publishers_with_async_check: list[items.ItemPublisher] = []
        for order_num, item_type in items.ItemPublisher.get_item_types_to_publish(fabric_workspace_obj):
            log_header(logger, f"Publishing Item {order_num}/{total_item_types}: {item_type.value}")
            publisher = items.ItemPublisher.create(item_type, fabric_workspace_obj)
            publisher.publish_all()
            if publisher.has_async_publish_check:
                publishers_with_async_check.append(publisher)

    # Check asynchronous publish status for relevant item types
    for publisher in publishers_with_async_check:
        log_header(logger, f"Checking {publisher.item_type} Publish State")
        publisher.post_publish_all_check()

    # Return response data if feature flag is enabled and responses were collected
    return fabric_workspace_obj.responses if responses_enabled and fabric_workspace_obj.responses else None


def unpublish_all_orphan_items(
    fabric_workspace_obj: FabricWorkspace,
    item_name_exclude_regex: str = "^$",
    items_to_include: Optional[list[str]] = None,
) -> Optional[dict]:
    """
    Unpublishes all orphaned items not present in the repository except for those matching the exclude regex.

    Args:
        fabric_workspace_obj: The FabricWorkspace object containing the items to be unpublished.
        item_name_exclude_regex: Regex pattern to exclude specific items from being unpublished. Default is '^$' which will exclude nothing.
        items_to_include: List of items in the format "item_name.item_type" that should be unpublished.

    Returns:
        Dict containing all collected API responses if the ``enable_response_collection`` feature flag is enabled
        and at least one response was collected; otherwise, None.

    Note:
        By default, the Fabric Delete Item API moves deleted items to the workspace recycle bin.
        However, not all item types support soft delete; for those types, deletion requires the
        ``enable_hard_delete`` feature flag. Enabling this flag bypasses the recycle bin and
        permanently deletes items. Hard delete requires the workspace **Admin** role.

    items_to_include:
        This is an experimental feature in fabric-cicd. Use at your own risk as selective unpublishing is not recommended due to item dependencies.
        To enable this feature, see How To -> Optional Features for information on which flags to enable.

    Examples:
        Basic usage
        >>> from fabric_cicd import FabricWorkspace, publish_all_items, unpublish_all_orphan_items
        >>> from azure.identity import AzureCliCredential
        >>> workspace = FabricWorkspace(
        ...     workspace_id="your-workspace-id",
        ...     repository_directory="/path/to/repo",
        ...     item_type_in_scope=["Environment", "Notebook", "DataPipeline"],
        ...     token_credential=AzureCliCredential()  # or any other TokenCredential
        ... )
        >>> publish_all_items(workspace)
        >>> unpublish_all_orphan_items(workspace)

        With regex name exclusion
        >>> from fabric_cicd import FabricWorkspace, publish_all_items, unpublish_all_orphan_items
        >>> from azure.identity import AzureCliCredential
        >>> workspace = FabricWorkspace(
        ...     workspace_id="your-workspace-id",
        ...     repository_directory="/path/to/repo",
        ...     item_type_in_scope=["Environment", "Notebook", "DataPipeline"],
        ...     token_credential=AzureCliCredential()
        ... )
        >>> publish_all_items(workspace)
        >>> exclude_regex = ".*_do_not_delete"
        >>> unpublish_all_orphan_items(workspace, item_name_exclude_regex=exclude_regex)

        With items to include
        >>> from fabric_cicd import FabricWorkspace, publish_all_items, unpublish_all_orphan_items, append_feature_flag
        >>> from azure.identity import AzureCliCredential
        >>> append_feature_flag("enable_experimental_features")
        >>> append_feature_flag("enable_items_to_include")
        >>> workspace = FabricWorkspace(
        ...     workspace_id="your-workspace-id",
        ...     repository_directory="/path/to/repo",
        ...     item_type_in_scope=["Environment", "Notebook", "DataPipeline"],
        ...     token_credential=AzureCliCredential()  # or any other TokenCredential
        ... )
        >>> publish_all_items(workspace)
        >>> items_to_include = ["Hello World.Notebook", "Run Hello World.DataPipeline"]
        >>> unpublish_all_orphan_items(workspace, items_to_include=items_to_include)

        With response collection
        >>> from fabric_cicd import FabricWorkspace, publish_all_items, unpublish_all_orphan_items, append_feature_flag
        >>> from azure.identity import AzureCliCredential
        >>> append_feature_flag("enable_response_collection")
        >>> workspace = FabricWorkspace(
        ...     workspace_id="your-workspace-id",
        ...     repository_directory="/path/to/repo",
        ...     item_type_in_scope=["Environment", "Notebook", "DataPipeline"],
        ...     token_credential=AzureCliCredential()  # or any other TokenCredential
        ... )
        >>> publish_all_items(workspace)
        >>> responses = unpublish_all_orphan_items(workspace)
        >>> # Access all unpublish responses
        >>> print(responses)
        >>> # Access individual item response (dict with "header", "body", "status_code" keys)
        >>> notebook_response = workspace.unpublish_responses["Notebook"]["Hello World"]
        >>> print(notebook_response["status_code"])  # e.g., 200
    """
    fabric_workspace_obj = validate_fabric_workspace_obj(fabric_workspace_obj)

    validate_items_to_include(items_to_include, operation=constants.OperationType.UNPUBLISH)

    responses_enabled = FeatureFlag.ENABLE_RESPONSE_COLLECTION.value in constants.FEATURE_FLAG

    # Initialize response collection if feature flag is enabled
    if responses_enabled:
        fabric_workspace_obj.unpublish_responses = {}

    fabric_workspace_obj._refresh_deployed_items()
    fabric_workspace_obj._refresh_repository_items()
    log_header(logger, "Unpublishing Orphaned Items")

    # Track the folders affected by selected item deletions so selective cleanup
    # cannot remove other empty folders in the workspace.
    selected_folder_ids: set[str] = set()

    # Build unpublish order based on reversed publish order, scope, and feature flags
    for item_type in items.ItemPublisher.get_item_types_to_unpublish(fabric_workspace_obj):
        to_delete_list = items.ItemPublisher.get_orphaned_items(
            fabric_workspace_obj,
            item_type,
            item_name_exclude_regex=item_name_exclude_regex if items_to_include is None else None,
            items_to_include=items_to_include,
        )

        if items_to_include is not None and to_delete_list:
            logger.debug(f"Items to include for unpublishing ({item_type}): {to_delete_list}")

        publisher = items.ItemPublisher.create(ItemType(item_type), fabric_workspace_obj)
        if to_delete_list and publisher.has_dependency_tracking:
            to_delete_list = publisher.get_unpublish_order(to_delete_list)

        for item_name in to_delete_list:
            folder_id = fabric_workspace_obj.deployed_items[item_type][item_name].folder_id
            if folder_id:
                selected_folder_ids.add(folder_id)
            fabric_workspace_obj._unpublish_item(item_name=item_name, item_type=item_type)

    fabric_workspace_obj._refresh_deployed_items()
    fabric_workspace_obj._refresh_deployed_folders()
    if FeatureFlag.DISABLE_WORKSPACE_FOLDER_PUBLISH.value not in constants.FEATURE_FLAG:
        if item_name_exclude_regex in (None, "", "^$") and items_to_include is None:
            # The default exclusion selects all orphan items: retain existing cleanup.
            fabric_workspace_obj._unpublish_folders()
        elif selected_folder_ids:
            # A failed item deletion is protected by the refreshed workspace inventory.
            fabric_workspace_obj._unpublish_folders(folder_ids_to_check=selected_folder_ids)

    # Return response data if feature flag is enabled and responses were collected
    return (
        fabric_workspace_obj.unpublish_responses
        if responses_enabled and fabric_workspace_obj.unpublish_responses
        else None
    )


def deploy_with_config(  # noqa: D417
    config_file_path: str,
    *,
    token_credential: TokenCredential,
    environment: str = "N/A",
    config_override: Optional[dict] = None,
    **kwargs,
) -> DeploymentResult:
    """
    Deploy items using YAML configuration file with environment-specific settings.
    This function provides a simplified deployment interface that loads configuration
    from a YAML file and executes deployment operations based on environment-specific
    settings. It constructs the necessary FabricWorkspace object internally
    and handles publish/unpublish operations according to the configuration.

    Args:
        config_file_path: Path to the YAML configuration file as a string.
        token_credential: Azure token credential for authentication (e.g., AzureCliCredential, ClientSecretCredential) - required.
        environment: Environment name to use for deployment (e.g., 'dev', 'test', 'prod'), if missing defaults to 'N/A'.
        config_override: Optional dictionary to override specific configuration values.

    Returns:
        DeploymentResult: A result object containing the deployment status, message, and
            responses (opt-in). The status will be DeploymentStatus.COMPLETED on success.
            The responses field contains a dictionary with ``"publish"`` and/or ``"unpublish"``
            keys mapping to their respective API response data when the
            ``enable_response_collection`` feature flag is enabled and responses were collected,
            otherwise None.

    Raises:
        InputError: If configuration is invalid, environment not found, or input validation fails.
        ConfigValidationError: If configuration file is missing or fails structural validation.

    Note:
        On failure, the raised exception will have a ``deployment_result`` attribute
        containing a ``DeploymentResult`` with ``status`` set to
        ``DeploymentStatus.FAILED``, ``message`` set to the error description, and
        ``responses`` containing any partial API responses collected before the failure
        (requires the ``enable_response_collection`` feature flag, otherwise None).

    Examples:
        Basic usage
        >>> from fabric_cicd import deploy_with_config
        >>> from azure.identity import AzureCliCredential
        >>> credential = AzureCliCredential()
        >>> result = deploy_with_config(
        ...     config_file_path="workspace/config.yml",
        ...     token_credential=credential,
        ...     environment="prod"
        ... )
        >>> print(result.status)    # DeploymentStatus.COMPLETED
        >>> print(result.message)   # "Deployment completed successfully"
        >>> print(result.responses) # {"publish": {...}, "unpublish": {...}} or None

        With custom authentication
        >>> from fabric_cicd import deploy_with_config
        >>> from azure.identity import ClientSecretCredential
        >>> credential = ClientSecretCredential(tenant_id, client_id, client_secret)
        >>> result = deploy_with_config(
        ...     config_file_path="workspace/config.yml",
        ...     token_credential=credential,
        ...     environment="prod"
        ... )

        With override configuration
        >>> from fabric_cicd import deploy_with_config
        >>> from azure.identity import ClientSecretCredential
        >>> credential = ClientSecretCredential(tenant_id, client_id, client_secret)
        >>> result = deploy_with_config(
        ...     config_file_path="workspace/config.yml",
        ...     token_credential=credential,
        ...     environment="prod",
        ...     config_override={
        ...         "core": {
        ...             "item_types_in_scope": ["Notebook"]
        ...         },
        ...         "publish": {
        ...             "skip": {
        ...                 "prod": False
        ...             }
        ...         }
        ...     }
        ... )

        Handling deployment failures
        >>> from fabric_cicd import deploy_with_config
        >>> from azure.identity import AzureCliCredential
        >>> credential = AzureCliCredential()
        >>> try:
        ...     result = deploy_with_config(
        ...         config_file_path="workspace/config.yml",
        ...         token_credential=credential,
        ...         environment="prod"
        ...     )
        ...     print(result.status)    # DeploymentStatus.COMPLETED
        ...     print(result.message)   # "Deployment completed successfully"
        ...     print(result.responses) # {"publish": {...}, "unpublish": {...}} or None
        ... except Exception as e:
        ...     print(e.deployment_result.status)    # DeploymentStatus.FAILED
        ...     print(e.deployment_result.message)   # Original error message
        ...     print(e.deployment_result.responses) # Partial API responses or None
    """
    host_app = kwargs.get("host_app")

    log_header(logger, "Config-Based Deployment")
    logger.info(f"Loading configuration from {config_file_path} for environment '{environment}'")

    # Initialize workspace as None so it exists in except block scope
    workspace = None
    responses_enabled = False

    try:
        # Validate environment
        environment = validate_environment(environment)

        # Load and validate configuration file
        config = load_config_file(config_file_path, environment, config_override)

        # Extract environment-specific settings
        workspace_settings = extract_workspace_settings(config, environment)
        publish_settings = extract_publish_settings(config, environment)
        unpublish_settings = extract_unpublish_settings(config, environment)

        # Apply feature flags and constants if specified
        with config_overrides_scope(config, environment):
            # Determine if response collection flag has been enabled in the config file
            responses_enabled = FeatureFlag.ENABLE_RESPONSE_COLLECTION.value in constants.FEATURE_FLAG

            # When no parameter file is configured or resolved for this environment,
            # parameter_file_path is None and parameterization must be skipped entirely —
            # any parameter.yml that happens to exist in the repository must NOT be auto-discovered.
            skip_parameterization = workspace_settings.get("parameter_file_path") is None

            # Create FabricWorkspace object with extracted settings
            workspace = FabricWorkspace(
                repository_directory=workspace_settings["repository_directory"],
                item_type_in_scope=workspace_settings.get("item_types_in_scope"),
                environment=environment,
                workspace_id=workspace_settings.get("workspace_id"),
                workspace_name=workspace_settings.get("workspace_name"),
                token_credential=token_credential,
                parameter_file_path=workspace_settings.get("parameter_file_path"),
                skip_parameterization=skip_parameterization,
                host_app=host_app,
            )
            # Execute deployment operations based on skip settings
            if not publish_settings.get("skip", False):
                publish_all_items(
                    workspace,
                    item_name_exclude_regex=publish_settings.get("exclude_regex"),
                    folder_path_exclude_regex=publish_settings.get("folder_exclude_regex"),
                    folder_path_to_include=publish_settings.get("folder_path_to_include"),
                    items_to_include=publish_settings.get("items_to_include"),
                    shortcut_exclude_regex=publish_settings.get("shortcut_exclude_regex"),
                    deployment_plan=publish_settings.get("deployment_plan"),
                )
            else:
                logger.info(f"Skipping publish operation for environment '{environment}'")

            if not unpublish_settings.get("skip", False):
                unpublish_all_orphan_items(
                    workspace,
                    item_name_exclude_regex=unpublish_settings.get("exclude_regex", "^$"),
                    items_to_include=unpublish_settings.get("items_to_include"),
                )
            else:
                logger.info(f"Skipping unpublish operation for environment '{environment}'")

    except Exception as e:
        e.deployment_result = DeploymentResult(
            status=DeploymentStatus.FAILED,
            message=str(e),
            responses=_collect_responses(workspace, responses_enabled),
        )
        raise

    logger.info("Config-based deployment completed successfully")
    return DeploymentResult(
        status=DeploymentStatus.COMPLETED,
        message="Deployment completed successfully",
        responses=_collect_responses(workspace, responses_enabled),
    )


def _collect_responses(workspace: Optional[FabricWorkspace], responses_enabled: bool) -> Optional[dict]:
    """Return collected API responses if available, otherwise None."""
    if not responses_enabled or workspace is None:
        return None
    result = {}
    if workspace.responses:
        result["publish"] = workspace.responses
    if workspace.unpublish_responses:
        result["unpublish"] = workspace.unpublish_responses
    return result or None
