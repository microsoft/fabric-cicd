# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Module provides the FabricWorkspace class to manage and publish workspace items to the Fabric API."""

import json
import logging
import os
import re
import threading
from collections.abc import Sequence
from pathlib import Path
from typing import Optional

import dpath
from azure.core.credentials import TokenCredential

from fabric_cicd import constants
from fabric_cicd._common._check_utils import (
    check_regex,
    check_valid_json_content,
    check_valid_yaml_content,
)
from fabric_cicd._common._exceptions import (
    FailedPublishedItemStatusError,
    InputError,
    ParameterFileError,
    ParsingError,
)
from fabric_cicd._common._fabric_endpoint import FabricEndpoint, handle_retry
from fabric_cicd._common._item import Item
from fabric_cicd._common._logging import log_header
from fabric_cicd.constants import FeatureFlag, ItemType

logger = logging.getLogger(__name__)


class FabricWorkspace:
    """A class to manage and publish workspace items to the Fabric API."""

    def __init__(
        self,
        *,
        repository_directory: str,
        token_credential: TokenCredential,
        item_type_in_scope: Optional[list[str]] = None,
        environment: str = "N/A",
        workspace_id: Optional[str] = None,
        workspace_name: Optional[str] = None,
        **kwargs: object,
    ) -> None:
        """
        Initializes the FabricWorkspace instance.

        Args:
            repository_directory: Local directory path of the repository where items are to be deployed from.
            token_credential: The token credential to use for API requests (e.g., AzureCliCredential, ClientSecretCredential) - required.
            item_type_in_scope: Item types that should be deployed for a given workspace. If omitted, defaults to all available item types.
            environment: The environment to be used for parameterization.
            workspace_id: The ID of the workspace to interact with. Either `workspace_id` or `workspace_name` must be provided. Considers only `workspace_id` if both are specified.
            workspace_name: The name of the workspace to interact with. Either `workspace_id` or `workspace_name` must be provided. Considers only `workspace_id` if both are specified.
            kwargs: Additional keyword arguments.

        Examples:
            Basic usage
            >>> from fabric_cicd import FabricWorkspace
            >>> from azure.identity import AzureCliCredential
            >>> workspace = FabricWorkspace(
            ...     workspace_id="your-workspace-id",
            ...     repository_directory="/path/to/repo",
            ...     item_type_in_scope=["Environment", "Notebook", "DataPipeline"],
            ...     token_credential=AzureCliCredential()  # or any other TokenCredential
            ... )

            Basic usage with workspace_name
            >>> from fabric_cicd import FabricWorkspace
            >>> from azure.identity import AzureCliCredential
            >>> workspace = FabricWorkspace(
            ...     workspace_name="your-workspace-name",
            ...     repository_directory="/path/to/repo",
            ...     token_credential=AzureCliCredential()  # or any other TokenCredential
            ... )

            With optional parameters
            >>> from fabric_cicd import FabricWorkspace
            >>> from azure.identity import AzureCliCredential
            >>> workspace = FabricWorkspace(
            ...     workspace_id="your-workspace-id",
            ...     repository_directory="/your/path/to/repo",
            ...     item_type_in_scope=["Environment", "Notebook", "DataPipeline"],
            ...     environment="your-target-environment",
            ...     token_credential=AzureCliCredential()  # or any other TokenCredential
            ... )

            With service principal credentials
            >>> from fabric_cicd import FabricWorkspace
            >>> from azure.identity import ClientSecretCredential
            >>> client_id = "your-client-id"
            >>> client_secret = "your-client-secret"
            >>> tenant_id = "your-tenant-id"
            >>> token_credential = ClientSecretCredential(
            ...     client_id=client_id, client_secret=client_secret, tenant_id=tenant_id
            ... )
            >>> workspace = FabricWorkspace(
            ...     workspace_id="your-workspace-id",
            ...     repository_directory="/your/path/to/repo",
            ...     item_type_in_scope=["Environment", "Notebook", "DataPipeline"],
            ...     token_credential=token_credential
            ... )
        """
        from fabric_cicd._common._validate_input import (
            validate_environment,
            validate_item_type_in_scope,
            validate_repository_directory,
            validate_token_credential,
            validate_workspace_id,
            validate_workspace_name,
        )

        # Validate token_credential. A TokenCredential is required to authenticate API requests
        token_credential = validate_token_credential(token_credential)

        # Initialize endpoint
        self.endpoint = FabricEndpoint(token_credential=token_credential, host_app=kwargs.get("host_app"))

        # Snapshot at construction so subsequent configure_fabric_fqdn calls for a
        # different workspace don't retarget this instance.
        self._api_root_url = constants.DEFAULT_API_ROOT_URL

        # Set workspace_id class variable
        if workspace_id:
            self.workspace_id = validate_workspace_id(workspace_id)
        elif workspace_name:
            self.workspace_id = self._resolve_workspace_id(validate_workspace_name(workspace_name))
        else:
            msg = "Either workspace_name or workspace_id must be specified."
            raise InputError(msg, logger)

        # Validate and set class variables
        self.repository_directory: Path = validate_repository_directory(repository_directory)
        self.item_type_in_scope = validate_item_type_in_scope(item_type_in_scope)
        self.environment = validate_environment(environment)
        self.deployment_plan: Optional[str] = None
        self.publish_item_name_exclude_regex = None
        self.publish_folder_path_exclude_regex = None
        self.publish_folder_path_to_include = None
        self.shortcut_exclude_regex = None
        self.items_to_include = None
        self.responses = None
        self.unpublish_responses = None
        self.repository_folders = {}
        self.repository_items = {}
        self.deployed_folders = {}
        self.deployed_items = {}
        self.contains_param_item_vars = False
        self.bulk_publish_enabled = False

        # Cache for pre-resolved dynamic replacement variable values (used during bulk publish only)
        self._dynamic_var_cache: dict[str, str] = {}

        # Initialize dataflow dependencies dictionary (used in dataflow item processing)
        self.dataflow_dependencies = {}

        # Initialize workspace pools cache (used in Environment item processing)
        self._workspace_pools_cache: Optional[list[dict]] = None
        self._workspace_pools_cache_lock = threading.Lock()

        # Initialize cache for _get_item_attribute method
        self._item_attribute_cache = {}
        self._item_attribute_cache_lock = threading.Lock()

        # Initialize cache for resolved parameter file_path filters. The resolved
        # set depends only on (repository_directory, file_path filter), which is
        # invariant across all files in a single publish, so it is memoized to
        # avoid re-globbing the entire repository once per file per parameter entry.
        self._parameter_filter_path_cache = {}
        self._parameter_filter_path_cache_lock = threading.Lock()

        # Get parameter_file_path from kwargs
        self.parameter_file_path = kwargs.get("parameter_file_path")

        # base_api_url is no longer supported - raise error if provided
        if "base_api_url" in kwargs:
            msg = (
                "Setting base_api_url is no longer supported. Please use the following instead:\n"
                ">>> import fabric_cicd.constants\n"
                ">>> constants.DEFAULT_API_ROOT_URL = '<your_base_api_url>'"
            )
            raise InputError(msg, logger)

        # Initialize parameter file — skipped when config-based deployment omits the
        # 'parameter' field, ensuring repository parameter.yml is not auto-discovered.
        skip_parameterization = kwargs.get("skip_parameterization", False)
        if not skip_parameterization:
            self._refresh_parameter_file()
        else:
            self.environment_parameter = {}
            logger.info(
                "Parameterization skipped: no parameter file configured/provided (environment=%s).",
                self.environment,
            )

    @property
    def base_api_url(self) -> str:
        """Construct the base API URL using constants."""
        return f"{self._api_root_url}/v1/workspaces/{self.workspace_id}"

    def _resolve_workspace_id(self, workspace_name: str) -> str:
        """Resolve workspace ID based on the workspace name given."""
        response = self.endpoint.invoke(method="GET", url=f"{self._api_root_url}/v1/workspaces")
        for workspace in response["body"]["value"]:
            if workspace["displayName"] == workspace_name:
                return workspace["id"]
        msg = f"Workspace ID could not be resolved from workspace name: {workspace_name}."
        raise InputError(msg, logger)

    def _resolve_workspace_name(self) -> str:
        """Resolve workspace display name of the target workspace ID."""
        response = self.endpoint.invoke(method="GET", url=f"{self._api_root_url}/v1/workspaces/{self.workspace_id}")
        if "displayName" in response.get("body", {}):
            return response["body"]["displayName"]
        msg = f"Workspace name could not be resolved from workspace ID: {self.workspace_id}."
        raise InputError(msg, logger)

    def _lookup_item_attribute(self, workspace_id: str, item_type: str, item_name: str, attribute_name: str) -> str:
        """Lookup item attribute in the specified workspace based on item type and name."""
        response = self.endpoint.invoke(method="GET", url=f"{self._api_root_url}/v1/workspaces/{workspace_id}/items")
        for item in response["body"]["value"]:
            if item["type"] == item_type and item["displayName"] == item_name:
                item_guid = item["id"]
                if attribute_name == "id":
                    return item_guid
                # For other attribute, use the item guid to get the attribute value
                return self._get_item_attribute(workspace_id, item_type, item_guid, item_name, attribute_name)

        msg = f"Failed to look up item in workspace: {workspace_id}, item_type: {item_type}, item_name: {item_name}"
        raise InputError(msg, logger)

    def _get_item_attribute(
        self,
        workspace_id: str,
        item_type: str,
        item_guid: str,
        item_name: str,
        attribute_name: str,
        required: bool = True,
    ) -> str:
        """Returns the attribute value of an item in the specified workspace based on item type and id"""
        # No need to make API calls if we don't have an item guid
        if not item_guid:
            return ""

        # Create a cache key for this request
        cache_key_prefix = (workspace_id, item_type, item_guid, item_name)
        cache_key = (*cache_key_prefix, attribute_name)

        # Check if result is already cached
        with self._item_attribute_cache_lock:
            if cache_key in self._item_attribute_cache:
                return self._item_attribute_cache[cache_key]

        # Check if this item type has property mappings
        if item_type not in constants.PROPERTY_PATH_ATTR_MAPPING:
            logger.debug(f"No property path mappings defined for {item_type}")
            return ""

        # Get the attribute mappings for this item type
        attribute_mappings = constants.PROPERTY_PATH_ATTR_MAPPING.get(item_type)

        # Check if the requested attribute is supported
        if attribute_name not in attribute_mappings:
            logger.debug(
                f"Attribute '{attribute_name}' not supported for {item_type} '{item_name}'. Supported: {list(attribute_mappings.keys())}"
            )
            return ""

        # Get the property path for this attribute
        property_path = attribute_mappings[attribute_name]

        response = self.endpoint.invoke(
            method="GET",
            url=f"{self._api_root_url}/v1/workspaces/{workspace_id}/{item_type.lower()}s/{item_guid}",
        )
        # Extract the attribute value using the path
        attribute_value = dpath.get(response, property_path, default="")

        if not attribute_value:
            msg = f"Attribute value not found for {item_type} '{item_name}'"
            # required=False allows skipping items whose attributes aren't yet available (asynchronous provisioning)
            if not required:
                logger.warning(f"{msg} (attribute='{attribute_name}'); skipping (item may be newly provisioned)")
                return ""
            raise InputError(msg, logger)

        # Special handling for SQL Database attributes that require additional processing
        if item_type == ItemType.SQL_DATABASE.value and attribute_name in {"sqlendpoint", "sqlendpointfqdn"}:
            sql_endpoint = attribute_value
            sql_endpoint_fqdn = sql_endpoint.split(",", 1)[0]
            with self._item_attribute_cache_lock:
                self._item_attribute_cache.update({
                    (*cache_key_prefix, "sqlendpoint"): sql_endpoint,
                    (*cache_key_prefix, "sqlendpointfqdn"): sql_endpoint_fqdn,
                })
            return sql_endpoint if attribute_name == "sqlendpoint" else sql_endpoint_fqdn

        # Cache the result before returning
        with self._item_attribute_cache_lock:
            self._item_attribute_cache[cache_key] = attribute_value
        return attribute_value

    def _wait_for_item_attribute_provisioning(
        self, item_type: str, item_guid: str, item_name: str, attribute_name: str
    ) -> None:
        """
        Poll an item until an asynchronously provisioned attribute becomes available.

        SQL endpoints (`sqlendpoint` / `sqlendpointfqdn` / `sqlendpointid`) and the Eventhouse query URI
        (`queryserviceuri`) are provisioned asynchronously after the item is created, so a
        freshly deployed item may not expose them immediately. Serial publishing waits for this
        via `check_sqlendpoint_provision_status`; staged bulk publishing calls this method
        between stages so a downstream stage does not resolve a dynamic variable to an empty value.

        Args:
            item_type: The item type.
            item_guid: The deployed item ID.
            item_name: The item display name.
            attribute_name: The asynchronously provisioned attribute to wait for.
        """
        if not item_guid:
            return

        property_path = constants.PROPERTY_PATH_ATTR_MAPPING.get(item_type, {}).get(attribute_name)
        if property_path is None:
            return

        item_url = f"{self.base_api_url}/{item_type.lower()}s/{item_guid}"
        iteration = 1

        while True:
            response = self.endpoint.invoke(method="GET", url=item_url)

            if dpath.get(response, property_path, default=""):
                logger.debug(
                    f"{constants.INDENT}Attribute '{attribute_name}' provisioned for {item_type} '{item_name}'"
                )
                return

            # Terminal-failure detection where the API exposes a provisioning status (Lakehouse / Mirrored Database)
            provisioning_status = dpath.get(
                response, "body/properties/sqlEndpointProperties/provisioningStatus", default=None
            )
            if provisioning_status == "Failed":
                msg = f"Cannot resolve '{attribute_name}' for {item_type} '{item_name}' (provisioning failed)"
                raise FailedPublishedItemStatusError(msg, logger)

            handle_retry(
                attempt=iteration,
                base_delay=5,
                response_retry_after=30,
                prepend_message=f"{constants.INDENT}Waiting for '{attribute_name}' provisioning on {item_type} '{item_name}'",
            )
            iteration += 1

    def _get_workspace_pools(self) -> list[dict]:
        """Return the list of workspace custom Spark pools, fetching from the API on first call.

        The result is cached so that subsequent calls during the same deployment
        do not make additional API requests. Thread-safe via a lock.

        Returns:
            A list of pool dictionaries from the Fabric Spark custom-pools API.
        """
        with self._workspace_pools_cache_lock:
            if self._workspace_pools_cache is None:
                # https://learn.microsoft.com/en-us/rest/api/fabric/spark/custom-pools/list-workspace-custom-pools
                response = self.endpoint.invoke(
                    method="GET",
                    url=f"{self.base_api_url}/spark/pools",
                )

                pools = response.get("body", {}).get("value") if isinstance(response, dict) else None
                if not isinstance(pools, list):
                    msg = f"Unexpected response from Spark pools API: expected 'body.value' to be a list. Response: {response}"
                    raise InputError(msg, logger)
                self._workspace_pools_cache = pools

            return self._workspace_pools_cache

    def _refresh_parameter_file(self) -> None:
        """Load parameters if file is present."""
        from fabric_cicd._parameter._parameter import Parameter

        log_header(logger, "Validating Parameter File")

        # Initialize the parameter dict and Parameter object
        self.environment_parameter = {}
        parameter_obj = Parameter(
            repository_directory=self.repository_directory,
            item_type_in_scope=self.item_type_in_scope,
            environment=self.environment,
            parameter_file_name=constants.PARAMETER_FILE_NAME,
            parameter_file_path=self.parameter_file_path,
        )
        is_valid = parameter_obj._validate_parameter_file()
        if is_valid:
            self.environment_parameter = parameter_obj.environment_parameter
            self.contains_param_item_vars = bool(
                parameter_obj._search_dynamic_replacement_item_variables_in_parameter_file()
            )
        else:
            msg = "Deployment terminated due to an invalid parameter file"
            raise ParameterFileError(msg, logger)

    def _refresh_repository_items(self) -> None:
        """Refreshes the repository_items dictionary by scanning the repository directory."""
        self.repository_items = {}
        empty_logical_id_paths = []  # Collect all paths with empty logical IDs
        visited_logical_ids = set()  # Track visited logical IDs to avoid duplicates
        item_paths = {}  # Track item paths by (type, name) to find duplicates

        for root, _dirs, files in os.walk(self.repository_directory):
            directory = Path(root)
            # valid item directory with .platform file within
            if ".platform" in files:
                item_metadata_path = directory / ".platform"

                # Print a warning and skip directory if empty
                if not any(directory.iterdir()):
                    logger.warning(f"Directory {directory.name} is empty.")
                    continue

                # Attempt to read metadata file
                try:
                    with Path.open(item_metadata_path, encoding="utf-8") as file:
                        item_metadata = json.load(file)
                except FileNotFoundError as e:
                    msg = f"{item_metadata_path} path does not exist in the specified repository. {e}"
                    ParsingError(msg, logger)
                except json.JSONDecodeError as e:
                    msg = f"Error decoding JSON in {item_metadata_path}. {e}"
                    ParsingError(msg, logger)

                # Ensure required metadata fields are present
                if "type" not in item_metadata["metadata"] or "displayName" not in item_metadata["metadata"]:
                    msg = f"displayName & type are required in {item_metadata_path}"
                    raise ParsingError(msg, logger)

                item_type = item_metadata["metadata"]["type"]
                item_description = item_metadata["metadata"].get("description", "")
                item_name = item_metadata["metadata"]["displayName"]
                item_logical_id = item_metadata["config"]["logicalId"]

                # Check for empty logical ID and collect the path
                if not item_logical_id or item_logical_id.strip() == "":
                    empty_logical_id_paths.append(str(item_metadata_path))
                    continue  # Skip processing this item further

                # Validate duplicate logical IDs (skip default GUID as export API uses it as a placeholder)
                if item_logical_id != constants.DEFAULT_GUID:
                    if item_logical_id in visited_logical_ids:
                        msg = f"Duplicate logicalId '{item_logical_id}' found in {item_metadata_path}"
                        raise FailedPublishedItemStatusError(msg, logger)
                    visited_logical_ids.add(item_logical_id)

                item_path = directory
                relative_path = f"/{directory.relative_to(self.repository_directory).as_posix()}"
                item_paths.setdefault((item_type, item_name), []).append(relative_path)
                # Special handling for KQLDatabase items:
                # .Eventhouse/.children/ directory structure, requires extracting the
                # parent folder path before the Eventhouse container, not just
                # the immediate parent directory
                if item_type == ItemType.KQL_DATABASE.value:
                    pattern = re.compile(constants.KQL_DATABASE_FOLDER_PATH_REGEX)
                    match = pattern.match(relative_path)
                    relative_parent_path = match.group(1) if match else None
                elif item_type == ItemType.ORG_APP_AUDIENCE.value:
                    # Set the OrgAppAudience to the same workspace folder as its parent OrgApp.
                    match = re.match(constants.ORG_APP_AUDIENCE_FOLDER_PATH_REGEX, relative_path)
                    relative_parent_path = match.group(1) if match else None
                else:
                    relative_parent_path = "/".join(relative_path.split("/")[:-1])

                if FeatureFlag.DISABLE_WORKSPACE_FOLDER_PUBLISH.value not in constants.FEATURE_FLAG:
                    item_folder_id = self.repository_folders.get(relative_parent_path, "")
                else:
                    item_folder_id = ""

                # Get the GUID if the item is already deployed
                item_guid = self.deployed_items.get(item_type, {}).get(item_name, Item("", "", "", "")).guid

                if item_type not in self.repository_items:
                    self.repository_items[item_type] = {}

                # Add the item to the repository_items dictionary
                self.repository_items[item_type][item_name] = Item(
                    type=item_type,
                    name=item_name,
                    description=item_description,
                    guid=item_guid,
                    logical_id=item_logical_id,
                    path=item_path,
                    folder_id=item_folder_id,
                    folder_path=relative_parent_path,
                )

                self.repository_items[item_type][item_name].collect_item_files()

        # If we found any empty logical IDs, raise an error with all paths
        if empty_logical_id_paths:
            if len(empty_logical_id_paths) == 1:
                msg = f"logicalId cannot be empty in {empty_logical_id_paths[0]}"
            else:
                paths_list = "\n  - ".join(empty_logical_id_paths)
                msg = f"logicalId cannot be empty in the following files:\n  - {paths_list}"
            raise ParsingError(msg, logger)

        # A workspace holds one item per type and name. Only items selected for publish are checked.
        duplicate_messages = [
            f"'{name}.{item_type}' found in {', '.join(sorted(paths))}"
            for (item_type, name), paths in item_paths.items()
            if len(paths) > 1
            and item_type in self.item_type_in_scope
            and not self._is_excluded_by_item_filters(name, item_type)
        ]
        if duplicate_messages:
            if len(duplicate_messages) == 1:
                msg = f"Duplicate item {duplicate_messages[0]}. Item names must be unique per item type."
            else:
                duplicates_list = "\n  - ".join(duplicate_messages)
                msg = f"Duplicate items found:\n  - {duplicates_list}\nItem names must be unique per item type."
            raise ParsingError(msg, logger)

    def _is_excluded_by_item_filters(self, item_name: str, item_type: str) -> bool:
        """Check if items_to_include or publish_item_name_exclude_regex leaves the item out of the publish."""
        if self.items_to_include is not None:
            included_items = {item.lower() for item in self.items_to_include}
            if f"{item_name}.{item_type}".lower() not in included_items:
                return True

        if self.publish_item_name_exclude_regex:
            regex_pattern = check_regex(self.publish_item_name_exclude_regex)
            return bool(regex_pattern.match(item_name))

        return False

    def _refresh_deployed_items(self) -> None:
        """Refreshes the deployed_items dictionary by querying the Fabric workspace items API."""
        # Get all items in workspace
        # https://learn.microsoft.com/en-us/rest/api/fabric/core/items/get-item
        response = self.endpoint.invoke(method="GET", url=f"{self.base_api_url}/items")

        self.deployed_items = {}
        self.workspace_items = {}

        for item in response["body"]["value"]:
            item_type = item["type"]
            item_description = item["description"]
            item_name = item["displayName"]
            item_guid = item["id"]
            item_folder_id = item.get("folderId", "")
            sql_endpoint = ""
            sql_endpoint_id = ""
            query_service_uri = ""
            sql_endpoint_fqdn = ""

            # Add an empty dictionary if the item type hasn't been added yet
            if item_type not in self.deployed_items:
                self.deployed_items[item_type] = {}

            if item_type not in self.workspace_items:
                self.workspace_items[item_type] = {}

            # Only collect attribute values when parameterization with dynamic replacement variables is in use
            if self.contains_param_item_vars:
                # Get additional properties - eagerly fetch attribute values for specific item types
                if item_type in [
                    ItemType.LAKEHOUSE.value,
                    ItemType.MIRRORED_DATABASE.value,
                    ItemType.MIRRORED_AZURE_DATABRICKS_CATALOG.value,
                    ItemType.WAREHOUSE.value,
                    ItemType.SQL_DATABASE.value,
                ]:
                    sql_endpoint = self._get_item_attribute(
                        self.workspace_id, item_type, item_guid, item_name, "sqlendpoint", required=False
                    )
                    sql_endpoint_id = self._get_item_attribute(
                        self.workspace_id, item_type, item_guid, item_name, "sqlendpointid", required=False
                    )
                    if item_type == ItemType.SQL_DATABASE.value:
                        sql_endpoint_fqdn = self._get_item_attribute(
                            self.workspace_id, item_type, item_guid, item_name, "sqlendpointfqdn", required=False
                        )
                if item_type in [ItemType.EVENTHOUSE.value]:
                    query_service_uri = self._get_item_attribute(
                        self.workspace_id, item_type, item_guid, item_name, "queryserviceuri", required=False
                    )

            # Add item details to the deployed_items dictionary
            self.deployed_items[item_type][item_name] = Item(
                type=item_type,
                name=item_name,
                description=item_description,
                guid=item_guid,
                folder_id=item_folder_id,
            )

            # Add item details to the workspace_items dictionary required for parameterization (public-facing attributes)
            self.workspace_items[item_type][item_name] = {
                "id": item_guid,
                "sqlendpoint": sql_endpoint,
                "sqlendpointfqdn": sql_endpoint_fqdn,
                "sqlendpointid": sql_endpoint_id,
                "queryserviceuri": query_service_uri,
            }

    def _replace_logical_ids(self, raw_file: str) -> str:
        """
        Replaces logical IDs with deployed GUIDs in the raw file content.

        Args:
            raw_file: The raw file content where logical IDs need to be replaced.
        """
        for item_name in self.repository_items.values():
            for item_details in item_name.values():
                logical_id = item_details.logical_id
                item_guid = item_details.guid

                # Skip placeholder logical IDs (default GUID) used by items via export API
                if logical_id == constants.DEFAULT_GUID:
                    continue

                if logical_id in raw_file:
                    if item_guid == "":
                        msg = f"Cannot replace logical ID '{logical_id}' as referenced item is not yet deployed."
                        raise ParsingError(msg, logger)
                    raw_file = raw_file.replace(logical_id, item_guid)

        return raw_file

    def _apply_key_value_replace(
        self, parameter_dict: dict, raw_file: str, file_path: Path, count_only: bool = False
    ) -> tuple[str, Optional[int]]:
        """
        Applies a single key_value_replace entry to file content, routing by find_key type and file type.

        TMDL paths (e.g. ``expression.<Name>``) apply only to ``.tmdl`` files; JSONPath keys (``$...``)
        apply only to JSON content or YAML files.

        Args:
            parameter_dict: The key_value_replace parameter dictionary.
            raw_file: The file content.
            file_path: The path of the file.
            count_only: When True, only count the matches and return the content unchanged.

        Returns:
            A tuple of the (possibly updated) content and the match count, or None when the entry does not apply to the file.
        """
        from fabric_cicd._parameter._utils import replace_key_value, replace_key_value_tmdl

        file_suffix = Path(file_path).suffix.lower()
        find_key = parameter_dict.get("find_key")
        is_jsonpath = isinstance(find_key, str) and find_key.strip().startswith("$")

        if file_suffix == ".tmdl":
            if is_jsonpath:
                return raw_file, None
            return replace_key_value_tmdl(
                self, parameter_dict, raw_file, self.environment, count_only=count_only, file_label=str(file_path)
            )

        if not is_jsonpath:
            return raw_file, None

        if check_valid_json_content(raw_file):
            return replace_key_value(self, parameter_dict, raw_file, self.environment, count_only=count_only)

        # Avoid treating content from non-YAML files as YAML
        if file_suffix in constants.YAML_FILE_EXTENSIONS and check_valid_yaml_content(raw_file):
            return replace_key_value(
                self, parameter_dict, raw_file, self.environment, is_yaml=True, count_only=count_only
            )

        return raw_file, None

    def _check_key_value_match_policy(self, item_obj: Item, files: list) -> None:
        """
        Enforces the key_value_replace ``match_policy`` for an item before its files are parameterized.

        Matches are counted per entry across all of the item's files that pass the entry's filters.
        With ``match_policy: strict`` zero or multiple matches raise a ParameterFileError; with the default
        ``lenient`` policy zero matches are logged at debug level and multiple matches log a warning.

        Args:
            item_obj: The Item object being published.
            files: The item files that will be parameterized.
        """
        from fabric_cicd._parameter._utils import check_replacement, extract_parameter_filters, process_environment_key

        entries = self.environment_parameter.get("key_value_replace") or []
        if not isinstance(entries, list):
            return

        multiple_entries = len(entries) > 1
        for entry_num, parameter_dict in enumerate(entries, start=1):
            replace_value = parameter_dict.get("replace_value")
            if not isinstance(replace_value, dict):
                continue
            if self.environment not in process_environment_key(self.environment, dict(replace_value)):
                continue

            input_type, input_name, input_path = extract_parameter_filters(self, parameter_dict)
            in_scope = False
            matched_files: list[tuple[str, int]] = []
            for file in files:
                if not check_replacement(
                    input_type, input_name, input_path, item_obj.type, item_obj.name, file.file_path
                ):
                    continue
                _, count = self._apply_key_value_replace(parameter_dict, file.contents, file.file_path, count_only=True)
                if count is None:
                    continue
                in_scope = True
                if count:
                    matched_files.append((file.relative_path, count))

            if not in_scope:
                continue

            total = sum(count for _, count in matched_files)
            if total == 1:
                continue

            find_key = parameter_dict.get("find_key")
            entry_label = f"key_value_replace {entry_num}" if multiple_entries else "key_value_replace"
            item_label = f"{item_obj.type} '{item_obj.name}'"
            policy = str(parameter_dict.get("match_policy", "lenient")).lower()
            files_detail = ", ".join(f"{path} ({count})" for path, count in matched_files)

            if policy == "strict":
                if total == 0:
                    msg = (
                        f"{entry_label} with match_policy 'strict': find_key '{find_key}' found no match in "
                        f"{item_label}; expected exactly one"
                    )
                else:
                    msg = (
                        f"{entry_label} with match_policy 'strict': find_key '{find_key}' found {total} matches in "
                        f"{item_label}; expected exactly one. Matching files: {files_detail}"
                    )
                raise ParameterFileError(msg, logger)

            if total == 0:
                logger.debug(f"{entry_label}: find_key '{find_key}' found no match in {item_label}")
            else:
                logger.warning(
                    f"{entry_label}: find_key '{find_key}' found {total} matches in {item_label}; replacing all. "
                    f"Matching files: {files_detail}"
                )

    def _replace_parameters(self, file_obj: object, item_obj: object) -> str:
        """
        Replaces values found in parameter file with the chosen environment value. Handles two parameter dictionary structures.

        Args:
            file_obj: The File object instance that provides the file content and file path.
            item_obj: The Item object instance that provides the item type and item name.
        """
        from fabric_cicd._parameter._utils import (
            check_replacement,
            extract_find_value,
            extract_parameter_filters,
            extract_replace_value,
            process_environment_key,
        )

        # Parse the file_obj and item_obj
        raw_file = file_obj.contents
        item_type = item_obj.type
        item_name = item_obj.name
        file_path = file_obj.file_path

        if "key_value_replace" in self.environment_parameter:
            for parameter_dict in self.environment_parameter.get("key_value_replace"):
                # Extract the file filter values and set the match condition
                input_type, input_name, input_path = extract_parameter_filters(self, parameter_dict)
                filter_match = check_replacement(input_type, input_name, input_path, item_type, item_name, file_path)

                # Perform replacement if condition is met and the file type fits the find_key (TMDL, JSON or YAML)
                if filter_match:
                    raw_file, _ = self._apply_key_value_replace(parameter_dict, raw_file, file_path)

        if "find_replace" in self.environment_parameter:
            for parameter_dict in self.environment_parameter.get("find_replace"):
                # Extract the file filter values and set the match condition
                input_type, input_name, input_path = extract_parameter_filters(self, parameter_dict)
                filter_match = check_replacement(input_type, input_name, input_path, item_type, item_name, file_path)

                # Extract the find_pattern and replace_value_dict
                find_info = extract_find_value(parameter_dict, raw_file, filter_match, workspace_obj=self)
                replace_value_dict = process_environment_key(self.environment, parameter_dict.get("replace_value", {}))

                # Replace any found references with specified environment value if conditions are met
                if filter_match and self.environment in replace_value_dict and find_info["has_matches"]:
                    replace_value = extract_replace_value(self, replace_value_dict[self.environment])
                    if replace_value:
                        pattern = find_info["pattern"]
                        is_regex = find_info["is_regex"]
                        ignore_case = find_info["ignore_case"]
                        flags = re.IGNORECASE if ignore_case else 0

                        if is_regex:
                            # For regex patterns, use re.sub with lambda to replace only the captured group
                            # Use string slicing to precisely replace only the captured group (group 1)
                            # The slicing calculates relative positions: match.start(1) - match.start(0) gives
                            # the start position of group 1 within the full match, and similarly for end position
                            raw_file = re.sub(
                                pattern,
                                lambda match, repl=replace_value: (
                                    match.group(0)[: match.start(1) - match.start(0)]
                                    + repl
                                    + match.group(0)[match.end(1) - match.start(0) :]
                                ),
                                raw_file,
                                flags=flags,
                            )
                            logger.debug(
                                f"Replacing regex pattern '{pattern}' captured group with '{replace_value}' in {item_name}.{item_type}"
                            )
                        else:
                            # For non-regex matches, use re.sub when case-insensitive, otherwise plain replace
                            if ignore_case:
                                raw_file = re.sub(
                                    re.escape(pattern),
                                    lambda _match, repl=replace_value: repl,
                                    raw_file,
                                    flags=re.IGNORECASE,
                                )
                            else:
                                raw_file = raw_file.replace(pattern, replace_value)
                            logger.debug(f"Replacing '{pattern}' with '{replace_value}' in {item_name}.{item_type}")

        return raw_file

    def _replace_workspace_ids(self, raw_file: str, item_obj: Item) -> str:
        """
        Replaces default workspace ID references (00000000-0000-0000-0000-000000000000)
        with the target workspace ID in the raw file content.

        Args:
            raw_file: The raw file content where workspace IDs need to be replaced.
            item_obj: The Item object instance that provides the item type.
        """
        # Use re.sub to replace all matches
        raw_file = re.sub(
            constants.WORKSPACE_ID_REFERENCE_REGEX,
            lambda match: (
                match.group(0).replace(constants.DEFAULT_GUID, self.workspace_id)
                if match.group(2) == constants.DEFAULT_GUID
                else match.group(0)
            ),
            raw_file,
        )
        # Replace groupId references to the default workspace ID GUID (all zeros) only in Data Pipelines
        # (semantic model refresh activity)
        if item_obj.type == ItemType.DATA_PIPELINE.value:
            raw_file = re.sub(
                constants.DATAPIPELINE_GROUP_ID_REFERENCE_REGEX,
                rf"\g<1>{self.workspace_id}\g<2>",
                raw_file,
            )
        # For Reflex items, also replace default workspace IDs embedded in escaped action definitions
        if item_obj.type == ItemType.REFLEX.value:
            raw_file = re.sub(
                constants.REFLEX_WORKSPACE_ID_REFERENCE_REGEX,
                rf"\g<1>{self.workspace_id}\g<2>",
                raw_file,
            )

        return raw_file

    def _convert_id_to_name(self, item_type: str, generic_id: str, lookup_type: str) -> str:
        """
        For a given item_type and id, returns the item name. Special handling for both deployed and repository items.

        Args:
            item_type: Type of the item (e.g., Notebook, Environment).
            generic_id: Logical id or item guid of the item based on lookup_type.
            lookup_type: Finding references in deployed file or repo file (Deployed or Repository).
        """
        lookup_dict = self.repository_items if lookup_type == "Repository" else self.deployed_items

        for item_details in lookup_dict[item_type].values():
            lookup_id = item_details.logical_id if lookup_type == "Repository" else item_details.guid
            if lookup_id == generic_id:
                return item_details.name
        # if not found
        return None

    def _convert_path_to_id(self, item_type: str, path: str) -> str:
        """
        For a given path and item type, returns the logical id.

        Args:
            item_type: Type of the item (e.g., Notebook, Environment).
            path: Full path of the desired item.
        """
        if item_type in self.repository_items:
            for item_details in self.repository_items[item_type].values():
                if item_details.path == Path(path):
                    return item_details.logical_id
        # if not found
        return None

    def _publish_item(
        self,
        item_name: str,
        item_type: str,
        exclude_path: str = r"^(?!.*)",
        func_process_file: Optional[callable] = None,
        options: Optional[dict] = None,
        **kwargs,
    ) -> None:
        """
        Publishes or updates an item in the Fabric Workspace.

        Args:
            item_name: Name of the item to publish.
            item_type: Type of the item (e.g., Notebook, Environment).
            exclude_path: Regex string of paths to exclude. Defaults to r"^(?!.*)".
            func_process_file: Custom function to process file contents. Defaults to None.
            options: Dictionary of additional options for the update definition operation (e.g., {"allowPurgeData": True}). Defaults to None.
            **kwargs: Additional keyword arguments.
        """
        item = self.repository_items[item_type][item_name]

        # Initialize response collection for this item if responses are being tracked
        api_response = None

        # Skip publishing if the item matches any exclusion/inclusion filter
        # FILTER ORDER: Item Exclusion → Folder Exclusion → Folder Inclusion
        # Note: items_to_include filtering is applied upstream in publish_all() via get_items_to_publish().
        if self._apply_publish_filters(item, item_name, item_type):
            return

        if FeatureFlag.DISABLE_WORKSPACE_FOLDER_PUBLISH.value not in constants.FEATURE_FLAG:
            item.folder_id = self.repository_folders.get(item.folder_path, "")

        item_guid = item.guid
        item_description = item.description
        item_files = item.item_files

        metadata_body = {"displayName": item_name, "type": item_type, "description": item_description}

        # Only shell deployment, no definition support (item_type can be overridden via kwargs)
        shell_only_publish = kwargs.get("shell_only_publish", item_type in constants.SHELL_ONLY_PUBLISH)

        if shell_only_publish:
            combined_body = metadata_body
        else:
            item_payload = []
            # Enforce key_value_replace match_policy across the files that will be parameterized
            self._check_key_value_match_policy(
                item,
                [
                    file
                    for file in item_files
                    if not re.match(exclude_path, file.relative_path)
                    and file.type == "text"
                    and not str(file.file_path).endswith(".platform")
                ],
            )
            for file in item_files:
                if not re.match(exclude_path, file.relative_path):
                    if file.type == "text" and not str(file.file_path).endswith(".platform"):
                        # Only enable parameter replacement in Variable Library item definition files
                        if item_type in (ItemType.VARIABLE_LIBRARY.value, ItemType.DEPLOYMENT_PLAN.value):
                            file.contents = self._replace_parameters(file, item)
                        # Apply default processing for all other item definition files
                        else:
                            file.contents = func_process_file(self, item, file) if func_process_file else file.contents
                            file.contents = self._replace_logical_ids(file.contents)
                            file.contents = self._replace_parameters(file, item)
                            file.contents = self._replace_workspace_ids(file.contents, item)

                    item_payload.append(file.base64_payload)
            # Some item definitions require specifying the format as multiple API versions exist (i.e. Spark Job Definitions)
            if kwargs.get("api_format"):
                definition_body = {"definition": {"format": kwargs["api_format"], "parts": item_payload}}
            else:
                definition_body = {"definition": {"parts": item_payload}}
            combined_body = {**metadata_body, **definition_body}

        logger.info(f"Publishing {item_type} '{item_name}'")

        is_deployed = bool(item_guid)

        if not is_deployed:
            if kwargs.get("creation_payload"):
                combined_body["creationPayload"] = kwargs["creation_payload"]
            combined_body = {**combined_body, **{"folderId": item.folder_id}}

            # Create a new item if it does not exist
            # https://learn.microsoft.com/en-us/rest/api/fabric/core/items/create-item
            item_create_response = self.endpoint.invoke(
                method="POST", url=f"{self.base_api_url}/items", body=combined_body
            )
            api_response = item_create_response
            item_guid = item_create_response["body"]["id"]
            self.repository_items[item_type][item_name].guid = item_guid

        elif is_deployed and not shell_only_publish:
            # Update the item's definition if full publish is required
            # https://learn.microsoft.com/en-us/rest/api/fabric/core/items/update-item-definition
            update_body = {**definition_body, "options": options} if options is not None else definition_body
            update_response = self.endpoint.invoke(
                method="POST",
                url=f"{self.base_api_url}/items/{item_guid}/updateDefinition?updateMetadata=True",
                body=update_body,
            )
            api_response = update_response
        elif is_deployed and shell_only_publish:
            # Remove the 'type' key as it's not supported in the update-item API
            metadata_body.pop("type", None)

            # Update the item's metadata
            # https://learn.microsoft.com/en-us/rest/api/fabric/core/items/update-item
            metadata_update_response = self.endpoint.invoke(
                method="PATCH",
                url=f"{self.base_api_url}/items/{item_guid}",
                body=metadata_body,
            )
            api_response = metadata_update_response

        # Parent-managed items cannot move independently, even if their cached
        # folder differs after a parent move.
        if (
            FeatureFlag.DISABLE_WORKSPACE_FOLDER_PUBLISH.value not in constants.FEATURE_FLAG
            and item_type not in constants.NON_MOVABLE_ITEM_TYPES
        ):
            deployed_item = self.deployed_items.get(item_type, {}).get(item_name) if is_deployed else None
            # Check if the folder has changed
            if deployed_item is not None and deployed_item.folder_id != item.folder_id:
                # Move the item to the correct folder if it has been moved
                # https://learn.microsoft.com/en-us/rest/api/fabric/core/items/move-item
                move_response = self.endpoint.invoke(
                    method="POST",
                    url=f"{self.base_api_url}/items/{item_guid}/move",
                    body={"targetFolderId": f"{item.folder_id}"},
                )
                # For move operations, combine responses if we're tracking them
                if self.responses is not None:
                    if api_response:
                        # If we already have a response, combine them
                        api_response = {"publish_response": api_response, "move_response": move_response}
                    else:
                        # If move is the only operation, use the move response
                        api_response = move_response
                logger.debug(
                    f"Moved {item_guid} from folder_id {self.deployed_items[item_type][item_name].folder_id} to folder_id {item.folder_id}"
                )

        # Store response if responses are being tracked
        if self.responses is not None and api_response:
            # Initialize item_type dictionary if it doesn't exist
            if item_type not in self.responses:
                self.responses[item_type] = {}
            self.responses[item_type][item_name] = api_response

        # skip_publish_logging provided in kwargs to suppress logging if further processing is to be done
        if not kwargs.get("skip_publish_logging", False):
            logger.info(f"{constants.INDENT}Published {item_type} '{item_name}'")
        return

    def _publish_items(
        self,
        items_with_context: Sequence[tuple[str, "Item", object]],
        skipped_items: Optional[list[str]] = None,
        deployment_plan_options: Optional[dict[str, object]] = None,
    ) -> None:
        """
        Publishes or updates items in bulk via the bulk import API.

        Args:
            items_with_context: A list of tuples containing item name, Item object, and publisher context required for processing the item files.
            skipped_items: Optional list of "Type: Name" strings for items skipped by publish filters.
            deployment_plan_options: Dictionary of bulk import API options that may include a valid deployment plan.
        """
        # Prepare the definition parts for all items to be published in bulk
        definition_parts = []
        item_options_by_logical_id = []
        for _item_name, item, publisher in items_with_context:
            item_parts = self._prepare_bulk_item_parts(item, publisher)
            definition_parts.extend(item_parts)

            opts = publisher.get_definition_options(item)
            if opts:
                item_options_by_logical_id.append({"logicalId": item.logical_id, "options": opts})

        logger.info(f"Publishing {len(items_with_context)} item(s) in bulk")

        options: dict[str, object] = {"allowPairingByName": True}
        # Apply deployment plan options if provided
        if deployment_plan_options is not None:
            options.update(deployment_plan_options)

        # Apply item options by logical ID if provided
        if item_options_by_logical_id:
            options["itemOptionsByLogicalId"] = item_options_by_logical_id

        url = f"{self.base_api_url}/items/bulkImportDefinitions"
        if "deploymentPlan" in options:
            url += "?beta=true"
            logger.info(
                f"Deployment Plan '{self.deployment_plan}' will be executed as part of the bulk publish operation"
            )

        # https://learn.microsoft.com/en-us/rest/api/fabric/core/items/bulk-import-item-definitions
        response = self.endpoint.invoke(
            method="POST",
            url=url,
            body={
                "definitionParts": definition_parts,
                "options": options,
            },
            max_duration=1800,  # 30 minutes, as bulk operations can take longer time to complete
        )

        # Log results grouped by operation type
        details = response.get("body", {}).get("importItemDefinitionsDetails", [])
        created = []
        updated = []

        for d in details:
            item_type = d["itemType"]
            item_name = d["itemDisplayName"]
            item_id = d.get("itemId")

            # Assign GUIDs from the response
            if (item_id and item_type in self.repository_items) and (item_name in self.repository_items[item_type]):
                self.repository_items[item_type][item_name].guid = item_id

            # Store response if responses are being tracked
            if self.responses is not None:
                if item_type not in self.responses:
                    self.responses[item_type] = {}
                self.responses[item_type][item_name] = {
                    "header": response.get("header", {}),
                    "body": d,
                    "status_code": response.get("status_code"),
                }

            # Collect logging info
            op = d.get("operationType")
            label = f"{item_type}: {item_name}"
            if op == "Create":
                created.append(label)
            elif op == "Update":
                updated.append(label)

        # Log after the loop
        if created:
            logger.info(f"{constants.INDENT}Published items (create): {sorted(created)}")
        if updated:
            logger.info(f"{constants.INDENT}Published items (update): {sorted(updated)}")
        if skipped_items:
            logger.info(f"{constants.INDENT}Skipped items: {sorted(skipped_items)}")

    def _prepare_bulk_item_parts(self, item: "Item", publisher: object) -> list[dict]:
        """
        Prepare all file payload parts for a single item in bulk import format.

        Args:
            item: The Item object.
            publisher: The publisher context required for processing the item files.
        """
        exclude_path = constants.EXCLUDE_PATH_REGEX_MAPPING.get(publisher.item_type, r"^(?!.*)")
        func_process_file = getattr(publisher, "func_process_file", None)

        # Build the workspace-relative prefix for this item's files, e.g., "/Folder1/Folder2/MyReport.Report"
        item_dir_name = item.path.name
        folder_path = item.folder_path or ""
        path_prefix = f"{folder_path}/{item_dir_name}"

        parts = []
        # Enforce key_value_replace match_policy across the files that will be parameterized
        self._check_key_value_match_policy(
            item,
            [
                file
                for file in item.item_files
                if not re.match(exclude_path, file.relative_path)
                and file.type == "text"
                and not str(file.file_path).endswith(".platform")
            ],
        )
        for file in item.item_files:
            if re.match(exclude_path, file.relative_path):
                continue
            if file.type == "text" and not str(file.file_path).endswith(".platform"):
                file.contents = func_process_file(self, item, file) if func_process_file else file.contents
                file.contents = self._replace_parameters(file, item)

            payload = file.base64_payload
            payload["path"] = f"{path_prefix}/{file.relative_path}"
            parts.append(payload)

        return parts

    def _unpublish_item(self, item_name: str, item_type: str) -> None:
        """
        Unpublishes an item from the Fabric workspace.

        Args:
            item_name: Name of the item to unpublish.
            item_type: Type of the item (e.g., Notebook, Environment).
        """
        item_guid = self.deployed_items[item_type][item_name].guid

        logger.info(f"Unpublishing {item_type} '{item_name}'")

        # Delete the item from the workspace
        # https://learn.microsoft.com/en-us/rest/api/fabric/core/items/delete-item
        try:
            # Apply hard delete if the feature flag is enabled, otherwise defaults to soft deleting (moves the item to the recycle bin)
            hard_delete = FeatureFlag.ENABLE_HARD_DELETE.value in constants.FEATURE_FLAG
            delete_url = f"{self.base_api_url}/items/{item_guid}" + ("?hardDelete=true" if hard_delete else "")
            api_response = self.endpoint.invoke(method="DELETE", url=delete_url)
            logger.info(f"{constants.INDENT}Unpublished {item_type} '{item_name}'")

            # Store response if responses are being tracked
            if self.unpublish_responses is not None and api_response:
                self.unpublish_responses.setdefault(item_type, {})[item_name] = api_response

        except Exception as e:
            msg = f"Failed to unpublish {item_type} '{item_name}'. Raw exception: {e}"
            if not hard_delete:
                msg += (
                    f" Consider enabling the '{FeatureFlag.ENABLE_HARD_DELETE.value}' feature flag"
                    " to perform a permanent deletion, which bypasses the recycle bin"
                    " and may resolve this issue (requires workspace Admin role)."
                )
            logger.warning(msg)

    def _refresh_deployed_folders(self) -> None:
        """
        Converts the folder list payload into a structure of folder name and their ids

        output should be like this:
        {
            "/Pipeline": "323eaa75-d70b-498c-8544-6c4219bf336e",
            "/Notebook": "f802fd90-c70e-4d77-b079-538f617646d3",
            "/Notebook/Processing": "36ed1a63-be82-4a7a-9364-2e4ff3a66b31"
        }

        """
        self.deployed_folders = {}
        request_url = f"{self.base_api_url}/folders"
        folders = []

        while request_url:
            # https://learn.microsoft.com/en-us/rest/api/fabric/core/folders/list-folders
            response = self.endpoint.invoke(method="GET", url=request_url)

            # Handle cases where the response body is empty
            folder_response = response["body"].get("value", [])
            folders.extend(folder for folder in folder_response)

            request_url = response["header"].get("continuationUri", None)

        # Create a lookup table for folders by their ID
        folder_lookup = {folder["id"]: folder for folder in folders}

        # Build the folder hierarchy
        folder_hierarchy = {}

        def get_full_path(folder: dict) -> str:
            """Recursively build the full path for a folder"""
            parent_id = folder.get("parentFolderId")
            if parent_id:
                parent_folder = folder_lookup.get(parent_id)
                if parent_folder:
                    return f"{get_full_path(parent_folder)}/{folder['displayName']}"
            return f"/{folder['displayName']}"

        for folder in folders:
            full_path = get_full_path(folder)
            folder_hierarchy[full_path] = folder["id"]

        self.deployed_folders = folder_hierarchy

    def _refresh_repository_folders(self) -> None:
        """
        Converts the folder list payload into a structure of folder name and their ids,
        skipping empty folders or folders that only contain other empty folders.

        output should be like this:
        {
            "/Pipeline": "",
            "/Notebook": "",
            "/Notebook/Processing": ""
        }
        """
        self.repository_folders = {}

        root_path = Path(self.repository_directory)
        folder_hierarchy = {}

        # Collect all folders that directly contain a .platform file (single traversal)
        platform_folders = set(p.parent for p in root_path.rglob(".platform"))

        # A folder is included if it is a strict ancestor (under the repository root) of at least
        # one platform folder, excluding platform folders themselves and ".children" containers.
        # Walking up each platform folder's ancestors is O(tree) overall, avoiding the previous
        # O(tree^2) behavior of re-globbing every folder's subtree.
        for platform_folder in platform_folders:
            for ancestor in platform_folder.parents:
                # Reached the repository root itself; exclude it and stop walking up.
                if ancestor == root_path:
                    break

                try:
                    relative = ancestor.relative_to(root_path)
                except ValueError:
                    # Ancestor is above the repository root; stop walking up.
                    break

                # Skip item folders (directly contain .platform) and ".children" containers.
                if ancestor in platform_folders or ancestor.name == ".children":
                    continue

                folder_hierarchy[f"/{relative.as_posix()}"] = ""

        self.repository_folders = folder_hierarchy

    def _apply_publish_filters(self, item: "Item", item_name: str, item_type: str) -> bool:
        """
        Check if an item should be skipped based on all item-level publish filters.

        Applies filters in order:
        1. Item name exclusion (publish_item_name_exclude_regex)
        2. Folder path exclusion / inclusion (via _apply_folder_path_filters)

        Note: items_to_include filtering is applied upstream via get_items_to_publish().

        Returns True if the item should be skipped (sets item.skip_publish = True as a side effect).
        """
        # 1. Skip publishing if the item name matches the exclusion regex
        log = logger.debug if self.bulk_publish_enabled else logger.info

        if self.publish_item_name_exclude_regex:
            regex_pattern = check_regex(self.publish_item_name_exclude_regex)
            if regex_pattern.match(item_name):
                item.skip_publish = True
                log(f"Skipping publishing of {item_type} '{item_name}' due to exclusion regex.")
                return True

        # 2. Skip publishing if the item's folder path is excluded or not in the include list
        return self._apply_folder_path_filters(item, item_name, item_type)

    def _apply_folder_path_filters(self, item: "Item", item_name: str, item_type: str) -> bool:
        """
        Check if an item should be skipped based on folder path filters.

        Only one folder filter can be active per deployment — using both raises an error
        (validated upstream in publish_all_items / deploy_with_config).

        Supported filters:

        1. Folder path exclusion (publish_folder_path_exclude_regex):
           Walks up the folder hierarchy checking each level against the exclusion regex.
           Cases handled:
             - Direct match — item's folder matches the regex (e.g., item in /A/B, regex matches /A/B)
             - Ancestor match — item's ancestor folder matches (e.g., item in /A/B/C, regex matches /A)
             - No match at any level — no exclusion applied
           Root-level items (empty folder_path) are not impacted by folder path exclusion.
           This ensures excluding a parent folder cascades to all descendants.

        2. Folder path inclusion (publish_folder_path_to_include):
           Only exact folder match is checked — does NOT walk ancestors.
           (e.g., including /A does NOT include items in /A/B, or including /A/B does NOT include
           items in /A, but the folder /A will still exist in standard mode).
           Root-level items (empty folder_path) are not impacted by folder path inclusion.

        Returns True if the item should be skipped (sets item.skip_publish = True as a side effect).
        """
        log = logger.debug if self.bulk_publish_enabled else logger.info
        folder_path = item.folder_path or ""

        # Apply folder path exclusion — walk up ancestors
        if self.publish_folder_path_exclude_regex and folder_path:
            regex_pattern = check_regex(self.publish_folder_path_exclude_regex)
            path_to_check = folder_path
            while path_to_check:
                if regex_pattern.search(path_to_check):
                    item.skip_publish = True
                    log(f"Skipping publishing of {item_type} '{item_name}' due to folder path exclusion regex.")
                    return True
                if "/" in path_to_check and path_to_check != "":
                    path_to_check = path_to_check.rsplit("/", 1)[0]
                else:
                    break

        # Apply folder path inclusion — exact match only
        if (
            self.publish_folder_path_to_include
            and folder_path
            and (folder_path not in self.publish_folder_path_to_include)
        ):
            item.skip_publish = True
            log(
                f"Skipping publishing of {item_type} '{item_name}' under {folder_path} as it is not in the include list."
            )
            return True

        return False

    def _publish_folders(self) -> None:
        """Publishes all folders from the repository."""
        # Sort folders by the number of '/' in their paths (ascending order)
        sorted_folders = sorted(self.repository_folders.keys(), key=lambda path: path.count("/"))
        log_header(logger, "Publishing Workspace Folders")
        logger.info("Publishing Workspace Folders")
        for folder_path in sorted_folders:
            # Skip folders matching the exclusion regex
            if self.publish_folder_path_exclude_regex:
                regex_pattern = check_regex(self.publish_folder_path_exclude_regex)
                if regex_pattern.search(folder_path):
                    logger.info(f"Skipping publishing of folder '{folder_path}' due to folder path exclusion regex.")
                    continue
                # If any ancestor folder was excluded by the regex, skip this
                # descendant folder too to preserve a consistent hierarchy
                ancestor_path = folder_path
                ancestor_excluded = False
                while "/" in ancestor_path and ancestor_path != "":
                    ancestor_path = ancestor_path.rsplit("/", 1)[0]
                    if ancestor_path and regex_pattern.search(ancestor_path):
                        ancestor_excluded = True
                        break
                if ancestor_excluded:
                    logger.info(
                        f"Skipping publishing of folder '{folder_path}' as its ancestor folder was excluded by regex."
                    )
                    continue
            # Skip folders not in the include list
            # Ancestor folders must be published to preserve the correct hierarchy.
            # Even though they may not be explicitly included, (e.g., if /A/B is included, /A must also be published).
            if self.publish_folder_path_to_include:
                is_included = folder_path in self.publish_folder_path_to_include
                is_ancestor_of_included = any(
                    included.startswith(folder_path + "/") for included in self.publish_folder_path_to_include
                )
                if not is_included and not is_ancestor_of_included:
                    logger.info(f"Skipping publishing of folder '{folder_path}' as it is not in the include list.")
                    continue
            if folder_path in self.deployed_folders:
                # Folder already deployed, update local hierarchy
                self.repository_folders[folder_path] = self.deployed_folders[folder_path]
                logger.debug(f"Folder exists: {folder_path}")
                continue

            # Publish the folder
            folder_name = folder_path.split("/")[-1]
            folder_parent_path = "/".join(folder_path.split("/")[:-1])
            folder_parent_id = self.repository_folders.get(folder_parent_path, None)

            if re.search(constants.INVALID_FOLDER_CHAR_REGEX, folder_name):
                msg = f"Folder name '{folder_name}' contains invalid characters."
                raise InputError(msg, logger)

            request_body = {"displayName": folder_name}
            if folder_parent_id:
                request_body["parentFolderId"] = folder_parent_id

            request_url = f"{self.base_api_url}/folders"
            response = self.endpoint.invoke(method="POST", url=request_url, body=request_body)

            # Update local hierarchy with the new folder ID
            self.repository_folders[folder_path] = response["body"]["id"]
            logger.debug(f"Published folder: {folder_path}")

        logger.info(f"{constants.INDENT}Published")

    def _unpublish_folders(self, folder_ids_to_check: Optional[set[str]] = None) -> None:
        """Remove empty folders, optionally restricted to selected item ancestry."""
        # Sort folders by the number of '/' in their paths (descending order)
        sorted_folder_ids = [
            self.deployed_folders[key]
            for key in sorted(self.deployed_folders.keys(), key=lambda path: path.count("/"), reverse=True)
        ]

        ## Any folder that neither contains items nor is an ancestor of a folder
        ## containing items is considered orphaned

        # Create a set of folders that contain items
        unorphaned_folders = {
            item.folder_id for items in self.deployed_items.values() for item in items.values() if item.folder_id
        }
        # Skip deletion if all deployed folders are unorphaned
        if unorphaned_folders == set(sorted_folder_ids):
            return

        # Create a reversed mapping for folder_id to folder_path lookups
        folder_id_to_path_mapping = {folder_id: folder_path for folder_path, folder_id in self.deployed_folders.items()}

        eligible_folder_ids = None
        if folder_ids_to_check is not None:
            eligible_folder_ids = set()
            for selected_folder_id in folder_ids_to_check:
                folder_path = folder_id_to_path_mapping.get(selected_folder_id)
                while folder_path and folder_path != "/":
                    current_id = self.deployed_folders.get(folder_path)
                    if current_id:
                        eligible_folder_ids.add(current_id)
                    folder_path = folder_path.rsplit("/", 1)[0] or "/"

            # Unselected folders, even when empty, must protect their ancestors.
            # Otherwise deleting an affected parent could remove unrelated descendants.
            for folder_path, folder_id in self.deployed_folders.items():
                if folder_id in eligible_folder_ids:
                    continue
                parent_path = folder_path.rsplit("/", 1)[0] or "/"
                while parent_path != "/":
                    parent_id = self.deployed_folders.get(parent_path)
                    if parent_id:
                        unorphaned_folders.add(parent_id)
                    parent_path = parent_path.rsplit("/", 1)[0] or "/"

        # Create a copy of the unorphaned_folders set to safely iterate while modifying the original set
        folder_lookup = unorphaned_folders.copy()

        # For each folder containing items, identify and protect all its ancestor folders from deletion
        for folder_id in folder_lookup:
            if folder_id in folder_id_to_path_mapping:
                # Get the folder path
                folder_path = folder_id_to_path_mapping[folder_id]

                # Move up the folder hierarchy and add all ancestor folders
                current_folder_path = folder_path
                while current_folder_path != "/":
                    # Get the parent folder path
                    current_folder_path = current_folder_path.rsplit("/", 1)[0] or "/"

                    # Get the folder_id for this path and add to the unorphaned_folder set
                    parent_folder_id = self.deployed_folders.get(current_folder_path)
                    if parent_folder_id:
                        unorphaned_folders.add(parent_folder_id)

        # Check if deletion can be skipped after update to unorphaned_folder set
        if unorphaned_folders == set(sorted_folder_ids):
            return

        logger.info("Unpublishing Workspace Folders")

        # Pop all folders

        for folder_id in sorted_folder_ids:
            if folder_id not in unorphaned_folders and (
                eligible_folder_ids is None or folder_id in eligible_folder_ids
            ):
                # Empty folder is eligible for cleanup

                # Delete the folder from the workspace
                # https://learn.microsoft.com/en-us/rest/api/fabric/core/folders/delete-folder
                try:
                    self.endpoint.invoke(method="DELETE", url=f"{self.base_api_url}/folders/{folder_id}")
                    logger.debug(f"Unpublished folder: {folder_id}")
                except Exception as e:
                    logger.warning(f"Failed to unpublish folder {folder_id}.  Raw exception: {e}")

        logger.info(f"{constants.INDENT}Unpublished")
