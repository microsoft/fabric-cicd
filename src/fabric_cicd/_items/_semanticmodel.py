# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Functions to process and deploy Semantic Model item."""

import copy
import logging
from typing import Optional

from fabric_cicd import FabricWorkspace, constants
from fabric_cicd._common._exceptions import FailedPublishedItemStatusError
from fabric_cicd._common._fabric_endpoint import iter_response_pages
from fabric_cicd._common._item import Item
from fabric_cicd._common._logging import log_header
from fabric_cicd._items._base_publisher import ItemPublisher
from fabric_cicd._parameter._utils import process_environment_key
from fabric_cicd.constants import EXCLUDE_PATH_REGEX_MAPPING, FeatureFlag, ItemType

logger = logging.getLogger(__name__)


def build_binding_mapping_legacy(
    fabric_workspace_obj: FabricWorkspace, semantic_model_binding: list
) -> dict[str, list[str]]:
    """
    Build the connection mapping from legacy list-based semantic_model_binding parameter.

    Args:
        fabric_workspace_obj: The FabricWorkspace object
        semantic_model_binding: The semantic_model_binding parameter as a list

    Returns:
        Dictionary mapping semantic model names to a list of connection IDs
    """
    logger.warning(
        "The legacy 'semantic_model_binding' list format is deprecated and will be removed in a future release. "
        "Please migrate to the new dictionary format with 'default' and 'models' keys. "
        "See: https://microsoft.github.io/fabric-cicd/how_to/parameterization/"
    )
    item_type = "SemanticModel"
    binding_mapping = {}
    repository_models = set(fabric_workspace_obj.repository_items.get(item_type, {}).keys())

    for entry in semantic_model_binding:
        connection_id = entry.get("connection_id")
        model_names = entry.get("semantic_model_name", [])

        if not connection_id:
            logger.debug("No connection_id found in semantic_model_binding entry, skipping")
            continue

        # Legacy format only supports string connection_id
        if isinstance(connection_id, dict):
            logger.warning(
                "Environment-specific connection_id dictionaries are not supported in the legacy format. "
                "Please migrate to the new dictionary format to use environment-specific values."
            )
            continue

        if isinstance(model_names, str):
            model_names = [model_names]

        for name in model_names:
            if name not in repository_models:
                logger.warning(f"Semantic model '{name}' specified in parameter.yml not found in repository")
                continue
            binding_mapping[name] = [connection_id]

    return binding_mapping


def _normalize_connection_ids(value: object) -> list[str]:
    """
    Normalize a connection_id value to a list of strings.

    Accepts a single string (returns a one-element list) or a list (non-string
    elements are logged and skipped).  Any other outer type is returned as an
    empty list with a warning so callers can skip the entry gracefully.
    """
    if isinstance(value, str):
        return [value]
    if isinstance(value, list):
        result = []
        for item in value:
            if isinstance(item, str):
                result.append(item)
            else:
                logger.warning(
                    f"Skipping non-string connection_id list element: {item!r} (type '{type(item).__name__}')"
                )
        return result
    logger.warning(f"Unexpected connection_id type '{type(value).__name__}'; expected str or list. Skipping.")
    return []


def build_binding_mapping(
    fabric_workspace_obj: FabricWorkspace, semantic_model_binding: dict, environment: str
) -> dict:
    """
    Build the connection mapping from semantic_model_binding parameter. The new format requires
    environment-specific connection_id values (use '_ALL_' for all environments).

    Supports:
    - default.connection_id: Applied to all models in the repository that are not explicitly listed
    - models: List of explicit model-to-connection mappings

    ``connection_id`` values may be a single string **or a list of strings**.  When a list
    is supplied every connection ID in the list will be bound to the model.

    Args:
        fabric_workspace_obj: The FabricWorkspace object
        semantic_model_binding: The semantic_model_binding parameter dictionary
        environment: The target environment name (_ALL_ key can be used)

    Returns:
        Dictionary mapping semantic model names to a list of connection IDs
    """
    item_type = "SemanticModel"
    binding_mapping: dict[str, list] = {}
    repository_models = set(fabric_workspace_obj.repository_items.get(item_type, {}).keys())

    # Get default connection_id(s) for this environment
    default_connection_ids = []
    default_config = semantic_model_binding.get("default", {})
    if default_config:
        connection_id_config = default_config.get("connection_id", {})
        connection_id_config = process_environment_key(environment, connection_id_config)
        raw_default = connection_id_config.get(environment)
        if raw_default:
            default_connection_ids = _normalize_connection_ids(raw_default)
        else:
            logger.debug(f"Environment '{environment}' not found in default.connection_id")

    # Process explicit model bindings
    explicit_models = set()
    models_config = semantic_model_binding.get("models", [])

    for model in models_config:
        model_names = model.get("semantic_model_name", [])
        connection_id_config = model.get("connection_id", {})

        if isinstance(model_names, str):
            model_names = [model_names]

        connection_id_config = process_environment_key(environment, connection_id_config)
        raw_connection_id = connection_id_config.get(environment)
        if not raw_connection_id:
            logger.debug(f"Environment '{environment}' not found in connection_id for semantic model(s): {model_names}")
            continue

        connection_ids = _normalize_connection_ids(raw_connection_id)
        if not connection_ids:
            continue

        # Track models with explicit bindings to exclude from default connection assignment
        explicit_models.update(model_names)

        for name in model_names:
            if name not in repository_models:
                logger.warning(f"Semantic model '{name}' specified in parameter.yml not found in repository")
                continue
            binding_mapping[name] = connection_ids

    # Apply default connection(s) to non-explicit models
    if default_connection_ids:
        default_models = repository_models - explicit_models
        for model_name in default_models:
            binding_mapping[model_name] = default_connection_ids
            logger.debug(f"Applying default connection(s) to semantic model '{model_name}'")

    return binding_mapping


def get_connections(fabric_workspace_obj: FabricWorkspace) -> dict:
    """
    Get all connections from the workspace.

    Args:
        fabric_workspace_obj: The FabricWorkspace object

    Returns:
        Dictionary with connection ID as key and connection details as value

    Raises:
        Exception: If the list connections call fails.
    """
    # https://learn.microsoft.com/en-us/rest/api/fabric/core/connections/list-connections
    connections_url = f"{constants.FABRIC_API_ROOT_URL}/v1/connections"

    connections_dict = {}
    for response in iter_response_pages(fabric_workspace_obj.endpoint, connections_url):
        for connection in response["body"].get("value", []):
            connection_id = connection.get("id")
            if connection_id:
                connections_dict[connection_id] = {
                    "id": connection_id,
                    "connectivityType": connection.get("connectivityType"),
                    "connectionDetails": connection.get("connectionDetails", {}),
                }

    return connections_dict


def bind_semanticmodel_to_connection(
    fabric_workspace_obj: FabricWorkspace, connections: dict, connection_details: dict
) -> list[str]:
    """
    Binds semantic models to their specified connections.

    ``connection_details`` maps each semantic model name to either a single connection ID
    string or a list of connection ID strings.  When a list is provided every connection
    ID is bound to the model via a separate ``bindConnection`` API call.

    Args:
        fabric_workspace_obj: The FabricWorkspace object containing the items to be published.
        connections: Dictionary of connection objects with connection ID as key.
        connection_details: Dictionary mapping semantic model names to one or more connection IDs
            from parameter.yml.  Values may be a single string or a list of strings.

    Returns:
        A message per binding that did not happen for a deployed model. Excluded models are
        skipped. On a model without existing connections, valid connection IDs are skipped, and a
        connection ID that is not found still counts as a failure.
    """
    item_type = ItemType.SEMANTIC_MODEL.value
    failures = []

    for model_name, raw_connection_ids in connection_details.items():
        # Always normalize through the helper so non-string list elements are safely filtered
        connection_ids = _normalize_connection_ids(raw_connection_ids)

        # Validate every connection ID exists before touching the API
        valid_connection_ids = []
        missing_connection_ids = []
        for cid in connection_ids:
            if cid not in connections:
                logger.warning(f"Connection ID '{cid}' not found for semantic model '{model_name}'")
                missing_connection_ids.append(cid)
            else:
                valid_connection_ids.append(cid)

        # Get the semantic model object (validated during binding mapping creation)
        item_obj = fabric_workspace_obj.repository_items[item_type][model_name]

        # Skip models excluded by items_to_include (skip_publish=True) or with no deployed
        # GUID — binding would produce an empty-ID URL (HTTP 400) and fail with a server error.
        if item_obj.skip_publish or not item_obj.guid:
            logger.debug(
                f"Skipping connection binding for semantic model '{model_name}' "
                f"(skip_publish={item_obj.skip_publish}, guid='{item_obj.guid}')"
            )
            continue

        # Recorded after the skip check, so a stale ID on a model this run does not deploy won't count as failure
        failures.extend(
            f"Semantic model '{model_name}': connection '{cid}' not found" for cid in missing_connection_ids
        )

        if not valid_connection_ids:
            continue

        model_id = item_obj.guid

        # Get the connection details for this semantic model from Fabric API (once per model)
        # https://learn.microsoft.com/en-us/rest/api/fabric/core/items/list-item-connections
        item_connections_url = f"{constants.FABRIC_API_ROOT_URL}/v1/workspaces/{fabric_workspace_obj.workspace_id}/items/{model_id}/connections"
        try:
            connections_response = fabric_workspace_obj.endpoint.invoke(method="GET", url=item_connections_url)
            connections_data = connections_response.get("body", {}).get("value", [])
        except Exception as e:
            logger.error(f"Failed to retrieve connections for semantic model '{model_name}': {e!s}")
            failures.extend(
                f"Semantic model '{model_name}': connection '{cid}' was not bound because its existing "
                f"connections could not be retrieved ({e!s})"
                for cid in valid_connection_ids
            )
            continue

        if not connections_data:
            logger.info(f"No existing connections found for semantic model '{model_name}', skipping binding")
            continue

        # Bind each connection ID to the model; an error on one ID does not abort the remaining IDs
        for connection_id in valid_connection_ids:
            try:
                logger.info(f"Binding semantic model '{model_name}' (ID: {model_id}) to connection '{connection_id}'")

                # Deep-copy the template so nested objects are not shared across iterations
                connection_binding = copy.deepcopy(connections_data[0])

                # Update the connection binding with the target connection ID from parameter.yml
                connection_binding["id"] = connection_id
                connection_binding["connectivityType"] = connections[connection_id]["connectivityType"]
                connection_binding["connectionDetails"] = connections[connection_id]["connectionDetails"]

                # Build the request body
                request_body = build_request_body({"connectionBinding": connection_binding})

                # Make the bind connection API call
                # https://learn.microsoft.com/en-us/rest/api/fabric/semanticmodel/items/bind-semantic-model-connection
                binding_url = f"{constants.FABRIC_API_ROOT_URL}/v1/workspaces/{fabric_workspace_obj.workspace_id}/semanticModels/{model_id}/bindConnection"
                bind_response = fabric_workspace_obj.endpoint.invoke(
                    method="POST",
                    url=binding_url,
                    body=request_body,
                )

                status_code = bind_response.get("status_code")

                if status_code == 200:
                    logger.info(f"Successfully bound semantic model '{model_name}' to connection '{connection_id}'")
                else:
                    logger.warning(
                        f"Failed to bind semantic model '{model_name}' to connection '{connection_id}'. "
                        f"Status code: {status_code}"
                    )
                    failures.append(
                        f"Semantic model '{model_name}': binding to connection '{connection_id}' "
                        f"returned status code {status_code}"
                    )

            except Exception as e:
                logger.error(f"Failed to bind '{model_name}' to connection '{connection_id}': {e!s}")
                failures.append(
                    f"Semantic model '{model_name}': binding to connection '{connection_id}' failed ({e!s})"
                )
                continue

    return failures


def build_request_body(body: dict) -> dict:
    """
    Build request body with specific order of fields for connection binding.

    Args:
        body: Dictionary containing connectionBinding data

    Returns:
        Ordered dictionary with id, connectivityType, and connectionDetails
    """
    connection_binding = body.get("connectionBinding", {})
    connection_details = connection_binding.get("connectionDetails", {})

    connection_type = connection_details.get("type") if "type" in connection_details else None
    connection_path = connection_details.get("path") if "path" in connection_details else None

    # Fabric omits OneLake's trailing slash, but bindConnection requires an exact path match.
    # Restore it to avoid BindConnectionDetailNotFound errors
    if connection_type == "AzureDataLakeStorage" and connection_path and not connection_path.endswith("/"):
        connection_path = f"{connection_path}/"

    return {
        "connectionBinding": {
            "id": connection_binding.get("id"),
            "connectivityType": connection_binding.get("connectivityType"),
            "connectionDetails": {
                "type": connection_type,
                "path": connection_path,
            },
        }
    }


class SemanticModelPublisher(ItemPublisher):
    """Publisher for Semantic Model items."""

    item_type = ItemType.SEMANTIC_MODEL.value

    def publish_one(self, item_name: str, _item: Item) -> None:
        """Publish a single Semantic Model item."""
        self.fabric_workspace_obj._publish_item(
            item_name=item_name,
            item_type=self.item_type,
            exclude_path=EXCLUDE_PATH_REGEX_MAPPING.get(self.item_type),
            # Optionally allow purging a Semantic Model's existing data when applying an updated definition
            options=self.get_definition_options(_item),
        )

    def get_definition_options(self, _item: Item) -> Optional[dict]:
        """Return Semantic Model definition options, gated by the ENABLE_PURGE_DATA feature flag."""
        if FeatureFlag.ENABLE_PURGE_DATA.value in constants.FEATURE_FLAG:
            return {"allowPurgeData": True}
        return None

    def post_publish_all(self) -> None:
        """Bind semantic models to connections after all models are published."""
        semantic_model_binding = self.fabric_workspace_obj.environment_parameter.get("semantic_model_binding", {})
        if not semantic_model_binding:
            return

        log_header(logger, "Binding Semantic Model Connections")

        # Build connection mapping from semantic_model_binding parameter (support legacy or new formats)
        environment = self.fabric_workspace_obj.environment

        if isinstance(semantic_model_binding, list):
            binding_mapping = build_binding_mapping_legacy(self.fabric_workspace_obj, semantic_model_binding)
        elif isinstance(semantic_model_binding, dict):
            binding_mapping = build_binding_mapping(self.fabric_workspace_obj, semantic_model_binding, environment)
        else:
            logger.warning(
                f"Invalid 'semantic_model_binding' type: {type(semantic_model_binding).__name__}. "
                "Expected list or dict. Skipping semantic model binding."
            )
            return

        if binding_mapping:
            list_error = None
            try:
                connections = get_connections(self.fabric_workspace_obj)
            except Exception as e:
                logger.error(f"Failed to retrieve connections: {e}")
                connections, list_error = {}, str(e)

            failures = bind_semanticmodel_to_connection(
                fabric_workspace_obj=self.fabric_workspace_obj,
                connections=connections,
                connection_details=binding_mapping,
            )

            if FeatureFlag.ENABLE_STRICT_SEMANTIC_MODEL_BINDING.value in constants.FEATURE_FLAG and failures:
                details = "\n".join(f"  - {failure}" for failure in failures)
                # Without the connection list every ID reads as "not found", so name the real cause once
                cause = (
                    f". Could not list connections ({list_error}), so each connection ID below reads as not found"
                    if list_error is not None
                    else ""
                )
                msg = (
                    f"Semantic model connection binding failed for {len(failures)} binding(s) "
                    f"while the '{FeatureFlag.ENABLE_STRICT_SEMANTIC_MODEL_BINDING.value}' feature flag is set"
                    f"{cause}:\n{details}"
                )
                raise FailedPublishedItemStatusError(msg, logger)
