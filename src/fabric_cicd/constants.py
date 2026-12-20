# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Constants for the fabric-cicd package."""

import os
from enum import Enum

from fabric_cicd._common._validate_env_vars import VALID_GUID_REGEX as VALID_GUID_REGEX
from fabric_cicd._common._validate_env_vars import validate_env_var_api_url

# General
VERSION = "1.6.0"
DEFAULT_GUID = "00000000-0000-0000-0000-000000000000"
FEATURE_FLAG = set()
VALID_ENABLE_FLAGS = ["1", "true", "yes"]


class EnvVar(str, Enum):
    """Enumeration of environment variables used by fabric-cicd."""

    HTTP_TRACE_ENABLED = "FABRIC_CICD_HTTP_TRACE_ENABLED"
    """Set to '1', 'true', or 'yes' to enable HTTP request/response tracing."""
    HTTP_TRACE_FILE = "FABRIC_CICD_HTTP_TRACE_FILE"
    """Path to save HTTP trace output. Only used if HTTP tracing is enabled."""
    DEFAULT_API_ROOT_URL = "DEFAULT_API_ROOT_URL"
    """Override the default Power BI API root URL. Defaults to 'https://api.powerbi.com'."""
    FABRIC_API_ROOT_URL = "FABRIC_API_ROOT_URL"
    """Override the Fabric API root URL. Defaults to 'https://api.fabric.microsoft.com'."""
    RETRY_DELAY_OVERRIDE_SECONDS = "FABRIC_CICD_RETRY_DELAY_OVERRIDE_SECONDS"
    """Override retry delay in seconds (e.g., '0' for instant retries - useful in tests)."""
    RETRY_AFTER_SECONDS = "FABRIC_CICD_RETRY_AFTER_SECONDS"
    """Override retry-after delay for item name conflicts (HTTP 400). Defaults to 300 seconds."""
    RETRY_BASE_DELAY_SECONDS = "FABRIC_CICD_RETRY_BASE_DELAY_SECONDS"
    """Override base delay for item name conflict retries. Defaults to 30 seconds."""
    RETRY_MAX_DURATION_SECONDS = "FABRIC_CICD_RETRY_MAX_DURATION_SECONDS"
    """Override max duration for item name conflict retries. Defaults to 300 seconds."""
    PARALLEL_MAX_WORKERS = "FABRIC_CICD_PARALLEL_MAX_WORKERS"
    """Override max parallel workers for concurrent item publishing. Defaults to 8."""
    FILE_LOGGING_ENABLED = "FABRIC_CICD_FILE_LOGGING_ENABLED"
    """Set to '1', 'true', or 'yes' to enable file logging for fabric-cicd. Defaults to disabled."""
    RETRY_API_MAX_DURATION_SECONDS = "FABRIC_CICD_RETRY_API_MAX_DURATION_SECONDS"
    """Override the maximum duration in seconds for API request execution, including long-running operation polling and connection retries. Defaults to 300 seconds."""


class ItemType(str, Enum):
    """Enumeration of supported Microsoft Fabric item types."""

    APACHE_AIRFLOW_JOB = "ApacheAirflowJob"
    APP_BACKEND = "AppBackend"
    COPY_JOB = "CopyJob"
    COSMOS_DB_DATABASE = "CosmosDBDatabase"
    DATA_AGENT = "DataAgent"
    DATA_BUILD_TOOL_JOB = "DataBuildToolJob"
    DATA_PIPELINE = "DataPipeline"
    DATAFLOW = "Dataflow"
    DEPLOYMENT_PLAN = "DeploymentPlan"
    ENVIRONMENT = "Environment"
    EVENTHOUSE = "Eventhouse"
    EVENTSTREAM = "Eventstream"
    GRAPH_MODEL = "GraphModel"
    GRAPH_QUERY_SET = "GraphQuerySet"
    GRAPHQL_API = "GraphQLApi"
    KQL_DASHBOARD = "KQLDashboard"
    KQL_DATABASE = "KQLDatabase"
    KQL_QUERYSET = "KQLQueryset"
    LAKEHOUSE = "Lakehouse"
    MAP = "Map"
    MIRRORED_AZURE_DATABRICKS_CATALOG = "MirroredAzureDatabricksCatalog"
    MIRRORED_DATABASE = "MirroredDatabase"
    ML_EXPERIMENT = "MLExperiment"
    MOUNTED_DATA_FACTORY = "MountedDataFactory"
    NOTEBOOK = "Notebook"
    ONTOLOGY = "Ontology"
    ORG_APP = "OrgApp"
    ORG_APP_AUDIENCE = "OrgAppAudience"
    PAGINATED_REPORT = "PaginatedReport"
    REFLEX = "Reflex"
    REPORT = "Report"
    SEMANTIC_MODEL = "SemanticModel"
    SPARK_JOB_DEFINITION = "SparkJobDefinition"
    SQL_DATABASE = "SQLDatabase"
    USER_DATA_FUNCTION = "UserDataFunction"
    VARIABLE_LIBRARY = "VariableLibrary"
    WAREHOUSE = "Warehouse"


# Serial execution order for publishing items determines dependency order.
# Unpublish order is the reverse of this.
SERIAL_ITEM_PUBLISH_ORDER: dict[int, ItemType] = {
    1: ItemType.VARIABLE_LIBRARY,
    2: ItemType.WAREHOUSE,
    3: ItemType.MIRRORED_DATABASE,
    4: ItemType.MIRRORED_AZURE_DATABRICKS_CATALOG,
    5: ItemType.LAKEHOUSE,
    6: ItemType.SQL_DATABASE,
    7: ItemType.COSMOS_DB_DATABASE,
    8: ItemType.ENVIRONMENT,
    9: ItemType.USER_DATA_FUNCTION,
    10: ItemType.EVENTHOUSE,
    11: ItemType.KQL_DATABASE,
    12: ItemType.SPARK_JOB_DEFINITION,
    13: ItemType.NOTEBOOK,
    14: ItemType.SEMANTIC_MODEL,
    15: ItemType.REPORT,
    16: ItemType.PAGINATED_REPORT,
    17: ItemType.COPY_JOB,
    18: ItemType.DATA_BUILD_TOOL_JOB,
    19: ItemType.KQL_QUERYSET,
    20: ItemType.DATAFLOW,
    21: ItemType.DATA_PIPELINE,
    22: ItemType.REFLEX,
    23: ItemType.EVENTSTREAM,
    24: ItemType.KQL_DASHBOARD,
    25: ItemType.GRAPHQL_API,
    26: ItemType.APACHE_AIRFLOW_JOB,
    27: ItemType.MOUNTED_DATA_FACTORY,
    28: ItemType.ONTOLOGY,
    29: ItemType.DATA_AGENT,
    30: ItemType.ML_EXPERIMENT,
    31: ItemType.MAP,
    32: ItemType.GRAPH_MODEL,
    33: ItemType.GRAPH_QUERY_SET,
    34: ItemType.APP_BACKEND,
    35: ItemType.ORG_APP,
    36: ItemType.ORG_APP_AUDIENCE,
    37: ItemType.DEPLOYMENT_PLAN,
}


class FeatureFlag(str, Enum):
    """Enumeration of supported feature flags for fabric-cicd."""

    ENABLE_LAKEHOUSE_UNPUBLISH = "enable_lakehouse_unpublish"
    """Set to enable the deletion of Lakehouses."""
    ENABLE_LAKEHOUSE_DEFINITION_PUBLISH = "enable_lakehouse_definition_publish"
    """Set to enable full Lakehouse definition deployment in standard publishing; bulk publishing always deploys definitions."""
    ENABLE_WAREHOUSE_UNPUBLISH = "enable_warehouse_unpublish"
    """Set to enable the deletion of Warehouses."""
    ENABLE_WAREHOUSE_DEFINITION_PUBLISH = "enable_warehouse_definition_publish"
    """Set to enable deployment of native Warehouse SQL project definitions."""
    ENABLE_SQLDATABASE_UNPUBLISH = "enable_sqldatabase_unpublish"
    """Set to enable the deletion of SQL Databases."""
    ENABLE_SQLDATABASE_DEFINITION_PUBLISH = "enable_sqldatabase_definition_publish"
    """Set to enable deployment of native SQL Database SQL project definitions."""
    ENABLE_EVENTHOUSE_UNPUBLISH = "enable_eventhouse_unpublish"
    """Set to enable the deletion of Eventhouses."""
    ENABLE_KQLDATABASE_UNPUBLISH = "enable_kqldatabase_unpublish"
    """Set to enable the deletion of KQL Databases (attached to Eventhouses)."""
    ENABLE_COSMOSDBDATABASE_UNPUBLISH = "enable_cosmosdbdatabase_unpublish"
    """Set to enable the deletion of Cosmos DB Databases."""
    ENABLE_GRAPHMODEL_UNPUBLISH = "enable_graphmodel_unpublish"
    """Set to enable the deletion of Graph Models."""
    ENABLE_APPBACKEND_UNPUBLISH = "enable_appbackend_unpublish"
    """Set to enable the deletion of App Backends."""
    ENABLE_SHORTCUT_PUBLISH = "enable_shortcut_publish"
    """Set to enable deploying shortcuts with the lakehouse."""
    DISABLE_WORKSPACE_FOLDER_PUBLISH = "disable_workspace_folder_publish"
    """Set to disable deploying workspace sub folders."""
    CONTINUE_ON_SHORTCUT_FAILURE = "continue_on_shortcut_failure"
    """Set to allow deployment to continue even when shortcuts fail to publish."""
    ENABLE_ENVIRONMENT_VARIABLE_REPLACEMENT = "enable_environment_variable_replacement"
    """Set to enable the use of pipeline variables."""
    ENABLE_EXPERIMENTAL_FEATURES = "enable_experimental_features"
    """Set to enable experimental features, such as selective deployments."""
    ENABLE_ITEMS_TO_INCLUDE = "enable_items_to_include"
    """Set to enable selective publishing/unpublishing of items."""
    ENABLE_EXCLUDE_FOLDER = "enable_exclude_folder"
    """Set to enable folder-based exclusion during publish operations."""
    ENABLE_INCLUDE_FOLDER = "enable_include_folder"
    """Set to enable folder-based inclusion during publish operations."""
    ENABLE_SHORTCUT_EXCLUDE = "enable_shortcut_exclude"
    """Set to enable selective publishing of shortcuts in a Lakehouse."""
    ENABLE_RESPONSE_COLLECTION = "enable_response_collection"
    """Set to enable collection of API responses during publish operations."""
    ENABLE_HARD_DELETE = "enable_hard_delete"
    """Set to enable hard deletion of items, bypassing the workspace recycle bin."""
    ENABLE_BULK_PUBLISH = "enable_bulk_publish"
    """Set to enable publishing of items using the bulk import API."""
    ENABLE_EVENTSTREAM_SOURCE_PAUSE = "enable_eventstream_source_pause"
    """Set to pause running Eventstream sources around definition updates."""
    ENABLE_PURGE_DATA = "enable_purge_data"
    """Set to allow purging a Semantic Model's existing data when applying a definition update."""
    ENABLE_STRICT_SEMANTIC_MODEL_BINDING = "enable_strict_semantic_model_binding"
    """Set to fail the deployment when a Semantic Model cannot be bound to its connection."""
    ENABLE_STRICT_ENVIRONMENT_MAPPING = "enable_strict_environment_mapping"
    """Set to fail config validation when an optional field's environment mapping leaves out the target environment."""


class OperationType(str, Enum):
    """Enumeration of operation types for publish/unpublish workflows."""

    PUBLISH = "deployment"
    """Publishing items to the workspace."""
    UNPUBLISH = "unpublish"
    """Unpublishing/removing items from the workspace."""


# The following resources can be unpublished only if their feature flags are set
UNPUBLISH_FLAG_MAPPING = {
    ItemType.LAKEHOUSE.value: FeatureFlag.ENABLE_LAKEHOUSE_UNPUBLISH.value,
    ItemType.SQL_DATABASE.value: FeatureFlag.ENABLE_SQLDATABASE_UNPUBLISH.value,
    ItemType.WAREHOUSE.value: FeatureFlag.ENABLE_WAREHOUSE_UNPUBLISH.value,
    ItemType.EVENTHOUSE.value: FeatureFlag.ENABLE_EVENTHOUSE_UNPUBLISH.value,
    ItemType.KQL_DATABASE.value: FeatureFlag.ENABLE_KQLDATABASE_UNPUBLISH.value,
    ItemType.COSMOS_DB_DATABASE.value: FeatureFlag.ENABLE_COSMOSDBDATABASE_UNPUBLISH.value,
    ItemType.GRAPH_MODEL.value: FeatureFlag.ENABLE_GRAPHMODEL_UNPUBLISH.value,
    ItemType.APP_BACKEND.value: FeatureFlag.ENABLE_APPBACKEND_UNPUBLISH.value,
}

# Item Type
ACCEPTED_ITEM_TYPES = tuple(item_type.value for item_type in ItemType)
BULK_UNSUPPORTED_ITEM_TYPES: list[str] = []

# API URLs
DEFAULT_API_ROOT_URL = validate_env_var_api_url(EnvVar.DEFAULT_API_ROOT_URL.value, "https://api.powerbi.com")
FABRIC_API_ROOT_URL = validate_env_var_api_url(EnvVar.FABRIC_API_ROOT_URL.value, "https://api.fabric.microsoft.com")

# Retry Settings
RETRY_AFTER_SECONDS = float(os.environ.get(EnvVar.RETRY_AFTER_SECONDS.value, 300))
RETRY_BASE_DELAY_SECONDS = float(os.environ.get(EnvVar.RETRY_BASE_DELAY_SECONDS.value, 30))
RETRY_MAX_DURATION_SECONDS = int(os.environ.get(EnvVar.RETRY_MAX_DURATION_SECONDS.value, 300))
_retry_api_max_duration_raw = os.environ.get(EnvVar.RETRY_API_MAX_DURATION_SECONDS.value)
RETRY_API_MAX_DURATION_SECONDS: int = (
    int(_retry_api_max_duration_raw)
    if _retry_api_max_duration_raw and _retry_api_max_duration_raw.isdigit() and int(_retry_api_max_duration_raw) > 0
    else 300
)

# Parallel Settings
_parallel_max_workers_raw = os.environ.get(EnvVar.PARALLEL_MAX_WORKERS.value)
PARALLEL_MAX_WORKERS: int = (
    int(_parallel_max_workers_raw) if _parallel_max_workers_raw and _parallel_max_workers_raw.isdigit() else 8
)

# HTTP Headers
# Extra headers added to every Fabric API request (e.g., routing or correlation headers).
# Reserved headers (Authorization, Content-Type, User-Agent, etc.) cannot be set.
EXTRA_HEADERS: dict[str, str] = {}

# Headers filtered from HTTP trace output as a defense-in-depth measure
SENSITIVE_REQUEST_HEADERS = frozenset({
    "authorization",
})
# These may appear in auth failure, token refresh, or proxy-mediated responses
SENSITIVE_RESPONSE_HEADERS = frozenset({
    "set-cookie",
    "www-authenticate",
    "proxy-authenticate",
    "x-ms-aad-diagnostic-headers",
})

# Publish

# Item types whose folder location is managed by a parent and cannot move independently
NON_MOVABLE_ITEM_TYPES = [
    ItemType.ORG_APP_AUDIENCE.value,
]

SHELL_ONLY_PUBLISH = [
    ItemType.SQL_DATABASE.value,
    ItemType.ML_EXPERIMENT.value,
]

# Item count limit for bulk publish API (as per current API documentation)
BULK_ITEM_COUNT_LIMIT = 1000

# Items that do not require assigned capacity
NO_ASSIGNED_CAPACITY_REQUIRED = [
    ItemType.SEMANTIC_MODEL.value,
    ItemType.REPORT.value,
    ItemType.PAGINATED_REPORT.value,
    ItemType.ORG_APP.value,
    ItemType.ORG_APP_AUDIENCE.value,
]

# Exclude Path Regex Patterns for filtering files during publish
EXCLUDE_PATH_REGEX_MAPPING = {
    ItemType.DATA_AGENT.value: r".*\.pbi[/\\].*",
    ItemType.REPORT.value: r".*\.pbi[/\\].*",
    ItemType.SEMANTIC_MODEL.value: r".*\.pbi[/\\].*",
    ItemType.EVENTHOUSE.value: r".*\.children[/\\].*",
    ItemType.ORG_APP.value: r".*\.children[/\\].*",
    ItemType.WAREHOUSE.value: r"(?:.*[/\\])?\.gitignore$",
    ItemType.SQL_DATABASE.value: r"(?:.*[/\\])?\.gitignore$",
}

# API Format Mapping for item types that require specific API formats
API_FORMAT_MAPPING = {
    ItemType.WAREHOUSE.value: "sqlproj",
    ItemType.SQL_DATABASE.value: "sqlproj",
    ItemType.SPARK_JOB_DEFINITION.value: "SparkJobDefinitionV2",
    ItemType.NOTEBOOK.value: "ipynb",
}

# REGEX Constants
WORKSPACE_ID_REFERENCE_REGEX = r"\"?(default_lakehouse_workspace_id|workspaceId|workspace)\"?\s*[:=]\s*\"(.*?)\""
DATAPIPELINE_GROUP_ID_REFERENCE_REGEX = rf'("groupId"\s*:\s*"){DEFAULT_GUID}(")'
REFLEX_WORKSPACE_ID_REFERENCE_REGEX = (
    r'(\\"name\\":\\"workspaceId\\",\\"type\\":\\"string\\",\\"value\\":\\")'
    rf"{DEFAULT_GUID}"
    r'(\\")'
)
DATAFLOW_SOURCE_REGEX = (
    r'(PowerPlatform\.Dataflows)(?:\(\[\]\))?[\s\S]*?workspaceId\s*=\s*"(.*?)"[\s\S]*?dataflowId\s*=\s*"(.*?)"'
)
INVALID_FOLDER_CHAR_REGEX = r'[~"#.%&*:<>?/\\{|}]'
KQL_DATABASE_FOLDER_PATH_REGEX = r"(?i)^(.*)/[^/]+\.Eventhouse/\.children(?:/.*)?$"
ORG_APP_AUDIENCE_FOLDER_PATH_REGEX = r"(?i)^(.*)/[^/]+\.OrgApp/\.children(?:/.*)?$"
DYNAMIC_VARIABLES_REGEX = r"^\$(workspace|items)\."

# Well known file names
DATA_PIPELINE_CONTENT_FILE_JSON = "pipeline-content.json"

# Item Type to File Mapping (to check for item dependencies)
ITEM_TYPE_TO_FILE = {ItemType.DATA_PIPELINE.value: DATA_PIPELINE_CONTENT_FILE_JSON}

# Property path to get SQL Endpoint or Eventhouse URI
PROPERTY_PATH_ATTR_MAPPING = {
    ItemType.LAKEHOUSE.value: {
        "sqlendpoint": "body/properties/sqlEndpointProperties/connectionString",
        "sqlendpointid": "body/properties/sqlEndpointProperties/id",
    },
    ItemType.MIRRORED_DATABASE.value: {
        "sqlendpoint": "body/properties/sqlEndpointProperties/connectionString",
        "sqlendpointid": "body/properties/sqlEndpointProperties/id",
    },
    ItemType.MIRRORED_AZURE_DATABRICKS_CATALOG.value: {
        "sqlendpoint": "body/properties/sqlEndpointProperties/connectionString",
        "sqlendpointid": "body/properties/sqlEndpointProperties/id",
    },
    ItemType.WAREHOUSE.value: {
        "sqlendpoint": "body/properties/connectionString",
    },
    ItemType.SQL_DATABASE.value: {
        "sqlendpoint": "body/properties/serverFqdn",
        "sqlendpointfqdn": "body/properties/serverFqdn",
    },
    ItemType.EVENTHOUSE.value: {
        "queryserviceuri": "body/properties/queryServiceUri",
    },
}

# Attributes that require waits between publish tiers. Excludes immediately available "id".
ASYNC_PROVISIONED_ATTRIBUTES = frozenset({"sqlendpoint", "sqlendpointfqdn", "sqlendpointid", "queryserviceuri"})

# Parameter file configs
PARAMETER_FILE_NAME = "parameter.yml"
# Allowed YAML file extensions for key_value_replace parameterization
YAML_FILE_EXTENSIONS = (".yml", ".yaml")
# Allowed match_policy values for key_value_replace (lenient is the default)
KEY_VALUE_MATCH_POLICIES = ("lenient", "strict")
# Parameters to validate
PARAM_NAMES = ["find_replace", "key_value_replace", "spark_pool", "semantic_model_binding"]

ITEM_ATTR_LOOKUP = ["id", "sqlendpoint", "sqlendpointfqdn", "sqlendpointid", "queryserviceuri"]
ITEM_VARIABLE_PREFIX = "$items."
WORKSPACE_VARIABLE_PREFIX = "$workspace."
ENVIRONMENT_VARIABLE_PREFIX = "$ENV:"
CROSS_WORKSPACE_ITEM_SEPARATOR = ".$items."
WORKSPACE_VARIABLE_ATTRIBUTES = {
    "$workspace.id": "id",
    "$workspace.$id": "id",
    "$workspace.$name": "name",
    "$workspace.$name_encoded": "name_encoded",
}
WORKSPACE_VARIABLES_FIXED = list(WORKSPACE_VARIABLE_ATTRIBUTES)
PARAMETER_FILE_FILTERS = ("item_type", "item_name", "file_path")

# Parameter file validation messages
INVALID_REPLACE_VALUE_SPARK_POOL = {
    "missing key": "The '{}' environment dict in spark_pool must contain a 'type' and a 'name' key",
    "missing value": "The '{}' environment in spark_pool is missing a value for '{}' key",
    "invalid value": "The '{}' environment in spark_pool must contain 'Capacity' or 'Workspace' as a value for 'type'",
}
PARAMETER_MSGS = {
    "validating": "Validating {}",
    "passed": "Validation passed: {}",
    "failed": "Validation failed with error: {}",
    "terminate": "Validation terminated: {}",
    "found": f"Found {PARAMETER_FILE_NAME} file",
    "not found": "Parameter file not found with path: {}",
    "not set": "Parameter file path is not set",
    "empty yaml": "YAML content is empty",
    "duplicate key": "duplicate key(s) found: {}",
    "valid load": f"Successfully loaded {PARAMETER_FILE_NAME}",
    "invalid load": f"Error loading {PARAMETER_FILE_NAME} " + "'{}'",
    "invalid structure": "Invalid parameter file structure",
    "valid structure": "Parameter file structure is valid",
    "invalid name": "Invalid parameter name '{}' found in the parameter file",
    "valid name": "Parameter names are valid",
    "invalid data type": "The provided '{}' is not of type {} in {}",
    "missing key": "{} is missing keys",
    "invalid key": "{} contains invalid keys",
    "valid keys": "{} contains valid keys",
    "mixed format": "Parameter '{}' contains mixed format keys (legacy and new format cannot be combined)",
    "missing required value": "Missing value for '{}' key in {}",
    "invalid key_value_replace find_key": "Invalid find_key '{}': must be an absolute JSONPath ('$...') or TMDL path (expression.<Name> or dataSource.<Name>.<property>)",
    "invalid match_policy": "Invalid match_policy '{}'; allowed values: {}",
    "strict match_policy without filters": "Strict match_policy for find_key '{}' has no filters; each published item with applicable files must match exactly once.",
    "valid required values": "Required values in {} are valid",
    "missing replace value": "{} is missing a replace value for '{}' environment'",
    "valid replace value": "Values in 'replace_value' dict in {} are valid",
    "invalid replace value": INVALID_REPLACE_VALUE_SPARK_POOL,
    "no optional": "No optional values provided in {}",
    "invalid item type": "Item type '{}' not in scope",
    "invalid item name": "Item name '{}' not found in the repository directory",
    "invalid file path": "Number of paths in list '{}' that are invalid or not found in the repository directory: {}",
    "no valid file path": "No valid file path found in the repository directory for {}",
    "valid optional": "Optional values in {} are valid. Checking for file matches in the repository directory",
    "valid parameter": "{} parameter is valid",
    "skip": "The {} '{}' replacement will be skipped due to {} in parameter {}",
    "no target env": "target environment '{}' not found",
    "all target env": "The replace value: '{}' will be applied for any target environment",
    "other target env": "The '{}' environment key can only be used alone. Other environment keys found in replace_value: '{}'",
    "no filter match": "unmatched optional filters",
    # Path resolution messages
    "resolving_relative_path": "Resolving path '{}' to be relative to repository directory",
    "using_param_file_path": "Using parameter file path: '{}'",
    "using_default_param_file_path": "Using default parameter file path: '{}'",
    "param_file_not_found": "Parameter file path not found at: '{}'. The path was resolved from: '{}' relative to repository directory: '{}'",
    "param_path_not_file": "The specified parameter path '{}' exists but is not a file.",
    "both_param_path_and_name": "Both parameter_file_name: '{}' and parameter_file_path: '{}' were provided. Using parameter_file_path",
    # Parameter validation messages
    "param_not_found": "The {} parameter was not found",
    "param_found": "Found the {} parameter",
    "param_count": "{} {} parameters found",
    "regex_ignored": "The provided is_regex value is not set to 'true', regex matching will be ignored.",
    "validation_complete": "Parameter file validation passed",
    "gateway_deprecated": "The 'gateway_binding' parameter is deprecated and will be removed in future releases. Please use 'semantic_model_binding' instead.",
    "duplicate_semantic_model": "Duplicate semantic model names found: {}. Each semantic model should only appear once in the configuration as only one connection can be bound per semantic model. Please remove duplicate entries to avoid unpredictable binding behavior.",
    "unsupported_find_value_variable": "Dynamic replacement variable '{}' is not supported in find_value. Same-workspace item attributes ($items.*) resolve to the target environment's item ID, which cannot be present in the source file",
    "cross_workspace_variable_warning": "Cross-workspace dynamic replacement variable(s) were found. Ensure the referenced workspace(s) and item(s), if applicable, exist before deployment",
    "environment_variable_feature_disabled": "Environment variable reference '{}' requires the 'enable_environment_variable_replacement' feature flag",
    "environment_variable_unresolved": "Environment variable reference '{}' could not be resolved. Ensure the referenced OS environment variable is set",
    "incompatible_find_value_regex_variable": "Dynamic replacement variable '{}' in find_value cannot be combined with is_regex. Use either a dynamic replacement variable OR a regex pattern, not both",
    # Template parameter file messages
    "template_file_not_found": "Template parameter file not found: {}",
    "template_file_invalid": "Invalid template parameter file {}: {}",
    "template_file_error": "Error loading template parameter file {}: {}",
    "template_file_loaded": "Successfully loaded template parameter file: {}",
    "template_files_processed": "Successfully processed {} template parameter file(s)",
    "template_files_none_valid": "None of the template parameter files were valid or found, content will not be added",
}

# Wildcard path support validations
WILDCARD_PATH_VALIDATIONS = [
    # Invalid combinations
    {
        "check": lambda p: any(bad in p for bad in ["/**/*/", "**/**", "//", "\\\\", "**/**/"]),
        "message": lambda p: f"Invalid wildcard combination in pattern: '{p}'",
    },
    # Incorrect recursive wildcard format
    {
        "check": lambda p: "**" in p and not ("**/" in p or "/**" in p),
        "message": lambda p: f"Invalid recursive wildcard format (use **/ or /**): '{p}'",
    },
]

# Dynamic replacement variable validation messages
DYNAMIC_VARIABLE_MSGS = {
    "item_syntax": "Invalid $items variable syntax: '{}'. Expected format: '$items.type.name.$attribute'",
    "item_attribute": "Attribute '{}' is invalid. Supported attributes: {}",
    "item_type": "Item type '{}' is invalid or not supported",
    "item_type_missing": "Item type is missing in dynamic replacement variable '{}'",
    "item_name_missing": "Item name is missing in dynamic replacement variable '{}'",
    "item_type_and_name_missing": "Item type and item name are missing in dynamic replacement variable '{}'",
    "workspace_syntax": "Invalid $workspace variable syntax: '{}'. Expected format: '{}'",
    "workspace_current_syntax": ("Invalid $workspace variable syntax: '{}'. Supported current workspace variables: {}"),
    "workspace_attribute": "Attribute '{}' is invalid for a workspace variable. Supported attributes: ['id']",
    "workspace_missing_name": (
        "Invalid $workspace variable syntax: '{}'. Expected a workspace name or supported attribute"
    ),
    "cross_workspace_name_missing": "Workspace name is missing in cross-workspace variable '{}'",
    "cross_workspace_attribute": (
        "Invalid or missing attribute in cross-workspace variable '{}'. "
        "Expected format: {} where attribute is one of: {}"
    ),
    "invalid_format": (
        "Invalid dynamic replacement variable format: '{}'. Expected '$items.type.name.$attribute', "
        "'$workspace.$id', '$workspace.$name', '$workspace.$name_encoded', '$workspace.<name>.$id', "
        "or '$workspace.<name>.$items.<type>.<name>.$attribute'"
    ),
}


INDENT = "->"


# Define supported sections and settings for config file
CONFIG_SECTIONS = {
    "core": {
        "type": dict,
        "settings": ["workspace_id", "workspace", "repository_directory", "item_types_in_scope", "parameter"],
    },
    "publish": {
        "type": dict,
        "settings": [
            "deployment_plan",
            "exclude_regex",
            "folder_exclude_regex",
            "folder_path_to_include",
            "items_to_include",
            "shortcut_exclude_regex",
            "skip",
        ],
    },
    "unpublish": {"type": dict, "settings": ["exclude_regex", "items_to_include", "skip"]},
    "features": {"type": (list, dict), "settings": []},
    "constants": {"type": dict, "settings": []},
}

# Config deployment validation messages
CONFIG_VALIDATION_MSGS = {
    # File validation
    "file": {
        "path_empty": "Configuration file path must be a non-empty string",
        "invalid_path": "Invalid file path '{}': {}",
        "not_found": "Configuration file not found: {}",
        "not_file": "Path is not a file: {}",
        "yaml_syntax": "Invalid YAML syntax: {}",
        "encoding_error": "File encoding error (expected UTF-8): {}",
        "permission_denied": "Permission denied reading file: {}",
        "unexpected_error": "Unexpected error reading file: {}",
        "empty_file": "Configuration file is empty or contains only comments",
        "not_dict": "Configuration must be a dictionary, got {}",
    },
    # Override validation
    "override": {
        "apply_failed": "Failed to apply config override for section '{}': {}",
        "unsupported_section": "Cannot override unsupported config section: '{}'. Supported: {}",
        "wrong_type": "Override section '{}' must be a {}, got {}",
        "unsupported_setting": "Cannot override unsupported setting '{}.{}'. Supported: {}",
        "cannot_create_core": "Cannot create 'core' section - required section must exist in the config file to override",
        "cannot_create_required": "Cannot create required field 'core.{}'",
        "cannot_create_workspace_id": "Cannot create workspace identifier 'core.{}'",
    },
    # Structure validation
    "structure": {
        "missing_core": "Configuration must contain a 'core' section",
        "core_not_dict": "'core' section must be a dictionary, got {}",
        "missing_workspace_id": "Configuration must specify either 'workspace_id' or 'workspace' in core section",
        "missing_repository_dir": "Configuration must specify 'repository_directory' in core section",
    },
    # Environment validation
    "environment": {
        "no_env_with_mappings": "Configuration contains environment mappings but no environment was provided. Please specify an environment or remove environment mappings.",
        "env_not_found": "Environment '{}' not found in '{}' mappings. Available: {}",
        "empty_mapping": "'{}' environment mapping cannot be empty",
        "invalid_env_key": "Environment key in '{}' must be a non-empty string, got: {}",
        "empty_env_value": "'{}' value for environment '{}' cannot be empty",
        "strict_env_not_set": "'{}' is not set for environment '{}'. Available environments: {}. Without strict mapping, the setting for that environment is ignored. Add '{}' to the mapping, or set it to null to keep the default.",
    },
    # Field validation
    "field": {
        "string_or_dict": "'{}' must be either a string or environment mapping dictionary (e.g., {{dev: 'dev_value', prod: 'prod_value'}}), got type {}",
        "list_or_dict": "'{}' must be either a list or environment mapping dictionary (e.g., {{dev: ['dev_value1', 'dev_value2'], prod: ['prod_value']}}), got type {}",
        "empty_value": "'{}' cannot be empty",
        "empty_list": "'{}' cannot be empty if specified",
        "invalid_guid": "'{}' must be a valid GUID format: {}",
        "item_types_list_or_dict": "'item_types_in_scope' must be either a list or environment mapping dictionary (e.g., {{dev: ['Notebook'], prod: ['DataPipeline']}}), got type {}",
        "invalid_item_type": "Item type must be a string, got {}: {}",
        "unsupported_item_type_env": "Invalid item type '{}' in environment '{}'. Available types: {}",
        "unsupported_item_type": "Invalid item type '{}'. Available types: {}",
    },
    # Path validation
    "path": {
        "skip": "Skipping {} path resolution due to config file validation failure",
        "absolute": "Using absolute {} path{}: '{}'",
        "git_repo": "{}{} must be in the same git repository as the configuration file. Config repository: {}, {} repository: {}",
        "resolved": "{} '{}' resolved relative to config path{}: '{}'",
        "not_found": "{} not found at resolved path{}: '{}'",
        "not_directory": "{} path exists but is not a directory{}: '{}'",
        "not_file": "{} path exists but is not a file{}: '{}'",
        "invalid": "Invalid {} path '{}'{}: {}",
    },
    # Operation section validation
    "operation": {
        "unsupported_field": "'{}' field is not supported in '{}' section",
        "not_dict": "'{}' section must be a dictionary, got {}",
        "invalid_regex": "'{}' in {} is not a valid regex pattern: {}",
        "empty_string": "'{}' cannot be an empty string",
        "empty_list": "'{}' cannot be an empty list",
        "list_entry_type": "'{}[{}]' must be a string, got {}",
        "list_entry_empty": "'{}[{}]' cannot be an empty string",
        "features_type": "'features' section must be either a list or environment mapping dictionary, got {}",
        "empty_section": "'{}' section cannot be empty if specified",
        "empty_section_env": "'{}.{}' cannot be empty if specified",
        "invalid_constant_key": "Constant key in '{}' must be a non-empty string, got: {}",
        "unknown_constant": "Unknown constant '{}' in '{}' - this constant does not exist in fabric_cicd.constants",
        "folders_list_prefix": "'{}[{}]' entry must start with '/' (got '{}')",
        "mutually_exclusive": "Cannot specify both '{}' and '{}'. Choose one filtering strategy.",
        "mutually_exclusive_env": "Cannot specify both '{}' and '{}' for the same environment(s): {}. Choose one filtering strategy per environment.",
    },
    # Log messages
    "log": {
        "override_section": "Override: {} '{}' section with value: '{}'",
        "override_setting": "Override: {} {}.{} with value: '{}'",
        "override_env_specific": "Override: updated {}.{}.{} with value: '{}'",
        "override_env_mapping": "Override: {}.{} added with environment mapping, with {} value: '{}'",
        "override_added_section": "Override: added '{}' section",
    },
}
