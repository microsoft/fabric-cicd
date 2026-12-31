# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Functions for validating environment variables and constants used by fabric-cicd."""

import logging
import os
import re
from dataclasses import dataclass
from urllib.parse import urlsplit

from fabric_cicd._common._exceptions import InputError

logger = logging.getLogger(__name__)


def is_env_flag_enabled(env_var: str) -> bool:
    """Check if an environment variable is set to an enabled value (case-insensitive)."""
    from fabric_cicd.constants import VALID_ENABLE_FLAGS

    return os.environ.get(env_var, "").lower() in VALID_ENABLE_FLAGS


# Define a regular expression for valid hostnames
# Matches: any subdomain of [<word>]api.fabric.microsoft.com or [<word>]api.powerbi.com
_VALID_HOSTNAME_REGEX = re.compile(r"^([\w-]+\.)*[\w-]*api\.(fabric\.microsoft\.com|powerbi\.com)\Z", re.IGNORECASE)


@dataclass(frozen=True)
class CloudSettings:
    """Endpoints and token scope for a Microsoft Fabric cloud."""

    fabric_api_root_url: str
    default_api_root_url: str
    token_scope: str
    hostname_regex: re.Pattern


DEFAULT_CLOUD = "public"

# Supported Fabric clouds. The token scope is tied to the cloud and cannot be set independently,
# so a token is only ever requested for (and sent to) hosts that belong to the same cloud.
_CLOUD_SETTINGS: dict[str, CloudSettings] = {
    "public": CloudSettings(
        fabric_api_root_url="https://api.fabric.microsoft.com",
        default_api_root_url="https://api.powerbi.com",
        token_scope="https://api.fabric.microsoft.com/.default",
        hostname_regex=_VALID_HOSTNAME_REGEX,
    ),
    "gcchigh": CloudSettings(
        fabric_api_root_url="https://highapi.fabric.microsoft.us",
        default_api_root_url="https://highapi.fabric.microsoft.us",
        token_scope="https://high.analysis.usgovcloudapi.net/powerbi/api/.default",
        hostname_regex=re.compile(r"^([\w-]+\.)*[\w-]*api\.fabric\.microsoft\.us\Z", re.IGNORECASE),
    ),
    "bleu": CloudSettings(
        fabric_api_root_url="https://api.fabric.sovcloud-api.fr",
        default_api_root_url="https://api.fabric.sovcloud-api.fr",
        token_scope="https://analysis.sovcloud-api.fr/powerbi/api/.default",
        hostname_regex=re.compile(r"^([\w-]+\.)*[\w-]*api\.fabric\.sovcloud-api\.fr\Z", re.IGNORECASE),
    ),
}


# Regular expression for valid GUIDs with dashes
VALID_GUID_REGEX = r"^[a-fA-F0-9]{8}-[a-fA-F0-9]{4}-[a-fA-F0-9]{4}-[a-fA-F0-9]{4}-[a-fA-F0-9]{12}$"

# Constants that hold API URLs and require URL validation
_URL_CONSTANTS = {"DEFAULT_API_ROOT_URL", "FABRIC_API_ROOT_URL"}

# Headers managed by fabric-cicd or its HTTP client that cannot be set through EXTRA_HEADERS (compared
# case-insensitively). Kept outside the constants module so they cannot be overridden through config.
_RESERVED_REQUEST_HEADERS = frozenset({
    "authorization",
    "connection",
    "content-length",
    "content-type",
    "host",
    "te",
    "trailer",
    "transfer-encoding",
    "user-agent",
})

# Control characters not allowed in HTTP header values (RFC 9110 permits only horizontal tab)
_HEADER_VALUE_CONTROL_REGEX = re.compile(r"[\x00-\x08\x0a-\x1f\x7f]")

# RFC 9110 token characters for HTTP header field names
_HEADER_NAME_REGEX = re.compile(r"\A[!#$%&'*+\-.^_`|~0-9A-Za-z]+\Z")


def validate_cloud(cloud: object, label: str) -> str:
    """
    Validates a Fabric cloud name.

    Args:
        cloud: The cloud name to validate (case-insensitive).
        label: A human-readable label for error messages (e.g., env var name or config key).

    Returns:
        str: The normalized (lowercase) cloud name.
    """
    normalized = cloud.strip().lower() if isinstance(cloud, str) else ""
    if normalized not in _CLOUD_SETTINGS:
        msg = f"'{label}' must be one of {', '.join(_CLOUD_SETTINGS)}, got: '{cloud}'"
        raise InputError(msg, logger)
    return normalized


def get_cloud_settings(cloud: str) -> CloudSettings:
    """Returns the endpoints and token scope for a Fabric cloud."""
    return _CLOUD_SETTINGS[validate_cloud(cloud, "FABRIC_CLOUD")]


def validate_env_var_cloud(env_var_name: str) -> str:
    """Validates and returns the Fabric cloud from an environment variable, defaulting to public."""
    value = os.environ.get(env_var_name, DEFAULT_CLOUD)
    return validate_cloud(value, f"environment variable '{env_var_name}'")


def validate_api_url(url: str, label: str, cloud: str = DEFAULT_CLOUD) -> str:
    """
    Validates an API URL string.
    Validates the value is non-empty, the scheme is https, the hostname belongs to
    the selected cloud, and no path components are present.

    Args:
        url: The URL string to validate.
        label: A human-readable label for error messages (e.g., env var name or config key).
        cloud: The Fabric cloud whose hostnames are allowed. Defaults to public.

    Returns:
        str: The validated URL with trailing slashes removed.
    """
    if not url.strip():
        msg = f"'{label}' must resolve to a non-empty string."
        raise InputError(msg, logger)

    # Parse the URL using urlsplit
    parsed = urlsplit(url)

    if parsed.scheme != "https":
        msg = f"Invalid or missing scheme in '{label}': '{url}'. URL must use HTTPS scheme."
        raise InputError(msg, logger)

    hostname = parsed.hostname or ""

    cloud = validate_cloud(cloud, "cloud")
    if not _CLOUD_SETTINGS[cloud].hostname_regex.match(hostname):
        msg = f"'{label}' has invalid hostname: {hostname}"
        if cloud != DEFAULT_CLOUD:
            msg += f" (not a '{cloud}' cloud host)"
        raise InputError(msg, logger)

    if parsed.path and parsed.path not in ("", "/"):
        msg = f"'{label}' should be a root URL without path components. Got path: '{parsed.path}'"
        raise InputError(msg, logger)

    return url.rstrip("/")


def validate_env_var_api_url(env_var_name: str, default_value: str, cloud: str = DEFAULT_CLOUD) -> str:
    """
    Validates and returns the API URL from an environment variable.
    Validates the scheme is https and the hostname belongs to the selected cloud.

    Args:
        env_var_name: Name of the environment variable
        default_value: Default value if environment variable is not set (full URL with https://)
        cloud: The Fabric cloud whose hostnames are allowed. Defaults to public.

    Returns:
        str: The original validated API URL value, or the default if env var is not set.
    """
    value = os.environ.get(env_var_name, default_value)
    return validate_api_url(value, f"environment variable '{env_var_name}'", cloud)


def _get_fabric_fqdn_url(workspace_id: str) -> str:
    """
    Transform workspace ID to FQDN format for private-link-enabled Fabric workspaces.

    Args:
        workspace_id: The workspace ID string in standard GUID format with dashes
            (e.g., "f953f3da-c5f0-4e36-a644-c85933e35e2f").

    Returns:
        The FQDN URL string in the format:
        https://<workspace_id_no_dashes>.z<first_2_chars>.w.api.fabric.microsoft.com

    Examples:
        >>> url = _get_fabric_fqdn_url("f953f3da-c5f0-4e36-a644-c85933e35e2f")
        >>> url
        'https://f953f3dac5f04e36a644c85933e35e2f.zf9.w.api.fabric.microsoft.com'
    """
    if not re.match(VALID_GUID_REGEX, workspace_id):
        msg = f"workspace_id must be a valid GUID with dashes, got: '{workspace_id}'"
        raise ValueError(msg)
    no_dashes = workspace_id.replace("-", "")
    first_two = no_dashes[:2]
    return f"https://{no_dashes}.z{first_two}.w.api.fabric.microsoft.com"


def validate_extra_headers(headers: object, label: str) -> dict[str, str]:
    """
    Validates user-supplied extra HTTP request headers.
    Validates the value is a mapping of header names to string values, that each name is a
    valid HTTP token, that no name is reserved or repeated (case-insensitively), and that values
    contain no control characters.

    Args:
        headers: The value to validate.
        label: A human-readable label for error messages (e.g., constant or config key).

    Returns:
        dict[str, str]: The validated headers.
    """
    if not isinstance(headers, dict):
        msg = f"'{label}' must be a mapping of header names to string values, got {type(headers).__name__}."
        raise InputError(msg, logger)

    seen_names = set()
    for name, value in headers.items():
        if not isinstance(name, str) or not _HEADER_NAME_REGEX.match(name):
            msg = f"'{label}' contains an invalid header name: {name!r}."
            raise InputError(msg, logger)
        if name.lower() in _RESERVED_REQUEST_HEADERS:
            msg = f"'{label}' cannot set the reserved header '{name}'."
            raise InputError(msg, logger)
        if name.lower() in seen_names:
            # Header names are case-insensitive, so only one of the values would be sent
            msg = f"'{label}' sets the header '{name}' more than once (header names are case-insensitive)."
            raise InputError(msg, logger)
        seen_names.add(name.lower())
        if not isinstance(value, str) or _HEADER_VALUE_CONTROL_REGEX.search(value):
            msg = f"'{label}' header '{name}' must be a string without control characters."
            raise InputError(msg, logger)
        if value[:1].isspace():
            # Requests rejects such values with an error that echoes the value, so fail early without exposing it
            msg = f"'{label}' header '{name}' value must not start with whitespace."
            raise InputError(msg, logger)

    return headers
