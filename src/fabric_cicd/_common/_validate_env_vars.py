# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Functions for validating environment variables and constants used by fabric-cicd."""

import logging
import os
import re
from urllib.parse import SplitResult, urlsplit

from urllib3.util import parse_url

from fabric_cicd._common._exceptions import InputError

logger = logging.getLogger(__name__)


def is_env_flag_enabled(env_var: str) -> bool:
    """Check if an environment variable is set to an enabled value (case-insensitive)."""
    from fabric_cicd.constants import VALID_ENABLE_FLAGS

    return os.environ.get(env_var, "").lower() in VALID_ENABLE_FLAGS


# Define a regular expression for valid hostnames
# Matches: any subdomain of [<label>]api.fabric.microsoft.com or [<label>]api.powerbi.com (ASCII labels only)
_VALID_HOSTNAME_REGEX = re.compile(
    r"\A([A-Za-z0-9_-]+\.)*[A-Za-z0-9_-]*api\.(fabric\.microsoft\.com|powerbi\.com)\Z", re.IGNORECASE
)

# Hostnames made of ASCII labels only
_DNS_HOSTNAME_REGEX = re.compile(r"\A[A-Za-z0-9_-]+(\.[A-Za-z0-9_-]+)*\Z")

# Whitespace, control characters and backslashes are not allowed anywhere in a URL
_FORBIDDEN_URL_CHARS_REGEX = re.compile(r"[\s\\\x00-\x1f\x7f]")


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


def split_strict_url(url: str) -> SplitResult:
    """
    Splits an absolute URL, rejecting forms that URL parsers may interpret differently.
    Rejects non-ASCII characters, whitespace, control characters, backslashes, user information,
    and invalid ports. Accepts ASCII DNS-style hostnames and bracketed IPv6 literals without
    a zone ID, and requires urllib3 (used by requests) to resolve the same scheme, host and port
    as ``urllib.parse``.

    Args:
        url: The URL string to split.

    Returns:
        SplitResult: The split URL.

    Raises:
        ValueError: If the URL is not accepted.
    """
    if not isinstance(url, str) or not url.isascii() or _FORBIDDEN_URL_CHARS_REGEX.search(url):
        msg = "URL must contain only printable ASCII characters without whitespace or backslashes"
        raise ValueError(msg)

    parsed = urlsplit(url)
    if "@" in parsed.netloc:
        msg = "URL must not contain user information"
        raise ValueError(msg)

    port = parsed.port  # Raises ValueError for invalid ports
    hostname = parsed.hostname or ""
    is_ipv6_literal = parsed.netloc.startswith("[") and ":" in hostname and "%" not in hostname
    if not is_ipv6_literal and not _DNS_HOSTNAME_REGEX.match(hostname):
        msg = f"URL has an invalid hostname: '{hostname}'"
        raise ValueError(msg)

    try:
        cross_check = parse_url(url)
    except Exception as e:
        msg = "URL could not be parsed"
        raise ValueError(msg) from e
    # urllib3 retains the brackets that urlsplit strips from IPv6 literals
    expected_host = f"[{hostname}]" if is_ipv6_literal else hostname
    if (
        cross_check.auth is not None
        or (cross_check.scheme or "").lower() != parsed.scheme.lower()
        or (cross_check.host or "").lower() != expected_host.lower()
        or cross_check.port != port
    ):
        msg = "URL is ambiguous"
        raise ValueError(msg)

    return parsed


def validate_api_url(url: str, label: str) -> str:
    """
    Validates an API root URL string.
    Validates the value is non-empty, is an unambiguous URL, the scheme is https, the hostname
    matches allowed patterns, and no user information, port (other than 443), path, query or
    fragment is present.

    Args:
        url: The URL string to validate.
        label: A human-readable label for error messages (e.g., env var name or config key).

    Returns:
        str: The validated URL in canonical form (``https://<hostname>``).
    """
    if not url.strip():
        msg = f"'{label}' must resolve to a non-empty string."
        raise InputError(msg, logger)

    if not url.lower().startswith("https://"):
        msg = f"Invalid or missing scheme in '{label}': '{url}'. URL must use HTTPS scheme."
        raise InputError(msg, logger)

    try:
        parsed = split_strict_url(url)
    except ValueError as e:
        msg = f"'{label}' is not a valid root URL: {e}."
        raise InputError(msg, logger) from e

    hostname = parsed.hostname or ""

    if not _VALID_HOSTNAME_REGEX.match(hostname):
        msg = f"'{label}' has invalid hostname: {hostname}"
        raise InputError(msg, logger)

    if parsed.port not in (None, 443):
        msg = f"'{label}' must not specify a port. Got port: {parsed.port}"
        raise InputError(msg, logger)

    if parsed.path and parsed.path not in ("", "/"):
        msg = f"'{label}' should be a root URL without path components. Got path: '{parsed.path}'"
        raise InputError(msg, logger)

    if "?" in url or "#" in url:
        msg = f"'{label}' should be a root URL without query or fragment components."
        raise InputError(msg, logger)

    return f"https://{hostname}"


def validate_env_var_api_url(env_var_name: str, default_value: str) -> str:
    """
    Validates and returns the API URL from an environment variable.
    Validates the scheme is https and the hostname matches allowed patterns.

    Args:
        env_var_name: Name of the environment variable
        default_value: Default value if environment variable is not set (full URL with https://)

    Returns:
        str: The original validated API URL value, or the default if env var is not set.
    """
    value = os.environ.get(env_var_name, default_value)
    return validate_api_url(value, f"environment variable '{env_var_name}'")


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
