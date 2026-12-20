# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""
Following functions are parameter utilities used by the FabricWorkspace and Parameter classes,
and for debugging the parameter file. The utilities include validating the parameter.yml file, determining
parameter dictionary structure, processing parameter values, and handling parameter value replacements.
"""

import glob
import json
import logging
import os
import re
import urllib.parse
from dataclasses import dataclass
from pathlib import Path
from typing import Optional, Union

import yaml
from jsonpath_ng.ext import parse

import fabric_cicd.constants as constants
from fabric_cicd import FabricWorkspace
from fabric_cicd._common._check_utils import check_valid_json_content, check_valid_yaml_content
from fabric_cicd._common._exceptions import InputError, ParameterFileError, ParsingError
from fabric_cicd._common._item import Item
from fabric_cicd.constants import ItemType

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ParsedDynamicVariable:
    """Normalized components of a dynamic replacement variable."""

    kind: str
    attribute: str
    workspace_name: Optional[str] = None
    item_type: Optional[str] = None
    item_name: Optional[str] = None


"""Functions to extract parameter values"""


def _validate_regex_structure(pattern: re.Pattern, find_value: str) -> None:
    """
    Validates regex pattern structure to ensure it has exactly one capturing group.
    This validation is performed independently of whether the pattern matches any content.

    Args:
        pattern: Compiled regex pattern
        find_value: The regex pattern string for error messages

    Raises:
        InputError: If the regex doesn't have exactly one capturing group
    """
    # Check the number of capturing groups in the pattern
    if pattern.groups != 1:
        msg = f"Regex pattern '{find_value}' must contain exactly one capturing group."
        raise InputError(msg, logger)


def _validate_regex_pattern(matches: list, find_value: str) -> None:
    """
    Validates regex pattern matches to ensure the captured value is not empty.

    Args:
        matches: List of regex match objects
        find_value: The regex pattern string for error messages

    Raises:
        InputError: If validation fails
    """
    if matches:
        # Check if the captured group is empty (which would be invalid)
        captured_value = matches[0].group(1)
        if not captured_value:
            msg = f"Regex pattern '{find_value}' captured an empty value."
            raise InputError(msg, logger)


def extract_find_value(
    param_dict: dict,
    file_content: str,
    filter_match: bool,
    workspace_obj: Optional["FabricWorkspace"] = None,
) -> dict:
    """
    Extracts the find_value and sets the value. Processes the find_value if a valid regex is provided.
    Returns replacement information for use with re.sub() or string replace().

    Args:
        param_dict: The parameter dictionary containing the find_value and is_regex keys.
        file_content: The content of the file where the find_value will be searched.
        filter_match: A boolean to check for a regex match in filtered files only.
        workspace_obj: Optional workspace object used to resolve dynamic replacement variables in find_value.

    Returns:
        Dictionary with keys:
        - 'pattern': The find pattern (original string or regex pattern)
        - 'is_regex': Whether this is a regex pattern
        - 'has_matches': Whether any matches were found
        - 'ignore_case': Whether case-insensitive matching is enabled
    """
    find_value = param_dict.get("find_value")
    is_regex = str(param_dict.get("is_regex", "")).lower() == "true"
    ignore_case = str(param_dict.get("ignore_case", "")).lower() == "true"
    flags = re.IGNORECASE if ignore_case else 0

    # No find value -> nothing to do
    if not find_value:
        return {"pattern": "", "is_regex": False, "has_matches": False, "ignore_case": ignore_case}

    # Resolve dynamic replacement variable in find_value if present
    if find_value.startswith("$") and workspace_obj is not None:
        # $items.* is never valid in find_value — it resolves to target-env IDs that can't exist in source files
        if find_value.startswith("$items."):
            msg = constants.PARAMETER_MSGS["unsupported_find_value_variable"].format(find_value)
            raise InputError(msg, logger)

        # Delegate to the shared variable resolution logic (same as replace_value)
        find_value_var = find_value
        find_value = extract_replace_value(workspace_obj, find_value)
        logger.debug(f"Resolved variable {find_value_var} in find_value to: {find_value}")

        # Guard against empty resolved value — prevents "" in file_content (always True) causing file corruption
        if not find_value:
            return {"pattern": "", "is_regex": False, "has_matches": False, "ignore_case": ignore_case}

    # Regex find_value
    if is_regex:
        try:
            compiled = re.compile(find_value, flags)
        except re.error as re_err:
            msg = f"Invalid regex '{find_value}': {re_err}"
            raise InputError(msg, logger) from re_err

        # Validate structure (to catch bad patterns early)
        _validate_regex_structure(compiled, find_value)

        # If file excluded by filters, do not search — return no-match but keep validation
        if not filter_match:
            return {"pattern": find_value, "is_regex": True, "has_matches": False, "ignore_case": ignore_case}

        matches = list(re.finditer(compiled, file_content))
        _validate_regex_pattern(matches, find_value)

        return {"pattern": find_value, "is_regex": True, "has_matches": bool(matches), "ignore_case": ignore_case}

    # Non-regex find_value
    if not filter_match:
        return {"pattern": find_value, "is_regex": False, "has_matches": False, "ignore_case": ignore_case}

    if ignore_case:
        return {
            "pattern": find_value,
            "is_regex": False,
            "has_matches": find_value.lower() in file_content.lower(),
            "ignore_case": ignore_case,
        }

    return {
        "pattern": find_value,
        "is_regex": False,
        "has_matches": find_value in file_content,
        "ignore_case": ignore_case,
    }


def extract_replace_value(workspace_obj: FabricWorkspace, replace_value: str, get_dataflow_name: bool = False) -> str:
    """Extracts the replace_value and sets the value. Processes the replace_value if a valid variable is provided."""
    if not replace_value.startswith("$"):
        if get_dataflow_name:
            logger.debug(
                "Can't get dataflow name as the replace_value was set to a regular string, not the items variable"
            )
            return None
        return replace_value

    # Return early for environment variable replace_value
    if replace_value.startswith(constants.ENVIRONMENT_VARIABLE_PREFIX):
        return None if get_dataflow_name else replace_value

    # Check the dynamic replacement variable cache first (only populated during bulk publish)
    if (
        not get_dataflow_name
        and workspace_obj.bulk_publish_enabled
        and replace_value in workspace_obj._dynamic_var_cache
    ):
        logger.debug(f"Cache hit for dynamic replacement variable: {replace_value}")
        return workspace_obj._dynamic_var_cache[replace_value]

    # Parse and validate the dynamic variable to determine its kind and components
    parsed_variable = parse_dynamic_variable(replace_value)

    # Workspace and cross-workspace item variables are resolved through the workspace path
    if parsed_variable.kind == "workspace" or parsed_variable.workspace_name is not None:
        if get_dataflow_name:
            msg = "Invalid replace_value variable: '$workspace'. Expected format to get dataflow name: '$items.type.name.$attribute'"
            raise InputError(msg, logger)

        resolved = _extract_workspace_id(workspace_obj, replace_value, parsed_variable)
        if workspace_obj.bulk_publish_enabled:
            workspace_obj._dynamic_var_cache[replace_value] = resolved
        return resolved

    # Current-workspace item variables resolve against deployed workspace items
    if parsed_variable.kind == "item":
        resolved = _extract_item_attribute(workspace_obj, get_dataflow_name, parsed_variable)
        if workspace_obj.bulk_publish_enabled and not get_dataflow_name and resolved is not None:
            workspace_obj._dynamic_var_cache[replace_value] = resolved
        return resolved

    msg = constants.DYNAMIC_VARIABLE_MSGS["invalid_format"].format(replace_value)
    raise ParsingError(msg, logger)


def parse_dynamic_variable(variable: str) -> ParsedDynamicVariable:
    """
    Parse and validate a dynamic replacement variable without resolving its target.

    Args:
        variable: The dynamic replacement variable string.

    Returns:
        A ParsedDynamicVariable object representing the parsed variable.
    """
    # $items.<type>.<name>.$<attribute>
    if variable.startswith(constants.ITEM_VARIABLE_PREFIX):
        item_type, item_name, attribute = parse_item_variable(variable)
        return ParsedDynamicVariable(
            kind="item",
            item_type=item_type,
            item_name=item_name,
            attribute=attribute,
        )

    # All $workspace-prefixed forms
    if variable.startswith(constants.WORKSPACE_VARIABLE_PREFIX):
        # Fixed current workspace attributes, such as $workspace.$id
        if variable in constants.WORKSPACE_VARIABLE_ATTRIBUTES:
            return ParsedDynamicVariable(
                kind="workspace",
                attribute=constants.WORKSPACE_VARIABLE_ATTRIBUTES[variable],
            )

        var_string = variable.removeprefix(constants.WORKSPACE_VARIABLE_PREFIX)

        # Parse cross-workspace item variables and validate workspace name exists before the .$items. segment.
        if (
            var_string.startswith(constants.ITEM_VARIABLE_PREFIX)
            or constants.CROSS_WORKSPACE_ITEM_SEPARATOR in var_string
        ):
            workspace_name, item_type, item_name, attribute = parse_cross_workspace_item_variable(variable)
            return ParsedDynamicVariable(
                kind="item",
                workspace_name=workspace_name,
                item_type=item_type,
                item_name=item_name,
                attribute=attribute,
            )

        # Check for unsupported current-workspace syntax (e.g., $workspace.$unknown, $workspace.$items)
        if var_string.startswith("$"):
            msg = constants.DYNAMIC_VARIABLE_MSGS["workspace_current_syntax"].format(
                variable, constants.WORKSPACE_VARIABLES_FIXED
            )
            raise ParsingError(msg, logger)

        # Check for unsupported attribute on a named workspace (e.g., $workspace.<name>.$unknown)
        if ".$" in var_string and not var_string.endswith(".$id"):
            attribute = var_string.rsplit(".$", 1)[1]
            msg = constants.DYNAMIC_VARIABLE_MSGS["workspace_attribute"].format(attribute)
            raise ParsingError(msg, logger)

        # $workspace.<workspace> or $workspace.<workspace>.$id
        workspace_name = var_string.removesuffix(".$id").strip()
        # Check for missing workspace name
        if not workspace_name:
            msg = constants.DYNAMIC_VARIABLE_MSGS["workspace_missing_name"].format(variable)
            raise ParsingError(msg, logger)

        return ParsedDynamicVariable(
            kind="workspace",
            workspace_name=workspace_name,
            attribute="id",
        )

    # Any other $-prefixed form is not a supported dynamic replacement variable
    msg = constants.DYNAMIC_VARIABLE_MSGS["invalid_format"].format(variable)
    raise ParsingError(msg, logger)


def parse_cross_workspace_item_variable(variable: str) -> tuple[str, str, str, str]:
    """
    Parse a cross-workspace item variable without resolving workspace or item metadata.

    Args:
        variable: The cross-workspace item variable string.

    Returns:
        A tuple containing the workspace name, item type, item name, and attribute.
    """
    expected_format = "$workspace.name.$items.type.name.$attribute"

    var_string = variable.removeprefix(constants.WORKSPACE_VARIABLE_PREFIX)

    # Validate the workspace name and items part syntax
    if var_string.startswith(constants.ITEM_VARIABLE_PREFIX):
        workspace_name = ""
    elif constants.CROSS_WORKSPACE_ITEM_SEPARATOR in var_string:
        workspace_name, items_part = var_string.split(constants.CROSS_WORKSPACE_ITEM_SEPARATOR, 1)
    else:
        msg = constants.DYNAMIC_VARIABLE_MSGS["workspace_syntax"].format(variable, expected_format)
        raise ParsingError(msg, logger)

    # Check for missing workspace name (absent or empty string)
    workspace_name = workspace_name.strip()
    if not workspace_name:
        msg = constants.DYNAMIC_VARIABLE_MSGS["cross_workspace_name_missing"].format(variable)
        raise ParsingError(msg, logger)

    # Validate the attribute part
    if ".$" not in items_part:
        msg = constants.DYNAMIC_VARIABLE_MSGS["cross_workspace_attribute"].format(
            variable, expected_format, ", ".join(constants.ITEM_ATTR_LOOKUP)
        )
        raise ParsingError(msg, logger)

    items_info, attribute = items_part.rsplit(".$", 1)
    attribute = _validate_and_normalize_item_variable_attribute(variable, attribute, expected_format)

    # Extract and validate the item type and name from the items part
    item_type, item_name = _extract_item_variable_components(variable, items_info)

    return workspace_name, item_type, item_name, attribute


def _extract_item_variable_components(variable: str, items_info: str) -> tuple[str, str]:
    """
    Extract and validate the item type and name.

    Args:
        variable: The item dynamic replacement variable string.
        items_info: The items part of the variable string.

    Returns:
        A tuple containing the item type and item name.
    """
    item_type, separator, item_name = items_info.partition(".")

    if not separator:
        item_name = ""

    item_type = item_type.strip()
    item_name = item_name.strip()

    _validate_item_variable_components(variable, item_type, item_name)
    return item_type, item_name


def _validate_item_variable_components(variable: str, item_type: str, item_name: str) -> None:
    """Validate the required item components and supported item type."""
    if not item_type and not item_name:
        msg_key = "item_type_and_name_missing"
    elif not item_type:
        msg_key = "item_type_missing"
    elif not item_name:
        msg_key = "item_name_missing"
    else:
        msg_key = None

    if msg_key is not None:
        raise ParsingError(constants.DYNAMIC_VARIABLE_MSGS[msg_key].format(variable), logger)

    if item_type not in constants.ACCEPTED_ITEM_TYPES:
        msg = constants.DYNAMIC_VARIABLE_MSGS["item_type"].format(item_type)
        raise ParsingError(msg, logger)


def _validate_and_normalize_item_variable_attribute(variable: str, attribute: str, expected_format: str = "") -> str:
    """Validate and normalize an item variable attribute."""
    attribute_name = attribute.lower()
    if attribute_name in constants.ITEM_ATTR_LOOKUP:
        return attribute_name

    if expected_format:
        msg = constants.DYNAMIC_VARIABLE_MSGS["cross_workspace_attribute"].format(
            variable, expected_format, ", ".join(constants.ITEM_ATTR_LOOKUP)
        )
    else:
        msg = constants.DYNAMIC_VARIABLE_MSGS["item_attribute"].format(attribute, list(constants.ITEM_ATTR_LOOKUP))
    raise ParsingError(msg, logger)


def _extract_workspace_id(
    workspace_obj: FabricWorkspace,
    replace_value: str,
    parsed_variable: ParsedDynamicVariable,
) -> str:
    """
    Extracts workspace ID/name or cross-workspace item attribute from the $workspace variable to set as the replace_value.

    Supports the following formats:
    - $workspace.id or $workspace.$id - Returns the target workspace ID
    - $workspace.$name - Returns the target workspace display name
    - $workspace.$name_encoded - Returns the target workspace display name, URL-encoded
    - $workspace.<name>.$items.<type>.<name>.$<attribute> - Resolves an item attribute from the specified workspace,
      where $attribute is any supported attribute in constants.ITEM_ATTR_LOOKUP
    - $workspace.<name> or $workspace.<name>.$id - Resolves the workspace ID from the name

    Args:
        workspace_obj: The FabricWorkspace object containing the workspace items dictionary used to access item metadata.
        replace_value: The original $workspace variable string.
        parsed_variable: The parsed workspace variable.
    """
    try:
        # Resolve fixed current-workspace attributes
        if parsed_variable.kind == "workspace" and parsed_variable.workspace_name is None:
            if parsed_variable.attribute == "id":
                return workspace_obj.workspace_id
            if parsed_variable.attribute == "name":
                return workspace_obj._resolve_workspace_name()
            if parsed_variable.attribute == "name_encoded":
                name = workspace_obj._resolve_workspace_name()
                return urllib.parse.quote(name, safe="")

        # Resolve cross-workspace ID from workspace name
        if parsed_variable.kind == "workspace" and parsed_variable.workspace_name is not None:
            logger.debug(f"Extracted workspace name: {parsed_variable.workspace_name}")
            return workspace_obj._resolve_workspace_id(parsed_variable.workspace_name)

        # Resolve cross-workspace item attributes
        if parsed_variable.kind == "item" and parsed_variable.workspace_name is not None:
            logger.debug(f"Extracted workspace name: {parsed_variable.workspace_name}")

            # Get workspace ID
            workspace_id = workspace_obj._resolve_workspace_id(parsed_variable.workspace_name)

            logger.debug(
                f"Extracted item type: {parsed_variable.item_type}, item name: {parsed_variable.item_name}, "
                f"attribute: {parsed_variable.attribute}"
            )

            # Look up the attribute value of the item in the specified workspace
            attribute_value = workspace_obj._lookup_item_attribute(
                workspace_id,
                parsed_variable.item_type,
                parsed_variable.item_name,
                parsed_variable.attribute,
            )
            logger.debug(f"Found item {parsed_variable.attribute}: {attribute_value}")
            return attribute_value

        msg = constants.DYNAMIC_VARIABLE_MSGS["workspace_syntax"].format(
            replace_value, "$workspace.name.$items.type.name.$attribute"
        )
        raise ParsingError(msg, logger)

    except Exception as e:
        # Re-raise exceptions
        if isinstance(e, (ParsingError, InputError)):
            raise e

        # Otherwise, wrap it in a ParsingError
        msg = f"Error parsing $workspace variable: {e}"
        raise ParsingError(msg, logger) from e


def parse_item_variable(variable: str) -> tuple[str, str, str]:
    """
    Parse an item dynamic replacement variable without resolving it against a workspace.

    Args:
        variable: The item dynamic replacement variable string.

    Returns:
        A tuple containing the item type, item name, and attribute.
    """
    var_string = variable.removeprefix(constants.ITEM_VARIABLE_PREFIX)

    # Modern syntax: $items.<type>.<name>.$<attribute>
    if ".$" in var_string:
        items_info, attribute = var_string.rsplit(".$", 1)

    # Legacy syntax: $items.<type>.<name>.<attribute>
    else:
        msg = constants.DYNAMIC_VARIABLE_MSGS["item_syntax"].format(variable)
        parts = var_string.split(".", 1)
        if len(parts) < 2 or "." not in parts[1]:
            raise ParsingError(msg, logger)

        last_period_pos = parts[1].rfind(".")
        items_info = f"{parts[0]}.{parts[1][:last_period_pos]}"
        attribute = parts[1][last_period_pos + 1 :].strip()

    item_type, item_name = _extract_item_variable_components(variable, items_info)
    attribute = _validate_and_normalize_item_variable_attribute(variable, attribute)

    return item_type, item_name, attribute


def _extract_item_attribute(
    workspace_obj: FabricWorkspace,
    get_dataflow_name: bool,
    parsed_variable: ParsedDynamicVariable,
) -> str:
    """
    Extracts the item attribute value from the $items variable to set as the replace_value.

    Args:
        workspace_obj: The FabricWorkspace object containing the workspace items dictionary used to access item metadata.
        get_dataflow_name: A boolean flag to indicate if the dataflow item name should be returned instead of the attribute value.
        parsed_variable: The parsed item variable.
    """
    error = None
    try:
        item_type = parsed_variable.item_type
        item_name = parsed_variable.item_name
        attr_name = parsed_variable.attribute

        logger.debug(
            f"Processing $items variable with item_type={item_type}, item_name={item_name}, attribute={attr_name}"
        )

        # Refresh the workspace items to get the latest deployed items
        workspace_obj._refresh_deployed_items()

        # Validate item type exists in the deployed workspace
        if item_type not in workspace_obj.workspace_items and not get_dataflow_name:
            msg = f"Item type '{item_type}' is invalid or not found in deployed items"
            error = ParsingError(msg, logger)
            return None

        # Check if the specific item is deployed
        if item_name not in workspace_obj.workspace_items.get(item_type, {}) and not get_dataflow_name:
            msg = f"Item '{item_name}' not found as a deployed {item_type}"
            error = ParsingError(msg, logger)
            return None

        # Special case: set to True in the context of a Dataflow that references another Dataflow
        if get_dataflow_name:
            if (
                item_type in workspace_obj.repository_items
                and item_type == ItemType.DATAFLOW.value
                and item_name in workspace_obj.repository_items[item_type]
                and attr_name == "id"
            ):
                logger.debug("Source Dataflow reference will be replaced separately")
                return item_name
            # Return None for non-existent item
            return None

        # Get the item's attributes from workspace items
        item_attr_values = workspace_obj.workspace_items[item_type][item_name]

        # Get the attribute value and check if it exists
        attr_value = item_attr_values.get(attr_name)
        if not attr_value:
            msg = f"Value does not exist for attribute '{attr_name}' in the {item_type} item '{item_name}'"
            error = ParsingError(msg, logger)
            return None

        logger.debug(f"Found attribute '{attr_name}' with value '{attr_value}'")
        return attr_value

    except Exception as e:
        error = e if isinstance(e, ParsingError) else ParsingError(f"Error parsing $items variable: {e!s}", logger)
        return None

    finally:
        # Raise error at the very end (only once)
        if error is not None:
            raise error


def extract_parameter_filters(
    workspace_obj: FabricWorkspace, param_dict: dict
) -> tuple[Optional[str], Optional[str], Optional[list[Path]]]:
    """Extracts the item type, name, and path filters from the parameter dictionary, if present."""
    item_type = param_dict.get("item_type")
    item_name = param_dict.get("item_name")
    file_path = _resolve_filter_path(workspace_obj, param_dict.get("file_path"))

    return item_type, item_name, file_path


def _resolve_filter_path(
    workspace_obj: FabricWorkspace, file_path_filter: Union[str, list[str], None]
) -> Union[list[Path], None]:
    """
    Resolves a parameter ``file_path`` filter to concrete repository paths, memoizing the result.

    The resolved path set depends only on ``(repository_directory, file_path filter)``, both of which
    are invariant across every file processed in a single publish. Without memoization, a wildcard
    filter re-globs the entire repository once per file per parameter entry, producing super-linear
    (effectively quadratic) filesystem traversal on large repositories. Caching the result keyed on the
    filter makes the repository glob run once per unique filter instead.
    """
    cache = getattr(workspace_obj, "_parameter_filter_path_cache", None)
    cache_lock = getattr(workspace_obj, "_parameter_filter_path_cache_lock", None)

    # Fall back to direct resolution when a cache is unavailable (e.g. lightweight callers).
    if not isinstance(cache, dict):
        return process_input_path(workspace_obj.repository_directory, file_path_filter)

    # Build a hashable cache key from the filter (None, str, or list of str).
    cache_key = tuple(file_path_filter) if isinstance(file_path_filter, list) else file_path_filter

    if cache_lock is not None:
        with cache_lock:
            if cache_key in cache:
                return cache[cache_key]

    # Resolve outside the lock so concurrent threads resolving different filters don't serialize.
    resolved = process_input_path(workspace_obj.repository_directory, file_path_filter)

    if cache_lock is not None:
        with cache_lock:
            cache.setdefault(cache_key, resolved)
            return cache[cache_key]

    cache[cache_key] = resolved
    return resolved


def process_environment_key(environment: str, replace_value_dict: dict) -> dict:
    """Processes the replace_value dictionary to replace the '_ALL_' environment key with the target environment when present."""
    # If there's only one key, check if it's "_ALL_" (case insensitive) and replace it
    # Note: When other env keys are present with _ALL_, upstream parameter validation fails
    if len(replace_value_dict) == 1:
        key = next(iter(replace_value_dict))
        if key.lower() == "_all_":
            replace_value_dict[environment] = replace_value_dict.pop(key)

    return replace_value_dict


"""Functions to replace key values in JSON or YAML"""


def replace_key_value(
    workspace_obj: FabricWorkspace,
    param_dict: dict,
    content: str,
    env: str,
    is_yaml: bool = False,
    count_only: bool = False,
) -> tuple[str, int]:
    """A function to replace key values in a JSON or YAML using parameterization. It uses jsonpath_ng to find and replace values in the JSON.

    Args:
        workspace_obj: The FabricWorkspace object.
        param_dict: The parameter dictionary.
        content: the JSON/YAML content to be modified.
        env: The environment variable to be used for replacement.
        is_yaml: A boolean indicating if the content is YAML (default is False for JSON).
        count_only: When True, only count the matches and return the content unchanged.

    Returns:
        A tuple of the (possibly updated) content and the number of matches found for the target environment.
    """
    # Parse content to a dictionary based on format (YAML or JSON)
    if is_yaml:
        try:
            data = yaml.safe_load(content)
        except yaml.YAMLError as ye:
            raise ValueError(ye) from ye

        # Handle empty YAML files
        if data is None:
            return content, 0
    else:
        try:
            data = json.loads(content)
        except json.JSONDecodeError as jde:
            raise ValueError(jde) from jde

    # Extract the jsonpath expression from the find_key attribute of the param_dict
    jsonpath_expr = parse(param_dict["find_key"])
    replace_value_dict = process_environment_key(workspace_obj.environment, param_dict["replace_value"])
    if env not in replace_value_dict:
        return content, 0

    matches = jsonpath_expr.find(data)
    if count_only or not matches:
        return content, len(matches)

    replacement_made = False
    for match in matches:
        # If the env is present in the replace_value array perform the replacement
        if env in replace_value_dict:
            try:
                # Process the replace value to handle $items notation
                processed_value = replace_value_dict[env]
                if isinstance(processed_value, str):
                    processed_value = extract_replace_value(workspace_obj, processed_value)
                match.full_path.update(data, processed_value)
                replacement_made = True
                logger.debug(
                    f"Value: {match.value} found at path: {match.full_path} to be replaced with value: {processed_value}"
                )
            except Exception as match_e:
                raise ValueError(match_e) from match_e

    # Return the original content untouched when no replacement occurred
    if not replacement_made:
        return content, 0

    updated = yaml.dump(data, default_flow_style=False, allow_unicode=True) if is_yaml else json.dumps(data)
    return updated, len(matches)


"""Functions to replace parameter values in Semantic Model TMDL files"""

_TMDL_NAME_PATTERN = r"'(?:[^']|'')*'|[^'.\s][^'.]*"
_TMDL_PROPERTY_SEGMENT_REGEX = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_TMDL_DECLARATION_NAME_PATTERN = r"(?P<name>'(?:[^']|'')*'|[^'=\s][^'=]*?)"
_TMDL_EXPRESSION_DECLARATION_REGEX = re.compile(
    rf"^expression[ \t]+{_TMDL_DECLARATION_NAME_PATTERN}[ \t]*=(?P<rest>.*)$", re.IGNORECASE
)
_TMDL_DATASOURCE_DECLARATION_REGEX = re.compile(
    r"^dataSource[ \t]+(?P<name>'(?:[^']|'')*'|[^'\s][^']*?)[ \t]*$", re.IGNORECASE
)
_M_LITERAL_PATTERN = r'"(?:[^"]|"")*"|#[A-Za-z]+[ \t]*\([^()]*\)|[^\s\[\]"]+'
_M_PARAMETER_VALUE_REGEX = re.compile(rf"[ \t]*(?P<literal>{_M_LITERAL_PATTERN})[ \t]+meta[ \t]*\[", re.IGNORECASE)
_M_IS_PARAMETER_QUERY_REGEX = re.compile(r"\bIsParameterQuery[ \t]*=[ \t]*true\b", re.IGNORECASE)
_TMDL_NUMBER_REGEX = re.compile(r"[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?")


@dataclass
class TmdlFindKey:
    """A parsed TMDL ``find_key`` path (``expression.<Name>`` or ``dataSource.<Name>.<property>[.<property>...]``)."""

    kind: str
    name: str
    properties: list[str]


def _unquote_tmdl_name(name: str) -> str:
    """Removes TMDL single-quote delimiters from a name and unescapes doubled single quotes."""
    name = name.strip()
    if len(name) >= 2 and name.startswith("'") and name.endswith("'"):
        return name[1:-1].replace("''", "'")
    return name


def parse_tmdl_find_key(find_key: str) -> Optional[TmdlFindKey]:
    """
    Parses a TMDL ``find_key`` path used by key_value_replace.

    Supported formats:
        - ``expression.<Name>``
        - ``dataSource.<Name>.<property>[.<property>...]``

    Names may be single-quoted (e.g. ``expression.'Server Name'``) with ``''`` as an escaped quote.

    Returns:
        The parsed TmdlFindKey, or None when the value is not a valid TMDL path.
    """
    if not isinstance(find_key, str):
        return None

    match = re.match(
        rf"^(?P<kind>expression|dataSource)\.(?P<name>{_TMDL_NAME_PATTERN})(?P<rest>.*)$", find_key.strip()
    )
    if not match:
        return None

    kind = "expression" if match.group("kind") == "expression" else "dataSource"
    raw_name = match.group("name")
    name = _unquote_tmdl_name(raw_name)
    if not name.strip():
        return None

    rest = match.group("rest")
    if kind == "expression":
        return TmdlFindKey(kind, name, []) if rest == "" else None

    # dataSource keys require at least one property segment
    if not rest.startswith("."):
        return None
    properties = rest[1:].split(".")
    if not all(_TMDL_PROPERTY_SEGMENT_REGEX.fullmatch(segment) for segment in properties):
        return None

    return TmdlFindKey(kind, name, properties)


def _format_tmdl_value(new_value: object, current_literal: str, quote_bare_strings: bool) -> str:
    """
    Formats a replacement value for TMDL based on its type and the current literal.

    - A quoted current value always gets a quoted new value with ``"`` escaped as ``""``.
    - Booleans (lowercased), numbers, ``null`` and ``#...`` literals are written raw.
    - Other strings are quoted when ``quote_bare_strings`` is True (M expressions), otherwise written raw.
    """
    if isinstance(new_value, (dict, list)):
        msg = f"Unsupported replace_value type '{type(new_value).__name__}' for a TMDL find_key; use a scalar value"
        raise ValueError(msg)

    if new_value is None:
        text = "null"
    elif isinstance(new_value, bool):
        text = "true" if new_value else "false"
    else:
        text = str(new_value)

    if current_literal.startswith('"'):
        return '"' + text.replace('"', '""') + '"'

    if new_value is None or isinstance(new_value, (bool, int, float)):
        return text

    if text.lower() in ("true", "false", "null"):
        return text.lower()
    if text.startswith("#") or _TMDL_NUMBER_REGEX.fullmatch(text) or not quote_bare_strings:
        return text

    return '"' + text.replace('"', '""') + '"'


def _split_tmdl_lines(content: str) -> tuple[list[str], list[str]]:
    """Splits content on LF into line bodies and their line-ending suffixes (CR or empty) to preserve CRLF."""
    raw_lines = content.split("\n")
    bodies, endings = [], []
    for raw in raw_lines:
        if raw.endswith("\r"):
            bodies.append(raw[:-1])
            endings.append("\r")
        else:
            bodies.append(raw)
            endings.append("")
    return bodies, endings


def _join_tmdl_lines(bodies: list[str], endings: list[str]) -> str:
    """Rejoins line bodies and endings produced by _split_tmdl_lines."""
    return "\n".join(body + ending for body, ending in zip(bodies, endings, strict=False))


def _indent_width(line: str) -> int:
    """Returns the number of leading whitespace characters in a line."""
    return len(line) - len(line.lstrip(" \t"))


def _find_tmdl_expression_value(bodies: list[str], decl_index: int, rest_start: int) -> Optional[tuple[int, re.Match]]:
    """
    Locates the parameter literal of a TMDL expression declared on ``decl_index``.

    Handles values on the same line as the declaration, on the next (indented) line(s),
    and inside a triple-backtick block.

    Returns:
        A tuple of (line index, literal match) when the expression is a parameter query, otherwise None.
    """
    decl_line = bodies[decl_index]
    rest = decl_line[rest_start:]
    candidates: list[tuple[int, int]] = []

    stripped_rest = rest.strip()
    if stripped_rest and not stripped_rest.startswith("```"):
        # Value on the same line as the declaration
        candidates.append((decl_index, rest_start))
        body_end = decl_index + 1
    else:
        fenced = stripped_rest.startswith("```")
        if fenced and stripped_rest != "```":
            candidates.append((decl_index, rest_start + rest.index("```") + 3))

        body_indent = None
        body_end = decl_index + 1
        for index in range(decl_index + 1, len(bodies)):
            line = bodies[index]
            if fenced:
                if line.strip() == "```":
                    body_end = index
                    break
            elif line.strip():
                indent = _indent_width(line)
                if indent == 0:
                    break
                if body_indent is None:
                    body_indent = indent
                elif indent < body_indent:
                    break
            candidates.append((index, 0))
            body_end = index + 1

    for line_index, start in candidates:
        match = _M_PARAMETER_VALUE_REGEX.match(bodies[line_index], start)
        if not match:
            continue
        # The meta record follows the literal and may continue on subsequent body lines
        meta_text = bodies[line_index][match.end() - 1 :] + "\n" + "\n".join(bodies[line_index + 1 : body_end])
        meta_text = meta_text.split("]", 1)[0]
        if _M_IS_PARAMETER_QUERY_REGEX.search(meta_text):
            return line_index, match
        return None

    return None


def _replace_tmdl_expression(
    bodies: list[str], key: TmdlFindKey, new_value: object, count_only: bool, file_label: str
) -> int:
    """Replaces the literal of top-level parameter expressions named ``key.name``. Returns the match count."""
    count = 0
    for index, line in enumerate(bodies):
        decl = _TMDL_EXPRESSION_DECLARATION_REGEX.match(line)
        if not decl or _unquote_tmdl_name(decl.group("name")).lower() != key.name.lower():
            continue

        found = _find_tmdl_expression_value(bodies, index, decl.start("rest"))
        if found is None:
            logger.debug(
                f"TMDL expression '{key.name}' in {file_label} is not a parameter query (IsParameterQuery=true); skipping"
            )
            continue

        count += 1
        if count_only:
            continue

        line_index, match = found
        current = match.group("literal")
        formatted = _format_tmdl_value(new_value, current, quote_bare_strings=True)
        target = bodies[line_index]
        bodies[line_index] = target[: match.start("literal")] + formatted + target[match.end("literal") :]
        logger.debug(f"Replacing TMDL expression '{key.name}' value {current} with {formatted} in {file_label}")

    return count


def _direct_children(bodies: list[str], start: int, end: int, parent_indent: int) -> list[tuple[int, int]]:
    """Returns (line index, indent) for the direct child lines of a TMDL block spanning ``bodies[start:end]``."""
    child_indents = [_indent_width(bodies[i]) for i in range(start, end) if bodies[i].strip()]
    direct_indent = min((indent for indent in child_indents if indent > parent_indent), default=None)
    if direct_indent is None:
        return []
    return [
        (i, direct_indent) for i in range(start, end) if bodies[i].strip() and _indent_width(bodies[i]) == direct_indent
    ]


def _replace_tmdl_datasource(
    bodies: list[str], key: TmdlFindKey, new_value: object, count_only: bool, file_label: str
) -> int:
    """Replaces a scalar property value under a top-level ``dataSource`` declaration. Returns the match count."""
    count = 0
    for index, line in enumerate(bodies):
        decl = _TMDL_DATASOURCE_DECLARATION_REGEX.match(line)
        if not decl or _unquote_tmdl_name(decl.group("name")).lower() != key.name.lower():
            continue

        # Scope of the dataSource block: following lines until the next top-level declaration
        scope_end = index + 1
        while scope_end < len(bodies) and (not bodies[scope_end].strip() or _indent_width(bodies[scope_end]) > 0):
            scope_end += 1
        scopes = [(index + 1, scope_end, 0)]

        # Walk nested property blocks for all but the final segment
        for segment in key.properties[:-1]:
            segment_regex = re.compile(rf"[ \t]+{re.escape(segment)}[ \t]*:?[ \t]*", re.IGNORECASE)
            next_scopes = []
            for start, end, parent_indent in scopes:
                for child, child_indent in _direct_children(bodies, start, end, parent_indent):
                    if segment_regex.fullmatch(bodies[child]):
                        child_end = child + 1
                        while child_end < end and (
                            not bodies[child_end].strip() or _indent_width(bodies[child_end]) > child_indent
                        ):
                            child_end += 1
                        next_scopes.append((child + 1, child_end, child_indent))
            scopes = next_scopes

        prop_regex = re.compile(
            rf"^[ \t]+{re.escape(key.properties[-1])}[ \t]*:[ \t]*(?P<value>\S(?:.*\S)?)[ \t]*$", re.IGNORECASE
        )
        for start, end, parent_indent in scopes:
            for child, _ in _direct_children(bodies, start, end, parent_indent):
                child_line = bodies[child]
                prop_match = prop_regex.match(child_line)
                if not prop_match:
                    continue
                count += 1
                if count_only:
                    continue
                current = prop_match.group("value")
                formatted = _format_tmdl_value(new_value, current, quote_bare_strings=False)
                bodies[child] = (
                    child_line[: prop_match.start("value")] + formatted + child_line[prop_match.end("value") :]
                )
                logger.debug(
                    f"Replacing TMDL dataSource '{key.name}' property '{'.'.join(key.properties)}' in {file_label}"
                )

    return count


def replace_key_value_tmdl(
    workspace_obj: FabricWorkspace,
    param_dict: dict,
    content: str,
    env: str,
    count_only: bool = False,
    file_label: str = "TMDL file",
) -> tuple[str, int]:
    """
    Replaces Semantic Model parameter values in TMDL content using a TMDL ``find_key`` path.

    Only the matched literal is changed; every other line (including line endings) is preserved byte-for-byte.

    Args:
        workspace_obj: The FabricWorkspace object.
        param_dict: The key_value_replace parameter dictionary.
        content: The TMDL file content.
        env: The target environment.
        count_only: When True, only count the matches and return the content unchanged.
        file_label: A label for the file used in log messages.

    Returns:
        A tuple of the (possibly updated) content and the number of matches found for the target environment.
    """
    key = parse_tmdl_find_key(param_dict.get("find_key"))
    if key is None:
        return content, 0

    replace_value_dict = process_environment_key(workspace_obj.environment, param_dict["replace_value"])
    if env not in replace_value_dict:
        return content, 0

    new_value = None
    if not count_only:
        new_value = replace_value_dict[env]
        if isinstance(new_value, str):
            new_value = extract_replace_value(workspace_obj, new_value)

    # Set aside a UTF-8 BOM so top-level declarations on the first line are matched
    bom = "\ufeff" if content.startswith("\ufeff") else ""
    bodies, endings = _split_tmdl_lines(content[len(bom) :])
    replacer = _replace_tmdl_expression if key.kind == "expression" else _replace_tmdl_datasource
    count = replacer(bodies, key, new_value, count_only, file_label)

    if count_only or count == 0:
        return content, count

    return bom + _join_tmdl_lines(bodies, endings), count


def apply_key_value_replace(
    workspace_obj: FabricWorkspace,
    param_dict: dict,
    content: str,
    file_path: Path,
    count_only: bool = False,
) -> tuple[str, Optional[int]]:
    """Route a key_value_replace entry to the content handler matching its key and file format."""
    file_suffix = Path(file_path).suffix.lower()
    find_key = param_dict.get("find_key")
    is_jsonpath = isinstance(find_key, str) and find_key.strip().startswith("$")

    if file_suffix == ".tmdl":
        if is_jsonpath:
            return content, None
        return replace_key_value_tmdl(
            workspace_obj,
            param_dict,
            content,
            workspace_obj.environment,
            count_only=count_only,
            file_label=str(file_path),
        )

    if not is_jsonpath:
        return content, None

    if check_valid_json_content(content):
        return replace_key_value(workspace_obj, param_dict, content, workspace_obj.environment, count_only=count_only)

    if file_suffix in constants.YAML_FILE_EXTENSIONS and check_valid_yaml_content(content):
        return replace_key_value(
            workspace_obj,
            param_dict,
            content,
            workspace_obj.environment,
            is_yaml=True,
            count_only=count_only,
        )

    return content, None


def check_key_value_match_policy(workspace_obj: FabricWorkspace, item_obj: Item, files: list) -> None:
    """Enforce each key_value_replace match_policy across the applicable files of an item."""
    entries = workspace_obj.environment_parameter.get("key_value_replace") or []
    if not isinstance(entries, list):
        return

    multiple_entries = len(entries) > 1
    for entry_num, parameter_dict in enumerate(entries, start=1):
        replace_value = parameter_dict.get("replace_value")
        if not isinstance(replace_value, dict):
            continue
        if workspace_obj.environment not in process_environment_key(workspace_obj.environment, dict(replace_value)):
            continue

        input_type, input_name, input_path = extract_parameter_filters(workspace_obj, parameter_dict)
        in_scope = False
        matched_files: list[tuple[str, int]] = []
        for file in files:
            if not check_replacement(input_type, input_name, input_path, item_obj.type, item_obj.name, file.file_path):
                continue
            _, count = apply_key_value_replace(
                workspace_obj, parameter_dict, file.contents, file.file_path, count_only=True
            )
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


def replace_variables_in_parameter_file(raw_file: str) -> str:
    """
    A function to replace tokens in the parameter.yml file with environment variables.

    Args:
        raw_file: The parameter.yml file content as a string.
    """
    if "enable_environment_variable_replacement" in constants.FEATURE_FLAG:
        # Replace each complete $ENV: token independently
        def replace_environment_variable(match: re.Match) -> str:
            var_name = match.group(1)
            # Preserve tokens whose OS environment variable is not set
            if var_name not in os.environ:
                logger.debug(f"Environment variable '{var_name}' is not set; keeping '{match.group(0)}'")
                return match.group(0)

            # Look up the plain variable name without the $ENV: prefix
            var_value = os.environ[var_name]
            logger.debug(f"Replaced {match.group(0)} with {var_value} in the parameter file")
            return var_value

        # Match the exact, case-sensitive in-file token prefix
        pattern = rf"{re.escape(constants.ENVIRONMENT_VARIABLE_PREFIX)}(\w+)"
        return re.sub(pattern, replace_environment_variable, raw_file)

    return raw_file


"""Functions to validate the parameter file"""


def validate_parameter_file(
    repository_directory: str,
    item_type_in_scope: Optional[list] = None,
    environment: str = "N/A",
    parameter_file_name: str = "parameter.yml",
    parameter_file_path: Optional[str] = None,
) -> bool:
    """
    A wrapper function that validates a parameter.yml file, using
    the Parameter class.

    Args:
        repository_directory: The directory containing the items and parameter.yml file.
        item_type_in_scope: A list of item types to validate. If omitted, defaults to all supported item types.
        environment: The target environment.
        parameter_file_name: The name of the parameter file, default is "parameter.yml".
        parameter_file_path: The path to the parameter file, if different from the default.
    """
    from fabric_cicd._common._validate_input import (
        validate_environment,
        validate_item_type_in_scope,
        validate_repository_directory,
    )

    # Import the Parameter class here to avoid circular imports
    from fabric_cicd._parameter._parameter import Parameter

    # Initialize the Parameter object with the validated inputs
    parameter_obj = Parameter(
        repository_directory=validate_repository_directory(repository_directory),
        item_type_in_scope=validate_item_type_in_scope(item_type_in_scope),
        environment=validate_environment(environment),
        parameter_file_name=parameter_file_name,
        parameter_file_path=parameter_file_path,
    )
    # Validate with _validate_parameter_file() method
    return parameter_obj._validate_parameter_file()


def is_valid_structure(param_dict: dict, param_name: Optional[str] = None) -> bool:
    """
    Checks the parameter dictionary structure and determines if it
    contains the valid structure (i.e. a list of values when indexed by the key,
    or the new dict format for semantic_model_binding).

    Args:
        param_dict: The parameter dictionary to check.
        param_name: The name of the parameter to check, if specified.
    """
    # Check the structure of the specified parameter
    if param_name:
        # Special case for semantic_model_binding - can be list (legacy) or dict (new)
        if param_name == "semantic_model_binding":
            is_valid, _ = _check_semantic_model_binding_structure(param_dict.get(param_name))
            return is_valid
        return _check_parameter_structure(param_dict.get(param_name))

    # Get only parameters that exist in param_dict
    existing_params = [name for name in constants.PARAM_NAMES if name in param_dict]

    # If no parameters found, return False
    if not existing_params:
        return False

    # Check all existing parameters have valid structure
    for name in existing_params:
        # Special case for semantic_model_binding
        if name == "semantic_model_binding":
            is_valid, _ = _check_semantic_model_binding_structure(param_dict.get(name))
            if not is_valid:
                return False
        elif not _check_parameter_structure(param_dict.get(name)):
            return False

    return True


def _check_parameter_structure(param_value: any) -> bool:
    """Checks the structure of a parameter value"""
    return isinstance(param_value, list)


def _check_semantic_model_binding_structure(param_value: any) -> tuple[bool, bool]:
    """
    Checks the structure of semantic_model_binding parameter value.
    Supports both legacy (list) and new (dict with 'default' or 'models') formats.
    """
    # Legacy format: list
    if isinstance(param_value, list):
        return (True, False)

    # New format: dict with at least 'default' or 'models'
    if isinstance(param_value, dict):
        has_default = "default" in param_value
        has_models = "models" in param_value
        is_valid = has_default or has_models
        return (is_valid, True)

    return (False, False)


"""Functions to process and validate file paths from the optional filter"""


def process_input_path(
    repository_directory: Path, input_path: Union[str, list[str], None], validation_flag: bool = False
) -> Union[list[Path], None]:
    """
    Processes the input_path value according to its type. Supports both
    regular paths and wildcard paths, including mixed lists.

    Args:
        repository_directory: The directory of the repository.
        input_path: The input path value to process (None, a string, or list of strings).
        validation_flag: Flag to indicate the context of the function call to set the logging type.
    """
    # Set the logging function based on validation_flag
    log_func = logger.error if validation_flag else logger.debug

    # Return None for None or empty input
    if not input_path:
        return None

    # Use a set to avoid duplicate paths
    valid_paths = set()

    # Standardize to list for consistent processing
    paths_to_process = [input_path] if isinstance(input_path, str) else input_path

    for path in paths_to_process:
        # Process path based on whether it contains wildcard characters
        has_wildcard = False
        try:
            has_wildcard = glob.has_magic(path)
        except Exception as e:
            log_func(f"Error checking for wildcard in path '{path}': {e}")
            continue

        if has_wildcard:
            _process_wildcard_path(path, repository_directory, valid_paths, log_func)
        else:
            _process_regular_path(path, repository_directory, valid_paths, log_func)

    return list(valid_paths)


def _process_regular_path(
    path: str, repository_directory: Path, valid_paths: set[Path], log_func: logging.Logger
) -> None:
    """Process a regular (non-wildcard) path and add to valid_paths if valid."""
    # Normalize path for consistent handling
    normalized_path = Path(path.lstrip("/\\"))

    # Set the path type based on whether it is absolute or relative
    path_type = "Relative" if not normalized_path.is_absolute() else "Absolute"

    # Validate the path and add to set if valid
    valid_path = _resolve_file_path(normalized_path, repository_directory, path_type, log_func)
    if valid_path:
        valid_paths.add(valid_path)


def _process_wildcard_path(
    path: str, repository_directory: Path, valid_paths: set[Path], log_func: logging.Logger
) -> None:
    """Process a wildcard path and add matching files to valid_paths if valid."""
    search_pattern = _set_wildcard_path_pattern(path, repository_directory, log_func)

    if not search_pattern:
        return

    # Track if matches are found
    initial_paths_count = len(valid_paths)

    # Get all matching files that exist
    try:
        for matched_path in [p for p in repository_directory.glob(search_pattern) if p.is_file()]:
            # Validate path and add to set if valid
            valid_path = _resolve_file_path(matched_path, repository_directory, "Wildcard", log_func)
            if valid_path:
                valid_paths.add(valid_path)

        # Only log if matches were not found
        if len(valid_paths) == initial_paths_count:
            log_func(f"Wildcard path '{path}' did not match any files")

    except Exception as e:
        log_func(f"Error processing wildcard pattern '{search_pattern}': {e}")


def _set_wildcard_path_pattern(wildcard_path: str, repository_directory: Path, log_func: logging.Logger) -> str:
    """Determine the glob search pattern for a wildcard path."""
    normalized_wildcard_path = wildcard_path.replace("\\", "/")

    # Step 1: Validate wildcard pattern syntax
    if not _validate_wildcard_syntax(normalized_wildcard_path, log_func):
        return ""

    # Step 2: Determine search pattern based on path type
    if normalized_wildcard_path.startswith("**/"):
        logger.debug("Recursive wildcard path detected")
        return f"**/{normalized_wildcard_path[3:]}"

    if Path(normalized_wildcard_path).is_absolute():
        logger.debug("Absolute wildcard path detected")
        try:
            # Check if the path is within the repository
            rel_path = Path(normalized_wildcard_path).relative_to(repository_directory)
            return str(rel_path)
        except ValueError:
            log_func(f"Invalid absolute wildcard path. '{wildcard_path}' is outside the repository directory")
            return ""
    else:
        logger.debug("Non-recursive and non-absolute wildcard path detected")
        return normalized_wildcard_path


def _resolve_file_path(
    input_path: Path, repository_directory: Path, path_type: str, log_func: logging.Logger
) -> Optional[Path]:
    """
    Validates that a path exists, is a file, and is within the repository directory.
    Returns the resolved absolute path if valid, None otherwise.
    """
    try:
        resolved_repository_directory = repository_directory.resolve()

        # Step 1: Resolve the input path based on its type
        if path_type == "Relative":
            resolved_path = (resolved_repository_directory / input_path).resolve()
            logger.debug(f"{path_type} path '{input_path}' resolved as '{resolved_path}'")
        else:
            resolved_path = input_path.resolve()

        # Step 2: Check if the path is within the repository directory
        try:
            _ = resolved_path.relative_to(resolved_repository_directory)
        except ValueError:
            log_func(f"{path_type} path '{input_path}' is outside the repository directory")
            return None

        # Step 3: For non-wildcard paths, check existence and file type
        if path_type != "Wildcard":
            # Check path existence
            if not resolved_path.exists():
                log_func(f"{path_type} path '{input_path}' does not exist")
                return None

            # Check file validation
            if not resolved_path.is_file():
                log_func(f"{path_type} path '{input_path}' is not a file")
                return None

        logger.debug(f"Path '{resolved_path}' is valid and within the repository directory")
        return resolved_path

    except Exception as e:
        log_func(f"Error validating {path_type.lower()} path '{input_path}': {e}")
        return None


def _validate_wildcard_syntax(pattern: str, log_func: logging.Logger) -> bool:
    """Validates wildcard pattern syntax before using glob."""
    # Check for empty or whitespace-only patterns
    if not pattern or pattern.isspace():
        log_func("Wildcard pattern is empty")
        return False

    # Check for problematic absolute paths with recursive patterns
    if pattern.startswith("/") and pattern[1:].startswith("**/"):
        log_func(f"Absolute path with recursive pattern is not allowed: '{pattern}'")
        return False

    # Handle Windows-style absolute paths with recursive patterns
    if re.match(r"^[a-zA-Z]:\\", pattern) and "**\\" in pattern:
        log_func(f"Absolute path with recursive pattern is not allowed: '{pattern}'")
        return False

    # Apply standard validations from constants
    for validation in constants.WILDCARD_PATH_VALIDATIONS:
        if validation["check"](pattern):
            log_func(validation["message"](pattern))
            return False

    # Validate proper nesting of brackets and braces
    if not _validate_nested_brackets_braces(pattern, log_func):
        return False

    # Validate character classes (bracket expressions)
    for section in re.findall(r"\[(.*?)\]", pattern):
        if not section or section.startswith("]") or section.startswith("-") or "--" in section:
            log_func(f"Invalid character class in pattern: '{pattern}'")
            return False

    # Validate brace expansions
    try:
        for section in re.findall(r"\{(.*?)\}", pattern):
            if (
                not section  # Empty braces
                or "," not in section  # No comma separator
                or section.startswith(",")  # Starts with comma
                or section.endswith(",")  # Ends with comma
                or ",," in section
            ):  # Adjacent commas
                log_func(f"Invalid brace expansion in pattern: '{pattern}'")
                return False

    except Exception as e:
        log_func(f"Error validating brace content in pattern '{pattern}': {e}")
        return False

    # Check for path traversal sequences
    pattern_lower = pattern.lower()
    traversal_patterns = [
        "../",
        ".." + os.sep,
        ".." + os.altsep if os.altsep else "",
        "..%2F",
        "..%5C",
        "..%2f",
        "..%5c",
    ]

    for traversal in traversal_patterns:
        if traversal and traversal in pattern_lower:
            log_func(f"Path traversal sequences not allowed: '{pattern}'")
            return False

    return True


def _validate_nested_brackets_braces(pattern: str, log_func: logging.Logger) -> bool:
    """Validates proper nesting of brackets and braces in a wildcard pattern."""
    stack = []

    for pos, char in enumerate(pattern):
        if char in "[{":
            stack.append(char)
        elif char in "]}":
            # Check if stack is empty (closing without opening)
            if not stack:
                log_func(f"Unmatched closing '{char}' at position {pos} in pattern: '{pattern}'")
                return False

            # Check for proper matching
            last_open = stack.pop()
            if (char == "]" and last_open != "[") or (char == "}" and last_open != "{"):
                log_func(f"Mismatched bracket/brace pair '{last_open}{char}' at position {pos} in pattern: '{pattern}'")
                return False

    # Check if all brackets and braces were closed
    if stack:
        log_func(f"Unclosed bracket(s) or brace(s) in pattern: '{pattern}'")
        return False

    return True


"""Functions to determine replacement based on optional filters"""


def check_replacement(
    input_type: Union[str, list[str], None],
    input_name: Union[str, list[str], None],
    input_path: Union[list[Path], None],
    item_type: str,
    item_name: str,
    file_path: Path,
) -> bool:
    """
    Determines whether a find and replace is applied or not based on the provided optional filters.

    Args:
        input_type: The input item_type value to check.
        input_name: The input item_name value to check.
        input_path: The input file_path value to check.
        item_type: The item_type value to compare with.
        item_name: The item_name value to compare with.
        file_path: The file_path value to compare with.
    """
    # No optional parameters found
    if input_type is None and input_name is None and input_path is None:
        logger.debug("No optional filters found. Find and replace applied in this repository file")
        return True

    # Otherwise, find matches for the optional parameters
    item_type_match = _find_match(input_type, item_type)
    item_name_match = _find_match(input_name, item_name)
    file_path_match = _find_match(input_path, file_path)

    if item_type_match and item_name_match and file_path_match:
        if input_type:
            logger.debug(f"Item type match found: {item_type_match}")
        if input_name:
            logger.debug(f"Item name match found: {item_name_match}")
        if input_path:
            logger.debug(f"File path match found: {file_path_match}")

        # Optional filters match found. Find and replace applied in this repository file
        return True

    # Optional filters match not found. Find and replace skipped for this repository file
    return False


def _find_match(
    param_value: Union[str, list, None],
    compare_value: Union[str, Path],
) -> bool:
    """
    Checks for a match between the parameter value and
    the compare value based on parameter value type.

    Args:
        param_value: The parameter value to compare (can be a string, list, Path, or None type).
        compare_value: The value to compare with.
    """
    # If no parameter value, checking for matches is not required
    if param_value is None:
        return True

    # Otherwise, check for matches based on the parameter value type
    if isinstance(param_value, list):
        match_condition = any(compare_value == value for value in param_value)
    elif isinstance(param_value, (str, Path)):
        match_condition = compare_value == param_value
    else:
        match_condition = False

    return match_condition
