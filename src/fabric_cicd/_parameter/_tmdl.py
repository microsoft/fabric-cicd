# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""TMDL parsing and parameter replacement helpers for Semantic Models."""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from typing import TYPE_CHECKING, Optional

if TYPE_CHECKING:
    from fabric_cicd import FabricWorkspace

logger = logging.getLogger(__name__)

# TMDL syntax patterns
_TMDL_NAME_PATTERN = r"'(?:[^']|'')*'|[^'.\s][^'.]*"
_TMDL_FIND_KEY_REGEX = re.compile(rf"^(?P<kind>expression|dataSource)\.(?P<name>{_TMDL_NAME_PATTERN})(?P<rest>.*)$")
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
    """A parsed TMDL ``find_key`` path.

    Attributes:
        kind: TMDL object kind: ``expression`` or ``dataSource``.
        name: Unquoted object name, with escaped single quotes unescaped.
        properties: Data-source property path segments; empty for expressions.
    """

    kind: str
    name: str
    properties: list[str]


# Find-key parsing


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
    # Capture the object kind and name; validate any remaining path suffix below
    match = _TMDL_FIND_KEY_REGEX.match(find_key.strip())
    if not match:
        return None

    kind = "expression" if match.group("kind") == "expression" else "dataSource"
    name = _unquote_tmdl_name(match.group("name"))
    if not name.strip():
        return None

    rest = match.group("rest")
    # Expressions are terminal paths; only data sources can have property segments
    if kind == "expression":
        return TmdlFindKey(kind, name, []) if rest == "" else None

    # dataSource keys require at least one property segment
    if not rest.startswith("."):
        return None
    properties = rest[1:].split(".")
    if not all(_TMDL_PROPERTY_SEGMENT_REGEX.fullmatch(segment) for segment in properties):
        return None

    return TmdlFindKey(kind, name, properties)


# Format replacement literals and preserve original line endings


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
    """Returns the number of leading whitespace characters in a TMDL line."""
    return len(line) - len(line.lstrip(" \t"))


# Expression parameter handling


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
        # Multiline expressions end at the closing fence or the next dedented declaration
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


# Data-source property handling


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


# Parameter replacement entry point


def replace_key_value_tmdl(
    workspace_obj: FabricWorkspace,
    param_dict: dict,
    content: str,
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
        count_only: When True, only count the matches and return the content unchanged.
        file_label: A label for the file used in log messages.

    Returns:
        A tuple of the (possibly updated) content and the match count for the target environment.
    """
    from fabric_cicd._parameter._utils import extract_replace_value, process_environment_key

    key = parse_tmdl_find_key(param_dict.get("find_key"))
    if key is None:
        return content, 0

    replace_value_dict = process_environment_key(workspace_obj.environment, param_dict["replace_value"])
    if workspace_obj.environment not in replace_value_dict:
        return content, 0

    new_value = None
    if not count_only:
        # Counting only must not resolve dynamic values or prepare a replacement
        new_value = replace_value_dict[workspace_obj.environment]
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
