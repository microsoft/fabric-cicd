# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""TMDL parsing and parameter replacement helpers for Semantic Models."""

from __future__ import annotations

import json
import logging
import math
import re
from collections.abc import Callable
from dataclasses import dataclass
from functools import cache
from typing import TYPE_CHECKING, Optional

from fabric_cicd._common._exceptions import ParameterFileError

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
    rf"^dataSource[ \t]+{_TMDL_DECLARATION_NAME_PATTERN}(?:[ \t]*=[ \t]*(?:provider|structured))?[ \t]*$",
    re.IGNORECASE,
)
_M_QUOTED_TEXT_REGEX = re.compile(r'"(?:[^"\r\n]|"")*"')
_M_CALL_LITERAL_OPEN_REGEX = re.compile(r"#[A-Za-z]+[ \t]*\(")
_M_BARE_TOKEN_REGEX = re.compile(r'[^\s\[\]"()]+')
_M_META_START_REGEX = re.compile(r"meta\s*\[", re.IGNORECASE)
_M_IS_PARAMETER_QUERY_REGEX = re.compile(r"\s*IsParameterQuery\s*=\s*true\s*", re.IGNORECASE)
_M_META_TOKEN_REGEX = re.compile(r'"(?:[^"]|"")*"|//[^\n]*|/\*[\s\S]*?\*/|[\[\](){},]')
_M_INTRINSIC_CALL_NAMES = ("date", "datetime", "datetimezone", "time", "duration", "binary", "table")
# A fence opens only on an assignment line: an optional keyword, a (quoted) name, then "= ```".
# Description lines ("///") and other text that merely ends with "= ```" never open a fence.
_TMDL_ASSIGNMENT_PREFIX = r"^[ \t]*(?:[A-Za-z]+[ \t]+)?(?:'(?:[^']|'')*'|[^\s'=/][^\s=]*)[ \t]*="
_TMDL_FENCE_OPEN_REGEX = re.compile(rf"{_TMDL_ASSIGNMENT_PREFIX}[ \t]*```[ \t]*$")
# An assignment with an empty right-hand side is followed by an indented multi-line expression body
_TMDL_MULTILINE_ASSIGNMENT_REGEX = re.compile(rf"{_TMDL_ASSIGNMENT_PREFIX}[ \t]*$")
_TMDL_NUMBER_REGEX = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]+)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?")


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


def _scalar_text(new_value: object) -> str:
    """Converts a scalar replace_value to text; booleans and None use TMDL/M keywords."""
    if isinstance(new_value, (dict, list)):
        msg = f"Unsupported replace_value type '{type(new_value).__name__}' for a TMDL find_key; use a scalar value"
        raise ValueError(msg)
    if new_value is None:
        return "null"
    if isinstance(new_value, bool):
        return "true" if new_value else "false"
    return str(new_value)


def _scan_m_call_literal(text: str, pos: int) -> Optional[int]:
    """Returns the end of a single-line ``#name(...)`` literal at ``pos`` with balanced parentheses, or None."""
    opening = _M_CALL_LITERAL_OPEN_REGEX.match(text, pos)
    if not opening:
        return None
    depth = 1
    index = opening.end()
    while index < len(text):
        char = text[index]
        if char in "\r\n":
            return None
        if char == '"':
            quoted = _M_QUOTED_TEXT_REGEX.match(text, index)
            if not quoted:
                return None
            index = quoted.end()
            continue
        if text.startswith("//", index):
            return None
        if text.startswith("/*", index):
            end = text.find("*/", index + 2)
            if end == -1 or "\n" in text[index:end] or "\r" in text[index:end]:
                return None
            index = end + 2
            continue
        if char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
            if depth == 0:
                return index + 1
        index += 1
    return None


def _scan_m_literals(text: str, pos: int) -> list[int]:
    """Returns candidate end positions of the M parameter literal starting at ``pos``, most specific first."""
    if text.startswith('"', pos):
        quoted = _M_QUOTED_TEXT_REGEX.match(text, pos)
        return [quoted.end()] if quoted else []
    ends = []
    call_end = _scan_m_call_literal(text, pos)
    if call_end is not None:
        ends.append(call_end)
    bare = _M_BARE_TOKEN_REGEX.match(text, pos)
    if bare:
        bare_end = bare.end()
        for marker in ("//", "/*"):
            comment = text.find(marker, pos, bare_end)
            if comment != -1:
                bare_end = min(bare_end, comment)
        if bare_end > pos and bare_end not in ends:
            ends.append(bare_end)
    return ends


def _skip_m_trivia(text: str, pos: int) -> Optional[int]:
    """Skip M whitespace and comments, retaining offsets into the original text."""
    while pos < len(text):
        if text[pos].isspace():
            pos += 1
        elif text.startswith("//", pos):
            end = text.find("\n", pos + 2)
            pos = len(text) if end == -1 else end + 1
        elif text.startswith("/*", pos):
            end = text.find("*/", pos + 2)
            if end == -1:
                return None
            pos = end + 2
        else:
            break
    return pos


def _match_m_parameter_value(body: str) -> Optional[tuple[int, int, int]]:
    """Matches ``<literal> meta [`` at the start of ``body``. Returns literal start/end and the meta-record start."""
    start = _skip_m_trivia(body, 0)
    if start is None:
        return None
    for end in _scan_m_literals(body, start):
        meta_start = _skip_m_trivia(body, end)
        if meta_start is None or meta_start == end:
            continue
        meta = _M_META_START_REGEX.match(body, meta_start)
        if meta:
            return start, end, meta.end()
    return None


def _is_raw_m_literal(text: str) -> bool:
    """True if ``text`` is a supported unquoted M literal that the reader recognizes as a whole literal."""
    if text.lower() in ("true", "false", "null") or _TMDL_NUMBER_REGEX.fullmatch(text):
        return True
    opening = _M_CALL_LITERAL_OPEN_REGEX.match(text)
    if not opening or text[1 : opening.end() - 1].rstrip(" \t") not in _M_INTRINSIC_CALL_NAMES:
        return False
    return _scan_m_call_literal(text, 0) == len(text)


def _format_m_value(new_value: object, current_literal: str) -> str:
    """
    Formats a replacement value for an M expression literal.

    - Quoted M text escapes ``#(``, quotes, carriage returns, line feeds, and tabs.
    - Booleans (lowercased), numbers, ``null`` and M intrinsic literals such as ``#date(...)`` are written raw,
      but only when the whole value is a single literal that can be read back by a later rule.
    - Other strings are written as quoted M text.
    """
    text = _scalar_text(new_value)

    if current_literal.startswith('"'):
        return _quote_m_text(text)

    if isinstance(new_value, float) and not math.isfinite(new_value):
        msg = "Non-finite numbers are not supported for unquoted TMDL expression values"
        raise ValueError(msg)

    if new_value is None or isinstance(new_value, (bool, int, float)):
        return text

    if _is_raw_m_literal(text):
        return text.lower() if text.lower() in ("true", "false", "null") else text

    return _quote_m_text(text)


def _format_datasource_value(new_value: object, current_literal: str) -> str:
    """
    Formats a replacement value for a dataSource property, preserving the current quoting style.

    Strings are written verbatim (no case changes or M escaping); quoted values only double embedded quotes.
    Values with leading or trailing whitespace are always quoted, because TMDL trims unquoted values.
    Actual booleans and None are written as ``true``/``false``/``null``; numbers use their string form.
    Line breaks are rejected because TMDL scalar properties must stay on one line.
    """
    text = _scalar_text(new_value)
    if "\r" in text or "\n" in text:
        msg = "TMDL dataSource property values cannot contain line breaks"
        raise ValueError(msg)

    if current_literal.startswith('"') or not text or text.startswith('"') or text != text.strip():
        return '"' + text.replace('"', '""') + '"'

    return text


def _quote_m_text(text: str) -> str:
    """Escape M text-literal metacharacters and line controls before adding delimiters."""
    text = text.replace("#(", "#(#)(")
    text = text.replace('"', '""')
    text = text.replace("\r", "#(cr)").replace("\n", "#(lf)").replace("\t", "#(tab)")
    return f'"{text}"'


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


def _multiline_body_end(bodies: list[str], decl_index: int) -> int:
    """Returns the end of the indented expression body after an assignment with an empty right-hand side."""
    decl_indent = _indent_width(bodies[decl_index])
    body_indent = None
    index = decl_index + 1
    while index < len(bodies):
        line = bodies[index]
        if line.strip():
            indent = _indent_width(line)
            if body_indent is None:
                if indent <= decl_indent:
                    break
                body_indent = indent
            elif indent < body_indent:
                break
        index += 1
    return index


def _fenced_body_lines(bodies: list[str]) -> set[int]:
    """
    Returns the line indexes inside expression bodies, which never contain declarations or fence openers.

    Covers triple-backtick bodies and indented multi-line bodies that follow an assignment ending in ``=``.
    """
    fenced: set[int] = set()
    index = 0
    while index < len(bodies):
        if _TMDL_FENCE_OPEN_REGEX.match(bodies[index]):
            index += 1
            while index < len(bodies) and bodies[index].strip() != "```":
                fenced.add(index)
                index += 1
            if index < len(bodies):
                fenced.add(index)
        elif _TMDL_MULTILINE_ASSIGNMENT_REGEX.match(bodies[index]):
            body_end = _multiline_body_end(bodies, index)
            fenced.update(range(index + 1, body_end))
            index = body_end
            continue
        index += 1
    return fenced


# Expression parameter handling


def _is_parameter_query(meta: str) -> bool:
    """Check for the parameter marker in a top-level field of the M metadata record, ignoring comments."""
    depth = 0
    field_parts: list[str] = []
    cursor = 0
    is_parameter = False
    for token in _M_META_TOKEN_REGEX.finditer(meta):
        symbol = token.group()
        if symbol.startswith(("//", "/*")):
            field_parts.append(meta[cursor : token.start()] + " ")
            cursor = token.end()
        elif depth == 0 and symbol in (",", "]"):
            field = "".join(field_parts) + meta[cursor : token.start()]
            is_parameter |= _M_IS_PARAMETER_QUERY_REGEX.fullmatch(field) is not None
            if symbol == "]":
                return is_parameter
            field_parts = []
            cursor = token.end()
        elif symbol in ("[", "(", "{"):
            depth += 1
        elif symbol in ("]", ")", "}"):
            depth -= 1
    return False


def _find_tmdl_expression_value(bodies: list[str], decl_index: int, rest_start: int) -> Optional[tuple[int, int, int]]:
    """
    Locates the parameter literal of a TMDL expression declared on ``decl_index``.

    Handles values on the same line as the declaration, on the next (indented) line(s),
    and inside a triple-backtick block.

    Returns:
        The line index and literal start and end columns, or None for other expressions.
    """
    rest = bodies[decl_index][rest_start:].strip()
    line_index, column = decl_index, rest_start
    body_end = decl_index + 1
    fenced = rest == "```"
    if rest and not fenced:
        inline_match = _match_m_parameter_value(rest)
        if inline_match and not _is_parameter_query(rest[inline_match[2] :]):
            return None
    if not rest or fenced:
        line_index, column = body_end, 0
    body_indent = None
    for index in range(decl_index + 1, len(bodies)):
        line = bodies[index]
        if fenced:
            if line.strip() == "```":
                break
        elif line.strip():
            indent = _indent_width(line)
            if indent == 0:
                break
            if body_indent is None:
                body_indent = indent
            elif indent < body_indent:
                break
        body_end = index + 1

    if line_index >= body_end:
        return None
    body = "\n".join([bodies[line_index][column:], *bodies[line_index + 1 : body_end]])
    match = _match_m_parameter_value(body)
    if match and _is_parameter_query(body[match[2] :]):
        preceding = body[: match[0]]
        line_offset = preceding.count("\n")
        start = match[0] - preceding.rfind("\n") - 1 if line_offset else column + match[0]
        return line_index + line_offset, start, start + match[1] - match[0]
    return None


def _replace_tmdl_expression(
    bodies: list[str], key: TmdlFindKey, resolve_value: Callable[[], object], file_label: str
) -> int:
    """Replaces the literal of top-level parameter expressions named ``key.name``. Returns the match count."""
    count = 0
    fenced = _fenced_body_lines(bodies)
    for index, line in enumerate(bodies):
        if index in fenced:
            continue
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
        line_index, start, end = found
        target = bodies[line_index]
        current = target[start:end]
        formatted = _format_m_value(resolve_value(), current)
        bodies[line_index] = target[:start] + formatted + target[end:]
        logger.debug(f"Replacing TMDL expression '{key.name}' in {file_label}")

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


def _skip_datasource_json(
    bodies: list[str], start: int, end: int, file_label: str, assignment: str = ""
) -> tuple[int, object]:
    """Skip the leading JSON object in a TOM assignment block before walking its TMDL children."""
    if assignment == "```":
        closing = next((index for index in range(start, end) if bodies[index].strip() == "```"), end)
        if closing == end:
            msg = f"Unterminated fenced TMDL dataSource assignment in {file_label}"
            raise ParameterFileError(msg, logger)
        _, payload = _skip_datasource_json(bodies, start, closing, file_label)
        return closing + 1, payload

    first = next((i for i in range(start, end) if bodies[i].strip()), end)
    if not assignment and (first == end or not bodies[first].lstrip().startswith("{")):
        return start, None

    text = (assignment + "\n" + "\n".join(bodies[start:end])) if assignment else "\n".join(bodies[first:end]).lstrip()
    try:
        payload, offset = json.JSONDecoder().raw_decode(text)
    except json.JSONDecodeError as exc:
        msg = f"Invalid embedded JSON in TMDL dataSource in {file_label}: {exc.msg}"
        raise ParameterFileError(msg, logger) from exc
    json_end = start + text.count("\n", 0, offset) if assignment else first + text.count("\n", 0, offset) + 1
    return json_end, payload


def _is_embedded_json_path(payload: object, segments: list[str]) -> bool:
    """Check path existence only; the embedded JSON is never a replacement target."""
    for segment in segments:
        if not isinstance(payload, dict):
            return False
        member = next((name for name in payload if name.lower() == segment.lower()), None)
        if member is None:
            return False
        payload = payload[member]
    return True


def _replace_tmdl_datasource(
    bodies: list[str], key: TmdlFindKey, resolve_value: Callable[[], object], file_label: str
) -> int:
    """Replaces a scalar property value under a top-level ``dataSource`` declaration. Returns the match count."""
    count = 0
    found_in_json = False
    fenced = _fenced_body_lines(bodies)
    for index, line in enumerate(bodies):
        if index in fenced:
            continue
        decl = _TMDL_DATASOURCE_DECLARATION_REGEX.match(line)
        if not decl or _unquote_tmdl_name(decl.group("name")).lower() != key.name.lower():
            continue

        # Scope of the dataSource block: following lines until the next top-level declaration
        scope_end = index + 1
        while scope_end < len(bodies) and (
            scope_end in fenced or not bodies[scope_end].strip() or _indent_width(bodies[scope_end]) > 0
        ):
            scope_end += 1
        scopes = [(index + 1, scope_end, 0)]

        # Walk nested property blocks for all but the final segment
        for depth, segment in enumerate(key.properties[:-1]):
            segment_regex = re.compile(
                rf"[ \t]+{re.escape(segment)}[ \t]*(?:[:][ \t]*|(?P<assignment>=)[ \t]*(?P<value>\{{.*|```)?[ \t]*)?",
                re.IGNORECASE,
            )
            next_scopes = []
            for start, end, parent_indent in scopes:
                for child, child_indent in _direct_children(bodies, start, end, parent_indent):
                    segment_match = segment_regex.fullmatch(bodies[child])
                    if segment_match:
                        child_end = child + 1
                        while child_end < end and (
                            child_end in fenced
                            or not bodies[child_end].strip()
                            or _indent_width(bodies[child_end]) > child_indent
                        ):
                            child_end += 1
                        child_start = child + 1
                        if segment_match.group("assignment"):
                            child_start, payload = _skip_datasource_json(
                                bodies, child_start, child_end, file_label, segment_match.group("value") or ""
                            )
                            found_in_json |= _is_embedded_json_path(payload, key.properties[depth + 1 :])
                        next_scopes.append((child_start, child_end, child_indent))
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
                current = prop_match.group("value")
                formatted = _format_datasource_value(resolve_value(), current)
                bodies[child] = (
                    child_line[: prop_match.start("value")] + formatted + child_line[prop_match.end("value") :]
                )
                logger.debug(
                    f"Replacing TMDL dataSource '{key.name}' property '{'.'.join(key.properties)}' in {file_label}"
                )

    if not count and found_in_json:
        msg = (
            f"Unsupported TMDL dataSource path '{key.name}.{'.'.join(key.properties)}' in {file_label}: "
            "the property exists only in embedded JSON. Only scalar TMDL properties can be replaced."
        )
        raise ParameterFileError(msg, logger)
    return count


# Parameter replacement entry point


def replace_key_value_tmdl(
    workspace_obj: FabricWorkspace,
    param_dict: dict,
    content: str,
    file_label: str = "TMDL file",
) -> tuple[str, int]:
    """
    Replaces Semantic Model parameter values in TMDL content using a TMDL ``find_key`` path.

    Only the matched literal is changed; every other line (including line endings) is preserved byte-for-byte.

    Args:
        workspace_obj: The FabricWorkspace object.
        param_dict: The key_value_replace parameter dictionary.
        content: The TMDL file content.
        file_label: A label for the file used in log messages.

    Returns:
        A tuple of the (possibly updated) content and the match count for the target environment.
    """
    from fabric_cicd._parameter._utils import extract_replace_value, process_environment_key

    key = parse_tmdl_find_key(param_dict.get("find_key"))
    if key is None:
        return content, 0

    replace_value_dict = process_environment_key(workspace_obj.environment, dict(param_dict["replace_value"]))
    if workspace_obj.environment not in replace_value_dict:
        return content, 0

    @cache
    def resolve_value() -> object:
        new_value = replace_value_dict[workspace_obj.environment]
        return extract_replace_value(workspace_obj, new_value) if isinstance(new_value, str) else new_value

    # Set aside a UTF-8 BOM so top-level declarations on the first line are matched
    bom = "\ufeff" if content.startswith("\ufeff") else ""
    bodies, endings = _split_tmdl_lines(content[len(bom) :])
    replacer = _replace_tmdl_expression if key.kind == "expression" else _replace_tmdl_datasource
    count = replacer(bodies, key, resolve_value, file_label)

    if count == 0:
        return content, count

    return bom + _join_tmdl_lines(bodies, endings), count
