# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Tests for TMDL key_value_replace parsing, replacement, and publishing."""

import base64
import json
import tempfile
from pathlib import Path
from unittest import mock
from unittest.mock import MagicMock, patch

import pytest
from fixtures.credentials import DummyTokenCredential

from fabric_cicd._common._exceptions import ParameterFileError
from fabric_cicd._items._semanticmodel import SemanticModelPublisher
from fabric_cicd._parameter._tmdl import parse_tmdl_find_key, replace_key_value_tmdl
from fabric_cicd.fabric_workspace import FabricWorkspace


@pytest.fixture
def mock_endpoint():
    """Mock FabricEndpoint to avoid real API calls."""
    endpoint = MagicMock()

    def mock_invoke(method, url, body=None, **_kwargs):
        """Return canned responses for publishing and discovery requests."""
        if method == "POST" and url.endswith("/items"):
            return {
                "body": {
                    "id": "mock-item-id-12345",
                    "workspaceId": "mock-workspace-id",
                    "displayName": body.get("displayName", "Test Item") if body else "Test Item",
                    "type": body.get("type", "Unknown") if body else "Unknown",
                }
            }
        if method == "POST" and "updateDefinition" in url:
            return {"body": {"message": "Definition updated successfully"}}
        if method == "PATCH" and "items/" in url:
            return {"body": {"message": "Item metadata updated successfully"}}
        return {"body": {"value": []}}

    endpoint.invoke.side_effect = mock_invoke
    return endpoint


@pytest.fixture
def temp_workspace_dir():
    """Create a temporary repository directory."""
    with tempfile.TemporaryDirectory() as temp_dir:
        yield Path(temp_dir)


@pytest.fixture
def valid_workspace_id():
    """Return a valid workspace ID in GUID format."""
    return "12345678-1234-5678-abcd-1234567890ab"


@pytest.fixture
def patched_fabric_workspace(mock_endpoint):
    """Return a factory that creates a FabricWorkspace without API calls."""

    def create_workspace(workspace_id, repository_directory, item_type_in_scope=None, **kwargs):
        """Create a workspace with mocked endpoint calls and real repository discovery."""
        endpoint_patch = patch("fabric_cicd.fabric_workspace.FabricEndpoint", return_value=mock_endpoint)
        deployed_items_patch = patch.object(
            FabricWorkspace, "_refresh_deployed_items", new=lambda self: setattr(self, "deployed_items", {})
        )
        deployed_folders_patch = patch.object(
            FabricWorkspace, "_refresh_deployed_folders", new=lambda self: setattr(self, "deployed_folders", {})
        )

        with endpoint_patch, deployed_items_patch, deployed_folders_patch:
            workspace = FabricWorkspace(
                workspace_id=workspace_id,
                repository_directory=repository_directory,
                item_type_in_scope=item_type_in_scope,
                token_credential=DummyTokenCredential(),
                **kwargs,
            )
            workspace._refresh_deployed_folders()
            workspace._refresh_repository_folders()
            workspace._refresh_deployed_items()
            workspace._refresh_repository_items()
            return workspace

    return create_workspace


TMDL_EXPRESSIONS = (
    'expression Server = "dev.sql" meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]\n'
    "\tlineageTag: 1a\n"
    "\n"
    "expression 'Database Name' =\n"
    '\t\t"dev_db" meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]\n'
    "\tlineageTag: 2b\n"
    "\n"
    "expression RowLimit = ```\n"
    '\t\t100 meta [IsParameterQuery=true, Type="Number", IsParameterQueryRequired=true]\n'
    "\t\t```\n"
    "\tlineageTag: 3c\n"
    "\n"
    'expression StartDate = #date(2024, 1, 1) meta [IsParameterQuery=true, Type="Date"]\n'
    "\n"
    'expression IsTest = true meta [IsParameterQuery=true, Type="Logical"]\n'
    "\n"
    "expression Helper =\n"
    "\t\tlet\n"
    '\t\t    Source = "dev.sql"\n'
    "\t\tin\n"
    "\t\t    Source\n"
    "\tlineageTag: 4d\n"
)


def _create_semantic_model(root: Path, name: str, files: dict[str, str]) -> Path:
    """Create a Semantic Model item folder with a .platform file and definition files."""
    import uuid

    item_dir = root / f"{name}.SemanticModel"
    item_dir.mkdir(parents=True)
    platform = {
        "metadata": {"type": "SemanticModel", "displayName": name},
        "config": {"version": "2.0", "logicalId": str(uuid.uuid4())},
    }
    (item_dir / ".platform").write_text(json.dumps(platform))
    for relative_path, content in files.items():
        file_path = item_dir / relative_path
        file_path.parent.mkdir(parents=True, exist_ok=True)
        file_path.write_bytes(content.encode("utf-8"))
    return item_dir


def _semantic_model_workspace(patched_fabric_workspace, temp_workspace_dir, valid_workspace_id, parameter_content):
    """Write the parameter file and load a PROD workspace scoped to Semantic Models."""
    (temp_workspace_dir / "parameter.yml").write_text(parameter_content)
    return patched_fabric_workspace(
        workspace_id=valid_workspace_id,
        repository_directory=str(temp_workspace_dir),
        item_type_in_scope=["SemanticModel"],
        environment="PROD",
    )


class TestReplaceKeyValueTmdl:
    """Tests for TMDL find_key parsing and replacement."""

    @pytest.fixture
    def tmdl_workspace(self):
        """Provide a PROD workspace stub with a Sales Lakehouse."""
        workspace = mock.MagicMock()
        workspace.environment = "PROD"
        workspace.workspace_id = "prod-workspace-id"
        workspace.workspace_items = {"Lakehouse": {"Sales": {"id": "lakehouse-prod-id"}}}
        return workspace

    @staticmethod
    def _replace(workspace, find_key, value, content, **kwargs):
        """Apply a single PROD replacement rule to TMDL content."""
        param_dict = {"find_key": find_key, "replace_value": {"PROD": value}}
        return replace_key_value_tmdl(workspace, param_dict, content, **kwargs)

    @staticmethod
    def _changed_lines(before, after):
        """Return pairs of lines that differ at the same position."""
        return [(old, new) for old, new in zip(before.split("\n"), after.split("\n"), strict=False) if old != new]

    @pytest.mark.parametrize(
        ("find_key", "expected"),
        [
            ("expression.Server", ("expression", "Server", [])),
            ("expression.'Server Name'", ("expression", "Server Name", [])),
            ("expression.'It''s.here'", ("expression", "It's.here", [])),
            ("dataSource.'SQL/dev;db'.connectionString", ("dataSource", "SQL/dev;db", ["connectionString"])),
            (
                "dataSource.Src.connectionDetails.address.server",
                ("dataSource", "Src", ["connectionDetails", "address", "server"]),
            ),
        ],
    )
    def test_parse_tmdl_find_key_valid(self, find_key, expected):
        """Extract the object kind, name, and property path from valid keys."""
        parsed = parse_tmdl_find_key(find_key)
        assert (parsed.kind, parsed.name, parsed.properties) == expected

    @pytest.mark.parametrize(
        "find_key",
        [
            "expression",
            "expression.",
            "expression.Server.extra",
            "expression.'Unclosed",
            "dataSource.Src",
            "dataSource.Src.",
            "dataSource.Src.bad-segment",
            "table.Sales",
            "Server",
            "$.server",
        ],
    )
    def test_parse_tmdl_find_key_invalid(self, find_key):
        """Reject malformed keys and selectors outside the supported TMDL syntax."""
        assert parse_tmdl_find_key(find_key) is None

    def test_same_line_value_with_quote_escaping(self, tmdl_workspace):
        """Double embedded quotes when replacing a parameter on its declaration line."""
        result, count = self._replace(tmdl_workspace, "expression.Server", 'prod"sql', TMDL_EXPRESSIONS)
        assert count == 1
        assert self._changed_lines(TMDL_EXPRESSIONS, result) == [
            (
                'expression Server = "dev.sql" meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]',
                'expression Server = "prod""sql" meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]',
            )
        ]

    def test_expression_replacement_does_not_log_values(self, tmdl_workspace):
        """Avoid exposing old or replacement parameter values in debug logs."""
        content = 'expression Server = "original-secret" meta [IsParameterQuery=true]\n'
        with mock.patch("fabric_cicd._parameter._tmdl.logger.debug") as debug:
            self._replace(tmdl_workspace, "expression.Server", "replacement-secret", content)
        messages = " ".join(str(call) for call in debug.call_args_list)
        assert "original-secret" not in messages
        assert "replacement-secret" not in messages

    def test_quoted_name_next_line_value(self, tmdl_workspace):
        """Find a quoted parameter name whose value starts on the next line."""
        result, count = self._replace(tmdl_workspace, "expression.'Database Name'", "prod_db", TMDL_EXPRESSIONS)
        assert count == 1
        assert self._changed_lines(TMDL_EXPRESSIONS, result) == [
            (
                '\t\t"dev_db" meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]',
                '\t\t"prod_db" meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]',
            )
        ]

    def test_name_match_is_case_insensitive(self, tmdl_workspace):
        """Match a parameter name regardless of casing."""
        _, count = self._replace(tmdl_workspace, "expression.server", "x", TMDL_EXPRESSIONS)
        assert count == 1

    @pytest.mark.parametrize("newline", ["\n", "\r\n"])
    @pytest.mark.parametrize(
        "content",
        [
            'expression Server = /* leading */ "dev.sql" meta [IsParameterQuery=true]\n',
            'expression Server = /* leading\n\t\tcomment */ "dev.sql" meta [IsParameterQuery=true]\n',
            'expression Server = "dev.sql" /* between */ meta [IsParameterQuery=true]\n',
            'expression Server = "dev.sql"/* between */meta [IsParameterQuery=true]\n',
            'expression Server =\n\t\t// leading\n\t\t"dev.sql" meta [IsParameterQuery=true]\n',
            'expression Server =\n\t\t/* leading\n\t\tcomment */ "dev.sql" meta [IsParameterQuery=true]\n',
            'expression Server =\n\t\t"dev.sql" // between\n\t\tmeta [IsParameterQuery=true]\n',
            'expression Server = ```\n\t\t// leading\n\t\t"dev.sql" /* between */ meta [IsParameterQuery=true]\n\t\t```\n',
        ],
    )
    def test_expression_comments_preserve_literal_location(self, tmdl_workspace, content, newline):
        """Replace only the literal when comments surround it on one or multiple lines."""
        content = content.replace("\n", newline)
        assert self._replace(tmdl_workspace, "expression.Server", "prod.sql", content) == (
            content.replace('"dev.sql"', '"prod.sql"'),
            1,
        )

    def test_unquoted_expression_with_adjacent_comment(self, tmdl_workspace):
        """Treat an adjacent M block comment as a separator after an unquoted literal."""
        content = "expression Server = 100/* comment */meta [IsParameterQuery=true]\n"
        assert self._replace(tmdl_workspace, "expression.Server", 200, content) == (content.replace("100", "200"), 1)

    def test_unterminated_expression_comment_is_ignored(self, tmdl_workspace):
        """Leave an expression unchanged when a block comment is not closed."""
        content = 'expression Server = /* "dev.sql" meta [IsParameterQuery=true]\n'
        assert self._replace(tmdl_workspace, "expression.Server", "prod.sql", content) == (content, 0)

    @pytest.mark.parametrize(
        "content",
        [
            "expression RowLimit = (100 meta [IsParameterQuery=true])\n",
            "expression RowLimit = ((100 meta [IsParameterQuery=true]))\n",
            "expression RowLimit = (100) meta [IsParameterQuery=true]\n",
            "expression RowLimit =\n\t\t(100 meta [IsParameterQuery=true])\n",
            "expression RowLimit = ```\n\t\t(100 meta [IsParameterQuery=true])\n\t\t```\n",
        ],
    )
    def test_parenthesized_expression_is_unchanged(self, tmdl_workspace, content):
        """Skip unsupported parenthesized expressions without producing invalid M."""
        assert self._replace(tmdl_workspace, "expression.RowLimit", 200, content) == (content, 0)

    @pytest.mark.parametrize("literal", ["#date(2024 /* ) */, 1, 1)", "#date(/* ( */ 2024, 1, 1)"])
    def test_intrinsic_literal_ignores_parentheses_in_comments(self, tmdl_workspace, literal):
        """Locate intrinsic calls without treating comment parentheses as delimiters."""
        content = f"expression Server = {literal} meta [IsParameterQuery=true]\n"
        assert self._replace(tmdl_workspace, "expression.Server", "#date(2025, 1, 1)", content) == (
            content.replace(literal, "#date(2025, 1, 1)"),
            1,
        )

    @pytest.mark.parametrize("literal", ["#date(2025, 1, 1 /* )", "#date(2025, 1, 1 // )"])
    def test_intrinsic_replacement_with_unterminated_comment_is_quoted(self, tmdl_workspace, literal):
        """Do not emit an unterminated M comment as an unquoted intrinsic call."""
        content = "expression Server = 100 meta [IsParameterQuery=true]\n"
        assert self._replace(tmdl_workspace, "expression.Server", literal, content) == (
            content.replace("100", f'"{literal}"'),
            1,
        )

    @pytest.mark.parametrize(
        ("find_key", "value", "old", "new"),
        [
            ("expression.RowLimit", 500, "\t\t100 meta", "\t\t500 meta"),
            ("expression.RowLimit", "250", "\t\t100 meta", "\t\t250 meta"),
            ("expression.RowLimit", "1.", "\t\t100 meta", '\t\t"1." meta'),
            ("expression.RowLimit", "1.e3", "\t\t100 meta", '\t\t"1.e3" meta'),
            ("expression.RowLimit", "\uff11\uff12\uff13", "\t\t100 meta", '\t\t"\uff11\uff12\uff13" meta'),
            ("expression.RowLimit", "-.5e+3", "\t\t100 meta", "\t\t-.5e+3 meta"),
            ("expression.RowLimit", "1.25E-3", "\t\t100 meta", "\t\t1.25E-3 meta"),
            ("expression.StartDate", "#date(2025, 6, 30)", "= #date(2024, 1, 1) meta", "= #date(2025, 6, 30) meta"),
            ("expression.IsTest", False, "= true meta", "= false meta"),
            ("expression.IsTest", "FALSE", "= true meta", "= false meta"),
            ("expression.RowLimit", "abc", "\t\t100 meta", '\t\t"abc" meta'),
            ("expression.Server", 42, '= "dev.sql" meta', '= "42" meta'),
            ("expression.RowLimit", "#prod", "\t\t100 meta", '\t\t"#prod" meta'),
            ("expression.RowLimit", "#date(2025, 1, 1) junk", "\t\t100 meta", '\t\t"#date(2025, 1, 1) junk" meta'),
            ("expression.RowLimit", "#duration(1, 0, 0, 0)", "\t\t100 meta", "\t\t#duration(1, 0, 0, 0) meta"),
        ],
    )
    def test_value_formatting_by_type(self, tmdl_workspace, find_key, value, old, new):
        """Format M literals according to the replacement value and original quoting."""
        result, count = self._replace(tmdl_workspace, find_key, value, TMDL_EXPRESSIONS)
        assert count == 1
        changed = self._changed_lines(TMDL_EXPRESSIONS, result)
        assert len(changed) == 1
        assert old in changed[0][0]
        assert new in changed[0][1]

    @pytest.mark.parametrize(
        ("current_literal", "value"),
        [
            ('"dev.sql"', 'prod#(lf)db"quoted"\r\n\tend'),
            ("100", 'prod#(lf)db"quoted"\r\n\tend'),
            ('"dev.sql"', "#(lf)db"),
            ("100", "#(lf)db"),
        ],
    )
    def test_expression_text_escapes_m_sequences_and_line_controls(self, tmdl_workspace, current_literal, value):
        """Preserve literal M escape sequences, quotes, and line controls in text."""
        content = f"expression Server = {current_literal} meta [IsParameterQuery=true]\n"

        result, count = self._replace(tmdl_workspace, "expression.Server", value, content)

        assert count == 1
        assert result == (
            'expression Server = "prod#(#)(lf)db""quoted""#(cr)#(lf)#(tab)end" meta [IsParameterQuery=true]\n'
            if value.startswith("prod")
            else 'expression Server = "#(#)(lf)db" meta [IsParameterQuery=true]\n'
        )

    @pytest.mark.parametrize(
        ("current_literal", "value", "expected"),
        [
            ('"dev"', "prod#(lf)db", '"prod#(lf)db"'),
            ('"dev"', 'prod"quoted"db', '"prod""quoted""db"'),
            ('"dev"', "TRUE", '"TRUE"'),
            ("dev", "prod#(lf)db", "prod#(lf)db"),
            ("dev", "TRUE", "TRUE"),
            ("dev", "null", "null"),
            ("dev", "Null", "Null"),
            ("dev", "", '""'),
            ("dev", '"prod"', '"""prod"""'),
            ("dev", 'prod"quoted"db', 'prod"quoted"db'),
            ("dev", True, "true"),
            ("dev", False, "false"),
            ("dev", None, "null"),
            ("dev", 1433, "1433"),
            ("dev", 1.5, "1.5"),
            ('"dev"', True, '"true"'),
            ('"dev"', None, '"null"'),
            ('"dev"', 1433, '"1433"'),
        ],
    )
    def test_datasource_value_formatting(self, tmdl_workspace, current_literal, value, expected):
        """Preserve scalar data-source values using TMDL quoting rather than M escaping."""
        content = f"dataSource Src\n\tconnectionString: {current_literal}\n"

        result, count = self._replace(tmdl_workspace, "dataSource.Src.connectionString", value, content)

        assert count == 1
        assert result == f"dataSource Src\n\tconnectionString: {expected}\n"

    @pytest.mark.parametrize(
        ("value", "expected"),
        [("  padded  ", '"  padded  "'), (' "q" ', '" ""q"" "'), ("\tlead", '"\tlead"')],
    )
    def test_unquoted_datasource_value_with_edge_whitespace_is_quoted(self, tmdl_workspace, value, expected):
        """Quote replacement text so TMDL does not trim its edge whitespace."""
        content = "dataSource Src\n\tconnectionString: dev\n"

        result, count = self._replace(tmdl_workspace, "dataSource.Src.connectionString", value, content)

        assert count == 1
        assert result == f"dataSource Src\n\tconnectionString: {expected}\n"

    def test_empty_datasource_value_can_be_replaced_again(self, tmdl_workspace):
        """Keep an empty data-source property visible to subsequent replacement rules."""
        content = "dataSource Src\n\tconnectionString: dev\n"

        result, count = self._replace(tmdl_workspace, "dataSource.Src.connectionString", "", content)
        assert count == 1
        assert result == 'dataSource Src\n\tconnectionString: ""\n'

        result, count = self._replace(tmdl_workspace, "dataSource.Src.connectionString", "prod", result)
        assert count == 1
        assert result == 'dataSource Src\n\tconnectionString: "prod"\n'

    @pytest.mark.parametrize("quoted", [True, False])
    @pytest.mark.parametrize("value", ["a\nb", "a\r\nb", "a\rb"])
    def test_datasource_value_rejects_line_breaks(self, tmdl_workspace, quoted, value):
        """Reject line breaks in both quoted and unquoted data-source properties."""
        current = '"dev"' if quoted else "dev"
        content = f"dataSource Src\n\tconnectionString: {current}\n"
        with pytest.raises(ValueError, match="cannot contain line breaks"):
            self._replace(tmdl_workspace, "dataSource.Src.connectionString", value, content)

    def test_declarations_inside_fenced_bodies_are_ignored(self, tmdl_workspace):
        """Replace real declarations without touching lookalikes inside a fenced body."""
        content = (
            'expression Server = "dev.sql" meta [IsParameterQuery=true]\n'
            "\n"
            "expression Helper = ```\n"
            "\t\t/*\n"
            'expression Server = "commented.sql" meta [IsParameterQuery=true]\n'
            "dataSource Src\n"
            "\tconnectionString: commented\n"
            "\t\t*/\n"
            "\t\tlet Source = 1 in Source\n"
            "\t\t```\n"
            "\n"
            "dataSource Src\n"
            "\tconnectionString: dev\n"
        )

        result, count = self._replace(tmdl_workspace, "expression.Server", "prod.sql", content)
        assert count == 1
        result, count = self._replace(tmdl_workspace, "dataSource.Src.connectionString", "prod", result)
        assert count == 1
        assert result == content.replace('"dev.sql"', '"prod.sql"').replace(
            "\tconnectionString: dev\n", "\tconnectionString: prod\n"
        )

    def test_description_ending_with_fence_marker_does_not_open_fence(self, tmdl_workspace):
        """Keep a real declaration visible after a description containing fence syntax."""
        content = (
            "/// The fence syntax starts with = ```\n"
            'expression Server = "dev" meta [IsParameterQuery=true, Type="Text"]\n'
            "\tlineageTag: 1a\n"
        )

        result, count = self._replace(tmdl_workspace, "expression.Server", "prod", content)

        assert count == 1
        assert result == content.replace('"dev"', '"prod"')

    def test_fence_like_line_in_multiline_block_comment_does_not_open_fence(self, tmdl_workspace):
        """Ignore fake fence openers inside multiline M block comments."""
        content = (
            "expression Helper =\n"
            "\t\tlet\n"
            "\t\t\tSource = /* example:\n"
            "\t\texpression Fake = ```\n"
            "\t\t*/ 1\n"
            "\t\tin\n"
            "\t\t\tSource\n"
            "\tlineageTag: 4d\n"
            "\n"
            'expression Server = "dev" meta [IsParameterQuery=true]\n'
        )

        result, count = self._replace(tmdl_workspace, "expression.Server", "prod", content)

        assert count == 1
        assert result == content.replace('"dev"', '"prod"')

    @pytest.mark.parametrize(
        ("first", "second"),
        [
            ('#table({"Name"}, {{"(prod)"}})', '#table({"Name"}, {{"(test)"}})'),
            ("#date(2025, 6, 30)", '#table({"Name"}, {{"(prod)"}})'),
            ('#table({"Name"}, {{"(prod)"}})', "abc"),
        ],
    )
    def test_emitted_intrinsic_literal_is_found_by_next_rule(self, tmdl_workspace, first, second):
        """Allow a later rule to match the intrinsic literal written by an earlier rule."""
        content = 'expression Rows = #table({"Name"}, {{"dev"}}) meta [IsParameterQuery=true, Type="Any"]\n'

        result, count = self._replace(tmdl_workspace, "expression.Rows", first, content)
        assert count == 1
        assert result == content.replace('#table({"Name"}, {{"dev"}})', first)

        result, count = self._replace(tmdl_workspace, "expression.Rows", second, result)
        expected = second if second.startswith("#") else f'"{second}"'
        assert count == 1
        assert result == content.replace('#table({"Name"}, {{"dev"}})', expected)

    @pytest.mark.parametrize(
        "meta",
        [
            '[IsParameterQuery=true /* comment */, Type="Text"]',
            '[/* lead */ IsParameterQuery /* mid */ = true, Type="Text"]',
        ],
    )
    def test_metadata_comments_are_ignored(self, tmdl_workspace, meta):
        """Recognize the parameter flag even when block comments surround it."""
        content = f'expression Server = "dev.sql" meta {meta}\n'
        result, count = self._replace(tmdl_workspace, "expression.Server", "prod.sql", content)
        assert count == 1
        assert result == content.replace('"dev.sql"', '"prod.sql"')

    def test_metadata_line_comment_in_multiline_body_is_ignored(self, tmdl_workspace):
        """Read the parameter flag after a line comment in multiline metadata."""
        content = 'expression Server =\n\t\t"dev.sql" meta [Type="Text", // trailing\n\t\t\tIsParameterQuery=true]\n'
        result, count = self._replace(tmdl_workspace, "expression.Server", "prod.sql", content)
        assert count == 1
        assert result == content.replace('"dev.sql"', '"prod.sql"')

    @pytest.mark.parametrize(
        "content",
        [
            'expression Server = "dev.sql" meta [Note="IsParameterQuery=true", Type="Text"]\n',
            'expression Server = "dev.sql" meta [Note="/* x */ IsParameterQuery=true", Type="Text"]\n',
            'expression Server = "dev.sql" meta [/* IsParameterQuery=true */ Type=1]\n',
            'expression Server =\n\t\t"dev.sql" meta [// IsParameterQuery=true\n\t\t\tType=1]\n',
        ],
    )
    def test_metadata_comment_like_text_does_not_mark_parameter(self, tmdl_workspace, content):
        """Ignore parameter flags that appear only in metadata strings or comments."""
        assert self._replace(tmdl_workspace, "expression.Server", "prod.sql", content) == (content, 0)

    def test_datasource_and_expression_formatting_are_independent(self, tmdl_workspace):
        """Escape M sequences in expressions but preserve them in data-source properties."""
        content = (
            'expression Server = "dev.sql" meta [IsParameterQuery=true]\n\ndataSource Src\n\tconnectionString: "dev"\n'
        )

        result, count = self._replace(tmdl_workspace, "expression.Server", "prod#(lf)db", content)
        assert count == 1
        result, count = self._replace(tmdl_workspace, "dataSource.Src.connectionString", "prod#(lf)db", result)
        assert count == 1

        assert result == (
            'expression Server = "prod#(#)(lf)db" meta [IsParameterQuery=true]\n'
            "\n"
            "dataSource Src\n"
            '\tconnectionString: "prod#(lf)db"\n'
        )

    def test_non_parameter_expression_untouched(self, tmdl_workspace):
        """Leave a named M helper expression unchanged when it is not a parameter."""
        result, count = self._replace(tmdl_workspace, "expression.Helper", "prod.sql", TMDL_EXPRESSIONS)
        assert count == 0
        assert result == TMDL_EXPRESSIONS

    def test_table_and_partition_content_untouched(self, tmdl_workspace):
        """Ignore parameter-like text inside column expressions and partition sources."""
        table = (
            "table Sales\n"
            "\tlineageTag: 5e\n"
            "\n"
            "\tcolumn Server\n"
            '\t\texpression = "dev.sql" meta [IsParameterQuery=true]\n'
            "\n"
            "\tpartition Sales = m\n"
            "\t\tmode: import\n"
            "\t\tsource =\n"
            '\t\t\t\t"dev.sql" meta [IsParameterQuery=true]\n'
        )
        result, count = self._replace(tmdl_workspace, "expression.Server", "prod.sql", table)
        assert count == 0
        assert result == table

    def test_crlf_and_bom_preserved(self, tmdl_workspace):
        """Preserve CRLF line endings and the UTF-8 BOM during replacement."""
        content = "\ufeff" + TMDL_EXPRESSIONS.replace("\n", "\r\n")
        result, count = self._replace(tmdl_workspace, "expression.Server", "prod.sql", content)
        assert count == 1
        assert result == content.replace(
            '"dev.sql" meta [IsParameterQuery=true, Type="Text"',
            '"prod.sql" meta [IsParameterQuery=true, Type="Text"',
            1,
        )
        assert result.startswith("\ufeffexpression Server")

    def test_items_variable_resolved(self, tmdl_workspace):
        """Resolve a matched parameter's dynamic item reference before writing its value."""
        with mock.patch(
            "fabric_cicd._parameter._utils.extract_replace_value", return_value="lakehouse-prod-id"
        ) as mock_extract:
            result, count = self._replace(
                tmdl_workspace, "expression.Server", "$items.Lakehouse.Sales.$id", TMDL_EXPRESSIONS
            )
        mock_extract.assert_called_once_with(tmdl_workspace, "$items.Lakehouse.Sales.$id")
        assert count == 1
        assert 'expression Server = "lakehouse-prod-id" meta' in result

    def test_environment_missing_returns_unchanged(self, tmdl_workspace):
        """Leave the file unchanged when the rule has no value for the active environment."""
        param_dict = {"find_key": "expression.Server", "replace_value": {"DEV": "x"}}
        result, count = replace_key_value_tmdl(tmdl_workspace, param_dict, TMDL_EXPRESSIONS)
        assert (result, count) == (TMDL_EXPRESSIONS, 0)

    def test_replace_range_start_datetime_literal(self, tmdl_workspace):
        """Replace a RangeStart parameter while preserving its unquoted M datetime syntax."""
        content = (
            'expression RangeStart = #datetime(2020, 1, 1, 0, 0, 0) meta [IsParameterQuery=true, Type="DateTime"]\n'
        )
        new_value = "#datetime(2025, 6, 30, 0, 0, 0)"
        assert self._replace(tmdl_workspace, "expression.RangeStart", new_value, content) == (
            content.replace("#datetime(2020, 1, 1, 0, 0, 0)", new_value),
            1,
        )

    @pytest.mark.parametrize("value", [float("inf"), float("-inf"), float("nan")])
    def test_unquoted_m_expression_rejects_non_finite_numbers(self, tmdl_workspace, value):
        """Reject infinite and NaN values for an unquoted M parameter."""
        with pytest.raises(ValueError, match="Non-finite numbers"):
            self._replace(tmdl_workspace, "expression.RowLimit", value, TMDL_EXPRESSIONS)

    def test_unmatched_tmdl_rule_does_not_resolve_items(self, tmdl_workspace):
        """Skip dynamic item lookup when the expression does not match."""
        with mock.patch(
            "fabric_cicd._parameter._utils.extract_replace_value", side_effect=AssertionError("unexpected resolution")
        ):
            result = self._replace(
                tmdl_workspace, "expression.Missing", "$items.Lakehouse.Missing.$id", TMDL_EXPRESSIONS
            )
        assert result == (TMDL_EXPRESSIONS, 0)

    def test_unsupported_value_type_raises(self, tmdl_workspace):
        """Reject a list where the TMDL replacement requires a scalar."""
        with pytest.raises(ValueError, match="Unsupported replace_value type"):
            self._replace(tmdl_workspace, "expression.Server", ["a"], TMDL_EXPRESSIONS)

    def test_datasource_property_paths(self, tmdl_workspace):
        """Match provider and nested structured properties only at their exact paths."""
        content = (Path(__file__).parent / "fixtures" / "tmdl" / "dataSources.tmdl").read_text(encoding="utf-8")
        result, count = self._replace(
            tmdl_workspace, "dataSource.'SQL/dev.sql;db'.connectionDetails.address.server", "prod.sql", content
        )
        assert count == 1
        assert self._changed_lines(content, result) == [("\t\t\tserver: dev.sql", "\t\t\tserver: prod.sql")]

        result, count = self._replace(
            tmdl_workspace, "dataSource.'SQL Provider'.connectionString", "Data Source=prod.sql", content
        )
        assert count == 1
        assert self._changed_lines(content, result) == [
            ("\tconnectionString: Data Source=dev.sql;Initial Catalog=db", "\tconnectionString: Data Source=prod.sql")
        ]

        _, count = self._replace(tmdl_workspace, "dataSource.'SQL/dev.sql;db'.address.server", "x", content)
        assert count == 0

    @pytest.fixture
    def structured_datasource_tmdl(self):
        """Load an unmodified StructuredDataSource export from Microsoft.AnalysisServices 19.120.4."""
        path = Path(__file__).parent / "fixtures" / "tmdl" / "structuredDataSources.tmdl"
        return path.read_bytes().decode("utf-8")

    @pytest.mark.parametrize("newline", ["\n", "\r\n"])
    @pytest.mark.parametrize(
        ("property_path", "old_line", "new_line"),
        [
            (
                "address.server",
                "\t\t\tserver: dev-server.database.windows.net",
                "\t\t\tserver: prod-server.database.windows.net",
            ),
            ("address.database", "\t\t\tdatabase: SalesDEV", "\t\t\tdatabase: SalesPROD"),
            ("protocol", "\t\tprotocol: tds", "\t\tprotocol: odbc"),
        ],
    )
    def test_exported_hybrid_datasource_properties(
        self, tmdl_workspace, structured_datasource_tmdl, newline, property_path, old_line, new_line
    ):
        """Replace exported TMDL properties alongside embedded JSON without changing line endings."""
        content = newline.join(structured_datasource_tmdl.splitlines(keepends=False)) + newline
        key = f"dataSource.'SQL/dev-server.database.windows.net;SalesDEV'.connectionDetails.{property_path}"
        value = new_line.split(": ", 1)[1]

        assert self._replace(tmdl_workspace, key, value, content) == (content.replace(old_line, new_line), 1)

    @pytest.mark.parametrize("newline", ["\n", "\r\n"])
    @pytest.mark.parametrize("fenced", [False, True])
    def test_datasource_inline_and_fenced_json(self, tmdl_workspace, newline, fenced):
        """Traverse TMDL children after inline or fenced JSON without changing the JSON."""
        payload = '{"authentication": null, "query": null}'
        assignment = f"```\n\t\t{payload}\n\t\t```" if fenced else payload
        content = (
            f"dataSource Src = structured\n\tconnectionDetails = {assignment}\n\t\taddress\n\t\t\tserver: dev.sql\n"
        ).replace("\n", newline)
        key = "dataSource.Src.connectionDetails.address.server"

        assert self._replace(tmdl_workspace, key, "prod.sql", content) == (content.replace("dev.sql", "prod.sql"), 1)
        with pytest.raises(ParameterFileError, match=r"Unsupported TMDL dataSource path.*embedded JSON"):
            self._replace(tmdl_workspace, "dataSource.Src.connectionDetails.authentication", "x", content)

    def test_datasource_fenced_json_ignores_body_indentation(self, tmdl_workspace):
        """Keep fenced JSON inside its data source even when it is not indented."""
        content = (
            "dataSource Src = structured\n"
            "\tconnectionDetails = ```\n"
            '{"authentication": null}\n'
            "```\n"
            "\t\taddress\n"
            "\t\t\tserver: dev.sql\n"
            "\n"
            "dataSource Other\n"
            "\tconnectionString: untouched\n"
        )
        key = "dataSource.Src.connectionDetails.address.server"
        assert self._replace(tmdl_workspace, key, "prod.sql", content) == (content.replace("dev.sql", "prod.sql"), 1)
        with pytest.raises(ParameterFileError, match=r"Unsupported TMDL dataSource path.*embedded JSON"):
            self._replace(tmdl_workspace, "dataSource.Src.connectionDetails.authentication", "x", content)

    @pytest.mark.parametrize(
        "property_path", ["connectionDetails.authentication", "connectionDetails.query", "credential.kind"]
    )
    def test_exported_embedded_json_members_are_unsupported(
        self, tmdl_workspace, structured_datasource_tmdl, property_path
    ):
        """Raise an unsupported-path error for properties found only in embedded JSON."""
        key = f"dataSource.'SQL/dev-server.database.windows.net;SalesDEV'.{property_path}"
        with pytest.raises(ParameterFileError, match=r"Unsupported TMDL dataSource path.*embedded JSON"):
            self._replace(tmdl_workspace, key, "replacement", structured_datasource_tmdl)

    @pytest.mark.parametrize("property_path", ["connectionDetails.protocol", "connectionDetails.address.server"])
    def test_absent_tmdl_property_is_not_an_unsupported_json_path(
        self, tmdl_workspace, structured_datasource_tmdl, property_path
    ):
        """Treat a property absent from both TMDL and embedded JSON as an ordinary miss."""
        leaf = property_path.rsplit(".", 1)[-1]
        content = "".join(
            line
            for line in structured_datasource_tmdl.splitlines(keepends=True)
            if not line.lstrip().startswith(f"{leaf}:")
        )
        key = f"dataSource.'SQL/dev-server.database.windows.net;SalesDEV'.{property_path}"
        assert self._replace(tmdl_workspace, key, "replacement", content) == (content, 0)

    @pytest.mark.parametrize("name", ["Src", "'Src'"])
    def test_datasource_structured_subtype_header(self, tmdl_workspace, name):
        """Match quoted and unquoted names in structured data-source headers."""
        content = f"dataSource {name} = structured\n\tconnectionDetails\n\t\tprotocol: tds\n"
        result, count = self._replace(tmdl_workspace, "dataSource.Src.connectionDetails.protocol", "other", content)
        assert (result, count) == (content.replace("tds", "other"), 1)

    @pytest.mark.parametrize("fenced", [False, True])
    def test_exported_multiline_parameter(self, tmdl_workspace, fenced):
        """Replace exported multiline parameters with or without fences."""
        content = (Path(__file__).parent / "fixtures" / "tmdl" / "expressions.tmdl").read_text(encoding="utf-8")
        if fenced:
            content = content.replace("=\n", "= ```\n", 1).rstrip() + "\n\t\t```\n"
        content = "\ufeff" + content.replace("\n", "\r\n")
        result, count = self._replace(tmdl_workspace, "expression.Server", "prod.sql", content)
        assert (result, count) == (content.replace('"dev.sql"', '"prod.sql"'), 1)

    @pytest.mark.parametrize(
        "content",
        [
            'expression Server = "dev.sql" meta [\n\t\tIsParameterQuery=true]\n',
            'expression Server = "dev.sql" meta [Note="IsParameterQuery=true"]\n',
            'expression Server =\n\t\t"dev.sql"\n\t\tmeta [Details=[IsParameterQuery=true]]\n',
        ],
    )
    def test_non_parameter_metadata_untouched(self, tmdl_workspace, content):
        """Leave expressions unchanged when metadata has no supported top-level parameter flag."""
        assert self._replace(tmdl_workspace, "expression.Server", "prod.sql", content) == (content, 0)

    def test_tab_indented_sample_files_parse(self, tmdl_workspace):
        """Replace exactly one line in the tab-indented sample expression file."""
        sample_dir = Path(__file__).parent.parent / "sample" / "workspace" / "ABC.SemanticModel" / "definition"
        content = (sample_dir / "expressions.tmdl").read_text(encoding="utf-8")
        assert "\n\t" in content
        result, count = self._replace(tmdl_workspace, "expression.Server", "prod.sql", content)
        assert count == 1
        assert len(self._changed_lines(content, result)) == 1


@pytest.mark.parametrize("environment_values", ["DEV: 100\n        PROD: null", "_ALL_: null"])
def test_tmdl_yaml_null_replacement(
    patched_fabric_workspace, temp_workspace_dir, valid_workspace_id, environment_values
):
    """Load native YAML null and publish it as an unquoted M null literal."""
    parameter_content = f"""
key_value_replace:
    - find_key: expression.RowLimit
      replace_value:
        {environment_values}
"""
    _create_semantic_model(temp_workspace_dir, "Sales", {"definition/expressions.tmdl": TMDL_EXPRESSIONS})
    workspace = _semantic_model_workspace(
        patched_fabric_workspace, temp_workspace_dir, valid_workspace_id, parameter_content
    )
    item = workspace.repository_items["SemanticModel"]["Sales"]
    parts = workspace._prepare_bulk_item_parts(item, SemanticModelPublisher(workspace))
    content = next(
        base64.b64decode(part["payload"]).decode("utf-8") for part in parts if part["path"].endswith(".tmdl")
    )
    assert content == TMDL_EXPRESSIONS.replace("100 meta", "null meta")


@pytest.mark.parametrize("bulk", [False, True], ids=["standard", "bulk"])
@pytest.mark.parametrize("newline", ["\n", "\r\n"], ids=["lf", "crlf"])
def test_tmdl_parameterization_end_to_end(
    patched_fabric_workspace, temp_workspace_dir, valid_workspace_id, mock_endpoint, bulk, newline
):
    """Definition payloads include TMDL, JSON, and YAML replacements in both publish modes."""
    parameter_content = """
key_value_replace:
    - find_key: expression.'Database Name'
      replace_value:
        PROD: prod_db
      item_type: SemanticModel
      item_name: Sales
    - find_key: expression.Missing
      replace_value:
        PROD: unused
      item_name: Sales
    - find_key: $.compatibilityLevel
      replace_value:
        PROD: 1600
      item_name: Sales
    - find_key: $.environment
      replace_value:
        PROD: production
      item_name: Sales
"""
    expressions = "\ufeff" + TMDL_EXPRESSIONS.replace("\n", newline)
    unchanged_table = 'table Sales\n\tcolumn Server\n\t\texpression = "dev_db"\n'.replace("\n", newline)
    _create_semantic_model(
        temp_workspace_dir,
        "Sales",
        {
            "definition/expressions.tmdl": expressions,
            "definition/tables/Sales.tmdl": unchanged_table,
            "definition.pbism": '{"version": "4.0", "compatibilityLevel": 1550}',
            "settings.yaml": "environment: development\n",
        },
    )
    workspace = _semantic_model_workspace(
        patched_fabric_workspace, temp_workspace_dir, valid_workspace_id, parameter_content
    )
    if bulk:
        item = workspace.repository_items["SemanticModel"]["Sales"]
        parts = workspace._prepare_bulk_item_parts(item, SemanticModelPublisher(workspace))
    else:
        workspace._publish_item(item_name="Sales", item_type="SemanticModel")
        body = next(
            call.kwargs["body"]
            for call in mock_endpoint.invoke.call_args_list
            if call.kwargs["method"] == "POST" and call.kwargs["url"].endswith("/items")
        )
        parts = body["definition"]["parts"]

    files = {Path(part["path"]).name: base64.b64decode(part["payload"]).decode("utf-8") for part in parts}
    assert files["expressions.tmdl"] == expressions.replace('"dev_db" meta', '"prod_db" meta')
    assert files["Sales.tmdl"] == unchanged_table
    assert json.loads(files["definition.pbism"]) == {"version": "4.0", "compatibilityLevel": 1600}
    assert files["settings.yaml"] == "environment: production\n"
