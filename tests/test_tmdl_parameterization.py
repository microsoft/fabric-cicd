# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Tests for TMDL key_value_replace parsing, policy validation, and publishing."""

import base64
import json
import tempfile
from pathlib import Path
from unittest import mock
from unittest.mock import MagicMock, patch

import pytest
from fixtures.credentials import DummyTokenCredential

from fabric_cicd._common._exceptions import ParameterFileError, PublishError
from fabric_cicd._items._semanticmodel import SemanticModelPublisher
from fabric_cicd._parameter._tmdl import parse_tmdl_find_key, replace_key_value_tmdl
from fabric_cicd._parameter._utils import check_key_value_match_policy
from fabric_cicd.fabric_workspace import FabricWorkspace


@pytest.fixture
def mock_endpoint():
    """Mock FabricEndpoint to avoid real API calls."""
    endpoint = MagicMock()

    def mock_invoke(method, url, body=None, **_kwargs):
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
    (temp_workspace_dir / "parameter.yml").write_text(parameter_content)
    return patched_fabric_workspace(
        workspace_id=valid_workspace_id,
        repository_directory=str(temp_workspace_dir),
        item_type_in_scope=["SemanticModel"],
        environment="PROD",
    )


def _parameterizable_files(item):
    return [file for file in item.item_files if file.type == "text" and file.name != ".platform"]


class TestReplaceKeyValueTmdl:
    """Tests for TMDL find_key parsing and replacement."""

    @pytest.fixture
    def tmdl_workspace(self):
        workspace = mock.MagicMock()
        workspace.environment = "PROD"
        workspace.workspace_id = "prod-workspace-id"
        workspace.workspace_items = {"Lakehouse": {"Sales": {"id": "lakehouse-prod-id"}}}
        return workspace

    @staticmethod
    def _replace(workspace, find_key, value, content, **kwargs):
        param_dict = {"find_key": find_key, "replace_value": {"PROD": value}}
        return replace_key_value_tmdl(workspace, param_dict, content, **kwargs)

    @staticmethod
    def _changed_lines(before, after):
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
        assert parse_tmdl_find_key(find_key) is None

    def test_same_line_value_with_quote_escaping(self, tmdl_workspace):
        result, count = self._replace(tmdl_workspace, "expression.Server", 'prod"sql', TMDL_EXPRESSIONS)
        assert count == 1
        assert self._changed_lines(TMDL_EXPRESSIONS, result) == [
            (
                'expression Server = "dev.sql" meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]',
                'expression Server = "prod""sql" meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]',
            )
        ]

    def test_quoted_name_next_line_value(self, tmdl_workspace):
        result, count = self._replace(tmdl_workspace, "expression.'Database Name'", "prod_db", TMDL_EXPRESSIONS)
        assert count == 1
        assert self._changed_lines(TMDL_EXPRESSIONS, result) == [
            (
                '\t\t"dev_db" meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]',
                '\t\t"prod_db" meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]',
            )
        ]

    def test_name_match_is_case_insensitive(self, tmdl_workspace):
        _, count = self._replace(tmdl_workspace, "expression.server", "x", TMDL_EXPRESSIONS)
        assert count == 1

    @pytest.mark.parametrize(
        ("find_key", "value", "old", "new"),
        [
            ("expression.RowLimit", 500, "\t\t100 meta", "\t\t500 meta"),
            ("expression.RowLimit", "250", "\t\t100 meta", "\t\t250 meta"),
            ("expression.StartDate", "#date(2025, 6, 30)", "= #date(2024, 1, 1) meta", "= #date(2025, 6, 30) meta"),
            ("expression.IsTest", False, "= true meta", "= false meta"),
            ("expression.IsTest", "FALSE", "= true meta", "= false meta"),
            ("expression.RowLimit", "abc", "\t\t100 meta", '\t\t"abc" meta'),
            ("expression.Server", 42, '= "dev.sql" meta', '= "42" meta'),
            ("expression.RowLimit", "#prod", "\t\t100 meta", '\t\t"#prod" meta'),
            ("expression.RowLimit", "#date(2025, 1, 1) junk", "\t\t100 meta", '\t\t"#date(2025, 1, 1) junk" meta'),
            ("expression.RowLimit", "#duration(1, 0, 0, 0)", "\t\t100 meta", "\t\t#duration(1, 0, 0, 0) meta"),
            ("expression.RowLimit", "#infinity", "\t\t100 meta", "\t\t#infinity meta"),
            ("expression.RowLimit", float("inf"), "\t\t100 meta", "\t\t#infinity meta"),
            ("expression.RowLimit", float("-inf"), "\t\t100 meta", "\t\t-#infinity meta"),
            ("expression.RowLimit", float("nan"), "\t\t100 meta", "\t\t#nan meta"),
        ],
    )
    def test_value_formatting_by_type(self, tmdl_workspace, find_key, value, old, new):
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
        content = f"dataSource Src\n\tconnectionString: {current_literal}\n"

        result, count = self._replace(tmdl_workspace, "dataSource.Src.connectionString", value, content)

        assert count == 1
        assert result == f"dataSource Src\n\tconnectionString: {expected}\n"

    @pytest.mark.parametrize(
        ("value", "expected"),
        [("  padded  ", '"  padded  "'), (' "q" ', '" ""q"" "'), ("\tlead", '"\tlead"')],
    )
    def test_unquoted_datasource_value_with_edge_whitespace_is_quoted(self, tmdl_workspace, value, expected):
        content = "dataSource Src\n\tconnectionString: dev\n"

        result, count = self._replace(tmdl_workspace, "dataSource.Src.connectionString", value, content)

        assert count == 1
        assert result == f"dataSource Src\n\tconnectionString: {expected}\n"

    @pytest.mark.parametrize("quoted", [True, False])
    @pytest.mark.parametrize("value", ["a\nb", "a\r\nb", "a\rb"])
    def test_datasource_value_rejects_line_breaks(self, tmdl_workspace, quoted, value):
        current = '"dev"' if quoted else "dev"
        content = f"dataSource Src\n\tconnectionString: {current}\n"
        with pytest.raises(ValueError, match="cannot contain line breaks"):
            self._replace(tmdl_workspace, "dataSource.Src.connectionString", value, content)
        assert self._replace(tmdl_workspace, "dataSource.Src.connectionString", value, content, count_only=True) == (
            content,
            1,
        )

    def test_declarations_inside_fenced_bodies_are_ignored(self, tmdl_workspace):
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
        content = (
            "/// The fence syntax starts with = ```\n"
            'expression Server = "dev" meta [IsParameterQuery=true, Type="Text"]\n'
            "\tlineageTag: 1a\n"
        )

        result, count = self._replace(tmdl_workspace, "expression.Server", "prod", content)

        assert count == 1
        assert result == content.replace('"dev"', '"prod"')

    def test_fence_like_line_in_multiline_block_comment_does_not_open_fence(self, tmdl_workspace):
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
        content = f'expression Server = "dev.sql" meta {meta}\n'
        result, count = self._replace(tmdl_workspace, "expression.Server", "prod.sql", content)
        assert count == 1
        assert result == content.replace('"dev.sql"', '"prod.sql"')

    def test_metadata_line_comment_in_multiline_body_is_ignored(self, tmdl_workspace):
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
        assert self._replace(tmdl_workspace, "expression.Server", "prod.sql", content) == (content, 0)

    def test_datasource_and_expression_formatting_are_independent(self, tmdl_workspace):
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
        result, count = self._replace(tmdl_workspace, "expression.Helper", "prod.sql", TMDL_EXPRESSIONS)
        assert count == 0
        assert result == TMDL_EXPRESSIONS

    def test_table_and_partition_content_untouched(self, tmdl_workspace):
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
        param_dict = {"find_key": "expression.Server", "replace_value": {"DEV": "x"}}
        result, count = replace_key_value_tmdl(tmdl_workspace, param_dict, TMDL_EXPRESSIONS)
        assert (result, count) == (TMDL_EXPRESSIONS, 0)

    def test_count_only_does_not_modify_or_resolve(self, tmdl_workspace):
        with mock.patch("fabric_cicd._parameter._utils.extract_replace_value") as mock_extract:
            result, count = self._replace(
                tmdl_workspace, "expression.Server", "$items.Lakehouse.Sales.$id", TMDL_EXPRESSIONS, count_only=True
            )
        mock_extract.assert_not_called()
        assert (result, count) == (TMDL_EXPRESSIONS, 1)

    def test_unmatched_tmdl_rule_does_not_resolve_items(self, tmdl_workspace):
        with mock.patch(
            "fabric_cicd._parameter._utils.extract_replace_value", side_effect=AssertionError("unexpected resolution")
        ):
            result = self._replace(
                tmdl_workspace, "expression.Missing", "$items.Lakehouse.Missing.$id", TMDL_EXPRESSIONS
            )
        assert result == (TMDL_EXPRESSIONS, 0)

    def test_unsupported_value_type_raises(self, tmdl_workspace):
        with pytest.raises(ValueError, match="Unsupported replace_value type"):
            self._replace(tmdl_workspace, "expression.Server", ["a"], TMDL_EXPRESSIONS)

    def test_datasource_property_paths(self, tmdl_workspace):
        # Covers provider properties and structured properties without an embedded JSON payload.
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
        # Unmodified StructuredDataSource export from Microsoft.AnalysisServices 19.120.4.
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
        content = newline.join(structured_datasource_tmdl.splitlines(keepends=False)) + newline
        key = f"dataSource.'SQL/dev-server.database.windows.net;SalesDEV'.connectionDetails.{property_path}"
        value = new_line.split(": ", 1)[1]

        assert self._replace(tmdl_workspace, key, value, content, count_only=True) == (content, 1)
        assert self._replace(tmdl_workspace, key, value, content) == (content.replace(old_line, new_line), 1)

    @pytest.mark.parametrize("count_only", [False, True])
    @pytest.mark.parametrize(
        "property_path", ["connectionDetails.authentication", "connectionDetails.query", "credential.kind"]
    )
    def test_exported_embedded_json_members_are_unsupported(
        self, tmdl_workspace, structured_datasource_tmdl, property_path, count_only
    ):
        key = f"dataSource.'SQL/dev-server.database.windows.net;SalesDEV'.{property_path}"
        with pytest.raises(ParameterFileError, match=r"Unsupported TMDL dataSource path.*embedded JSON"):
            self._replace(tmdl_workspace, key, "replacement", structured_datasource_tmdl, count_only=count_only)

    @pytest.mark.parametrize("property_path", ["connectionDetails.protocol", "connectionDetails.address.server"])
    def test_absent_tmdl_property_is_not_an_unsupported_json_path(
        self, tmdl_workspace, structured_datasource_tmdl, property_path
    ):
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
        content = f"dataSource {name} = structured\n\tconnectionDetails\n\t\tprotocol: tds\n"
        result, count = self._replace(tmdl_workspace, "dataSource.Src.connectionDetails.protocol", "other", content)
        assert (result, count) == (content.replace("tds", "other"), 1)

    @pytest.mark.parametrize("fenced", [False, True])
    def test_exported_multiline_parameter(self, tmdl_workspace, fenced):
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
        assert self._replace(tmdl_workspace, "expression.Server", "prod.sql", content) == (content, 0)

    def test_tab_indented_sample_files_parse(self, tmdl_workspace):
        sample_dir = Path(__file__).parent.parent / "sample" / "workspace" / "ABC.SemanticModel" / "definition"
        content = (sample_dir / "expressions.tmdl").read_text(encoding="utf-8")
        assert "\n\t" in content
        result, count = self._replace(tmdl_workspace, "expression.Server", "prod.sql", content)
        assert count == 1
        assert len(self._changed_lines(content, result)) == 1


def test_tmdl_parameterization_end_to_end(patched_fabric_workspace, temp_workspace_dir, valid_workspace_id):
    """TMDL and JSON key_value_replace rules apply to their matching Semantic Model files."""
    parameter_content = """
key_value_replace:
    - find_key: expression.'Database Name'
      replace_value:
        PROD: prod_db
      item_type: SemanticModel
      item_name: Sales
      match_policy: strict
    - find_key: $.compatibilityLevel
      replace_value:
        PROD: 1600
      item_name: Sales
"""
    _create_semantic_model(
        temp_workspace_dir,
        "Sales",
        {
            "definition/expressions.tmdl": TMDL_EXPRESSIONS,
            "definition/tables/Sales.tmdl": 'table Sales\n\tcolumn Server\n\t\texpression = "dev_db"\n',
            "definition.pbism": '{"version": "4.0", "compatibilityLevel": 1550}',
        },
    )
    workspace = _semantic_model_workspace(
        patched_fabric_workspace, temp_workspace_dir, valid_workspace_id, parameter_content
    )
    item = workspace.repository_items["SemanticModel"]["Sales"]
    files = {file.name: file for file in item.item_files}

    expressions_file = files["expressions.tmdl"]
    expressions_result = workspace._replace_parameters(expressions_file, item)
    assert expressions_result == expressions_file.contents.replace('"dev_db" meta', '"prod_db" meta')
    assert expressions_result != expressions_file.contents

    table_result = workspace._replace_parameters(files["Sales.tmdl"], item)
    assert table_result == files["Sales.tmdl"].contents

    pbism_result = workspace._replace_parameters(files["definition.pbism"], item)
    assert json.loads(pbism_result)["compatibilityLevel"] == 1600


def test_bulk_tmdl_parameterization(patched_fabric_workspace, temp_workspace_dir, valid_workspace_id):
    """Bulk item-part preparation applies TMDL replacement after strict match validation."""
    parameter_content = """
key_value_replace:
    - find_key: expression.Server
      replace_value:
        PROD: prod.sql
      item_type: SemanticModel
      item_name: Sales
      match_policy: strict
"""
    _create_semantic_model(temp_workspace_dir, "Sales", {"definition/expressions.tmdl": TMDL_EXPRESSIONS})
    workspace = _semantic_model_workspace(
        patched_fabric_workspace, temp_workspace_dir, valid_workspace_id, parameter_content
    )
    item = workspace.repository_items["SemanticModel"]["Sales"]

    parts = workspace._prepare_bulk_item_parts(item, SemanticModelPublisher(workspace))

    expression_part = next(part for part in parts if part["path"].endswith("expressions.tmdl"))
    published_content = base64.b64decode(expression_part["payload"]).decode("utf-8")
    assert published_content == TMDL_EXPRESSIONS.replace('"dev.sql" meta', '"prod.sql" meta')


def test_bulk_tmdl_strict_failure_blocks_part_preparation(
    patched_fabric_workspace, temp_workspace_dir, valid_workspace_id
):
    """A strict TMDL match failure aborts bulk item-part preparation."""
    parameter_content = """
key_value_replace:
    - find_key: expression.Missing
      replace_value:
        PROD: prod.sql
      item_type: SemanticModel
      item_name: Sales
      match_policy: strict
"""
    _create_semantic_model(temp_workspace_dir, "Sales", {"definition/expressions.tmdl": TMDL_EXPRESSIONS})
    workspace = _semantic_model_workspace(
        patched_fabric_workspace, temp_workspace_dir, valid_workspace_id, parameter_content
    )
    item = workspace.repository_items["SemanticModel"]["Sales"]

    with pytest.raises(ParameterFileError, match="found no match"):
        workspace._prepare_bulk_item_parts(item, SemanticModelPublisher(workspace))


@pytest.mark.parametrize(
    ("expression_files", "expected_error"),
    [
        ({}, "found no match"),
        ({"definition/expressions.tmdl": TMDL_EXPRESSIONS}, None),
        (
            {"definition/expressions.tmdl": TMDL_EXPRESSIONS, "definition/more.tmdl": TMDL_EXPRESSIONS},
            "found 2 matches",
        ),
    ],
)
def test_strict_match_policy_across_tmdl_files(
    patched_fabric_workspace, temp_workspace_dir, valid_workspace_id, expression_files, expected_error
):
    """Strict match_policy counts TMDL matches across all applicable item files."""
    parameter_content = """
key_value_replace:
    - find_key: expression.Server
      replace_value:
        PROD: prod.sql
      item_name: Sales
      match_policy: strict
"""
    files = {"definition/model.tmdl": "model Model\n\tculture: en-US\n", **expression_files}
    _create_semantic_model(temp_workspace_dir, "Sales", files)
    workspace = _semantic_model_workspace(
        patched_fabric_workspace, temp_workspace_dir, valid_workspace_id, parameter_content
    )
    item = workspace.repository_items["SemanticModel"]["Sales"]

    if expected_error is None:
        check_key_value_match_policy(workspace, item, _parameterizable_files(item))
        return

    with pytest.raises(ParameterFileError, match=expected_error) as exc_info:
        check_key_value_match_policy(workspace, item, _parameterizable_files(item))
    message = str(exc_info.value)
    assert "expression.Server" in message
    assert "SemanticModel 'Sales'" in message
    if len(expression_files) == 2:
        assert "expressions.tmdl (1)" in message
        assert "more.tmdl (1)" in message


@pytest.mark.parametrize(
    ("expression_files", "expected_log", "log_level"),
    [
        ({}, "found no match", "DEBUG"),
        (
            {"definition/expressions.tmdl": TMDL_EXPRESSIONS, "definition/more.tmdl": TMDL_EXPRESSIONS},
            "found 2 matches",
            "WARNING",
        ),
    ],
)
def test_lenient_match_policy_logs_for_tmdl(
    patched_fabric_workspace, temp_workspace_dir, valid_workspace_id, caplog, expression_files, expected_log, log_level
):
    """Lenient match_policy logs missing or duplicate TMDL matches and continues."""
    parameter_content = """
key_value_replace:
    - find_key: expression.Server
      replace_value:
        PROD: prod.sql
      item_name: Sales
"""
    files = {"definition/model.tmdl": "model Model\n", **expression_files}
    _create_semantic_model(temp_workspace_dir, "Sales", files)
    workspace = _semantic_model_workspace(
        patched_fabric_workspace, temp_workspace_dir, valid_workspace_id, parameter_content
    )
    item = workspace.repository_items["SemanticModel"]["Sales"]

    with caplog.at_level("DEBUG", logger="fabric_cicd._parameter._utils"):
        check_key_value_match_policy(workspace, item, _parameterizable_files(item))
    assert any(record.levelname == log_level and expected_log in record.getMessage() for record in caplog.records)

    for file in _parameterizable_files(item):
        if file.name != "model.tmdl":
            assert '"prod.sql" meta' in workspace._replace_parameters(file, item)


def test_strict_match_policy_ignores_items_outside_filters(
    patched_fabric_workspace, temp_workspace_dir, valid_workspace_id
):
    """Items outside a strict entry's filters are not counted."""
    parameter_content = """
key_value_replace:
    - find_key: expression.Server
      replace_value:
        PROD: prod.sql
      item_name: Sales
      match_policy: strict
"""
    _create_semantic_model(temp_workspace_dir, "Sales", {"definition/expressions.tmdl": TMDL_EXPRESSIONS})
    _create_semantic_model(temp_workspace_dir, "Finance", {"definition/model.tmdl": "model Model\n"})
    workspace = _semantic_model_workspace(
        patched_fabric_workspace, temp_workspace_dir, valid_workspace_id, parameter_content
    )
    finance = workspace.repository_items["SemanticModel"]["Finance"]

    check_key_value_match_policy(workspace, finance, _parameterizable_files(finance))


def test_strict_match_policy_failure_blocks_standard_publish(
    patched_fabric_workspace, temp_workspace_dir, valid_workspace_id, mock_endpoint
):
    """A strict TMDL match failure prevents the item definition from being sent to Fabric."""
    parameter_content = """
key_value_replace:
    - find_key: expression.Missing
      replace_value:
        PROD: prod.sql
      item_name: Sales
      match_policy: strict
"""
    _create_semantic_model(temp_workspace_dir, "Sales", {"definition/expressions.tmdl": TMDL_EXPRESSIONS})
    workspace = _semantic_model_workspace(
        patched_fabric_workspace, temp_workspace_dir, valid_workspace_id, parameter_content
    )
    mock_endpoint.invoke.reset_mock()

    with pytest.raises(ParameterFileError, match="found no match"):
        workspace._publish_item(item_name="Sales", item_type="SemanticModel")
    mock_endpoint.invoke.assert_not_called()


def test_strict_failure_skips_binding_for_deployed_model_but_binds_successful_model(
    patched_fabric_workspace, temp_workspace_dir, valid_workspace_id, mock_endpoint
):
    parameter_content = """
key_value_replace:
    - find_key: expression.Missing
      replace_value:
        PROD: prod.sql
      item_name: Rejected
      match_policy: strict
"""
    _create_semantic_model(temp_workspace_dir, "Rejected", {"definition/expressions.tmdl": TMDL_EXPRESSIONS})
    _create_semantic_model(temp_workspace_dir, "Accepted", {"definition/expressions.tmdl": TMDL_EXPRESSIONS})
    workspace = _semantic_model_workspace(
        patched_fabric_workspace, temp_workspace_dir, valid_workspace_id, parameter_content
    )
    rejected = workspace.repository_items["SemanticModel"]["Rejected"]
    accepted = workspace.repository_items["SemanticModel"]["Accepted"]
    rejected.guid = "rejected-model-guid"
    accepted.guid = "accepted-model-guid"
    workspace.environment_parameter["semantic_model_binding"] = {
        "default": {"connection_id": {"PROD": "target-connection-id"}}
    }

    def invoke(method, url, **_kwargs):
        if method == "GET" and url.endswith("/v1/connections"):
            return {
                "body": {
                    "value": [
                        {
                            "id": "target-connection-id",
                            "connectivityType": "ShareableCloud",
                            "connectionDetails": {"type": "SQL", "path": "target"},
                        }
                    ]
                }
            }
        if method == "GET" and url.endswith("/accepted-model-guid/connections"):
            return {"body": {"value": [{"id": "existing-connection", "connectionDetails": {}}]}}
        if method == "POST":
            return {"status_code": 200, "body": {}}
        return {"body": {"value": []}}

    mock_endpoint.invoke.side_effect = invoke

    with pytest.raises(PublishError, match="Failed to publish 1 item"):
        SemanticModelPublisher(workspace).publish_all()

    assert accepted.skip_publish is False
    writes = [call.kwargs["url"] for call in mock_endpoint.invoke.call_args_list if call.kwargs["method"] == "POST"]
    assert any("accepted-model-guid/updateDefinition" in url for url in writes)
    assert not any("rejected-model-guid/updateDefinition" in url for url in writes)
    assert any("accepted-model-guid/bindConnection" in url for url in writes)
    assert not any("rejected-model-guid/bindConnection" in url for url in writes)
