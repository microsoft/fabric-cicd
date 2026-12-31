# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Tests for git diff utilities: get_changed_items() and validate_git_compare_ref()."""

import shutil
import subprocess
import sys
from unittest.mock import patch

import pytest

import fabric_cicd._common._git_diff_utils as git_utils
from fabric_cicd._common._exceptions import InputError
from fabric_cicd._common._validate_input import validate_git_compare_ref

# =============================================================================
# Tests for validate_git_compare_ref()
# =============================================================================


class TestValidateGitCompareRef:
    def test_accepts_common_valid_refs(self):
        assert validate_git_compare_ref("HEAD~1") == "HEAD~1"
        assert validate_git_compare_ref("main") == "main"
        assert validate_git_compare_ref("feature/my_branch") == "feature/my_branch"
        assert validate_git_compare_ref("release/v1.2.3") == "release/v1.2.3"

    def test_rejects_empty_string(self):
        with pytest.raises(InputError):
            validate_git_compare_ref("")

    def test_rejects_whitespace_only(self):
        with pytest.raises(InputError):
            validate_git_compare_ref("   ")

    def test_rejects_dash_prefixed(self):
        with pytest.raises(InputError):
            validate_git_compare_ref("-n")
        with pytest.raises(InputError):
            validate_git_compare_ref("--help")

    def test_rejects_invalid_characters(self):
        with pytest.raises(InputError):
            validate_git_compare_ref("ref;rm -rf /")

    def test_rejects_shell_metacharacters(self):
        """Prevent shell injection via backticks, pipes, dollar signs, etc."""
        for ref in ["$(whoami)", "`id`", "ref|cat /etc/passwd", "ref&echo bad", "ref\nnewline"]:
            with pytest.raises(InputError):
                validate_git_compare_ref(ref)

    def test_rejects_non_string_input(self):
        """Non-string types must be rejected."""
        with pytest.raises(InputError):
            validate_git_compare_ref(123)
        with pytest.raises(InputError):
            validate_git_compare_ref(None)

    def test_accepts_advanced_git_ref_syntax(self):
        """Valid git ref syntax including caret, tilde, and reflog notation."""
        assert validate_git_compare_ref("HEAD^") == "HEAD^"
        assert validate_git_compare_ref("HEAD~3") == "HEAD~3"
        assert validate_git_compare_ref("main@{1}") == "main@{1}"
        assert validate_git_compare_ref("origin/main") == "origin/main"
        assert validate_git_compare_ref("v2.0.0") == "v2.0.0"
        assert validate_git_compare_ref("abc123def") == "abc123def"


# =============================================================================
# Tests for _resolve_git_diff_path()
# =============================================================================


class TestResolveGitDiffPath:
    """Tests for path validation/resolution from git diff output."""

    def test_rejects_absolute_paths(self, tmp_path):
        result = git_utils._resolve_git_diff_path("/etc/passwd", tmp_path, tmp_path)
        assert result is None

    def test_rejects_path_traversal(self, tmp_path):
        result = git_utils._resolve_git_diff_path("../../../etc/passwd", tmp_path, tmp_path)
        assert result is None

    def test_rejects_null_bytes(self, tmp_path):
        result = git_utils._resolve_git_diff_path("file\x00.txt", tmp_path, tmp_path)
        assert result is None

    def test_accepts_valid_relative_path(self, tmp_path):
        sub = tmp_path / "MyItem"
        sub.mkdir()
        result = git_utils._resolve_git_diff_path("MyItem/file.py", tmp_path, tmp_path)
        assert result is not None
        assert result.name == "file.py"

    def test_rejects_path_outside_repo_directory(self, tmp_path):
        """A file under git root but outside the repo subdirectory is rejected."""
        repo_sub = tmp_path / "workspace"
        repo_sub.mkdir()
        result = git_utils._resolve_git_diff_path("other/file.py", tmp_path, repo_sub)
        assert result is None


# =============================================================================
# Tests for _find_platform_item()
# =============================================================================


class TestFindPlatformItem:
    """Tests for .platform file discovery and parsing."""

    def test_finds_platform_in_same_directory(self, tmp_path):
        item_dir = tmp_path / "MyItem.Notebook"
        item_dir.mkdir()
        (item_dir / ".platform").write_text(
            '{"metadata": {"type": "Notebook", "displayName": "MyItem"}}', encoding="utf-8"
        )
        file_path = item_dir / "notebook.py"
        file_path.touch()
        result = git_utils._find_platform_item(file_path, tmp_path)
        assert result == ("MyItem", "Notebook")

    def test_returns_none_when_no_platform_file(self, tmp_path):
        item_dir = tmp_path / "NoItem"
        item_dir.mkdir()
        file_path = item_dir / "file.py"
        file_path.touch()
        result = git_utils._find_platform_item(file_path, tmp_path)
        assert result is None

    def test_returns_none_for_malformed_platform_json(self, tmp_path):
        item_dir = tmp_path / "BadItem"
        item_dir.mkdir()
        (item_dir / ".platform").write_text("not valid json", encoding="utf-8")
        file_path = item_dir / "file.py"
        file_path.touch()
        result = git_utils._find_platform_item(file_path, tmp_path)
        assert result is None

    def test_returns_none_when_metadata_missing_type(self, tmp_path):
        item_dir = tmp_path / "NoType"
        item_dir.mkdir()
        (item_dir / ".platform").write_text(
            '{"metadata": {"displayName": "NoType"}}',
            encoding="utf-8",
        )
        file_path = item_dir / "file.py"
        file_path.touch()
        result = git_utils._find_platform_item(file_path, tmp_path)
        assert result is None


# =============================================================================
# Tests for get_changed_items()
# =============================================================================


class TestGetChangedItems:
    """Tests for the public get_changed_items() utility function."""

    def _make_git_diff_output(self, lines: list[str]) -> str:
        return "\n".join(lines)

    def test_returns_changed_items_from_git_diff(self, tmp_path):
        """Returns items detected as modified/added by git diff."""
        # Set up a fake item directory with a .platform file
        item_dir = tmp_path / "MyNotebook.Notebook"
        item_dir.mkdir()
        platform = item_dir / ".platform"
        platform.write_text(
            '{"metadata": {"type": "Notebook", "displayName": "MyNotebook"}}',
            encoding="utf-8",
        )
        changed_file = item_dir / "notebook.py"
        changed_file.write_text("print('hello')", encoding="utf-8")

        diff_output = self._make_git_diff_output(["M\tMyNotebook.Notebook/notebook.py"])

        git_root_patch = "fabric_cicd._common._config_validator._find_git_root"

        with (
            patch(git_root_patch, return_value=tmp_path),
            patch("subprocess.run") as mock_run,
        ):
            mock_run.return_value.stdout = diff_output
            mock_run.return_value.returncode = 0

            result = git_utils.get_changed_items(tmp_path)

        assert result == ["MyNotebook.Notebook"]

    def test_returns_empty_list_when_no_changes(self, tmp_path):
        """Returns an empty list when git diff reports no changed files."""
        git_root_patch = "fabric_cicd._common._config_validator._find_git_root"

        with (
            patch(git_root_patch, return_value=tmp_path),
            patch("subprocess.run") as mock_run,
        ):
            mock_run.return_value.stdout = ""
            mock_run.return_value.returncode = 0

            result = git_utils.get_changed_items(tmp_path)

        assert result == []

    def test_returns_empty_list_when_git_root_not_found(self, tmp_path):
        """Returns an empty list and logs a warning when no git root is found."""
        git_root_patch = "fabric_cicd._common._config_validator._find_git_root"

        with patch(git_root_patch, return_value=None):
            result = git_utils.get_changed_items(tmp_path)

        assert result == []

    def test_returns_empty_list_when_git_diff_fails(self, tmp_path):
        """Returns an empty list and logs a warning when git diff fails."""
        import subprocess

        git_root_patch = "fabric_cicd._common._config_validator._find_git_root"

        with (
            patch(git_root_patch, return_value=tmp_path),
            patch("subprocess.run", side_effect=subprocess.CalledProcessError(1, "git", stderr="bad ref")),
        ):
            result = git_utils.get_changed_items(tmp_path)

        assert result == []

    def test_uses_custom_git_compare_ref(self, tmp_path):
        """Passes the custom git_compare_ref to the underlying git command."""
        git_root_patch = "fabric_cicd._common._config_validator._find_git_root"

        with (
            patch(git_root_patch, return_value=tmp_path),
            patch("subprocess.run") as mock_run,
        ):
            mock_run.return_value.stdout = ""
            mock_run.return_value.returncode = 0

            git_utils.get_changed_items(tmp_path, git_compare_ref="main")

        call_args = mock_run.call_args[0][0]
        assert call_args == ["git", "-c", "core.quotePath=false", "diff", "--name-status", "main"]

    def test_excludes_files_outside_repository_directory(self, tmp_path):
        """Files changed outside the configured repository_directory are ignored."""
        outside_dir = tmp_path / "other_repo" / "SomeItem.Notebook"
        outside_dir.mkdir(parents=True)

        diff_output = self._make_git_diff_output(["M\tother_repo/SomeItem.Notebook/item.py"])

        git_root_patch = "fabric_cicd._common._config_validator._find_git_root"

        with (
            patch(git_root_patch, return_value=tmp_path),
            patch("subprocess.run") as mock_run,
        ):
            mock_run.return_value.stdout = diff_output
            mock_run.return_value.returncode = 0

            # Use a subdirectory as the repository_directory so "other_repo" is out of scope
            repo_subdir = tmp_path / "my_workspace"
            repo_subdir.mkdir()
            result = git_utils.get_changed_items(repo_subdir)

        assert result == []

    def test_deduplicates_multiple_files_in_same_item(self, tmp_path):
        """Multiple changed files in the same item should produce a single entry."""
        item_dir = tmp_path / "MyNotebook.Notebook"
        item_dir.mkdir()
        (item_dir / ".platform").write_text(
            '{"metadata": {"type": "Notebook", "displayName": "MyNotebook"}}',
            encoding="utf-8",
        )
        (item_dir / "file1.py").write_text("a", encoding="utf-8")
        (item_dir / "file2.py").write_text("b", encoding="utf-8")

        diff_output = self._make_git_diff_output([
            "M\tMyNotebook.Notebook/file1.py",
            "M\tMyNotebook.Notebook/file2.py",
        ])

        git_root_patch = "fabric_cicd._common._config_validator._find_git_root"

        with (
            patch(git_root_patch, return_value=tmp_path),
            patch("subprocess.run") as mock_run,
        ):
            mock_run.return_value.stdout = diff_output
            mock_run.return_value.returncode = 0
            result = git_utils.get_changed_items(tmp_path)

        assert result == ["MyNotebook.Notebook"]

    def test_handles_renamed_files(self, tmp_path):
        """Renamed files (R status) should be detected via the new path."""
        item_dir = tmp_path / "Renamed.Notebook"
        item_dir.mkdir()
        (item_dir / ".platform").write_text(
            '{"metadata": {"type": "Notebook", "displayName": "Renamed"}}',
            encoding="utf-8",
        )
        (item_dir / "new_name.py").write_text("x", encoding="utf-8")

        diff_output = self._make_git_diff_output(["R100\tOld.Notebook/old.py\tRenamed.Notebook/new_name.py"])

        git_root_patch = "fabric_cicd._common._config_validator._find_git_root"

        with (
            patch(git_root_patch, return_value=tmp_path),
            patch("subprocess.run") as mock_run,
        ):
            mock_run.return_value.stdout = diff_output
            mock_run.return_value.returncode = 0
            result = git_utils.get_changed_items(tmp_path)

        assert result == ["Renamed.Notebook"]

    def test_returns_empty_list_on_timeout(self, tmp_path):
        """A git diff timeout should return an empty list gracefully."""
        import subprocess

        git_root_patch = "fabric_cicd._common._config_validator._find_git_root"

        with (
            patch(git_root_patch, return_value=tmp_path),
            patch("subprocess.run", side_effect=subprocess.TimeoutExpired("git", 30)),
        ):
            result = git_utils.get_changed_items(tmp_path)

        assert result == []

    def test_multiple_distinct_items(self, tmp_path):
        """Changes across multiple items should all be returned."""
        for name, item_type in [("NB1", "Notebook"), ("Pipeline1", "DataPipeline")]:
            item_dir = tmp_path / f"{name}.{item_type}"
            item_dir.mkdir()
            (item_dir / ".platform").write_text(
                f'{{"metadata": {{"type": "{item_type}", "displayName": "{name}"}}}}',
                encoding="utf-8",
            )
            (item_dir / "file.py").write_text("content", encoding="utf-8")

        diff_output = self._make_git_diff_output([
            "M\tNB1.Notebook/file.py",
            "A\tPipeline1.DataPipeline/file.py",
        ])

        git_root_patch = "fabric_cicd._common._config_validator._find_git_root"

        with (
            patch(git_root_patch, return_value=tmp_path),
            patch("subprocess.run") as mock_run,
        ):
            mock_run.return_value.stdout = diff_output
            mock_run.return_value.returncode = 0
            result = git_utils.get_changed_items(tmp_path)

        assert sorted(result) == ["NB1.Notebook", "Pipeline1.DataPipeline"]

    def test_rejects_dangerous_git_compare_ref(self, tmp_path):
        """Passing an invalid git_compare_ref should raise InputError before running git."""
        with pytest.raises(InputError):
            git_utils.get_changed_items(tmp_path, git_compare_ref="--exec=whoami")


# =============================================================================
# Tests against a real git repository (non-ASCII paths)
# =============================================================================


def _git(repo, *args):
    subprocess.run(["git", *args], cwd=repo, check=True, capture_output=True)


def _init_repo_with_item(repo, folder, display_name):
    _git(repo, "init", "-q")
    _git(repo, "config", "user.email", "test@example.com")
    _git(repo, "config", "user.name", "test")
    # Pin settings so the test does not depend on the user's git config
    _git(repo, "config", "core.quotePath", "true")
    _git(repo, "config", "commit.gpgsign", "false")
    item_dir = repo / folder
    item_dir.mkdir()
    (item_dir / ".platform").write_text(
        f'{{"metadata": {{"type": "Notebook", "displayName": "{display_name}"}}}}',
        encoding="utf-8",
    )
    (item_dir / "notebook.py").write_text("print('hello')\n", encoding="utf-8")
    _git(repo, "add", "-A")
    _git(repo, "commit", "-q", "-m", "init")
    return item_dir


@pytest.mark.skipif(shutil.which("git") is None, reason="git is not installed")
class TestNonAsciiPathsWithRealGit:
    """git quotes non-ASCII paths by default; items must still be detected."""

    def test_detects_modified_item_with_non_ascii_folder(self, tmp_path):
        """A modified file under a non-ASCII item folder is detected."""
        item_dir = _init_repo_with_item(tmp_path, "Café.Notebook", "Café")
        (item_dir / "notebook.py").write_text("print('changed')\n", encoding="utf-8")

        changed, deleted = git_utils._resolve_changed_items(tmp_path, "HEAD")

        assert changed == ["Café.Notebook"]
        assert deleted == []

    def test_detects_deleted_item_with_non_ascii_folder(self, tmp_path):
        """A deleted non-ASCII item is detected from its .platform file."""
        _init_repo_with_item(tmp_path, "日本語.Notebook", "日本語")
        _git(tmp_path, "rm", "-r", "-q", "日本語.Notebook")

        changed, deleted = git_utils._resolve_changed_items(tmp_path, "HEAD")

        assert changed == []
        assert deleted == ["日本語.Notebook"]

    @pytest.mark.skipif(sys.platform == "win32", reason="needs bytes arguments to subprocess")
    def test_non_utf8_path_does_not_block_detection(self, tmp_path):
        """A path that is not valid UTF-8 must not stop other items from being detected."""
        item_dir = _init_repo_with_item(tmp_path, "Plain.Notebook", "Plain")
        blob = subprocess.run(
            ["git", "hash-object", "-w", "--stdin"], cwd=tmp_path, input=b"x", check=True, capture_output=True
        ).stdout.strip()
        _git(tmp_path, "update-index", "--add", "--cacheinfo", b"100644," + blob + b",caf\xe9.txt")
        _git(tmp_path, "commit", "-q", "-m", "add latin-1 file")
        _git(tmp_path, "rm", "-q", "--cached", b"caf\xe9.txt")
        (item_dir / "notebook.py").write_text("print('changed')\n", encoding="utf-8")

        changed, deleted = git_utils._resolve_changed_items(tmp_path, "HEAD")

        assert changed == ["Plain.Notebook"]
        assert deleted == []


# =============================================================================
# Tests against a real git repository (deleted and moved files)
# =============================================================================


def _add_item(repo, folder, item_type, files=("content.txt",)):
    item_dir = repo / folder
    item_dir.mkdir(parents=True)
    display_name = item_dir.name.split(".")[0]
    (item_dir / ".platform").write_text(
        f'{{"metadata": {{"type": "{item_type}", "displayName": "{display_name}"}}}}', encoding="utf-8"
    )
    for file in files:
        (item_dir / file).parent.mkdir(parents=True, exist_ok=True)
        # Unique content, so that git pairs the right files when it detects renames
        (item_dir / file).write_text(f"{folder}/{file}\n" * 20, encoding="utf-8")
    return item_dir


def _commit_all(repo):
    _git(repo, "add", "-A")
    _git(repo, "commit", "-q", "-m", "update")


@pytest.mark.skipif(shutil.which("git") is None, reason="git is not installed")
class TestRemovedFilesWithRealGit:
    """An item that lost a file must be published again, unless the item is gone too."""

    # Without rename detection, git reports a move as a deletion and an addition
    @pytest.fixture(params=["true", "false"], ids=["renames", "no-renames"])
    def repo(self, tmp_path, request):
        _init_repo_with_item(tmp_path, "Plain.Notebook", "Plain")
        _git(tmp_path, "config", "diff.renames", request.param)
        return tmp_path

    def test_deleted_file(self, repo):
        """Deleting one file of an item reports the item as changed."""
        env_dir = _add_item(repo, "Env.Environment", "Environment", ["Libraries/CustomLibraries/old.whl", "keep.yml"])
        _commit_all(repo)
        (env_dir / "Libraries/CustomLibraries/old.whl").unlink()
        _commit_all(repo)

        changed, deleted = git_utils._resolve_changed_items(repo, "HEAD~1")

        assert changed == ["Env.Environment"]
        assert deleted == []

    def test_file_moved_between_items(self, repo):
        """Moving a file reports both the item it left and the item it joined."""
        source_dir = _add_item(repo, "Source.Environment", "Environment", ["lib.whl", "keep.yml"])
        target_dir = _add_item(repo, "Target.Environment", "Environment")
        _commit_all(repo)
        (source_dir / "lib.whl").rename(target_dir / "lib.whl")
        _commit_all(repo)

        changed, deleted = git_utils._resolve_changed_items(repo, "HEAD~1")

        assert sorted(changed) == ["Source.Environment", "Target.Environment"]
        assert deleted == []

    def test_file_moved_out_of_repository_directory(self, repo):
        """Moving a file out of the configured directory reports the item it left."""
        item_dir = _add_item(repo, "workspace/Env.Environment", "Environment", ["lib.whl", "keep.yml"])
        _commit_all(repo)
        (item_dir / "lib.whl").rename(repo / "lib.whl")
        _commit_all(repo)

        changed, deleted = git_utils._resolve_changed_items(repo / "workspace", "HEAD~1")

        assert changed == ["Env.Environment"]
        assert deleted == []

    def test_deleted_item(self, repo):
        """Deleting a whole item does not report it as changed."""
        item_dir = _add_item(repo, "Env.Environment", "Environment", ["lib.whl", "keep.yml"])
        _commit_all(repo)
        shutil.rmtree(item_dir)
        _commit_all(repo)

        changed, deleted = git_utils._resolve_changed_items(repo, "HEAD~1")

        assert changed == []
        assert deleted == ["Env.Environment"]

    def test_deleted_nested_item(self, repo):
        """Deleting a child item does not report its parent item as changed."""
        parent_dir = _add_item(repo, "House.Eventhouse", "Eventhouse")
        child_dir = _add_item(parent_dir, ".children/Base.KQLDatabase", "KQLDatabase")
        _commit_all(repo)
        shutil.rmtree(child_dir)
        _commit_all(repo)

        changed, deleted = git_utils._resolve_changed_items(repo, "HEAD~1")

        assert changed == []
        assert deleted == ["Base.KQLDatabase"]

    def test_deleted_file_of_nested_item_kept_without_its_parent(self, repo):
        """Deleting the parent item does not hide a file deleted from a child item that is kept."""
        parent_dir = _add_item(repo, "House.Eventhouse", "Eventhouse")
        child_dir = _add_item(parent_dir, ".children/Base.KQLDatabase", "KQLDatabase", ["schema.kql", "keep.json"])
        _commit_all(repo)
        (parent_dir / ".platform").unlink()
        (parent_dir / "content.txt").unlink()
        (child_dir / "schema.kql").unlink()
        _commit_all(repo)

        changed, deleted = git_utils._resolve_changed_items(repo, "HEAD~1")

        assert changed == ["Base.KQLDatabase"]
        assert deleted == ["House.Eventhouse"]

    def test_moved_nested_item(self, repo):
        """Moving a child item reports the child, not the parent item it left."""
        parent_dir = _add_item(repo, "House.Eventhouse", "Eventhouse")
        child_dir = _add_item(parent_dir, ".children/Base.KQLDatabase", "KQLDatabase")
        _commit_all(repo)
        child_dir.rename(repo / "Base.KQLDatabase")
        _commit_all(repo)

        changed, _ = git_utils._resolve_changed_items(repo, "HEAD~1")

        assert changed == ["Base.KQLDatabase"]
