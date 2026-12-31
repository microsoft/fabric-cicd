# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Utilities for keeping resolved file system paths within an allowed root directory."""

from pathlib import Path
from typing import Optional, Union


def resolve_within_root(path: Union[str, Path], root: Union[str, Path]) -> Optional[Path]:
    """
    Resolve a path (following any symlinks) and confirm it is contained within root.

    The path is resolved the same way the filesystem would open it: relative paths are
    resolved against the current working directory and are never rebased onto root.

    Args:
        path: The path to resolve.
        root: The directory the resolved path must stay within.

    Returns:
        The resolved absolute path if it is within the resolved root, otherwise None.
    """
    resolved_root = Path(root).resolve()
    resolved_path = Path(path).resolve()
    if resolved_path.is_relative_to(resolved_root):
        return resolved_path
    return None


def is_within_root(path: Union[str, Path], root: Union[str, Path]) -> bool:
    """Return True if the path, once resolved, is contained within the resolved root."""
    return resolve_within_root(path, root) is not None


def find_git_root(path: Union[str, Path]) -> Optional[Path]:
    """Find the root directory of the git repository containing the given path, if any."""
    current = Path(path).resolve()
    while current != current.parent:
        if (current / ".git").exists():
            return current
        current = current.parent
    return None
