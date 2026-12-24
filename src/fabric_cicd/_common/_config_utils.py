# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Utilities for YAML-based deployment configuration."""

import contextlib
import logging
from collections.abc import Generator
from typing import Optional, Union

from fabric_cicd import constants
from fabric_cicd._common._config_validator import ConfigValidator
from fabric_cicd._common._validate_env_vars import get_cloud_settings, validate_cloud

logger = logging.getLogger(__name__)


def load_config_file(config_file_path: str, environment: str, config_override: Optional[dict] = None) -> dict:
    """Load and validate YAML configuration file.

    Args:
        config_file_path: Path to the YAML config file
        environment: Target environment for deployment
        config_override: Optional dictionary to override specific configuration values

    Returns:
        Parsed and validated configuration dictionary
    """
    validator = ConfigValidator()
    return validator.validate_config_file(config_file_path, environment, config_override)


def get_config_value(config_section: dict, key: str, environment: str) -> Optional[Union[str, list, bool]]:
    """Extract a value from config, handling both single and environment-specific formats.

    Args:
        config_section: The config section to extract from
        key: The key to extract
        environment: Target environment

    Returns:
        The extracted value. None if the key is absent, or if the value is an environment mapping that
        leaves out the environment or sets it to null.
    """
    if key not in config_section:
        return None

    value = config_section[key]

    if isinstance(value, dict):
        return value.get(environment)

    return value


def update_setting(
    settings: dict,
    config: dict,
    key: str,
    environment: str,
    default_value: Optional[str] = None,
    output_key: Optional[str] = None,
) -> None:
    """
    Gets a config value using get_config_value and updates the settings dictionary
    if the value is not None.

    Args:
        settings: The settings dictionary to update
        config: The configuration dictionary
        key: The key to extract from the config
        environment: Target environment
        default_value: The default value to set if the config value is None
        output_key: The key to use in the settings dictionary (defaults to `key` if None)
    """
    value = get_config_value(config, key, environment)
    target_key = output_key or key
    if value is not None:
        settings[target_key] = value
    elif default_value is not None:
        settings[target_key] = default_value


def extract_workspace_settings(config: dict, environment: str) -> dict:
    """Extract workspace-specific settings from config for the given environment."""
    environment = environment.strip()
    core = config["core"]
    settings = {}

    # Workspace ID or name - required, validation ensures value exists for target environment
    if "workspace_id" in core:
        settings["workspace_id"] = get_config_value(core, "workspace_id", environment)
        logger.info(f"Using workspace ID '{settings['workspace_id']}'")
    elif "workspace" in core:
        settings["workspace_name"] = get_config_value(core, "workspace", environment)
        logger.info(f"Using workspace '{settings['workspace_name']}'")

    # Repository directory - required, validation ensures value exists for target environment
    if "repository_directory" in core:
        settings["repository_directory"] = get_config_value(core, "repository_directory", environment)

    # Optional settings - a missing target environment or null resolves to None here
    # (for a missing environment, validation logs a warning, or fails with enable_strict_environment_mapping)
    update_setting(settings, core, "item_types_in_scope", environment)
    update_setting(settings, core, "parameter", environment, output_key="parameter_file_path")

    return settings


def extract_publish_settings(config: dict, environment: str) -> dict:
    """Extract publish-specific settings from config for the given environment."""
    settings = {}

    if "publish" in config:
        publish_config = config["publish"]

        # Optional settings - a missing target environment or null resolves to None here
        # (for a missing environment, validation logs debug, or fails with enable_strict_environment_mapping)
        settings_to_update = [
            "deployment_plan",
            "exclude_regex",
            "folder_exclude_regex",
            "folder_path_to_include",
            "items_to_include",
            "shortcut_exclude_regex",
        ]
        for key in settings_to_update:
            update_setting(settings, publish_config, key, environment)

        # Skip defaults to False if setting not found
        update_setting(settings, publish_config, "skip", environment, default_value=False)

    return settings


def extract_unpublish_settings(config: dict, environment: str) -> dict:
    """Extract unpublish-specific settings from config for the given environment."""
    settings = {}

    if "unpublish" in config:
        unpublish_config = config["unpublish"]

        # Optional settings - a missing target environment or null resolves to None here
        # (for a missing environment, validation logs debug, or fails with enable_strict_environment_mapping)
        settings_to_update = [
            "exclude_regex",
            "items_to_include",
        ]
        for key in settings_to_update:
            update_setting(settings, unpublish_config, key, environment)

        # Skip defaults to False if setting not found
        update_setting(settings, unpublish_config, "skip", environment, default_value=False)

    return settings


@contextlib.contextmanager
def config_overrides_scope(config: dict, environment: str) -> Generator[None, None, None]:
    """
    Context manager that applies feature flags and constants
    overrides from config  and guarantees cleanup.

    Feature flags and constants are restored to their pre-call values on exit,
    ensuring no state leaks between deployments.

    Args:
        config: Configuration dictionary
        environment: Target environment for deployment
    """
    # Snapshot current state before any changes
    original_feature_flags = constants.FEATURE_FLAG.copy()
    overridden_keys = {}

    try:
        # Set feature flags
        if "features" in config:
            features = config["features"]
            # A missing environment and an environment set to null both apply no feature flags
            features_list = (features.get(environment) or []) if isinstance(features, dict) else features
            for feature in features_list:
                constants.FEATURE_FLAG.add(feature)
                logger.info(f"Enabled feature flag: {feature}")

        # Apply constants overrides
        if "constants" in config:
            constants_section = config["constants"]

            # Selecting a cloud resets the API URLs to that cloud's defaults; explicit URL overrides below still win
            cloud = get_config_value(constants_section, "FABRIC_CLOUD", environment)
            if cloud is not None:
                cloud = validate_cloud(cloud, "constants.FABRIC_CLOUD")
                settings = get_cloud_settings(cloud)
                for key, value in (
                    ("FABRIC_CLOUD", cloud),
                    ("FABRIC_API_ROOT_URL", settings.fabric_api_root_url),
                    ("DEFAULT_API_ROOT_URL", settings.default_api_root_url),
                ):
                    overridden_keys[key] = getattr(constants, key)
                    setattr(constants, key, value)
                logger.warning(f"Override constant FABRIC_CLOUD = {cloud}")

            for key in list(constants_section.keys()):
                if key == "FABRIC_CLOUD":
                    continue
                value = get_config_value(constants_section, key, environment)
                if value is not None and hasattr(constants, key):
                    overridden_keys.setdefault(key, getattr(constants, key))
                    setattr(constants, key, value)
                    if key == "EXTRA_HEADERS":
                        # Log header names only, values may be sensitive
                        logger.warning(f"Override constant {key} with headers: {', '.join(value)}")
                    else:
                        logger.warning(f"Override constant {key} = {value}")
        yield

    finally:
        # Restore original state — guaranteed even if deployment raises
        constants.FEATURE_FLAG.clear()
        constants.FEATURE_FLAG.update(original_feature_flags)

        for key, original_value in overridden_keys.items():
            setattr(constants, key, original_value)
