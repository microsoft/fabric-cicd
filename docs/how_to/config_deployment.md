# Configuration Deployment

## Overview

Configuration-based deployment provides an alternative way to manage the deployment of Fabric items across multiple environments. Instead of using the traditional approach of defining a workspace object with various parameters and then running the publish/unpublish functions, this approach centralizes all deployment settings in a single YAML configuration file and simplifies the deployment into one function call.

Configuration file location (supports any location in the Git repository):

```
C:/dev/workspace
    /HelloWorld.Notebook
        ...
    /GoodbyeWorld.Notebook
        ...
    /config.yml
```

Basic example of configuration-based deployment:

> **Note:** All parameters except `config_file_path` must be passed as keyword arguments to `deploy_with_config()`.

```python
from fabric_cicd import deploy_with_config
from azure.identity import AzureCliCredential

# Deploy using a config file
deploy_with_config(
    config_file_path="C:/dev/workspace/config.yml",  # required
    token_credential=AzureCliCredential(),  # required
    environment="dev"
)
```

Raise a [feature request](https://github.com/microsoft/fabric-cicd/issues/new?template=2-feature.yml) for additional capabilities or a [bug report](https://github.com/microsoft/fabric-cicd/issues/new?template=1-bug.yml) for issues.

## Configuration File Setup

The configuration file includes several sections with configurable settings for different aspects of the deployment process.

> **Note:** Configuration values can be specified in two ways: as a single value (applied to any target environment provided) or as an environment mapping. Both approaches can be used within the same configuration file — for example, using environment mappings for workspace IDs while keeping a single value for repository directory.

### Core Settings

The `core` section is **required** as it defines the fundamental settings for the deployment, most importantly the **target workspace** and **repository directory**. Other optional settings can be configured within the `core` section, including **item types in scope** and **parameter**.

```yaml
core:
    # Only one workspace identifier field is required
    workspace: <workspace_name>

    workspace_id: <workspace_id>

    # Required - path to the directory containing Fabric items
    repository_directory: <rel_or_abs_path_of_repo_dir>

    # Optional - specific item types to include in deployment
    item_types_in_scope:
        - <item_type_1>
        - <item_type_2>
        - <item_type..>

    # Optional - path to parameter file
    parameter: <rel_or_abs_path_of_param_file>
```

<span class="md-h4-nonanchor">With environment mapping:</span>

```yaml
core:
    # Only one workspace identifier field is required
    workspace:
        <env_1>: <env_1_workspace_name>
        <env..>: <env.._workspace_name>

    workspace_id:
        <env_1>: <env_1_workspace_id>
        <env..>: <env.._workspace_id>

    # Required - path to the directory containing Fabric items
    repository_directory:
        <env_1>: <rel_or_abs_path_of_repo_dir_1>
        <env..>: <rel_or_abs_path_of_repo_dir..>

    # Optional - specific item types to include in deployment
    item_types_in_scope:
        <env_1>:
            - <item_type_1>
            - <item_type..>
        <env..>:
            - <item_type_1>
            - <item_type..>

    # Optional - path to parameter file
    parameter:
        <env_1>: <rel_or_abs_path_of_param_file_1>
        <env..>: <rel_or_abs_path_of_param_file..>
```

<span class="md-h4-nonanchor">Required Fields:</span>

- **Workspace Identifier:**
    - Workspace ID takes precedence over workspace name when both are provided.
    - `workspace_id` must be a valid string GUID.
- **Repository Directory Path:**
    - Supports relative or absolute path.
    - Relative path must be relative to the `config.yml` file location.
    - The resolved path must be within the same git repository as the `config.yml` file. If the `config.yml` file is not in a git repository, the resolved path must be within the `config.yml` file directory.

<span class="md-h4-nonanchor">Optional Fields:</span>

- **Item Types in Scope:**
    - If `item_types_in_scope` is not specified, all item types will be included by default.
    - Item types must be provided as a list; use `-` or `[]` notation.
    - Only accepts supported item types.
- **Parameter Path:**
    - Supports relative or absolute path.
    - Relative path must be relative to the `config.yml` file location.
    - The resolved path must be within the same git repository as the `config.yml` file. If the `config.yml` file is not in a git repository, the resolved path must be within the `config.yml` file directory.

### Publish Settings

The `publish` section is optional and controls item publishing behavior. If this section is omitted entirely, publishing will run with **default behavior — all items published, no exclusions.** It includes various optional settings to enable/disable publishing operations or selectively publish items.

> **Note:** `folder_exclude_regex` and `folder_path_to_include` are mutually exclusive — providing both for the same environment will result in a validation error. For detailed information about folder and item filtering behavior, see [Selective Deployment Features](optional_feature.md#selective-deployment-features).

```yaml
publish:
    # Optional - name of the DeploymentPlan to apply (bulk publish mode only)
    deployment_plan: <plan_name>

    # Optional - pattern to exclude items from publishing (no feature flag required)
    exclude_regex: <regex_pattern_string>

    # Optional - pattern to exclude specific folder paths with items from publishing (requires feature flags)
    folder_exclude_regex: <regex_pattern_string>

    # Optional - specific folder paths with items to publish (requires feature flags)
    folder_path_to_include:
        - </subfolder_1>
        - </subfolder_2>
        - </subfolder_2/subfolder_3> # publish items found in nested folder - subfolder_3

    # Optional - specific items to publish (requires feature flags)
    items_to_include:
        - <item_name.item_type_1>
        - <item_name.item_type..>

    # Optional - pattern to exclude Lakehouse shortcuts from publishing (requires feature flags)
    shortcut_exclude_regex: <regex_pattern_string>

    # Optional - control publishing by environment
    skip: <bool_value>
```

<span class="md-h4-nonanchor">With environment mapping:</span>

```yaml
publish:
    # Optional - select a different deployment plan for each environment
    deployment_plan:
        <env_1>: <plan_name_1>
        <env..>: <plan_name..>

    # Optional - pattern to exclude items from publishing
    exclude_regex:
        <env_1>: <regex_pattern_string_1>
        <env..>: <regex_pattern_string..>

    # Optional - pattern to exclude specific folder paths with items from publishing (requires feature flags)
    folder_exclude_regex:
        <env_1>: <regex_pattern_string_1>
        <env..>: <regex_pattern_string..>

    # Optional - specific folder paths with items to publish (requires feature flags)
    folder_path_to_include:
        <env_1>:
            - </subfolder_1>
            - </subfolder_2/subfolder_3>
        <env..>:
            - </subfolder_1>

    # Optional - specific items to publish (requires feature flags)
    items_to_include:
        <env_1>:
            - <item_name.item_type_1>
            - <item_name.item_type..>
        <env..>:
            - <item_name.item_type_1>
            - <item_name.item_type..>

    # Optional - pattern to exclude Lakehouse shortcuts from publishing (requires feature flags)
    shortcut_exclude_regex:
        <env_1>: <regex_pattern_string_1>
        <env..>: <regex_pattern_string..>

    # Optional - control publishing by environment
    skip:
        <env_1>: <bool_value>
        <env..>: <bool_value>
```

### Unpublish Settings

The `unpublish` section is optional and controls item unpublishing behavior. If this section is omitted entirely, unpublishing will run with **default behavior — all orphan items unpublished, no exclusions.** It includes various optional settings to enable/disable unpublishing or selectively unpublish items.

```yaml
unpublish:
    # Optional - pattern to exclude items from unpublishing (no feature flag required)
    exclude_regex: <regex_pattern_string>

    # Optional - specific items to unpublish (requires feature flags)
    items_to_include:
        - <item_name.item_type_1>
        - <item_name.item_type..>

    # Optional - control unpublishing by environment
    skip: <bool_value>
```

<span class="md-h4-nonanchor">With environment mapping:</span>

```yaml
unpublish:
    # Optional - pattern to exclude items from unpublishing
    exclude_regex:
        <env_1>: <regex_pattern_string_1>
        <env..>: <regex_pattern_string..>

    # Optional - specific items to unpublish (requires feature flags)
    items_to_include:
        <env_1>:
            - <item_name.item_type_1>
            - <item_name.item_type..>
        <env..>:
            - <item_name.item_type_1>
            - <item_name.item_type..>

    # Optional - control unpublishing by environment
    skip:
        <env_1>: <bool_value>
        <env..>: <bool_value>
```

> **Warning:** While selective deployment is supported in fabric-cicd, it is not recommended due to potential issues with dependency management.

### Features Setting

The `features` section is optional and allows you to set a list of specific feature flags.

```yaml
features:
    - <feature_flag_1>
    - <feature_flag..>
```

<span class="md-h4-nonanchor">With environment mapping:</span>

```yaml
features:
    <env_1>:
        - <feature_flag_1>
        - <feature_flag..>
    <env..>:
        - <feature_flag_1>
        - <feature_flag..>
```

### Constants Setting

The `constants` section is optional and allows you to override supported library constants.

```yaml
constants:
    CONSTANT_NAME: <constant_value>
```

<span class="md-h4-nonanchor">With environment mapping:</span>

```yaml
constants:
    CONSTANT_NAME:
        <env_1>: <constant_value_1>
        <env..>: <constant_value..>
```

<span class="md-h4-nonanchor">Dictionary-valued constants:</span>

A dictionary value in the `constants` section is always read as an environment mapping. Constants whose value is itself a dictionary, such as `EXTRA_HEADERS`, must therefore use the environment mapping format. See [Custom HTTP Headers](optional_feature.md#custom-http-headers).

```yaml
constants:
    EXTRA_HEADERS:
        <env_1>:
            <header_name>: <header_value>
        <env..>: {}
```

## Environment-Specific Values

All configuration fields support environment-specific values using a mapping format:

```yaml
core:
    workspace_id:
        dev: "dev-workspace-id"
        test: "test-workspace-id"
        prod: "prod-workspace-id"
```

### Required vs Optional Fields

Fields are categorized as **required** or **optional**, which affects how missing environment values are handled when environment is passed into `deploy_with_config()`:

> **Note:** When the `publish` or `unpublish` sections are omitted entirely, both operations run by default. To skip either operation, explicitly set `skip: true` for that section.

| Field                                   | Required | Environment Missing Behavior*    |
| --------------------------------------- | -------- | ------------------------------- |
| `core.workspace_id` or `core.workspace` | ✅       | Validation error                |
| `core.repository_directory`             | ✅       | Validation error                |
| `core.item_types_in_scope`              | ❌       | Warning logged, setting skipped |
| `core.parameter`                        | ❌       | Warning logged, setting skipped |
| `publish.deployment_plan`               | ❌       | Debug logged, setting skipped   |
| `publish.exclude_regex`                 | ❌       | Debug logged, setting skipped   |
| `publish.folder_exclude_regex`          | ❌       | Debug logged, setting skipped   |
| `publish.shortcut_exclude_regex`        | ❌       | Debug logged, setting skipped   |
| `publish.folder_path_to_include`        | ❌       | Debug logged, setting skipped   |
| `publish.items_to_include`              | ❌       | Debug logged, setting skipped   |
| `publish.skip`                          | ❌       | Defaults to `False`             |
| `unpublish.exclude_regex`               | ❌       | Debug logged, setting skipped   |
| `unpublish.items_to_include`            | ❌       | Debug logged, setting skipped   |
| `unpublish.skip`                        | ❌       | Defaults to `False`             |
| `features`                              | ❌       | Warning logged, setting skipped |
| `constants`                             | ❌       | Warning logged, setting skipped |

*With the `enable_strict_environment_mapping` feature flag set, a missing environment in an optional field is a validation error, and nothing is logged for it. See [Strict Environment Mapping](#strict-environment-mapping).

If `publish.deployment_plan` has no value for the target environment, publishing proceeds without executing a deployment plan; publishing itself is not skipped.

### Selective Environment Configuration

Optional fields allow you to apply settings to specific environments without affecting others. This is useful when you want different behavior per environment:

```yaml
core:
    workspace_id:
        dev: "dev-workspace-id"
        test: "test-workspace-id"
        prod: "prod-workspace-id"
    repository_directory: "./workspace" # Same for all environments

publish:
    # Only exclude legacy folders in prod environment
    folder_exclude_regex:
        prod: "^/legacy_.*"
        # dev and test not specified - no folder exclusion applied

    # Skip publish in dev, run in test and prod
    skip:
        dev: true
        # test and prod default to false
```

In this example:

- Deploying to `dev`: No folder exclusion applied, `skip` = `true`
- Deploying to `test`: No folder exclusion applied, `skip` = `false`
- Deploying to `prod`: `folder_exclude_regex` = `"^/legacy_.*"`, `skip` = `false`

### Logging Behavior

When an optional field uses environment mapping and does not include the target environment:

- **Important optional fields** (`item_types_in_scope`, `parameter`): A **warning** is logged to alert users that the setting is being skipped.
- **Other optional fields**: A **debug** message is logged, visible only when debug logging is enabled.

Example log output when deploying to `prod` with the configuration above:

```
[Debug] - No value for 'folder_exclude_regex' in environment 'prod'. Available environments: ['dev']. This setting will be skipped.
```

To enable debug logging:

```python
from fabric_cicd import change_log_level
change_log_level()
```

### Strict Environment Mapping

A missing environment in an optional field can widen a deployment. For example, a missing environment in `core.item_types_in_scope` deploys every item type, and a missing environment in `unpublish.skip` runs the unpublish step.

To make a missing environment a validation error, set the `enable_strict_environment_mapping` [feature flag](optional_feature.md#feature-flags). You can set it with `append_feature_flag()` or in the `features` section of the configuration file. With the flag set, validation reports every optional field that leaves out the target environment, and the deployment stops before anything is published:

```
'core.item_types_in_scope' is not set for environment 'prod'. Available environments: ['dev']. Without strict mapping, the setting for that environment is ignored. Add 'prod' to the mapping, or set it to null to keep the default.
```

The check covers every optional field in the [Required vs Optional Fields](#required-vs-optional-fields) table, including `features` and each key under `constants`. It checks the target environment only.

If you call `deploy_with_config()` without an `environment`, an environment mapping fails validation, except a mapping under `constants`. Without an environment, such a constant is not applied, and nothing is logged for it. With the flag set, a mapping under `constants` also fails validation.

If you set the flag in the `features` section and a [configuration override](#configuration-override) also sets `features`, the override replaces the whole section. To keep strict mapping, include `enable_strict_environment_mapping` in the `features` of the override. A flag that you set with `append_feature_flag()` stays active, whatever the override contains.

To leave an optional field deliberately not set for an environment, set that environment to `null`. At deployment time, `null` has the same effect as a missing key: fabric-cicd uses the default. Unlike a missing key, `null` passes validation with the flag set:

```yaml
unpublish:
    exclude_regex:
        dev: "^DEBUG.*"
        test: null
        prod: null
```

Before you set `null`, look at what the default does. For some fields, the default is the widest action:

- `core.item_types_in_scope`: every item type is deployed.
- `unpublish.skip`: the unpublish step runs.
- `unpublish.exclude_regex` and `unpublish.items_to_include`: every orphan item in scope can be unpublished.

`null` is valid only as an environment value inside a mapping. A field from the table that is `null` itself, such as `item_types_in_scope: null` or `constants: null`, fails validation, with or without the flag. To leave a field not set for every environment, remove the field.

`null` is not valid for the required fields `core.workspace_id`, `core.workspace` and `core.repository_directory`.

## Sample `config.yml` File

```yaml
core:
    workspace:
        dev: "Fabric-Dev-Engineering"
        test: "Fabric-Test-Engineering"
        prod: "Fabric-Prod-Engineering"

    workspace_id:
        dev: "8b6e2c7a-4c1f-4e3a-9b2e-7d8f2e1a6c3b"
        test: "2f4b9e8d-1a7c-4d3e-b8e2-5c9f7a2d4e1b"
        prod: "7c3e1f8b-2d4a-4b9e-8f2c-1a6c3b7d8e2f"

    repository_directory: "." # relative path

    item_types_in_scope:
        - Notebook
        - DataPipeline
        - Environment
        - Lakehouse

    parameter: "parameter.yml" # relative path

publish:
    # Don't publish items matching this pattern (no feature flag required)
    exclude_regex: "^DONT_DEPLOY.*"

    # Use folder_exclude_regex OR folder_path_to_include, not both for the same environment
    folder_exclude_regex:
        dev: "^/DONT_DEPLOY_FOLDER"

    folder_path_to_include:
        prod:
            - "/DEPLOY_FOLDER"
            - "/DEPLOY_FOLDER/DEPLOY_NESTED_FOLDER"

    items_to_include:
        - "Hello World.Notebook"
        - "Run Hello World.DataPipeline"

    shortcut_exclude_regex:
        test: "^temp_.*"

    skip:
        dev: true
        test: false
        prod: false

unpublish:
    # Don't unpublish items matching this pattern (no feature flag required)
    exclude_regex: "^DEBUG.*"

    skip:
        dev: false
        test: false
        prod: true

features:
    - enable_shortcut_publish
    - enable_experimental_features
    - enable_items_to_include
    - enable_exclude_folder
    - enable_include_folder
    - enable_shortcut_exclude

constants:
    DEFAULT_API_ROOT_URL: "https://api.fabric.microsoft.com"
```

## Configuration File Deployment

### Basic Usage

```python
from fabric_cicd import deploy_with_config
from azure.identity import AzureCliCredential

# Deploy using a config file
deploy_with_config(
    config_file_path="path/to/config.yml",  # required
    token_credential=AzureCliCredential(),  # required
    environment="dev"  # optional (recommended)
)
```

### Custom Authentication

```python
from fabric_cicd import deploy_with_config
from azure.identity import ClientSecretCredential

# Create a credential
credential = ClientSecretCredential(
    tenant_id="your-tenant-id",
    client_id="your-client-id",
    client_secret="your-client-secret"
)

# Deploy with custom credential
deploy_with_config(
    config_file_path="path/to/config.yml",
    token_credential=credential,
    environment="prod"
)
```

### Configuration Override

The `config_override` parameter in `deploy_with_config()` allows you to dynamically modify configuration values at runtime without changing the base configuration file. This is particularly useful for debugging or making temporary deployment adjustments.

```python
from fabric_cicd import deploy_with_config
from azure.identity import AzureCliCredential

config_override_dict = {
    "core": {
        "item_types_in_scope": ["Notebook", "DataPipeline"]
    },
    "publish": {
        "skip": {
            "dev": False
        }
    }
}

# Deploy with configuration override
deploy_with_config(
    config_file_path="path/to/config.yml",
    token_credential=AzureCliCredential(),
    environment="dev",
    config_override=config_override_dict
)
```

**Important Considerations:**

- **Caution:** Exercise caution when overriding configuration values for _production_ environments.
- **Support:** Configuration overrides are supported for all sections and settings in the configuration file.
- **Rules:**
    - Existing values can be overridden for any field in the configuration.
    - New values can only be added for optional fields that aren't present in the original configuration.
    - Required fields must exist in the original configuration in order to override.

## Deploying with the Fabric CLI

The [Microsoft Fabric CLI](https://microsoft.github.io/fabric-cli/) (`fab`) provides a [`deploy` command](https://microsoft.github.io/fabric-cli/commands/fs/deploy/) that integrates directly with fabric-cicd. It lets you deploy multiple Fabric items into a workspace from the command line — no Python code required — while using the exact same `config.yml` and `parameter.yml` files described on this page.

This is a great option when you want to:

- Run deployments from a terminal, shell script, or CI/CD pipeline step without writing Python.
- Reuse an existing fabric-cicd configuration file across both the Python API and the CLI.
- Combine deployments with other Fabric CLI operations (for example, exporting items with `fab export`).

### Installation

Install the Fabric CLI from PyPI:

```bash
pip install ms-fabric-cli
```

### Usage

```bash
fab deploy --config <config_file> [--target_env <environment>] [--params <parameters>] [--bulk_publish] [--force]
```

Refer to the [Fabric CLI `deploy` command documentation](https://microsoft.github.io/fabric-cli/commands/fs/deploy/) for the complete list of behaviors and options.

### Examples

<span class="md-h4-nonanchor">Deploy to a specific environment:</span>

```bash
fab deploy --config config.yml --target_env prod
```

<span class="md-h4-nonanchor">Deploy with runtime configuration overrides:</span>

```bash
fab deploy --config config.yml --target_env test -P config_override='{"core":{"item_types_in_scope":["Notebook"]}}'
```

<span class="md-h4-nonanchor">Deploy without confirmation prompts (useful in pipelines):</span>

```bash
fab deploy --config config.yml --target_env dev --force
```

<span class="md-h4-nonanchor">Deploy using bulk publish (experimental):</span>

```bash
fab deploy --config config.yml --target_env dev --bulk_publish
```

The `--bulk_publish` flag enables [bulk publish](optional_feature.md#bulk-publish) mode, which deploys all items in a single bulk import API call instead of one at a time. When set, the CLI automatically turns on the required `enable_experimental_features` and `enable_bulk_publish` fabric-cicd feature flags for you — no need to add them to the `features` section of your `config.yml`. As this relies on the fabric-cicd bulk import (beta) API, it is experimental and recommended for non-production environments only.

## Troubleshooting Guide

The configuration file undergoes validation prior to reaching the deployment phase. Here are some common issues that may occur:

1. **File Not Found:** Ensure the configuration file path is correct and accessible (must be an absolute path).

2. **Invalid YAML:** Check YAML syntax for errors (indentation, missing quotes, etc.).

3. **Missing Required Fields:** Ensure the `core` section is present and contains the required fields (workspace identifier, repository directory path).

4. **Path Resolution Errors:** Relative paths are resolved relative to the `config.yml` file location. Check that path inputs are valid and accessible.

5. **Environment Not Found:** The `environment` parameter must match one of the environment keys (e.g., "dev", "test", "prod") used in the configuration mappings for required fields (`workspace`/`workspace_id`, `repository_directory`).
