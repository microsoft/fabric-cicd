# Optional Features

fabric-cicd has an expected default flow; however, there will always be cases where overriding default behavior is required.

## Feature Flags

For scenarios that aren't supported by default, fabric-cicd offers feature flags. Below is an exhaustive list of currently supported features, grouped by category.

Flags marked as **Experimental** (☑️) require the `enable_experimental_features` flag to be set in addition to the specific flag:

```python
from fabric_cicd import append_feature_flag
append_feature_flag("enable_experimental_features")
append_feature_flag("<specific_flag>")
```

<span class="md-h3-nonanchor">Publish behavior</span>

| Flag Name                                 | Description                                                                                                                                                       | Experimental |
| ----------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------ |
| `enable_bulk_publish`                     | Deploy all items in a single API call instead of one at a time (uses the bulk import beta API)                                                                    | ☑️           |
| `enable_shortcut_publish`                 | Deploy shortcuts with the Lakehouse                                                                                                                               |              |
| `enable_lakehouse_definition_publish`     | Opt in to full Lakehouse definition deployment in standard publishing; bulk publishing always deploys definitions                                                 |              |
| `enable_warehouse_definition_publish`     | Opt in to Warehouse SQL project deployment, including schema, shared queries, and pre/post-deployment scripts                                                     |
| `enable_sqldatabase_definition_publish`   | Opt in to SQL Database SQL project deployment, including schema, shared queries, and project-designated pre/post-deployment scripts                               |              |
| `continue_on_shortcut_failure`            | Allow deployment to continue even when shortcuts fail to publish                                                                                                  |              |
| `enable_eventstream_source_pause`         | Pause an Eventstream's running sources before definition updates and resume them afterward (standard publishing only); required for private endpoint sources       |              |
| `enable_purge_data`                       | Allow existing data to be purged from all Semantic Models in a deployment batch when their updated definitions require it; the models must be refreshed afterward |              |
| `enable_strict_semantic_model_binding`    | If a `semantic_model_binding` connection cannot be bound, fail the deployment instead of only logging the failure                                                 |              |
| `disable_workspace_folder_publish`        | Disable deploying workspace sub folders                                                                                                                            |              |
| `enable_environment_variable_replacement` | Enable the use of pipeline variables for parameterization                                                                                                          |              |

<span class="md-h3-nonanchor">Unpublish behavior</span>

| Flag Name                           | Description                                                                                        |
| ----------------------------------- | -------------------------------------------------------------------------------------------------- |
| `enable_appbackend_unpublish`       | Enable the deletion of App Backends                                                                |
| `enable_cosmosdbdatabase_unpublish` | Enable the deletion of Cosmos DB Databases                                                         |
| `enable_eventhouse_unpublish`       | Enable the deletion of Eventhouses                                                                 |
| `enable_graphmodel_unpublish`       | Enable the deletion of Graph Models                                                                |
| `enable_kqldatabase_unpublish`      | Enable the deletion of KQL Databases (attached to Eventhouses)                                     |
| `enable_lakehouse_unpublish`        | Enable the deletion of Lakehouses                                                                  |
| `enable_sqldatabase_unpublish`      | Enable the deletion of SQL Databases                                                               |
| `enable_warehouse_unpublish`        | Enable the deletion of Warehouses                                                                  |
| `enable_hard_delete`                | Enable hard deletion of items, bypassing the workspace recycle bin. Requires workspace Admin role. |

<span class="md-h3-nonanchor">Selective deployment</span>

| Flag Name                 | Description                                                | Experimental |
| ------------------------- | ---------------------------------------------------------- | ------------ |
| `enable_items_to_include` | Enable selective publishing/unpublishing of specific items | ☑️           |
| `enable_exclude_folder`   | Enable folder-based exclusion during publish operations    | ☑️           |
| `enable_include_folder`   | Enable folder-based inclusion during publish operations    | ☑️           |
| `enable_shortcut_exclude` | Enable selective publishing of shortcuts in a Lakehouse    | ☑️           |

<span class="md-h3-nonanchor">Configuration deployment</span>

| Flag Name                           | Description                                                                                                                                                                                                                      |
| ----------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `enable_strict_environment_mapping` | If an optional field's environment mapping in `config.yml` leaves out the target environment, fail validation instead of skipping the setting. See [Strict Environment Mapping](config_deployment.md#strict-environment-mapping) |

<span class="md-h3-nonanchor">Diagnostics</span>

| Flag Name                    | Description                                                                |
| ---------------------------- | -------------------------------------------------------------------------- |
| `enable_response_collection` | Enable collection of API responses during publish and unpublish operations |

<span class="md-h3-nonanchor">Example</span>

```python
from fabric_cicd import append_feature_flag
append_feature_flag("enable_lakehouse_unpublish")
append_feature_flag("enable_warehouse_unpublish")
append_feature_flag("enable_environment_variable_replacement")
append_feature_flag("enable_response_collection")
```

<span class="md-h3-nonanchor">Listing supported flags</span>

To discover the supported feature flags programmatically, use `get_supported_feature_flags()`. It returns a sorted list of the flag string identifiers accepted by `append_feature_flag`, derived directly from the supported set so it always stays in sync with the charts above.

```python
from fabric_cicd import get_supported_feature_flags
get_supported_feature_flags()
# ['continue_on_shortcut_failure', 'disable_workspace_folder_publish', 'enable_bulk_publish', ...]
```

## Debugging

If an error arises, or you want full visibility into the API calls the library makes, enable debug logging:

```python
from fabric_cicd import change_log_level
change_log_level("DEBUG")
```

**Note:** The `"DEBUG"` parameter can be omitted as it is the default value.

This writes all API calls to the terminal. To additionally capture logs and full stack traces to a `fabric_cicd.error.log` file, set the `FABRIC_CICD_FILE_LOGGING_ENABLED` environment variable:

=== "Bash"

    ```bash
    export FABRIC_CICD_FILE_LOGGING_ENABLED=1
    ```

=== "PowerShell"

    ```powershell
    $env:FABRIC_CICD_FILE_LOGGING_ENABLED = "1"
    ```

For comprehensive debugging information, including how to use the error log file and debug scripts, see the [Troubleshooting Guide](troubleshooting.md).

## Custom HTTP Headers

Some environments require additional HTTP headers on Fabric API requests, for example a routing or correlation header. Set the `EXTRA_HEADERS` constant to a dictionary of header names and values, and fabric-cicd adds them to every Fabric API request it sends.

```python
from fabric_cicd import FabricWorkspace, constants, publish_all_items

constants.EXTRA_HEADERS = {"x-correlation-id": "release-2026-01"}

target_workspace = FabricWorkspace(
    workspace_id="your-workspace-id",
    repository_directory="/path/to/repo",
    item_type_in_scope=["Notebook", "DataPipeline"],
)
publish_all_items(target_workspace)
```

When deploying with a configuration file, set the headers per environment in the `constants` section. See [Constants Setting](config_deployment.md#constants-setting).

```yaml
constants:
    EXTRA_HEADERS:
        dev:
            x-correlation-id: "dev-release"
        prod:
            x-correlation-id: "prod-release"
```

**Notes:**

- Header names must be valid HTTP header names and unique regardless of case, and values must be strings without control characters that do not start with whitespace.
- There are reserved headers managed by fabric-cicd which cannot be set and will raise an error.
- Header values are redacted from HTTP trace output, and only header names are logged when set through a configuration file.

## Sovereign Clouds

By default, fabric-cicd deploys to the Microsoft Fabric public cloud. To deploy to a sovereign cloud, select the cloud before creating a `FabricWorkspace`. The cloud sets the Fabric API endpoint, the allowed API hostnames, and the token audience fabric-cicd requests.

| Cloud     | Value     | Fabric API endpoint                   | Token scope                                                    |
| --------- | --------- | ------------------------------------- | -------------------------------------------------------------- |
| Public    | `public`  | `https://api.fabric.microsoft.com`    | `https://api.fabric.microsoft.com/.default`                    |
| GCC High  | `gcchigh` | `https://highapi.fabric.microsoft.us` | `https://high.analysis.usgovcloudapi.net/powerbi/api/.default` |
| Bleu      | `bleu`    | `https://api.fabric.sovcloud-api.fr`  | `https://analysis.sovcloud-api.fr/powerbi/api/.default`        |

The token credential must sign in to the same cloud. For example, set the `authority` of an `azure.identity` credential to `AzureAuthorityHosts.AZURE_GOVERNMENT` for GCC High. For the regions and features available in GCC High, see [Microsoft Fabric for US Government Community Cloud High](https://learn.microsoft.com/fabric/enterprise/us-government-community-cloud-high).

=== "Programmatic"

    ```python
    from azure.identity import AzureAuthorityHosts, ClientSecretCredential
    from fabric_cicd import FabricWorkspace, configure_fabric_cloud, publish_all_items

    configure_fabric_cloud("gcchigh")

    token_credential = ClientSecretCredential(
        tenant_id="your-tenant-id",
        client_id="your-client-id",
        client_secret="your-client-secret",
        authority=AzureAuthorityHosts.AZURE_GOVERNMENT,
    )

    workspace = FabricWorkspace(
        workspace_id="your-workspace-id",
        repository_directory="/path/to/repo",
        token_credential=token_credential,
    )
    publish_all_items(workspace)
    ```

=== "Environment variable"

    ```bash
    export FABRIC_CICD_CLOUD=gcchigh
    ```

=== "Config-based"

    ```yaml
    constants:
        FABRIC_CLOUD:
            dev: public
            prod: gcchigh
    ```

**Notes:**

- `configure_fabric_cloud` and the `FABRIC_CLOUD` config constant reset `FABRIC_API_ROOT_URL` and `DEFAULT_API_ROOT_URL` to the cloud's endpoint. Set either URL after selecting the cloud, or in the same `constants` section, to override it.
- In a sovereign cloud, API URLs must belong to that cloud. A URL from another cloud raises an error before any token is requested.
- `configure_fabric_fqdn` is supported in the public cloud only and raises an error in a sovereign cloud.
- The cloud setting applies to the whole Python process. Select the cloud before creating any `FabricWorkspace`, and don't change it while those workspaces are in use; otherwise API endpoints and token audiences can mismatch and deployments fail. To deploy to more than one cloud, use a separate Python process per cloud.

## Bulk Publish

!!! warning "Experimental"

    Bulk publish deploys all items in a single API call instead of publishing them one at a time. It uses the Fabric [bulk import API](https://learn.microsoft.com/en-us/rest/api/fabric/core/items/bulk-import-item-definitions(beta)), which is currently in beta. This feature applies to publishing only — unpublishing is not affected.

To enable bulk publish, set both `enable_experimental_features` and `enable_bulk_publish` feature flags:

=== "Programmatic"

    ```python
    from fabric_cicd import FabricWorkspace, publish_all_items, append_feature_flag

    append_feature_flag("enable_experimental_features")
    append_feature_flag("enable_bulk_publish")

    workspace = FabricWorkspace(
        workspace_id="your-workspace-id",
        repository_directory="/path/to/repo",
        item_type_in_scope=["Notebook", "DataPipeline", "Environment"],
        token_credential=token_credential,
    )

    publish_all_items(workspace)
    ```

=== "Config-based"

    ```yaml
    core:
        workspace_id: "your-workspace-id"
        repository_directory: "/path/to/repo"
        item_types_in_scope:
            - Notebook
            - DataPipeline
            - Environment

    features:
        - enable_experimental_features
        - enable_bulk_publish
    ```

    ```python
    from fabric_cicd import deploy_with_config
    from azure.identity import AzureCliCredential

    deploy_with_config(
        config_file_path="/path/to/config.yml",
        token_credential=AzureCliCredential(),
    )
    ```

### How it works

With bulk publishing, there is no predefined order of item types. The API leverages a dependency graph under the hood to determine the correct publishing sequence. As long as logical IDs are used to reference Fabric items, the API handles the rest — simplifying dependency management overhead. This may also reduce the complexity of your parameter file, though parameterization remains a key feature for edge cases and environment-specific customizations.

Since this feature is experimental, it is recommended for non-production environments only. We encourage you to use this period to **provide feedback and help shape the bulk publish experience.** The initial release does not support all fabric-cicd item types.

!!! tip "Items using item IDs instead of logical IDs"

    Item definitions that reference other items in the same workspace by item ID rather than logical ID can still be published in bulk. However, parameterization is required to re-point those references to the corresponding items in the target workspace. Use a `find_replace` parameter with the referenced item's ID as the `find_value` and the target item's ID as the `replace_value`. Alternatively, use a [dynamic replacement variable](#dynamic-replacement-variable-support) to avoid hard-coded values.

    For more details on logical IDs, see [Resolve Logical ID Conflicts in Microsoft Fabric](https://learn.microsoft.com/en-us/fabric/cicd/git-integration/logical-id-conflict-resolution).

### Authentication Requirements

When authenticating with a service principal or managed identity, all item types in a bulk call must support non-interactive authentication. If any item type in the batch does not, the entire call fails. Ensure your `item_type_in_scope` only includes item types with matching auth support.

### Dynamic Replacement Variable Support

Dynamic replacement variables (`$workspace` and `$items`) are supported in bulk publish. Because these variables are resolved at runtime, bulk publish orders items into dependency **batches**: when an `$items.*` variable references another item in the same workspace, the referenced item is published in an earlier batch so its resolved value is available to its dependents. Each batch is published in its own bulk API call, and deployed items are refreshed between batches so later batches resolve against real item IDs.

**Note:** Batches are managed automatically and cannot be configured directly. If a `$items.*` replacement value refers to another item being deployed to the same workspace, that item is published in an earlier batch only if it does not already exist in the target workspace. If all referenced items already exist, everything is published in a single batch.

#### Deployment Plan Option

To execute a deployment plan during publishing, specify the exact display name of a deployment plan item in the repository using either:

- The `publish.deployment_plan` field in `config.yml`, as a non-empty string or an environment-specific mapping.
- The optional `deployment_plan` argument to `publish_all_items()`, as a non-empty string.

!!! note

    - **Publishing requirements:** Executing a deployment plan requires bulk publish mode and a single bulk publish batch. If bulk publishing is disabled, falls back to standard publishing, or requires multiple [dependency batches](#dynamic-replacement-variable-support), the deployment stops before publishing items.
    - **Plan selection:** Multiple deployment plan items can be published, but only one can be selected to run. The selected plan must exist in the repository directory, even if it already exists in the target workspace; target-only plans are not supported.
    - **Variable Libraries:** When executing a deployment plan, all Variable Libraries included by scope and publish filters are published first and their value sets activated, even if they do not appear in the plan groups. This ensures plan jobs can consume the target value sets. Explicit `ActiveValueSetName` plan selections take precedence; other libraries use the target environment or default value set. These libraries remain in the final bulk batch that executes the plan.
    - **Potential limitation:** Deployment plan execution may be incompatible with items that require post-deployment actions, such as Environment publishing or Semantic Model connection binding. Dependent items in the same deployment batch may fail when executed by the plan—for example, a Notebook attached to an Environment whose required libraries have not yet been published. These scenarios may require a manual workaround.

### Automatic Fallback to Standard Publish

Bulk publish will automatically fall back to standard publish mode when any of the following conditions are detected. A warning is logged when this occurs.

- **Unsupported item types:** Deployment falls back if `item_type_in_scope` explicitly includes a type listed in `BULK_UNSUPPORTED_ITEM_TYPES`. SQL Databases and Warehouses selected for publishing also trigger fallback when they require shell-only publishing; items excluded by publish filters do not trigger this check. A selected shell-only Warehouse also marks DBT Job types as unsupported. See [SQL Database](../reference/item_types.md#sql-database) and [Warehouse](../reference/item_types.md#warehouse) for definition publishing requirements.

- **Unfiltered current-workspace `$items.*` replace values**: A current-workspace `$items.*` `replace_value` with no `item_type`, `item_name`, or `file_path` parameter filter forces fallback, since its dependency scope cannot be narrowed. Add a filter to each such entry to stay on the bulk path. All other dynamic replacement variables — `$workspace.*`, cross-workspace `$items.*`, and dynamic `find_value`s — are fully supported in bulk mode (see [Dynamic Replacement Variable Support](#dynamic-replacement-variable-support)).

**Default scope:** Omitting `item_type_in_scope` includes all supported item types but does not itself trigger fallback. The selected items and conditions above still determine whether bulk publishing can be used.

Check your deployment logs for the message `"Falling back to standard deployment..."` to confirm whether bulk publish was actually used.

### Other Limitations

- **Item count limit**: A maximum of 1,000 items can be published in a single bulk call. Exceeding this limit raises an error. Publish time may increase with higher item counts.
- **Items without logical IDs**: Items that do not have a logical ID assigned (indicated by an all-zeros GUID in the item's `.platform` file) are not supported by bulk publish. Connect your workspace via [git integration](https://learn.microsoft.com/en-us/fabric/cicd/git-integration/intro-to-git-integration) to ensure logical IDs are properly assigned before using bulk publish.
- **Preview item types**: Supported item types still in preview (e.g., `Ontology`) may produce errors for certain item definitions.

For common bulk publish errors and their solutions, see the [Troubleshooting Guide](troubleshooting.md#bulk-publish-failures).

## Selective Deployment Features

By default, fabric-cicd performs a full deployment of all repository items. Selective deployment is an experimental feature due to the risk of deploying Fabric items that have dependencies on other items, which can result in broken deployments. These features support a range of filtering options, from broader folder-based selection to more granular item-level and shortcut-level filtering. To use these features, you must enable both the `enable_experimental_features` flag and the specific feature flag (if applicable). **All selective deployment features are supported in both standard and bulk publish modes.**

**Warning:** Selective deployment is not recommended due to potential issues with dependency management.

### Folder-Level Filtering

A subset of items in the repository that exist within a Fabric workspace folder can be published using one of the following experimental features. Only one of these features can be applied during a deployment. Use case: selectively deploy a **group** of Fabric items (must be contained within folders). Folder-based item exclusion/inclusion is not supported in the unpublish scenario.

1. **`folder_path_exclude_regex`**
    - Optional parameter in `publish_all_items()`, set to a regex pattern that matches Fabric folder path(s) containing items in the repository.
    - Requires the `enable_exclude_folder` feature flag.
    - The folder path(s) and items contained within that match the regex will be excluded from the publish operation.
    - When using `folder_path_exclude_regex`, the pattern is matched using `search()` (substring match), so a pattern like `subfolder1` will match any folder path containing "subfolder1" (e.g., `/subfolder1`, `/subfolder1/subfolder2`, `/other/subfolder1`).
    - To target a specific folder, use an anchored pattern (e.g., `^/subfolder1$`) — this ensures only the exact folder path matches.
    - Child folders like `/subfolder1/subfolder2` will also be excluded automatically since their parent folder was excluded, preserving a consistent folder hierarchy.

2. **`folder_path_to_include`**
    - Optional parameter in `publish_all_items()`, set to a list of strings that exactly match the folder path(s) containing items in the repository.
    - Requires the `enable_include_folder` feature flag.
    - Folder paths must start with `/` (e.g., `/folder_name` or `/folder_name/nested_folder`). The matching folder path(s) and their contained items will be included in the publish operation; any other items contained within Fabric folders will be excluded.
    - When using `folder_path_to_include` with nested paths (e.g., `/subfolder1/subfolder2`), ancestor folders (e.g., `/subfolder1`) are automatically created to preserve the correct folder hierarchy, but items directly under the ancestor folder are **not** published unless the ancestor folder is also explicitly included in the list.

**Note:** `folder_path_exclude_regex` and `folder_path_to_include` are mutually exclusive and cannot be used together for the same deployment. These filters are ignored when the `disable_workspace_folder_publish` feature flag is set. Root-level items (items not in any folder) are not impacted by either folder-level filter.

### Item-Level Filtering

A subset of items in the repository can be published/unpublished using one of the following features. Both features are technically supported, but **it is recommended to use one feature per deployment to avoid unexpected results**.

1. **`item_name_exclude_regex`**
    - Optional parameter in `publish_all_items()` and `unpublish_all_orphan_items()`, set to a regex pattern that matches item name(s) found in the repository.
    - **This feature does not require any feature flags.**
    - Fabric items that match the regex will be excluded from the publish/unpublish operation.

2. **`items_to_include`**
    - Optional parameter in `publish_all_items()` and `unpublish_all_orphan_items()`, set to a list of strings that exactly match items in the repository.
    - Requires the `enable_items_to_include` feature flag.
    - Must be in the format: `"item_name.item_type"`. The matching item(s) will be included in the publish/unpublish operation.

**Note:** `item_name_exclude_regex` and `items_to_include` can be applied to items within Fabric folders or standalone items. Item-level filtering can be combined with folder-level filtering, but be cautious when using both to avoid unexpected results.

### Filter Precedence

Filters are evaluated in the following order:

1. **`items_to_include`** — Scope is narrowed upfront; only explicitly listed items proceed to further checks
2. **`item_name_exclude_regex`** — Items matching the regex are excluded
3. **`folder_path_exclude_regex`** — Items in matching folders are excluded
4. **`folder_path_to_include`** — Only items in specified folders are published

**Note:** `folder_path_exclude_regex` and `folder_path_to_include` are mutually exclusive — only one can be used per deployment. Root-level items (items not in any folder) are not impacted by either folder-level filter. When `items_to_include` is combined with exclusion filters, an item must first be in the include list before exclusion filters are evaluated against it.

### Lakehouse Shortcut Filtering

Shortcuts are items associated with Lakehouse items and can be selectively published using the following experimental feature:

1. **`shortcut_exclude_regex`**
    - Optional parameter in `publish_all_items()`, set to a regex pattern that matches the shortcut name(s) found within Lakehouse item(s) in the repository.
    - Requires the `enable_shortcut_exclude` feature flag.
    - The matching shortcut(s) will be excluded from publishing.

**Note:** This feature can be applied along with the other selective deployment features — please be cautious when using to avoid unexpected results.

## Git-Based Change Detection

`get_changed_items()` is a public utility function that uses `git diff` to detect which Fabric items have been added, modified, or renamed relative to a given git reference. It returns a list of strings in `"item_name.item_type"` format that can be passed directly to `items_to_include` in `publish_all_items()`.

While `get_changed_items()` itself requires no feature flags, passing its output to `items_to_include` requires the experimental feature flags.

**Important:** If `get_changed_items()` returns an empty list (no changes detected), do not call `publish_all_items()` without an explicit `items_to_include` list, as this would default to a full deployment. Always guard against the empty-list case:

```python
from fabric_cicd import FabricWorkspace, publish_all_items, get_changed_items, append_feature_flag

append_feature_flag("enable_experimental_features")
append_feature_flag("enable_items_to_include")

workspace = FabricWorkspace(
    workspace_id="your-workspace-id",
    repository_directory="/path/to/repo",
    item_type_in_scope=["Notebook", "DataPipeline"],
    token_credential=token_credential,  # or any other TokenCredential
)

changed = get_changed_items(workspace.repository_directory)

if changed:
    publish_all_items(workspace, items_to_include=changed)
else:
    print("No changed items detected — skipping deployment.")
```

To compare against a branch or a specific commit instead of the previous commit, pass a custom `git_compare_ref`:

```python
changed = get_changed_items(workspace.repository_directory, git_compare_ref="main")
```

**Note:** `get_changed_items()` returns only items that were **modified or added** (i.e., candidates for publishing). It does not return deleted items. Passing `items_to_include` to `publish_all_items()` requires enabling the `enable_experimental_features` and `enable_items_to_include` feature flags.
