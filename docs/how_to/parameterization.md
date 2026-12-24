# Parameterization

## Overview

To handle environment-specific values committed to git, use a `parameter.yml` file. This file supports programmatically changing values based on the `environment` field passed into the `FabricWorkspace` object. If the environment value is not found in the `parameter.yml` file, any dependent replacements will be skipped. This file should sit in the root of the `repository_directory` folder specified in the FabricWorkspace object.

> **Note:** `.platform` files are excluded from parameterization.

Example of parameter.yml location based on provided repository directory:

```python
from azure.identity import AzureCliCredential
from fabric_cicd import FabricWorkspace

token_credential = AzureCliCredential()
workspace = FabricWorkspace(
    workspace_id="your-workspace-id",
    repository_directory="C:/dev/workspace",
    environment="PROD",
    item_type_in_scope=["Notebook"],
    token_credential=token_credential,  # or any other TokenCredential
)
```

```
C:/dev/workspace
    /HelloWorld.Notebook
        ...
    /GoodbyeWorld.Notebook
        ...
    /parameter.yml
```

Example of parameter.yml file content:

```yaml
find_replace:
    - find_value: "your-dev-lakehouse-id"
      replace_value:
          PPE: "ppe-lakehouse-id"
          PROD: "prod-lakehouse-id"

key_value_replace:
    - find_key: $.variables[?(@.name=="Environment")].value
      replace_value:
          PPE: "PPE"
          PROD: "PROD"

spark_pool:
    - instance_pool_id: "your-dev-pool-instance-id"
      replace_value:
          PPE:
              type: "Capacity"
              name: "PPE-Pool-name"
          PROD:
              type: "Capacity"
              name: "PROD-Pool-name"

semantic_model_binding:
    default:
        connection_id:
            PPE: "PPE-connection_id"
            PROD: "PROD-connection_id"
    models:
        - semantic_model_name: "semantic_model_name"
          connection_id:
              PPE: "PPE-connection_id"
              PROD: "PROD-connection_id"
```

Raise a [feature request](https://github.com/microsoft/fabric-cicd/issues/new?template=2-feature.yml) for additional parameterization capabilities.

## Parameter Inputs

### `find_replace`

For generic find-and-replace operations. This will replace every instance of a specified string in every file. Specify the `find_value` and the `replace_value` for each environment (e.g., PPE, PROD). Optional fields, including `item_type`, `item_name`, and `file_path`, can be used as file filters for more fine-grained control over where the replacement occurs. The `is_regex` field can be added and set to `"true"` to enable regex pattern matching for the `find_value`. The `ignore_case` field can be added and set to `"true"` to enable case-insensitive matching for the `find_value`.

Note: A common use case for this function is to replace values in text based file types like notebooks.

```yaml
find_replace:
    # Required fields: value must be a string
    - find_value: <find-this-value>
      replace_value:
          <environment-1-key>: <replace-with-this-value>
          <environment-2-key>: <replace-with-this-value>
      # Optional fields
      # Set to "true" to treat find_value as a regex pattern
      is_regex: "<true|True>"
      # Set to "true" to enable case-insensitive matching for find_value
      ignore_case: "<true|True>"
      # Filter values must be a string or array of strings
      item_type: <item-type-filter-value>
      item_name: <item-name-filter-value>
      file_path: <file-path-filter-value>
```

### `key_value_replace`

Use `key_value_replace` to replace values by key or path, such as a notebook ID in a Data Pipeline or a server name in a Semantic Model.

**Choose a `find_key` based on the file format:**

| File format | `find_key` syntax |
| --- | --- |
| JSON or YAML | A valid [JSONPath](https://jsonpath.com/) expression. Files are detected by content, so nonstandard extensions such as `.schedules` also work. JSONPath must target a value within the document, not the entire document; paths that match the whole document are rejected. |
| TMDL (`.tmdl`) | A TMDL path that targets a Semantic Model parameter or data source property by name. See [TMDL paths](#tmdl-paths). |

**Set the replacement and scope.** Specify a `replace_value` for each environment where the rule should run (for example, `PPE` and `PROD`). Use `item_type`, `item_name`, or `file_path` to narrow where it applies. Replacement values support the same dynamic variables as `find_replace`, including `$items` and `$workspace`. See [Dynamic Replacement](#dynamic-replacement) for supported variables and attributes.

**Match handling:** Choose lenient (default) or strict. See [`match_policy`](#match_policy) for how each handles matches.

```yaml
key_value_replace:
    # Required fields: key must be JSONPath or a TMDL path (expression.<Name> / dataSource.<Name>.<property>)
    - find_key: <find-this-key>
      replace_value:
          <environment-1-key>: <replace-with-this-value>
          <environment-2-key>: <replace-with-this-value>
      # Optional fields: value must be a string or array of strings
      item_type: <item-type-filter-value>
      item_name: <item-name-filter-value>
      file_path: <file-path-filter-value>
      # Optional field: "lenient" (default) or "strict"
      match_policy: <match-policy-value>
```

Example with `$items` notation:

```yaml
key_value_replace:
    - find_key: $.properties.activities[?(@.name=="Run Notebook")].typeProperties.notebookId
      replace_value:
          PPE: "$items.Notebook.Hello World.$id" # PPE Hello World Notebook GUID
          PROD: "$items.Notebook.Hello World.$id" # PROD Hello World Notebook GUID
      item_type: "DataPipeline"
    - find_key: $.properties.activities[?(@.name=="Run Notebook")].typeProperties.workspaceId
      replace_value:
          PPE: "$workspace.$id" # PPE workspace ID
          PROD: "$workspace.$id" # PROD workspace ID
      item_type: "DataPipeline"
```

#### TMDL paths

TMDL paths apply only to `.tmdl` files. TMDL paths do not support Semantic Model definitions in `model.bim` (TMSL) format; use JSONPath for those files.

`find_key` input options:

- `expression.<Name>` 
    - Targets a top-level Power Query parameter
    - Only expressions marked `IsParameterQuery=true` are replaced; tables, columns, and partitions are not modified
    - The value and its `meta [...]` record can be on the declaration line, in an indented expression body starting on the next line, or in a fenced expression body
    - Comments inside the `meta [...]` record are ignored, and declaration-like lines inside another expression's fenced body are not treated as declarations
- `dataSource.<Name>.<property>[.<property>...]` 
    - Targets a scalar property of a top-level `dataSource`, for example `dataSource.'SQL/server;db'.connectionDetails.address.server`

For complete parameter and data-source configuration examples, see [Semantic Models](#semantic-models).
    
> **Notes:**
>
> - **Structured data sources:** In TOM exports, paths can target TMDL properties such as `connectionDetails.protocol` and `connectionDetails.address.server`. Targeting an embedded JSON member raises an unsupported-path error.
> - **Names:** Single-quote names containing spaces, dots, or other special characters, for example `expression.'Server Name'`. Use `''` for a literal single quote. Names are matched case-insensitively; the `expression.` and `dataSource.` prefixes are case-sensitive.
> - **Replacement values:** Use normal YAML syntax in `parameter.yml`; do not add M-specific escaping.
>     - **M expressions:** Text is quoted and escaped as needed. If the original is unquoted, numbers, booleans, `null`, and single supported M literals (such as `#date(2025, 1, 1)`) stay unquoted.
>     - **Data-source properties:** Text keeps its casing and literal `#(` sequences. Values keep their existing quoting style unless leading or trailing whitespace requires quotes. Line breaks are not allowed.


### `spark_pool`

Environments attached to custom spark pools need to be parameterized because the `instance_pool_id` in the `Sparkcompute.yml` file is workspace-specific and must be mapped to the target workspace's pool. Provide the `instance_pool_id` value, and the pool `type` and `name` values as the `replace_value` for each environment (e.g., PPE, PROD). An optional field, `item_name`, can be used to filter the specific environment item where the replacement will occur.

```yaml
spark_pool:
    # Required fields: value must be a string
    - instance_pool_id: <instance-pool-id-value>
      replace_value:
          <environment-1-key>:
              type: <Capacity-or-Workspace>
              name: <pool-name>
          <environment-2-key>:
              type: <Capacity-or-Workspace>
              name: <pool-name>
      # Optional field: value must be a string or array of strings
      item_name: <item-name-filter-value>
```

### `semantic_model_binding`

Semantic model binding automatically connects semantic models to the appropriate data source connection (e.g., cloud or gateway/on-premises) after deployment, ensuring your models can refresh data in the target environment.

```yaml
semantic_model_binding:
    # Default connection for all models not explicitly listed
    default:
        connection_id:
            PPE: <PPE-connection_guid>
            PROD: <PROD-connection_guid>
            # OR use _ALL_ for same connection across environments
            # _ALL_: <connection_guid>
            # OR supply a list to bind multiple connections per model
            # _ALL_: ["<conn-guid-1>", "<conn-guid-2>"]

    # Explicit bindings override default
    models:
        - semantic_model_name: "<semantic_model_name>"
          connection_id:
              PPE: <PPE-connection_guid>
              PROD: <PROD-connection_guid>

        - semantic_model_name: ["<semantic_model_name1>", "<semantic_model_name2>", ...]
          connection_id:
              _ALL_: <connection_guid>

        # Bind multiple connections to a single model
        - semantic_model_name: "<semantic_model_name>"
          connection_id:
              PPE: ["<PPE-conn-guid-1>", "<PPE-conn-guid-2>"]
              PROD: ["<PROD-conn-guid-1>", "<PROD-conn-guid-2>"]
```

**Notes:**

- The `_ALL_` environment key (case-insensitive) can be used in the `connection_id` dictionary to apply the same connection to any target environment.
- Connection ID values must be valid GUIDs.
- Each environment value under `connection_id` may be a **single GUID string** or a **list of GUID strings**. When a list is supplied, `bindConnection` is called once per connection ID, allowing models that use multiple data sources (e.g., a SQL database and a Lakehouse) to be fully bound in a single deployment pass.
- By default, a failed binding is logged and the deployment continues. To fail the deployment instead, set the `enable_strict_semantic_model_binding` [feature flag](optional_feature.md#feature-flags). See [Binding failures](#binding-failures).

#### Binding failures

Bindings run after semantic models are published, and every configured binding is attempted. By default, failed bindings are logged and the deployment continues. With the `enable_strict_semantic_model_binding` feature flag set, the deployment fails with a single error that lists every failed binding.

A binding fails when:

- The connection ID is not found in the connections that the deploying identity has permission for, or the connections cannot be listed.
- The semantic model's existing connections cannot be retrieved.
- The bind request is rejected.

A binding is skipped, and does not count as a failure, when:

- The semantic model is not deployed in this run.
- The semantic model has no existing connections. A connection ID that is not found still counts as a failure.

!!! warning "Nothing is rolled back"
    When the flag fails a deployment, items already published, including the semantic models, stay deployed. Item types published after semantic models (such as reports) are not published, and in `deploy_with_config`, orphan items are not unpublished. With bulk publish, all items are published before the deployment fails.

!!! note "Known limitation"
    Only the first page of connections is read. A valid connection ID on a later page is reported as not found and, with the flag set, fails the deployment.

## Advanced Find and Replace

### `find_value` Regex

In the `find_replace` parameter, the `find_value` can be set to a regex pattern instead of a literal string to find a value in the files to replace. When a match is found, the `find_value` is assigned to the matched string and can be used to replace all occurrences of that value in the file.

- **How to** use this feature:
    - Set the `find_value` to a **valid regex pattern** wrapped in quotes.
    - Include the optional field `is_regex` and set it to the value `"true"`, see [more details](#regex-pattern-match).
- **Important:**
    - The user is solely **responsible for providing a valid and correctly matching regex pattern**. If the pattern is invalid (i.e., it cannot be compiled) or fails to match any content in the target files, deployment will fail.
    - A valid regex pattern requires the following:
        - Ensure that all special characters in the regex pattern are properly **escaped**.
        - The exact value intended to be replaced must be enclosed in parentheses `( )`.
        - The parentheses creates a **capture group 1**, which must always be used as the replacement target. Capture group 1 should isolate values like a GUID, SQL connection string, etc.
        - Include the **surrounding context** in the pattern, such as property/field names, quotes, etc. to ensure it matches the correct value and not a value with a similar format elsewhere in the file.
- **Example:**
    - Use a regex `find_value` to match a lakehouse ID inside a Notebook file. **Note:** avoid using a pattern that ONLY matches the GUID format as doing so would risk replacing any matching GUID in the file, not just the intended one. Include the surrounding context in your pattern—such as `# META "default_lakehouse": "123456"`—and capture only the `123456` GUID in group 1. This ensures that only the correct, context-specific GUID is replaced.

```yaml
find_replace:
    # A valid regex pattern to match the default_lakehouse ID
    - find_value: \#\s*META\s+"default_lakehouse":\s*"([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})"
      replace_value:
          PPE: "e8a7f3c6-9b2d-4f5e-a1b0-7c98d4e6a5f3" # PPE Lakehouse GUID
          PROD: "12c45d67-89ab-4cde-f012-3456789abcde" # PROD Lakehouse GUID
      # Optional field: Set to "true" to treat find_value as a regex pattern
      is_regex: "true" # "<true|True>"
      item_type: "Notebook" # filter on notebook files
      item_name: ["Hello World", "Goodbye World"] # filter on specific notebook files
```

### Dynamic Replacement

The `find_replace` and `key_value_replace` parameters support fabric-cicd defined _variables_ that reference workspace or deployed item metadata. Variable support differs by field:

- **`replace_value`** (both `find_replace` and `key_value_replace`): supports `$items.*` and `$workspace.*` variables
- **`find_value`** (`find_replace`): 
    - Supports `$workspace.*` variables (e.g., `$workspace.Dev Workspace.$id`)
    - Does **not** support `$items.<item_type>.<item_name>.$<attribute>` because it resolves to target workspace values that cannot exist in source files being searched
    - **Cannot be combined with `is_regex: "true"`** — use either a dynamic replacement variable OR a regex pattern, not both
- **`find_key`** (`key_value_replace`): does **not** support variables — must be a valid JSONPath expression or TMDL path

!!! note "Bulk Publish Note"

    Dynamic replacement variables (`$workspace`, `$items`) are supported in [bulk publish](optional_feature.md#bulk-publish) mode. Current-workspace `$items.*` references are published in dependency-ordered batches so referenced items are available before their dependents. However, a current-workspace `$items.*` `replace_value` without an `item_type`, `item_name`, or `file_path` filter causes a fallback to standard publishing because its dependency scope cannot be determined. `$workspace.*` and cross-workspace item variables do not create in-batch dependencies.

Additional notes:

- **Workspace and item dynamic replacement variable syntax is validated before deployment.** Validation checks the variable format and verifies required components, including workspace names, item types, item names, and attributes. It does not resolve the referenced workspace or item, so a syntactically valid variable can still fail during deployment if the resource does not exist or is inaccessible.
- **`$items` variables resolve for items that exist in the `repository_directory`.** Cross-workspace variables (`$workspace.<name>.$items...`) reference items outside the repository — these items must exist in the specified workspace at deployment time.
- Within a single parameter entry, `replace_value` can mix static strings and variables across environments, e.g. `PPE` set to a literal GUID and `PROD` set to a `$workspace.$id` variable.

- **Supported variables:**
    - **Workspace variables:** resolve the target workspace's properties (ID, name) or look up metadata from a named workspace.

        | Workspace Variable                                              | Description                                                                               | Example                                                    |
        | --------------------------------------------------------------- | ----------------------------------------------------------------------------------------- | ---------------------------------------------------------- |
        | `$workspace.$id` or `$workspace.id`                             | Workspace ID of the target environment                                                    | `$workspace.$id` or `$workspace.id`                        |
        | `$workspace.$name`                         | Display name of the target workspace                                                      | `$workspace.$name`                    |
        | `$workspace.$name_encoded`                         | URL-encoded display name of the target workspace (spaces become `%20`, etc.)                                                      | `$workspace.$name_encoded`                    |
        | `$workspace.<name>.$id` or `$workspace.<name>`                 | Workspace ID of the specified workspace name                                              | `$workspace.TestWorkspace.$id` or `$workspace.TestWorkspace` |
        | `$workspace.<name>.$items.<item_type>.<item_name>.$<attribute>` | Attribute value of the specified item in a specified workspace (see supported attributes) | `$workspace.TestWorkspace.$items.Lakehouse.Example_LH.$id` |

        > **Notes:**
        >
        > - When using `$workspace` variables that reference other workspaces, ensure the executing identity has proper permissions to access the relevant workspace. 
        > - Workspace display names in cross-workspace variables (e.g., `$workspace.TestWorkspace.$id`) must be an exact, case-sensitive match.
        > - `$workspace.$name` returns the raw workspace display name. If the target value must remain URL-encoded, use `$workspace.$name_encoded` instead, which automatically percent-encodes the name (e.g., `My Workspace` becomes `My%20Workspace`).
    
    <br>
    
    - **Item attribute variables:** replaces the item's attribute value with the corresponding attribute value of the item in the deployed/target workspace.
    - **Variable format:** `$items.<item_type>.<item_name>.$<attribute>`

        | Attribute          | Supported Items                                     | Example                                             |
        | ------------------ | --------------------------------------------------- | --------------------------------------------------- |
        | `$id`              | All                                                 | `$items.Notebook.MyNotebook.$id`                    |
        | `$sqlendpoint`     | Lakehouse, MirroredDatabase, SQLDatabase, Warehouse | `$items.Lakehouse.MyLakehouse.$sqlendpoint`         |
        | `$sqlendpointfqdn` | SQLDatabase                                         | `$items.SQLDatabase.MySQLDatabase.$sqlendpointfqdn` |
        | `$sqlendpointid`   | Lakehouse, MirroredDatabase                         | `$items.Lakehouse.MyLakehouse.$sqlendpointid`       |
        | `$queryserviceuri` | Eventhouse                                          | `$items.Eventhouse.MyEventhouse.$queryserviceuri`   |
        
        > **Notes:**
        >
        > - Attributes should be **lowercase**.
        > - For SQLDatabase items, `$sqlendpoint` includes the server port (e.g., `server.database.fabric.microsoft.com,1433`); use `$sqlendpointfqdn` when only the FQDN is needed (e.g., `server.database.fabric.microsoft.com`).
        > - The legacy format without `$` prefix on the attribute is also supported.
        > - Item type and name are **case-sensitive**; item name must be an **exact match** (include spaces, if present).
        > - Item type must be valid and in scope.
        
        <br>
        
        - **Example:** `$items.Notebook.Hello World.$id` → returns the item ID of the "Hello World" Notebook in the target workspace.
        - **Important**: Deployment will fail if the variable contains any error — including a typo in the syntax (e.g., `$item` instead of `$items`), a non-existent item type or name, or an unsupported attribute for the given item type.
        - See the **Notebook/Dataflow Advanced `find_replace` Parameterization Case** for examples.
        - **SQL endpoint resolution is eager:** whenever any dynamic replacement variable is used, `$sqlendpoint` is resolved for **every** Lakehouse, MirroredDatabase, Warehouse, and SQLDatabase in the target workspace (and `$sqlendpointid` for every Lakehouse and MirroredDatabase) — not only the items referenced in your parameter file. If any such item's SQL analytics endpoint is still provisioning, the deployment fails before any item is published; ensure these items are fully provisioned in the target workspace before deploying.

### Environment Variable Replacement

In the `find_replace` parameter, if the `enable_environment_variable_replacement` feature flag is set, environment variables will be used to replace the values in the `parameter.yml` file. In the `parameter.yml` file, reference an environment variable using the `$ENV:` token prefix followed by the variable's plain name (for example, `$ENV:ppe_lakehouse`). The `$ENV:` prefix is **only** the in-file token marker — the actual OS/pipeline environment variable is looked up by its plain name (`ppe_lakehouse`), **not** `$ENV:ppe_lakehouse`. If a referenced environment variable is not set, the token is left unchanged. See example below:

For example, set the environment variables `ppe_lakehouse` and `prod_lakehouse` in your shell or pipeline, then reference them in `parameter.yml` with the `$ENV:` prefix:

```yaml
find_replace:
    # Lakehouse GUID
    - find_value: "db52be81-c2b2-4261-84fa-840c67f4bbd0"
      replace_value:
          PPE: "$ENV:ppe_lakehouse"
          PROD: "$ENV:prod_lakehouse"
```

### File Filters

File filtering is supported in all parameters. This feature is optional and can be used to specify the files where replacement is intended to occur.

- **Supported filters:** `item_type`, `item_name`, and `file_path`, see [more details](#supported-file-filters).
    - **Note:** only `item_name` filter is supported in `spark_pool` parameter.
- **Expected behavior:**
    - If at least one filter value does not match, the replacement will be skipped for that file.
    - If none of the optional filter fields or values are provided, the value found in _any_ repository file is subject to replacement.
- **Filter input:**
    - Input values are **case sensitive**.
    - Input values must be **string** or **array** (enables one or many values to filter on).
        - YAML supports array inputs using bracket ( **[ ]** ) or dash ( **-** ) notation.

<span class="md-h4-nonanchor">find_replace/key_value_replace</span>

```yaml
<find_replace | key_value_replace>:
    # Required fields: value must be a string
    - <find_value | find_key>: <find-this-value>
      replace_value:
          <environment-1-key>: <replace-with-this-value>
          <environment-2-key>: <replace-with-this-value>
      # Optional fields
      # Filter values must be a string or array of strings
      item_type: <item-type-filter-value>
      item_name: <item-name-filter-value>
      file_path: <file-path-filter-value>
```

<span class="md-h4-nonanchor">spark_pool</span>

```yaml
spark_pool:
    # Required fields: value must be a string
    - instance_pool_id: <instance-pool-id-value>
      replace_value:
          <environment-1-key>:
              type: <Capacity-or-Workspace>
              name: <pool-name>
          <environment-2-key>:
              type: <Capacity-or-Workspace>
              name: <pool-name>
      # Optional field: value must be a string or array of strings
      item_name: <item-name-filter-value>
```

### \_ALL\_ Environment Key in `replace_value`

The `_ALL_` environment key (case-insensitive) in `replace_value` is supported for all parameter types (`find_replace`, `key_value_replace`, `spark_pool`) and applies the replacement to any target environment. When `_ALL_` is used, it must be the only environment key in the `replace_value` dictionary. Using `ALL` without underscores will be treated as a regular environment key.

Use case: when the same replacement value applies to all target environments (particularly valuable in dynamic replacement scenarios).

```yaml
find_replace:
    # Lakehouse GUID
    - find_value: "db52be81-c2b2-4261-84fa-840c67f4bbd0"
      replace_value:
          # use _ALL_ or _all_ or _All_
          _ALL_: "$items.Lakehouse.Example_LH.$id"
```

## Optional Fields

When optional fields are omitted or left empty, only basic parameterization functionality will be available. To enable advanced features, you must add the specific optional field(s) (if applicable) and set appropriately.

**Important:**

- String input values should be wrapped in quotes. Remember to escape special characters, such as **\\** in `file_path` inputs.
- `is_regex`, `ignore_case`, and filter fields can be used in the same parameter configuration.

### Case-Insensitive Matching

#### `ignore_case`

- Only applicable to the `find_replace` parameter.
- Include `ignore_case` field to enable case-insensitive matching for the `find_value`.
- When the `ignore_case` field is set to the **string** value `"true"` or `"True"` (case-insensitive), case-insensitive matching is enabled.
- Works with both literal string and regex `find_value` patterns:
    - **Literal string:** Matches and replaces all occurrences of the `find_value` regardless of casing in the file content (e.g., `"MyServer"` matches `"myserver"`, `"MYSERVER"`, etc.).
    - **Regex pattern:** Compiles the regex with the case-insensitive flag, allowing the pattern to match regardless of character casing.
- **Note:** The `replace_value` is always inserted literally as-is — it does not adapt to the casing of the matched text.

```yaml
find_replace:
    # Case-insensitive literal string match
    - find_value: "my-dev-server"
      replace_value:
          PPE: "my-ppe-server"
          PROD: "my-prod-server"
      ignore_case: "true"

    # Case-insensitive regex match
    - find_value: server_name=\"([^\"]+)\"
      replace_value:
          PPE: "ppe-server.database.windows.net"
          PROD: "prod-server.database.windows.net"
      is_regex: "true"
      ignore_case: "true"
```

### Regex Pattern Match

#### `is_regex`

- Only applicable to the `find_replace` parameter.
- Include `is_regex` field when setting the `find_value` to a **valid regex pattern.**
- When the `is_regex` field is set to the **string** value `"true"` or `"True"` (case-insensitive), regex pattern matching is enabled.
- When regex pattern matching is enabled, the `find_value` is interpreted as a regex pattern rather than a literal string.
- **`is_regex` cannot be combined with dynamic replacement variables** (e.g., `$workspace.*`) in `find_value`. Dynamic replacement variables resolve to plain strings at runtime, making regex matching redundant. Use one feature or the other.

### Match Policy

#### `match_policy`

Applies only to `key_value_replace` entries, with both JSONPath and TMDL `find_key` values. Policy names are case-insensitive.

| Policy | No matches | One match | Multiple matches |
| --- | --- | --- | --- |
| `lenient` (default) | Log at debug level; leave the item unchanged | Replace the match | Log a warning listing the matching files; replace all matches |
| `strict` | Raise an error; make no replacement | Replace the match | Raise an error listing the matching files; make no replacement |

!!! note "Validation details"

    - **Counts:** Matches are counted per item across applicable files that match the rule’s filters and `find_key` format (JSON/YAML for JSONPath; `.tmdl` for TMDL). Matches are counted in the item's source files, before item-specific preprocessing (for example, Report `byPath` conversion) and before earlier rules run, so a rule that relies on preprocessing or on another rule's output is counted against the original content. For example, when a Report's `definition.pbir` uses `datasetReference.byPath`, fabric-cicd converts it to `byConnection` before replacement, so a strict rule targeting the generated `byConnection` keys finds 0 matches; a lenient rule still applies. fabric-cicd already sets the semantic model ID for `byPath` Reports, so such a rule is usually unnecessary. Rules without a value for the current environment and items without applicable files are skipped.
    - **Strict failures:** The check runs before the item's files are parameterized and published. The error identifies the rule, `find_key`, and item. The failing item is not published; previously published items are not rolled back.
    - **Scope:** Use `item_name` or `file_path` to limit which items strict validation covers. Without filters, each applicable item must have exactly one match, and validation logs a warning.
    - **Lakehouses:** Definition files and shortcut metadata are checked separately. The definition check runs when the Lakehouse is published (in standard publishing it excludes the root `shortcuts.metadata.json`; in bulk publishing it includes it), and `shortcuts.metadata.json` is checked again on its own just before shortcuts are published. A strict rule that applies to both must match exactly once in each check.
    - **Eventstreams:** With Eventstream source pausing enabled, a strict failure occurs after the item's sources are paused; they are resumed as for any other publish failure.
    - **Bulk publishing:** Dependency planning can reject a missing `$items` target based on filters even if `find_key` has no matches. At replacement time, a rule with no matches does not resolve its replacement value.

```yaml
key_value_replace:
    - find_key: expression.ServerName
      replace_value:
          PPE: "ppe-server.database.windows.net"
          PROD: "prod-server.database.windows.net"
      item_type: "SemanticModel"
      item_name: "Sales Model"
      match_policy: "strict"
```

### Supported File Filters

#### `item_type`

- Item types must be valid and within scope of deployment.
- See valid [types](https://learn.microsoft.com/en-us/rest/api/fabric/core/items/create-item?tabs=HTTP#itemtype).

#### `item_name`

- Item names must match the exact names of items in the `repository_directory`.

#### `file_path`

- `file_path` accepts three types of paths within the _repository directory_ boundary:
    - **Absolute paths:** Full path starting from the drive root.
    - **Relative paths:** Paths relative to the _repository directory_.
    - **Wildcard paths:** Paths containing glob patterns.
- When using _wildcard paths_:
    - Common patterns include `*` (matches any characters in a filename), `**` (matches any directory depth).
    - All matched files must exist within the _repository directory_.
    - When using wildcard patterns, verify your syntax carefully to avoid unexpected matching behavior.
    - **Examples:** `**/notebook-content.py` matches all notebook files in the repository directory, `Sample Pipelines/*.json` matches json files in the Sample Pipelines folder in the repository directory.

## Parameter File Validation

Validation of the `parameter.yml` file is a built-in feature of fabric-cicd, managed by the `Parameter` class. Validation is utilized in the following scenarios:

**Debuggability:** Users can debug and validate their parameter file to ensure it meets the acceptable structure and input value criteria before running a deployment. Simply run the `debug_parameterization.py` script located in the `devtools` directory.

**Deployment:** At the start of a deployment, an automated validation checks the validity of the `parameter.yml` file, if it is present. This step ensures that valid parameters are loaded, allowing deployment to run smoothly with correctly applied parameterized configurations. If the parameter file is invalid, the deployment will NOT proceed.

## Parameter File Templates

This option supports splitting a large parameter file into smaller parameter file "templates". Create template YAML files in any location (in the following example, the files are located in a `templates` directory within the repository directory). In the main `parameter.yml` file, add the `extend` key with a list of template parameter file paths **relative to the main parameter file location.**

<span class="md-h4-nonanchor">Repository directory</span>

```
C:/dev/workspace
    /HelloWorld.Notebook
        ...
    /GoodbyeWorld.Notebook
        ...
    /parameter.yml
        ...
    /templates
        /nb_parameters.yml
        /pl_parameters.yml
        /df_parameters.yml
```

<span class="md-h4-nonanchor">Main `parameter.yml` file</span>

```yaml
extend:
    - "./templates/nb_parameters.yml"
    # - "./templates/pl_parameters.yml"
    # - "./templates/df_parameters.yml"

find_replace:
    # Lakehouse Connection Guid
    - find_value: "db52be81-c2b2-4261-84fa-840c67f4bbd0"
      replace_value:
          PPE: "81bbb339-8d0b-46e8-bfa6-289a159c0733"
          PROD: "5d6a1b16-447f-464a-b959-45d0fed35ca0"
      # Optional fields:
      item_type: "Notebook"
      item_name: ["Hello World", "Hello World Subfolder"]
      file_path:
          - "/Hello World.Notebook/notebook-content.py"
          - "/subfolder/Hello World Subfolder.Notebook/notebook-content.py"

spark_pool:
    # CapacityPool_Large
    - instance_pool_id: "72c68dbc-0775-4d59-909d-a47896f4573b"
      replace_value:
          PPE:
              type: "Capacity"
              name: "CapacityPool_Large_PPE"
          PROD:
              type: "Capacity"
              name: "CapacityPool_Large_PROD"
      # Optional field:
      item_name: "World"
```

<span class="md-h4-nonanchor">`nb_parameters.yml` file</span>

```yaml
find_replace:
    # Lakehouse Connection Guid regex
    - find_value: \#\s*META\s+"default_lakehouse":\s*"([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})"
      replace_value:
          # Variable: $items.type.name.attribute (Note: item type and name values are CASE SENSITIVE; id attribute returns the deployed item's id/guid)
          PPE: "$items.Lakehouse.WithoutSchema.id"
          PROD: "$items.Lakehouse.WithoutSchema.id"
      # Optional fields:
      is_regex: "true"
      file_path: "/Example Notebook.Notebook/notebook-content.py"
    # Lakehouse workspace id regex
    - find_value: \#\s*META\s+"default_lakehouse_workspace_id":\s*"([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})"
      replace_value:
          # Variable: $workspace.id -> target workspace id
          PPE: "$workspace.id"
          PROD: "$workspace.id"
      # Optional fields:
      is_regex: "true"
      file_path: "/Example Notebook.Notebook/notebook-content.py"
```

<span class="md-h4-nonanchor">Parameter dictionary</span>

```json
{
    "find_replace": [
        {
            "find_value": "db52be81-c2b2-4261-84fa-840c67f4bbd0",
            "replace_value": {
                "PPE": "81bbb339-8d0b-46e8-bfa6-289a159c0733",
                "PROD": "5d6a1b16-447f-464a-b959-45d0fed35ca0"
            },
            "item_type": "Notebook",
            "item_name": ["Hello World", "Hello World Subfolder"],
            "file_path": [
                "/Hello World.Notebook/notebook-content.py",
                "/subfolder/Hello World Subfolder.Notebook/notebook-content.py"
            ]
        },
        {
            "find_value": "\\#\\s*META\\s+\"default_lakehouse\":\\s*\"([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})\"",
            "replace_value": {
                "PPE": "$items.Lakehouse.WithoutSchema.id",
                "PROD": "$items.Lakehouse.WithoutSchema.id"
            },
            "is_regex": "true",
            "file_path": "/Example Notebook.Notebook/notebook-content.py"
        },
        {
            "find_value": "\\#\\s*META\\s+\"default_lakehouse_workspace_id\":\\s*\"([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})\"",
            "replace_value": { "PPE": "$workspace.id", "PROD": "$workspace.id" },
            "is_regex": "true",
            "file_path": "/Example Notebook.Notebook/notebook-content.py"
        }
    ],
    "spark_pool": [
        {
            "instance_pool_id": "72c68dbc-0775-4d59-909d-a47896f4573b",
            "replace_value": {
                "PPE": { "type": "Capacity", "name": "CapacityPool_Large_PPE" },
                "PROD": { "type": "Capacity", "name": "CapacityPool_Large_PROD" }
            },
            "item_name": "World"
        }
    ]
}
```

## Sample Parameter File

An exhaustive example of all capabilities currently supported in the `parameter.yml` file.

```yaml
find_replace:
    - find_value: "123e4567-e89b-12d3-a456-426614174000" # lakehouse GUID to be replaced
      replace_value:
          PPE: "f47ac10b-58cc-4372-a567-0e02b2c3d479" # PPE lakehouse GUID
          PROD: "9b2e5f4c-8d3a-4f1b-9c3e-2d5b6e4a7f8c" # PROD lakehouse GUID
      item_type: "Notebook" # filter on notebook files
      item_name: ["Hello World", "Goodbye World"] # filter on specific notebook files

    # enable_environment_variable_replacement feature flag to replace workspace ID
    - find_value: "8f5c0cec-a8ea-48cd-9da4-871dc2642f4c" # workspace ID to be replaced
      replace_value:
          PPE: "$ENV:ppe_workspace_id" # PPE workspace ID (ENV variable)
          PROD: "$ENV:prod_workspace_id" # PROD workspace ID (ENV variable)
      file_path: # filter on notebook files with these paths
          - "/Hello World.Notebook/notebook-content.py"
          - "\\Goodbye World.Notebook\\notebook-content.py"

    # lakehouse GUID to be replaced (using regex pattern)
    - find_value: \#\s*META\s+"default_lakehouse":\s*"([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})"
      replace_value:
          PPE: "$items.Lakehouse.Example_LH.$id" # PPE lakehouse GUID (dynamic)
          PROD: "$items.Lakehouse.Example_LH.$id" # PROD lakehouse GUID (dynamic)
      is_regex: "true" # enable regex pattern matching
      item_type: "Notebook" # filter on notebook files
      item_name: ["Hello World", "Goodbye World"] # filter on specific notebook files

    # lakehouse workspace ID to be replaced (using regex pattern)
    - find_value: \#\s*META\s+"default_lakehouse_workspace_id":\s*"([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})"
      replace_value:
          _ALL_: "$workspace.$id" # workspace ID of the target environment (dynamic)
      is_regex: "true" # enable regex pattern matching
      item_name: # filter on specific notebook files
          - "Hello World"
          - "Goodbye World"
      file_path: "**/notebook-content.py" # filter on notebook files using wildcard paths
      
    # workspace ID of "Dev Workspace" to be replaced with target workspace ID (dynamic)
    - find_value: "$workspace.Dev Workspace.$id"
      replace_value:
          PPE: "$workspace.$id"
          PROD: "$workspace.$id"
      item_type: "DataPipeline"

key_value_replace:
    # SQL Server Connection to be replaced
    - find_key: $.properties.activities[?(@.name=="Load_Intake")].typeProperties.source.datasetSettings.externalReferences.connection
      replace_value:
          PPE: "6c517159-d27a-41d5-b71e-ca1ecff6542b" # PPE SQL Server Connection
          PROD: "6c517159-d27a-41d5-b71e-ca1ecff6542b" # PROD SQL Server Connection
      item_type: "DataPipeline" # filter on data pipeline files

    # Schedule enabled state to be replaced
    - find_key: $.schedules[?(@.jobType=="Execute")].enabled
      replace_value:
          PPE: false # disable execution in PPE environment
          PROD: true # enable execution in PROD environment
      file_path: "**/.schedules" # filter on all .schedules files

spark_pool:
    - instance_pool_id: "72c68dbc-0775-4d59-909d-a47896f4573b" # spark_pool_instance_id to be replaced
      replace_value:
          PPE:
              type: "Capacity" # target spark pool type, only supports Capacity or Workspace
              name: "CapacityPool_Medium" # target spark pool name
          PROD:
              type: "Capacity" # target spark pool type, only supports Capacity or Workspace
              name: "CapacityPool_Large" # target spark pool name
      item_name: "World" # filter on environment file for environment named "World"

    - instance_pool_id: "e7b8f1c4-4a6e-4b8b-9b2e-8f1e5d6a9c3d" # spark_pool_instance_id to be replaced
      replace_value:
          PPE:
              type: "Workspace" # target spark pool type, only supports Capacity or Workspace
              name: "WorkspacePool_Medium" # target spark pool name
      item_name: ["World_1", "World_2", "World_3"] # filter on environment files for environments with these names
```

## Examples by Item Type

### Mirrored Azure Databricks Catalog

Connections and catalog settings in `definition.json` can differ between environments. Use `key_value_replace` to replace the Databricks workspace connection ID, the ADLS Gen2 storage connection ID (when present), catalog name, or mirroring settings.

<span class="md-h4-nonanchor">parameter.yml file</span>

```yaml
key_value_replace:
    - find_key: $.databricksWorkspaceConnectionId
      replace_value:
          TEST: "22222222-2222-2222-2222-222222222222"
      item_type: MirroredAzureDatabricksCatalog
      item_name: mir_databricks
    - find_key: $.storageConnectionId
      replace_value:
          TEST: "33333333-3333-3333-3333-333333333333"
      item_type: MirroredAzureDatabricksCatalog
      item_name: mir_databricks
    - find_key: $.catalogName
      replace_value:
          TEST: unity_catalog_test
      item_type: MirroredAzureDatabricksCatalog
      item_name: mir_databricks
```

<span class="md-h4-nonanchor">definition.json file</span>

```json
{
    "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/mirroredAzureDatabricksCatalog/definition/mirroredAzureDatabricksCatalogDefinition/1.0.0/schema.json",
    "autoSync": "Enabled",
    "catalogName": "unity_catalog_dev",
    "databricksWorkspaceConnectionId": "11111111-1111-1111-1111-111111111111",
    "storageConnectionId": "44444444-4444-4444-4444-444444444444",
    "mirroringMode": "Partial",
    "mirrorConfiguration": {
        "schemas": [
            {
                "mirroringMode": "Full",
                "name": "sales"
            }
        ]
    }
}
```

### Graph Query Sets

#### `find_replace` Parameterization Case

**Case:** A Graph Query Set references a Graph Model in the same workspace using explicit item and workspace IDs in the embedded `modelReference` in `exportedDefinition.json`. Parameterize both IDs to point the query set to the corresponding Graph Model in the target workspace.

**Solution:** Inspect the definition file and use the item and workspace IDs from `modelReference` as the `find_value` values. The example below points `GraphQuerySet_Sample` to `Sample_Graph` in the target workspace.

<span class="md-h4-nonanchor">parameter.yml file</span>

```yaml
find_replace:
    - find_value: "7c3482bd-a38f-4d01-b520-242e942bda7c"
      replace_value:
          PPE: "$items.GraphModel.Sample_Graph.$id"
          PROD: "$items.GraphModel.Sample_Graph.$id"
      file_path: "/GraphQuerySet_Sample.GraphQuerySet/exportedDefinition.json"
    - find_value: "2af52fd8-85d2-4e47-a295-6e7b311165c7"
      replace_value:
          PPE: "$workspace.$id"
          PROD: "$workspace.$id"
      file_path: "/GraphQuerySet_Sample.GraphQuerySet/exportedDefinition.json"
```

<span class="md-h4-nonanchor">exportedDefinition.json file</span>

```json
{
    "dependencies": [
        {
            "ArtifactType": "GraphIndex",
            "ArtifactObjectId": "942bda7c-242e-b520-4d01-a38f7c3482bd",
            "FolderObjectId": "00000000-0000-0000-0000-000000000000"
        }
    ],
    "indirectDependencies": [],
    "ArtifactContents": [
        {
            "ContentType": 1,
            "Value": "{\"$schema\":\"https://developer.microsoft.com/json-schemas/fabric/item/graphQuerySet/definition/1.1.0/schema.json\",\"queries\":[],\"modelReference\":{\"itemId\":\"7c3482bd-a38f-4d01-b520-242e942bda7c\",\"workspaceId\":\"2af52fd8-85d2-4e47-a295-6e7b311165c7\"}}",
            "ContentId": null
        }
    ],
    "ConfigurationCategories": []
}
```

If you need to repoint the query set to a Graph Model in another workspace, use `$workspace.<workspace_name>.$items.GraphModel.<model_name>.$id` for the item ID and `$workspace.<workspace_name>.$id` for the workspace ID. Specify the workspace and model names for each environment, and ensure the deploying identity has access to the referenced workspace.

### Notebooks

#### `find_replace` Parameterization Case

**Case:** A Notebook is attached to a Lakehouse which resides in different workspaces. The Workspace and Lakehouse GUIDs in the Notebook need to be updated to ensure the Notebook points to the correct Lakehouse once deployed.

**Solution:** In the `notebook-content.py` file, the default_lakehouse `47592d55-9a83-41a8-9b21-e1ef44264161`, and default_lakehouse_workspace_id `2190baad-a374-4114-addd-0dcf0533e69d` must be replaced with the corresponding GUIDs of the Lakehouse in the target environment (PPE/PROD/etc). This replacement is managed by the `find_replace` input in the `parameter.yml` file where fabric-cicd finds every instance of the string within the specified repository files and replaces it with the string for the deployed environment.

<span class="md-h4-nonanchor">parameter.yml file</span>

```yaml
find_replace:
    - find_value: "47592d55-9a83-41a8-9b21-e1ef44264161" # lakehouse GUID to be replaced
      replace_value:
          PPE: "a21e502a-51a5-4455-bb3d-6faf1e3e21fb" # PPE lakehouse GUID
          PROD: "1069f2ff-bb30-42a0-97b3-1f4655705b8a" # PROD lakehouse GUID
      item_type: "Notebook" # filter on notebook files
      item_name: ["Hello World", "Goodbye World"] # filter on specific notebook files
    - find_value: "2190baad-a374-4114-addd-0dcf0533e69d" # workspace ID to be replaced
      replace_value:
          PPE: "5a6ebbe6-9289-4105-b47c-cf158247b911" # PPE workspace ID
          PROD: "f9e8cbe0-2669-4e06-a026-7c75e5af8107" # PROD workspace ID
      file_path: # filter on notebook files with these paths
          - "/Hello World.Notebook/notebook-content.py"
          - "\\Goodbye World.Notebook\\notebook-content.py"
```

<span class="md-h4-nonanchor">notebook-content.py file</span>

```python
# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "47592d55-9a83-41a8-9b21-e1ef44264161",
# META       "default_lakehouse_name": "Example_LH",
# META       "default_lakehouse_workspace_id": "2190baad-a374-4114-addd-0dcf0533e69d"
# META     },
# META     "environment": {
# META       "environmentId": "a277ea4a-e87f-8537-4ce0-39db11d4aade",
# META       "workspaceId": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# CELL ********************

df = spark.sql("SELECT * FROM Example_LH.Table1 LIMIT 1000")
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
```

#### Advanced `find_replace` Parameterization Case

**Case:** A Notebook is attached to a Lakehouse which resides in the same workspace. When deploying both the Lakehouse and the Notebook to a target environment (PPE/PROD/etc), the Workspace and Lakehouse GUIDs referenced in the Notebook must be updated to ensure it correctly points to the corresponding Lakehouse in the new environment.

**Solution:** This approach uses `find_value` [**regex**](#find_value-regex)\*\* and [**dynamic replacement variables**](#dynamic-replacement) to manage replacement. In the `find_replace` input in the `parameter.yml` file, the `is_regex` field is set to `"true"`, enabling fabric-cicd to find a string value within the _specified_ repository files that matches the provided regex pattern.

This approach is particularly useful for replacing values that are not known until deployment time, such as item IDs.

\*\*The regex pattern must include a capture group, defined using `()`, and the `find_value` must always match **group 1**. The value captured in this group will be dynamically replaced with the appropriate value for the deployed environment.

<span class="md-h4-nonanchor">parameter.yml file</span>

```yaml
find_replace:
    # lakehouse GUID matching group 1 of regex pattern to be replaced
    - find_value: \#\s*META\s+"default_lakehouse":\s*"([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})"
      replace_value:
          PPE: "$items.Lakehouse.Example_LH.$id" # PPE lakehouse GUID (dynamic)
          PROD: "$items.Lakehouse.Example_LH.$id" # PROD lakehouse GUID (dynamic)
      is_regex: "true"
      item_type: "Notebook" # filter on notebook files
      item_name: ["Hello World", "Goodbye World"] # filter on specific notebook files
    # workspace ID matching group 1 of regex pattern to be replaced
    - find_value: \#\s*META\s+"default_lakehouse_workspace_id":\s*"([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})"
      replace_value:
          PPE: "$workspace.$id" # PPE workspace ID (dynamic)
          PROD: "$workspace.$id" # PROD workspace ID (dynamic)
      is_regex: "true"
      file_path: # filter on notebook files with these paths
          - "/Hello World.Notebook/notebook-content.py"
          - "\\Goodbye World.Notebook\\notebook-content.py"
```

<span class="md-h4-nonanchor">notebook-content.py file</span>

```python
# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "123e4567-e89b-12d3-a456-426614174000",
# META       "default_lakehouse_name": "Example_LH",
# META       "default_lakehouse_workspace_id": "8f5c0cec-a8ea-48cd-9da4-871dc2642f4c"
# META     },
# META     "environment": {
# META       "environmentId": "a277ea4a-e87f-8537-4ce0-39db11d4aade",
# META       "workspaceId": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# CELL ********************

df = spark.sql("SELECT * FROM Example_LH.Table1 LIMIT 1000")
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
```

#### TSQL Notebook with SQL Endpoint Parameterization Case

**Case:** A TSQL Notebook is attached to a Lakehouse SQL Endpoint. The SQL Endpoint ID in the Notebook needs to be updated to point to the corresponding SQL Endpoint in the target environment.

**Solution:** Use `$items.Lakehouse.<lakehouse_name>.$sqlendpointid` to dynamically retrieve the SQL Endpoint ID.

<span class="md-h4-nonanchor">parameter.yml file</span>

```yaml
find_replace:
    - find_value: "37dc8a41-dea9-465d-b528-3e95043b2356"
      replace_value:
          PPE: "$items.Lakehouse.Example_LH.$sqlendpointid"
          PROD: "$items.Lakehouse.Example_LH.$sqlendpointid"
      item_type: "Notebook"
```

<span class="md-h4-nonanchor">notebook-content.py file</span>

```python
# META {
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "123e4567-e89b-12d3-a456-426614174000",
# META       "default_lakehouse_name": "Example_LH",
# META       "default_lakehouse_sql_endpoint": "37dc8a41-dea9-465d-b528-3e95043b2356"
# META     }
# META   }
# META }
```

### Data Pipelines

#### `key_value_replace` Parameterization Case

**Case:** A Data Pipeline is attached to data sources via the Connection Id. Connections are not deployed with fabric-cicd and therefore need to be parameterized. In the `pipeline-content.json` file, the SQL Server Connection Id `c517e095-ed87-4665-95fa-8cdb1e751fba`, must be replaced with the corresponding GUIDs of the SQL Server in the target environment (PPE/PROD/etc).

**Solution:** This replacement is managed by the `find_key` input in the `parameter.yml` file where fabric-cicd finds every instance of the key within the _specified_ repository files and replaces it with the string for the deployed environment.

<span class="md-h4-nonanchor">parameter.yml file</span>

```yaml
key_value_replace:
    - find_key: $.properties.activities[?(@.name=="Copy Data")].typeProperties.source.datasetSettings.externalReferences.connection
      replace_value:
          PPE: "f47ac10b-58cc-4372-a567-0e02b2c3d479" # PPE SQL Connection GUID
          PROD: "9b2e5f4c-8d3a-4f1b-9c3e-2d5b6e4a7f8c" # PROD SQL Connection GUID
      item_type: "DataPipeline" # filter on Data Pipelines files
      item_name: "Example Pipeline" # filter on specific Data Pipelines files
```

<span class="md-h4-nonanchor">pipeline-content.json file</span>

```json
{
    "properties": {
        "activities": [
            {
                "name": "Copy Data",
                "type": "Copy",
                "dependsOn": [],
                "policy": {
                    "timeout": "0.12:00:00",
                    "retry": 0,
                    "retryIntervalInSeconds": 30,
                    "secureOutput": false,
                    "secureInput": false
                },
                "typeProperties": {
                    "source": {
                        "type": "AzureSqlSource",
                        "queryTimeout": "02:00:00",
                        "partitionOption": "None",
                        "datasetSettings": {
                            "annotations": [],
                            "type": "AzureSqlTable",
                            "schema": [],
                            "typeProperties": {
                                "schema": "Dataprod",
                                "table": "DIM_Calendar",
                                "database": "unified"
                            },
                            "externalReferences": {
                                "connection": "c517e095-ed87-4665-95fa-8cdb1e751fba"
                            }
                        }
                    },
                    "sink": {
                        "type": "LakehouseTableSink",
                        "tableActionOption": "Append",
                        "datasetSettings": {
                            "annotations": [],
                            "linkedService": {
                                "name": "Unified",
                                "properties": {
                                    "annotations": [],
                                    "type": "Lakehouse",
                                    "typeProperties": {
                                        "workspaceId": "2d2e0ae2-9505-4f0c-ab42-e76cc11fb07d",
                                        "artifactId": "31dd665e-95f3-4575-9f46-70ea5903d89b",
                                        "rootFolder": "Tables"
                                    }
                                }
                            },
                            "type": "LakehouseTable",
                            "schema": [],
                            "typeProperties": {
                                "schema": "Dataprod",
                                "table": "DIM_Calendar"
                            }
                        }
                    },
                    "enableStaging": false,
                    "translator": {
                        "type": "TabularTranslator",
                        "typeConversion": true,
                        "typeConversionSettings": {
                            "allowDataTruncation": true,
                            "treatBooleanAsNumber": false
                        }
                    }
                }
            }
        ]
    }
}
```

### Schedules

#### `key_value_replace` Parameterization Case

**Case:** Items with schedules need to have their execution settings parameterized across environments. The `enabled` field in `.schedules` files typically needs different values for different environments (e.g., disabled in test environments, enabled in production).

**Solution:** In the `.schedules` file, the `enabled` field for Execute jobs must be replaced with environment-specific boolean values. This replacement is managed by the `key_value_replace` input in the `parameter.yml` file where fabric-cicd finds the JSONPath expression within the specified repository files and replaces it with the appropriate value for the deployed environment.

<span class="md-h4-nonanchor">parameter.yml file</span>

```yaml
key_value_replace:
    - find_key: $.schedules[?(@.jobType=="Execute")].enabled
      replace_value:
          PPE: false
          PROD: true
      file_path: "**/.schedules"
```

<span class="md-h4-nonanchor">.schedules file</span>

```json
{
    "$schema": "https://developer.microsoft.com/json-schemas/fabric/gitIntegration/schedules/1.0.0/schema.json",
    "schedules": [
        {
            "enabled": true,
            "jobType": "Execute",
            "configuration": {
                "type": "Cron",
                "startDateTime": "2025-07-01T12:00:00",
                "endDateTime": "2029-07-01T12:00:00",
                "localTimeZoneId": "Pacific Standard Time",
                "interval": 15
            }
        }
    ]
}
```

**Note:** The `.schedules` file contains JSON content but does not have a `.json` file extension. The fabric-cicd library automatically detects and processes files with valid JSON content regardless of their file extension, making this parameterization work seamlessly.

### Environments

#### `spark_pool` Parameterization Case

**Case:** An Environment is attached to a Capacity level Custom Pool. The `instance_pool_id` in `Sparkcompute.yml` is workspace-specific and will differ between environments. The Spark Pool needs to be parameterized so fabric-cicd can resolve the correct pool in the target workspace. **Note:** Defining different names per environment is supported in the `parameter.yml` file. In the `Sparkcompute.yml` file, the referenced instance_pool_id `72c68dbc-0775-4d59-909d-a47896f4573b` points to a capacity custom pool named `CapacityPool_Large` of pool type `Capacity` for the `PROD` environment.

**Solution:** This replacement is managed by the `spark_pool` input in the `parameter.yml` file where fabric-cicd finds every instance of the `instance_pool_id` and replaces it with the pool type and pool name for the _specified_ environment file.

<span class="md-h4-nonanchor">parameter.yml file</span>

```yaml
spark_pool:
    - instance_pool_id: "72c68dbc-0775-4d59-909d-a47896f4573b" # spark_pool_instance_id to be replaced
      replace_value:
          PPE:
              type: "Capacity" # target spark pool type, only supports Capacity or Workspace
              name: "CapacityPool_Medium" # target spark pool name
          PROD:
              type: "Capacity" # target spark pool type, only supports Capacity or Workspace
              name: "CapacityPool_Large" # target spark pool name
      item_name: "World" # filter on environment file for environment named "World"
```

<span class="md-h4-nonanchor">Sparkcompute.yml</span>

```yaml
enable_native_execution_engine: false
instance_pool_id: 72c68dbc-0775-4d59-909d-a47896f4573b
driver_cores: 16
driver_memory: 112g
executor_cores: 16
executor_memory: 112g
dynamic_executor_allocation:
    enabled: false
    min_executors: 31
    max_executors: 31
runtime_version: 1.3
```

### Dataflows

Dataflows can have different kinds of Fabric sources and destinations that need to be parameterized, depending on the scenario.

#### Parameterization Overview

Take a Lakehouse source/destination as an example, the Lakehouse is connected to a Dataflow in the following ways:

1. Connection Id in the `queryMetadata.json` file:
    - Connections are not deployed with fabric-cicd and therefore need to be parameterized.
2. Workspace and item IDs in the `mashup.pq` file:
    - Source and/or destination item references, such as a Dataflow (source only\*\*), Lakehouse, Warehouse, etc. appear in the `mashup.pq` file and need to be parameterized to ensure proper deployment across environments.

**\*\*Note:** A Dataflow that sources from another Dataflow introduces a dependency that may require a specific order of deploying (source first then dependent). A Dataflow is referenced by the item ID in the workspace and the actual workspace ID, this makes re-pointing more complex (see parameterization guidance below).

#### Parameterization Guidance

Connections must be parameterized in addition to item references.

<span class="md-h4-nonanchor">Scenarios When Deploying a Dataflow that contains a source Dataflow reference:</span>

1. Source Dataflow exists in the **same workspace** as the dependent Dataflow:
    - The source Dataflow must be deployed BEFORE the dependent Dataflow (especially during first time deployment).
    - To handle this dependency correctly and prevent deployment errors, set up the `find_replace` parameter with the following requirements (incorrect setup may introduce failure during Dataflow deployment):
        - Set `find_value` to match the `dataflowId` GUID referenced in the `mashup.pq` file (literal string or [regex](#find_value-regex)).
        - Set `replace_value` to the variable `$items.Dataflow.<The Source Dataflow Name>.$id`. **Important:** Make sure the **item type** is `"Dataflow"` and the **item name** matches the source Dataflow name in the repository directory exactly (case sensitive, include any spaces).
        - File filters are optional but recommended when using a regex pattern for `find_value`.
        - **You don't need to parameterize the source Dataflow workspace ID here** as the library automatically handles this replacement when you use the items variable in _this_ Dataflow scenario.
    - **How this works:** This parameterization approach ensures correct deployment of interdependent Dataflows while automatically updating references to point to the newly deployed Dataflow in the target workspace.
    - Example parameter input:

    ```yaml
    find_replace:
        # The ID of the source Dataflow referenced in mashup.pq
        - find_value: "0187104d-7a35-4abe-a2ca-a241ec81c8f1"
          # Type = Dataflow and Name = <The Source Dataflow Name>, Attribute = id
          replace_value:
              PPE: "$items.Dataflow.Source Dataflow.$id"
              PROD: "$items.Dataflow.Source Dataflow.$id"
          # Optional fields:
          file_path:
              - "\\Referencing Dataflow.Dataflow\\mashup.pq"
    ```

2. Source Dataflow exists in a **different workspace** from the dependent Dataflow:
    - When the source Dataflow exists in a different workspace, deployment order doesn't matter.
    - To re-point the source Dataflow from one workspace to another workspace, you can parameterize using the `find_replace` parameter. The Dataflow ID AND Workspace ID of the source Dataflow both need to be parameterized.
    - **Note:** dynamic replacement for item ID and workspace ID will NOT work here since the source Dataflow does not exist in the _repository directory_.

<span class="md-h4-nonanchor">Scenarios When Deploying a Dataflow that contains other Fabric items (e.g., Lakehouse, Warehouse, etc.) references:</span>

1. Source and/or destination item exists in the **same workspace** as the dependent Dataflow:
    - Use the `find_replace` parameter to update references so they point to the corresponding items in the target workspace.
    - You need to parameterize both the item ID and workspace ID found in the `mashup.pq` file.
    - Best practices for Dataflow parameterization:
        - Use a [regex](#find_value-regex) for the `find_value` to avoid hardcoding GUIDs and simplify maintenance
        - Use [dynamic replacement](#dynamic-replacement) to eliminate multi-phase deployments
    - Adding file filters to target specific Dataflow files provides more precise control.

2. Source/destination item exists in a **different workspace** from the dependent Dataflow:
    - Use the `find_replace` parameter to update references so they point to items in the different workspace.
    - Parameterize both the item ID and workspace ID found in the `mashup.pq` file.
    - Use a regex pattern for the `find_value` to avoid hardcoding GUIDs and simplify maintenance.
    - **Note:** dynamic replacement won't work in this scenario - it only works for items in the same workspace as the Dataflow.
    - Adding file filters helps target specific Dataflow files for more precise control.

#### Advanced `find_replace` Parameterization Case

**Case:** A Dataflow points to a destination Lakehouse. The Lakehouse exists in the same workspace as the Dataflow. In the `mashup.pq` file, the following GUIDs need to be replaced:

- The workspaceId `e6a8c59f-4b27-48d1-ae03-7f92b1c6458d` with the target workspace Id.
- The lakehouseId `3d72f90e-61b5-42a8-9c7e-b085d4e31fa2` with the corresponding Id of the Lakehouse in the target environment (PPE/PROD/etc).

**Solution:** These replacements are managed using a regex pattern as input for the `find_value` in the `parameter.yml` file, which finds the matching value in the _specified_ repository files and replaces it with the dynamically retrieved workspace or item Id of the target environment.

**Note:** While Connection IDs are shown in this example, they are not the main focus. Connection parameterization may vary depending on your specific scenario.

<span class="md-h4-nonanchor">parameter.yml file</span>

```yaml
find_replace:
    # Lakehouse workspace ID regex - matches the workspaceId GUID
    - find_value: Navigation_1\s*=\s*Pattern\{\[workspaceId\s*=\s*"([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})"\]\}
      replace_value:
          PPE: "$workspace.$id" # PPE workspace ID (dynamic)
          PROD: "$workspace.$id"
      is_regex: "true" # Activate find_value regex matching
      file_path: "/Sample Dataflow.Dataflow/mashup.pq"

    # Lakehouse ID regex - matches the lakehouseId GUID
    - find_value: Navigation_2\s*=\s*Navigation_1\{\[lakehouseId\s*=\s*"([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})"\]\}
      replace_value:
          PPE: "$items.Lakehouse.Sample_LH.$id" # Sample_LH Lakehouse ID in PPE (dynamic)
          PROD: "$items.Lakehouse.Sample_LH.$id"
      is_regex: "true" # Activate find_value regex matching
      file_path: "/Sample Dataflow.Dataflow/mashup.pq"

    # Connection ID - Cluster ID
    - find_value: "8e4f92a7-3c18-49d5-b6d0-7f2e591ca4e8"
      replace_value:
          PPE: "76a8f5c3-e4b2-48d1-9c7f-382d69a5e7b0" # PPE Cluster ID
          PROD: "f297e14d-6c83-42a5-b718-59d40e3f8c2d" # PROD Cluster ID
      file_path: "/Sample Dataflow.Dataflow/queryMetadata.json"

    # Connection ID - Datasource ID
    - find_value: "d12c5f7b-90a3-47e6-8d2c-3fb59e01d47a"
      replace_value:
          PPE: "25b9a417-3d8e-4f62-901c-75de6ba84f35" # PPE Datasource ID
          PROD: "cb718d96-5ae2-47fc-8b93-1d24c0f5e8a7" # PROD Datasource ID
      file_path: "/Sample Dataflow.Dataflow/queryMetadata.json"
```

<span class="md-h4-nonanchor">queryMetadata.json file</span>

```json
{
    "formatVersion": "202502",
    "computeEngineSettings": {},
    "name": "Sample Dataflow",
    "queryGroups": [],
    "documentLocale": "en-US",
    "queriesMetadata": {
        "Table": {
            "queryId": "ba67667b-14c0-4536-a92d-feafc73baa4b",
            "queryName": "Table",
            "loadEnabled": false
        },
        "Table_DataDestination": {
            "queryId": "a157a378-b510-4d95-bb82-5a7c80df8b4c",
            "queryName": "Table_DataDestination",
            "isHidden": true,
            "loadEnabled": false
        }
    },
    "connections": [
        {
            "path": "Lakehouse",
            "kind": "Lakehouse",
            "connectionId": "{\"ClusterId\":\"8e4f92a7-3c18-49d5-b6d0-7f2e591ca4e8\",\"DatasourceId\":\"d12c5f7b-90a3-47e6-8d2c-3fb59e01d47a\"}"
        }
    ]
}
```

<span class="md-h4-nonanchor">mashup.pq file</span>

```pq
[StagingDefinition = [Kind = "FastCopy"]]
section Section1;
[DataDestinations = {[Definition = [Kind = "Reference", QueryName = "Table_DataDestination", IsNewTarget = true], Settings = [Kind = "Automatic", TypeSettings = [Kind = "Table"]]]}]
shared Table = let
  Source = Table.FromRows(Json.Document(Binary.Decompress(Binary.FromText("i45WckksSUzLyS9X0lEyBGKP1JycfKVYHYhEQGZBak5mXipQwgiIw/OLclLAkn75JalJ+fnZQEFjmC4FhHRwam5iXklmsm9+SmoOUN4EiMFsBVTzoRabArGLG0x/LAA=", BinaryEncoding.Base64), Compression.Deflate)), let _t = ((type nullable text) meta [Serialized.Text = true]) in type table [Item = _t, Id = _t, Name = _t]),
  #"Changed column type" = Table.TransformColumnTypes(Source, {{"Item", type text}, {"Id", Int64.Type}, {"Name", type text}}),
  #"Added custom" = Table.TransformColumnTypes(Table.AddColumn(#"Changed column type", "IsDataflow", each if [Item] = "Dataflow" then true else false), {{"IsDataflow", type logical}}),
  #"Added custom 1" = Table.TransformColumnTypes(Table.AddColumn(#"Added custom", "ContainsHello", each if Text.Contains([Name], "Hello") then 1 else 0), {{"ContainsHello", Int64.Type}})
in
  #"Added custom 1";
shared Table_DataDestination = let
  Pattern = Lakehouse.Contents([CreateNavigationProperties = false, EnableFolding = false]),
  Navigation_1 = Pattern{[workspaceId = "e6a8c59f-4b27-48d1-ae03-7f92b1c6458d"]}[Data],
  Navigation_2 = Navigation_1{[lakehouseId = "3d72f90e-61b5-42a8-9c7e-b085d4e31fa2"]}[Data],
  TableNavigation = Navigation_2{[Id = "Items", ItemKind = "Table"]}?[Data]?
in
  TableNavigation;
```

### Graph Models

#### Lakehouse Data Source Parameterization Case

**Case:** A Graph Model reads Delta tables from a Lakehouse. Each table path in the Graph Model's `dataSources.json` file contains the source Workspace and Lakehouse IDs, which must be updated for the target environment.

**Solution:** Use `find_replace` with dynamic replacement variables to replace the source Workspace and Lakehouse IDs.

**Note:** Before deploying the Graph Model, the target Lakehouse must contain the expected schema. Graph Model creation will fail if the Lakehouse is empty or its schema is incompatible.

In the example below, the Graph Model references the `factsales` table in the Lakehouse.

<span class="md-h4-nonanchor">parameter.yml file</span>

```yaml
find_replace:
    - find_value: "2af52fd8-85d2-4e47-a295-6e7b311165c7" # source workspace ID
      replace_value:
          PPE: "$workspace.$id"
          PROD: "$workspace.$id"
            file_path: "/SalesGraphModel.GraphModel/dataSources.json"
    - find_value: "a4d9b672-3e81-4f5c-9a20-7b16d8c043ef" # source Lakehouse ID
      replace_value:
          PPE: "$items.Lakehouse.Sales_Lakehouse.$id"
          PROD: "$items.Lakehouse.Sales_Lakehouse.$id"
            file_path: "/SalesGraphModel.GraphModel/dataSources.json"
```

<span class="md-h4-nonanchor">dataSources.json file</span>

```json
{
    "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/graphIndex/definition/dataSources/1.0.0/schema.json",
    "dataSources": [
        {
            "name": "factsales",
            "type": "DeltaTable",
            "properties": {
                "path": "abfss://2af52fd8-85d2-4e47-a295-6e7b311165c7@onelake.dfs.fabric.microsoft.com/a4d9b672-3e81-4f5c-9a20-7b16d8c043ef/Tables/factsales"
            }
        }
    ]
}
```

### Semantic Models

#### `key_value_replace` Parameterization Case

**Case:** A Semantic Model in TMDL format defines Power Query parameters (for example, `ServerName` and `'Database Name'`) in `definition/expressions.tmdl`, plus server and database properties in `definition/dataSources.tmdl`. Their values need to vary by target environment.

**Solution:** Use `key_value_replace` with TMDL path `find_key` values to replace each parameter and data-source property by name. Only the parameter literals and scalar data-source properties change; metadata, lineage tags, annotations, and other lines remain untouched. See [TMDL paths](#tmdl-paths) for supported paths and value formatting.

<span class="md-h4-nonanchor">parameter.yml file</span>

```yaml
key_value_replace:
    - find_key: expression.ServerName
      replace_value:
          PPE: "ppe-server.database.windows.net"
          PROD: "prod-server.database.windows.net"
      item_type: "SemanticModel"
      item_name: "Sales Model"
      match_policy: "strict"
    - find_key: expression.'Database Name'
      replace_value:
          PPE: "SalesPPE"
          PROD: "SalesPROD"
      item_type: "SemanticModel"
      item_name: "Sales Model"
      match_policy: "strict"
    - find_key: "dataSource.Sales.connectionDetails.address.server"
      replace_value:
          PPE: "ppe-server.database.windows.net"
          PROD: "prod-server.database.windows.net"
      item_type: "SemanticModel"
      item_name: "Sales Model"
      match_policy: "strict"
    - find_key: "dataSource.Sales.connectionDetails.address.database"
      replace_value:
          PPE: "SalesPPE"
          PROD: "SalesPROD"
      item_type: "SemanticModel"
      item_name: "Sales Model"
      match_policy: "strict"
```

<span class="md-h4-nonanchor">expressions.tmdl (before)</span>

```tmdl
expression ServerName = "dev-server.database.windows.net" meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]
	lineageTag: 6a2d1f3e-8b4c-4d7a-9e1f-2c3b4a5d6e7f

expression 'Database Name' =
		"SalesDEV" meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]
	lineageTag: 7b3e2a4f-9c5d-4e8b-8f2a-3d4c5b6e7f80
```

<span class="md-h4-nonanchor">expressions.tmdl (after deploying to PROD)</span>

```tmdl
expression ServerName = "prod-server.database.windows.net" meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]
	lineageTag: 6a2d1f3e-8b4c-4d7a-9e1f-2c3b4a5d6e7f

expression 'Database Name' =
		"SalesPROD" meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]
	lineageTag: 7b3e2a4f-9c5d-4e8b-8f2a-3d4c5b6e7f80
```

<span class="md-h4-nonanchor">dataSources.tmdl (before)</span>

```tmdl
dataSource Sales
	connectionDetails
		protocol: tds
		address
			server: dev-server.database.windows.net
			database: SalesDEV
```

<span class="md-h4-nonanchor">dataSources.tmdl (after deploying to PROD)</span>

```tmdl
dataSource Sales
	connectionDetails
		protocol: tds
		address
			server: prod-server.database.windows.net
			database: SalesPROD
```

With `match_policy: "strict"`, the deployment fails before the Semantic Model is published if a parameter or data-source property is missing or defined more than once in the item. See [`match_policy`](#match_policy).

### Reports

Reports can reference Semantic Models in two ways: `byPath` (relative path to a model in the same repository) or `byConnection` (connection string to a model in Power BI service).

#### Parameterization Overview

**`byPath` - No Parameterization Needed**

When a Report uses `byPath` to reference a Semantic Model in the same repository, the library automatically converts it to `byConnection` format during deployment. The Semantic Model must exist in the repository for this to work.

**`byConnection` - Requires Parameterization**

When Reports and Semantic Models are deployed separately (e.g., models first, then reports), or when Reports need to connect to models in Power BI Online service, use `byConnection` with parameterization to rebind reports to different semantic models across environments. This approach supports both same-workspace and cross-workspace binding scenarios.

**Case:** A Report uses `byConnection` to reference a Semantic Model deployed to Power BI Online. The connection string contains environment-specific values (workspace ID, semantic model name, and semantic model ID) that must be updated for each target environment (PPE, PROD, etc.). The semantic model can be in the same workspace as the report or in a different workspace.

**Note:** This case does not apply to the `semantic_model_binding` parameter.

**Solution:** Use `find_replace` or `key_value_replace` in the `parameter.yml` file to parameterize the connection string components.

#### `find_replace` Parameterization Case

This approach replaces individual parts of the connection string (workspace ID, model name, model ID) with environment-specific values. This enables granular control over each component in the connection string and allows the option to apply dynamic replacement variables where needed.

**Note:** The examples below use placeholder values (e.g., `MyReport`, `YourSemanticModelName`). Replace these with your actual report and semantic model names. For a working example, see `sample/workspace/parameter.yml` which references the `ByConnection.Report` and `ABC.SemanticModel` items.

<span class="md-h4-nonanchor">parameter.yml file</span>

```yaml
find_replace:
    # Replace workspace ID in connection string
    - find_value: "dev-workspace-id"
      replace_value:
          PPE: "$workspace.$id" # PPE workspace ID
          PROD: "$workspace.$id" # PROD workspace ID
      item_type: "Report"
      file_path: "/MyReport.Report/definition.pbir"

    # Replace semantic model name in connection string
    - find_value: "dev-semantic-model"
      replace_value:
          PPE: "ppe-semantic-model-name"
          PROD: "prod-semantic-model-name"
      item_type: "Report"
      file_path: "/MyReport.Report/definition.pbir"

    # Replace semantic model ID in connection string with dynamic replacement
    - find_value: "00000000-0000-0000-0000-000000000000"
      replace_value:
          PPE: "$items.SemanticModel.YourSemanticModelName.$id"
          PROD: "$items.SemanticModel.YourSemanticModelName.$id"
      item_type: "Report"
      file_path: "/MyReport.Report/definition.pbir"
```

<span class="md-h4-nonanchor">definition.pbir</span>

```json
{
    "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definitionProperties/2.0.0/schema.json",
    "version": "4.0",
    "datasetReference": {
        "byConnection": {
            "connectionString": "Data Source=powerbi://api.powerbi.com/v1.0/myorg/dev-workspace-id;initial catalog=dev-semantic-model;access mode=readonly;integrated security=ClaimsToken;semanticmodelid=00000000-0000-0000-0000-000000000000"
        }
    }
}
```

#### `key_value_replace` Parameterization Case

This approach replaces the entire connection string with environment-specific values. This simplifies the parameter configuration, however, dynamic replacement variables are not supported in this example as they cannot be embedded within a larger string value.

<span class="md-h4-nonanchor">parameter.yml file</span>

```yaml
key_value_replace:
    - find_key: $.datasetReference.byConnection.connectionString
      replace_value:
          PPE: "Data Source=powerbi://api.powerbi.com/v1.0/myorg/ppe-workspace-guid;initial catalog=ppe-semantic-model;access mode=readonly;integrated security=ClaimsToken;semanticmodelid=ppe-model-guid"
          PROD: "Data Source=powerbi://api.powerbi.com/v1.0/myorg/prod-workspace-guid;initial catalog=prod-semantic-model;access mode=readonly;integrated security=ClaimsToken;semanticmodelid=prod-model-guid"
      item_type: "Report"
      item_name: "MyReport"
```

<span class="md-h4-nonanchor">definition.pbir</span>

```json
{
    "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definitionProperties/2.0.0/schema.json",
    "version": "4.0",
    "datasetReference": {
        "byConnection": {
            "connectionString": "Data Source=powerbi://api.powerbi.com/v1.0/myorg/dev-workspace-id;initial catalog=dev-semantic-model;access mode=readonly;integrated security=ClaimsToken;semanticmodelid=00000000-0000-0000-0000-000000000000"
        }
    }
}
```

### Paginated Reports

#### `find_replace` Parameterization Case

**Case:** A Paginated Report (`.rdl` file) is connected to a Semantic Model via the `ConnectString` element in the `DataSources` section. The connection string contains an `Initial Catalog` value in the format `sobe_wowvirtualserver-<semantic-model-id>`, where the GUID is the Semantic Model's item ID. When deploying to a target environment (PPE/PROD/etc), this GUID must be updated to point to the corresponding Semantic Model in the target workspace.

**Solution:** Use `find_replace` in the `parameter.yml` file to replace the Semantic Model ID embedded in the connection string with the dynamically resolved ID of the Semantic Model in the target environment.

<span class="md-h4-nonanchor">parameter.yml file</span>

```yaml
find_replace:
    # Semantic Model ID in Paginated Report connection string
    - find_value: "4febdc09-e283-4a4f-9658-38bab81bab2d"
      replace_value:
          PPE: "$items.SemanticModel.ABC.$id" # PPE Semantic Model ID (dynamic)
          PROD: "$items.SemanticModel.ABC.$id" # PROD Semantic Model ID (dynamic)
      item_type: "PaginatedReport"
      file_path: "/ABC Paginated.PaginatedReport/ABC Paginated.rdl"
```

<span class="md-h4-nonanchor">ABC Paginated.rdl file</span>

```xml
<DataSources>
    <DataSource Name="ABC">
        <ConnectionProperties>
            <DataProvider>PBIDATASET</DataProvider>
            <ConnectString>Data Source=pbiazure://api.powerbi.com/;Identity Provider="https://login.microsoftonline.com/common, https://analysis.windows.net/powerbi/api, f0b72488-7082-488a-a7e8-eada97bd842d";Initial Catalog=sobe_wowvirtualserver-4febdc09-e283-4a4f-9658-38bab81bab2d;Integrated Security=ClaimsToken</ConnectString>
        </ConnectionProperties>
        <rd:SecurityType>None</rd:SecurityType>
    </DataSource>
</DataSources>
```

**Note:** The `Initial Catalog` value follows the format `sobe_wowvirtualserver-<semantic-model-id>`. Only the GUID portion needs to be parameterized.

### App Backends

**Case:** Connectors in an App Backend's `rayfin.yml` reference their source item (Lakehouse SQL analytics endpoint, Warehouse, SQL Database, or Semantic Model) by workspace ID and item ID. These IDs are not re-pointed automatically, even when the source item is in the same workspace, so the deployed app keeps reading from the original item.

**Solution:** Use `key_value_replace` with dynamic replacement variables to set `config.workspaceId` and `config.itemId` for each connector:

- **Same workspace:** use `$workspace.$id` and `$items.<item_type>.<item_name>.$id`. If the source item is deployed in the same run, it is published before the App Backend.
- **Lakehouse SQL analytics endpoint** (`fabric-sqlanalytics` connector): the item ID is the SQL analytics endpoint ID, not the Lakehouse ID. Use `$items.Lakehouse.<lakehouse_name>.$sqlendpointid`.
- **Different workspace:** use cross-workspace variables, such as `$workspace.<workspace_name>.$id` and `$workspace.<workspace_name>.$items.<item_type>.<item_name>.$id`.

Use `find_replace` or `key_value_replace` for other environment-specific values in `rayfin.yml`, such as `allowedRedirectUris`.

<span class="md-h4-nonanchor">parameter.yml file</span>

```yaml
key_value_replace:
    # Workspace that contains the connected Semantic Model
    - find_key: $.connectors.salesmodel.config.workspaceId
      replace_value:
          PPE: "$workspace.$id"
          PROD: "$workspace.$id"
      item_type: AppBackend
      item_name: sales-report
      file_path: "/sales-report.AppBackend/rayfin.yml"
    # Connected Semantic Model, deployed in the same run before the App Backend
    - find_key: $.connectors.salesmodel.config.itemId
      replace_value:
          PPE: "$items.SemanticModel.Sales.$id"
          PROD: "$items.SemanticModel.Sales.$id"
      item_type: AppBackend
      item_name: sales-report
      file_path: "/sales-report.AppBackend/rayfin.yml"

find_replace:
    # Environment-specific authentication redirect URI
    - find_value: "https://sales-dev.contoso.com"
      replace_value:
          PPE: "https://sales-ppe.contoso.com"
          PROD: "https://sales.contoso.com"
      item_type: AppBackend
      item_name: sales-report
```

<span class="md-h4-nonanchor">rayfin.yml file</span>

```yaml
services:
  auth:
    enabled: true
    fabric:
      enabled: true
    allowedRedirectUris:
    - https://sales-dev.contoso.com
  staticHosting:
    enabled: true
    indexDocument: index.html
connectors:
  salesmodel:
    connector: fabric-semanticmodel
    version: 1
    operations:
    - name: executeQuery
    auth:
      type: delegated
    config:
      workspaceId: 11111111-1111-1111-1111-111111111111
      itemId: 22222222-2222-2222-2222-222222222222
```

**Note:** `key_value_replace` rewrites `rayfin.yml` as YAML, so key order and formatting may change; the configuration is unchanged. Values inside `frontend/static-app.zip` and `functions/functions-app.zip` cannot be parameterized; see [App Backend](../reference/item_types.md#app-backend) for how frontends connect to the target backend.
