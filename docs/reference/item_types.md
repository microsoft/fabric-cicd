# Item Types

## Activator

- **Parameterization:**
    - The `find_replace` section in the `parameter.yml` file is not applied.
- **Initial deployment** may not reflect streaming data immediately.
- **Reflex** is the item name in source control. Source control may not support all activators/reflexes, as not all sources are compatible.

## Apache Airflow Job

- **Parameterization:**
    - The referenced items in DAG files will always point to the original item unless parameterized in the `find_replace` section of the `parameter.yml` file.
- **Connections** are not source controlled and must be created manually.
- See known CI/CD limitations [here](https://learn.microsoft.com/en-us/fabric/data-factory/cicd-apache-airflow-jobs#known-limitations).

## API for GraphQL

- **Parameterization:**
    - The source will always point to the source in the original workspace unless parameterized in the `find_replace` section of the `parameter.yml` file.
    - It is recommended to use the supported variables in `find_replace` for dynamic replacement of the source workspace and item IDs.
    - If you are using a connection and expect it to change between different environments, then it needs to be parameterized in the `parameter.yml` file.
- When using the **Saved Credential** method to connect to data sources, developers must have access to the Saved Credential information in order to successfully deploy GraphQL item.
- Changes made to the original API query are not source controlled. You will need to manually update the query in the GraphQL item's query editor within the target workspace.
- Only user authentication is currently supported for GraphQL items that source data from the SQL Analytics Endpoint.

## App Backend

- **Parameterization:**
    - Connectors in `rayfin.yml` will always point to their original source items, even within the same workspace, unless parameterized in the `parameter.yml` file. For more guidance, see [Parameterization -> App Backends](../how_to/parameterization.md#app-backends).
    - Parameterization is not applied inside the frontend and functions ZIP bundles.
- **Deployment:**
    - The full app definition is deployed: runtime configuration, data API schema, connector configuration, storage rules, and the frontend and function bundles.
    - Fabric regenerates the frontend runtime configuration (`rayfin.config.json`) for the target App Backend. Frontends that load it at startup (for example with `resolveRayfinConfig` from `@microsoft/rayfin-client`) connect to the target backend. Frontends with the backend URL and publishable key compiled in keep calling the source App Backend, and sign-in typically fails in the target; rebuild them to load the runtime configuration.
    - Database rows, uploaded storage objects, app users, and secret values are not source controlled and are not deployed. Secret names are deployed; set their values in each target environment after the initial deployment and whenever new secrets are added. Functions that read secrets fail until their values are set.
    - Deployment applies database schema changes from `data/dab-config.json` to the target app. Removing or changing entities or fields can be destructive.
    - Connectors using `application` authentication access their source as the app owner. When a service principal creates the App Backend, grant that identity access to the connected source items.
    - Provisioning a new App Backend can take several minutes. If deployment exceeds the default API timeout, increase it with the `FABRIC_CICD_RETRY_API_MAX_DURATION_SECONDS` environment variable.
- **Child items:** An App Backend automatically creates and manages child items in its workspace folder, such as a SQL Database and SQL analytics endpoint for its data service and User Data Functions for its functions and connectors. These items are not source controlled and are deployed with the App Backend. If `UserDataFunction` or `SQLDatabase` items are in scope for unpublish, exclude these child items with `item_name_exclude_regex` (or `unpublish.exclude_regex` in config-based deployment); otherwise they are treated as orphaned items and deleted.
- **Unpublish** is disabled by default, enable with feature flag `enable_appbackend_unpublish`. Deleting an App Backend also deletes its child items, database, users, storage objects, and secret values.
- App Backend (Fabric apps) is currently in preview. See [Configure Git integration for your Fabric app](https://learn.microsoft.com/en-us/fabric/apps/source-control).

## Copy Job

- **Parameterization:**
    - Connections will always point to the original data source unless parameterized in the `find_replace` section of the `parameter.yml` file.
- **Initial deployment** requires manual configuration of the connection after deployment.

## Cosmos DB Database

- **Parameterization:**
    - The `find_replace` section in the `parameter.yml` file is not applied.
- **Initial deployment** creates the item definition without the data loaded; data must be added afterward.
- **Unpublish** is disabled by default, enable with feature flag `enable_cosmosdbdatabase_unpublish`.

## Dataflow

- **Parameterization:**
    - Source/destination items (e.g., Dataflow, Lakehouse, Warehouse) will always reference the original item unless parameterized in the `find_replace` section of the `parameter.yml` file.
    - The recommended approach for re-pointing source/destination items that exist in the _same_ workspace as the Dataflow is to use **`replace_value` variables** in the `find_replace` parameter along with a `find_value` regex (literal string works too). For more guidance, see [Parameterization -> Dataflows](../how_to/parameterization.md#dataflows).
    - **Important** for Dataflows that reference another Dataflow in the _same_ workspace, ONLY parameterize the referenced **dataflowId** in the `mashup.pq` file (workspaceId re-pointing is handled automatically in this approach) using the following `replace_value`: `$items.Dataflow.<The Source Dataflow Name>.id`. This ensures proper dependency resolution and ordered publishing.
- **Initial deployment** will require a manual publish and refresh of the dataflow. After re-pointing dataflows during deployment, temporary errors may appear but should resolve after refreshing and allowing time for processing (especially when a dataflow sources from another dataflow in the target workspace).
- `fabric ci-cd` automatically manages ordered deployment of dataflows that source from other dataflows in the same workspace.
- **Connections** are not source controlled and require manual creation.
- If you use connections that differ between environments, parameterize them in the `parameter.yml` file.

## Data Agent

- **Parameterization:**
    - Data source items (e.g., Lakehouse, Warehouse, Semantic Model) will always reference the original item unless parameterized in the `find_replace` section of the `parameter.yml` file.

## Data Build Tool Job

- **Parameterization:**
    - Connection and profile references will always point to the original values unless parameterized in the `find_replace` section of the `parameter.yml` file.
- **Initial deployment:**
    - Validate connection/profile settings in the target workspace, especially when promoting between test and prod workspaces.

## Data Pipeline

- **Parameterization:**
    - Activities connected to items that exist in a different workspace will always point to the original item unless parameterized in the `find_replace` section of the `parameter.yml` file.
    - Activities connected to items within the same workspace are automatically re-pointed to the new item in the target workspace. **Note: Activities referencing items that don't use _logical ID_ and _default workspace ID_ require parameterization.**
- **Connections** are not source controlled and must be created manually.
- If you are using connections and expect them to change between different environments, then those need to be parameterized in the `parameter.yml` file.
- The **executing identity** of the deployment must have access to the connections, or the deployment will fail.

## Deployment Plan

- **Parameterization:**
    - The `find_replace` section in the `parameter.yml` file is not applied.
- **Note:** Standard publishing may leave Deployment Plan references unresolved, displaying "Removed from workspace" warnings even when the referenced items exist in the target workspace. Reassign the references manually in the Fabric UI, or use bulk publishing to resolve them automatically.
- **Execution:**
    - A [deployment plan](https://learn.microsoft.com/en-us/fabric/cicd/deployment-plan/deployment-plan-overview) controls deployment order and runs the intermediate actions defined in the plan.
    - Publishing a plan does **not** automatically execute it. Select **one** plan to run by specifying its exact display name in [`publish.deployment_plan`](../how_to/config_deployment.md#publish-settings) or the `deployment_plan` argument to [`publish_all_items()`](code_reference.md#fabric_cicd.publish_all_items).
    - Execution requires **bulk publish mode and a single publish batch**. The selected plan must exist in the repository and must either be included in the publish batch or already exist in the target workspace.
    - See [Deployment Plan Option](../how_to/optional_feature.md#deployment-plan-option) for setup details and limitations.

## Environment

- **Parameterization:**
    - Environments attached to custom spark pools attach to the default starter pool unless parameterized in the `spark_pools` section of the `parameter.yml` file.
    - The `find_replace` section in the `parameter.yml` file is not applied to Environments.
- **Resources** are not source controlled and will not be deployed.
- Environments with libraries will have **high initial publish times** (sometimes 20+ minutes).

## Eventhouse

- **Parameterization:**
    - The `find_replace` section in the `parameter.yml` file is not applied.
- The `exclude_path` variable is required when deploying an **Eventhouse** that is attached to a **KQL Database** (common scenario).
- There may be significant _differences_ in the streaming data between the source eventhouse and the deployed eventhouse.
- **Unpublish** is disabled by default, enable with feature flag `enable_eventhouse_unpublish`.

## Eventstream

- **Parameterization:**
    - Destinations connected to items that exist in a different workspace will always point to the original item unless parameterized in the `find_replace` section of the `parameter.yml` file.
    - Destinations connected to items within the same workspace are re-pointed to the new item in the target workspace.
- **Initial deployment** requires waiting for the table to populate in the destination lakehouse if a lakehouse destination is present in the eventstream.
- **Source Pause and Resume:** Enable the [`enable_eventstream_source_pause`](../how_to/optional_feature.md#feature-flags) feature flag when deploying Eventstreams that contain private endpoint sources.
    - **Publishing mode:** Supported for **standard publishing only.** Disable `enable_bulk_publish` when deploying selected Eventstreams with this flag enabled. Incompatible bulk deployments fail before publishing.
    - **Pausing:** Before updating the definition of each selected, existing Eventstream, the feature attempts to pause _all running sources_, not just private endpoint sources. Sources already paused or stopped before deployment are left unchanged.
    - **Resuming:** After the update definition, the feature attempts to resume sources whose pause was attempted. Sources removed by a successful update are skipped.
    - **Recovery:** If pausing or publishing fails, fabric-cicd still tries to resume the sources it attempted to pause. If you see a recovery warning, check the affected sources in Fabric and resume them manually if needed.
    - **Exclusions:** Excluded Eventstreams are not queried, paused, or resumed. New Eventstreams skip source management.
    - **Source compatibility:** Not all source types support pause and resume. This feature attempts to pause every running source, so unsupported sources can cause deployment failures. Before enabling the flag, check the [Fabric pause/resume support table](https://learn.microsoft.com/en-us/fabric/real-time-intelligence/event-streams/pause-resume-data-streams).

## Graph Model

- **Parameterization:**
    - The data source (e.g., Lakehouse) will always point to the original item unless parameterized in the `find_replace` section of the `parameter.yml` file.
    - It is recommended to use the supported variables in `find_replace` for dynamic replacement of the source workspace and item IDs.
- **Initial deployment** requires the target Lakehouse to contain the schema and Delta tables expected by the Graph Model. Creating an empty Lakehouse alongside the Graph Model is not sufficient, even if the Lakehouse item is created successfully. Populate the Lakehouse before deploying the dependent Graph Model. After deployment, open the new Graph Model once in the Fabric portal to initialize its loading infrastructure, then save it and wait for ingestion to complete before querying. See [Manage and refresh graph data](https://learn.microsoft.com/en-us/fabric/graph/manage-data#save-your-graph-model).
- **Unpublish** is disabled by default. Enable it with the `enable_graphmodel_unpublish` feature flag. Use cautiously: in-scope Graph Models missing from the repository, including automatically created child items, will be deleted.

## Graph Query Set

- **Parameterization:**
    - Graph Query Sets will always point to the original Graph Model unless the item and workspace IDs in the model reference are parameterized in the `find_replace` section of the `parameter.yml` file, even when both items are in the same workspace. See the [Graph Query Set parameterization example](../how_to/parameterization.md#graph-query-sets).
- **Initial deployment** may leave query nodes missing from the Graph Query Set editor. To help avoid this, load the referenced Graph Model data before deploying the Graph Query Set. If nodes are missing after deployment, load the model data and manually re-add the nodes in the editor before running the query.

## KQL Database

- **Parameterization:**
    - The `find_replace` section in the `parameter.yml` file is not applied.
- In Fabric, a KQL database is not a standalone item. However, during deployment, it is treated as such. Its source control files are located within a `.children` folder under the directory of the attached eventhouse.
- Data in KQL database tables is not source controlled and may not consistently appear in the database UI after deployment. Some tables may be empty post-deployment.

## KQL Queryset

- **Parameterization:**
    - KQL querysets attached to KQL databases always point to the original KQL database unless parameterized in the `find_replace` section of the `parameter.yml` file.
- The **cluster/query URI** of the KQL database must be present in the KQL queryset JSON for rebinding. If the KQL queryset is attached to a KQL database within the same workspace, the cluster URI value is empty and needs to be re-added. `fabric ci-cd` handles this automatically.
- KQL querysets can still exist after the KQL database source has been deleted. However, errors will reflect in the KQL queryset.

## Lakehouse

- **Parameterization:**
    - Applied to definition files before deployment when definition publishing is enabled. Not applied during shell-only publishing.
- **Publishing behavior:**
    - **Standard publishing:** Creates the Lakehouse without deploying its definition (shell-only) by default. If `lakehouse.metadata.json` contains `defaultSchema`, the Lakehouse is created with schema support enabled.
    - **Optional definition publishing:** Enable `enable_lakehouse_definition_publish` to deploy Lakehouse metadata and Application Lifecycle Management (ALM) settings, including data access roles when enabled. See the [Lakehouse definition documentation](https://learn.microsoft.com/en-us/rest/api/fabric/articles/item-management/definitions/lakehouse-definition).
    - **Bulk publishing:** Always deploys the repository definition, whether or not `enable_lakehouse_definition_publish` is enabled. If bulk publishing falls back to standard publishing, this flag determines whether the definition is deployed.
    - **Limitations:** Definition publishing does not deploy table definitions or stored data.
    - **Data access roles:** `data-access-roles.json` is only applied when `DataAccessRoles` is `Enabled` in `alm.settings.json` (disabled by default). Roles can be added, modified, and removed. `microsoftEntraMembers` are unsupported by the Lakehouse definition API and ignored.
    - **Shortcut publishing:** Handled separately from Lakehouse publishing and disabled by default. Enable it with the `enable_shortcut_publish` feature flag.
- **Unpublish** is disabled by default, enable with feature flag `enable_lakehouse_unpublish`.

## Map

- **Parameterization:**
    - Referenced items (e.g., Lakehouse, KQL Database, Ontology) that exist in a different workspace will always point to the original item unless parameterized in the `find_replace` section of the `parameter.yml` file.
    - Referenced items within the same workspace are automatically re-pointed to the new item in the target workspace.

## Mirrored Azure Databricks Catalog

- **Parameterization:**
    - Connection IDs, catalog name, and mirroring settings can be parameterized when they differ between environments. See the [Mirrored Azure Databricks Catalog example](../how_to/parameterization.md#mirrored-azure-databricks-catalog).
- **Connections** are not source controlled. Create the Databricks connection before deployment. If the catalog definition references an ADLS Gen2 storage connection, create that connection too. The deploying identity needs access to all referenced connections.

## Mirrored Database

- **Parameterization:**
    - Connections will always point to the original source database unless parameterized in the `find_replace` section of the `parameter.yml` file.
- **Initial deployment** for Azure SQL Database or Azure SQL Managed Instance requires manual granting of System Assigned Managed Identity (SAMI) Read and Write permission to the mirrored database for replication to be successful after deployment. ref -> ([Prerequisites](https://learn.microsoft.com/en-us/fabric/database/mirrored-database/mirrored-database-rest-api#create-mirrored-database))
- **Unpublish** - a warning is shown for any default Semantic Models created by the Mirror Database. This is a current limitation of the Fabric API and can be ignored.

## ML Experiment

- **Parameterization:**
    - The `find_replace` section in the `parameter.yml` file is not applied.
- **Only the ML Shell is created.** The create API does not support the creation an machine learning experiment with definition.

## Mounted Data Factory

- **Parameterization:**
    - The `find_replace` section in the `parameter.yml` file is not applied.
- Deploys a **mounted** Azure Data Factory to a Fabric Workspace.
- Before deployment, ensure the Azure Data Factory resource exists with proper permissions.

## Notebook

- **Parameterization:**
    - Notebooks attached to lakehouses always point to the original lakehouse unless parameterized in the `find_replace` section of the `parameter.yml` file.
- **Resources** are not source controlled and will not be deployed.
- **Note:** Both `.py` and `.ipynb` formats are supported. Git-integrated Notebooks only support `.py`, while Notebooks exported via the Get Item Definition API support both formats.

## Ontology

- **Parameterization:**
    - Referenced items that exist in a different workspace will always point to the original item unless parameterized in the `find_replace` section of the `parameter.yml` file.
    - Referenced items within the same workspace are automatically re-pointed to the new item in the target workspace.

## Org App

- **Parameterization:**
    - Embedded items within the same workspace are automatically re-pointed to the new item in the target workspace.
- **Capacity:** Org Apps can be deployed to [Power BI Pro workspaces without assigned capacity](https://learn.microsoft.com/en-us/power-bi/explore-reports/org-app-items#workspace-type-set-to-pro-fabric-trial-or-capacity). All item types in `item_type_in_scope` must support deployment without capacity; including a capacity-dependent type such as `Notebook` still requires assigned capacity and will fail deployment.
- Include `OrgAppAudience` in `item_type_in_scope` to deploy the app's audiences.
- **Permissions:** When deploying Org Apps or Org App Audiences with a service principal, grant it the **Member or Admin** role on the workspace containing the reports and on any separate workspace containing their underlying semantic models. Contributor is insufficient, even with item-level Reshare permissions, because deployment needs to list permissions on included content. Insufficient permissions can cause `UpdateDependencyFailure`, with the affected report or semantic-model names listed in the error.

## Org App Audience

- **Parameterization:**
    - The parent Org App reference (`parentAppId`) and referenced content items are automatically re-pointed to the deployed items in the target workspace.
- In Fabric, an Org App Audience is not a standalone item. However, during deployment, it is treated as such. Its source control files are located within a `.children` folder under the directory of the parent Org App.
- **Capacity:** Like their parent Org App, audiences can be deployed to Power BI Pro workspaces without assigned capacity.

## Paginated Report

- **Parameterization:**
    - Data sources connected to items outside of the same workspace will always point to the original item unless parameterized in the `find_replace` section of the `parameter.yml` file. For more guidance, see [Parameterization -> Paginated Reports](../how_to/parameterization.md#paginated-reports).
- **Connections** are not source controlled and must be configured manually after initial deployment.

## Real-Time Dashboard

- **Parameterization:**
    - Real-Time Dashboard attached to KQL databases always point to the original KQL database unless parameterized in the `find_replace` section of the `parameter.yml` file.
- The **cluster/query URI** of the KQL database(s) used in the dashboard must be present in the Real-Time Dashboard JSON for rebinding. If the Real-Time Dashboard is attached to a KQL database within the same workspace, the cluster URI value is empty and needs to be re-added. `fabric ci-cd` handles this automatically.
- If the KQL database is not in the repository, the data source name in the dashboard must match the KQL database name in the target workspace.

## Report

- **Parameterization:**
    - Reports connected to Semantic Models outside of the same workspace always point to the original Semantic Model unless parameterized in the `parameter.yml` file.
    - Reports with `byPath` references to Semantic Models within the same workspace are automatically re-pointed to the new item in the target workspace.
    - For a `byPath` reference whose Semantic Model is deployed to a different workspace, use a `find_replace` rule to map the model's `.platform` `config.logicalId` to a cross-workspace dynamic item reference (for example, `$workspace.Data.$items.SemanticModel.Sales Model.$id`). See [Reports Parameterization Example](../how_to/parameterization.md#reports).
    - Reports with `byConnection` references to Semantic Models within or outside of the same workspace can be parameterized using `find_replace` or `key_value_replace` parameters to update workspace IDs, semantic model names, and semantic model IDs in the connection string. See [Reports Parameterization Example](../how_to/parameterization.md#reports).

## Semantic Model

- **Parameterization:**
    - Semantic Models connected to sources outside of the same workspace always point to the original item unless parameterized in the `find_replace` section of the `parameter.yml` file.
    - Semantic Models connected to sources within the same workspace may or may not be re-pointed; it is best to test this before taking a dependency. Use the `find_replace` section of the `parameter.yml` file as needed.
- **Automatic Connection Binding:**
    - Use the `semantic_model_binding` parameter in `parameter.yml` to automatically bind Semantic Model connections after deployment, removing the need for manual connection configuration on initial deployment.
    - **Note:** Only a single connection binding per Semantic Model is currently supported. If your Semantic Model uses multiple connections, additional connections must be configured manually after deployment.
    - See [Parameterization -> semantic_model_binding](../how_to/parameterization.md#semantic_model_binding) for configuration details.
- **Initial deployment** requires manual configuration of the connection after deployment **unless** `semantic_model_binding` is configured in the `parameter.yml` file.

## Spark Job Definition

- **Parameterization:**
    - Spark Job Definitions attached to lakehouses always point to the original lakehouse unless parameterized in the `find_replace` section of the `parameter.yml` file.
    - When connected to an Environment within the same workspace, the deployed Spark Job Definition will be re-pointed to the new Environment in the target workspace.
- **File Types Supported:** The v2 API which is used only supports Spark Job Definitions with file formats of `.py` or `.scala`. The `.jar` file format isn't supported.

## SQL Database

- **Parameterization:**
    - The `find_replace` section in the `parameter.yml` file is applied only when publishing the full SQL project definition.
- **Deployment:**
    - **Publishing:** Deploys item metadata only (shell-only) by default. Enable `enable_sqldatabase_definition_publish` to deploy the schema, shared queries, and pre/post-deployment scripts from a Git-exported **SQL project**. If no `.sqlproj` file is present, publishing falls back to shell-only with a warning. Stored data is not copied.
    - **Bulk publishing:** Requires `enable_sqldatabase_definition_publish` and a `.sqlproj` file for each selected SQL Database. If the flag is disabled or any selected SQL Database lacks a `.sqlproj` file, deployment falls back to standard publishing. SQL Databases with the flag disabled or no `.sqlproj` file are published as shell-only.
- **Unpublish** is disabled by default, enable with feature flag `enable_sqldatabase_unpublish`.

## User Data Function

- **Parameterization:**
    - Connection references and libraries in the `definitions.json` file will always point to the original items unless parameterized in the `find_replace` section of the `parameter.yml` file.
    - **Important:** When parameterizing connections or libraries that reference items in different workspaces, use the appropriate `replace_value` variables with workspace and item IDs.
- **Deployment**:
    - Includes all connections and libraries specified in the source workspace.
    - **Important:** Due to the nature of UserDataFunctions they could take up to a few minutes to publish.
- **Metadata and configuration** are automatically managed through the `functions.json` file in the resources folder.

## Variable Library

- **Parameterization:**
    - The active value set of the variable library is defined by the `environment` field passed into the `FabricWorkspace` object. If no `environment` is specified, the active Value Set will not be changed.
    - When executing a deployment plan, an explicit `ActiveValueSetName` selection in the plan takes precedence over `environment` and cannot be overridden during deployment. To use a different value set, edit the deployment plan.
- **Changing Value Sets:**
    - Variable Libraries do not support programmatically changing the name of value set which is active
    - After the initial deployment, if an active set is renamed, or removed, the deployment will fail
    - Manual intervention will be required to make the necessary changes in the Fabric UI and then restart the deployment

## Warehouse

- **Parameterization:**
    - The `find_replace` section in the `parameter.yml` file is not applied.
- **Deployment:**
    - **Publishing:** Shell-only publishing deploys metadata only and is the default. Enable `enable_warehouse_definition_publish` to deploy the schema, shared queries, and any pre/post-deployment scripts from Git-exported **SQL projects**. Warehouses with a non-null **creation payload** or no `.sqlproj` file remain shell-only.
    - **Collation:** New Warehouses use the target workspace's default collation unless overridden by `metadata.creationPayload.defaultCollation` in `.platform`. Collation cannot be changed after creation. See [Data Warehouse collation](https://learn.microsoft.com/en-us/fabric/data-warehouse/collation).
- **Unpublish** is disabled by default, enable with feature flag `enable_warehouse_unpublish`.
