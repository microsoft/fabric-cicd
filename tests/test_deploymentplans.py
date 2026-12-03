# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Tests for bulk deployment plan options."""

from unittest.mock import MagicMock

import pytest

from fabric_cicd import FabricWorkspace, ItemType
from fabric_cicd._common._exceptions import InputError
from fabric_cicd._common._item import Item
from fabric_cicd._common._validate_input import validate_deployment_plan
from fabric_cicd._items._base_publisher import ItemPublisher
from fabric_cicd._items._deploymentplans import (
    DeploymentPlanPublisher,
    _get_plan_variable_libraries,
    set_deployment_plan,
)
from fabric_cicd._items._variablelibrary import VariableLibraryPublisher


@pytest.mark.parametrize("name", ["Plan", " Plan "])
def test_validate_deployment_plan_returns_valid_name(name):
    """Accept nonblank plan names without changing whitespace."""
    assert validate_deployment_plan(name) == name


@pytest.mark.parametrize("name", ["", " ", "\t\n"])
def test_validate_deployment_plan_rejects_blank_name(name):
    """Reject empty and whitespace-only plan names."""
    with pytest.raises(InputError, match="'deployment_plan' must be a non-empty string"):
        validate_deployment_plan(name)


@pytest.mark.parametrize("name", [None, 123, False, [], {}])
def test_validate_deployment_plan_rejects_non_string_name(name):
    """Reject plan names that are not strings."""
    with pytest.raises(InputError, match="The provided deployment_plan is not of type string"):
        validate_deployment_plan(name)


def make_workspace(deployment_plan=None, repository_items=None, deployed_items=None):
    workspace = MagicMock(spec=FabricWorkspace)
    workspace._prepare_bulk_item_parts.return_value = []
    workspace.endpoint = MagicMock()
    workspace.endpoint.invoke.return_value = {"body": {}}
    workspace.base_api_url = "https://example.test/workspaces/workspace"
    workspace.deployment_plan = deployment_plan
    workspace.repository_items = repository_items if repository_items is not None else {}
    workspace.deployed_items = deployed_items if deployed_items is not None else {}
    return workspace


def make_plan(name="Plan", logical_id="00000000-0000-0000-0000-000000000000"):
    plan = Item(ItemType.DEPLOYMENT_PLAN.value, name, "", "", logical_id=logical_id)
    plan_file = MagicMock()
    plan_file.name = "plan.yml"
    plan_file.contents = "groups: []"
    plan.item_files = [plan_file]
    return plan


@pytest.mark.parametrize("has_plan_references", [True, False])
@pytest.mark.parametrize("has_publishable_libraries", [True, False])
@pytest.mark.parametrize("has_deployment_plan", [True, False])
def test_bulk_plan_reimports_variable_libraries_after_activation(
    mocker, has_plan_references, has_publishable_libraries, has_deployment_plan
):
    """Verify library activation order, filtering, and cache invalidation with and without a plan."""
    library = Item(ItemType.VARIABLE_LIBRARY.value, "Vars", "", "library-id")
    unreferenced_library = Item(ItemType.VARIABLE_LIBRARY.value, "OtherVars", "", "other-library-id")
    excluded_library = Item(ItemType.VARIABLE_LIBRARY.value, "ExcludedVars", "", "excluded-library-id")
    libraries = {item.name: item for item in (library, unreferenced_library, excluded_library)}
    notebook = Item(ItemType.NOTEBOOK.value, "Notebook", "", "notebook-id")
    plan = make_plan()
    workspace = make_workspace(
        "Plan" if has_deployment_plan else None,
        {
            ItemType.DEPLOYMENT_PLAN.value: {plan.name: plan},
            ItemType.VARIABLE_LIBRARY.value: libraries,
        },
    )
    workspace._apply_publish_filters.side_effect = lambda item, _name, item_type: (
        item_type == ItemType.VARIABLE_LIBRARY.value and (not has_publishable_libraries or item is excluded_library)
    )
    workspace.items_to_include = None
    workspace.contains_param_item_vars = False
    workspace._dynamic_var_cache = {"$workspace.id": "workspace-id", "$items.VariableLibrary.Vars.id": "stale-id"}
    library_publisher = VariableLibraryPublisher(workspace)
    mocker.patch.object(library_publisher, "get_items_to_publish", return_value=libraries)
    activation = mocker.patch.object(library_publisher, "post_publish_all")
    notebook_publisher = MagicMock()
    notebook_publisher.item_type = ItemType.NOTEBOOK.value
    notebook_publisher.get_items_to_publish.return_value = {notebook.name: notebook}
    notebook_publisher.has_async_publish_check = False
    mocker.patch.object(
        ItemPublisher,
        "get_item_types_to_publish",
        return_value=[(1, ItemType.VARIABLE_LIBRARY), (2, ItemType.NOTEBOOK)],
    )
    mocker.patch.object(ItemPublisher, "create", side_effect=[library_publisher, notebook_publisher])
    plan_options = (
        {"deploymentPlan": {"logicalId": plan.logical_id, "referenceType": "ByLogicalId"}}
        if has_deployment_plan
        else {}
    )
    selections = {library.name: "PROD"} if has_deployment_plan and has_plan_references else {}
    mocker.patch("fabric_cicd._items._deploymentplans.set_deployment_plan", return_value=(plan_options, selections))
    events = MagicMock()
    events.attach_mock(workspace._publish_items, "publish")
    events.attach_mock(activation, "activate")
    events.attach_mock(workspace._refresh_deployed_items, "refresh")

    ItemPublisher.publish_all_bulk(workspace)

    library_contexts = (
        [(item.name, item, library_publisher) for item in (library, unreferenced_library)]
        if has_publishable_libraries
        else []
    )
    preliminary_publish = has_deployment_plan and has_publishable_libraries
    assert workspace._publish_items.call_count == (2 if preliminary_publish else 1)
    if preliminary_publish:
        assert workspace._publish_items.call_args_list[0].args[0] == library_contexts
        assert "deployment_plan_options" not in workspace._publish_items.call_args_list[0].kwargs
        activation.assert_called_once_with(selections)
        assert [event[0] for event in events.mock_calls] == ["publish", "activate", "publish"]
        assert workspace._dynamic_var_cache == {"$workspace.id": "workspace-id"}
    else:
        if has_publishable_libraries:
            activation.assert_called_once_with()
            assert [event[0] for event in events.mock_calls] == ["publish", "activate"]
        else:
            activation.assert_not_called()
            assert [event[0] for event in events.mock_calls] == ["publish"]
        assert workspace._dynamic_var_cache == {
            "$workspace.id": "workspace-id",
            "$items.VariableLibrary.Vars.id": "stale-id",
        }
    final_publish = workspace._publish_items.call_args_list[-1]
    assert final_publish.args[0] == [*library_contexts, (notebook.name, notebook, notebook_publisher)]
    assert final_publish.kwargs["deployment_plan_options"] == plan_options
    notebook_publisher.post_publish_all.assert_called_once_with()


def test_get_plan_variable_libraries_matches_group_ids_and_preserves_selections():
    """Match libraries by group logical ID and preserve explicit or unspecified value-set selections."""
    plan = make_plan()
    plan_file = MagicMock()
    plan_file.name = "plan.yml"
    plan_file.contents = """
groups:
  - name: NotTheLibraryName
    logicalId: explicit-id
    options:
      - OtherOption: true
      - ActiveValueSetName: PROD
  - name: Fallback
    logicalId: fallback-id
  - name: Notebook
    logicalId: notebook-id
    postActions:
      - job:
          logicalId: unreferenced-id
"""
    plan.item_files = [plan_file]
    libraries = {
        name: Item(ItemType.VARIABLE_LIBRARY.value, name, "", "", logical_id=logical_id)
        for name, logical_id in (
            ("Explicit", "explicit-id"),
            ("Fallback", "fallback-id"),
            ("Unreferenced", "unreferenced-id"),
        )
    }
    workspace = make_workspace(
        "Plan",
        {
            ItemType.DEPLOYMENT_PLAN.value: {"Plan": plan, "Other": make_plan("Other")},
            ItemType.VARIABLE_LIBRARY.value: libraries,
            ItemType.NOTEBOOK.value: {
                "Notebook": Item(ItemType.NOTEBOOK.value, "Notebook", "", "", logical_id="notebook-id")
            },
        },
    )

    workspace.deployment_plan = "Other"
    assert _get_plan_variable_libraries(workspace, plan) == {"Explicit": "PROD", "Fallback": None}
    workspace.deployment_plan = plan.name
    options, selections = set_deployment_plan(workspace)
    assert options == {"deploymentPlan": {"logicalId": plan.logical_id, "referenceType": "ByLogicalId"}}
    assert selections == {"Explicit": "PROD", "Fallback": None}
    workspace.endpoint.invoke.assert_not_called()


@pytest.mark.parametrize("contents", ["groups: []", "groups: null", "version: 1.0.0"])
def test_get_plan_variable_libraries_without_references(contents):
    """Return no library selections for empty, null, or missing plan groups."""
    plan = make_plan()
    plan_file = MagicMock()
    plan_file.name = "plan.yml"
    plan_file.contents = contents
    plan.item_files = [plan_file]
    workspace = make_workspace("Plan", {ItemType.DEPLOYMENT_PLAN.value: {"Plan": plan}})

    assert _get_plan_variable_libraries(workspace, plan) == {}


def test_get_plan_variable_libraries_with_null_options():
    """Treat null library options as an unspecified value-set selection."""
    plan = make_plan()
    plan.item_files[0].contents = """
groups:
  - name: Vars
    logicalId: library-id
    options: null
"""
    library = Item(ItemType.VARIABLE_LIBRARY.value, "Vars", "", "", logical_id="library-id")
    workspace = make_workspace(
        plan.name,
        {
            ItemType.DEPLOYMENT_PLAN.value: {plan.name: plan},
            ItemType.VARIABLE_LIBRARY.value: {library.name: library},
        },
    )

    assert _get_plan_variable_libraries(workspace, plan) == {library.name: None}


@pytest.mark.parametrize(
    "contents",
    ["groups: false", "groups:\n  - logicalId: library-id\n    options: false"],
)
def test_get_plan_variable_libraries_does_not_normalize_non_nullable_invalid_collections(contents):
    """Keep rejecting invalid collection values other than null."""
    plan = make_plan()
    plan.item_files[0].contents = contents
    library = Item(ItemType.VARIABLE_LIBRARY.value, "Vars", "", "", logical_id="library-id")
    workspace = make_workspace(
        plan.name,
        {
            ItemType.DEPLOYMENT_PLAN.value: {plan.name: plan},
            ItemType.VARIABLE_LIBRARY.value: {library.name: library},
        },
    )

    with pytest.raises(TypeError):
        _get_plan_variable_libraries(workspace, plan)


def test_get_plan_variable_libraries_requires_plan_file():
    """Report a missing plan definition file."""
    plan = make_plan()
    plan.item_files = []
    workspace = make_workspace()

    with pytest.raises(InputError, match=r"missing plan\.yml"):
        _get_plan_variable_libraries(workspace, plan)


def test_get_plan_variable_libraries_rejects_invalid_yaml():
    """Report malformed YAML in the plan definition."""
    plan = make_plan()
    plan_file = MagicMock()
    plan_file.name = "plan.yml"
    plan_file.contents = "groups: ["
    plan.item_files = [plan_file]
    workspace = make_workspace("Plan", {ItemType.DEPLOYMENT_PLAN.value: {"Plan": plan}})

    with pytest.raises(InputError, match="invalid YAML"):
        _get_plan_variable_libraries(workspace, plan)


def test_set_deployment_plan_returns_no_options_without_selection():
    """Return empty options and selections when no plan is selected."""
    assert set_deployment_plan(make_workspace()) == ({}, {})


def test_set_deployment_plan_rejects_same_name_of_another_type():
    """Reject a selected name that belongs only to a non-plan item."""
    notebook = Item(ItemType.NOTEBOOK.value, "Plan", "", "", logical_id="notebook-id")
    workspace = make_workspace("Plan", {ItemType.NOTEBOOK.value: {"Plan": notebook}})

    with pytest.raises(InputError, match="must exist in the repository"):
        set_deployment_plan(workspace)


def test_set_deployment_plan_uses_repository_id_without_target_lookup():
    """Resolve the plan's logical ID from the repository without querying the target."""
    repository_items = {ItemType.DEPLOYMENT_PLAN.value: {"Plan": make_plan(logical_id="repository-id")}}
    deployed_items = MagicMock()
    workspace = make_workspace("Plan", repository_items, deployed_items)

    assert set_deployment_plan(workspace) == (
        {
            "deploymentPlan": {"logicalId": "repository-id", "referenceType": "ByLogicalId"},
        },
        {},
    )
    deployed_items.get.assert_not_called()
    workspace.endpoint.invoke.assert_not_called()


def test_set_deployment_plan_requires_repository_plan_before_other_lookups():
    """Reject a missing repository plan before accessing target items or APIs."""
    deployed_items = MagicMock()
    workspace = make_workspace("Plan", deployed_items=deployed_items)

    with pytest.raises(InputError, match="must exist in the repository"):
        set_deployment_plan(workspace)

    deployed_items.get.assert_not_called()
    workspace.endpoint.invoke.assert_not_called()


@pytest.mark.parametrize(
    ("include_plan", "select_plan", "item_options"),
    [
        (False, False, {}),
        (True, False, {}),
        (True, True, {}),
        (True, True, {"allowPurgeData": True}),
    ],
    ids=["no-plan", "unselected-plan", "selected-plan", "plan-with-item-options"],
)
def test_bulk_publish_combines_plan_and_item_options(include_plan, select_plan, item_options):
    """Merge selected-plan and per-item options without mutating the supplied plan options."""
    plan = make_plan()
    workspace = make_workspace(
        plan.name if select_plan else None,
        {ItemType.DEPLOYMENT_PLAN.value: {plan.name: plan}} if include_plan else {},
    )
    batch = [(plan.name, plan, DeploymentPlanPublisher(workspace))] if include_plan else []
    expected_options = {"allowPairingByName": True}
    expected_plan_options = (
        {"deploymentPlan": {"logicalId": plan.logical_id, "referenceType": "ByLogicalId"}} if select_plan else {}
    )
    expected_options.update(expected_plan_options)
    if item_options:
        model = Item(ItemType.SEMANTIC_MODEL.value, "Model", "", "", logical_id="model-id")
        model_publisher = MagicMock()
        model_publisher.get_definition_options.return_value = item_options
        batch.append((model.name, model, model_publisher))
        expected_options["itemOptionsByLogicalId"] = [{"logicalId": model.logical_id, "options": item_options}]

    plan_options, _selections = set_deployment_plan(workspace)
    FabricWorkspace._publish_items(workspace, batch, deployment_plan_options=plan_options)

    assert workspace.endpoint.invoke.call_args.kwargs["body"]["options"] == expected_options
    assert plan_options == expected_plan_options


def test_bulk_publish_propagates_api_error_for_repository_only_plan():
    """Propagate the API error when the target cannot resolve the repository plan."""
    plan = make_plan()
    workspace = make_workspace("Plan", {ItemType.DEPLOYMENT_PLAN.value: {"Plan": plan}})
    api_error = RuntimeError(f"Deployment plan artifact with LogicalId {plan.logical_id} was not found in Git")
    workspace.endpoint.invoke.side_effect = api_error
    notebook = Item(ItemType.NOTEBOOK.value, "Notebook", "", "", logical_id="notebook-id")
    publisher = MagicMock()
    publisher.get_definition_options.return_value = {}

    with pytest.raises(RuntimeError, match="was not found in Git") as exc:
        FabricWorkspace._publish_items(
            workspace,
            [(notebook.name, notebook, publisher)],
            deployment_plan_options=set_deployment_plan(workspace)[0],
        )

    assert exc.value is api_error
    workspace.endpoint.invoke.assert_called_once()
    assert workspace.endpoint.invoke.call_args.kwargs["body"]["options"]["deploymentPlan"] == {
        "logicalId": plan.logical_id,
        "referenceType": "ByLogicalId",
    }


def test_bulk_publish_validates_plan_with_no_publishable_items(mocker):
    """Validate the selected plan even when no items will be published."""
    workspace = make_workspace("Missing")
    mocker.patch.object(ItemPublisher, "get_item_types_to_publish", return_value=[])

    with pytest.raises(InputError, match="must exist in the repository"):
        ItemPublisher.publish_all_bulk(workspace)

    workspace._publish_items.assert_not_called()


def test_bulk_publish_selects_named_plan_among_multiple_plans():
    """Submit the selected plan's logical ID when multiple plans are available."""
    workspace = make_workspace()
    first, selected = make_plan(), make_plan("Selected", "selected-id")
    workspace.deployment_plan = selected.name
    publisher = DeploymentPlanPublisher(workspace)

    batch = [(p.name, p, publisher) for p in (first, selected)]
    workspace.repository_items = {ItemType.DEPLOYMENT_PLAN.value: {p.name: p for p in (first, selected)}}
    FabricWorkspace._publish_items(
        workspace,
        batch,
        deployment_plan_options=set_deployment_plan(workspace)[0],
    )

    assert workspace.endpoint.invoke.call_args.kwargs["body"]["options"]["deploymentPlan"] == {
        "logicalId": "selected-id",
        "referenceType": "ByLogicalId",
    }
