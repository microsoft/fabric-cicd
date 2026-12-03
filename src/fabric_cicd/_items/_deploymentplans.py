# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Functions to process and deploy Deployment Plan item."""

import logging
from typing import Optional

import yaml

from fabric_cicd._common._exceptions import InputError
from fabric_cicd._common._item import Item
from fabric_cicd._items._base_publisher import ItemPublisher
from fabric_cicd.constants import ItemType
from fabric_cicd.fabric_workspace import FabricWorkspace

logger = logging.getLogger(__name__)


class DeploymentPlanPublisher(ItemPublisher):
    """Publisher for Deployment Plan items."""

    item_type = ItemType.DEPLOYMENT_PLAN.value


def _get_plan_variable_libraries(
    fabric_workspace_obj: FabricWorkspace, repository_plan: Item
) -> dict[str, Optional[str]]:
    """Return repository Variable Libraries referenced by an already-resolved plan.

    Maps library names to explicit ActiveValueSetName selections, or None when
    no selection is provided. Does not apply publish filters or activate sets.
    """
    plan_file = next((file for file in repository_plan.item_files if file.name == "plan.yml"), None)
    if plan_file is None:
        msg = f"Deployment Plan '{repository_plan.name}' is missing plan.yml."
        raise InputError(msg, logger)
    try:
        definition = yaml.safe_load(plan_file.contents)
    except yaml.YAMLError as exc:
        msg = f"Deployment Plan '{repository_plan.name}' contains invalid YAML."
        raise InputError(msg, logger) from exc

    # Map repository Variable Library logical IDs to names
    libraries_by_id = {
        item.logical_id: name
        for name, item in fabric_workspace_obj.repository_items.get(ItemType.VARIABLE_LIBRARY.value, {}).items()
    }
    # Collect referenced libraries and their selected value sets, if specified
    selections = {}
    groups = definition.get("groups", [])
    if groups is None:
        groups = []
    for group in groups:
        library_name = libraries_by_id.get(group.get("logicalId"))
        if library_name is not None:
            options = group.get("options", [])
            if options is None:
                options = []
            selections[library_name] = next(
                (option["ActiveValueSetName"] for option in options if "ActiveValueSetName" in option),
                None,
            )
    return selections


def set_deployment_plan(
    fabric_workspace_obj: FabricWorkspace,
) -> tuple[dict[str, object], dict[str, Optional[str]]]:
    """
    Sets the deployment plan to be used by the bulk publish operation.

    Args:
        fabric_workspace_obj: The workspace containing the selected plan and repository items.

    Returns:
        Bulk API options and Variable Library selections for the selected plan,
        or two empty dictionaries if no plan is selected.

    """
    deployment_plan = fabric_workspace_obj.deployment_plan
    if deployment_plan is None:
        return {}, {}

    # Ensure the deployment plan exists in the repository before proceeding
    repository_plan = fabric_workspace_obj.repository_items.get(ItemType.DEPLOYMENT_PLAN.value, {}).get(deployment_plan)
    if repository_plan is None:
        msg = f"Deployment Plan '{deployment_plan}' must exist in the repository to be executed in the deployment."
        raise InputError(msg, logger)

    options = {
        "deploymentPlan": {"logicalId": repository_plan.logical_id, "referenceType": "ByLogicalId"},
    }
    return options, _get_plan_variable_libraries(fabric_workspace_obj, repository_plan)
