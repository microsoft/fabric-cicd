# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Functions to process and deploy Environment item."""

import logging

import dpath
import yaml

from fabric_cicd import FabricWorkspace, constants
from fabric_cicd._common._exceptions import InputError
from fabric_cicd._common._fabric_endpoint import handle_retry, iter_response_pages
from fabric_cicd._common._file import File
from fabric_cicd._common._item import Item
from fabric_cicd._common._logging import log_header
from fabric_cicd._items._base_publisher import ItemPublisher
from fabric_cicd.constants import ItemType

logger = logging.getLogger(__name__)


def _process_environment_file(
    fabric_workspace_obj: FabricWorkspace,
    item: Item,
    file_obj: File,
) -> str:
    """
    Process an Environment item file before it is included in the item definition payload.

    For ``Setting/Sparkcompute.yml`` this performs ``instance_pool_id`` replacement
    using the ``spark_pool`` parameter configuration so that the correct pool
    reference is embedded directly in the YAML sent to the Fabric Items API.

    All other files are returned unchanged.

    Args:
        fabric_workspace_obj: The FabricWorkspace object.
        item: The Item object representing the Environment.
        file_obj: The File object being processed.

    Returns:
        The (possibly modified) file contents as a string.
    """
    if not (file_obj.file_path.name == "Sparkcompute.yml" and file_obj.file_path.parent.name == "Setting"):
        return file_obj.contents

    contents = file_obj.contents

    if "instance_pool_id" not in contents:
        return contents

    yaml_body = yaml.safe_load(contents)
    if not isinstance(yaml_body, dict):
        return contents

    if "instance_pool_id" in yaml_body:
        yaml_body = _replace_instance_pool_id(fabric_workspace_obj, yaml_body, item.name)

    return yaml.dump(yaml_body, default_flow_style=False, sort_keys=False)


def _replace_instance_pool_id(fabric_workspace_obj: FabricWorkspace, yaml_body: dict, item_name: str) -> dict:
    """
    Replace ``instance_pool_id`` in parsed Sparkcompute YAML with a resolved pool GUID.

    This function reads ``spark_pool`` parameter mappings from
    ``fabric_workspace_obj.environment_parameter`` and finds the entry whose
    ``instance_pool_id`` matches the current YAML value. If an ``item_name`` is
    provided in the mapping, it must match the current Environment item name;
    otherwise, the mapping applies globally.

    The mapped target pool ``name`` and ``type`` are then resolved against the
    workspace custom pool list returned by the Fabric API, and the resolved pool
    ``id`` is written back to ``yaml_body["instance_pool_id"]``.

    Args:
        fabric_workspace_obj: Workspace context containing environment, parameters,
            and endpoint configuration.
        yaml_body: Parsed contents of ``Setting/Sparkcompute.yml``.
        item_name: Environment item name used for optional per-item mapping filters.

    Returns:
        The YAML dictionary, updated if a matching mapping is found; otherwise unchanged.
    """
    from fabric_cicd._parameter._utils import _find_match, process_environment_key

    pool_id = yaml_body["instance_pool_id"]
    if "spark_pool" in fabric_workspace_obj.environment_parameter:
        pools = fabric_workspace_obj._get_workspace_pools()
        parameter_dict = fabric_workspace_obj.environment_parameter["spark_pool"]
        for key in parameter_dict:
            instance_pool_id = key["instance_pool_id"]
            replace_value = process_environment_key(fabric_workspace_obj.environment, key["replace_value"])
            input_name = key.get("item_name")
            if instance_pool_id == pool_id and _find_match(input_name or None, item_name):
                pool_config = replace_value[fabric_workspace_obj.environment]
                resolved_id = _resolve_pool_id(
                    pools,
                    pool_name=pool_config["name"],
                    pool_type=pool_config["type"],
                )
                yaml_body["instance_pool_id"] = resolved_id
                break

    return yaml_body


def _resolve_pool_id(pools: list[dict], pool_name: str, pool_type: str) -> str:
    """
    Resolve a workspace custom Spark pool ID by pool ``name`` and ``type``.

    Args:
        pools: Pool objects from ``GET /spark/pools`` (expected to include
            ``name``, ``type``, and ``id`` fields).
        pool_name: Target pool display name.
        pool_type: Target pool type (for example, ``"Capacity"`` or ``"Workspace"``).

    Returns:
        The matching pool GUID.

    Raises:
        InputError: If no pool exists with the specified ``name`` and ``type``.
    """
    for pool in pools:
        if pool["name"] == pool_name and pool["type"] == pool_type:
            return pool["id"]

    msg = (
        f"Could not resolve custom Spark pool: name='{pool_name}', type='{pool_type}'. "
        f"No matching pool found in the target workspace."
    )
    raise InputError(msg, logger)


def _check_environment_publish_state(
    fabric_workspace_obj: FabricWorkspace, environment_names: list[str], initial_check: bool = False
) -> None:
    """
    Checks the publish state of the given environments.

    Args:
        fabric_workspace_obj: The FabricWorkspace object.
        environment_names: Names of the environments to check. The caller passes the environments
            selected for publishing (before publishing) or submitted for publishing (after), so the
            publish filters are not applied again here.
        initial_check: Flag to ignore publish failures on initial check.
    """
    ongoing_publish = True
    iteration = 1

    filtered_environments = list(environment_names)

    if not filtered_environments:
        logger.debug("No environments to check publish state for — skipping.")
        return

    logger.info(f"Checking Environment Publish State for {filtered_environments}")

    while ongoing_publish:
        ongoing_publish = False
        completed = []
        running = []
        failed = []

        deployed_environments = [
            item
            for response_state in iter_response_pages(
                fabric_workspace_obj.endpoint, f"{fabric_workspace_obj.base_api_url}/environments/"
            )
            for item in response_state["body"]["value"]
        ]

        for item in deployed_environments:
            item_name = item["displayName"]
            item_state = dpath.get(item, "properties/publishDetails/state", default="").lower()
            if item_name in filtered_environments:
                if item_state == "running":
                    running.append(item_name)
                    ongoing_publish = True
                elif item_state == "success":
                    completed.append(item_name)
                elif item_state in ["failed", "cancelled"]:
                    failed.append(item_name)
                    if not initial_check:
                        msg = f"Publish {item_state} for Environment '{item_name}'"
                        raise Exception(msg)
        logger.debug(
            f"Environment publish states - Running: {running}, Succeeded: {completed}, Failed/Cancelled: {failed}"
        )
        if ongoing_publish:
            handle_retry(
                attempt=iteration,
                base_delay=5,
                response_retry_after=120,
                prepend_message=f"{constants.INDENT}Operation in progress.",
            )
            iteration += 1

    not_found = [name for name in filtered_environments if name not in completed + running + failed]
    if completed:
        logger.info(f"{constants.INDENT}Published: {completed}")
    if failed and initial_check:
        logger.info(f"{constants.INDENT}Failed/Cancelled (pre-existing): {failed}")
    if not_found:
        logger.info(f"{constants.INDENT}Not yet deployed: {not_found}")


def _submit_environment_publish(fabric_workspace_obj: FabricWorkspace, item_name: str) -> None:
    """
    Submit a publish request for an Environment item.

    Triggers the asynchronous publish of the environment's staged settings and
    libraries. The publish state is monitored separately by the async publish
    check hooks.

    Args:
        fabric_workspace_obj: The FabricWorkspace object.
        item_name: Name of the environment item to publish.
    """
    item_type = ItemType.ENVIRONMENT.value
    item_guid = fabric_workspace_obj.repository_items[item_type][item_name].guid

    # Publish updated settings - compute settings and libraries (long-running operation)
    # https://learn.microsoft.com/en-us/rest/api/fabric/environment/items/publish-environment
    fabric_workspace_obj.endpoint.invoke(
        method="POST",
        url=f"{fabric_workspace_obj.base_api_url}/environments/{item_guid}/staging/publish?beta=False",
        poll_long_running=False,
    )
    logger.info(f"{constants.INDENT}Publish Submitted for Environment '{item_name}'")


class EnvironmentPublisher(ItemPublisher):
    """Publisher for Environment items."""

    item_type = ItemType.ENVIRONMENT.value
    has_async_publish_check = True
    func_process_file = staticmethod(_process_environment_file)

    def __init__(self, fabric_workspace_obj: FabricWorkspace) -> None:
        """Initialize the publisher and track the environments submitted for publishing."""
        super().__init__(fabric_workspace_obj)
        self._submitted_environments: set[str] = set()

    def _environment_names(self, selected: set[str]) -> list[str]:
        """Return the given environment names in repository order."""
        environments = self.fabric_workspace_obj.repository_items.get(self.item_type, {})
        return [name for name in environments if name in selected]

    def _submit_publish(self, item_name: str) -> None:
        """Submit the publish request for an environment and remember that it was submitted."""
        _submit_environment_publish(self.fabric_workspace_obj, item_name)
        self._submitted_environments.add(item_name)

    def publish_one(self, item_name: str, item: Item) -> None:
        """Publish a single Environment item."""
        self.fabric_workspace_obj._publish_item(
            item_name=item_name,
            item_type=self.item_type,
            func_process_file=_process_environment_file,
            skip_publish_logging=True,
        )
        if item.skip_publish:
            return
        self._submit_publish(item_name)

    def pre_publish_all(self) -> None:
        """Check the publish state of the environments selected for publishing before publishing them.

        Runs after the publish filters, which set ``skip_publish`` on the environments that are not selected.
        """
        environments = self.fabric_workspace_obj.repository_items.get(self.item_type, {})
        selected = {name for name, item in environments.items() if not item.skip_publish}
        _check_environment_publish_state(self.fabric_workspace_obj, self._environment_names(selected), True)

    def post_publish_all_check(self) -> None:
        """Check the publish state of the environments that were submitted for publishing."""
        _check_environment_publish_state(
            self.fabric_workspace_obj, self._environment_names(self._submitted_environments), False
        )

    def post_publish_all(self) -> None:
        """Submit environment publish for each item after bulk upload."""
        if self.fabric_workspace_obj.bulk_publish_enabled:
            log_header(logger, "Publishing Environments")
            for item_name, item in self.fabric_workspace_obj.repository_items.get(self.item_type, {}).items():
                if not item.skip_publish:
                    self._submit_publish(item_name)
