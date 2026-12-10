# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

#!/usr/bin/env python3
import re

import nipyapi

from manage_controller_services import list_controller_services
from manage_flows import configure_nifi


def _build_cs_map():
    """Return {cs_name: cs_id} for all existing controller-level services."""
    return {cs.component.name: cs.component.id for cs in list_controller_services()}


def find_parameter_provider(name):
    """Return the parameter provider with this exact name, or None; several raise."""
    pp = nipyapi.parameters.get_parameter_provider(name, identifier_type="name", greedy=False)
    if isinstance(pp, list):
        raise RuntimeError(f"Several parameter providers are named '{name}'")
    return pp


def _fetch_and_apply(pp, sensitive_pattern):
    """Fetch the provider's groups and apply all of them, synchronized.

    Each parameter is SENSITIVE when its name fully matches sensitive_pattern,
    otherwise NON_SENSITIVE. Returns the names of the contexts applied to.
    """
    fetched = nipyapi.parameters.fetch_parameter_provider(pp, identifier_type="id")
    groups = fetched.component.parameter_group_configurations or []
    print(f"[pp] Fetched {len(groups)} parameter group(s)")
    if not groups:
        print("[pp] No parameter groups to apply")
        return []

    pattern = re.compile(sensitive_pattern)
    sensitivities = {
        name: "SENSITIVE" if pattern.fullmatch(name) else "NON_SENSITIVE"
        for group in groups
        for name in (group.parameter_sensitivities or {})
    }
    print("[pp] Applying parameters...")
    nipyapi.parameters.apply_parameter_provider(
        fetched,
        sensitivities=sensitivities,
        synchronized=True,
        fetch_result=fetched,
        identifier_type="id",
        refresh=False,
    )
    print("[pp] Parameters applied successfully")
    return [group.parameter_context_name or group.group_name for group in groups]


def reconcile_parameter_provider(pp_spec):
    name = pp_spec["name"]
    sensitive_pattern = pp_spec.get("sensitive_param_pattern", ".*")

    cs_map = _build_cs_map()
    properties = {k: cs_map.get(v, v) for k, v in pp_spec.get("properties", {}).items()}

    # a property the provider type does not define is set as a dynamic property
    pp = nipyapi.parameters.ensure_parameter_provider(
        name, pp_spec["type"], properties=properties or None, allow_dynamic=True
    )
    print(f"[pp] '{name}' ensured (id={pp.id}, revision={pp.revision.version})")
    return _fetch_and_apply(pp, sensitive_pattern)


def reconcile_parameter_providers(pp_specs, runtime_url, nifi_pat, nifi_auth=None):
    configure_nifi(runtime_url, pat=nifi_pat, nifi_auth=nifi_auth)
    all_context_names = []
    for pp_spec in pp_specs:
        names = reconcile_parameter_provider(pp_spec)
        if names:
            all_context_names.extend(names)
    return all_context_names


AUTO_PROVISIONED_PROVIDER_NAME = "Openflow - Snowflake Parameter Provider"


def fetch_auto_provisioned_provider(sensitive_pattern=".*"):
    """Fetch and apply the auto-provisioned Snowflake Parameter Provider.

    This provider exists on every runtime by default. Fetching it discovers
    Snowflake secrets and creates parameter contexts that are then added as
    inherited to all flows.

    Returns list of parameter context names created by the provider.
    """
    pp = find_parameter_provider(AUTO_PROVISIONED_PROVIDER_NAME)
    if not pp:
        print(f"[pp] Auto-provisioned provider '{AUTO_PROVISIONED_PROVIDER_NAME}' not found — skipping")
        return []
    print(f"[pp] Fetching auto-provisioned provider '{AUTO_PROVISIONED_PROVIDER_NAME}'...")
    return _fetch_and_apply(pp, sensitive_pattern)


def _remove_provided_contexts_from_inheritance(pp):
    """Remove the provider's contexts from every other context that inherits them."""
    provided_ids = {ref.id for ref in (pp.component.referencing_parameter_contexts or [])}
    if not provided_ids:
        return
    for ctx in nipyapi.parameters.list_all_parameter_contexts() or []:
        if ctx.id in provided_ids:
            continue
        inherited = [ref for ref in (ctx.component.inherited_parameter_contexts or []) if ref.id in provided_ids]
        if inherited:
            nipyapi.parameters.set_inherited_parameter_contexts(ctx, [ref.id for ref in inherited], mode="remove",
                                                                identifier_type="id")
            names = [getattr(ref.component, "name", None) or ref.id for ref in inherited]
            print(f"[pp] Removed {names} from the inheritance of '{ctx.component.name}'")


def delete_parameter_providers(pp_specs, runtime_url, nifi_pat, nifi_auth=None):
    """Delete providers and the contexts they provide; a missing provider counts as deleted.

    The provided contexts are first removed from any inheritance (such as the
    root context). A provided context still bound to a process group is refused
    and nothing is deleted for that provider.
    """
    configure_nifi(runtime_url, pat=nifi_pat, nifi_auth=nifi_auth)
    for pp_spec in pp_specs:
        name = pp_spec["name"]
        pp = find_parameter_provider(name)
        if not pp:
            print(f"[pp] '{name}' not found, nothing to delete")
            continue
        _remove_provided_contexts_from_inheritance(pp)
        nipyapi.parameters.delete_parameter_provider(pp.id, delete_contexts=True, identifier_type="id")
        print(f"[pp] Deleted '{name}' and its provided contexts")
