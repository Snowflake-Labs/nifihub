#!/usr/bin/env python3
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

"""Apply one runtime's declared NiFi state; callers hold a nifi_session for it.

The order is fixed, and each constraint has a reason:
- removed flows, then removed providers, go before provider reconcile: a removed
  provider can own a parameter group the auto-provisioned provider also
  discovers, and a provider delete is refused while a provided context is bound;
- controller-level services go before providers, whose properties name them;
- providers go before the root context and flows, which inherit their contexts;
- the root context goes before root services, which reference its parameters;
- per flow: version, then parameters, then bindings, then start or stop;
  bindings run after any version change, which reverts local changes;
- removed services and registries go last, once no flow uses them.
"""
import re

import nipyapi

from manage_controller_services import delete_controller_services, reconcile_controller_services
from manage_flows import delete_flows, find_flow_pg_by_name, reconcile_flows, require_session
from manage_parameter_providers import (
    delete_parameter_providers, fetch_auto_provisioned_provider, reconcile_parameter_providers,
)
from environment_config import resolve_value
from manage_parameters import reconcile_flow_parameter_state
from manage_root_parameter_context import reconcile_root_parameter_context
from manage_service_bindings import reconcile_service_bindings
from setup_registry_client import find_registry_client, setup as setup_registry


def provider_context_names(rt):
    """Reconcile declared providers and apply the auto-provisioned one; returns their context names."""
    names = reconcile_parameter_providers(rt.get("parameter_providers") or [])
    names += fetch_auto_provisioned_provider(sensitive_pattern=rt.get("sensitive_param_pattern", ".*"))
    return names


def apply_runtime_nifi(rt, removed=None):
    """Everything a runtime declares except its flows; returns the provider context names."""
    removed = removed or {}
    for rc in rt.get("flow_registries") or []:
        setup_registry(rc["name"], {k: resolve_value(v) for k, v in (rc.get("properties") or {}).items()},
                       type_override=rc.get("type"))
    if rt.get("controller_services"):
        reconcile_controller_services(rt["controller_services"])
    if removed.get("flows"):
        delete_flows(removed["flows"])
    if removed.get("parameter_providers"):
        delete_parameter_providers(removed["parameter_providers"])
    names = provider_context_names(rt)
    if rt.get("root_parameter_context"):
        reconcile_root_parameter_context(rt["root_parameter_context"], provider_context_names=names)
    if rt.get("root_pg_controller_services"):
        reconcile_controller_services(rt["root_pg_controller_services"], root_pg=True)
    return names


def apply_flow(rt, flow_spec, pg_id, names):
    """A deployed flow's parameters, service bindings and run state."""
    if any(flow_spec.get(k) for k in ("provided_parameter_contexts", "assets", "parameters", "parameter_overrides")):
        pattern = flow_spec.get("provided_parameter_contexts")
        reconcile_flow_parameter_state(
            pg_id, flow_spec["name"],
            parameters=flow_spec.get("parameters"),
            overrides=flow_spec.get("parameter_overrides"),
            assets=flow_spec.get("assets"),
            inherit=[n for n in names if pattern and re.fullmatch(pattern, n)],
        )
    if flow_spec.get("service_bindings"):
        reconcile_service_bindings(flow_spec, rt.get("root_pg_controller_services") or [])
    if flow_spec.get("start"):
        nipyapi.ci.start_flow(pg_id, strict=True)
        print(f"[flow] '{flow_spec['name']}' started")
    elif "start" in flow_spec:
        nipyapi.ci.stop_flow(pg_id, disable_controllers=True)
        print(f"[flow] '{flow_spec['name']}' stopped")


def remove_runtime_nifi(rt, runtime_url):
    """Remove a runtime's declared flows, providers and services before the runtime is dropped."""
    require_session(runtime_url)
    delete_flows(rt.get("flows") or [])
    delete_parameter_providers(rt.get("parameter_providers") or [])
    delete_controller_services(rt.get("controller_services") or [])
    delete_controller_services(rt.get("root_pg_controller_services") or [], root_pg=True)


def apply_nifi(rt, runtime_url, removed=None):
    """Bring the connected runtime's NiFi state to rt's declaration, removing what removed lists."""
    require_session(runtime_url)
    removed = removed or {}
    names = apply_runtime_nifi(rt, removed)
    registries = rt.get("flow_registries") or []
    for flow_spec in rt.get("flows") or []:
        reconcile_flows([flow_spec], flow_spec.get("registry", registries[0]["name"] if registries else None))
        pg = find_flow_pg_by_name(flow_spec["name"])
        if not pg:
            raise RuntimeError(f"Flow process group '{flow_spec['name']}' was not found after import")
        apply_flow(rt, flow_spec, pg.id, names)
    if removed.get("controller_services"):
        delete_controller_services(removed["controller_services"])
    if removed.get("root_pg_controller_services"):
        delete_controller_services(removed["root_pg_controller_services"], root_pg=True)
    for rc in removed.get("flow_registries") or []:
        existing = find_registry_client(rc["name"])
        if existing:
            nipyapi.versioning.delete_registry_client(existing)
            print(f"[registry] Deleted Flow Registry Client '{rc['name']}'")
        else:
            print(f"[registry] '{rc['name']}' not found, skipping delete")
