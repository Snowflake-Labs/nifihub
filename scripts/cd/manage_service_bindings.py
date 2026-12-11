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
from collections import defaultdict

import nipyapi

from manage_controller_services import list_root_pg_controller_services
from manage_flows import configure_nifi, find_flow_pg_by_name
from safe_exceptions import format_safe_exception


_UUID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", re.IGNORECASE)
_ABSENT = object()


def _processor_update(entity, properties):
    return nipyapi.canvas.update_processor(entity, update=nipyapi.nifi.ProcessorConfigDTO(properties=properties))


def _service_update(entity, properties):
    return nipyapi.canvas.update_controller(entity, nipyapi.nifi.ControllerServiceDTO(properties=properties))


# How each kind of binding target is read, written and scheduled. "state" is the
# scheduled state, which is what can be restored: a processor's run status can
# also read Invalid or Validating, and a service may be mid-transition.
_KINDS = {
    "processor": {
        "get": lambda target_id: nipyapi.canvas.get_processor(target_id, "id"),
        "properties": lambda e: e.component.config.properties or {},
        "descriptors": lambda e: e.component.config.descriptors or {},
        "update": _processor_update,
        "schedule": lambda e, state: nipyapi.canvas.schedule_processor(e, state, refresh=True),
        "state": lambda e: e.component.state or "STOPPED",
        "idle": "STOPPED",
    },
    "controller_service": {
        "get": lambda target_id: nipyapi.canvas.get_controller(target_id, "id"),
        "properties": lambda e: e.component.properties or {},
        "descriptors": lambda e: e.component.descriptors or {},
        "update": _service_update,
        "schedule": lambda e, state: nipyapi.canvas.schedule_controller(e, state, refresh=True),
        "state": lambda e: {"ENABLING": "ENABLED", "DISABLING": "DISABLED"}.get(
            e.component.state, e.component.state or "DISABLED"),
        "idle": "DISABLED",
    },
}


def _summary(candidate):
    return f"{candidate['kind']} '{candidate['name']}' in {candidate['process_group_path']}"


def _fetch(candidate):
    return _KINDS[candidate["kind"]]["get"](candidate["id"])


def _set_state(candidate, state):
    """Move the target to state; nipyapi waits for it and raises if it does not get there."""
    kind = _KINDS[candidate["kind"]]
    entity = _fetch(candidate)
    if kind["state"](entity) == state:
        return entity
    try:
        kind["schedule"](entity, state)
    except Exception as exc:
        raise RuntimeError(f"{_summary(candidate)} did not reach state {state}: {format_safe_exception(exc)}") from None
    return _fetch(candidate)


def _write(candidate, properties):
    """Idle the target, then write properties to it."""
    entity = _set_state(candidate, _KINDS[candidate["kind"]]["idle"])
    _KINDS[candidate["kind"]]["update"](entity, properties)
    return _fetch(candidate)


def discover_service_binding_targets(flow_pg_id, flow_name):
    """Every processor and controller service in the flow, with its process group path."""
    paths = {flow_pg_id: flow_name}

    def path_of(group_id):
        if group_id not in paths:
            pg = nipyapi.canvas.get_process_group(group_id, "id")
            paths[group_id] = f"{path_of(pg.component.parent_group_id)}/{pg.component.name}"
        return paths[group_id]

    found = [("processor", p) for p in nipyapi.canvas.list_all_processors(flow_pg_id) or []]
    found += [
        ("controller_service", cs)
        for cs in nipyapi.canvas.list_all_controllers(flow_pg_id, descendants=True, include_ancestors=False) or []
    ]
    return [
        {
            "id": entity.id,
            "name": entity.component.name,
            "kind": kind,
            "process_group_path": path_of(entity.component.parent_group_id),
        }
        for kind, entity in found
    ]


def resolve_service_binding_target(target_name, candidates):
    matches = [candidate for candidate in candidates if candidate["name"] == target_name]
    if not matches:
        raise RuntimeError(f"Service binding target '{target_name}' was not found in the imported flow")
    if len(matches) > 1:
        descriptions = ", ".join(f"{c['kind']} at {c['process_group_path']}" for c in matches)
        raise RuntimeError(f"Service binding target '{target_name}' is ambiguous: {descriptions}")
    return matches[0]


def build_root_pg_service_maps(declared_root_pg_services):
    """{name: id} for each declared root process group service; each must exist exactly once."""
    declared = [service["name"] for service in declared_root_pg_services or []]
    duplicates = sorted({name for name in declared if declared.count(name) > 1})
    if duplicates:
        raise RuntimeError(
            f"Duplicate root_pg_controller_services declarations are not supported: {', '.join(duplicates)}"
        )
    live_by_name = defaultdict(list)
    for service in list_root_pg_controller_services():
        live_by_name[service.component.name].append(service)
    name_to_id = {}
    for name in declared:
        matches = live_by_name.get(name, [])
        if not matches:
            raise RuntimeError(f"Referenced root PG controller service '{name}' was not found on the runtime")
        if len(matches) > 1:
            raise RuntimeError(f"Referenced root PG controller service '{name}' is ambiguous on the runtime")
        name_to_id[name] = matches[0].id
    return name_to_id


def build_root_pg_service_uuid_to_name_map(live_services):
    """{id: name} for described root services whose name is unique."""
    grouped = defaultdict(list)
    for service in live_services or []:
        grouped[service.get("name")].append(service)
    return {
        str(services[0]["id"]): name
        for name, services in grouped.items()
        if name and len(services) == 1 and services[0].get("id")
    }


def _check_descriptor(candidate, property_name, descriptor, removal):
    if not descriptor.identifies_controller_service:
        raise RuntimeError(f"{_summary(candidate)} property '{property_name}' does not identify a controller service")
    if descriptor.sensitive:
        raise RuntimeError(
            f"{_summary(candidate)} property '{property_name}' is sensitive and cannot be managed via service_bindings"
        )
    if removal and descriptor.required:
        raise RuntimeError(f"{_summary(candidate)} property '{property_name}' is required and cannot be removed")


def inspect_service_binding_entry(candidate, binding_spec, root_pg_service_name_to_id):
    """Check a binding against the target's descriptors and work out what it would write.

    A property the target does not yet describe is probed: it is written as a
    dynamic property and checked once NiFi has described it.
    """
    entity = _fetch(candidate)
    kind = _KINDS[candidate["kind"]]
    properties, descriptors = kind["properties"](entity), kind["descriptors"](entity)

    writes, probe, needs_change = {}, set(), False
    for property_name, service_name in binding_spec.get("properties", {}).items():
        descriptor = descriptors.get(property_name)
        if service_name is None:
            if descriptor is not None:
                _check_descriptor(candidate, property_name, descriptor, removal=True)
            writes[property_name] = None
            needs_change = needs_change or property_name in properties
            continue
        if service_name not in root_pg_service_name_to_id:
            raise RuntimeError(
                f"Service binding for {_summary(candidate)} references unknown root PG controller service '{service_name}'"
            )
        writes[property_name] = root_pg_service_name_to_id[service_name]
        if descriptor is None:
            probe.add(property_name)
        else:
            _check_descriptor(candidate, property_name, descriptor, removal=False)
        needs_change = needs_change or properties.get(property_name, _ABSENT) != writes[property_name]

    return {"candidate": candidate, "binding": binding_spec, "writes": writes, "probe": probe,
            "needs_change": needs_change}


def _apply(plan):
    """Write one binding, then check NiFi accepted it; raises on any shortfall."""
    candidate = plan["candidate"]
    kind = _KINDS[candidate["kind"]]
    entity = _write(candidate, plan["writes"])

    descriptors = kind["descriptors"](entity)
    for property_name in plan["probe"]:
        descriptor = descriptors.get(property_name)
        if descriptor is None or not descriptor.dynamic:
            raise RuntimeError(
                f"{_summary(candidate)} property '{property_name}' did not materialize as a dynamic property"
            )
        _check_descriptor(candidate, property_name, descriptor, removal=False)

    try:
        entity = nipyapi.utils.wait_for_validation(lambda: _fetch(candidate))
    except ValueError:
        raise RuntimeError(f"{_summary(candidate)} was still validating after the binding update") from None
    if entity.component.validation_status != "VALID":
        errors = "; ".join(str(e) for e in entity.component.validation_errors or []) or entity.component.validation_status
        raise RuntimeError(f"{_summary(candidate)} did not validate after binding update: {errors}")

    properties = kind["properties"](entity)
    for property_name, value in plan["writes"].items():
        if value is None and property_name in properties:
            raise RuntimeError(f"{_summary(candidate)} property '{property_name}' could not be removed")
        if value is not None and properties.get(property_name) != value:
            raise RuntimeError(
                f"{_summary(candidate)} property '{property_name}' was expected to reference "
                f"'{plan['binding']['properties'][property_name]}' but did not"
            )


def describe_flow_service_bindings(flow_pg_id, flow_name, binding_specs, root_pg_service_uuid_to_name):
    candidates = discover_service_binding_targets(flow_pg_id, flow_name)
    described = []
    for binding_spec in binding_specs or []:
        entry = {"target": binding_spec["target"], "state": "known", "properties": {}, "issues": []}
        try:
            candidate = resolve_service_binding_target(binding_spec["target"], candidates)
            entity = _fetch(candidate)
            kind = _KINDS[candidate["kind"]]
            properties, descriptors = kind["properties"](entity), kind["descriptors"](entity)
            entry["target_kind"] = candidate["kind"]
            entry["process_group_path"] = candidate["process_group_path"]
            entry["validation_status"] = entity.component.validation_status
            entry["validation_errors"] = list(entity.component.validation_errors or [])
            for property_name in binding_spec.get("properties", {}):
                live_value = properties.get(property_name)
                state = {"configured": property_name in properties, "service": None}
                if live_value is not None:
                    if str(live_value) in root_pg_service_uuid_to_name:
                        state["service"] = root_pg_service_uuid_to_name[str(live_value)]
                    elif _UUID_RE.match(str(live_value)):
                        state["warning"] = "Unmanaged controller service reference"
                    else:
                        state["warning"] = "Non-controller-service value configured"
                descriptor = descriptors.get(property_name)
                if descriptor is not None:
                    state["dynamic"] = bool(descriptor.dynamic)
                    state["required"] = bool(descriptor.required)
                    if not descriptor.identifies_controller_service:
                        state["warning"] = "Property is not a controller service reference"
                    if descriptor.sensitive:
                        state["warning"] = "Sensitive controller service bindings are unsupported"
                entry["properties"][property_name] = state
        except Exception as exc:
            entry["state"] = "unknown"
            entry["issues"].append(format_safe_exception(exc))
        described.append(entry)
    return described


def reconcile_service_bindings(flow_spec, root_pg_controller_service_specs, runtime_url, nifi_pat, nifi_auth=None):
    """Bind flow components to root process group services; returns whether anything changed.

    Every binding is checked before anything is written. When something must
    change, the flow's processors are stopped first. If a write fails, every
    written target gets its original values and state back, and the processors
    that were running are started again.
    """
    binding_specs = flow_spec.get("service_bindings") or []
    if not binding_specs:
        return False
    flow_name = flow_spec["name"]
    if "start" not in flow_spec:
        raise RuntimeError(f"Flow '{flow_name}' declares service_bindings and must explicitly set start")

    configure_nifi(runtime_url, pat=nifi_pat, nifi_auth=nifi_auth)
    pg = find_flow_pg_by_name(flow_name)
    if not pg:
        raise RuntimeError(f"Flow process group '{flow_name}' was not found")

    root_name_to_id = build_root_pg_service_maps(root_pg_controller_service_specs)
    candidates = discover_service_binding_targets(pg.id, flow_name)
    plans = [
        inspect_service_binding_entry(resolve_service_binding_target(spec["target"], candidates), spec, root_name_to_id)
        for spec in binding_specs
    ]
    plans = [plan for plan in plans if plan["needs_change"]]
    if not plans:
        print(f"[bindings] '{flow_name}' already matches the declared service bindings")
        return False

    running = [p.id for p in nipyapi.canvas.list_all_processors(pg.id) or [] if p.component.state == "RUNNING"]
    print(f"[bindings] Quiescing flow '{flow_name}' before applying service binding drift")
    nipyapi.canvas.schedule_process_group(pg.id, False)

    touched = []
    try:
        for plan in plans:
            candidate = plan["candidate"]
            kind = _KINDS[candidate["kind"]]
            entity = _fetch(candidate)
            properties = kind["properties"](entity)
            touched.append((candidate, {name: properties.get(name) for name in plan["writes"]}, kind["state"](entity)))
            _apply(plan)
    except Exception as original_error:
        failures = []
        for candidate, original_values, original_state in reversed(touched):
            try:
                _write(candidate, original_values)
                _set_state(candidate, original_state)
            except Exception as exc:
                failures.append(f"restore failed for {_summary(candidate)}: {format_safe_exception(exc)}")
        for processor_id in running:
            try:
                nipyapi.canvas.schedule_processor(nipyapi.canvas.get_processor(processor_id, "id"), True)
            except Exception as exc:
                failures.append(f"restart failed for processor {processor_id}: {format_safe_exception(exc)}")
        outcome = (f"Restoration failures: {'; '.join(failures)}" if failures
                   else "The original values and run state were restored.")
        raise RuntimeError(
            f"Service binding sequence failed for flow '{flow_name}': {format_safe_exception(original_error)}. {outcome}"
        ) from original_error
    return True
