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

import copy
import types

import pytest


ROOT_SERVICES = [{"name": "CSV Reader", "type": "org.apache.nifi.json.JsonTreeReader"}]


def _descriptor(identifies=True, sensitive=False, required=False, dynamic=False):
    return types.SimpleNamespace(
        identifies_controller_service="org.apache.nifi.controller.ControllerService" if identifies else "",
        sensitive=sensitive,
        required=required,
        dynamic=dynamic,
    )


def _processor(name, entity_id, group="flow-pg", properties=None, descriptors=None, state="STOPPED",
               validation_status="VALID"):
    return types.SimpleNamespace(
        id=entity_id,
        component=types.SimpleNamespace(
            name=name, parent_group_id=group, state=state,
            validation_status=validation_status, validation_errors=[],
            config=types.SimpleNamespace(properties=dict(properties or {}), descriptors=dict(descriptors or {})),
        ),
    )


def _service(name, entity_id, group="flow-pg", properties=None, descriptors=None, state="DISABLED",
             validation_status="VALID", validation_errors=None):
    return types.SimpleNamespace(
        id=entity_id,
        component=types.SimpleNamespace(
            name=name, parent_group_id=group, state=state,
            validation_status=validation_status, validation_errors=list(validation_errors or []),
            properties=dict(properties or {}), descriptors=dict(descriptors or {}),
        ),
    )


def _group(name, group_id, parent_id):
    return types.SimpleNamespace(id=group_id, component=types.SimpleNamespace(name=name, parent_group_id=parent_id))


FLOW_PG = _group("Example Flow", "flow-pg", "root")


class FakeNiFi:
    """NiFi state served through the nipyapi functions manage_service_bindings calls.

    Writes follow NiFi: None removes a property, and a property the component
    does not describe becomes a dynamic one. on_write can change that per test.
    """

    def __init__(self, fake_nipyapi, processors=(), services=(), groups=()):
        self.entities = {e.id: e for e in [*processors, *services]}
        self.processor_ids = {p.id for p in processors}
        self.groups = {g.id: g for g in [FLOW_PG, *groups]}
        self.calls = []
        self.on_write = None
        canvas = fake_nipyapi.canvas
        canvas.get_processor = lambda identifier, identifier_type="auto", **kw: copy.deepcopy(self.entities[identifier])
        canvas.get_controller = lambda identifier, identifier_type="auto", **kw: copy.deepcopy(self.entities[identifier])
        canvas.get_process_group = lambda identifier, identifier_type="auto", **kw: self.groups[identifier]
        canvas.list_all_processors = lambda pg_id="root", **kw: [
            copy.deepcopy(e) for i, e in self.entities.items() if i in self.processor_ids]
        canvas.list_all_controllers = self.list_all_controllers
        canvas.schedule_process_group = self.schedule_process_group
        canvas.schedule_processor = self.schedule
        canvas.schedule_controller = self.schedule
        canvas.update_processor = lambda processor, update=None, **kw: self.write(processor, update.properties)
        canvas.update_controller = lambda controller, update, **kw: self.write(controller, update.properties)
        fake_nipyapi.utils.wait_for_validation = lambda get_entity, nipyapi_max_wait=None: get_entity()

    def list_all_controllers(self, pg_id="root", descendants=True, include_reporting_tasks=False,
                             include_ancestors=True):
        self.calls.append(("list_controllers", descendants, include_ancestors))
        return [copy.deepcopy(e) for i, e in self.entities.items() if i not in self.processor_ids]

    def schedule_process_group(self, process_group_id, scheduled, **kwargs):
        self.calls.append(("schedule_pg", process_group_id, scheduled))
        if not scheduled:
            for entity_id in self.processor_ids:
                if self.entities[entity_id].component.state == "RUNNING":
                    self.entities[entity_id].component.state = "STOPPED"

    def schedule(self, entity, scheduled, refresh=True, **kwargs):
        state = {True: "RUNNING", False: "STOPPED"}.get(scheduled, scheduled)
        self.calls.append(("schedule", entity.id, state))
        self.entities[entity.id].component.state = state
        return True

    def write(self, entity, properties):
        self.calls.append(("write", entity.id, dict(properties)))
        live = self.entities[entity.id]
        if self.on_write:
            self.on_write(live, properties)
            return copy.deepcopy(live)
        component = live.component
        config = component.config if entity.id in self.processor_ids else component
        for name, value in properties.items():
            if value is None:
                config.properties.pop(name, None)
            else:
                config.properties[name] = value
                config.descriptors.setdefault(name, _descriptor(dynamic=True))
        return copy.deepcopy(live)

    def writes(self):
        return [call[2] for call in self.calls if call[0] == "write"]


def _module(import_cd_module, flow_pgs=None, root_services=None):
    pgs = {pg.component.name: pg for pg in (flow_pgs or [FLOW_PG])}
    manage_flows = types.SimpleNamespace(
        find_flow_pg_by_name=lambda name: pgs.get(name),
    )
    root = root_services if root_services is not None else [_service("CSV Reader", "root-cs-1", "root")]
    module = import_cd_module("manage_service_bindings", {"manage_flows": manage_flows})
    canvas = module.nipyapi.canvas
    try:
        in_flows = canvas.list_all_controllers
    except AttributeError:
        in_flows = None

    def list_all_controllers(pg_id="root", descendants=True, include_reporting_tasks=False, include_ancestors=True):
        # Root's own services, as the module asks for them; any other scope is the flow's
        if pg_id == "root" and not descendants and not include_ancestors:
            return copy.deepcopy(root)
        return in_flows(pg_id, descendants=descendants, include_reporting_tasks=include_reporting_tasks,
                        include_ancestors=include_ancestors)

    canvas.list_all_controllers = list_all_controllers

    by_id = getattr(canvas, "get_controller", None)

    def get_controller(identifier, identifier_type="name", **kwargs):
        # Name lookups are the root-service ones; id lookups are the flow's
        if identifier_type == "id":
            return by_id(identifier, identifier_type)
        matches = [copy.deepcopy(s) for s in root if s.component.name == identifier]
        return None if not matches else matches[0] if len(matches) == 1 else matches

    canvas.get_controller = get_controller
    return module


def _reconcile(module, target, properties, start=True, root_services=ROOT_SERVICES):
    return module.reconcile_service_bindings(
        {"name": "Example Flow", "start": start, "service_bindings": [{"target": target, "properties": properties}]},
        root_services,
    )


def test_processor_binding_quiesces_once_and_writes_service_id(fake_nipyapi, import_cd_module):
    nifi = FakeNiFi(fake_nipyapi, processors=[_processor("Parse Records", "proc-1",
                                                         descriptors={"Record Reader": _descriptor()})])
    module = _module(import_cd_module)

    assert _reconcile(module, "Parse Records", {"Record Reader": "CSV Reader"}) is True
    assert [c for c in nifi.calls if c[0] == "schedule_pg"] == [("schedule_pg", "flow-pg", False)]
    assert nifi.writes() == [{"Record Reader": "root-cs-1"}]


def test_running_processor_is_stopped_before_write_and_started_after_failure(fake_nipyapi, import_cd_module):
    proc = _processor("Lookup", "proc-1", state="RUNNING", descriptors={})
    nifi = FakeNiFi(fake_nipyapi, processors=[proc])

    def write(live, properties):
        if properties["csv"] is not None:
            live.component.config.descriptors["csv"] = _descriptor(identifies=False, dynamic=True)
        live.component.config.properties.update({k: v for k, v in properties.items() if v is not None})

    nifi.on_write = write
    module = _module(import_cd_module)

    with pytest.raises(RuntimeError, match="does not identify a controller service.*original values and run state were restored"):
        _reconcile(module, "Lookup", {"csv": "CSV Reader"})
    assert nifi.entities["proc-1"].component.state == "RUNNING"
    assert ("schedule", "proc-1", "RUNNING") in nifi.calls


def test_enabled_service_target_is_disabled_before_write(fake_nipyapi, import_cd_module):
    lookup = _service("Lookup", "cs-1", properties={"Record Reader": "root-cs-old"},
                      descriptors={"Record Reader": _descriptor()}, state="ENABLED")
    nifi = FakeNiFi(fake_nipyapi, services=[lookup])
    module = _module(import_cd_module)

    assert _reconcile(module, "Lookup", {"Record Reader": "CSV Reader"}, start=False) is True
    assert nifi.calls.index(("schedule", "cs-1", "DISABLED")) < nifi.calls.index(
        ("write", "cs-1", {"Record Reader": "root-cs-1"}))


def test_dynamic_probe_success_writes_binding(fake_nipyapi, import_cd_module):
    nifi = FakeNiFi(fake_nipyapi, processors=[_processor("Lookup", "proc-1")])
    module = _module(import_cd_module)

    assert _reconcile(module, "Lookup", {"csv": "CSV Reader"}) is True
    assert nifi.writes() == [{"csv": "root-cs-1"}]


def test_dynamic_probe_failure_rolls_back(fake_nipyapi, import_cd_module):
    nifi = FakeNiFi(fake_nipyapi, processors=[_processor("Lookup", "proc-1")])

    def write(live, properties):
        config = live.component.config
        if properties["csv"] is None:
            config.properties.pop("csv", None)
            config.descriptors.pop("csv", None)
        else:
            config.properties["csv"] = properties["csv"]
            config.descriptors["csv"] = _descriptor(identifies=False, dynamic=True)

    nifi.on_write = write
    module = _module(import_cd_module)

    with pytest.raises(RuntimeError, match="original values and run state were restored"):
        _reconcile(module, "Lookup", {"csv": "CSV Reader"})
    assert nifi.writes() == [{"csv": "root-cs-1"}, {"csv": None}]


@pytest.mark.parametrize(
    ("descriptor", "properties", "error"),
    [
        (_descriptor(required=True), {"Record Reader": None}, "required and cannot be removed"),
        (_descriptor(identifies=False), {"Record Reader": "CSV Reader"}, "does not identify a controller service"),
        (_descriptor(sensitive=True), {"Record Reader": "CSV Reader"}, "is sensitive and cannot be managed"),
        (_descriptor(), {"Record Reader": "Missing Reader"}, "references unknown root PG controller service 'Missing Reader'"),
    ],
)
def test_invalid_binding_fails_before_any_change(fake_nipyapi, import_cd_module, descriptor, properties, error):
    lookup = _service("Lookup", "cs-1", properties={"Record Reader": "root-cs-1"},
                      descriptors={"Record Reader": descriptor})
    nifi = FakeNiFi(fake_nipyapi, services=[lookup])
    module = _module(import_cd_module)

    with pytest.raises(RuntimeError, match=error):
        _reconcile(module, "Lookup", properties, start=False)
    assert [c for c in nifi.calls if c[0] in ("schedule_pg", "schedule", "write")] == []


def test_ambiguous_target_is_rejected_with_paths(fake_nipyapi, import_cd_module):
    FakeNiFi(
        fake_nipyapi,
        processors=[_processor("Lookup", "proc-1", group="child-a", descriptors={"csv": _descriptor()})],
        services=[_service("Lookup", "cs-1", group="child-b", descriptors={"csv": _descriptor()})],
        groups=[_group("Nested A", "child-a", "flow-pg"), _group("Nested B", "child-b", "flow-pg")],
    )
    module = _module(import_cd_module)

    with pytest.raises(RuntimeError, match=r"'Lookup' is ambiguous: processor at Example Flow/Nested A, "
                                           r"controller_service at Example Flow/Nested B"):
        _reconcile(module, "Lookup", {"csv": "CSV Reader"})


def test_discover_targets_asks_for_descendant_services_only(fake_nipyapi, import_cd_module):
    nifi = FakeNiFi(fake_nipyapi, services=[_service("Lookup", "cs-1")])
    module = _module(import_cd_module)

    assert [c["id"] for c in module.discover_service_binding_targets("flow-pg", "Example Flow")] == ["cs-1"]
    assert ("list_controllers", True, False) in nifi.calls


# A declared flow that find_flow_pg_by_name does not find fails the bindings, naming the flow.
def test_missing_flow_fails_bindings(fake_nipyapi, import_cd_module):
    FakeNiFi(fake_nipyapi)
    module = _module(import_cd_module, flow_pgs=[_group("Other Flow", "flow-pg", "root")])

    with pytest.raises(RuntimeError, match="Flow process group 'Example Flow' was not found"):
        _reconcile(module, "Lookup", {"csv": "CSV Reader"})


def test_validation_failure_restores_original_values(fake_nipyapi, import_cd_module):
    nifi = FakeNiFi(fake_nipyapi, processors=[_processor("Lookup", "proc-1")])

    def write(live, properties):
        config = live.component.config
        if properties["csv"] is None:
            config.properties.pop("csv", None)
            live.component.validation_status = "VALID"
        else:
            config.properties["csv"] = properties["csv"]
            config.descriptors["csv"] = _descriptor(dynamic=True)
            live.component.validation_status = "INVALID"
            live.component.validation_errors = ["'csv' is invalid"]

    nifi.on_write = write
    module = _module(import_cd_module)

    with pytest.raises(RuntimeError, match="did not validate after binding update: 'csv' is invalid"):
        _reconcile(module, "Lookup", {"csv": "CSV Reader"})
    assert nifi.writes() == [{"csv": "root-cs-1"}, {"csv": None}]


def test_validation_timeout_fails_and_restores(fake_nipyapi, import_cd_module):
    nifi = FakeNiFi(fake_nipyapi, processors=[_processor("Lookup", "proc-1")])
    def wait_for_validation(get_entity, nipyapi_max_wait=None):
        raise ValueError("timed out")

    fake_nipyapi.utils.wait_for_validation = wait_for_validation
    module = _module(import_cd_module)

    with pytest.raises(RuntimeError, match="still validating after the binding update"):
        _reconcile(module, "Lookup", {"csv": "CSV Reader"})
    assert nifi.writes() == [{"csv": "root-cs-1"}, {"csv": None}]


def test_removal_that_does_not_take_restores_original_values(fake_nipyapi, import_cd_module):
    proc = _processor("Lookup", "proc-1", properties={"Record Reader": "root-cs-1"},
                      descriptors={"Record Reader": _descriptor(dynamic=True)})
    nifi = FakeNiFi(fake_nipyapi, processors=[proc])
    nifi.on_write = lambda live, properties: None
    module = _module(import_cd_module)

    with pytest.raises(RuntimeError, match="property 'Record Reader' could not be removed"):
        _reconcile(module, "Lookup", {"Record Reader": None}, start=False)
    assert nifi.writes() == [{"Record Reader": None}, {"Record Reader": "root-cs-1"}]


def test_rollback_and_restart_failures_are_reported(fake_nipyapi, import_cd_module):
    nifi = FakeNiFi(fake_nipyapi, processors=[_processor("Lookup", "proc-1", state="RUNNING")])

    def write(live, properties):
        if properties["csv"] is None:
            raise RuntimeError("rollback boom")
        live.component.config.properties["csv"] = properties["csv"]
        live.component.config.descriptors["csv"] = _descriptor(identifies=False, dynamic=True)

    nifi.on_write = write
    real_schedule = nifi.schedule

    def schedule(entity, scheduled, refresh=True, **kwargs):
        if scheduled in (True, "RUNNING"):
            raise RuntimeError("start boom")
        return real_schedule(entity, scheduled, refresh=refresh)

    fake_nipyapi.canvas.schedule_processor = schedule
    module = _module(import_cd_module)

    with pytest.raises(RuntimeError, match=r"does not identify a controller service.*restore failed for processor "
                                           r"'Lookup'.*rollback boom.*restart failed for processor proc-1.*start boom"):
        _reconcile(module, "Lookup", {"csv": "CSV Reader"})


def test_only_processors_that_were_running_are_restarted(fake_nipyapi, import_cd_module):
    nifi = FakeNiFi(fake_nipyapi, processors=[
        _processor("Lookup", "proc-1", state="RUNNING"),
        _processor("Paused", "proc-2", state="STOPPED"),
        _processor("Off", "proc-3", state="DISABLED"),
    ])

    def write(live, properties):
        live.component.config.properties.update({k: v for k, v in properties.items() if v is not None})
        live.component.config.descriptors.setdefault("csv", _descriptor(identifies=False, dynamic=True))

    nifi.on_write = write
    module = _module(import_cd_module)

    with pytest.raises(RuntimeError):
        _reconcile(module, "Lookup", {"csv": "CSV Reader"})
    assert {i: e.component.state for i, e in nifi.entities.items()} == {
        "proc-1": "RUNNING", "proc-2": "STOPPED", "proc-3": "DISABLED"}


def test_matching_binding_is_noop_and_second_run_after_repair_is_noop(fake_nipyapi, import_cd_module):
    proc = _processor("Parse Records", "proc-1", properties={"Record Reader": "root-cs-old"},
                      descriptors={"Record Reader": _descriptor()})
    nifi = FakeNiFi(fake_nipyapi, processors=[proc])
    module = _module(import_cd_module)

    assert _reconcile(module, "Parse Records", {"Record Reader": "CSV Reader"}) is True
    assert _reconcile(module, "Parse Records", {"Record Reader": "CSV Reader"}) is False
    assert [c for c in nifi.calls if c[0] == "schedule_pg"] == [("schedule_pg", "flow-pg", False)]


def test_binding_requires_explicit_start(fake_nipyapi, import_cd_module):
    module = _module(import_cd_module)

    with pytest.raises(RuntimeError, match="must explicitly set start"):
        module.reconcile_service_bindings(
            {"name": "Example Flow", "service_bindings": [{"target": "Lookup", "properties": {}}]},
            ROOT_SERVICES,
        )


def _root_lookup(module, answer):
    lookups = []

    def get_controller(identifier, identifier_type="name", **kwargs):
        lookups.append((identifier, identifier_type, kwargs))
        return answer

    module.nipyapi.canvas.get_controller = get_controller
    return lookups


# Root services are looked up by exact name on root only (no descendants, ancestors or reporting tasks);
# none or several matches is an error.
@pytest.mark.parametrize(
    ("answer", "error"),
    [(None, "'CSV Reader' was not found on the runtime"),
     ([_service("CSV Reader", "a", "root"), _service("CSV Reader", "b", "root")], "'CSV Reader' is ambiguous")],
)
def test_root_service_must_exist_once_on_root(fake_nipyapi, import_cd_module, answer, error):
    module = _module(import_cd_module)
    lookups = _root_lookup(module, answer)

    with pytest.raises(RuntimeError, match=error):
        module.build_root_pg_service_maps(ROOT_SERVICES)

    assert lookups == [("CSV Reader", "name", {
        "greedy": False, "parent_pg": "root", "descendants": False,
        "include_ancestors": False, "include_reporting_tasks": False,
    })]


# G4: a root service declared twice is refused before any lookup.
def test_duplicate_root_service_declarations_are_refused(fake_nipyapi, import_cd_module):
    module = _module(import_cd_module)
    lookups = _root_lookup(module, None)

    with pytest.raises(RuntimeError, match="^Duplicate root_pg_controller_services declarations are not supported: CSV Reader$"):
        module.build_root_pg_service_maps(ROOT_SERVICES + ROOT_SERVICES)

    assert lookups == []


def test_describe_hides_unmanaged_service_ids(fake_nipyapi, import_cd_module):
    FakeNiFi(fake_nipyapi, services=[_service(
        "Lookup", "cs-1", properties={"Record Reader": "4f9b8f63-702a-4f8e-bc4d-cbd8b1f67cbb"},
        descriptors={"Record Reader": _descriptor()}, validation_status="INVALID",
        validation_errors=["Controller service is missing"])])
    module = _module(import_cd_module, root_services=[])

    described = module.describe_flow_service_bindings(
        "flow-pg", "Example Flow", [{"target": "Lookup", "properties": {"Record Reader": "CSV Reader"}}], {})

    assert described[0]["validation_status"] == "INVALID"
    assert described[0]["properties"]["Record Reader"]["warning"] == "Unmanaged controller service reference"
    assert "4f9b8f63" not in str(described)


class _ApiException(Exception):
    def __init__(self, status, reason, headers=None, body=None):
        super().__init__(f"HTTP response headers: {headers}\nHTTP response body: {body}")
        self.status = status
        self.reason = reason
        self.headers = headers
        self.body = body


def test_describe_fails_closed_and_sanitizes_api_errors(fake_nipyapi, import_cd_module):
    FakeNiFi(fake_nipyapi, services=[_service("Lookup", "cs-1")])

    def refuse(identifier, identifier_type="auto", **kwargs):
        raise _ApiException(403, "Forbidden", headers={"Set-Cookie": "secret"}, body="stack trace")

    fake_nipyapi.canvas.get_controller = refuse
    module = _module(import_cd_module, root_services=[])

    described = module.describe_flow_service_bindings(
        "flow-pg", "Example Flow", [{"target": "Lookup", "properties": {"Record Reader": "CSV Reader"}}], {})

    assert described[0]["state"] == "unknown"
    assert described[0]["issues"] == ["HTTP 403 Forbidden"]
    assert "Set-Cookie" not in str(described)
    assert "stack trace" not in str(described)
