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

"""nifi_runtime: the order in which a runtime's NiFi state is applied."""
import types

import pytest


def _load(import_cd_module, calls, session_error=None, missing_pg=None):

    def require_session(url):
        calls.append(("require_session", url))
        if session_error:
            raise session_error

    def reconcile_parameter_providers(specs):
        calls.append(("providers", [s["name"] for s in specs]))
        return ["Declared POSTGRES"] if specs else []

    def fetch_auto_provisioned_provider(sensitive_pattern=".*"):
        calls.append(("auto_provider", sensitive_pattern))
        return ["Auto POSTGRES", "Auto OTHER"]

    def find_flow_pg_by_name(name):
        return None if name == missing_pg else types.SimpleNamespace(id=f"pg-{name}")

    stubs = {
        "manage_controller_services": types.SimpleNamespace(
            reconcile_controller_services=lambda services, root_pg=False: calls.append(
                ("root_services" if root_pg else "services", [s["name"] for s in services])),
            delete_controller_services=lambda services, root_pg=False: calls.append(
                ("delete_root_services" if root_pg else "delete_services", [s["name"] for s in services]))),
        "manage_flows": types.SimpleNamespace(
            delete_flows=lambda flows: calls.append(("delete_flows", [f["name"] for f in flows])),
            find_flow_pg_by_name=find_flow_pg_by_name,
            reconcile_flows=lambda flows, registry: calls.append(("version", flows[0]["name"], registry)),
            require_session=require_session),
        "manage_parameter_providers": types.SimpleNamespace(
            delete_parameter_providers=lambda specs: calls.append(("delete_providers", [s["name"] for s in specs])),
            fetch_auto_provisioned_provider=fetch_auto_provisioned_provider,
            reconcile_parameter_providers=reconcile_parameter_providers),
        "manage_parameters": types.SimpleNamespace(
            reconcile_flow_parameter_state=lambda pg_id, name, **kw: calls.append(("parameters", name, kw["inherit"]))),
        "manage_root_parameter_context": types.SimpleNamespace(
            reconcile_root_parameter_context=lambda spec, provider_context_names=None: calls.append(
                ("root_context", provider_context_names))),
        "manage_service_bindings": types.SimpleNamespace(
            reconcile_service_bindings=lambda flow_spec, roots: calls.append(("bindings", flow_spec["name"]))),
        "setup_registry_client": types.SimpleNamespace(
            find_registry_client=lambda name: types.SimpleNamespace(id=f"rc-{name}") if name != "Gone" else None,
            setup=lambda name, properties, type_override=None: calls.append(("registry", name, properties))),
    }
    module = import_cd_module("nifi_runtime", stubs)
    module.resolve_value = lambda value: f"resolved:{value}"
    return module


RUNTIME = {
    "name": "RT",
    "sensitive_param_pattern": ".*_PWD",
    "flow_registries": [{"name": "nifihub", "properties": {"Token": "${{ secrets.T }}"}}],
    "controller_services": [{"name": "SnowflakeConnection"}],
    "parameter_providers": [{"name": "Declared"}],
    "root_parameter_context": {"parameters": {"Timeout": "30 secs"}},
    "root_pg_controller_services": [{"name": "SharedPool"}],
    "flows": [
        {"name": "Flow A", "start": True, "parameters": {"X": "1"}, "provided_parameter_contexts": ".*POSTGRES",
         "service_bindings": [{"target": "T", "properties": {"P": "SharedPool"}}]},
        {"name": "Flow B", "registry": "other", "start": False},
    ],
}

REMOVED = {
    "flows": [{"name": "Old Flow"}],
    "parameter_providers": [{"name": "Old Provider"}],
    "controller_services": [{"name": "Old CS"}],
    "root_pg_controller_services": [{"name": "Old Root CS"}],
    "flow_registries": [{"name": "Old Registry"}, {"name": "Gone"}],
}


def test_apply_nifi_runs_the_fixed_order(fake_nipyapi, import_cd_module):
    calls = []
    fake_nipyapi.ci.start_flow = lambda process_group_id=None, enable_controllers=True, strict=None: calls.append(
        ("start", process_group_id, strict))
    fake_nipyapi.ci.stop_flow = lambda process_group_id=None, disable_controllers=None: calls.append(
        ("stop", process_group_id))
    fake_nipyapi.versioning.delete_registry_client = lambda client, **kw: calls.append(("delete_registry", client.id))
    module = _load(import_cd_module, calls)

    module.apply_nifi(RUNTIME, "https://rt.invalid/nifi-api", REMOVED)

    providers = ["Declared POSTGRES", "Auto POSTGRES", "Auto OTHER"]
    assert calls == [
        ("require_session", "https://rt.invalid/nifi-api"),
        ("registry", "nifihub", {"Token": "resolved:${{ secrets.T }}"}),
        ("services", ["SnowflakeConnection"]),
        ("delete_flows", ["Old Flow"]),
        ("delete_providers", ["Old Provider"]),
        ("providers", ["Declared"]),
        ("auto_provider", ".*_PWD"),
        ("root_context", providers),
        ("root_services", ["SharedPool"]),
        ("version", "Flow A", "nifihub"),
        ("parameters", "Flow A", ["Declared POSTGRES", "Auto POSTGRES"]),
        ("bindings", "Flow A"),
        ("start", "pg-Flow A", True),
        ("version", "Flow B", "other"),
        ("stop", "pg-Flow B"),
        ("delete_services", ["Old CS"]),
        ("delete_root_services", ["Old Root CS"]),
        ("delete_registry", "rc-Old Registry"),
    ]


def test_apply_nifi_refuses_before_any_change_when_not_connected(fake_nipyapi, import_cd_module):
    calls = []
    module = _load(import_cd_module, calls, session_error=RuntimeError("NiFi is not connected"))

    with pytest.raises(RuntimeError, match="not connected"):
        module.apply_nifi(RUNTIME, "https://rt.invalid/nifi-api", REMOVED)
    assert calls == [("require_session", "https://rt.invalid/nifi-api")]


def test_flow_missing_after_import_fails_before_its_parameters(fake_nipyapi, import_cd_module):
    calls = []
    module = _load(import_cd_module, calls, missing_pg="Flow A")

    with pytest.raises(RuntimeError, match="'Flow A' was not found after import"):
        module.apply_nifi(RUNTIME, "https://rt.invalid/nifi-api")
    assert ("parameters", "Flow A", ["Declared POSTGRES", "Auto POSTGRES"]) not in calls


def test_apply_flow_without_declarations_only_sets_run_state(fake_nipyapi, import_cd_module):
    calls = []
    fake_nipyapi.ci.start_flow = lambda process_group_id=None, enable_controllers=True, strict=None: calls.append(
        ("start", process_group_id, strict))
    module = _load(import_cd_module, calls)

    module.apply_flow({}, {"name": "Plain", "start": True}, "pg-1", ["Auto POSTGRES"])
    module.apply_flow({}, {"name": "Untouched"}, "pg-2", [])

    assert calls == [("start", "pg-1", True)]


def test_remove_runtime_nifi_requires_the_session_then_deletes(fake_nipyapi, import_cd_module):
    calls = []
    module = _load(import_cd_module, calls)

    module.remove_runtime_nifi({"flows": [{"name": "F"}], "parameter_providers": [{"name": "P"}],
                                "controller_services": [{"name": "C"}],
                                "root_pg_controller_services": [{"name": "R"}]}, "https://rt.invalid/nifi-api")

    assert calls == [
        ("require_session", "https://rt.invalid/nifi-api"),
        ("delete_flows", ["F"]),
        ("delete_providers", ["P"]),
        ("delete_services", ["C"]),
        ("delete_root_services", ["R"]),
    ]
