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

"""orchestrate: what it decides per runtime, and that NiFi calls reach only that runtime.

The NiFi sequence itself is nifi_runtime's and is tested there; here apply_nifi
is stubbed to record which runtime nipyapi was connected to when it ran.
"""
import types

import pytest

from manage_flows import nifi_api_url


def _stubs(calls, fake_nipyapi, apply_error_for=None):
    def connected():
        return fake_nipyapi.config.nifi_config.host

    def apply_nifi(rt, runtime_url, removed=None):
        calls.append(("apply", rt["name"], connected(), removed))
        if rt["name"] == apply_error_for:
            raise RuntimeError("apply boom")

    def remove_runtime_nifi(rt, runtime_url):
        calls.append(("remove", rt["name"], connected()))

    none = lambda *args, **kwargs: None  # noqa: E731
    return {
        "manage_deployment": types.SimpleNamespace(
            create_deployment=none, alter_deployment=none, delete_deployment=none,
            describe_deployment=lambda *a, **k: {"name": "D"}),
        "manage_eai": types.SimpleNamespace(
            create_runtime_eai=none, delete_runtime_eai=none, eai_name_for_runtime=lambda name: f"EAI_{name}",
            namespaced_nr_name=lambda rt, nr: f"{rt}_{nr}", create_network_rule=none, alter_network_rule=none,
            drop_network_rule=none, drop_eai=none),
        "manage_runtime": types.SimpleNamespace(
            create_runtime=none, alter_runtime=none, delete_runtime=none,
            describe_runtime=lambda *a, **k: {"name": "R"},
            get_runtime_url=lambda *a, url=None, **k: nifi_api_url(url) if url else "",
            suspend_runtime=lambda name, *a, **k: calls.append(("suspend", name)),
            resume_runtime=lambda name, *a, **k: calls.append(("resume", name))),
        "nifi_runtime": types.SimpleNamespace(apply_nifi=apply_nifi, remove_runtime_nifi=remove_runtime_nifi),
        "manage_connectors": types.SimpleNamespace(**{name: none for name in (
            "create_connector", "connector_exists", "describe_connector", "apply_connector_config",
            "get_connector_config", "put_connector_config", "upload_connector_asset", "download_asset",
            "start_connector", "stop_connector", "delete_connector", "get_connector_config_uri",
            "add_live_version", "commit_connector", "wait_for_connector")}),
    }


@pytest.fixture
def orchestrate(fake_nipyapi, import_cd_module, monkeypatch):
    """orchestrate with the real nifi_session over the strict nipyapi stub."""
    calls = []
    fake_nipyapi.profiles.switch = lambda config: setattr(fake_nipyapi.config.nifi_config, "host", config["nifi_url"])
    fake_nipyapi.security.reset_service_connections = lambda service=None: calls.append(("disconnect",))
    monkeypatch.setattr(fake_nipyapi.config.nifi_config, "host", None)
    monkeypatch.setenv("NIFI_RUNTIME_PAT", "token")

    def load(apply_error_for=None):
        module = import_cd_module("orchestrate", _stubs(calls, fake_nipyapi, apply_error_for))
        module._reconcile_connectors = lambda rt, conn: calls.append(("connectors", rt["name"]))
        return module

    return load, calls, fake_nipyapi


def _rt(name, **extra):
    return {"name": name, "database": "DB", "schema": "S", "url": f"https://{name.lower()}.invalid", **extra}


def _modification(rt, **changes):
    return {"new": rt, "old": rt, "root_parameter_context_changes": {"blocked": []}, **changes}


def test_each_runtime_is_applied_only_while_connected_to_it(orchestrate):
    load, calls, nipyapi = orchestrate
    module = load()
    errors = []

    module.apply_deployment_modifications([{
        "name": "D",
        "runtime_changes": {"created": [_rt("A")], "modified": [_modification(_rt("B"))], "deleted": []},
    }], {}, errors)

    applied = [(c[1], c[2]) for c in calls if c[0] == "apply"]
    assert applied == [("A", "https://a.invalid/nifi-api"), ("B", "https://b.invalid/nifi-api")]
    assert errors == []
    assert nipyapi.config.nifi_config.host is None


def test_failure_in_one_runtime_does_not_leak_its_connection_into_the_next(orchestrate):
    load, calls, nipyapi = orchestrate
    module = load(apply_error_for="A")
    errors = []

    module.apply_deployment_modifications([{
        "name": "D", "runtime_changes": {"created": [_rt("A"), _rt("B")], "modified": [], "deleted": []},
    }], {}, errors)

    assert [(c[1], c[2]) for c in calls if c[0] == "apply"] == [
        ("A", "https://a.invalid/nifi-api"), ("B", "https://b.invalid/nifi-api")]
    assert calls.index(("disconnect",)) < [i for i, c in enumerate(calls) if c[:2] == ("apply", "B")][0]
    assert errors == ["Runtime A create failed: apply boom"]
    assert nipyapi.config.nifi_config.host is None


@pytest.mark.parametrize("skip", [{"reconcile": False}, {"suspend": True}])
def test_skipped_runtime_after_an_applied_one_makes_no_nifi_calls(orchestrate, skip):
    load, calls, nipyapi = orchestrate
    module = load()

    module.apply_deployment_modifications([{
        "name": "D", "runtime_changes": {"created": [_rt("A"), _rt("B", **skip)], "modified": [], "deleted": []},
    }], {}, [])

    assert [c[1] for c in calls if c[0] == "apply"] == ["A"]
    assert nipyapi.config.nifi_config.host is None


def test_modification_passes_every_removal_and_reconciles_connectors_after_nifi(orchestrate):
    load, calls, _ = orchestrate
    module = load()

    module.apply_runtime_modification(_modification(
        _rt("A"),
        flow_changes={"deleted": [{"name": "Old Flow"}]},
        parameter_provider_changes={"deleted": [{"name": "Old Provider"}]},
        controller_service_changes={"deleted": [{"name": "Old CS"}]},
        root_pg_controller_service_changes={"deleted": [{"name": "Old Root CS"}]},
        flow_registry_changes={"deleted": [{"name": "Old Registry"}]},
    ), {})

    (apply,) = [c for c in calls if c[0] == "apply"]
    assert apply[3] == {
        "flows": [{"name": "Old Flow"}],
        "parameter_providers": [{"name": "Old Provider"}],
        "controller_services": [{"name": "Old CS"}],
        "root_pg_controller_services": [{"name": "Old Root CS"}],
        "flow_registries": [{"name": "Old Registry"}],
    }
    assert [c[0] for c in calls] == ["apply", "disconnect", "connectors"]


@pytest.mark.parametrize(
    ("changes", "error"),
    [
        ({"service_binding_changes": {"blocked": [{"flow": "F", "target": "Lookup", "messages": ["HTTP 403 Forbidden"]}]}},
         "Service binding live-state read failed; refusing to apply runtime 'A': F / Lookup: HTTP 403 Forbidden"),
        ({"root_parameter_context_changes": {"blocked": [{"parameter": "Driver", "name": "driver.jar",
                                                          "messages": ["HTTP 403 Forbidden"]}]}},
         "Root parameter context live-state read failed"),
    ],
)
def test_unreadable_live_state_refuses_before_connecting(orchestrate, changes, error):
    load, calls, _ = orchestrate
    module = load()

    with pytest.raises(RuntimeError, match=error):
        module.apply_runtime_modification({**_modification(_rt("A")), **changes}, {})
    assert calls == []


class _LeakyDeleteError(Exception):
    def __str__(self):
        return "HTTP response headers: Set-Cookie: secret\nHTTP response body: sensitive"


def test_runtime_delete_removes_nifi_objects_in_session_and_sanitizes_failures(orchestrate, capsys):
    load, calls, _ = orchestrate
    module = load()
    module.remove_runtime_nifi = lambda rt, url: (_ for _ in ()).throw(_LeakyDeleteError())

    errors = []
    module.apply_deployment_deletes([{
        "name": "D", "runtimes_to_delete": [_rt("A", flows=[{"name": "F"}]), _rt("B", flows=[{"name": "G"}])],
    }], {}, errors)

    out = capsys.readouterr().out
    assert errors == ["Runtime A delete failed: _LeakyDeleteError", "Runtime B delete failed: _LeakyDeleteError"]
    assert calls.count(("disconnect",)) == 2
    assert "Set-Cookie" not in out and "sensitive" not in out and "traceback" not in out.lower()


def test_modified_deployment_runtime_delete_uses_the_runtime_session(orchestrate):
    load, calls, nipyapi = orchestrate
    module = load()
    module.describe_runtime = lambda *args, **kwargs: {"name": "A"}

    module.apply_deployment_modifications([{
        "name": "D", "runtime_changes": {"created": [], "modified": [], "deleted": [_rt("A")]},
    }], {}, [])

    assert [c for c in calls if c[0] == "remove"] == [("remove", "A", "https://a.invalid/nifi-api")]
    assert nipyapi.config.nifi_config.host is None


def _record_teardown(module, calls):
    module.describe_runtime = lambda *args, **kwargs: {"name": "R"}
    module._delete_connectors = lambda connectors, *args: calls.append(("connectors_deleted",))
    module.delete_runtime = lambda name, *args, **kwargs: calls.append(("runtime_deleted", name))
    module.delete_runtime_eai = lambda name, *args, **kwargs: calls.append(("eai_deleted", name))
    module.delete_deployment = lambda name, **kwargs: calls.append(("deployment_deleted", name))


def _som_rt(name):
    return {"name": name, "database": "DB", "schema": "S"}


def test_deployment_delete_tears_down_runtimes_before_the_deployment(orchestrate):
    load, calls, _ = orchestrate
    module = load()
    _record_teardown(module, calls)
    errors = []

    module.apply_deployment_deletes([{"name": "D", "runtimes_to_delete": [_som_rt("A"), _som_rt("B")]}], {"role": "r"}, errors)

    assert errors == []
    assert calls == [
        ("connectors_deleted",), ("runtime_deleted", "A"), ("eai_deleted", "A"),
        ("connectors_deleted",), ("runtime_deleted", "B"), ("eai_deleted", "B"),
        ("deployment_deleted", "D"),
    ]


def test_deployment_is_kept_when_a_runtime_delete_fails(orchestrate):
    load, calls, _ = orchestrate
    module = load()
    _record_teardown(module, calls)
    module.delete_runtime = lambda *args, **kwargs: (_ for _ in ()).throw(RuntimeError("boom"))
    errors = []

    module.apply_deployment_deletes([{"name": "D", "runtimes_to_delete": [_som_rt("A")]}], {"role": "r"}, errors)

    assert errors == ["Runtime A delete failed: boom", "Deployment D not deleted: a runtime delete failed"]
    assert ("deployment_deleted", "D") not in calls


def test_runtime_removed_from_a_listed_deployment_uses_the_same_teardown(orchestrate):
    load, calls, _ = orchestrate
    module = load()
    torn_down = []
    module.teardown_runtime = lambda rt, conn, errors: torn_down.append(rt["name"]) or True

    module.apply_deployment_modifications([{
        "name": "D", "runtime_changes": {"created": [], "modified": [], "deleted": [_som_rt("A")]},
    }], {"role": "r"}, [])
    module.apply_deployment_deletes([{"name": "E", "runtimes_to_delete": [_som_rt("B")]}], {"role": "r"}, [])

    assert torn_down == ["A", "B"]
