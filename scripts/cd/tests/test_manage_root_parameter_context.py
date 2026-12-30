#!/usr/bin/env python3
# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""NiFi Hub's mapping of root and flow parameter specs into nipyapi.

nipyapi owns planning (routing, CREATE/UPDATE/BIND/UNCHANGED, sensitivity) and
asset reuse; its own suite tests them. These tests record what NiFi Hub passes
to nipyapi and return canned results, and keep NiFi Hub's own refusals.
"""

import inspect
import types

import nipyapi as _real_nipyapi
import pytest


def _ns(**attrs):
    return types.SimpleNamespace(**attrs)


def _param(name, value=None, sensitive=False, refs=0):
    refs = [_ns(id=f"a{i}", name=f"f{i}") for i in range(refs)]
    return _ns(parameter=_ns(name=name, value=value, sensitive=sensitive, referenced_assets=refs))


def _changed_plan(_args):
    return {"errors": [], "warnings": [], "entries": [{"action": "UPDATE", "detail": "canned"}], "changes": {}}


class _Recorder:
    """Records each nipyapi call, by argument name, and returns a canned result."""

    def __init__(self, fake_nipyapi, live_parameters=(), bound="pc-root", ownership=None, plan=_changed_plan):
        self.calls = []
        context = _ns(id="ctx", component=_ns(name="Live", parameters=list(live_parameters)))
        results = {
            "canvas.get_root_pg_id": lambda a: "root",
            "canvas.get_process_group": lambda a: _ns(component=_ns(parameter_context=_ns(id="pc-flow"))),
            "parameters.get_process_group_parameter_context": lambda a: _ns(id=bound) if bound else None,
            "parameters.ensure_parameter_context": lambda a: _ns(id="pc-new"),
            "parameters.assign_context_to_process_group": lambda a: None,
            "parameters.get_parameter_context": lambda a: context,
            "parameters.set_inherited_parameter_contexts": lambda a: None,
            "parameters.get_parameter_ownership_map": lambda a: ownership or {},
            "parameters.plan_parameter_changes": plan,
            "parameters.apply_parameter_changes": lambda a: ["ctx"],
            "ci.upload_asset": lambda a: {
                "asset_id": "asset-1", "asset_name": a["filename"], "context_id": a["context_id"],
                "context_name": "Owner", "uploaded": "true",
            },
        }
        for path, result in results.items():
            namespace, function = path.split(".")
            setattr(getattr(fake_nipyapi, namespace), function, self._record(path, result))

    def _record(self, path, result):
        namespace, function = path.split(".")
        signature = inspect.signature(getattr(getattr(_real_nipyapi, namespace), function))

        def call(*args, **kwargs):
            arguments = dict(signature.bind(*args, **kwargs).arguments)
            self.calls.append((path, arguments))
            return result(arguments)

        return call

    def names(self):
        return [path for path, _ in self.calls]

    def args(self, path):
        matches = [arguments for name, arguments in self.calls if name == path]
        assert len(matches) == 1, f"{path} called {len(matches)} times"
        return matches[0]

    def writes(self):
        return [n for n in self.names() if n.split(".")[1] in _WRITES]


_WRITES = {
    "ensure_parameter_context", "assign_context_to_process_group", "set_inherited_parameter_contexts",
    "upload_asset", "apply_parameter_changes",
}


@pytest.fixture
def root_module(import_cd_module):
    return import_cd_module("manage_root_parameter_context")


@pytest.fixture
def params_module(import_cd_module):
    return import_cd_module("manage_parameters")


def _asset_spec(name="driver.jar", url="https://example.invalid/driver.jar", parameter="Database Driver"):
    return {"name": name, "url": url, "parameter": parameter}


# Root context selection: an unbound root gets "Root Parameter Context" ensured and attached.
def test_unbound_root_ensures_and_attaches_root_parameter_context(fake_nipyapi, root_module):
    rec = _Recorder(fake_nipyapi, bound=None)

    root_module.reconcile_root_parameter_context({"assets": [_asset_spec()]})

    assert rec.args("parameters.ensure_parameter_context") == {"name": "Root Parameter Context"}
    assert rec.args("parameters.assign_context_to_process_group") == {
        "pg": "root", "context_id": "pc-new", "identifier_type": "id",
    }
    assert rec.args("ci.upload_asset") == {
        "context_id": "pc-new", "url": "https://example.invalid/driver.jar", "filename": "driver.jar",
    }
    assert rec.args("parameters.plan_parameter_changes") == {
        "context_id": "pc-new", "target_values": {"Database Driver": {"id": "asset-1", "name": "driver.jar"}},
    }


# Root context selection: a root that already has a context uses it; nothing is created or attached.
def test_bound_root_context_is_used_and_not_replaced(fake_nipyapi, root_module):
    rec = _Recorder(fake_nipyapi, bound="pc-bound")

    root_module.reconcile_root_parameter_context({"parameters": {"Timeout": "30 sec"}})

    assert "parameters.ensure_parameter_context" not in rec.names()
    assert "parameters.assign_context_to_process_group" not in rec.names()
    assert rec.args("parameters.plan_parameter_changes")["context_id"] == "pc-bound"


# _check_existing: an asset target whose live form the spec cannot own is refused before any write.
@pytest.mark.parametrize(
    ("live", "pattern"),
    [
        (_param("Database Driver", sensitive=True), "is sensitive"),
        (_param("Database Driver", value="/tmp/driver.jar"), "has a literal value"),
        (_param("Database Driver", refs=2), "multiple assets"),
    ],
)
def test_incompatible_asset_parameter_is_refused_before_upload(fake_nipyapi, root_module, live, pattern):
    rec = _Recorder(fake_nipyapi, live_parameters=[live])

    with pytest.raises(RuntimeError, match=pattern):
        root_module.reconcile_root_parameter_context({"assets": [_asset_spec()]})

    assert rec.writes() == []
    assert "parameters.plan_parameter_changes" not in rec.names()


# _check_existing: a direct parameter that is sensitive or asset-bound in NiFi is refused before any write.
@pytest.mark.parametrize(
    ("live", "pattern"),
    [
        (_param("Shared Query Timeout", value="30 sec", sensitive=True), "is sensitive and cannot be managed directly"),
        (_param("Shared Query Timeout", refs=1), "references assets and cannot be managed directly"),
    ],
)
def test_sensitive_or_asset_bound_direct_parameter_is_refused_before_write(fake_nipyapi, root_module, live, pattern):
    rec = _Recorder(fake_nipyapi, live_parameters=[live])

    with pytest.raises(RuntimeError, match=pattern):
        root_module.reconcile_root_parameter_context({"parameters": {"Shared Query Timeout": "45 sec"}})

    assert rec.writes() == []


# Spec rules owned by environment_config, shared by the root and flow interfaces.
@pytest.mark.parametrize(
    ("assets", "parameters", "expected"),
    [
        ([_asset_spec("driver.jar", parameter="P1"), _asset_spec("driver.jar", parameter="P2")], {},
         ["Duplicate asset names declared: driver.jar"]),
        ([_asset_spec("a.jar", parameter="P1"), _asset_spec("b.jar", parameter="P1")], {},
         ["Multiple assets declared for the same parameter: P1"]),
        ([_asset_spec(parameter="P1")], {"P1": "value"}, ["Parameters cannot also be asset targets: P1"]),
        ([_asset_spec(parameter="P1")], {"P2": "value"}, []),
    ],
)
def test_asset_spec_problems(import_cd_module, assets, parameters, expected):
    config = import_cd_module("environment_config")

    assert config.asset_spec_problems(assets, parameters) == expected
    assert config.root_parameter_context_problems({"assets": assets, "parameters": parameters}) == expected


# Spec problems fail the root interface before NiFi is touched.
def test_root_spec_problems_fail_before_any_nifi_call(fake_nipyapi, root_module):
    rec = _Recorder(fake_nipyapi)

    with pytest.raises(RuntimeError, match="cannot also be asset targets: P1"):
        root_module.reconcile_root_parameter_context(
            {"parameters": {"P1": "value"}, "assets": [_asset_spec(parameter="P1")]}
        )

    assert rec.calls == []


# Spec problems fail the flow interface before any write.
def test_flow_spec_problems_fail_before_any_write(fake_nipyapi, params_module):
    rec = _Recorder(fake_nipyapi)

    with pytest.raises(RuntimeError, match="cannot also be asset targets: Database Driver"):
        params_module.reconcile_flow_parameter_state(
            "flow-pg", "Example Flow", parameters={"Database Driver": "x"}, assets=[_asset_spec()]
        )

    assert rec.writes() == []


# Inheritance: provider names are selected by re.fullmatch and appended by name, skipping unchanged.
def test_provider_contexts_are_selected_by_fullmatch_and_appended(fake_nipyapi, root_module):
    rec = _Recorder(fake_nipyapi)

    root_module.reconcile_root_parameter_context(
        {"provided_parameter_contexts": ".*POSTGRES|Base"},
        provider_context_names=["Base", "XBase", "Provider POSTGRES", "Provider POSTGRES_OLD"],
    )

    call = rec.args("parameters.set_inherited_parameter_contexts")
    assert call["inherited"] == ["Base", "Provider POSTGRES"]
    assert (call["mode"], call["greedy"], call["identifier_type"], call["skip_unchanged"]) == (
        "append", False, "name", True,
    )


# Inheritance: a pattern that matches nothing is not an error and adds nothing.
def test_unmatched_provider_pattern_adds_nothing_and_continues(fake_nipyapi, root_module):
    rec = _Recorder(fake_nipyapi)

    root_module.reconcile_root_parameter_context(
        {"provided_parameter_contexts": "NO_MATCH.*", "parameters": {"Timeout": "30 sec"}},
        provider_context_names=["Provider POSTGRES"],
    )

    assert rec.args("parameters.set_inherited_parameter_contexts")["inherited"] == []
    assert "parameters.apply_parameter_changes" in rec.names()


# Direct parameters go to target_values; a None value survives resolve_value to clear the parameter.
def test_direct_parameters_map_to_target_values_with_none_kept(fake_nipyapi, root_module):
    rec = _Recorder(fake_nipyapi)

    root_module.reconcile_root_parameter_context({"parameters": {"Change": "new", "Clear": None}})

    assert rec.args("parameters.plan_parameter_changes") == {
        "context_id": "pc-root", "target_values": {"Change": "new", "Clear": None},
    }


# Direct parameters resolve ${{ vars.NAME }} from the GitHub Environment before planning.
def test_direct_parameters_resolve_github_vars(fake_nipyapi, root_module, monkeypatch):
    rec = _Recorder(fake_nipyapi)
    monkeypatch.setenv("GH_VARS_JSON", '{"QUERY_TIMEOUT":"45 sec"}')

    root_module.reconcile_root_parameter_context(
        {"parameters": {"Shared Query Timeout": "${{ vars.QUERY_TIMEOUT }}"}}
    )

    assert rec.args("parameters.plan_parameter_changes")["target_values"] == {"Shared Query Timeout": "45 sec"}


# Root parameters are non-sensitive, so a ${{ secrets }} reference is refused before NiFi is touched.
def test_github_secret_refs_in_direct_parameters_are_refused(fake_nipyapi, root_module):
    rec = _Recorder(fake_nipyapi)

    with pytest.raises(
        RuntimeError,
        match="root_parameter_context.parameters are stored as non-sensitive NiFi parameters; use a provided parameter context for secrets",
    ):
        root_module.reconcile_root_parameter_context(
            {"parameters": {"Shared Query Timeout": "${{ secrets.QUERY_TIMEOUT }}"}}
        )

    assert rec.calls == []


# Order: inherit first (so planning sees inherited ownership), then upload, then plan, then apply.
def test_root_reconcile_inherits_then_uploads_then_plans_then_applies(fake_nipyapi, root_module):
    rec = _Recorder(fake_nipyapi)

    root_module.reconcile_root_parameter_context(
        {
            "provided_parameter_contexts": ".*POSTGRES",
            "parameters": {"Shared Query Timeout": "30 sec"},
            "assets": [_asset_spec()],
        },
        provider_context_names=["Provider POSTGRES"],
    )

    steps = [n for n in rec.names() if n in (
        "parameters.set_inherited_parameter_contexts", "ci.upload_asset",
        "parameters.plan_parameter_changes", "parameters.apply_parameter_changes",
    )]
    assert steps == [
        "parameters.set_inherited_parameter_contexts", "ci.upload_asset",
        "parameters.plan_parameter_changes", "parameters.apply_parameter_changes",
    ]


# An absent spec means NiFi Hub does not manage the root context.
def test_absent_root_spec_is_noop(fake_nipyapi, root_module):
    rec = _Recorder(fake_nipyapi)

    root_module.reconcile_root_parameter_context({})
    root_module.reconcile_root_parameter_context(None)

    assert rec.calls == []


_FLOW_OWNERSHIP = {"Database Driver": {"context_id": "pc-shared"}, "Host": {"context_id": "pc-shared"}}


# Flow assets upload to the context that owns the parameter, and the binding goes to owner_values.
def test_flow_asset_uploads_to_owner_context_and_binds_as_owner_value(fake_nipyapi, params_module):
    rec = _Recorder(fake_nipyapi, ownership=_FLOW_OWNERSHIP)

    params_module.reconcile_flow_parameter_state("flow-pg", "Example Flow", assets=[_asset_spec()])

    assert rec.args("ci.upload_asset")["context_id"] == "pc-shared"
    assert rec.args("parameters.plan_parameter_changes") == {
        "context_id": "pc-flow",
        "owner_values": {"Database Driver": {"id": "asset-1", "name": "driver.jar"}},
        "target_values": {},
    }


# Flow mapping: parameters and asset bindings go to owner_values, overrides to target_values.
def test_flow_parameters_and_bindings_are_owner_values_and_overrides_are_target_values(fake_nipyapi, params_module):
    rec = _Recorder(fake_nipyapi, ownership=_FLOW_OWNERSHIP)

    params_module.reconcile_flow_parameter_state(
        "flow-pg",
        "Example Flow",
        parameters={"Host": "new"},
        overrides={"Port": "6543"},
        assets=[_asset_spec()],
    )

    assert rec.args("parameters.plan_parameter_changes") == {
        "context_id": "pc-flow",
        "owner_values": {"Host": "new", "Database Driver": {"id": "asset-1", "name": "driver.jar"}},
        "target_values": {"Port": "6543"},
    }


# apply_parameter_plan: plan errors fail the flow and nothing is applied.
def test_flow_plan_errors_fail_without_applying(fake_nipyapi, params_module):
    plan = {"errors": ["Parameter 'Missing' not found"], "warnings": [], "entries": [], "changes": {}}
    rec = _Recorder(fake_nipyapi, ownership=_FLOW_OWNERSHIP, plan=lambda a: plan)

    with pytest.raises(RuntimeError, match=r"^\[params\] flow 'Example Flow': Parameter 'Missing' not found$"):
        params_module.reconcile_flow_parameter_state("flow-pg", "Example Flow", parameters={"Missing": "x"})

    assert "parameters.apply_parameter_changes" not in rec.names()


# An asset whose parameter no context defines fails before anything is uploaded.
def test_flow_unknown_asset_parameter_fails_before_upload(fake_nipyapi, params_module):
    rec = _Recorder(fake_nipyapi, ownership={"Host": {"context_id": "pc-shared"}})

    with pytest.raises(RuntimeError, match="asset parameters not found in any context: Database Driver"):
        params_module.reconcile_flow_parameter_state("flow-pg", "Example Flow", assets=[_asset_spec()])

    assert rec.writes() == []
