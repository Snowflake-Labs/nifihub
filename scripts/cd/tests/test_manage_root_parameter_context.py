#!/usr/bin/env python3
# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""NiFi Hub's mapping of root and flow parameter specs into nipyapi.

nipyapi owns planning (routing, CREATE/UPDATE/BIND/UNCHANGED, sensitivity),
inheritance and asset reuse; its own suite tests them. These tests record what
NiFi Hub passes to nipyapi and return canned results, and keep NiFi Hub's own
refusals and reporting.
"""

import inspect
import types

import nipyapi as _real_nipyapi
import pytest

from conftest import HeaderBodyOnlyError


def _ns(**attrs):
    return types.SimpleNamespace(**attrs)


def _param(name, value=None, sensitive=False, refs=0):
    refs = [_ns(id=f"a{i}", name=f"f{i}") for i in range(refs)]
    return _ns(parameter=_ns(name=name, value=value, sensitive=sensitive, referenced_assets=refs))


def _applied(args):
    plan = [{"action": "UPDATE", "detail": "canned"}] if args.get("parameters") or args.get("overrides") else []
    return {
        "context_name": "Live", "inherited_added": [], "assets": [], "plan": plan, "contexts_modified": "1",
    }


class _Recorder:
    """Records each nipyapi call, by argument name, and returns a canned result."""

    def __init__(self, fake_nipyapi, live_parameters=(), bound="pc-root", applied=_applied):
        self.calls = []
        context = _ns(id="ctx", component=_ns(name="Live", parameters=list(live_parameters)))
        results = {
            "canvas.get_root_pg_id": lambda a: "root",
            "canvas.get_process_group": lambda a: _ns(component=_ns(parameter_context=_ns(id="pc-flow"))),
            "parameters.get_process_group_parameter_context": lambda a: _ns(id=bound) if bound else None,
            "parameters.ensure_parameter_context": lambda a: _ns(id="pc-new"),
            "parameters.assign_context_to_process_group": lambda a: None,
            "parameters.get_parameter_context": lambda a: context,
            "ci.apply_parameters": applied,
            "ci.upload_asset": lambda a: {
                "asset_id": "asset-1", "asset_name": a["filename"], "context_id": a["context_id"],
                "context_name": "Owner", "uploaded": "true", "parameter_updated": "true",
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
            return result(arguments) if callable(result) else result

        return call

    def names(self):
        return [path for path, _ in self.calls]

    def args(self, path):
        matches = self.all_args(path)
        assert len(matches) == 1, f"{path} called {len(matches)} times"
        return matches[0]

    def all_args(self, path):
        return [arguments for name, arguments in self.calls if name == path]

    def writes(self):
        return [n for n in self.names() if n.split(".")[1] in _WRITES]


_WRITES = {"ensure_parameter_context", "assign_context_to_process_group", "upload_asset", "apply_parameters"}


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
        "param_name": "Database Driver",
    }
    assert "ci.apply_parameters" not in rec.names()


# Root context selection: a root that already has a context uses it; nothing is created or attached.
def test_bound_root_context_is_used_and_not_replaced(fake_nipyapi, root_module):
    rec = _Recorder(fake_nipyapi, bound="pc-bound")

    root_module.reconcile_root_parameter_context({"parameters": {"Timeout": "30 sec"}})

    assert "parameters.ensure_parameter_context" not in rec.names()
    assert "parameters.assign_context_to_process_group" not in rec.names()
    assert rec.args("ci.apply_parameters")["context_id"] == "pc-bound"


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


# Inheritance: provider names are selected by re.fullmatch and passed to nipyapi as inherited contexts.
def test_provider_contexts_are_selected_by_fullmatch_and_inherited(fake_nipyapi, root_module):
    rec = _Recorder(fake_nipyapi)

    root_module.reconcile_root_parameter_context(
        {"provided_parameter_contexts": ".*POSTGRES|Base"},
        provider_context_names=["Base", "XBase", "Provider POSTGRES", "Provider POSTGRES_OLD"],
    )

    assert rec.args("ci.apply_parameters") == {
        "context_id": "pc-root", "inherited_contexts": ["Base", "Provider POSTGRES"],
    }


# Inheritance: a pattern that matches nothing is not an error and adds nothing.
def test_unmatched_provider_pattern_adds_nothing_and_continues(fake_nipyapi, root_module):
    rec = _Recorder(fake_nipyapi)

    root_module.reconcile_root_parameter_context(
        {"provided_parameter_contexts": "NO_MATCH.*", "parameters": {"Timeout": "30 sec"}},
        provider_context_names=["Provider POSTGRES"],
    )

    assert rec.args("ci.apply_parameters") == {"context_id": "pc-root", "overrides": {"Timeout": "30 sec"}}


# Direct root parameters are overrides in the root context; a None value survives resolve_value to clear it.
def test_direct_parameters_map_to_overrides_with_none_kept(fake_nipyapi, root_module):
    rec = _Recorder(fake_nipyapi)

    root_module.reconcile_root_parameter_context({"parameters": {"Change": "new", "Clear": None}})

    assert rec.args("ci.apply_parameters") == {
        "context_id": "pc-root", "overrides": {"Change": "new", "Clear": None},
    }


# Direct parameters resolve ${{ vars.NAME }} from the GitHub Environment before planning.
def test_direct_parameters_resolve_github_vars(fake_nipyapi, root_module, monkeypatch):
    rec = _Recorder(fake_nipyapi)
    monkeypatch.setenv("GH_VARS_JSON", '{"QUERY_TIMEOUT":"45 sec"}')

    root_module.reconcile_root_parameter_context(
        {"parameters": {"Shared Query Timeout": "${{ vars.QUERY_TIMEOUT }}"}}
    )

    assert rec.args("ci.apply_parameters")["overrides"] == {"Shared Query Timeout": "45 sec"}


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


# Order: inherit first (so asset binding sees inherited ownership), then upload and bind, then values.
def test_root_reconcile_inherits_then_uploads_then_applies_values(fake_nipyapi, root_module):
    rec = _Recorder(fake_nipyapi)

    root_module.reconcile_root_parameter_context(
        {
            "provided_parameter_contexts": ".*POSTGRES",
            "parameters": {"Shared Query Timeout": "30 sec"},
            "assets": [_asset_spec()],
        },
        provider_context_names=["Provider POSTGRES"],
    )

    steps = [(n, sorted(a)) for n, a in rec.calls if n in ("ci.apply_parameters", "ci.upload_asset")]
    assert steps == [
        ("ci.apply_parameters", ["context_id", "inherited_contexts"]),
        ("ci.upload_asset", ["context_id", "filename", "param_name", "url"]),
        ("ci.apply_parameters", ["context_id", "overrides"]),
    ]


# Root plan errors fail the apply with nipyapi's errors.
def test_root_plan_errors_fail(fake_nipyapi, root_module):
    _Recorder(fake_nipyapi, applied={"errors": "Parameter 'X' is sensitive"})

    with pytest.raises(RuntimeError, match=r"^\[params\] root parameter context: Parameter 'X' is sensitive$"):
        root_module.reconcile_root_parameter_context({"parameters": {"X": "v"}})


# Root asset failures are reported without the exception's headers or body.
def test_root_asset_failure_is_reported_safely(fake_nipyapi, root_module):
    rec = _Recorder(fake_nipyapi)

    def fail(**kwargs):
        raise HeaderBodyOnlyError()

    fake_nipyapi.ci.upload_asset = fail

    with pytest.raises(RuntimeError) as exc:
        root_module.reconcile_root_parameter_context({"assets": [_asset_spec()], "parameters": {"T": "1"}})

    assert str(exc.value) == "[assets] Asset 'driver.jar': HeaderBodyOnlyError"
    assert "ci.apply_parameters" not in rec.names()


# An absent spec means NiFi Hub does not manage the root context.
def test_absent_root_spec_is_noop(fake_nipyapi, root_module):
    rec = _Recorder(fake_nipyapi)

    root_module.reconcile_root_parameter_context({})
    root_module.reconcile_root_parameter_context(None)

    assert rec.calls == []


# Flow mapping: one apply_parameters call with resolved parameters, overrides, assets and inheritance.
def test_flow_maps_spec_into_one_apply_parameters_call(fake_nipyapi, params_module, monkeypatch):
    rec = _Recorder(fake_nipyapi)
    monkeypatch.setenv("GH_VARS_JSON", '{"HOST":"db.example"}')

    params_module.reconcile_flow_parameter_state(
        "flow-pg",
        "Example Flow",
        parameters={"Host": "${{ vars.HOST }}", "Clear": None},
        overrides={"Port": "6543"},
        assets=[{**_asset_spec(), "extra": "ignored"}],
        inherit=["Provider POSTGRES"],
    )

    assert rec.args("ci.apply_parameters") == {
        "process_group_id": "flow-pg",
        "parameters": {"Host": "db.example", "Clear": None},
        "overrides": {"Port": "6543"},
        "assets": [_asset_spec()],
        "inherited_contexts": ["Provider POSTGRES"],
    }


# Flow reporting: inheritance, assets, warnings, changed entries and the summary are logged.
def test_flow_logs_result(fake_nipyapi, params_module, capsys):
    result = {
        "context_name": "Flow Ctx", "inherited_added": ["Provider POSTGRES"],
        "assets": [{"name": "driver.jar", "context": "Shared", "uploaded": "false"}],
        "warnings": "w1 | w2",
        "plan": [
            {"action": "UPDATE", "detail": "Host in Shared"},
            {"action": "UNCHANGED", "detail": "Port in Flow Ctx"},
        ],
        "contexts_modified": "1",
    }
    _Recorder(fake_nipyapi, applied=result)

    params_module.reconcile_flow_parameter_state("flow-pg", "Example Flow", parameters={"Host": "h"})

    assert capsys.readouterr().out.splitlines() == [
        "[params] Inherited contexts of 'Flow Ctx' now include ['Provider POSTGRES']",
        "[assets] Using existing asset 'driver.jar' in 'Shared'",
        "[params] WARNING: w1",
        "[params] WARNING: w2",
        "[params]   update: Host in Shared",
        "[params] flow 'Example Flow': 1 change(s) in 1 context(s)",
    ]


# Flow reporting: a plan with no changes says so.
def test_flow_unchanged_plan_reports_up_to_date(fake_nipyapi, params_module, capsys):
    result = {"context_name": "F", "inherited_added": [], "assets": [], "contexts_modified": "0",
              "plan": [{"action": "UNCHANGED", "detail": "Host"}]}
    _Recorder(fake_nipyapi, applied=result)

    params_module.reconcile_flow_parameter_state("flow-pg", "Example Flow", parameters={"Host": "h"})

    assert capsys.readouterr().out == "[params] flow 'Example Flow': all parameters up-to-date\n"


# Flow plan errors, such as an undefined parameter or asset parameter, fail the flow with nipyapi's errors.
def test_flow_plan_errors_fail(fake_nipyapi, params_module):
    errors = "Asset parameter 'Database Driver' is not defined in F or the contexts it inherits"
    _Recorder(fake_nipyapi, applied={"errors": errors})

    with pytest.raises(RuntimeError, match=rf"^\[params\] flow 'Example Flow': {errors}$"):
        params_module.reconcile_flow_parameter_state("flow-pg", "Example Flow", assets=[_asset_spec()])


# Flow exceptions from nipyapi are reported without headers or body.
def test_flow_exception_is_reported_safely(fake_nipyapi, params_module):
    def fail(a):
        raise HeaderBodyOnlyError()

    _Recorder(fake_nipyapi, applied=fail)

    with pytest.raises(RuntimeError) as exc:
        params_module.reconcile_flow_parameter_state("flow-pg", "Example Flow", inherit=["Missing"])

    assert str(exc.value) == "[params] flow 'Example Flow': HeaderBodyOnlyError"


# A flow with nothing declared is not touched; a flow without a parameter context fails before any write.
def test_flow_early_returns_and_missing_context(fake_nipyapi, params_module):
    rec = _Recorder(fake_nipyapi)

    params_module.reconcile_flow_parameter_state("flow-pg", "Example Flow")
    assert rec.calls == []

    fake_nipyapi.canvas.get_process_group = lambda *a, **k: _ns(component=_ns(parameter_context=None))
    with pytest.raises(RuntimeError, match="has no parameter context"):
        params_module.reconcile_flow_parameter_state("flow-pg", "Example Flow", parameters={"Host": "h"})
    assert rec.writes() == []
