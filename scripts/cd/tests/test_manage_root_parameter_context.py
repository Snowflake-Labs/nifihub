#!/usr/bin/env python3
# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

import copy
import types
from collections import defaultdict

import pytest


def _parameter(name, value=None, sensitive=False, refs=None, description=None):
    return types.SimpleNamespace(
        name=name,
        value=value,
        sensitive=sensitive,
        description=description,
        referenced_assets=list(refs or []),
    )


def _parameter_entity(parameter):
    return types.SimpleNamespace(parameter=parameter)


def _asset_ref(asset_id, name):
    return types.SimpleNamespace(id=asset_id, name=name)


def _asset(asset_id, name, missing_content=False):
    return types.SimpleNamespace(id=asset_id, name=name, missing_content=missing_content)


def _asset_entity(asset):
    return types.SimpleNamespace(asset=asset)


def _parameter_context(context_id, name, parameters=None, inherited=None, revision_version=0):
    return types.SimpleNamespace(
        id=context_id,
        component=types.SimpleNamespace(
            id=context_id,
            name=name,
            parameters=[_parameter_entity(parameter) for parameter in (parameters or [])],
            inherited_parameter_contexts=list(inherited or []),
        ),
        revision=types.SimpleNamespace(version=revision_version),
    )


def _parameter_context_ref(context_id, name):
    return types.SimpleNamespace(id=context_id, component=types.SimpleNamespace(id=context_id, name=name))


def _process_group(group_id, name="root", context_ref=None, revision_version=0):
    return types.SimpleNamespace(
        id=group_id,
        component=types.SimpleNamespace(id=group_id, name=name, parameter_context=context_ref),
        revision=types.SimpleNamespace(version=revision_version),
    )


_NOT_PROVIDED = object()


def _fake_prepare_parameter(name, value=_NOT_PROVIDED, description=None, sensitive=False):
    """Mirror nipyapi.parameters.prepare_parameter: None clears, omitted leaves the value."""
    parameter = types.SimpleNamespace(name=name, description=description, sensitive=sensitive)
    if value is None:
        parameter.value = None
        parameter.value_removed = True
    elif value is not _NOT_PROVIDED:
        parameter.value = value
    return _parameter_entity(parameter)


def _fake_prepare_parameter_with_asset(name, asset_id=None, asset_name=None, description=None, assets=None):
    refs = [_asset_ref(asset_id, asset_name)] if asset_id else [_asset_ref(a["id"], a["name"]) for a in (assets or [])]
    return _parameter_entity(types.SimpleNamespace(name=name, description=description, referenced_assets=refs))


class _Harness:
    def __init__(self):
        self.root_pg = _process_group("root")
        self.process_groups = {"root": self.root_pg}
        self.parameter_contexts = {}
        self.assets_by_context = defaultdict(dict)
        self.created_parameter_contexts = []
        self.update_process_group_calls = []
        self.create_asset_calls = []
        self.submit_bodies = []
        self.next_asset_id = 1
        self.events = []
        self.download = lambda _url: pytest.fail("download should not run")

    def install(self, fake_nipyapi):
        fake_nipyapi.canvas.get_process_group = self.get_process_group
        fake_nipyapi.canvas.get_root_pg_id = lambda: "root"
        fake_nipyapi.ci = types.SimpleNamespace(upload_asset=self.ci_upload_asset)
        fake_nipyapi.parameters = types.SimpleNamespace(
            get_parameter_context=self.get_parameter_context,
            create_parameter_context=self.create_parameter_context,
            assign_context_to_process_group=self.assign_context_to_process_group,
            update_parameter_context=self.update_parameter_context,
            set_inherited_parameter_contexts=self.set_inherited_parameter_contexts,
            get_parameter_ownership_map=self.get_parameter_ownership_map,
            plan_parameter_changes=self.plan_parameter_changes,
            apply_parameter_changes=self.apply_parameter_changes,
        )

    def get_process_group(self, identifier, identifier_type="name", **_kwargs):
        assert identifier_type == "id"
        return copy.deepcopy(self.process_groups[identifier])

    def get_parameter_context(self, identifier, identifier_type="name", greedy=True):
        if identifier_type == "id":
            return copy.deepcopy(self.parameter_contexts[identifier])
        assert greedy is False
        matches = [copy.deepcopy(pc) for pc in self.parameter_contexts.values() if pc.component.name == identifier]
        if not matches:
            return None
        return matches[0] if len(matches) == 1 else matches

    def create_parameter_context(self, name, description=None, parameters=None, inherited_contexts=None):
        context_id = f"pc-{len(self.parameter_contexts) + 1}"
        context = _parameter_context(context_id, name, revision_version=0)
        self.parameter_contexts[context_id] = context
        self.created_parameter_contexts.append(name)
        self.events.append(f"create-context:{name}")
        return copy.deepcopy(context)

    def assign_context_to_process_group(self, pg, context_id, cascade=False, greedy=True, identifier_type="auto"):
        self.events.append("attach-context")
        self.update_process_group_calls.append({"id": pg.id, "context_id": context_id})
        current = self.process_groups[pg.id]
        context = self.parameter_contexts[context_id]
        updated = _process_group(
            pg.id,
            name=current.component.name,
            context_ref=_parameter_context_ref(context_id, context.component.name),
            revision_version=current.revision.version + 1,
        )
        self.process_groups[pg.id] = updated
        self.root_pg = updated
        return copy.deepcopy(updated)

    def update_parameter_context(self, context):
        return self._submit(context.id, context.component)

    def set_inherited_parameter_contexts(self, context, names, mode="replace", greedy=True, identifier_type="auto"):
        assert (mode, greedy, identifier_type) == ("append", False, "name")
        by_name = {pc.component.name: pc for pc in self.parameter_contexts.values()}
        current = self.parameter_contexts[context.id]
        references = list(current.component.inherited_parameter_contexts or []) + [
            _parameter_context_ref(by_name[name].id, name) for name in names
        ]
        component = types.SimpleNamespace(
            id=context.id, name=current.component.name, parameters=[], inherited_parameter_contexts=references,
        )
        return self._submit(context.id, component)

    def ci_upload_asset(self, context_id, url, filename):
        # nipyapi.ci.upload_asset without param_name: reuse a same-named asset with content
        existing = self.assets_by_context[context_id].get(filename)
        if existing and not existing.missing_content:
            asset, uploaded = {"id": existing.id, "name": existing.name}, "false"
        else:
            asset, uploaded = self.upload_asset(context_id, file_bytes=self.download(url), filename=filename), "true"
        return {
            "asset_id": asset["id"],
            "asset_name": asset["name"],
            "context_id": context_id,
            "context_name": self.parameter_contexts[context_id].component.name,
            "uploaded": uploaded,
        }

    def get_parameter_ownership_map(self, context_id):
        # nipyapi's contract: a name is owned by the first context defining it,
        # the context itself, then inherited contexts in order.
        result = {}
        seen = set()

        def walk(cid):
            if cid in seen:
                return
            seen.add(cid)
            pc = self.parameter_contexts[cid]
            for entity in pc.component.parameters:
                param = entity.parameter
                if param.name not in result:
                    result[param.name] = {
                        "context_id": cid,
                        "context_name": pc.component.name,
                        "description": param.description,
                        "sensitive": param.sensitive,
                        "has_asset": bool(param.referenced_assets),
                        "asset_id": param.referenced_assets[0].id if param.referenced_assets else None,
                        "current_value": None if param.sensitive else param.value,
                    }
            for inherited in (pc.component.inherited_parameter_contexts or []):
                walk(inherited.id)

        walk(context_id)
        return result

    def plan_parameter_changes(self, context_id, values=None, shadow=None, assets=None, shadow_assets=None):
        # nipyapi's contract: values and assets go to the owning context, shadow and
        # shadow_assets to the context itself; matching values and bindings are skipped,
        # sensitive values always written, unknown owner-target names are errors.
        ownership = self.get_parameter_ownership_map(context_id)
        own_name = self.parameter_contexts[context_id].component.name
        plan = {"context_id": context_id, "changes": {}, "entries": [], "warnings": [], "errors": []}

        def target(name, in_self):
            owner = ownership.get(name)
            if in_self:
                return owner, context_id, own_name, owner is not None and owner["context_id"] == context_id
            if owner is None:
                plan["errors"].append(f"Parameter '{name}' not found in any context")
                return None, None, None, None
            return owner, owner["context_id"], owner["context_name"], True

        def add(name, ctx_id, ctx_name, action, entity=None):
            plan["entries"].append({"parameter": name, "context": ctx_name, "context_id": ctx_id, "action": action})
            if entity is not None:
                plan["changes"].setdefault(ctx_id, []).append(entity)

        for in_self, items in ((False, values or {}), (True, shadow or {})):
            for name, value in items.items():
                owner, ctx_id, ctx_name, exists = target(name, in_self)
                if ctx_id is None:
                    continue
                sensitive = bool(owner and owner["sensitive"])
                if exists and not sensitive and not owner["has_asset"] and owner["current_value"] == value:
                    add(name, ctx_id, ctx_name, "UNCHANGED")
                    continue
                entity = _fake_prepare_parameter(
                    name, value, description=owner["description"] if owner else None, sensitive=sensitive
                )
                add(name, ctx_id, ctx_name, "UPDATE" if exists else "CREATE", entity)
        for in_self, items in ((False, assets or {}), (True, shadow_assets or {})):
            for name, asset in items.items():
                owner, ctx_id, ctx_name, exists = target(name, in_self)
                if ctx_id is None:
                    continue
                if exists and owner["asset_id"] == asset["id"]:
                    add(name, ctx_id, ctx_name, "UNCHANGED")
                    continue
                entity = _fake_prepare_parameter_with_asset(
                    name, asset_id=asset["id"], asset_name=asset["name"], description=owner["description"] if owner else None
                )
                entity.parameter.sensitive = bool(owner and owner["sensitive"])
                add(name, ctx_id, ctx_name, "BIND" if exists else "CREATE", entity)
        return plan

    def apply_parameter_changes(self, plan):
        assert not plan["errors"]
        for ctx_id, entities in plan["changes"].items():
            current = self.parameter_contexts[ctx_id]
            self._submit(ctx_id, types.SimpleNamespace(
                id=ctx_id, name=current.component.name, parameters=entities, inherited_parameter_contexts=None,
            ))
        return list(plan["changes"])

    def list_assets(self, context_id):
        return [
            {"id": asset.id, "name": asset.name, "digest": None, "missing_content": asset.missing_content}
            for asset in self.assets_by_context[context_id].values()
        ]

    def upload_asset(self, context_id, file_path=None, file_bytes=None, filename=None):
        asset = _asset(f"asset-{self.next_asset_id}", filename, missing_content=False)
        self.next_asset_id += 1
        self.assets_by_context[context_id][asset.name] = asset
        self.create_asset_calls.append({"context_id": context_id, "filename": filename, "body": file_bytes})
        self.events.append(f"create-asset:{filename}")
        return {"id": asset.id, "name": asset.name, "digest": None}

    def _submit(self, context_id, component):
        request_id = f"req-{len(self.submit_bodies) + 1}"
        self.events.append(f"submit:{request_id}")
        body = types.SimpleNamespace(component=copy.deepcopy(component))
        self.submit_bodies.append((context_id, body))
        self._apply_parameter_context_update(context_id, body)
        return copy.deepcopy(self.parameter_contexts[context_id])

    def _apply_parameter_context_update(self, context_id, body):
        current = self.parameter_contexts[context_id]
        parameters_by_name = {entity.parameter.name: self._clone_parameter(entity.parameter) for entity in current.component.parameters}
        parameter_order = [entity.parameter.name for entity in current.component.parameters]
        for entity in body.component.parameters:
            parameter = entity.parameter
            name = parameter.name
            if self._is_delete_parameter_dto(parameter):
                parameters_by_name.pop(name, None)
                parameter_order = [existing_name for existing_name in parameter_order if existing_name != name]
                continue
            merged = parameters_by_name.get(name, _parameter(name))
            if hasattr(parameter, "sensitive"):
                merged.sensitive = getattr(parameter, "sensitive", False)
            if hasattr(parameter, "description"):
                merged.description = getattr(parameter, "description", None)
            if hasattr(parameter, "referenced_assets"):
                merged.referenced_assets = [
                    _asset_ref(ref.id, ref.name)
                    for ref in (getattr(parameter, "referenced_assets", None) or [])
                ]
            if getattr(parameter, "value_removed", False):
                merged.value = None
            elif hasattr(parameter, "value"):
                merged.value = getattr(parameter, "value", None)
            parameters_by_name[name] = merged
            if name not in parameter_order:
                parameter_order.append(name)
        updated = _parameter_context(
            context_id,
            body.component.name,
            parameters=[parameters_by_name[name] for name in parameter_order if name in parameters_by_name],
            inherited=list(body.component.inherited_parameter_contexts or current.component.inherited_parameter_contexts or []),
            revision_version=current.revision.version + 1,
        )
        self.parameter_contexts[context_id] = updated

    @staticmethod
    def _clone_parameter(parameter):
        return _parameter(
            parameter.name,
            value=getattr(parameter, "value", None),
            sensitive=getattr(parameter, "sensitive", False),
            refs=[_asset_ref(ref.id, ref.name) for ref in (getattr(parameter, "referenced_assets", None) or [])],
            description=getattr(parameter, "description", None),
        )

    @staticmethod
    def _is_delete_parameter_dto(parameter):
        return (
            hasattr(parameter, "name")
            and hasattr(parameter, "value")
            and getattr(parameter, "value", None) is None
            and not getattr(parameter, "value_removed", False)
            and not hasattr(parameter, "sensitive")
            and not hasattr(parameter, "description")
            and not hasattr(parameter, "referenced_assets")
        )


def _load_assets_module(import_cd_module):
    return import_cd_module("manage_assets", {})


def _load_parameters_module(import_cd_module):
    return import_cd_module(
        "manage_parameters",
        {"manage_assets": _load_assets_module(import_cd_module)},
    )


def _load_root_module(import_cd_module):
    root_module = import_cd_module(
        "manage_root_parameter_context",
        {
            "manage_flows": types.SimpleNamespace(configure_nifi=lambda *args, **kwargs: None),
            "manage_assets": _load_assets_module(import_cd_module),
            "manage_parameters": _load_parameters_module(import_cd_module),
        },
    )
    return root_module, None


def _asset_spec(name="driver.jar", url="https://example.invalid/driver.jar", parameter="Database Driver"):
    return {"name": name, "url": url, "parameter": parameter}


def test_reconcile_root_parameter_context_creates_context_parameter_and_binding_preserving_state(fake_nipyapi, import_cd_module, monkeypatch):
    harness = _Harness()
    harness.install(fake_nipyapi)
    module, _ = _load_root_module(import_cd_module)
    harness.download = lambda _url: b"driver-bytes"

    module.reconcile_root_parameter_context(
        {"assets": [_asset_spec()]},
        runtime_url="https://example.invalid/nifi-api",
        nifi_pat="token",
    )

    assert harness.created_parameter_contexts == ["Root Parameter Context"]
    context_id = harness.root_pg.component.parameter_context.id
    context = harness.parameter_contexts[context_id]
    direct_parameters = {entity.parameter.name: entity.parameter for entity in context.component.parameters}
    assert direct_parameters["Database Driver"].sensitive is False
    assert direct_parameters["Database Driver"].value is None
    assert [(ref.id, ref.name) for ref in direct_parameters["Database Driver"].referenced_assets] == [("asset-1", "driver.jar")]
    assert context.component.inherited_parameter_contexts == []
    assert len(harness.submit_bodies) == 1
    assert harness.create_asset_calls[0]["filename"] == "driver.jar"


def test_reconcile_root_parameter_context_uses_existing_direct_context_and_skips_healthy_bound_asset(fake_nipyapi, import_cd_module, monkeypatch):
    harness = _Harness()
    context = _parameter_context(
        "pc-1",
        "Already Attached",
        parameters=[_parameter("Database Driver", refs=[_asset_ref("asset-1", "driver.jar")])],
    )
    harness.parameter_contexts[context.id] = context
    harness.root_pg = _process_group("root", context_ref=_parameter_context_ref(context.id, context.component.name))
    harness.process_groups["root"] = harness.root_pg
    harness.assets_by_context[context.id]["driver.jar"] = _asset("asset-1", "driver.jar", missing_content=False)
    harness.install(fake_nipyapi)
    module, _ = _load_root_module(import_cd_module)

    module.reconcile_root_parameter_context(
        {"assets": [_asset_spec()]},
        runtime_url="https://example.invalid/nifi-api",
        nifi_pat="token",
    )

    assert harness.created_parameter_contexts == []
    assert harness.update_process_group_calls == []
    assert harness.create_asset_calls == []
    assert harness.submit_bodies == []


def test_reconcile_root_parameter_context_reuses_exact_name_context_and_attaches_it(fake_nipyapi, import_cd_module, monkeypatch):
    harness = _Harness()
    context = _parameter_context("pc-1", "Root Parameter Context", parameters=[_parameter("Database Driver", refs=[])])
    harness.parameter_contexts[context.id] = context
    harness.assets_by_context[context.id]["driver.jar"] = _asset("asset-1", "driver.jar", missing_content=False)
    harness.install(fake_nipyapi)
    module, _ = _load_root_module(import_cd_module)

    module.reconcile_root_parameter_context(
        {"assets": [_asset_spec()]},
        runtime_url="https://example.invalid/nifi-api",
        nifi_pat="token",
    )

    assert harness.created_parameter_contexts == []
    assert harness.update_process_group_calls == [{"id": "root", "context_id": "pc-1"}]
    parameter = {entity.parameter.name: entity.parameter for entity in harness.parameter_contexts["pc-1"].component.parameters}["Database Driver"]
    assert [(ref.id, ref.name) for ref in parameter.referenced_assets] == [("asset-1", "driver.jar")]


@pytest.mark.parametrize(
    ("parameter", "pattern"),
    [
        (_parameter("Database Driver", sensitive=True), "is sensitive"),
        (_parameter("Database Driver", value="/tmp/driver.jar"), "has a literal value"),
        (_parameter("Database Driver", refs=[_asset_ref("a1", "x"), _asset_ref("a2", "y")]), "multiple assets"),
    ],
)
def test_reconcile_root_parameter_context_rejects_incompatible_asset_parameter_before_download(fake_nipyapi, import_cd_module, monkeypatch, parameter, pattern):
    harness = _Harness()
    context = _parameter_context("pc-1", "Attached", parameters=[parameter])
    harness.parameter_contexts[context.id] = context
    harness.root_pg = _process_group("root", context_ref=_parameter_context_ref(context.id, context.component.name))
    harness.process_groups["root"] = harness.root_pg
    harness.install(fake_nipyapi)
    module, _ = _load_root_module(import_cd_module)

    with pytest.raises(RuntimeError, match=pattern):
        module.reconcile_root_parameter_context(
            {"assets": [_asset_spec()]},
            runtime_url="https://example.invalid/nifi-api",
            nifi_pat="token",
        )

    assert harness.create_asset_calls == []
    assert harness.submit_bodies == []


@pytest.mark.parametrize(
    "spec, pattern",
    [
        ({"assets": [_asset_spec("driver.jar", "https://example.invalid/a", "P1"), _asset_spec("driver.jar", "https://example.invalid/b", "P2")]}, "Duplicate asset names"),
        ({"assets": [_asset_spec("driver-a.jar", "https://example.invalid/a", "P1"), _asset_spec("driver-b.jar", "https://example.invalid/b", "P1")]}, "Multiple assets declared for the same parameter"),
        ({"parameters": {"P1": "value"}, "assets": [_asset_spec("driver.jar", "https://example.invalid/a", "P1")]}, "cannot also be asset targets"),
    ],
)
def test_reconcile_root_parameter_context_rejects_duplicate_or_overlapping_declarations(fake_nipyapi, import_cd_module, spec, pattern):
    harness = _Harness()
    harness.install(fake_nipyapi)
    module, _assets_module = _load_root_module(import_cd_module)

    with pytest.raises(RuntimeError, match=pattern):
        module.reconcile_root_parameter_context(
            spec,
            runtime_url="https://example.invalid/nifi-api",
            nifi_pat="token",
        )

    assert harness.created_parameter_contexts == []
    assert harness.create_asset_calls == []


def test_reconcile_root_parameter_context_reuploads_missing_content(fake_nipyapi, import_cd_module, monkeypatch):
    harness = _Harness()
    context = _parameter_context("pc-1", "Attached", parameters=[_parameter("Database Driver")])
    harness.parameter_contexts[context.id] = context
    harness.root_pg = _process_group("root", context_ref=_parameter_context_ref(context.id, context.component.name))
    harness.process_groups["root"] = harness.root_pg
    harness.assets_by_context[context.id]["driver.jar"] = _asset("stale-asset", "driver.jar", missing_content=True)
    harness.install(fake_nipyapi)
    module, _ = _load_root_module(import_cd_module)
    harness.download = lambda _url: b"replacement"

    module.reconcile_root_parameter_context(
        {"assets": [_asset_spec()]},
        runtime_url="https://example.invalid/nifi-api",
        nifi_pat="token",
    )

    parameter = {entity.parameter.name: entity.parameter for entity in harness.parameter_contexts[context.id].component.parameters}["Database Driver"]
    assert harness.create_asset_calls[0]["body"] == b"replacement"
    assert [(ref.id, ref.name) for ref in parameter.referenced_assets] == [("asset-1", "driver.jar")]


def test_reconcile_root_parameter_context_adds_inheritance_additively_and_preserves_existing(fake_nipyapi, import_cd_module):
    harness = _Harness()
    base = _parameter_context_ref("pc-base", "Base")
    inherited_existing = _parameter_context("pc-base", "Base")
    inherited_new = _parameter_context("pc-provider", "Provider POSTGRES")
    root_context = _parameter_context("pc-root", "Root Parameter Context", inherited=[base])
    harness.parameter_contexts[inherited_existing.id] = inherited_existing
    harness.parameter_contexts[inherited_new.id] = inherited_new
    harness.parameter_contexts[root_context.id] = root_context
    harness.root_pg = _process_group("root", context_ref=_parameter_context_ref(root_context.id, root_context.component.name))
    harness.process_groups["root"] = harness.root_pg
    harness.install(fake_nipyapi)
    module, _assets_module = _load_root_module(import_cd_module)

    module.reconcile_root_parameter_context(
        {"provided_parameter_contexts": ".*POSTGRES|Base"},
        runtime_url="https://example.invalid/nifi-api",
        nifi_pat="token",
        provider_context_names=["Base", "Provider POSTGRES"],
    )

    inherited = harness.parameter_contexts[root_context.id].component.inherited_parameter_contexts
    assert [(ctx.id, ctx.component.name) for ctx in inherited] == [
        ("pc-base", "Base"),
        ("pc-provider", "Provider POSTGRES"),
    ]
    assert len(harness.submit_bodies) == 1


def test_reconcile_root_parameter_context_logs_no_inheritance_match_and_continues(fake_nipyapi, import_cd_module, capsys):
    harness = _Harness()
    root_context = _parameter_context("pc-root", "Root Parameter Context")
    harness.parameter_contexts[root_context.id] = root_context
    harness.root_pg = _process_group("root", context_ref=_parameter_context_ref(root_context.id, root_context.component.name))
    harness.process_groups["root"] = harness.root_pg
    harness.install(fake_nipyapi)
    module, _assets_module = _load_root_module(import_cd_module)

    module.reconcile_root_parameter_context(
        {"provided_parameter_contexts": "NO_MATCH.*"},
        runtime_url="https://example.invalid/nifi-api",
        nifi_pat="token",
        provider_context_names=["Provider POSTGRES"],
    )

    assert harness.submit_bodies == []
    assert "No provider contexts matched pattern 'NO_MATCH.*'" in capsys.readouterr().out


def test_reconcile_root_parameter_context_creates_direct_parameter(fake_nipyapi, import_cd_module):
    harness = _Harness()
    root_context = _parameter_context("pc-root", "Root Parameter Context")
    harness.parameter_contexts[root_context.id] = root_context
    harness.root_pg = _process_group("root", context_ref=_parameter_context_ref(root_context.id, root_context.component.name))
    harness.process_groups["root"] = harness.root_pg
    harness.install(fake_nipyapi)
    module, _assets_module = _load_root_module(import_cd_module)

    module.reconcile_root_parameter_context(
        {"parameters": {"Shared Query Timeout": "30 sec"}},
        runtime_url="https://example.invalid/nifi-api",
        nifi_pat="token",
    )

    parameter = {entity.parameter.name: entity.parameter for entity in harness.parameter_contexts[root_context.id].component.parameters}["Shared Query Timeout"]
    assert parameter.value == "30 sec"
    assert len(harness.submit_bodies) == 1


def test_reconcile_root_parameter_context_updates_and_clears_direct_parameters_in_single_payload(fake_nipyapi, import_cd_module):
    harness = _Harness()
    root_context = _parameter_context(
        "pc-root",
        "Root Parameter Context",
        parameters=[
            _parameter("Keep", value="same", description="kept"),
            _parameter("Change", value="old"),
            _parameter("Clear", value="old-clear"),
        ],
    )
    harness.parameter_contexts[root_context.id] = root_context
    harness.root_pg = _process_group("root", context_ref=_parameter_context_ref(root_context.id, root_context.component.name))
    harness.process_groups["root"] = harness.root_pg
    harness.install(fake_nipyapi)
    module, _assets_module = _load_root_module(import_cd_module)

    module.reconcile_root_parameter_context(
        {"parameters": {"Keep": "same", "Change": "new", "Clear": None, "New": "created"}},
        runtime_url="https://example.invalid/nifi-api",
        nifi_pat="token",
    )

    assert len(harness.submit_bodies) == 1
    payload = harness.submit_bodies[0][1]
    payload_parameters = {entity.parameter.name: entity.parameter for entity in payload.component.parameters}
    assert sorted(payload_parameters) == ["Change", "Clear", "New"]
    assert payload_parameters["Change"].value == "new"
    assert payload_parameters["Clear"].value is None
    assert payload_parameters["Clear"].value_removed is True
    final_parameters = {entity.parameter.name: entity.parameter for entity in harness.parameter_contexts[root_context.id].component.parameters}
    assert final_parameters["Keep"].value == "same"
    assert final_parameters["Keep"].description == "kept"
    assert final_parameters["Change"].value == "new"
    assert final_parameters["Clear"].value is None
    assert final_parameters["New"].value == "created"


def test_reconcile_root_parameter_context_skips_idempotent_parameters(fake_nipyapi, import_cd_module):
    harness = _Harness()
    root_context = _parameter_context("pc-root", "Root Parameter Context", parameters=[_parameter("Shared Query Timeout", value="30 sec")])
    harness.parameter_contexts[root_context.id] = root_context
    harness.root_pg = _process_group("root", context_ref=_parameter_context_ref(root_context.id, root_context.component.name))
    harness.process_groups["root"] = harness.root_pg
    harness.install(fake_nipyapi)
    module, _assets_module = _load_root_module(import_cd_module)

    module.reconcile_root_parameter_context(
        {"parameters": {"Shared Query Timeout": "30 sec"}},
        runtime_url="https://example.invalid/nifi-api",
        nifi_pat="token",
    )

    assert harness.submit_bodies == []


def test_reconcile_root_parameter_context_resolves_github_vars(fake_nipyapi, import_cd_module, monkeypatch):
    harness = _Harness()
    root_context = _parameter_context("pc-root", "Root Parameter Context")
    harness.parameter_contexts[root_context.id] = root_context
    harness.root_pg = _process_group("root", context_ref=_parameter_context_ref(root_context.id, root_context.component.name))
    harness.process_groups["root"] = harness.root_pg
    harness.install(fake_nipyapi)
    module, _assets_module = _load_root_module(import_cd_module)
    monkeypatch.setenv("GH_VARS_JSON", '{"QUERY_TIMEOUT":"45 sec"}')

    module.reconcile_root_parameter_context(
        {"parameters": {"Shared Query Timeout": "${{ vars.QUERY_TIMEOUT }}"}},
        runtime_url="https://example.invalid/nifi-api",
        nifi_pat="token",
    )

    parameter = {entity.parameter.name: entity.parameter for entity in harness.parameter_contexts[root_context.id].component.parameters}["Shared Query Timeout"]
    assert parameter.value == "45 sec"


def test_reconcile_root_parameter_context_rejects_github_secret_refs_in_direct_parameters(fake_nipyapi, import_cd_module):
    harness = _Harness()
    root_context = _parameter_context("pc-root", "Root Parameter Context")
    harness.parameter_contexts[root_context.id] = root_context
    harness.root_pg = _process_group("root", context_ref=_parameter_context_ref(root_context.id, root_context.component.name))
    harness.process_groups["root"] = harness.root_pg
    harness.install(fake_nipyapi)
    module, _assets_module = _load_root_module(import_cd_module)

    with pytest.raises(
        RuntimeError,
        match="root_parameter_context.parameters are stored as non-sensitive NiFi parameters; use a provided parameter context for secrets",
    ):
        module.reconcile_root_parameter_context(
            {"parameters": {"Shared Query Timeout": "${{ secrets.QUERY_TIMEOUT }}"}},
            runtime_url="https://example.invalid/nifi-api",
            nifi_pat="token",
        )

    assert harness.submit_bodies == []


@pytest.mark.parametrize(
    ("parameter", "pattern"),
    [
        (_parameter("Shared Query Timeout", value="30 sec", sensitive=True), "is sensitive and cannot be managed directly"),
        (_parameter("Shared Query Timeout", value=None, refs=[_asset_ref("asset-1", "driver.jar")]), "references assets and cannot be managed directly"),
    ],
)
def test_reconcile_root_parameter_context_rejects_sensitive_or_asset_bound_parameter_before_write(fake_nipyapi, import_cd_module, parameter, pattern):
    harness = _Harness()
    root_context = _parameter_context("pc-root", "Root Parameter Context", parameters=[parameter])
    harness.parameter_contexts[root_context.id] = root_context
    harness.root_pg = _process_group("root", context_ref=_parameter_context_ref(root_context.id, root_context.component.name))
    harness.process_groups["root"] = harness.root_pg
    harness.install(fake_nipyapi)
    module, _assets_module = _load_root_module(import_cd_module)

    with pytest.raises(RuntimeError, match=pattern):
        module.reconcile_root_parameter_context(
            {"parameters": {"Shared Query Timeout": "45 sec"}},
            runtime_url="https://example.invalid/nifi-api",
            nifi_pat="token",
        )

    assert harness.submit_bodies == []


def test_reconcile_root_parameter_context_inherits_uploads_then_sends_one_update(fake_nipyapi, import_cd_module, monkeypatch):
    harness = _Harness()
    provider = _parameter_context("pc-provider", "Provider POSTGRES")
    root_context = _parameter_context(
        "pc-root",
        "Root Parameter Context",
        parameters=[
            _parameter("Shared Query Timeout", value="15 sec"),
            _parameter("Database Driver"),
        ],
    )
    harness.parameter_contexts[provider.id] = provider
    harness.parameter_contexts[root_context.id] = root_context
    harness.root_pg = _process_group("root", context_ref=_parameter_context_ref(root_context.id, root_context.component.name))
    harness.process_groups["root"] = harness.root_pg
    harness.install(fake_nipyapi)
    module, _ = _load_root_module(import_cd_module)
    harness.download = lambda _url: b"driver-bytes"

    module.reconcile_root_parameter_context(
        {
            "provided_parameter_contexts": ".*POSTGRES",
            "parameters": {"Shared Query Timeout": "30 sec"},
            "assets": [_asset_spec()],
        },
        runtime_url="https://example.invalid/nifi-api",
        nifi_pat="token",
        provider_context_names=["Provider POSTGRES"],
    )

    assert [event for event in harness.events if event.startswith("submit:") or event.startswith("create-asset:")] == [
        "submit:req-1",
        "create-asset:driver.jar",
        "submit:req-2",
    ]
    first_body = harness.submit_bodies[0][1]
    second_body = harness.submit_bodies[1][1]
    assert [ctx.component.name for ctx in first_body.component.inherited_parameter_contexts] == ["Provider POSTGRES"]
    second_parameters = {entity.parameter.name: entity.parameter for entity in second_body.component.parameters}
    assert second_parameters["Shared Query Timeout"].value == "30 sec"
    assert [(ref.id, ref.name) for ref in second_parameters["Database Driver"].referenced_assets] == [("asset-1", "driver.jar")]


@pytest.mark.parametrize(
    ("spec", "provider_context_names", "assets", "expected_payload_names"),
    [
        ({"parameters": {"Shared Query Timeout": "30 sec"}}, None, None, ["Shared Query Timeout"]),
        ({"provided_parameter_contexts": ".*POSTGRES"}, ["Provider POSTGRES"], None, []),
        ({"assets": [_asset_spec()]}, None, {"driver.jar": _asset("asset-1", "driver.jar", missing_content=False)}, ["Database Driver"]),
    ],
)
def test_root_parameter_context_updates_do_not_resend_masked_sensitive_parameters(
    fake_nipyapi,
    import_cd_module,
    monkeypatch,
    spec,
    provider_context_names,
    assets,
    expected_payload_names,
):
    harness = _Harness()
    root_context = _parameter_context(
        "pc-root",
        "Root Parameter Context",
        parameters=[
            _parameter("Database Driver"),
            _parameter("Hidden Secret", value="********", sensitive=True),
        ],
    )
    harness.parameter_contexts[root_context.id] = root_context
    harness.root_pg = _process_group("root", context_ref=_parameter_context_ref(root_context.id, root_context.component.name))
    harness.process_groups["root"] = harness.root_pg
    if assets:
        harness.assets_by_context[root_context.id].update(assets)
    if provider_context_names:
        harness.parameter_contexts["pc-provider"] = _parameter_context("pc-provider", "Provider POSTGRES")
    harness.install(fake_nipyapi)
    module, _ = _load_root_module(import_cd_module)

    module.reconcile_root_parameter_context(
        spec,
        runtime_url="https://example.invalid/nifi-api",
        nifi_pat="token",
        provider_context_names=provider_context_names,
    )

    assert len(harness.submit_bodies) == 1
    payload = harness.submit_bodies[0][1]
    payload_names = [entity.parameter.name for entity in payload.component.parameters]
    assert payload_names == expected_payload_names
    assert "Hidden Secret" not in payload_names
    final_parameters = {entity.parameter.name: entity.parameter for entity in harness.parameter_contexts[root_context.id].component.parameters}
    assert final_parameters["Hidden Secret"].value == "********"


def test_reconcile_root_parameter_context_absent_spec_is_noop(fake_nipyapi, import_cd_module):
    harness = _Harness()
    harness.install(fake_nipyapi)
    module, _assets_module = _load_root_module(import_cd_module)

    module.reconcile_root_parameter_context({}, runtime_url="https://example.invalid/nifi-api", nifi_pat="token")
    module.reconcile_root_parameter_context(None, runtime_url="https://example.invalid/nifi-api", nifi_pat="token")

    assert harness.created_parameter_contexts == []
    assert harness.update_process_group_calls == []
    assert harness.submit_bodies == []


def _flow_harness(fake_nipyapi, shared_parameters, flow_parameters=None):
    """A flow PG whose own context 'Flow' inherits 'Shared'."""
    harness = _Harness()
    harness.parameter_contexts["pc-shared"] = _parameter_context("pc-shared", "Shared", parameters=shared_parameters)
    harness.parameter_contexts["pc-flow"] = _parameter_context(
        "pc-flow", "Flow", parameters=flow_parameters, inherited=[_parameter_context_ref("pc-shared", "Shared")]
    )
    harness.process_groups["flow-pg"] = _process_group(
        "flow-pg", name="Example Flow", context_ref=_parameter_context_ref("pc-flow", "Flow")
    )
    harness.install(fake_nipyapi)
    return harness


def _live(harness, context_id):
    return {e.parameter.name: e.parameter for e in harness.parameter_contexts[context_id].component.parameters}


def test_flow_assets_bind_in_owner_context_keeping_sensitivity(fake_nipyapi, import_cd_module):
    harness = _flow_harness(fake_nipyapi, [_parameter("Database Driver", sensitive=True)])
    harness.download = lambda _url: b"flow-driver"
    module = _load_parameters_module(import_cd_module)

    module.reconcile_flow_parameter_state("flow-pg", "Example Flow", assets=[_asset_spec()])

    assert harness.create_asset_calls[0]["context_id"] == "pc-shared"
    bound = _live(harness, "pc-shared")["Database Driver"]
    assert [(ref.id, ref.name) for ref in bound.referenced_assets] == [("asset-1", "driver.jar")]
    assert bound.sensitive is True
    assert harness.submit_bodies[0][1].component.parameters[0].parameter.sensitive is True


def test_flow_values_overrides_and_assets_send_one_update_per_context(fake_nipyapi, import_cd_module):
    harness = _flow_harness(
        fake_nipyapi,
        [_parameter("Host", value="old"), _parameter("Port", value="5432"), _parameter("Database Driver")],
        flow_parameters=[_parameter("Schema", value="public")],
    )
    harness.download = lambda _url: b"flow-driver"
    module = _load_parameters_module(import_cd_module)

    module.reconcile_flow_parameter_state(
        "flow-pg",
        "Example Flow",
        parameters={"Host": "new", "Port": "5432", "Schema": "cdc"},
        overrides={"Port": "6543"},
        assets=[_asset_spec()],
    )

    assert sorted(ctx for ctx, _body in harness.submit_bodies) == ["pc-flow", "pc-shared"]
    shared, flow = _live(harness, "pc-shared"), _live(harness, "pc-flow")
    assert (shared["Host"].value, shared["Port"].value) == ("new", "5432")
    assert shared["Database Driver"].referenced_assets[0].id == "asset-1"
    assert (flow["Schema"].value, flow["Port"].value) == ("cdc", "6543")

    harness.submit_bodies.clear()
    module.reconcile_flow_parameter_state(
        "flow-pg",
        "Example Flow",
        parameters={"Host": "new", "Schema": "cdc"},
        overrides={"Port": "6543"},
        assets=[_asset_spec()],
    )
    assert harness.submit_bodies == []


def test_flow_unknown_parameter_fails_before_any_write(fake_nipyapi, import_cd_module):
    harness = _flow_harness(fake_nipyapi, [_parameter("Host", value="old")])
    module = _load_parameters_module(import_cd_module)

    with pytest.raises(RuntimeError, match="'Missing' not found"):
        module.reconcile_flow_parameter_state(
            "flow-pg", "Example Flow", parameters={"Host": "new", "Missing": "x"}
        )
    with pytest.raises(RuntimeError, match="asset parameters not found in any context: Database Driver"):
        module.reconcile_flow_parameter_state("flow-pg", "Example Flow", assets=[_asset_spec()])

    assert harness.submit_bodies == []
    assert harness.create_asset_calls == []


def test_flow_parameter_cannot_also_be_asset_target(fake_nipyapi, import_cd_module):
    harness = _flow_harness(fake_nipyapi, [_parameter("Database Driver")])
    module = _load_parameters_module(import_cd_module)

    with pytest.raises(RuntimeError, match="cannot also be asset targets: Database Driver"):
        module.reconcile_flow_parameter_state(
            "flow-pg", "Example Flow", parameters={"Database Driver": "x"}, assets=[_asset_spec()]
        )
    assert harness.submit_bodies == []
