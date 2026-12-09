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

from manage_assets import (
    _component_name,
    _direct_parameter,
    _entity_id,
    _reconcile_asset_reference,
    _validate_asset_specs,
)
from manage_flows import configure_nifi
from manage_parameters import _SECRET_RE, _find_parameter_context_by_name, resolve_value
from safe_exceptions import format_safe_exception


ROOT_PARAMETER_CONTEXT_NAME = "Root Parameter Context"


def _validate_root_parameter_context_spec(spec):
    assets = list((spec or {}).get("assets") or [])
    parameters = spec.get("parameters") or {}
    _validate_asset_specs(assets, "root process group")

    overlap = sorted({asset["parameter"] for asset in assets} & set(parameters))
    if overlap:
        raise RuntimeError(
            "[root-parameter-context] Parameters cannot also be asset targets in root process group: "
            + ", ".join(overlap)
        )


def _get_root_process_group():
    root_id = nipyapi.canvas.get_root_pg_id()
    try:
        return nipyapi.canvas.get_process_group(root_id, "id")
    except Exception as exc:
        raise RuntimeError(
            f"[root-parameter-context] Failed to load root process group '{root_id}': {format_safe_exception(exc)}"
        ) from None


def _ensure_root_parameter_context():
    context = _find_parameter_context_by_name(ROOT_PARAMETER_CONTEXT_NAME)
    source = "existing"
    if context is None:
        try:
            context = nipyapi.parameters.create_parameter_context(ROOT_PARAMETER_CONTEXT_NAME)
        except Exception as exc:
            raise RuntimeError(
                f"[root-parameter-context] Failed to create parameter context '{ROOT_PARAMETER_CONTEXT_NAME}': "
                f"{format_safe_exception(exc)}"
            ) from None
        source = "created"
        print(f"[root-parameter-context] Created parameter context '{ROOT_PARAMETER_CONTEXT_NAME}' (id={_entity_id(context)})")

    root_pg = _get_root_process_group()
    try:
        nipyapi.parameters.assign_context_to_process_group(root_pg, _entity_id(context), identifier_type="id")
    except Exception as exc:
        raise RuntimeError(
            f"[root-parameter-context] Failed to attach {source} parameter context '{_component_name(context)}' "
            f"to root process group: {format_safe_exception(exc)}"
        ) from None
    print(f"[root-parameter-context] Attached parameter context '{_component_name(context)}' to root process group")
    return _entity_id(context)


def _resolve_root_context_id():
    root_pg = _get_root_process_group()
    direct_context = getattr(root_pg.component, "parameter_context", None)
    if direct_context:
        return direct_context.id
    return _ensure_root_parameter_context()


def _validate_direct_parameter(param, context_name, param_name):
    if getattr(param, "sensitive", False):
        raise RuntimeError(
            f"[root-parameter-context] Parameter '{param_name}' in context '{context_name}' is sensitive and cannot reference a root asset"
        )
    refs = list(getattr(param, "referenced_assets", None) or [])
    if len(refs) > 1:
        raise RuntimeError(
            f"[root-parameter-context] Parameter '{param_name}' in context '{context_name}' already references multiple assets"
        )
    value = getattr(param, "value", None)
    if not refs and value not in (None, ""):
        raise RuntimeError(
            f"[root-parameter-context] Parameter '{param_name}' in context '{context_name}' has a literal value and cannot be converted to an asset reference"
        )


def _resolve_provider_context_names(pattern, provider_context_names):
    names = list(provider_context_names or [])
    if not pattern:
        return []
    matches = [name for name in names if re.fullmatch(pattern, name)]
    if not matches:
        print(f"[root-parameter-context] No provider contexts matched pattern '{pattern}'")
    return matches


def _add_inherited_parameter_contexts(context_id, context_names):
    if not context_names:
        return

    pc = nipyapi.parameters.get_parameter_context(context_id, identifier_type="id")
    existing_ids = {ctx.id for ctx in (pc.component.inherited_parameter_contexts or [])}
    to_add = []
    for ctx_name in context_names:
        ctx = _find_parameter_context_by_name(ctx_name)
        if not ctx:
            print(f"[root-parameter-context] WARNING: parameter context '{ctx_name}' not found - skipping inheritance")
        elif ctx.id in existing_ids:
            print(f"[root-parameter-context] '{ctx_name}' already inherited by '{pc.component.name}'")
        else:
            to_add.append(ctx)
            existing_ids.add(ctx.id)

    if not to_add:
        print(f"[root-parameter-context] No new inherited contexts to add for '{pc.component.name}'")
        return

    nipyapi.parameters.set_inherited_parameter_contexts(pc, to_add, mode="append")
    print(f"[root-parameter-context] Added inherited contexts {[c.component.name for c in to_add]} to '{pc.component.name}'")


def _desired_parameter_dto(name, value):
    # None clears the value (sent as value_removed)
    return nipyapi.parameters.prepare_parameter(name, value)


def _plan_direct_parameter_changes(context_id, desired_parameters):
    if not desired_parameters:
        return {}

    pc = nipyapi.parameters.get_parameter_context(context_id, identifier_type="id")
    current = {p.parameter.name: p.parameter for p in (pc.component.parameters or [])}

    for name in desired_parameters:
        existing = current.get(name)
        if existing is None:
            continue
        if getattr(existing, "sensitive", False):
            raise RuntimeError(
                f"[root-parameter-context] Parameter '{name}' in context '{pc.component.name}' is sensitive and cannot be managed directly"
            )
        if getattr(existing, "referenced_assets", None):
            raise RuntimeError(
                f"[root-parameter-context] Parameter '{name}' in context '{pc.component.name}' references assets and cannot be managed directly"
            )

    changes = {}
    for name, desired_value in desired_parameters.items():
        if desired_value is not None and _SECRET_RE.fullmatch(str(desired_value)):
            raise RuntimeError(
                "root_parameter_context.parameters are stored as non-sensitive NiFi parameters; use a provided parameter context for secrets"
            )
        resolved = resolve_value(desired_value)
        normalized = str(resolved) if resolved is not None else None
        existing = current.get(name)
        if existing is not None and getattr(existing, "value", None) == normalized:
            print(f"[root-parameter-context] Parameter '{name}' already at desired value")
            continue
        changes[name] = normalized

    return changes


def _reconcile_direct_parameters(context_id, desired_parameters, planned_changes=None):
    if not desired_parameters:
        return

    changes = dict(planned_changes or {})
    if not changes:
        changes = _plan_direct_parameter_changes(context_id, desired_parameters)

    pc = nipyapi.parameters.get_parameter_context(context_id, identifier_type="id")
    if not changes:
        print(f"[root-parameter-context] Direct parameters already up-to-date for '{pc.component.name}'")
        return

    pc.component.parameters = [_desired_parameter_dto(name, value) for name, value in changes.items()]
    pc.component.inherited_parameter_contexts = None
    try:
        nipyapi.parameters.update_parameter_context(pc)
    except Exception as exc:
        raise RuntimeError(
            f"[root-parameter-context] Failed to update direct parameters in '{pc.component.name}': {format_safe_exception(exc)}"
        ) from None
    print(f"[root-parameter-context] Updated {len(changes)} direct parameter(s) in '{pc.component.name}'")


def _reconcile_root_assets(context_id, assets_spec):
    for asset_spec in assets_spec:
        asset_name = asset_spec["name"]
        asset_url = asset_spec["url"]
        param_name = asset_spec["parameter"]
        pc, param_dto = _direct_parameter(context_id, param_name)
        if param_dto is not None:
            _validate_direct_parameter(param_dto, pc.component.name, param_name)
        _reconcile_asset_reference(context_id, param_name, param_dto, asset_name, asset_url)


def reconcile_root_parameter_context(spec, runtime_url, nifi_pat, nifi_auth=None, provider_context_names=None):
    if not spec:
        return

    configure_nifi(runtime_url, pat=nifi_pat, nifi_auth=nifi_auth)
    _validate_root_parameter_context_spec(spec)
    context_id = _resolve_root_context_id()
    planned_parameter_changes = _plan_direct_parameter_changes(context_id, spec.get("parameters") or {})

    pattern = spec.get("provided_parameter_contexts")
    matched_context_names = _resolve_provider_context_names(pattern, provider_context_names)
    _add_inherited_parameter_contexts(context_id, matched_context_names)

    _reconcile_direct_parameters(context_id, spec.get("parameters") or {}, planned_changes=planned_parameter_changes)
    _reconcile_root_assets(context_id, spec.get("assets") or [])