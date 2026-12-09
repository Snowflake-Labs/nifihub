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
import json
import os
import re
from collections import defaultdict

import nipyapi

from manage_flows import configure_nifi

_SECRET_RE = re.compile(r'^\$\{\{\s*secrets\.(\w+)\s*\}\}$')
_VAR_RE = re.compile(r'^\$\{\{\s*vars\.(\w+)\s*\}\}$')


def _gh_secrets():
    raw = os.environ.get("GH_SECRETS_JSON", "{}")
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return {}


def _gh_vars():
    raw = os.environ.get("GH_VARS_JSON", "{}")
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return {}


def resolve_value(value):
    """Resolve ${{ secrets.NAME }} and ${{ vars.NAME }} references from GitHub Environment."""
    if value is None:
        return None
    s = str(value)
    m = _SECRET_RE.match(s)
    if m:
        name = m.group(1)
        resolved = _gh_secrets().get(name)
        if resolved is None:
            raise RuntimeError(f"Secret '{name}' not found in GitHub Environment (GH_SECRETS_JSON)")
        return resolved
    m = _VAR_RE.match(s)
    if m:
        name = m.group(1)
        resolved = _gh_vars().get(name)
        if resolved is None:
            raise RuntimeError(f"Variable '{name}' not found in GitHub Environment (GH_VARS_JSON)")
        return resolved
    return s


def _build_param_map(pc_id):
    """Return {param_name: (context_id, current_value)} for a PC and all inherited PCs.
    Direct PC parameters take precedence over inherited ones. Sensitive values read as None.
    """
    return {
        name: (info["context_id"], info["current_value"])
        for name, info in nipyapi.parameters.get_parameter_ownership_map(pc_id).items()
    }


def _apply_context_updates(context_id, changes):
    """Write changed parameter values to one context in a single update request.

    NiFi's update is partial, so only the changed parameters are sent; parameters
    bound to an asset keep their binding and are not overwritten with a value.
    """
    pc = nipyapi.parameters.get_parameter_context(context_id, identifier_type="id")
    current = {p.parameter.name: p.parameter for p in (pc.component.parameters or [])}
    updated = []
    for name, value in changes.items():
        param = current.get(name)
        if param is not None and param.referenced_assets:
            print(f"[params] Skipping '{name}' — bound to asset, not overwriting with value")
            continue
        sensitive = bool(param and param.sensitive)
        updated.append(nipyapi.parameters.prepare_parameter(
            name, value, description=param.description if param else None, sensitive=sensitive,
        ))
        display = "***" if sensitive else repr(value)
        print(f"[params]   '{name}' -> {display}")
    if not updated:
        return
    pc.component.parameters = updated
    pc.component.inherited_parameter_contexts = None
    nipyapi.parameters.update_parameter_context(pc)
    print(f"[params] Context '{pc.component.name}' updated ({len(updated)} change(s))")


def reconcile_flow_parameters(pg_id, desired_params, pg_name=""):
    """Idempotent: set parameter values for a flow's parameter context(s).
    Parameters are specified without context — the context is resolved automatically.
    desired_params: dict of {param_name: value} where value=None clears the parameter.
    """
    if not desired_params:
        return

    pc_ref = _flow_parameter_context(pg_id)
    if not pc_ref:
        print(f"[params] '{pg_name or pg_id}' has no parameter context — skipping")
        return

    param_map = _build_param_map(pc_ref.id)

    groups = defaultdict(dict)
    for param_name, new_value in desired_params.items():
        if param_name not in param_map:
            print(f"[params] WARNING: '{param_name}' not found in parameter contexts of '{pg_name or pg_id}'")
            continue
        context_id, current_value = param_map[param_name]
        resolved = resolve_value(new_value)
        new_str = str(resolved) if resolved is not None else None
        if current_value != new_str:
            groups[context_id][param_name] = new_str
        elif new_str:
            print(f"[params] '{param_name}' already at desired value")

    if not groups:
        print(f"[params] '{pg_name or pg_id}' all parameters up-to-date")
        return

    for context_id, changes in groups.items():
        _apply_context_updates(context_id, changes)


def reconcile_parameters(flows_with_params, runtime_url, nifi_pat):
    """Reconcile parameters for all flows that declare a parameters section."""
    configure_nifi(runtime_url, nifi_pat)
    for flow_spec, pg_id in flows_with_params:
        desired = flow_spec.get("parameters")
        if not desired:
            continue
        print(f"[params] Reconciling parameters for '{flow_spec['name']}'...")
        reconcile_flow_parameters(pg_id, desired, pg_name=flow_spec["name"])


def _flow_parameter_context(pg_id):
    pg = nipyapi.canvas.get_process_group(pg_id, "id")
    return pg.component.parameter_context


def _find_parameter_context_by_name(name):
    """Return the parameter context with this exact name, or None; several raise."""
    pc = nipyapi.parameters.get_parameter_context(name, identifier_type="name", greedy=False)
    if isinstance(pc, list):
        raise RuntimeError(f"Several parameter contexts are named '{name}'")
    return pc


def add_inherited_parameter_contexts(pg_id, context_names, pg_name=""):
    """Append contexts to the inheritance of a flow's parameter context, lowest precedence."""
    if not context_names:
        return
    pc_ref = _flow_parameter_context(pg_id)
    if not pc_ref:
        print(f"[params] '{pg_name or pg_id}' has no parameter context — cannot add inheritance")
        return

    pc = nipyapi.parameters.get_parameter_context(pc_ref.id, identifier_type="id")
    existing_ids = {ipc.id for ipc in (pc.component.inherited_parameter_contexts or [])}
    to_add = []
    for ctx_name in context_names:
        ctx = _find_parameter_context_by_name(ctx_name)
        if not ctx:
            print(f"[params] WARNING: parameter context '{ctx_name}' not found — skipping inheritance")
        elif ctx.id in existing_ids:
            print(f"[params] '{ctx_name}' already inherited by '{pc.component.name}'")
        else:
            to_add.append(ctx)

    if not to_add:
        print(f"[params] No new inherited contexts to add for '{pg_name or pg_id}'")
        return
    nipyapi.parameters.set_inherited_parameter_contexts(pc, to_add, mode="append")
    print(f"[params] Added inherited contexts {[c.component.name for c in to_add]} to '{pc.component.name}'")


def apply_parameter_overrides(pg_id, overrides, pg_name=""):
    """Add/update parameters in the flow's DIRECT parameter context to shadow inherited values."""
    if not overrides:
        return

    pc_ref = _flow_parameter_context(pg_id)
    if not pc_ref:
        print(f"[params] '{pg_name or pg_id}' has no parameter context — skipping overrides")
        return

    ownership = nipyapi.parameters.get_parameter_ownership_map(pc_ref.id)

    for param_name, value in overrides.items():
        resolved = resolve_value(value)
        is_sensitive = bool(ownership.get(param_name, {}).get("sensitive"))
        param = nipyapi.parameters.prepare_parameter(
            name=param_name,
            value=resolved,
            sensitive=is_sensitive,
        )
        nipyapi.parameters.upsert_parameter_to_context(pc_ref.id, param)
        display = "***" if is_sensitive else repr(resolved)
        print(f"[params]   override '{param_name}' -> {display}")

    print(f"[params] Applied {len(overrides)} override(s) to direct context of '{pg_name or pg_id}'")
