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

import nipyapi

from manage_assets import ensure_asset, validate_asset_specs

_SECRET_RE = re.compile(r'^\$\{\{\s*secrets\.(\w+)\s*\}\}$')
_VAR_RE = re.compile(r'^\$\{\{\s*vars\.(\w+)\s*\}\}$')


def _gh_env(variable):
    try:
        return json.loads(os.environ.get(variable, "{}"))
    except json.JSONDecodeError:
        return {}


def resolve_value(value):
    """Resolve ${{ secrets.NAME }} and ${{ vars.NAME }} references from GitHub Environment."""
    if value is None:
        return None
    s = str(value)
    for pattern, variable, kind in ((_SECRET_RE, "GH_SECRETS_JSON", "Secret"), (_VAR_RE, "GH_VARS_JSON", "Variable")):
        m = pattern.match(s)
        if m:
            resolved = _gh_env(variable).get(m.group(1))
            if resolved is None:
                raise RuntimeError(f"{kind} '{m.group(1)}' not found in GitHub Environment ({variable})")
            return resolved
    return s


def append_inherited_contexts(context_id, context_names):
    """Add contexts to the end of a context's inheritance; contexts already inherited are skipped."""
    pc = nipyapi.parameters.get_parameter_context(context_id, identifier_type="id")
    inherited = {ref.component.name for ref in (pc.component.inherited_parameter_contexts or [])}
    missing = [name for name in context_names if name not in inherited]
    if not missing:
        return
    nipyapi.parameters.set_inherited_parameter_contexts(
        pc, missing, mode="append", greedy=False, identifier_type="name"
    )
    print(f"[params] Added inherited contexts {missing} to '{pc.component.name}'")


def apply_parameter_plan(plan, label):
    """Fail on plan errors, then submit the plan's changes, one update per context."""
    if plan["errors"]:
        raise RuntimeError(f"[params] {label}: " + "; ".join(plan["errors"]))
    for warning in plan["warnings"]:
        print(f"[params] WARNING: {warning}")
    changed = [e for e in plan["entries"] if e["action"] != "UNCHANGED"]
    if not changed:
        print(f"[params] {label}: all parameters up-to-date")
        return
    for entry in changed:
        print(f"[params]   {entry['action'].lower()} '{entry['parameter']}' in '{entry['context']}'")
    contexts = nipyapi.parameters.apply_parameter_changes(plan)
    print(f"[params] {label}: {len(changed)} change(s) in {len(contexts)} context(s)")


def reconcile_flow_parameter_state(pg_id, pg_name, parameters=None, overrides=None, assets=None, inherit=None):
    """Bring a flow's parameter contexts to the declared state.

    inherit: provider context names to add to the flow context's inheritance.
    parameters: values written where each parameter is defined.
    overrides: values written in the flow's own context, shadowing inherited ones.
    assets: specs whose files are uploaded to, and bound in, the context defining the parameter.

    A declared parameter the contexts do not define fails the flow before anything is written.
    """
    parameters, overrides, assets, inherit = parameters or {}, overrides or {}, assets or [], inherit or []
    if not (parameters or overrides or assets or inherit):
        return
    label = f"flow '{pg_name}'"
    pc_ref = nipyapi.canvas.get_process_group(pg_id, "id").component.parameter_context
    if not pc_ref:
        raise RuntimeError(f"[params] {label} declares parameters but has no parameter context")

    validate_asset_specs(assets, label)
    both = sorted({a["parameter"] for a in assets} & set(parameters))
    if both:
        raise RuntimeError(f"[params] {label}: parameters cannot also be asset targets: {', '.join(both)}")

    if inherit:
        append_inherited_contexts(pc_ref.id, inherit)

    ownership = nipyapi.parameters.get_parameter_ownership_map(pc_ref.id)
    unknown = sorted(a["parameter"] for a in assets if a["parameter"] not in ownership)
    if unknown:
        raise RuntimeError(f"[params] {label}: asset parameters not found in any context: {', '.join(unknown)}")
    bindings = {a["parameter"]: ensure_asset(ownership[a["parameter"]]["context_id"], a) for a in assets}

    plan = nipyapi.parameters.plan_parameter_changes(
        pc_ref.id,
        values={k: resolve_value(v) for k, v in parameters.items()},
        shadow={k: resolve_value(v) for k, v in overrides.items()},
        assets=bindings,
    )
    apply_parameter_plan(plan, label)
