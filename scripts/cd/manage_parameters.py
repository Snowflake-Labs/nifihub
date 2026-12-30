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
import nipyapi

from environment_config import asset_spec_problems, resolve_value
from safe_exceptions import format_safe_exception


def ensure_asset(context_id, asset_spec):
    """Return the context's asset with the spec's name, downloading and uploading it if absent."""
    try:
        result = nipyapi.ci.upload_asset(context_id=context_id, url=asset_spec["url"], filename=asset_spec["name"])
    except Exception as exc:
        raise RuntimeError(f"[assets] Asset '{asset_spec['name']}': {format_safe_exception(exc)}") from None
    action = "Uploaded" if result["uploaded"] == "true" else "Using existing"
    print(f"[assets] {action} asset '{result['asset_name']}' in '{result['context_name']}'")
    return {"id": result["asset_id"], "name": result["asset_name"]}



def append_inherited_contexts(context_id, context_names):
    """Add contexts, by name, to the end of a context's inheritance; no update when all are already there."""
    pc = nipyapi.parameters.get_parameter_context(context_id, identifier_type="id")
    if nipyapi.parameters.set_inherited_parameter_contexts(
        pc, context_names, mode="append", greedy=False, identifier_type="name", skip_unchanged=True
    ):
        print(f"[params] Inherited contexts of '{pc.component.name}' now include {list(context_names)}")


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
        print(f"[params]   {entry['action'].lower()}: {entry['detail']}")
    contexts = nipyapi.parameters.apply_parameter_changes(plan)
    print(f"[params] {label}: {len(changed)} change(s) in {len(contexts)} context(s)")


def reconcile_flow_parameter_state(pg_id, pg_name, parameters=None, overrides=None, assets=None, inherit=None):
    """Bring a flow's parameter contexts to the declared state.

    inherit: provider context names to add to the flow context's inheritance.
    parameters: values written where each parameter is defined.
    overrides: values written in the flow's own context, overriding inherited ones.
    assets: specs whose files are uploaded to, and bound in, the context defining the parameter.

    Inherited contexts are appended and assets uploaded and bound before the
    plan is checked; a plan error, such as a declared parameter the contexts do
    not define, means no parameter values are written for the flow.
    """
    parameters, overrides, assets, inherit = parameters or {}, overrides or {}, assets or [], inherit or []
    if not (parameters or overrides or assets or inherit):
        return
    label = f"flow '{pg_name}'"
    pc_ref = nipyapi.canvas.get_process_group(pg_id, "id").component.parameter_context
    if not pc_ref:
        raise RuntimeError(f"[params] {label} declares parameters but has no parameter context")

    problems = asset_spec_problems(assets, parameters)
    if problems:
        raise RuntimeError(f"[params] {label}: " + "; ".join(problems))

    if inherit:
        append_inherited_contexts(pc_ref.id, inherit)

    ownership = nipyapi.parameters.get_parameter_ownership_map(pc_ref.id)
    unknown = sorted(a["parameter"] for a in assets if a["parameter"] not in ownership)
    if unknown:
        raise RuntimeError(f"[params] {label}: asset parameters not found in any context: {', '.join(unknown)}")
    bindings = {a["parameter"]: ensure_asset(ownership[a["parameter"]]["context_id"], a) for a in assets}

    plan = nipyapi.parameters.plan_parameter_changes(
        pc_ref.id,
        owner_values={**{k: resolve_value(v) for k, v in parameters.items()}, **bindings},
        target_values={k: resolve_value(v) for k, v in overrides.items()},
    )
    apply_parameter_plan(plan, label)
