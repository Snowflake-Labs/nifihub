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


def apply_parameters(label, **kwargs):
    """Run nipyapi.ci.apply_parameters, failing on its errors and logging what it changed."""
    try:
        result = nipyapi.ci.apply_parameters(**kwargs)
    except Exception as exc:
        raise RuntimeError(f"[params] {label}: {format_safe_exception(exc)}") from None
    if result.get("errors"):
        raise RuntimeError(f"[params] {label}: " + result["errors"])
    if result["inherited_added"]:
        print(f"[params] Inherited contexts of '{result['context_name']}' now include {result['inherited_added']}")
    for asset in result["assets"]:
        action = "Uploaded" if asset["uploaded"] == "true" else "Using existing"
        print(f"[assets] {action} asset '{asset['name']}' in '{asset['context']}'")
    for warning in result["warnings"].split(" | ") if result.get("warnings") else []:
        print(f"[params] WARNING: {warning}")
    if not result["plan"]:
        return
    changed = [e for e in result["plan"] if e["action"] != "UNCHANGED"]
    if not changed:
        print(f"[params] {label}: all parameters up-to-date")
        return
    for entry in changed:
        print(f"[params]   {entry['action'].lower()}: {entry['detail']}")
    print(f"[params] {label}: {len(changed)} change(s) in {result['contexts_modified']} context(s)")


def reconcile_flow_parameter_state(pg_id, pg_name, parameters=None, overrides=None, assets=None, inherit=None):
    """Bring a flow's parameter contexts to the declared state.

    inherit: provider context names to add to the flow context's inheritance.
    parameters: values written where each parameter is defined.
    overrides: values written in the flow's own context, overriding inherited ones.
    assets: specs whose files are uploaded to, and bound in, the context defining the parameter.

    Inherited contexts are appended and assets uploaded and bound before the
    plan is checked; a plan error, such as a declared parameter the contexts do
    not define, means no parameter values are written for the flow. An asset
    for a parameter no context defines is a plan error, and no asset is uploaded.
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

    apply_parameters(
        label,
        process_group_id=pg_id,
        parameters={k: resolve_value(v) for k, v in parameters.items()},
        overrides={k: resolve_value(v) for k, v in overrides.items()},
        assets=[{"parameter": a["parameter"], "url": a["url"], "name": a["name"]} for a in assets],
        inherited_contexts=inherit,
    )
