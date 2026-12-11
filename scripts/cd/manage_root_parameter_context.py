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

from manage_assets import ensure_asset, validate_asset_specs
from manage_flows import configure_nifi
from manage_parameters import _SECRET_RE, append_inherited_contexts, apply_parameter_plan, resolve_value
from safe_exceptions import format_safe_exception


ROOT_PARAMETER_CONTEXT_NAME = "Root Parameter Context"
_LABEL = "root parameter context"


def _fail(message):
    raise RuntimeError(f"[root-parameter-context] {message}")


def _validate_spec(spec):
    assets = spec.get("assets") or []
    parameters = spec.get("parameters") or {}
    validate_asset_specs(assets, "root process group")
    overlap = sorted({a["parameter"] for a in assets} & set(parameters))
    if overlap:
        _fail("Parameters cannot also be asset targets in root process group: " + ", ".join(overlap))
    if any(v is not None and _SECRET_RE.fullmatch(str(v)) for v in parameters.values()):
        _fail("root_parameter_context.parameters are stored as non-sensitive NiFi parameters; "
              "use a provided parameter context for secrets")


def _root_context_id():
    """The root process group's parameter context, creating and attaching one if it has none."""
    root_pg = nipyapi.canvas.get_process_group(nipyapi.canvas.get_root_pg_id(), "id")
    if root_pg.component.parameter_context:
        return root_pg.component.parameter_context.id
    context = nipyapi.parameters.get_parameter_context(ROOT_PARAMETER_CONTEXT_NAME, identifier_type="name", greedy=False)
    if isinstance(context, list):
        _fail(f"Several parameter contexts are named '{ROOT_PARAMETER_CONTEXT_NAME}'")
    try:
        if context is None:
            context = nipyapi.parameters.create_parameter_context(ROOT_PARAMETER_CONTEXT_NAME)
            print(f"[root-parameter-context] Created parameter context '{ROOT_PARAMETER_CONTEXT_NAME}' (id={context.id})")
        nipyapi.parameters.assign_context_to_process_group(root_pg, context.id, identifier_type="id")
    except Exception as exc:
        _fail(f"Failed to set up '{ROOT_PARAMETER_CONTEXT_NAME}' on the root process group: {format_safe_exception(exc)}")
    print(f"[root-parameter-context] Attached parameter context '{ROOT_PARAMETER_CONTEXT_NAME}' to root process group")
    return context.id


def _check_existing(context_id, parameters, assets):
    """Refuse to manage root parameters whose current form the spec cannot own."""
    pc = nipyapi.parameters.get_parameter_context(context_id, identifier_type="id")
    current = {p.parameter.name: p.parameter for p in (pc.component.parameters or [])}
    where = f"in context '{pc.component.name}'"
    for name in parameters:
        param = current.get(name)
        if param is not None and param.sensitive:
            _fail(f"Parameter '{name}' {where} is sensitive and cannot be managed directly")
        if param is not None and param.referenced_assets:
            _fail(f"Parameter '{name}' {where} references assets and cannot be managed directly")
    for name in (a["parameter"] for a in assets):
        param = current.get(name)
        if param is None:
            continue
        refs = param.referenced_assets or []
        if param.sensitive:
            _fail(f"Parameter '{name}' {where} is sensitive and cannot reference a root asset")
        if len(refs) > 1:
            _fail(f"Parameter '{name}' {where} already references multiple assets")
        if not refs and param.value not in (None, ""):
            _fail(f"Parameter '{name}' {where} has a literal value and cannot be converted to an asset reference")


def reconcile_root_parameter_context(spec, runtime_url, nifi_pat, nifi_auth=None, provider_context_names=None):
    """Bring the root process group's own parameter context to the declared state."""
    if not spec:
        return
    configure_nifi(runtime_url, pat=nifi_pat, nifi_auth=nifi_auth)
    _validate_spec(spec)
    parameters = spec.get("parameters") or {}
    assets = spec.get("assets") or []

    context_id = _root_context_id()
    _check_existing(context_id, parameters, assets)

    pattern = spec.get("provided_parameter_contexts")
    if pattern:
        matched = [n for n in (provider_context_names or []) if re.fullmatch(pattern, n)]
        if not matched:
            print(f"[root-parameter-context] No provider contexts matched pattern '{pattern}'")
        append_inherited_contexts(context_id, matched)

    plan = nipyapi.parameters.plan_parameter_changes(
        context_id,
        shadow={k: resolve_value(v) for k, v in parameters.items()},
        shadow_assets={a["parameter"]: ensure_asset(context_id, a) for a in assets},
    )
    apply_parameter_plan(plan, _LABEL)
