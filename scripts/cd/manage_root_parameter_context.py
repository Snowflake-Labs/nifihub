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

from environment_config import resolve_value, root_parameter_context_problems
from manage_parameters import apply_parameters
from safe_exceptions import format_safe_exception


ROOT_PARAMETER_CONTEXT_NAME = "Root Parameter Context"
_LABEL = "root parameter context"


def _fail(message):
    raise RuntimeError(f"[root-parameter-context] {message}")


def _root_context_id():
    """The root process group's parameter context, creating and attaching one if it has none."""
    root_pg_id = nipyapi.canvas.get_root_pg_id()
    bound = nipyapi.parameters.get_process_group_parameter_context(root_pg_id, identifier_type="id")
    if bound:
        return bound.id
    try:
        context = nipyapi.parameters.ensure_parameter_context(ROOT_PARAMETER_CONTEXT_NAME)
        nipyapi.parameters.assign_context_to_process_group(root_pg_id, context.id, identifier_type="id")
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


def reconcile_root_parameter_context(spec, provider_context_names=None):
    """Bring the root process group's own parameter context to the declared state."""
    if not spec:
        return
    problems = root_parameter_context_problems(spec)
    if problems:
        _fail("; ".join(problems))
    parameters = spec.get("parameters") or {}
    assets = spec.get("assets") or []

    context_id = _root_context_id()
    _check_existing(context_id, parameters, assets)

    pattern = spec.get("provided_parameter_contexts")
    if pattern:
        matched = [n for n in (provider_context_names or []) if re.fullmatch(pattern, n)]
        if not matched:
            print(f"[root-parameter-context] No provider contexts matched pattern '{pattern}'")
        else:
            apply_parameters(_LABEL, context_id=context_id, inherited_contexts=matched)

    for asset in assets:
        try:
            result = nipyapi.ci.upload_asset(
                context_id=context_id, url=asset["url"], filename=asset["name"], param_name=asset["parameter"]
            )
        except Exception as exc:
            raise RuntimeError(f"[assets] Asset '{asset['name']}': {format_safe_exception(exc)}") from None
        action = "Uploaded" if result["uploaded"] == "true" else "Using existing"
        print(f"[assets] {action} asset '{result['asset_name']}' in '{result['context_name']}'")
        if result["parameter_updated"] == "true":
            print(f"[params]   bind: '{asset['parameter']}' -> asset '{result['asset_name']}'")

    if parameters:
        apply_parameters(_LABEL, context_id=context_id, overrides={k: resolve_value(v) for k, v in parameters.items()})
