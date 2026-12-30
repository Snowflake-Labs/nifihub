#!/usr/bin/env python3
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

import json
import os
import re

import yaml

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


def load_config(config_path):
    with open(config_path) as handle:
        return yaml.safe_load(handle) or {}


def iter_configured_runtimes(config):
    for deployment in config.get("deployments", []) or []:
        for runtime in deployment.get("runtimes", []) or []:
            yield runtime


def runtime_is_url_managed(runtime):
    return bool((runtime or {}).get("url"))



def deployment_is_url_managed(deployment):
    runtimes = deployment.get("runtimes", []) or []
    return bool(runtimes) and all(runtime_is_url_managed(runtime) for runtime in runtimes)


def all_configured_runtimes_are_url_managed(config):
    runtime_count = 0
    for runtime in iter_configured_runtimes(config):
        runtime_count += 1
        if not runtime_is_url_managed(runtime):
            return False
    return runtime_count > 0


def is_secret_ref(value):
    """Whether a config value is a ${{ secrets.NAME }} reference."""
    return isinstance(value, str) and bool(_SECRET_RE.match(value))


def duplicate_names(items, key="name"):
    """Values of key that more than one item declares, sorted."""
    values = [item.get(key) for item in items or []]
    return sorted({value for value in values if value and values.count(value) > 1})


def asset_spec_problems(assets, parameters):
    """What is wrong with one scope's asset and parameter declarations, as messages."""
    problems = []
    for key, problem in (("name", "Duplicate asset names declared"),
                         ("parameter", "Multiple assets declared for the same parameter")):
        repeated = duplicate_names(assets, key)
        if repeated:
            problems.append(f"{problem}: {', '.join(repeated)}")
    overlap = sorted({asset.get("parameter") for asset in assets or []} & set(parameters or {}))
    if overlap:
        problems.append("Parameters cannot also be asset targets: " + ", ".join(overlap))
    return problems


def root_parameter_context_problems(spec):
    """asset_spec_problems for a root_parameter_context spec, plus secret references in its parameters."""
    parameters = (spec or {}).get("parameters") or {}
    problems = asset_spec_problems((spec or {}).get("assets") or [], parameters)
    for name, value in parameters.items():
        if is_secret_ref(value):
            problems.append(
                f"Parameter '{name}' uses a GitHub secret reference, but root_parameter_context.parameters "
                "are stored as non-sensitive NiFi parameters; use a provided parameter context for secrets"
            )
    return problems
