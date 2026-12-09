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
import urllib.parse
import urllib.request
import ssl
from collections import defaultdict

import certifi
import nipyapi

from manage_flows import configure_nifi
from safe_exceptions import format_safe_exception


ASSET_DOWNLOAD_TIMEOUT_SECONDS = 60
ASSET_DOWNLOAD_MAX_BYTES = 256 * 1024 * 1024

def _entity_id(entity):
    component = getattr(entity, "component", None)
    return getattr(entity, "id", None) or getattr(component, "id", None)


def _component_name(entity):
    component = getattr(entity, "component", None)
    return getattr(component, "name", None) or ""


def _direct_parameter(context_id, param_name):
    """Return (context, parameter DTO or None) for a parameter defined directly in a context."""
    pc = nipyapi.parameters.get_parameter_context(context_id, identifier_type="id")
    for p in (pc.component.parameters or []):
        if p.parameter.name == param_name:
            return pc, p.parameter
    return pc, None


def _validate_asset_specs(assets_spec, scope_name):
    duplicate_names = sorted(name for name, count in _count_values(asset["name"] for asset in assets_spec).items() if count > 1)
    duplicate_parameters = sorted(name for name, count in _count_values(asset["parameter"] for asset in assets_spec).items() if count > 1)
    if duplicate_names:
        raise RuntimeError(f"[assets] Duplicate asset names declared for {scope_name}: {', '.join(duplicate_names)}")
    if duplicate_parameters:
        raise RuntimeError(f"[assets] Multiple assets declared for the same parameter in {scope_name}: {', '.join(duplicate_parameters)}")


def _count_values(values):
    counts = defaultdict(int)
    for value in values:
        counts[value] += 1
    return counts


def _download_file(url):
    parsed = urllib.parse.urlparse(url)
    if parsed.scheme.lower() not in {"http", "https"}:
        raise RuntimeError("[assets] Asset URL must use http or https")
    print(f"[assets] Downloading '{parsed.path.rsplit('/', 1)[-1] or '<asset>'}' ...")
    req = urllib.request.Request(url, headers={"User-Agent": "nifihub-cd/1.0"})
    try:
        ssl_context = ssl.create_default_context(cafile=certifi.where())
        with urllib.request.urlopen(req, timeout=ASSET_DOWNLOAD_TIMEOUT_SECONDS, context=ssl_context) as resp:
            final_url = resp.geturl()
            final_scheme = urllib.parse.urlparse(final_url).scheme.lower()
            if final_scheme not in {"http", "https"}:
                raise RuntimeError("[assets] Asset redirect URL must use http or https")
            content_length = resp.headers.get("Content-Length")
            if content_length and int(content_length) > ASSET_DOWNLOAD_MAX_BYTES:
                raise RuntimeError(
                    f"[assets] Asset exceeds the {ASSET_DOWNLOAD_MAX_BYTES}-byte download limit"
                )
            data = resp.read(ASSET_DOWNLOAD_MAX_BYTES + 1)
    except RuntimeError:
        raise
    except Exception as exc:
        raise RuntimeError(f"[assets] Asset download failed: {format_safe_exception(exc)}") from None
    if len(data) > ASSET_DOWNLOAD_MAX_BYTES:
        raise RuntimeError(f"[assets] Asset exceeds the {ASSET_DOWNLOAD_MAX_BYTES}-byte download limit")
    print(f"[assets] Downloaded {len(data)} bytes")
    return data


def _upload_asset(context_id, filename, data):
    try:
        asset = nipyapi.parameters.upload_asset(context_id, file_bytes=data, filename=filename)
    except Exception as exc:
        raise RuntimeError(
            f"[assets] Failed to upload asset '{filename}' to context '{context_id}': {format_safe_exception(exc)}"
        ) from None
    print(f"[assets] Uploaded asset '{filename}' -> id={asset['id']}")
    return asset


def _bind_asset_to_parameter(context_id, param_name, asset_id, asset_name, description=None, sensitive=None):
    print(f"[assets] Binding parameter '{param_name}' -> asset '{asset_name}' (id={asset_id})")
    param = nipyapi.parameters.prepare_parameter_with_asset(
        param_name, asset_id=asset_id, asset_name=asset_name, description=description,
    )
    if sensitive is not None:
        # keep the live sensitivity; NiFi refuses a change of sensitivity
        param.parameter.sensitive = sensitive
    try:
        nipyapi.parameters.upsert_parameter_to_context(context_id, param, identifier_type="id")
    except Exception as exc:
        raise RuntimeError(
            f"[assets] Failed to bind parameter '{param_name}' to asset '{asset_name}': {format_safe_exception(exc)}"
        ) from None
    print(f"[assets] Parameter '{param_name}' bound to asset '{asset_name}'")


def _reconcile_asset_reference(context_id, param_name, param_dto, asset_name, asset_url):
    """Upload the asset unless the context already holds it, then bind the parameter to it.

    param_dto is the parameter's current definition in the context, or None when the
    parameter does not exist yet; binding creates it.
    """
    existing = {a["name"]: a for a in nipyapi.parameters.list_assets(context_id)}
    existing_asset = existing.get(asset_name)
    description = getattr(param_dto, "description", None)
    sensitive = getattr(param_dto, "sensitive", None)

    if existing_asset and not existing_asset["missing_content"]:
        print(f"[assets] Asset '{asset_name}' already exists (id={existing_asset['id']}) — skipping upload")
        refs = list(getattr(param_dto, "referenced_assets", None) or [])
        if refs and refs[0].id == existing_asset["id"] and refs[0].name == asset_name:
            print(f"[assets] Parameter '{param_name}' already bound to asset '{asset_name}'")
            return
        _bind_asset_to_parameter(context_id, param_name, existing_asset["id"], asset_name, description, sensitive)
        return

    data = _download_file(asset_url)
    asset = _upload_asset(context_id, asset_name, data)
    _bind_asset_to_parameter(context_id, param_name, asset["id"], asset_name, description, sensitive)


def reconcile_flow_assets(pg_id, assets_spec, pg_name=""):
    if not assets_spec:
        return

    _validate_asset_specs(assets_spec, f"flow '{pg_name or pg_id}'")

    pg = nipyapi.canvas.get_process_group(pg_id, "id")
    pc_ref = pg.component.parameter_context
    if not pc_ref:
        print(f"[assets] '{pg_name or pg_id}' has no parameter context — skipping")
        return

    ownership = nipyapi.parameters.get_parameter_ownership_map(pc_ref.id)

    for asset_spec in assets_spec:
        asset_name = asset_spec["name"]
        asset_url = asset_spec["url"]
        param_name = asset_spec["parameter"]

        if param_name not in ownership:
            print(f"[assets] WARNING: parameter '{param_name}' not found in context of '{pg_name}' — skipping asset '{asset_name}'")
            continue

        context_id = ownership[param_name]["context_id"]
        _pc, param_dto = _direct_parameter(context_id, param_name)
        _reconcile_asset_reference(context_id, param_name, param_dto, asset_name, asset_url)


def reconcile_assets(flows_with_assets, runtime_url, nifi_pat):
    configure_nifi(runtime_url, nifi_pat)
    for flow_spec, pg_id in flows_with_assets:
        assets = flow_spec.get("assets")
        if not assets:
            continue
        print(f"[assets] Reconciling assets for '{flow_spec['name']}'...")
        reconcile_flow_assets(pg_id, assets, pg_name=flow_spec["name"])
