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
import argparse
import json

import nipyapi

from manage_flows import configure_nifi
from manage_parameters import resolve_value


def list_controller_services():
    return nipyapi.canvas.list_all_management_controllers() or []


def find_controller_service_by_name(name):
    """Return the controller-level service with this exact name, or None."""
    return _single(nipyapi.canvas.get_management_controller(name, greedy=False), name)


def _single(found, name):
    if isinstance(found, list):
        raise RuntimeError(f"Several controller services are named '{name}'")
    return found or None


def _resolve_service_specs(services):
    resolved = []
    for service in services:
        resolved.append({
            **service,
            "properties": {
                name: resolve_value(value)
                for name, value in (service.get("properties") or {}).items()
            },
        })
    return resolved


def _ensure(svc_spec, ensure_fn, label):
    name = svc_spec["name"]
    cs = ensure_fn(
        name,
        svc_spec["type"],
        properties=svc_spec.get("properties") or None,
        bundle=svc_spec.get("bundle"),
        # a property the type does not define is set as a dynamic property
        allow_dynamic=True,
    )
    print(f"[{label}] '{name}' {cs.component.state} (id={cs.id}, revision={cs.revision.version})")
    return cs


def reconcile_controller_services(services, runtime_url, nifi_pat, nifi_auth=None):
    """Create missing services, write changed properties, and enable them."""
    services = _resolve_service_specs(services)
    configure_nifi(runtime_url, pat=nifi_pat, nifi_auth=nifi_auth)
    for svc_spec in services:
        _ensure(svc_spec, nipyapi.canvas.ensure_management_controller, "cs")


def delete_controller_services(services, runtime_url, nifi_pat, nifi_auth=None):
    """Disable and delete controller services."""
    configure_nifi(runtime_url, pat=nifi_pat, nifi_auth=nifi_auth)
    for svc_spec in services:
        name = svc_spec["name"]
        cs = find_controller_service_by_name(name)
        if not cs:
            print(f"[cs] '{name}' not found, skipping delete")
            continue
        nipyapi.canvas.delete_controller(cs, force=True)
        print(f"[cs] Deleted '{name}'")


# ---------------------------------------------------------------------------
# Root process group-scoped controller services
# ---------------------------------------------------------------------------

def _root_pg():
    return nipyapi.canvas.get_process_group(nipyapi.canvas.get_root_pg_id(), "id")


def list_root_pg_controller_services():
    """List controller services created inside the root process group."""
    return nipyapi.canvas.list_all_controllers(
        nipyapi.canvas.get_root_pg_id(), descendants=False, include_ancestors=False
    ) or []


def find_root_pg_controller_service_by_name(name):
    """Return the root process group service with this exact name, or None."""
    matches = [cs for cs in list_root_pg_controller_services() if cs.component.name == name]
    return _single(matches if len(matches) > 1 else (matches[0] if matches else None), name)


def reconcile_root_pg_controller_services(services, runtime_url, nifi_pat, nifi_auth=None):
    """Create missing root process group services, write changed properties, and enable them."""
    services = _resolve_service_specs(services)
    configure_nifi(runtime_url, pat=nifi_pat, nifi_auth=nifi_auth)
    root = _root_pg()
    for svc_spec in services:
        _ensure(
            svc_spec,
            lambda name, *args, **kwargs: nipyapi.canvas.ensure_controller(root, name, *args, **kwargs),
            "root-pg-cs",
        )


def delete_root_pg_controller_services(services, runtime_url, nifi_pat, nifi_auth=None):
    """Disable and delete root process group-scoped controller services."""
    configure_nifi(runtime_url, pat=nifi_pat, nifi_auth=nifi_auth)
    for svc_spec in services:
        name = svc_spec["name"]
        cs = find_root_pg_controller_service_by_name(name)
        if not cs:
            print(f"[root-pg-cs] '{name}' not found, skipping delete")
            continue
        nipyapi.canvas.delete_controller(cs, force=True)
        print(f"[root-pg-cs] Deleted '{name}'")


def main():
    parser = argparse.ArgumentParser(description="Manage controller services on NiFi runtime")
    parser.add_argument("action", choices=["reconcile", "delete"])
    parser.add_argument("--services", required=True, help="JSON array of controller service specs")
    parser.add_argument("--runtime-url", required=True)
    parser.add_argument("--nifi-pat", required=True)
    parser.add_argument("--scope", choices=["controller", "root-pg"], default="controller",
                        help="Scope: controller-level (default) or root process group-scoped")
    args = parser.parse_args()
    services = json.loads(args.services)
    if args.scope == "root-pg":
        reconcile_fn, delete_fn = reconcile_root_pg_controller_services, delete_root_pg_controller_services
    else:
        reconcile_fn, delete_fn = reconcile_controller_services, delete_controller_services
    if args.action == "reconcile":
        reconcile_fn(services, args.runtime_url, args.nifi_pat)
    elif args.action == "delete":
        delete_fn(services, args.runtime_url, args.nifi_pat)


if __name__ == "__main__":
    main()