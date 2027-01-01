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

from environment_config import resolve_value


def _find(name, root_pg):
    """The service with exactly this name in its scope, or None; several with the name raise."""
    if root_pg:
        return nipyapi.canvas.get_controller(
            name, parent_pg="root", descendants=False, include_ancestors=False, include_reporting_tasks=False,
            greedy=False, strict="ambiguous",
        )
    return nipyapi.canvas.get_management_controller(name, greedy=False, strict="ambiguous")


def reconcile_controller_services(services, root_pg=False):
    """Create missing services, write changed properties, and enable them.

    root_pg: services live in the root process group, else at controller level.
    Every secret and variable is resolved before NiFi is contacted, so a missing
    one fails with nothing written. A property the service type does not define
    is set as a dynamic property.
    """
    resolved = [
        {**spec, "properties": {k: resolve_value(v) for k, v in (spec.get("properties") or {}).items()}}
        for spec in services
    ]
    label = "root-pg-cs" if root_pg else "cs"
    root = nipyapi.canvas.get_process_group(nipyapi.canvas.get_root_pg_id(), "id") if root_pg else None
    for spec in resolved:
        options = dict(properties=spec["properties"] or None, bundle=spec.get("bundle"), allow_dynamic=True)
        if root_pg:
            cs = nipyapi.canvas.ensure_controller(root, spec["name"], spec["type"], **options)
        else:
            cs = nipyapi.canvas.ensure_management_controller(spec["name"], spec["type"], **options)
        print(f"[{label}] '{cs.component.name}' {cs.component.state} (id={cs.id}, revision={cs.revision.version})")


def delete_controller_services(services, root_pg=False):
    """Disable and delete services; a service that does not exist counts as deleted."""
    label = "root-pg-cs" if root_pg else "cs"
    for spec in services:
        cs = _find(spec["name"], root_pg)
        if not cs:
            print(f"[{label}] '{spec['name']}' not found, skipping delete")
            continue
        nipyapi.canvas.delete_controller(cs, force=True)
        print(f"[{label}] Deleted '{spec['name']}'")
