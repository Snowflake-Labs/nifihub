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

from manage_flows import configure_nifi
from manage_parameters import resolve_value


def list_root_pg_controller_services():
    """The controller services defined in the root process group itself."""
    return nipyapi.canvas.list_all_controllers("root", descendants=False, include_ancestors=False) or []


def _find(name, root_pg):
    """The service with exactly this name in its scope, or None; several with the name raise."""
    if root_pg:
        getter = lambda n, identifier_type, greedy: nipyapi.utils.filter_obj(  # noqa: E731
            list_root_pg_controller_services(), n, identifier_type, greedy=greedy
        )
    else:
        getter = nipyapi.canvas.get_management_controller
    return nipyapi.utils.resolve_entity(
        name, getter, nipyapi.nifi.ControllerServiceEntity,
        strict="ambiguous", greedy=False, identifier_type="name",
    )


def reconcile_controller_services(services, runtime_url, nifi_pat, nifi_auth=None, root_pg=False):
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
    configure_nifi(runtime_url, pat=nifi_pat, nifi_auth=nifi_auth)
    label = "root-pg-cs" if root_pg else "cs"
    root = nipyapi.canvas.get_process_group(nipyapi.canvas.get_root_pg_id(), "id") if root_pg else None
    for spec in resolved:
        options = dict(properties=spec["properties"] or None, bundle=spec.get("bundle"), allow_dynamic=True)
        if root_pg:
            cs = nipyapi.canvas.ensure_controller(root, spec["name"], spec["type"], **options)
        else:
            cs = nipyapi.canvas.ensure_management_controller(spec["name"], spec["type"], **options)
        print(f"[{label}] '{cs.component.name}' {cs.component.state} (id={cs.id}, revision={cs.revision.version})")


def delete_controller_services(services, runtime_url, nifi_pat, nifi_auth=None, root_pg=False):
    """Disable and delete services; a service that does not exist counts as deleted."""
    configure_nifi(runtime_url, pat=nifi_pat, nifi_auth=nifi_auth)
    label = "root-pg-cs" if root_pg else "cs"
    for spec in services:
        cs = _find(spec["name"], root_pg)
        if not cs:
            print(f"[{label}] '{spec['name']}' not found, skipping delete")
            continue
        nipyapi.canvas.delete_controller(cs, force=True)
        print(f"[{label}] Deleted '{spec['name']}'")
