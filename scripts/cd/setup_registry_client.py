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


def find_registry_client(name, required=False):
    """The registry client with exactly this name, or None; several with the name raise.

    required: raise when there is none, too.
    """
    return nipyapi.utils.resolve_entity(
        name, nipyapi.versioning.get_registry_client, nipyapi.nifi.FlowRegistryClientEntity,
        strict=True if required else "ambiguous", greedy=False, identifier_type="name",
    )


def _resolve_type(type_override):
    """Return type_override if set, otherwise auto-detect first GitHub/Git-based type."""
    if type_override:
        return type_override
    all_types = [t.type for t in (nipyapi.versioning.list_registry_client_types() or [])]
    print(f"[registry] Available Flow Registry Client types: {all_types}")
    for frc_type in all_types:
        if "github" in frc_type.lower():
            return frc_type
    for frc_type in all_types:
        if "git" in frc_type.lower():
            return frc_type
    raise RuntimeError("Git-based Flow Registry Client type not found on runtime")


def setup(name, properties, type_override=None):
    """Provision or update a Flow Registry Client on the connected runtime.

    Config is the source of truth: properties it no longer sets are cleared (NiFi
    ignores None for required properties). NiFi cannot change a client's type, so
    a client of another type is deleted and recreated.

    Args:
        name: Registry client name in NiFi.
        properties: Dict of key-value properties for the API (sensitive values
            such as PAT must be injected by the caller before passing here).
        type_override: Optional fully-qualified Java type. Auto-detected if None.
    """
    desired_type = _resolve_type(type_override)
    existing = find_registry_client(name)
    if existing and existing.component.type != desired_type:
        print(f"[registry] '{name}' is {existing.component.type}, not {desired_type}: deleting and recreating")
        nipyapi.versioning.delete_registry_client(existing)
        existing = None
    if existing:
        live = existing.component.properties or {}
        cleared = [k for k, v in live.items() if v is not None and k not in properties]
        print(f"[registry] Updating Flow Registry Client '{name}'"
              + (f" (clearing {cleared})" if cleared else "") + "...")
        return nipyapi.versioning.update_registry_client(
            existing, properties={**{k: None for k in cleared}, **properties}
        )
    print(f"[registry] Creating Flow Registry Client '{name}' (type={desired_type})...")
    result = nipyapi.versioning.create_registry_client(name=name, reg_type=desired_type, properties=properties)
    print(f"[registry] Created Flow Registry Client '{name}' (id={result.id})")
    return result
