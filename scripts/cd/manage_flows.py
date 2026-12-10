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

from safe_exceptions import format_safe_exception


def configure_nifi(runtime_url, pat=None, nifi_auth=None):
    """Configure nipyapi to connect to a NiFi instance.

    Args:
        runtime_url: NiFi base URL (with or without /nifi-api suffix).
        pat: Bearer token (Snowflake PAT). Used when nifi_auth is not provided.
        nifi_auth: Dict with auth config. Supported types:
            {"type": "username_password", "username": "...", "password": "...",
             "verify_ssl": True}
            When provided, uses nipyapi.security.service_login() to obtain a JWT
            via POST /nifi-api/access/token (standard OSS NiFi auth flow).
    """
    api_url = runtime_url.rstrip("/")
    if api_url.endswith("/nifi"):
        api_url = api_url[:-5]
    if not api_url.endswith("/nifi-api"):
        api_url += "/nifi-api"
    nipyapi.utils.set_endpoint(api_url)

    if nifi_auth and nifi_auth.get("type") == "username_password":
        nipyapi.config.nifi_config.verify_ssl = nifi_auth.get("verify_ssl", True)
        nipyapi.security.service_login(
            service="nifi",
            username=nifi_auth["username"],
            password=nifi_auth["password"],
        )
    elif pat:
        nipyapi.security.set_service_auth_token(token=pat, service="nifi")


def find_registry_client(name):
    """Return the registry client with this exact name, or None; several raise."""
    rc = nipyapi.versioning.get_registry_client(name, identifier_type="name", greedy=False)
    if isinstance(rc, list):
        raise RuntimeError(f"Several Flow Registry Clients are named '{name}'")
    return rc


def get_root_pg_id():
    return nipyapi.canvas.get_root_pg_id()


def resolve_version(registry_client_id, bucket_id, flow_id, version_spec):
    """Resolve a version spec to the actual version string.

    If version_spec is 'latest', fetches all versions from the registry and
    returns the version string of the most recent snapshot (by timestamp).
    Otherwise returns version_spec unchanged.
    """
    if version_spec != "latest":
        return version_spec

    result = nipyapi.versioning.list_git_registry_flow_versions(registry_client_id, bucket_id, flow_id)
    snapshots = result.versioned_flow_snapshot_metadata_set or []
    if not snapshots:
        raise RuntimeError(
            f"No versions found for flow '{flow_id}' in bucket '{bucket_id}'"
        )
    latest = max(
        snapshots,
        key=lambda s: s.versioned_flow_snapshot_metadata.timestamp,
    )
    version = latest.versioned_flow_snapshot_metadata.version
    print(f"[flow] Resolved 'latest' -> '{version}' for {bucket_id}/{flow_id}")
    return version


def list_process_groups(parent_id=None):
    """List the process groups directly inside parent_id (default: root)."""
    if parent_id is None:
        parent_id = get_root_pg_id()
    flow = nipyapi.canvas.get_flow(parent_id)
    return flow.process_group_flow.flow.process_groups or []


def find_flow_pg_by_name(pg_name, parent_id=None):
    for pg in list_process_groups(parent_id):
        if pg.component.name == pg_name:
            return pg
    return None


def import_flow(registry_client_id, bucket, flow_name, version, pg_name, parent_id=None, dedicated_parameter_context=False):
    if parent_id is None:
        parent_id = get_root_pg_id()

    strategy = "REPLACE" if dedicated_parameter_context else "KEEP_EXISTING"
    print(f"[flow] Importing {bucket}/{flow_name} '{version}' as '{pg_name}' (param context: {strategy})...")
    result = nipyapi.versioning.deploy_git_registry_flow(
        registry_client_id,
        bucket,
        flow_name,
        parent_id,
        location=nipyapi.layout.suggest_pg_position(parent_id),
        version=version,
        parameter_context_handling=strategy,
        name=pg_name,
    )
    print(f"[flow] Imported '{pg_name}' (pg_id={result.id})")
    return result


def update_flow_version(pg_entity, new_version):
    vci = pg_entity.component.version_control_information
    print(f"[flow] Updating {vci.bucket_name}/{vci.flow_name} to '{new_version}'...")
    print(f"[flow] Current VCI state: '{vci.state}' — reverting local changes first...")

    try:
        nipyapi.versioning.revert_flow_ver(pg_entity, wait=True)
        print(f"[flow] Reverted local modifications")
    except Exception as e:
        print(f"[flow] Revert skipped or failed: {format_safe_exception(e)}")

    result = nipyapi.versioning.update_git_flow_ver(pg_entity.id, target_version=str(new_version), identifier_type="id")
    print(f"[flow] Updated to '{new_version}'")
    return result


def delete_flow(pg_entity):
    """Stop, empty and delete a flow's process group; nipyapi raises naming what would not stop."""
    name = pg_entity.component.name
    print(f"[flow] Deleting process group '{name}' ({pg_entity.id})...")
    try:
        nipyapi.canvas.delete_process_group(pg_entity.id, force=True, identifier_type="id")
    except Exception as exc:
        raise RuntimeError(
            f"Failed to delete process group '{name}': {format_safe_exception(exc)}"
        ) from None
    print(f"[flow] Deleted process group '{name}'")


def reconcile_flows(flows, registry_client_name, runtime_url, nifi_pat, nifi_auth=None):
    """Idempotent reconcile: create missing PGs, update version-mismatched PGs, skip up-to-date ones."""
    configure_nifi(runtime_url, pat=nifi_pat, nifi_auth=nifi_auth)

    rc = find_registry_client(registry_client_name)
    if not rc:
        raise RuntimeError(f"Flow Registry Client '{registry_client_name}' not found")

    for flow_spec in flows:
        pg_name = flow_spec["name"]
        bucket = flow_spec["bucket"]
        flow_name = flow_spec["flow"]
        version_spec = flow_spec["version"]

        desired_version = resolve_version(rc.id, bucket, flow_name, version_spec)

        pg = find_flow_pg_by_name(pg_name)
        if not pg:
            import_flow(rc.id, bucket, flow_name, desired_version, pg_name,
                        dedicated_parameter_context=flow_spec.get("dedicated_parameter_context", False))
        else:
            vci = pg.component.version_control_information
            current_version = vci.version if vci else None
            if current_version != desired_version:
                print(f"[flow] '{pg_name}' is at '{current_version}', updating to '{desired_version}'...")
                update_flow_version(pg, desired_version)
            else:
                print(f"[flow] '{pg_name}' already at '{desired_version}' -- no change")


def start_flow(pg_id, pg_name=""):
    """Enable controller services in a PG then start all processors.

    Raises if a service does not enable, rather than starting processors that need it.
    """
    label = pg_name or pg_id
    print(f"[flow] Enabling controller services in '{label}'...")
    nipyapi.canvas.schedule_all_controllers(pg_id, True, strict=True, include_ancestors=False)
    print(f"[flow] Starting processors in '{label}'...")
    nipyapi.canvas.schedule_process_group(pg_id, True)
    print(f"[flow] '{label}' started")


def stop_flow(pg_id, pg_name=""):
    """Stop all processors, waiting for their threads to halt, then disable controller services."""
    label = pg_name or pg_id
    print(f"[flow] Stopping processors in '{label}'...")
    nipyapi.canvas.schedule_process_group(pg_id, False)
    print(f"[flow] Disabling controller services in '{label}'...")
    nipyapi.canvas.schedule_all_controllers(pg_id, False, include_ancestors=False)
    print(f"[flow] '{label}' stopped")


def delete_flows(flows, registry_client_name, runtime_url, nifi_pat, nifi_auth=None):
    """Delete process groups for flows that were removed from config."""
    try:
        configure_nifi(runtime_url, pat=nifi_pat, nifi_auth=nifi_auth)
    except Exception as exc:
        raise RuntimeError(
            f"Failed to configure NiFi client for flow delete: {format_safe_exception(exc)}"
        ) from None

    for flow_spec in flows:
        pg_name = flow_spec["name"]
        try:
            pg = find_flow_pg_by_name(pg_name)
        except Exception as exc:
            raise RuntimeError(
                f"Failed to locate process group '{pg_name}' for delete: {format_safe_exception(exc)}"
            ) from None
        if pg:
            delete_flow(pg)
        else:
            print(f"[flow] '{pg_name}' not found, skipping delete")


def main():
    parser = argparse.ArgumentParser(description="Manage flows on NiFi runtime")
    parser.add_argument("action", choices=["reconcile", "delete"])
    parser.add_argument("--flows", required=True, help="JSON array of flow specs")
    parser.add_argument("--registry-client-name", default="nifihub")
    parser.add_argument("--runtime-url", required=True)
    parser.add_argument("--nifi-pat", required=True)
    args = parser.parse_args()

    flows = json.loads(args.flows)
    if args.action == "reconcile":
        reconcile_flows(flows, args.registry_client_name, args.runtime_url, args.nifi_pat)
    elif args.action == "delete":
        delete_flows(flows, args.registry_client_name, args.runtime_url, args.nifi_pat)


if __name__ == "__main__":
    main()