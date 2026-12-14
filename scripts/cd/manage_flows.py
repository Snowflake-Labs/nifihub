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
import contextlib
import os

import nipyapi

from manage_parameters import resolve_value
from safe_exceptions import format_safe_exception


def nifi_api_url(url):
    """Return the NiFi API URL for a runtime base URL, its /nifi UI URL, or its API URL."""
    url = url.rstrip("/")
    if url.endswith("/nifi-api"):
        return url
    if url.endswith("/nifi"):
        url = url[: -len("/nifi")]
    return url + "/nifi-api"


def configure_nifi(runtime_url, pat=None, nifi_auth=None):
    """Connect nipyapi to a NiFi runtime.

    Args:
        runtime_url: runtime base URL, its /nifi UI URL, or its /nifi-api URL.
        pat: Bearer token (Snowflake PAT). Used when nifi_auth is not provided.
        nifi_auth: Dict with auth config. Supported types:
            {"type": "username_password", "username": "...", "password": "...",
             "verify_ssl": True}
            Logs in through NiFi's standard OSS token flow.
    """
    config = {"nifi_url": nifi_api_url(runtime_url)}
    if nifi_auth and nifi_auth.get("type") == "username_password":
        config.update(
            nifi_user=nifi_auth["username"],
            nifi_pass=nifi_auth["password"],
            nifi_verify_ssl=nifi_auth.get("verify_ssl", True),
        )
    elif pat:
        config["nifi_bearer_token"] = pat
    nipyapi.profiles.switch(config)


def nifi_auth(rt):
    """The runtime's nifi_auth with secrets and vars resolved, or None to use NIFI_RUNTIME_PAT."""
    auth = rt.get("nifi_auth")
    if not auth:
        return None
    return {
        "type": auth["type"],
        "username": resolve_value(auth["username"]),
        "password": resolve_value(auth["password"]),
        "verify_ssl": auth.get("verify_ssl", True),
    }


def _disconnect():
    nipyapi.security.reset_service_connections()
    nipyapi.config.nifi_config.host = None


@contextlib.contextmanager
def nifi_session(rt, runtime_url, pat=None):
    """Connect nipyapi to one runtime for the duration of the block.

    nipyapi holds a single global connection, so all NiFi work for a runtime
    runs inside its session. On exit the connection is cleared: a NiFi call made
    outside any session fails rather than reaching the last runtime used.
    The token is pat, else NIFI_RUNTIME_PAT; rt's nifi_auth, when set, wins.
    """
    label = rt.get("name") or runtime_url
    try:
        configure_nifi(runtime_url, pat=pat or os.environ.get("NIFI_RUNTIME_PAT", ""), nifi_auth=nifi_auth(rt))
    except Exception as exc:
        _disconnect()
        raise RuntimeError(f"Failed to connect to NiFi for '{label}': {format_safe_exception(exc)}") from None
    try:
        yield
    finally:
        _disconnect()


def require_session(runtime_url):
    """Raise unless nipyapi is connected to runtime_url."""
    if nipyapi.config.nifi_config.host != nifi_api_url(runtime_url):
        raise RuntimeError(f"NiFi is not connected to {nifi_api_url(runtime_url)}; refusing to apply")


def list_flow_pgs():
    """The process groups directly under root, which are the flows NiFi Hub manages."""
    return nipyapi.canvas.get_flow("root").process_group_flow.flow.process_groups or []


def find_flow_pg_by_name(pg_name):
    """The flow process group with exactly this name, or None; several with the name raise."""
    matches = [pg for pg in list_flow_pgs() if pg.component.name == pg_name]
    if len(matches) > 1:
        raise RuntimeError(f"Several process groups under root are named '{pg_name}'; rename them to be unique")
    return matches[0] if matches else None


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


def reconcile_flows(flows, registry_client_name):
    """Idempotent reconcile: create missing PGs, update version-mismatched PGs, skip up-to-date ones.

    Updating first reverts local changes, so the flow matches the registry version exactly.
    """
    rc = nipyapi.utils.resolve_entity(
        registry_client_name, nipyapi.versioning.get_registry_client,
        nipyapi.nifi.FlowRegistryClientEntity, greedy=False, identifier_type="name",
    )

    for flow_spec in flows:
        pg_name, bucket, flow_name = flow_spec["name"], flow_spec["bucket"], flow_spec["flow"]
        desired_version = resolve_version(rc.id, bucket, flow_name, flow_spec["version"])

        pg = find_flow_pg_by_name(pg_name)
        if not pg:
            strategy = "REPLACE" if flow_spec.get("dedicated_parameter_context", False) else "KEEP_EXISTING"
            print(f"[flow] Importing {bucket}/{flow_name} '{desired_version}' as '{pg_name}' (param context: {strategy})...")
            root_id = nipyapi.canvas.get_root_pg_id()
            result = nipyapi.versioning.deploy_git_registry_flow(
                rc.id, bucket, flow_name, root_id,
                location=nipyapi.layout.suggest_pg_position(root_id),
                version=desired_version, parameter_context_handling=strategy, name=pg_name,
            )
            print(f"[flow] Imported '{pg_name}' (pg_id={result.id})")
            continue

        vci = pg.component.version_control_information
        current_version = vci.version if vci else None
        if current_version == desired_version:
            print(f"[flow] '{pg_name}' already at '{desired_version}' -- no change")
            continue
        print(f"[flow] '{pg_name}' is at '{current_version}', reverting local changes and updating to '{desired_version}'...")
        try:
            nipyapi.versioning.revert_flow_ver(pg, wait=True)
        except Exception as e:
            print(f"[flow] Revert skipped or failed: {format_safe_exception(e)}")
        nipyapi.versioning.update_git_flow_ver(pg.id, target_version=str(desired_version), identifier_type="id")
        print(f"[flow] Updated '{pg_name}' to '{desired_version}'")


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


def delete_flows(flows):
    """Delete process groups for flows that were removed from config."""
    for flow_spec in flows:
        pg_name = flow_spec["name"]
        try:
            pg = find_flow_pg_by_name(pg_name)
        except Exception as exc:
            raise RuntimeError(
                f"Failed to locate process group '{pg_name}' for delete: {format_safe_exception(exc)}"
            ) from None
        if not pg:
            print(f"[flow] '{pg_name}' not found, skipping delete")
            continue
        print(f"[flow] Deleting process group '{pg_name}' ({pg.id})...")
        try:
            nipyapi.canvas.delete_process_group(pg.id, force=True, identifier_type="id")
        except Exception as exc:
            raise RuntimeError(
                f"Failed to delete process group '{pg_name}': {format_safe_exception(exc)}"
            ) from None
        print(f"[flow] Deleted process group '{pg_name}'")
