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


def find_flow_pg_by_name(pg_name):
    """The process group directly under root with exactly this name, or None; several with the name raise.

    The groups directly under root are the flows NiFi Hub manages.
    """
    return nipyapi.utils.resolve_entity(
        pg_name,
        lambda name, identifier_type, greedy: nipyapi.utils.filter_obj(
            nipyapi.canvas.list_all_process_groups("root", descendants=False), name, identifier_type, greedy=greedy),
        nipyapi.nifi.ProcessGroupEntity, strict="ambiguous", greedy=False, identifier_type="name",
    )


def reconcile_flows(flows, registry_client_name):
    """Import missing flows and bring existing ones to their declared version.

    "latest" is passed to nipyapi as no version, which resolves it. A flow that
    must change version has its local changes reverted first, as NiFi requires;
    a flow already at its version keeps them (service bindings are local changes).
    """
    rc = nipyapi.utils.resolve_entity(
        registry_client_name, nipyapi.versioning.get_registry_client,
        nipyapi.nifi.FlowRegistryClientEntity, greedy=False, identifier_type="name",
    )

    for flow_spec in flows:
        pg_name, bucket, flow_name = flow_spec["name"], flow_spec["bucket"], flow_spec["flow"]
        target = None if flow_spec["version"] == "latest" else str(flow_spec["version"])
        label = target or "latest"

        pg = find_flow_pg_by_name(pg_name)
        if not pg:
            strategy = "REPLACE" if flow_spec.get("dedicated_parameter_context", False) else "KEEP_EXISTING"
            print(f"[flow] Importing {bucket}/{flow_name} '{label}' as '{pg_name}' (param context: {strategy})...")
            root_id = nipyapi.canvas.get_root_pg_id()
            result = nipyapi.versioning.deploy_git_registry_flow(
                rc.id, bucket, flow_name, root_id,
                location=nipyapi.layout.suggest_pg_position(root_id),
                version=target, parameter_context_handling=strategy, name=pg_name,
            )
            print(f"[flow] Imported '{pg_name}' (pg_id={result.id})")
            continue

        vci = pg.component.version_control_information
        before = vci.version if vci else None
        nipyapi.versioning.update_git_flow_ver(
            pg.id, target_version=target, identifier_type="id", revert_local_changes=True)
        after = nipyapi.versioning.get_version_info(pg).version_control_information.version
        if after == before:
            print(f"[flow] '{pg_name}' already at '{after}' ({label}) -- no change")
        else:
            print(f"[flow] Updated '{pg_name}' from '{before}' to '{after}' ({label})")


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
