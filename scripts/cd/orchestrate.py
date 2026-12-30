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
import os
import sys

from manage_deployment import (
    create_deployment, alter_deployment, delete_deployment, describe_deployment
)
from manage_eai import create_runtime_eai, delete_runtime_eai, eai_name_for_runtime, namespaced_nr_name
from manage_eai import create_network_rule, alter_network_rule, drop_network_rule
from manage_runtime import (
    create_runtime, alter_runtime, delete_runtime, describe_runtime, get_runtime_url,
    suspend_runtime, resume_runtime
)
from environment_config import resolve_value, runtime_is_url_managed
from manage_flows import nifi_session
from nifi_runtime import apply_nifi, remove_runtime_nifi
from safe_exceptions import format_safe_exception
from snowflake_sql import col, conn_from_env, log_session_identity
from manage_connectors import (
    create_connector, connector_exists, describe_connector,
    apply_connector_config, get_connector_config, put_connector_config,
    upload_connector_asset, download_asset, start_connector, stop_connector,
    delete_connector, get_connector_config_uri, add_live_version,
    commit_connector, wait_for_connector
)


def _runtime_url(rt, conn):
    return get_runtime_url(rt["name"], rt.get("database"), rt.get("schema"), url=rt.get("url"), **conn)


def _format_blocked_entries(entries):
    parts = []
    for entry in entries:
        labels = []
        if entry.get("parameter"):
            labels.append(str(entry["parameter"]))
        if entry.get("name"):
            labels.append(str(entry["name"]))
        if not labels:
            labels.append("<unknown>")
        messages = [str(message) for message in entry.get("messages", [])] or ["blocked"]
        parts.append(f"{' -> '.join(labels)}: {'; '.join(messages)}")
    return "; ".join(parts)


def _reconcile_connectors(rt, conn):
    connectors = rt.get("connectors", [])
    if not connectors:
        return
    database = rt["database"]
    schema = rt["schema"]
    runtime_name = rt["name"]

    for c in connectors:
        name = c["name"]
        definition = c["definition"]
        is_new = not connector_exists(name, database, schema, **conn)

        if is_new:
            create_connector(
                name, runtime_name, database, schema, definition,
                display_name=c.get("display_name"),
                comment=c.get("comment"),
                **conn
            )
            wait_for_connector(name, database, schema, "STOPPED", **conn)
        else:
            desc = describe_connector(name, database, schema, **conn)
            status = col(desc, "status")
            if status in ("STARTING", "CREATING", "STOPPING"):
                print(f"[connector] {name} is in {status} state — skipping reconciliation")
                continue
            if status == "RUNNING":
                stop_connector(name, database, schema, **conn)
            live_uri = get_connector_config_uri(name, database, schema, **conn)
            if not live_uri:
                add_live_version(name, database, schema, **conn)

        config_json = get_connector_config(name, database, schema, **conn)
        if not config_json:
            print(f"[connector] WARNING: Could not retrieve config for {name}")
            continue

        params = c.get("parameters", {})
        resolved_params = {}
        for k, v in params.items():
            resolved_params[k] = resolve_value(v) if v else v

        for asset in c.get("assets", []):
            if asset.get("parameter"):
                resolved_params[asset["parameter"]] = asset["name"]

        config_json = apply_connector_config(config_json, resolved_params)

        for asset in c.get("assets", []):
            import tempfile as _tf
            tmp_dir = _tf.mkdtemp()
            local_path = os.path.join(tmp_dir, asset["name"])
            download_asset(asset["url"], local_path)
            upload_connector_asset(name, database, schema, local_path, asset["name"], **conn)

        put_connector_config(name, database, schema, config_json, **conn)
        commit_connector(name, database, schema, **conn)
        wait_for_connector(name, database, schema, "STOPPED", **conn)

        if c.get("start"):
            start_connector(name, database, schema, **conn)
        elif "start" in c and not c["start"]:
            stop_connector(name, database, schema, **conn)


def _delete_connectors(connectors, database, schema, conn):
    if not connectors:
        return
    for c in connectors:
        if connector_exists(c["name"], database, schema, **conn):
            stop_connector(c["name"], database, schema, **conn)
            delete_connector(c["name"], database, schema, **conn)
        else:
            print(f"[connector] {c['name']} not found — skipping delete")


def apply_deployment_creates(created_deps, conn, errors):
    for dep in created_deps:
        runtimes = dep.get("runtimes_to_create", [])
        som_needed = any(not runtime_is_url_managed(rt) for rt in runtimes)
        if som_needed:
            create_deployment(
                dep["name"], dep.get("deployment_type", "SNOWFLAKE"),
                display_name=dep.get("display_name"),
                comment=dep.get("comment"),
                **conn
            )
        else:
            print(f"[orchestrate] Deployment {dep['name']} has only URL-managed runtimes — skipping SOM create")
        for rt in runtimes:
            try:
                apply_runtime_create(dep["name"], rt, conn)
            except Exception as e:
                msg = f"Runtime {rt['name']} create failed: {format_safe_exception(e)}"
                print(f"[orchestrate] ERROR: {msg}")
                errors.append(msg)


def apply_runtime_create(deployment_name, rt, conn):
    database = rt["database"]
    schema = rt["schema"]

    if not runtime_is_url_managed(rt):
        eai = create_runtime_eai(
            rt["name"], rt.get("network_rules", []),
            database, schema, execute_as_role=rt.get("execute_as_role"), **conn
        )
        create_runtime(
            rt["name"], deployment_name, database, schema,
            rt["node_type"], rt["min_nodes"], rt["max_nodes"],
            rt["execute_as_role"],
            eai_names=[eai],
            display_name=rt.get("display_name"),
            comment=rt.get("comment"),
            **conn
        )
    else:
        print(f"[orchestrate] Runtime {rt['name']} has explicit URL — skipping SOM API create")

    if rt.get("suspend"):
        if not runtime_is_url_managed(rt):
            suspend_runtime(rt["name"], database, schema, **conn)
        print(f"[orchestrate] Runtime {rt['name']} has suspend=true — skipping NiFi reconciliation")
        return

    if rt.get("reconcile") is False:
        print(f"[orchestrate] Runtime {rt['name']} has reconcile=false — skipping NiFi reconciliation")
        return

    runtime_url = _runtime_url(rt, conn)
    if not runtime_url:
        print(f"[orchestrate] No runtime URL for {rt['name']} — skipping registry and flow setup")
        return

    with nifi_session(rt, runtime_url):
        apply_nifi(rt, runtime_url)
    _reconcile_connectors(rt, conn)


def apply_deployment_modifications(modified_deps, conn, errors):
    for dep in modified_deps:
        rtc = dep.get("runtime_changes", {})
        all_rts = (rtc.get("created", [])
                   + [m["new"] for m in rtc.get("modified", [])]
                   + rtc.get("deleted", []))
        som_needed = any(not runtime_is_url_managed(rt) for rt in all_rts)

        if som_needed and describe_deployment(dep["name"], **conn) is None:
            print(f"[orchestrate] Deployment {dep['name']} not found for role {conn['role']} — falling back to CREATE")
            all_create = rtc.get("created", []) + [m["new"] for m in rtc.get("modified", [])]
            fallback = {**dep, "runtimes_to_create": all_create}
            apply_deployment_creates([fallback], conn, errors)
            continue

        if som_needed and dep.get("changed_fields"):
            alter_deployment(dep["name"], dep["changed_fields"], **conn)

        for rt in rtc.get("created", []):
            try:
                apply_runtime_create(dep["name"], rt, conn)
            except Exception as e:
                msg = f"Runtime {rt['name']} create failed: {format_safe_exception(e)}"
                print(f"[orchestrate] ERROR: {msg}")
                errors.append(msg)

        for mod in rtc.get("modified", []):
            rt_new = mod["new"]
            rt_old = mod.get("old", rt_new)
            try:
                if not runtime_is_url_managed(rt_new):
                    exists = (
                        describe_runtime(rt_old["name"], rt_old["database"], rt_old["schema"], **conn) is not None
                        or describe_runtime(rt_new["name"], rt_new["database"], rt_new["schema"], **conn) is not None
                    )
                    if not exists:
                        print(f"[orchestrate] Runtime {rt_new['name']} not found for role {conn['role']} "
                              "— falling back to CREATE")
                        apply_runtime_create(dep["name"], rt_new, conn)
                        continue
                apply_runtime_modification(mod, conn)
            except Exception as e:
                msg = f"Runtime {rt_new['name']} modify failed: {format_safe_exception(e)}"
                print(f"[orchestrate] ERROR: {msg}")
                errors.append(msg)

        for rt in rtc.get("deleted", []):
            try:
                if not runtime_is_url_managed(rt):
                    if describe_runtime(rt["name"], rt["database"], rt["schema"], **conn) is None:
                        print(f"[orchestrate] Runtime {rt['name']} not found for role {conn['role']} — skipping delete")
                        continue
                else:
                    print(f"[orchestrate] Runtime {rt['name']} has explicit URL — skipping SOM API delete (NiFi cleanup only)")
                _delete_connectors(rt.get("connectors", []), rt["database"], rt["schema"], conn)
                runtime_url = _runtime_url(rt, conn)
                if runtime_url:
                    with nifi_session(rt, runtime_url):
                        remove_runtime_nifi(rt, runtime_url)
                if not runtime_is_url_managed(rt):
                    delete_runtime(rt["name"], rt["database"], rt["schema"], **conn)
                    delete_runtime_eai(
                        rt["name"], rt.get("network_rules", []),
                        database=rt["database"], schema=rt["schema"], **conn
                    )
            except Exception as e:
                msg = f"Runtime {rt['name']} delete failed: {format_safe_exception(e)}"
                print(f"[orchestrate] ERROR: {msg}")
                errors.append(msg)


def apply_runtime_modification(mod, conn):
    rt = mod["new"]
    database = rt["database"]
    schema = rt["schema"]
    som = not runtime_is_url_managed(rt)
    suspend_change = None

    if som:
        nr_changes = mod.get("network_rule_changes", {})
        nr_created_or_deleted = any(nr_changes.get(k) for k in ("created", "deleted"))
        for nr in nr_changes.get("created", []):
            create_network_rule(namespaced_nr_name(rt["name"], nr["name"]), nr["type"], nr["mode"], nr["values"],
                               database, schema, **conn)
        for nr in nr_changes.get("deleted", []):
            drop_network_rule(namespaced_nr_name(rt["name"], nr["name"]), database, schema, **conn)
        for nr_mod in nr_changes.get("modified", []):
            nr_new = nr_mod["new"]
            alter_network_rule(namespaced_nr_name(rt["name"], nr_new["name"]), nr_new["values"],
                               database, schema, **conn)
        if nr_created_or_deleted:
            create_runtime_eai(
                rt["name"], rt.get("network_rules", []),
                database, schema, execute_as_role=rt.get("execute_as_role"), **conn
            )
            eai = eai_name_for_runtime(rt["name"])
            alter_runtime(rt["name"], database, schema, {},
                          eai_names=[eai], **conn)

        changed_fields = mod.get("changed_fields", {})
        suspend_change = changed_fields.pop("suspend", None)

        if suspend_change and not suspend_change["new"]:
            resume_runtime(rt["name"], database, schema, **conn)

        if changed_fields:
            if rt.get("network_rules") or nr_created_or_deleted:
                create_runtime_eai(
                    rt["name"], rt.get("network_rules", []),
                    database, schema, execute_as_role=rt.get("execute_as_role"), **conn
                )
            eai = eai_name_for_runtime(rt["name"])
            alter_runtime(rt["name"], database, schema, changed_fields,
                          eai_names=[eai], **conn)

    runtime_url = _runtime_url(rt, conn)
    if not runtime_url:
        print(f"[orchestrate] No runtime URL for {rt['name']} — skipping registry and flow updates")
        return

    if rt.get("suspend"):
        print(f"[orchestrate] Runtime {rt['name']} has suspend=true — skipping NiFi reconciliation")
        return

    blocked_bindings = mod.get("service_binding_changes", {}).get("blocked", [])
    if blocked_bindings:
        details = "; ".join(
            f"{entry['flow']} / {entry['target']}: {'; '.join(entry.get('messages', []))}"
            for entry in blocked_bindings
        )
        raise RuntimeError(f"Service binding live-state read failed; refusing to apply runtime '{rt['name']}': {details}")

    blocked_root_parameter_context = mod.get("root_parameter_context_changes", {}).get("blocked", [])
    if blocked_root_parameter_context:
        raise RuntimeError(
            "Root parameter context live-state read failed; refusing to apply runtime "
            f"'{rt['name']}': {_format_blocked_entries(blocked_root_parameter_context)}"
        )

    removed = {
        "flows": mod.get("flow_changes", {}).get("deleted"),
        "parameter_providers": mod.get("parameter_provider_changes", {}).get("deleted"),
        "controller_services": mod.get("controller_service_changes", {}).get("deleted"),
        "root_pg_controller_services": mod.get("root_pg_controller_service_changes", {}).get("deleted"),
        "flow_registries": mod.get("flow_registry_changes", {}).get("deleted"),
    }
    with nifi_session(rt, runtime_url):
        apply_nifi(rt, runtime_url, removed)
    _reconcile_connectors(rt, conn)

    connector_changes = mod.get("connector_changes", {})
    if connector_changes.get("deleted"):
        _delete_connectors(connector_changes["deleted"], database, schema, conn)

    if suspend_change and suspend_change["new"]:
        suspend_runtime(rt["name"], database, schema, **conn)


def apply_deployment_deletes(deleted_deps, conn, errors):
    for dep in deleted_deps:
        for rt in dep.get("runtimes_to_delete", []):
            try:
                runtime_url = _runtime_url(rt, conn)
                if runtime_url:
                    with nifi_session(rt, runtime_url):
                        remove_runtime_nifi(rt, runtime_url)
                _delete_connectors(rt.get("connectors", []), rt["database"], rt["schema"], conn)

                if not runtime_is_url_managed(rt):
                    delete_runtime(rt["name"], rt["database"], rt["schema"], **conn)
                    delete_runtime_eai(
                        rt["name"], rt.get("network_rules", []),
                        database=rt["database"], schema=rt["schema"], **conn
                    )
            except Exception as e:
                msg = f"Runtime {rt['name']} delete failed: {format_safe_exception(e)}"
                print(f"[orchestrate] ERROR: {msg}")
                errors.append(msg)

        som_rts = [rt for rt in dep.get("runtimes_to_delete", []) if not runtime_is_url_managed(rt)]
        if som_rts:
            delete_deployment(dep["name"], **conn)
        else:
            print(f"[orchestrate] Deployment {dep['name']} has only URL-managed runtimes — skipping deployment delete")


def orchestrate(changes_path):
    with open(changes_path) as f:
        changes = json.load(f)

    conn = conn_from_env(required=False)
    log_session_identity(**conn)
    deployments = changes.get("deployments", {})
    errors = []

    apply_deployment_creates(deployments.get("created", []), conn, errors)
    apply_deployment_modifications(deployments.get("modified", []), conn, errors)
    apply_deployment_deletes(deployments.get("deleted", []), conn, errors)

    if errors:
        print(f"\n[orchestrate] Completed with {len(errors)} error(s):")
        for i, err in enumerate(errors, 1):
            print(f"  {i}. {err}")
        sys.exit(1)
    else:
        print("[orchestrate] All changes applied successfully")


def main():
    parser = argparse.ArgumentParser(description="Orchestrate environment changes")
    parser.add_argument("changes", help="Path to changes JSON from translate_live_diff.py")
    args = parser.parse_args()

    orchestrate(args.changes)


if __name__ == "__main__":
    main()