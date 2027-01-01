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
import json
import os
import sys
from contextlib import redirect_stdout

from snowflake_sql import col, conn_from_env, log_session_identity
from environment_config import (
    all_configured_runtimes_are_url_managed, deployment_is_url_managed, load_config,
    runtime_is_url_managed,
)
from describe_nifi_state import describe_nifi_state
from manage_connectors import get_connector_config, list_connectors
from manage_deployment import list_deployments
from manage_eai import REGISTRY_NR_BASE_NAME, describe_eai, describe_network_rule, eai_name_for_runtime, namespaced_nr_name
from manage_runtime import describe_runtime, get_runtime_url, list_runtimes
from manage_flows import nifi_session
from safe_exceptions import format_safe_exception


def _extract_connector_params(config_json):
    """Extract parameter values from a connector config.json into a flat dict.

    Returns {param_name: value} where value is:
    - The raw string for STRING_LITERAL parameters
    - The fully qualified secret name for SECRET_REFERENCE parameters
    ASSET_REFERENCE parameters are skipped (managed via assets, not parameters).
    """
    if not config_json:
        return {}
    params = {}
    for section in config_json.get("configuration", []):
        for prop_name, prop_obj in section.get("properties", {}).items():
            vtype = prop_obj.get("valueType", "STRING_LITERAL")
            if vtype == "STRING_LITERAL":
                params[prop_name] = prop_obj.get("value", "") or ""
            elif vtype == "SECRET_REFERENCE":
                params[prop_name] = prop_obj.get("fullyQualifiedSecretName", "") or ""
            # ASSET_REFERENCE: skip — assets are compared separately
    return params


def get_network_rules_for_runtime(runtime_name, database, schema, conn):
    eai_rows = describe_eai(eai_name_for_runtime(runtime_name), **conn)
    if not eai_rows:
        return []

    allowed_nr_str = ""
    for row in eai_rows:
        prop = col(row, "property") or ""
        if prop == "ALLOWED_NETWORK_RULES":
            allowed_nr_str = col(row, "property_value") or ""
            break

    if not allowed_nr_str:
        return []

    nr_fqns = [nr.strip() for nr in allowed_nr_str.split(",") if nr.strip()]

    prefix = f"{runtime_name.upper()}_"
    internal_nr_name = f"OPENFLOW_{runtime_name.upper()}_NR"
    # Registry NR is now namespaced per runtime; also skip legacy un-namespaced form
    namespaced_registry_nr = f"{database}.{schema}.{namespaced_nr_name(runtime_name, REGISTRY_NR_BASE_NAME)}"
    legacy_registry_nr = f"{database}.{schema}.{REGISTRY_NR_BASE_NAME}"

    rules = []
    for nr_fqn in nr_fqns:
        parts = nr_fqn.split(".")
        nr_name = parts[-1] if parts else nr_fqn
        if nr_name.upper() == internal_nr_name.upper():
            continue
        if nr_fqn.upper() in (namespaced_registry_nr.upper(), legacy_registry_nr.upper()):
            continue
        if not nr_fqn.upper().startswith(f"{database}.{schema}.".upper()):
            continue

        desc = describe_network_rule(nr_fqn, **conn)
        if not desc:
            continue

        value_list_str = col(desc, "value_list") or ""
        values = [v.strip() for v in value_list_str.split(",") if v.strip()]

        # Strip the runtime name prefix to recover the logical name used in the YAML config.
        # Namespaced rules are named {RUNTIME_NAME}_{LOGICAL_NAME}; un-namespaced rules
        # (created before this change) are returned as-is for backward compatibility.
        logical_name = nr_name[len(prefix):] if nr_name.upper().startswith(prefix) else nr_name

        rules.append({
            "name": logical_name,
            "type": col(desc, "type") or "HOST_PORT",
            "mode": col(desc, "mode") or "EGRESS",
            "values": values,
        })

    return rules


def removed_deployments(config, previous_config):
    """Deployments in the previous config that the current config no longer lists."""
    current = {d["name"].upper() for d in config.get("deployments", [])}
    return [d for d in (previous_config or {}).get("deployments", []) if d["name"].upper() not in current]


def build_live_state(config_path, conn=None, previous_config_path=None):
    config = load_config(config_path)
    previous_config = load_config(previous_config_path) if previous_config_path else None
    removed = removed_deployments(config, previous_config)

    all_live_deployments = list_deployments(**conn) if conn else []
    all_live_runtimes = list_runtimes(**conn) if conn else []
    all_live_connectors = list_connectors(**conn) if conn else []

    live_state = {"deployments": []}

    targets = [(d, False) for d in config.get("deployments", [])] + [(d, True) for d in removed]
    for dep_cfg, is_removed in targets:
        dep_name = dep_cfg["name"]

        live_dep = None
        for d in all_live_deployments:
            if (col(d, "name") or "").upper() == dep_name.upper():
                live_dep = d
                break

        if not live_dep and is_removed:
            print(f"[live] Deployment {dep_name} removed from config and not found live — nothing to delete")
            continue

        if not live_dep:
            dep_runtimes_cfg = dep_cfg.get("runtimes", [])
            if not deployment_is_url_managed(dep_cfg):
                print(f"[live] Deployment {dep_name} not found for role {conn['role'] if conn else '-'} "
                      "— will be created")
                continue
            dep_entry = {
                "name": dep_name,
                "deployment_type": dep_cfg.get("deployment_type", "SNOWFLAKE"),
                "display_name": dep_cfg.get("display_name", ""),
                "comment": dep_cfg.get("comment", ""),
                "status": "ACTIVE",
                "runtimes": [],
            }
            for rt_cfg in dep_runtimes_cfg:
                rt_name = rt_cfg["name"]
                rt_url = rt_cfg["url"]
                runtime_api_url = get_runtime_url(rt_name, None, None, url=rt_url)
                rt_entry = {
                    "name": rt_name,
                    "database": rt_cfg.get("database", ""),
                    "schema": rt_cfg.get("schema", ""),
                    "status": "ACTIVE",
                    "node_type": "",
                    "min_nodes": 0,
                    "max_nodes": 0,
                    "execute_as_role": rt_cfg.get("execute_as_role", ""),
                    "display_name": rt_cfg.get("display_name", ""),
                    "comment": rt_cfg.get("comment", ""),
                    "network_rules": [],
                    "connectors": [],
                }
                if rt_cfg.get("reconcile") is False:
                    rt_entry["nifi"] = None
                else:
                    try:
                        with nifi_session(rt_cfg, runtime_api_url):
                            rt_entry["nifi"] = describe_nifi_state(
                                desired_flows=rt_cfg.get("flows", []),
                                desired_root_parameter_context=rt_cfg.get("root_parameter_context"),
                            )
                    except Exception as e:
                        print(f"[live] NiFi API error for {rt_name}: {format_safe_exception(e)}", file=sys.stderr)
                        rt_entry["nifi"] = {"error": format_safe_exception(e)}
                dep_entry["runtimes"].append(rt_entry)
            live_state["deployments"].append(dep_entry)
            continue

        dep_entry = {
            "name": col(live_dep, "name"),
            "deployment_type": col(live_dep, "type") or "SNOWFLAKE",
            "display_name": col(live_dep, "display_name") or "",
            "comment": col(live_dep, "comment") or "",
            "status": col(live_dep, "status") or "UNKNOWN",
            "runtimes": [],
        }

        dep_runtimes = [
            r for r in all_live_runtimes
            if (col(r, "deployment") or "").upper() == dep_name.upper()
            and not (col(r, "name") or "").upper().startswith("CI_")
        ]
        seen = {(col(r, "name") or "").upper() for r in dep_runtimes}
        for rt_cfg in dep_cfg.get("runtimes", []):
            if rt_cfg["name"].upper() not in seen and not runtime_is_url_managed(rt_cfg):
                print(f"[live] Runtime {rt_cfg['name']} not found for role {conn['role'] if conn else '-'} "
                      "— will be created")

        for rt in dep_runtimes:
            rt_name = col(rt, "name")
            rt_db = col(rt, "database_name") or col(rt, "database")
            rt_schema = col(rt, "schema_name") or col(rt, "schema")
            rt_status = col(rt, "status") or "UNKNOWN"

            rt_desc = describe_runtime(rt_name, rt_db, rt_schema, **conn)

            rt_entry = {
                "name": rt_name,
                "database": rt_db,
                "schema": rt_schema,
                "status": rt_status,
                "node_type": col(rt, "node_type") or "",
                "min_nodes": int(col(rt, "min_nodes") or 0),
                "max_nodes": int(col(rt, "max_nodes") or 0),
                "execute_as_role": (col(rt_desc, "execute_as_role") if rt_desc else col(rt, "execute_as_role")) or "",
                "display_name": col(rt, "display_name") or "",
                "comment": col(rt, "comment") or "",
                "network_rules": get_network_rules_for_runtime(rt_name, rt_db, rt_schema, conn),
                "connectors": [],
            }

            rt_connectors = [
                c for c in all_live_connectors
                if (col(c, "runtime") or "").upper() == rt_name.upper()
                and (col(c, "database_name") or "").upper() == rt_db.upper()
                and (col(c, "schema_name") or "").upper() == rt_schema.upper()
            ]

            for c in rt_connectors:
                c_name = col(c, "name")
                c_database = col(c, "database_name") or rt_db
                c_schema = col(c, "schema_name") or rt_schema
                live_params = {}
                try:
                    config_json = get_connector_config(c_name, c_database, c_schema, **conn)
                    live_params = _extract_connector_params(config_json)
                except Exception as e:
                    print(f"[live] Could not fetch config for connector {c_name}: {format_safe_exception(e)}", file=sys.stderr)
                rt_entry["connectors"].append({
                    "name": c_name,
                    "definition": col(c, "connector_definition") or "",
                    "status": col(c, "status") or "UNKNOWN",
                    "display_name": col(c, "display_name") or "",
                    "comment": col(c, "comment") or "",
                    "parameters": live_params,
                })

            rt_cfg_match = next(
                (r for r in dep_cfg.get("runtimes", []) if r["name"].upper() == rt_name.upper()),
                None
            )
            skip_nifi = rt_cfg_match and rt_cfg_match.get("reconcile") is False

            nifi_pat = os.environ.get("NIFI_RUNTIME_PAT", "")
            has_nifi_auth = bool(rt_cfg_match and rt_cfg_match.get("nifi_auth"))
            if skip_nifi:
                rt_entry["nifi"] = None
            elif rt_status.upper() == "ACTIVE" and (nifi_pat or has_nifi_auth):
                runtime_api_url = get_runtime_url(
                    rt_name, rt_db, rt_schema, url=(rt_cfg_match or {}).get("url"), row=rt_desc or {}, **conn
                )
                if runtime_api_url:
                    try:
                        with nifi_session(rt_cfg_match or {"name": rt_name}, runtime_api_url):
                            rt_entry["nifi"] = describe_nifi_state(
                                desired_flows=rt_cfg_match.get("flows", []) if rt_cfg_match else [],
                                desired_root_parameter_context=(
                                    rt_cfg_match.get("root_parameter_context") if rt_cfg_match else None),
                            )
                    except Exception as e:
                        print(f"[live] NiFi API error for {rt_name}: {format_safe_exception(e)}", file=sys.stderr)
                        rt_entry["nifi"] = {"error": format_safe_exception(e)}
                else:
                    rt_entry["nifi"] = {"error": "No server URL available"}
            else:
                rt_entry["nifi"] = None

            dep_entry["runtimes"].append(rt_entry)

        if is_removed:
            dep_entry["removed_from_config"] = True
        live_state["deployments"].append(dep_entry)

    return live_state


def main():
    if len(sys.argv) < 2:
        print("Usage: describe_live_state.py <config.yaml> [previous-config.yaml]", file=sys.stderr)
        sys.exit(1)

    config_path = sys.argv[1]
    previous_config_path = sys.argv[2] if len(sys.argv) > 2 else None
    config = load_config(config_path)
    removed = removed_deployments(config, load_config(previous_config_path) if previous_config_path else None)
    url_only = all_configured_runtimes_are_url_managed(config) and all(
        deployment_is_url_managed(d) for d in removed)
    conn = None if url_only else conn_from_env()
    # stdout is the machine-readable JSON contract consumed by diff_live.py.
    # Route diagnostics from nested reconciliation helpers to stderr.
    with redirect_stdout(sys.stderr):
        if conn:
            log_session_identity(**conn)
        state = build_live_state(config_path, conn, previous_config_path)
    json.dump(state, sys.stdout, indent=2)
    print(file=sys.stdout)


if __name__ == "__main__":
    main()