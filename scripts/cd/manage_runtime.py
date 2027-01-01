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
from manage_flows import nifi_api_url
from snowflake_sql import col, describe, fqn, parse_account, run_create, snow_sql, sql_string, wait_status


def create_runtime(name, deployment, database, schema, node_type, min_nodes,
                   max_nodes, execute_as_role, eai_names=None,
                   display_name=None, comment=None, **kwargs):
    runtime_fqn = fqn(database, schema, name)
    sql = (
        f"CREATE OPENFLOW RUNTIME {runtime_fqn} "
        f"IN DEPLOYMENT {deployment} "
        f"NODE_TYPE = {node_type} "
        f"MIN_NODES = {min_nodes} "
        f"MAX_NODES = {max_nodes} "
        f"EXECUTE_AS_ROLE = {execute_as_role}"
    )
    if eai_names:
        eai_list = ", ".join(eai_names)
        sql += f" EXTERNAL_ACCESS_INTEGRATIONS = ({eai_list})"
    if display_name:
        sql += f" DISPLAY_NAME = {sql_string(display_name)}"
    if comment:
        sql += f" COMMENT = {sql_string(comment)}"
    if not run_create(sql, "runtime", runtime_fqn, "ensuring it is ACTIVE", **kwargs):
        resume_runtime(name, database, schema, **kwargs)
        return
    wait_runtime_status(name, database, schema, ["ACTIVE", "CREATE_FAILED", "ACTIVATE_FAILED"], timeout=1200, **kwargs)


def describe_runtime(name, database, schema, **kwargs):
    """The runtime's DESCRIBE row, or None when it does not exist; other failures raise."""
    return describe(f"DESCRIBE OPENFLOW RUNTIME {fqn(database, schema, name)}", **kwargs)


def list_runtimes(**kwargs):
    return snow_sql("SHOW OPENFLOW RUNTIMES IN ACCOUNT", **kwargs) or []


def get_runtime_url(name, database, schema, ignore_errors=False, url=None, row=None, **kwargs):
    """The runtime's NiFi API URL, or "" when it reports no URL.

    url: a configured runtime URL, which takes precedence over what Snowflake reports.
    row: the runtime's DESCRIBE row when the caller already has it, so it is not read again.
    ignore_errors: return "" instead of raising when the DESCRIBE fails, including when
    the runtime does not exist.
    """
    if url:
        return nifi_api_url(url)
    if row is None:
        try:
            row = describe_runtime(name, database, schema, required=True, **kwargs)
        except RuntimeError:
            if ignore_errors:
                return ""
            raise
    server_url = col(row, "server_url")
    if server_url:
        return nifi_api_url(server_url)
    key = col(row, "key")
    if not key:
        return ""
    account_id = parse_account(kwargs.get("account_url", ""))[0].lower().replace("_", "-")
    return f"https://of--{account_id}.snowflakecomputing.app/{key}/nifi-api"


def wait_runtime_status(name, database, schema, target_statuses, timeout=600, **kwargs):
    return wait_status("runtime", fqn(database, schema, name),
                       lambda: describe_runtime(name, database, schema, **kwargs), target_statuses, timeout)


def alter_runtime(name, database, schema, changed_fields, eai_names=None, **kwargs):
    runtime_fqn = fqn(database, schema, name)
    set_clauses = []
    alterable = ("min_nodes", "max_nodes", "execute_as_role", "display_name", "comment")
    for field in alterable:
        if field in changed_fields:
            val = changed_fields[field]["new"]
            if isinstance(val, str) and field in ("display_name", "comment"):
                set_clauses.append(f"{field.upper()} = {sql_string(val)}")
            else:
                set_clauses.append(f"{field.upper()} = {val}")
    if eai_names is not None:
        eai_list = ", ".join(eai_names)
        set_clauses.append(f"EXTERNAL_ACCESS_INTEGRATIONS = ({eai_list})")
    if set_clauses:
        sql = f"ALTER OPENFLOW RUNTIME {runtime_fqn} SET {' '.join(set_clauses)}"
        print(f"[runtime] Altering {runtime_fqn}: {', '.join(set_clauses)}")
        snow_sql(sql, **kwargs)
        print(f"[runtime] Altered {runtime_fqn}")


def suspend_runtime(name, database, schema, **kwargs):
    runtime_fqn = fqn(database, schema, name)
    status = col(describe_runtime(name, database, schema, **kwargs), "status")
    if status == "SUSPENDED":
        print(f"[runtime] {runtime_fqn} already SUSPENDED")
        return
    print(f"[runtime] Suspending {runtime_fqn}...")
    snow_sql(f"ALTER OPENFLOW RUNTIME {runtime_fqn} SUSPEND", **kwargs)
    wait_runtime_status(name, database, schema, ["SUSPENDED", "SUSPEND_FAILED"], **kwargs)


def resume_runtime(name, database, schema, **kwargs):
    runtime_fqn = fqn(database, schema, name)
    status = col(describe_runtime(name, database, schema, **kwargs), "status")
    if status == "ACTIVE":
        print(f"[runtime] {runtime_fqn} already ACTIVE")
        return
    print(f"[runtime] Resuming {runtime_fqn}...")
    snow_sql(f"ALTER OPENFLOW RUNTIME {runtime_fqn} RESUME", **kwargs)
    wait_runtime_status(name, database, schema, ["ACTIVE", "ACTIVATE_FAILED"], **kwargs)


def terminate_runtime(name, database, schema, **kwargs):
    runtime_fqn = fqn(database, schema, name)
    print(f"[runtime] Terminating {runtime_fqn}...")
    snow_sql(f"ALTER OPENFLOW RUNTIME {runtime_fqn} TERMINATE", **kwargs)
    wait_runtime_status(name, database, schema, ["TERMINATED"], **kwargs)


def drop_runtime(name, database, schema, **kwargs):
    runtime_fqn = fqn(database, schema, name)
    print(f"[runtime] Dropping {runtime_fqn}...")
    snow_sql(f"DROP OPENFLOW RUNTIME IF EXISTS {runtime_fqn}", **kwargs)
    print(f"[runtime] Dropped {runtime_fqn}")


def delete_runtime(name, database, schema, **kwargs):
    suspend_runtime(name, database, schema, **kwargs)
    terminate_runtime(name, database, schema, **kwargs)
    drop_runtime(name, database, schema, **kwargs)
