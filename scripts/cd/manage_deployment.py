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
from snowflake_sql import col, describe, run_create, snow_sql, sql_string, wait_status


def create_deployment(name, deployment_type, display_name=None, comment=None, **kwargs):
    sql = f"CREATE OPENFLOW DEPLOYMENT {name} DEPLOYMENT_TYPE = {deployment_type}"
    if display_name:
        sql += f" DISPLAY_NAME = {sql_string(display_name)}"
    if comment:
        sql += f" COMMENT = {sql_string(comment)}"
    if not run_create(sql, "deployment", name, "skipping create", **kwargs):
        return
    wait_deployment_status(name, ["ACTIVE", "CREATE_FAILED"], timeout=1200, **kwargs)


def alter_deployment(name, changed_fields, **kwargs):
    set_clauses = []
    for field in ("display_name", "comment"):
        if field in changed_fields:
            val = changed_fields[field]["new"]
            if val is not None:
                set_clauses.append(f"{field.upper()} = {sql_string(val)}")
    if set_clauses:
        sql = f"ALTER OPENFLOW DEPLOYMENT {name} SET {' '.join(set_clauses)}"
        print(f"[deployment] Altering {name}: {', '.join(set_clauses)}")
        snow_sql(sql, **kwargs)
        print(f"[deployment] Altered {name}")


def describe_deployment(name, **kwargs):
    """The deployment's DESCRIBE row, or None when it does not exist; other failures raise."""
    return describe(f"DESCRIBE OPENFLOW DEPLOYMENT {name}", **kwargs)


def list_deployments(**kwargs):
    return snow_sql("SHOW OPENFLOW DEPLOYMENTS IN ACCOUNT", **kwargs) or []


def wait_deployment_status(name, target_statuses, timeout=600, **kwargs):
    return wait_status("deployment", name, lambda: describe_deployment(name, **kwargs), target_statuses, timeout,
                       interval=10)


def terminate_deployment(name, **kwargs):
    print(f"[deployment] Terminating {name}...")
    snow_sql(f"ALTER OPENFLOW DEPLOYMENT {name} TERMINATE", **kwargs)
    wait_deployment_status(name, ["TERMINATED", "TERMINATE_FAILED"], **kwargs)
    print(f"[deployment] Terminated {name}")


def drop_deployment(name, **kwargs):
    print(f"[deployment] Dropping {name}...")
    snow_sql(f"DROP OPENFLOW DEPLOYMENT IF EXISTS {name}", **kwargs)
    print(f"[deployment] Dropped {name}")


def delete_deployment(name, **kwargs):
    """Terminate the deployment, unless it already is, then drop it."""
    if col(describe_deployment(name, **kwargs), "status") != "TERMINATED":
        terminate_deployment(name, **kwargs)
    drop_deployment(name, **kwargs)
