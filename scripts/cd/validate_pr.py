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
import sys

from jsonschema import validate, ValidationError

from environment_config import (
    all_configured_runtimes_are_url_managed, duplicate_names, iter_configured_runtimes, load_config,
    root_parameter_context_problems,
)
from manage_deployment import describe_deployment
from manage_runtime import list_runtimes
from safe_exceptions import format_safe_exception
from snowflake_sql import conn_from_env, snow_sql


def validate_schema(config_path, schema_path):
    with open(schema_path) as f:
        schema = json.load(f)
    data = load_config(config_path)
    errors = []
    try:
        validate(instance=data, schema=schema)
    except ValidationError as e:
        errors.append(e.message)
        return data, errors
    errors.extend(validate_runtimes(data))
    return data, errors


def validate_runtimes(config_data):
    errors = []
    for runtime in iter_configured_runtimes(config_data or {}):
        runtime_name = runtime.get("name", "<unnamed>")
        for problem in root_parameter_context_problems(runtime.get("root_parameter_context")):
            errors.append(f"Runtime '{runtime_name}' root_parameter_context: {problem}")
        repeated = duplicate_names(runtime.get("root_pg_controller_services"))
        if repeated:
            errors.append(
                f"Runtime '{runtime_name}' root_pg_controller_services: Duplicate names declared: {', '.join(repeated)}"
            )
    return errors


def format_deployment_table(desc):
    if not desc:
        return "No deployment found."
    field_map = [
        ("Name", "name"),
        ("Type", "type"),
        ("Status", "status"),
        ("Display Name", "display_name"),
        ("Owner", "owner"),
        ("Comment", "comment"),
        ("Private Link", "use_private_link"),
    ]
    rows = []
    for label, key in field_map:
        val = desc.get(key, "—")
        if val is None:
            val = "—"
        rows.append(f"| {label} | {val} |")
    return "| Property | Value |\n|----------|-------|\n" + "\n".join(rows)


def format_runtimes_table(runtimes):
    if not runtimes:
        return "No runtimes found on this account."
    header = "| Name | Database | Schema | Status | Deployment | Node Type | Nodes (min/max) |\n"
    header += "|------|----------|--------|--------|------------|-----------|------------------|\n"
    rows = []
    for rt in runtimes:
        name = rt.get("name", rt.get("NAME", "—"))
        db = rt.get("database_name", rt.get("DATABASE_NAME", "—"))
        schema = rt.get("schema_name", rt.get("SCHEMA_NAME", "—"))
        status = rt.get("status", rt.get("STATUS", "—"))
        dep = rt.get("deployment", rt.get("DEPLOYMENT", "—"))
        node_type = rt.get("node_type", rt.get("NODE_TYPE", "—"))
        min_n = rt.get("min_nodes", rt.get("MIN_NODES", "—"))
        max_n = rt.get("max_nodes", rt.get("MAX_NODES", "—"))
        rows.append(f"| {name} | {db} | {schema} | {status} | {dep} | {node_type} | {min_n}/{max_n} |")
    return header + "\n".join(rows)


def main():
    if len(sys.argv) < 3:
        print("Usage: validate_pr.py <config_path> <schema_path>", file=sys.stderr)
        sys.exit(1)

    config_path = sys.argv[1]
    schema_path = sys.argv[2]

    sections = []
    has_errors = False

    config_data, schema_errors = validate_schema(config_path, schema_path)
    if schema_errors:
        has_errors = True
        sections.append("### :x: Schema Validation\n\n" + "\n".join(f"- {e}" for e in schema_errors))
    else:
        sections.append("### :white_check_mark: Schema Validation\n\nConfiguration is valid.")

    url_only_config = all_configured_runtimes_are_url_managed(config_data or {})
    conn = None
    connected = False
    if url_only_config:
        sections.append(
            "### :information_source: Snowflake Connectivity\n\n"
            "Skipped Snowflake validation because every configured runtime is URL-managed (`url:` set on each runtime)."
        )
    else:
        conn = conn_from_env()
        try:
            snow_sql("SELECT 1 AS connected", **conn)
            connected = True
            sections.append("### :white_check_mark: Snowflake Connectivity\n\nSuccessfully connected to Snowflake.")
        except RuntimeError as exc:
            has_errors = True
            err_msg = format_safe_exception(exc)
            sections.append(f"### :x: Snowflake Connectivity\n\nFailed to connect:\n```\n{err_msg}\n```")

    if connected and config_data:
        for dep in config_data.get("deployments", []):
            dep_name = dep.get("name")
            if not dep_name:
                continue
            try:
                desc = describe_deployment(dep_name, **conn)
            except RuntimeError:
                sections.append(f"### :warning: Deployment: `{dep_name}`\n\nCould not describe deployment.")
                continue
            if desc:
                sections.append(f"### :information_source: Deployment: `{dep_name}`\n\n{format_deployment_table(desc)}")
            else:
                sections.append(f"### :new: Deployment: `{dep_name}`\n\nThis deployment does not exist yet and will be created.")

        try:
            runtimes = list_runtimes(**conn)
        except RuntimeError as exc:
            sections.append(f"### :warning: Existing Runtimes\n\nCould not list runtimes:\n```\n{format_safe_exception(exc)}\n```")
        else:
            sections.append(f"### :information_source: Existing Runtimes\n\n{format_runtimes_table(runtimes)}")
    elif url_only_config:
        sections.append(
            "### :information_source: Snowflake Inventory\n\n"
            "Skipped deployment and runtime inventory because URL-managed runtimes are reconciled directly through the NiFi API."
        )

    comment_body = "## Environment CD — PR Validation\n\n" + "\n\n".join(sections)
    comment_body += "\n\n---\n> *Auto-generated by Environment CD validation workflow.*"

    with open("/tmp/pr-comment.md", "w") as f:
        f.write(comment_body)

    if has_errors:
        print("Validation failed — see PR comment for details.", file=sys.stderr)
        sys.exit(1)
    else:
        print("Validation passed.")


if __name__ == "__main__":
    main()