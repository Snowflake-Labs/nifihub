#!/usr/bin/env python3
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
"""
Deploy a NiFi flow definition to a Snowflake runtime.

Uploads the flow JSON as a new process group under root using the
NiFi-compatible REST API exposed by the Snowflake runtime.

Usage:
    python scripts/deploy-flow.py --flow-path flows/bucket/flow.json \
        --runtime-url https://host.snowflakecomputing.app/instance-name --pat <token>

The runtime URL should be the instance base path (without /nifi/ or /nifi-api).
"""

import argparse
import json
import re
import sys

import nipyapi


def _summarise(entity):
    """Name, short type, state and validation of a processor or controller service."""
    component = entity.component
    entry = {
        "name": component.name,
        "type": component.type.rsplit(".", 1)[-1],
        "state": component.state,
        "validation_status": component.validation_status,
    }
    if component.validation_errors:
        entry["validation_errors"] = component.validation_errors
    return entry


def deploy(flow_path, runtime_url, pat):
    """Upload a flow definition to the Snowflake runtime and return deployment summary."""
    base = re.sub(r"/nifi-api/?$", "", re.sub(r"/nifi/?$", "", runtime_url.rstrip("/")))
    nipyapi.utils.set_endpoint(base + "/nifi-api")
    nipyapi.security.set_service_auth_token(service="nifi", token=pat)

    root_pg_id = nipyapi.canvas.get_root_pg_id()
    print("Connected to runtime. Root process group: %s" % root_pg_id, file=sys.stderr)

    pg = nipyapi.versioning.import_process_group_definition(
        root_pg_id, file_path=flow_path, identifier_type="id"
    )
    print("Deployed process group: %s (%s)" % (pg.component.name, pg.id), file=sys.stderr)

    services = nipyapi.canvas.list_all_controllers(pg.id, descendants=True, include_ancestors=False)
    summary = {
        "pg_id": pg.id,
        "name": pg.component.name,
        "processors": [_summarise(p) for p in nipyapi.canvas.list_all_processors(pg.id) or []],
        "controller_services": [_summarise(cs) for cs in services or []],
    }
    print(json.dumps(summary))
    return summary


def main():
    parser = argparse.ArgumentParser(
        description="Deploy a NiFi flow definition to a Snowflake runtime"
    )
    parser.add_argument(
        "--flow-path", required=True, help="Path to the flow definition JSON file"
    )
    parser.add_argument(
        "--runtime-url", required=True, help="Base URL of the Snowflake runtime"
    )
    parser.add_argument(
        "--pat", required=True, help="Personal Access Token for authentication"
    )
    args = parser.parse_args()

    try:
        deploy(args.flow_path, args.runtime_url, args.pat)
    except Exception as exc:
        print("Deployment failed: %s" % exc, file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
