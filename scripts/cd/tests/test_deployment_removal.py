#!/usr/bin/env python3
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

"""A deployment removed from the config is deleted; no other live deployment is.

Live state is read through describe_live_state with the Snowflake listing
functions stubbed, then carried through diff_live, translate_live_diff and
format_change_plan.
"""
import types

import pytest

CONN = {"account_url": "x", "pat": "y", "user": "z", "role": "r"}


def _config(path, *deployments):
    body = "account:\n  name: acct\ndeployments:\n" if deployments else "account:\n  name: acct\ndeployments: []\n"
    for name in deployments:
        body += (
            f"  - name: {name}\n    runtimes:\n      - name: {name}_RT\n        database: DB\n"
            "        schema: S\n        node_type: SMALL\n        min_nodes: 1\n        max_nodes: 1\n"
        )
    path.write_text(body, encoding="utf-8")
    return str(path)


def _live(*deployments):
    """Stub modules for an account holding the named deployments, one runtime each."""
    none = lambda *args, **kwargs: None  # noqa: E731
    return {
        "manage_deployment": types.SimpleNamespace(
            list_deployments=lambda **k: [{"name": d, "status": "ACTIVE", "type": "SNOWFLAKE"} for d in deployments]),
        "manage_runtime": types.SimpleNamespace(
            describe_runtime=none, get_runtime_url=none,
            list_runtimes=lambda **k: [
                {"name": f"{d}_RT", "deployment": d, "database_name": "DB", "schema_name": "S", "status": "ACTIVE"}
                for d in deployments]),
        "manage_connectors": types.SimpleNamespace(get_connector_config=none, list_connectors=lambda **k: []),
        "manage_eai": types.SimpleNamespace(
            REGISTRY_NR_BASE_NAME="REGISTRY", describe_eai=none, describe_network_rule=none,
            eai_name_for_runtime=lambda name: f"EAI_{name}", namespaced_nr_name=lambda rt, nr: f"{rt}_{nr}"),
        "describe_nifi_state": types.SimpleNamespace(describe_nifi_state=none),
    }


@pytest.fixture
def pipeline(tmp_path, import_cd_module, monkeypatch):
    monkeypatch.delenv("NIFI_RUNTIME_PAT", raising=False)

    def run(live, current, previous):
        describe = import_cd_module("describe_live_state", _live(*live))
        current_path = _config(tmp_path / "current.yaml", *current)
        previous_path = _config(tmp_path / "previous.yaml", *previous) if previous is not None else None
        state = describe.build_live_state(current_path, conn=CONN, previous_config_path=previous_path)
        diff = import_cd_module("diff_live").diff_live(state, current_path)
        changes = import_cd_module("translate_live_diff").translate(diff)
        plan = import_cd_module("format_change_plan").format_change_plan(diff)
        return state, diff, changes, plan

    return run


def test_deployment_removed_from_config_is_deleted_with_its_runtimes(pipeline):
    _, diff, changes, plan = pipeline(live=["KEEP", "GONE"], current=["KEEP"], previous=["KEEP", "gone"])

    (deleted,) = diff["deployments"]["to_delete"]
    assert deleted["name"] == "GONE"
    assert [rt["name"] for rt in deleted["runtimes_to_delete"]] == ["GONE_RT"]
    (applied,) = changes["deployments"]["deleted"]
    assert applied["name"] == "GONE"
    assert [rt["name"] for rt in applied["runtimes_to_delete"]] == ["GONE_RT"]
    assert "### Deployment: `GONE` :wastebasket:" in plan
    assert "- `GONE_RT` :wastebasket:" in plan


@pytest.mark.parametrize("previous", [None, ["KEEP"]])
def test_live_deployment_in_neither_config_is_not_deleted(pipeline, previous):
    state, diff, changes, plan = pipeline(live=["KEEP", "OTHER"], current=["KEEP"], previous=previous)

    assert [d["name"] for d in state["deployments"]] == ["KEEP"]
    assert diff["deployments"]["to_delete"] == []
    assert changes["deployments"]["deleted"] == []
    assert "OTHER" not in plan


def test_removed_deployment_no_longer_live_is_omitted(pipeline):
    state, diff, changes, _ = pipeline(live=["KEEP"], current=["KEEP"], previous=["KEEP", "GONE"])

    assert [d["name"] for d in state["deployments"]] == ["KEEP"]
    assert diff["deployments"]["to_delete"] == []
    assert changes["deployments"]["deleted"] == []
