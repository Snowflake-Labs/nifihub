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

"""An unreachable or refusing Snowflake must never read as "the object does not exist"."""
import json
import subprocess
import types

import pytest

# snow CLI stderr captured on SFSEEUROPE-NIFIHUB, 2026-12-14.
NOT_FOUND = (
    "Error: 002003 (02000): 01c91088-010e-1464-0003-712e0443d0aa: SQL compilation error:\n"
    "Openflow Deployment 'NO_SUCH_DEPLOYMENT_XYZ' does not exist or not authorized."
)
NO_CONNECTION = (
    "Error: Could not connect to Snowflake. Reason: 250001: Could not connect to\n"
    "Snowflake backend after 2 attempt(s).Aborting"
)
# Captured on SFSEEUROPE-NIFIHUB, 2026-12-14: a network policy blocking the CI user,
NETWORK_BLOCKED = (
    "Could not connect to Snowflake. Reason: 390422 (08001): Failed to connect to\n"
    "DB: sfseeurope-nifihub.snowflakecomputing.com:443. Incoming request with\n"
    "IP/Token 192.0.2.10 is not allowed to access Snowflake. Contact your\n"
    "account administrator."
)
# the CI token asked for a role it may not use,
ROLE_REFUSED = (
    "Could not connect to Snowflake. Reason: 390186 (08001): Failed to connect to\n"
    "DB: sfseeurope-nifihub.snowflakecomputing.com:443. Role\n"
    "'NIFIHUB_TEST_NOACCESS' specified in the connect string is not granted to\n"
    "this user, or is not permitted for the credentials being used."
)
# and a role without access describing a runtime that exists: the same code as missing, by design.
NO_ACCESS = (
    "Error: 002003 (02000): SQL compilation error:\n"
    "Database 'OPENFLOW' does not exist or not authorized."
)
CONN = {"account_url": "https://acct.snowflakecomputing.com", "pat": "pat", "user": "u", "role": "r"}


@pytest.fixture
def snowflake(import_cd_module, monkeypatch):
    """snowflake_sql with subprocess.run answering from outcome["next"]."""
    module = import_cd_module("snowflake_sql")
    outcome = {}

    def run(cmd, **kwargs):
        result = outcome["next"]
        if isinstance(result, Exception):
            raise result
        return result

    monkeypatch.setattr(module.subprocess, "run", run)
    return module, outcome


def _done(returncode=0, stdout="", stderr=""):
    return types.SimpleNamespace(returncode=returncode, stdout=stdout, stderr=stderr)


def test_only_002003_is_not_found(snowflake):
    module, outcome = snowflake

    outcome["next"] = _done(1, stderr=NOT_FOUND)
    with pytest.raises(module.SnowflakeNotFound):
        module.snow_sql("DESCRIBE OPENFLOW DEPLOYMENT X", **CONN)
    assert module.describe("DESCRIBE OPENFLOW DEPLOYMENT X", **CONN) is None

    outcome["next"] = _done(1, stderr=NO_ACCESS)
    assert module.describe("DESCRIBE OPENFLOW RUNTIME OPENFLOW.OPENFLOW.X", **CONN) is None


def test_session_identity_is_logged(snowflake, capsys):
    module, outcome = snowflake
    outcome["next"] = _done(0, stdout=json.dumps([{"U": "CI_USER", "R": "OPENFLOW_ADMIN", "S": '{"roles":""}'}]))

    module.log_session_identity(**CONN)
    assert capsys.readouterr().out == (
        "[preflight] Operating as user CI_USER with role OPENFLOW_ADMIN (secondary roles: none)\n")

    outcome["next"] = _done(1, stderr=NETWORK_BLOCKED)
    with pytest.raises(RuntimeError, match="390422"):
        module.log_session_identity(**CONN)


@pytest.mark.parametrize("failure", [
    _done(1, stderr=NO_CONNECTION),
    _done(1, stderr=NETWORK_BLOCKED),
    _done(1, stderr=ROLE_REFUSED),
    subprocess.TimeoutExpired(cmd="snow", timeout=300),
])
def test_other_failures_raise_and_are_never_read_as_absent(snowflake, failure):
    module, outcome = snowflake
    outcome["next"] = failure

    with pytest.raises(RuntimeError) as raised:
        module.describe("DESCRIBE OPENFLOW DEPLOYMENT X", **CONN)
    assert not isinstance(raised.value, module.SnowflakeNotFound)


def test_describe_returns_the_first_row(snowflake):
    module, outcome = snowflake
    outcome["next"] = _done(0, stdout='[{"name": "D", "status": "ACTIVE"}]')

    assert module.describe("DESCRIBE OPENFLOW DEPLOYMENT D", **CONN) == {"name": "D", "status": "ACTIVE"}


def _orchestrate(import_cd_module, fake_nipyapi, describe_deployment, describe_runtime):
    none = lambda *args, **kwargs: None  # noqa: E731
    return import_cd_module("orchestrate", {
        "manage_deployment": types.SimpleNamespace(
            create_deployment=lambda *a, **k: pytest.fail("must not create on an unreadable account"),
            alter_deployment=none, delete_deployment=none, describe_deployment=describe_deployment,
            snow_sql=none),
        "manage_runtime": types.SimpleNamespace(
            create_runtime=lambda *a, **k: pytest.fail("must not create on an unreadable account"),
            alter_runtime=none, delete_runtime=none, describe_runtime=describe_runtime,
            suspend_runtime=none, resume_runtime=none),
        "manage_eai": types.SimpleNamespace(**{n: none for n in (
            "create_runtime_eai", "delete_runtime_eai", "eai_name_for_runtime", "namespaced_nr_name",
            "create_network_rule", "alter_network_rule", "drop_network_rule", "drop_eai")}),
        "manage_connectors": types.SimpleNamespace(**{n: none for n in (
            "create_connector", "connector_exists", "describe_connector", "apply_connector_config",
            "get_connector_config", "put_connector_config", "upload_connector_asset", "download_asset",
            "start_connector", "stop_connector", "delete_connector", "get_connector_config_uri",
            "add_live_version", "commit_connector", "wait_for_connector")}),
        "nifi_runtime": types.SimpleNamespace(apply_nifi=none, remove_runtime_nifi=none),
    })


def test_unreachable_account_fails_the_runtime_instead_of_creating(import_cd_module, fake_nipyapi):
    def unreachable(*args, **kwargs):
        raise RuntimeError(f"snow sql failed: {NO_CONNECTION}")

    module = _orchestrate(import_cd_module, fake_nipyapi, unreachable, unreachable)
    errors = []
    rt = {"name": "RT", "database": "DB", "schema": "S"}

    with pytest.raises(RuntimeError, match="250001"):
        module.apply_deployment_modifications(
            [{"name": "D", "runtime_changes": {"created": [], "modified": [{"new": rt, "old": rt}], "deleted": []}}],
            {}, errors)


def test_unreachable_account_during_runtime_check_is_an_error_not_a_create(import_cd_module, fake_nipyapi):
    def unreachable(*args, **kwargs):
        raise RuntimeError(f"snow sql failed: {NO_CONNECTION}")

    module = _orchestrate(import_cd_module, fake_nipyapi, lambda *a, **k: {"name": "D"}, unreachable)
    errors = []
    rt = {"name": "RT", "database": "DB", "schema": "S"}

    module.apply_deployment_modifications(
        [{"name": "D", "runtime_changes": {"created": [], "modified": [{"new": rt, "old": rt}], "deleted": []}}],
        {}, errors)
    assert len(errors) == 1 and "250001" in errors[0] and "modify failed" in errors[0]


def test_plan_read_fails_when_listing_fails(import_cd_module, monkeypatch, tmp_path):
    module = import_cd_module("describe_live_state")

    def unreachable(sql, **conn):
        raise RuntimeError(f"snow sql failed: {NO_CONNECTION}")

    monkeypatch.setattr(module, "snow_sql", unreachable)
    config = tmp_path / "config.yaml"
    config.write_text("account:\n  name: x\ndeployments:\n  - name: D\n    runtimes: []\n", encoding="utf-8")

    with pytest.raises(RuntimeError, match="250001"):
        module.build_live_state(str(config), conn=CONN)
