#!/usr/bin/env python3
# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""manage_runtime: the runtime URL NiFi Hub connects to, and the SQL it emits.

The snow CLI (subprocess.run in snowflake_sql) is the external boundary; it is
stubbed to answer by statement and to record the SQL sent.
"""

import json
import subprocess
import types

import pytest

CONN = {"account_url": "https://MY_ORG-ACCT.snowflakecomputing.com", "pat": "pat", "user": "u", "role": "r"}


def _snow(monkeypatch, answers):
    """Answer snow sql by the first matching statement prefix; record every statement."""
    sent = []

    def run(cmd, **kwargs):
        sql = cmd[cmd.index("-q") + 1]
        sent.append(sql)
        rows = next((rows for prefix, rows in answers.items() if sql.startswith(prefix)), [])
        return types.SimpleNamespace(returncode=0, stdout=json.dumps(rows), stderr="")

    monkeypatch.setattr(subprocess, "run", run)
    return sent


# get_runtime_url precedence: configured url, then the DESCRIBE row's server_url, then the key-derived URL.
def test_runtime_url_prefers_config_then_server_url_then_key(import_cd_module):
    module = import_cd_module("manage_runtime")
    module.describe_runtime = lambda *a, **k: pytest.fail("a supplied row or url must not be re-read")

    assert module.get_runtime_url("RT", "DB", "S", url="https://cfg.example/nifi", row={"server_url": "https://x"}) \
        == "https://cfg.example/nifi-api"
    assert module.get_runtime_url("RT", "DB", "S", row={"SERVER_URL": "https://srv.example/"}) \
        == "https://srv.example/nifi-api"
    assert module.get_runtime_url("RT", "DB", "S", row={"key": "k1"}, account_url="https://MY_ORG-ACCT.snowflakecomputing.com") \
        == "https://of--my-org-acct.snowflakecomputing.app/k1/nifi-api"
    assert module.get_runtime_url("RT", "DB", "S", row={}) == ""


_RUNTIME_ROW = {"name": "RT", "deployment": "D", "database_name": "DB", "schema_name": "S", "status": "ACTIVE"}


# G1: for one runtime config, the plan (describe_live_state) and the apply (orchestrate) connect to the
# same NiFi URL, both resolved by the real manage_runtime.get_runtime_url.
@pytest.mark.parametrize(
    ("config_url", "describe_row", "expected"),
    [
        (None, {"key": "k1"}, "https://of--my-org-acct.snowflakecomputing.app/k1/nifi-api"),
        (None, {"server_url": "https://srv.example/nifi"}, "https://srv.example/nifi-api"),
        ("https://cfg.example", {"server_url": "https://srv.example/nifi"}, "https://cfg.example/nifi-api"),
    ],
)
def test_plan_and_apply_connect_to_the_same_runtime_url(
    tmp_path, fake_nipyapi, import_cd_module, monkeypatch, config_url, describe_row, expected
):
    connected = []
    fake_nipyapi.profiles.switch = lambda config: connected.append(config["nifi_url"])
    fake_nipyapi.security.reset_service_connections = lambda service=None: None
    monkeypatch.setenv("NIFI_RUNTIME_PAT", "token")
    runtime = {"name": "RT", "database": "DB", "schema": "S", "flows": []}
    if config_url:
        runtime["url"] = config_url
    config = tmp_path / "config.yaml"
    config.write_text(json.dumps({"account": {"name": "a"}, "deployments": [{"name": "D", "runtimes": [runtime]}]}))
    answers = {
        "SHOW OPENFLOW DEPLOYMENTS": [{"name": "D", "status": "ACTIVE"}],
        "SHOW OPENFLOW RUNTIMES": [_RUNTIME_ROW],
        "DESCRIBE OPENFLOW RUNTIME DB.S.RT": [describe_row],
    }

    plan_side = import_cd_module("describe_live_state", {
        "describe_nifi_state": types.SimpleNamespace(describe_nifi_state=lambda **kwargs: {}),
    })
    _snow(monkeypatch, answers)
    plan_side.build_live_state(str(config), conn=CONN)
    plan_url = connected.pop()

    applied = []
    apply_side = import_cd_module("orchestrate", {
        "nifi_runtime": types.SimpleNamespace(
            apply_nifi=lambda rt, runtime_url, removed=None: applied.append(runtime_url),
            remove_runtime_nifi=lambda rt, runtime_url: None,
        ),
    })
    sent = _snow(monkeypatch, answers)
    apply_side.apply_runtime_modification({"new": runtime, "old": runtime}, CONN)

    assert plan_url == expected
    assert connected == [expected]
    assert applied == [expected]
    if not config_url:
        assert "DESCRIBE OPENFLOW RUNTIME DB.S.RT" in sent


# G5: display_name and comment reach CREATE/ALTER OPENFLOW RUNTIME as escaped SQL string literals.
def test_runtime_create_and_alter_quote_display_name_and_comment(import_cd_module, monkeypatch):
    module = import_cd_module("manage_runtime")
    sent = _snow(monkeypatch, {"DESCRIBE": [{"status": "ACTIVE"}]})

    module.create_runtime("RT", "D", "DB", "S", "SMALL", 1, 2, "ROLE", display_name="it's", comment="a\\b", **CONN)
    module.alter_runtime("RT", "DB", "S", {"comment": {"new": "it's"}}, **CONN)

    assert sent[0] == (
        "CREATE OPENFLOW RUNTIME DB.S.RT IN DEPLOYMENT D NODE_TYPE = SMALL MIN_NODES = 1 MAX_NODES = 2 "
        "EXECUTE_AS_ROLE = ROLE DISPLAY_NAME = 'it''s' COMMENT = 'a\\\\b'"
    )
    assert sent[-1] == "ALTER OPENFLOW RUNTIME DB.S.RT SET COMMENT = 'it''s'"
