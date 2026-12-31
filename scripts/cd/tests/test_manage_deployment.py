#!/usr/bin/env python3
# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""manage_deployment: the SQL NiFi Hub sends to delete a deployment.

The snow CLI (subprocess.run in snowflake_sql) is the external boundary; it is
stubbed to answer by statement and to record the SQL sent.
"""

import pytest

CONN = {"account_url": "https://acct.snowflakecomputing.com", "pat": "pat", "user": "u", "role": "r"}


@pytest.fixture
def deployment(import_cd_module, monkeypatch):
    module = import_cd_module("manage_deployment")
    monkeypatch.setattr(module.wait_status.__globals__["time"], "sleep", lambda s: None)
    return module


def test_delete_terminates_waits_for_terminated_then_drops(deployment, fake_snow):
    statuses = iter(["ACTIVE", "TERMINATING", "TERMINATED"])
    sent = fake_snow({"DESCRIBE OPENFLOW DEPLOYMENT D": lambda sql: [{"status": next(statuses)}]})

    deployment.delete_deployment("D", **CONN)

    issued = [s for s in sent if not s.startswith("DESCRIBE")]
    assert issued == ["ALTER OPENFLOW DEPLOYMENT D TERMINATE", "DROP OPENFLOW DEPLOYMENT IF EXISTS D"]


def test_delete_of_an_already_terminated_deployment_only_drops(deployment, fake_snow):
    sent = fake_snow({"DESCRIBE OPENFLOW DEPLOYMENT D": [{"status": "TERMINATED"}]})

    deployment.delete_deployment("D", **CONN)

    assert [s for s in sent if not s.startswith("DESCRIBE")] == ["DROP OPENFLOW DEPLOYMENT IF EXISTS D"]


def test_failed_termination_raises_without_dropping(deployment, fake_snow):
    statuses = iter(["ACTIVE", "TERMINATE_FAILED"])
    sent = fake_snow({"DESCRIBE OPENFLOW DEPLOYMENT D": lambda sql: [{"status": next(statuses)}]})

    with pytest.raises(RuntimeError, match="TERMINATE_FAILED"):
        deployment.delete_deployment("D", **CONN)

    assert not any(s.startswith("DROP") for s in sent)
