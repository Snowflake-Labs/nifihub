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

import types

import pytest


def _entity(
    component_id,
    name,
    parent_group_id,
    state,
    revision=0,
    processor=False,
    active_thread_count=0,
):
    component = types.SimpleNamespace(
        id=component_id,
        name=name,
        parent_group_id=parent_group_id,
        state=state if not processor else None,
    )
    status = (
        types.SimpleNamespace(
            run_status=state,
            aggregate_snapshot=types.SimpleNamespace(active_thread_count=active_thread_count),
        )
        if processor
        else None
    )
    return types.SimpleNamespace(
        id=component_id,
        component=component,
        status=status,
        revision=types.SimpleNamespace(version=revision),
    )


def _load_manage_flows(import_cd_module, fake_nipyapi):
    return import_cd_module("manage_flows", {"nipyapi": fake_nipyapi})


class _HeaderBodyOnlyError(Exception):
    def __str__(self):
        return (
            "HTTP response headers: Set-Cookie: secret-cookie\n"
            "Authorization: Bearer token\n"
            "HTTP response body: sensitive body"
        )


def test_format_safe_exception_sanitizes_regex_fallback_for_header_only_errors(import_cd_module, fake_nipyapi):
    module = _load_manage_flows(import_cd_module, fake_nipyapi)

    message = module.format_safe_exception(_HeaderBodyOnlyError())

    assert "Set-Cookie" not in message
    assert "Authorization" not in message
    assert "sensitive body" not in message
    assert message == "_HeaderBodyOnlyError"


def test_delete_flows_wraps_configure_nifi_errors(import_cd_module, fake_nipyapi):
    fake_nipyapi.security.service_login = lambda **kwargs: (_ for _ in ()).throw(_HeaderBodyOnlyError())
    module = _load_manage_flows(import_cd_module, fake_nipyapi)

    with pytest.raises(RuntimeError, match="Failed to configure NiFi client for flow delete") as raised:
        module.delete_flows(
            [{"name": "Flow"}],
            "registry",
            "https://example.invalid/nifi-api",
            "",
            nifi_auth={"type": "username_password", "username": "user", "password": "pass"},
        )

    message = str(raised.value)
    assert "Set-Cookie" not in message
    assert "Authorization" not in message
    assert "sensitive body" not in message


def test_delete_flows_wraps_lookup_errors(import_cd_module, fake_nipyapi):
    fake_nipyapi.api_methods["ProcessGroupsApi"]["get_process_groups"] = (
        lambda *args, **kwargs: (_ for _ in ()).throw(_HeaderBodyOnlyError())
    )
    module = _load_manage_flows(import_cd_module, fake_nipyapi)

    with pytest.raises(RuntimeError, match="Failed to locate process group 'Flow' for delete") as raised:
        module.delete_flows(
            [{"name": "Flow"}],
            "registry",
            "https://example.invalid/nifi-api",
            "token",
        )

    message = str(raised.value)
    assert "Set-Cookie" not in message
    assert "Authorization" not in message
    assert "sensitive body" not in message


def test_delete_flow_wraps_refusal_without_leaking_response_details(import_cd_module, fake_nipyapi):
    class ApiError(Exception):
        status = 409
        reason = "Conflict"

        def __str__(self):
            return "HTTP response headers: Set-Cookie: secret\nHTTP response body: sensitive"

    calls = []

    def delete_process_group(process_group, force=False, **kwargs):
        calls.append((process_group, force))
        raise ApiError()

    fake_nipyapi.canvas.delete_process_group = delete_process_group
    module = _load_manage_flows(import_cd_module, fake_nipyapi)

    with pytest.raises(RuntimeError) as raised:
        module.delete_flow(_entity("flow-pg", "Flow", "root", None, revision=1))

    assert calls == [("flow-pg", True)]
    message = str(raised.value)
    assert message.startswith("Failed to delete process group 'Flow'")
    assert message.endswith("HTTP 409 Conflict")
    assert "Set-Cookie" not in message
    assert "sensitive" not in message
