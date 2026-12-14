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


@pytest.mark.parametrize("url", [
    "https://host/runtime",
    "https://host/runtime/",
    "https://host/runtime/nifi",
    "https://host/runtime/nifi/",
    "https://host/runtime/nifi-api",
    "https://host/runtime/nifi-api/",
])
def test_nifi_api_url_accepts_base_ui_and_api_urls(import_cd_module, fake_nipyapi, url):
    module = _load_manage_flows(import_cd_module, fake_nipyapi)

    assert module.nifi_api_url(url) == "https://host/runtime/nifi-api"


def test_configure_nifi_switches_with_token_or_login(import_cd_module, fake_nipyapi):
    configs = []
    fake_nipyapi.profiles.switch = configs.append
    module = _load_manage_flows(import_cd_module, fake_nipyapi)

    module.configure_nifi("https://host/runtime/nifi", pat="token")
    module.configure_nifi(
        "https://host/runtime",
        pat="ignored",
        nifi_auth={"type": "username_password", "username": "u", "password": "p", "verify_ssl": False},
    )

    assert configs == [
        {"nifi_url": "https://host/runtime/nifi-api", "nifi_bearer_token": "token"},
        {"nifi_url": "https://host/runtime/nifi-api", "nifi_user": "u", "nifi_pass": "p",
         "nifi_verify_ssl": False},
    ]


def test_nifi_session_wraps_connect_errors_and_disconnects(import_cd_module, fake_nipyapi, monkeypatch):
    resets = []
    fake_nipyapi.profiles.switch = lambda config: (_ for _ in ()).throw(_HeaderBodyOnlyError())
    fake_nipyapi.security.reset_service_connections = lambda service=None: resets.append(service)
    monkeypatch.setattr(fake_nipyapi.config.nifi_config, "host", "https://previous/nifi-api")
    module = _load_manage_flows(import_cd_module, fake_nipyapi)

    with pytest.raises(RuntimeError, match="Failed to connect to NiFi for 'RT'") as raised:
        with module.nifi_session({"name": "RT", "nifi_auth": {"type": "username_password", "username": "u",
                                                              "password": "p"}}, "https://example.invalid"):
            pytest.fail("the block must not run")

    message = str(raised.value)
    assert "Set-Cookie" not in message
    assert "Authorization" not in message
    assert "sensitive body" not in message
    assert resets == [None]
    assert fake_nipyapi.config.nifi_config.host is None


def test_nifi_session_clears_connection_on_exit_even_after_error(import_cd_module, fake_nipyapi, monkeypatch):
    resets = []
    fake_nipyapi.profiles.switch = lambda config: setattr(fake_nipyapi.config.nifi_config, "host", config["nifi_url"])
    fake_nipyapi.security.reset_service_connections = lambda service=None: resets.append(service)
    monkeypatch.setattr(fake_nipyapi.config.nifi_config, "host", None)
    module = _load_manage_flows(import_cd_module, fake_nipyapi)

    with pytest.raises(ValueError):
        with module.nifi_session({"name": "RT"}, "https://rt-a/nifi", pat="token"):
            module.require_session("https://rt-a/nifi")
            raise ValueError("boom")

    assert resets == [None]
    assert fake_nipyapi.config.nifi_config.host is None
    with pytest.raises(RuntimeError, match="not connected to https://rt-a/nifi-api"):
        module.require_session("https://rt-a/nifi")


def _root_flow(*process_groups):
    return types.SimpleNamespace(
        process_group_flow=types.SimpleNamespace(flow=types.SimpleNamespace(process_groups=list(process_groups))))


def test_delete_flows_wraps_lookup_errors(import_cd_module, fake_nipyapi):
    fake_nipyapi.canvas.get_flow = lambda pg_id="root": (_ for _ in ()).throw(_HeaderBodyOnlyError())
    module = _load_manage_flows(import_cd_module, fake_nipyapi)

    with pytest.raises(RuntimeError, match="Failed to locate process group 'Flow' for delete") as raised:
        module.delete_flows([{"name": "Flow"}])

    message = str(raised.value)
    assert "Set-Cookie" not in message
    assert "Authorization" not in message
    assert "sensitive body" not in message


def test_delete_flows_wraps_refusal_without_leaking_response_details(import_cd_module, fake_nipyapi):
    class ApiError(Exception):
        status = 409
        reason = "Conflict"

        def __str__(self):
            return "HTTP response headers: Set-Cookie: secret\nHTTP response body: sensitive"

    calls = []

    def delete_process_group(process_group, force=False, refresh=True, **kwargs):
        calls.append((process_group, force))
        raise ApiError()

    fake_nipyapi.canvas.get_flow = lambda pg_id="root": _root_flow(_entity("flow-pg", "Flow", "root", None))
    fake_nipyapi.canvas.delete_process_group = delete_process_group
    module = _load_manage_flows(import_cd_module, fake_nipyapi)

    with pytest.raises(RuntimeError) as raised:
        module.delete_flows([{"name": "Flow"}])

    assert calls == [("flow-pg", True)]
    message = str(raised.value)
    assert message.startswith("Failed to delete process group 'Flow'")
    assert message.endswith("HTTP 409 Conflict")
    assert "Set-Cookie" not in message
    assert "sensitive" not in message


def test_find_flow_pg_by_name_is_exact_and_rejects_duplicates(import_cd_module, fake_nipyapi):
    groups = [_entity("a", "Flow", "root", None), _entity("b", "flow", "root", None)]
    fake_nipyapi.canvas.get_flow = lambda pg_id="root": _root_flow(*groups)
    module = _load_manage_flows(import_cd_module, fake_nipyapi)

    assert module.find_flow_pg_by_name("Flow").id == "a"
    assert module.find_flow_pg_by_name("FLOW") is None
    groups.append(_entity("c", "Flow", "root", None))
    with pytest.raises(RuntimeError, match="Several process groups under root are named 'Flow'"):
        module.find_flow_pg_by_name("Flow")
