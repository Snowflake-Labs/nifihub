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

import json
import os
import types

import pytest
from jsonschema import Draft7Validator


REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
SCHEMA_PATH = os.path.join(REPO_ROOT, "environments", "schema.json")


def _base_config():
    return {
        "account": {"name": "example", "github_environment": "example"},
        "deployments": [{
            "name": "MY_DEPLOYMENT",
            "deployment_type": "SNOWFLAKE",
            "runtimes": [{
                "name": "MY_RUNTIME",
                "database": "OPENFLOW",
                "schema": "OPENFLOW",
                "flows": [{
                    "name": "Example Flow",
                    "bucket": "examples",
                    "flow": "hello-world",
                    "version": "latest",
                }],
            }],
        }],
    }


def _validate(config):
    with open(SCHEMA_PATH) as handle:
        schema = json.load(handle)
    validator = Draft7Validator(schema)
    return [error.message for error in validator.iter_errors(config)]


def _controller_service(name, state="DISABLED", properties=None, revision_version=0, entity_id="cs-1"):
    return types.SimpleNamespace(
        id=entity_id,
        component=types.SimpleNamespace(name=name, state=state, properties=dict(properties or {})),
        revision=types.SimpleNamespace(version=revision_version),
    )


def test_existing_flow_shape_remains_valid():
    assert _validate(_base_config()) == []


def test_root_parameter_context_shape_is_valid():
    config = _base_config()
    config["deployments"][0]["runtimes"][0]["root_parameter_context"] = {
        "provided_parameter_contexts": ".*POSTGRES",
        "parameters": {"Shared Query Timeout": "30 sec"},
        "assets": [{
            "name": "driver.jar",
            "url": "https://example.invalid/driver.jar",
            "parameter": "Database Driver",
        }],
    }
    assert _validate(config) == []


@pytest.mark.parametrize("field", ["name", "parameter"])
def test_root_parameter_context_rejects_empty_asset_identity_fields(field):
    config = _base_config()
    asset = {
        "name": "driver.jar",
        "url": "https://example.invalid/driver.jar",
        "parameter": "Database Driver",
    }
    asset[field] = ""
    config["deployments"][0]["runtimes"][0]["root_parameter_context"] = {"assets": [asset]}
    assert _validate(config)


def test_root_parameter_context_rejects_unknown_keys():
    config = _base_config()
    config["deployments"][0]["runtimes"][0]["root_parameter_context"] = {"unexpected": True}
    assert any("Additional properties are not allowed" in message for message in _validate(config))


def test_validate_root_parameter_context_rejects_duplicate_names_parameters_and_overlap(import_cd_module):
    config = _base_config()
    config["deployments"][0]["runtimes"][0]["root_parameter_context"] = {
        "parameters": {"Driver A": "literal"},
        "assets": [
            {"name": "driver.jar", "url": "https://example.invalid/a", "parameter": "Driver A"},
            {"name": "driver.jar", "url": "https://example.invalid/b", "parameter": "Driver A"},
        ],
    }
    module = import_cd_module("validate_pr")
    errors = module.validate_runtimes(config)
    assert any("Duplicate asset names" in error for error in errors)
    assert any("same parameter" in error for error in errors)
    assert any("cannot also be asset targets" in error for error in errors)


def test_validate_root_parameter_context_rejects_secret_refs_in_direct_parameters(import_cd_module):
    config = _base_config()
    config["deployments"][0]["runtimes"][0]["root_parameter_context"] = {
        "parameters": {"Shared Query Timeout": "${{ secrets.QUERY_TIMEOUT }}"},
    }
    module = import_cd_module("validate_pr")

    errors = module.validate_runtimes(config)

    assert any(
        "root_parameter_context.parameters are stored as non-sensitive NiFi parameters; use a provided parameter context for secrets"
        in error
        for error in errors
    )


def test_service_bindings_require_explicit_start():
    config = _base_config()
    config["deployments"][0]["runtimes"][0]["flows"][0]["service_bindings"] = [{
        "target": "Parse Records",
        "properties": {"Record Reader": "Shared Reader"},
    }]
    errors = _validate(config)
    assert any("'start' is a required property" in message for message in errors)


def test_service_bindings_allow_optional_bundle_and_null_removal():
    config = _base_config()
    runtime = config["deployments"][0]["runtimes"][0]
    runtime["root_pg_controller_services"] = [{
        "name": "Shared Reader",
        "type": "org.apache.nifi.json.JsonTreeReader",
        "bundle": {
            "group": "org.apache.nifi",
            "artifact": "nifi-record-serialization-services-nar",
            "version": "2.11.0",
        },
    }]
    flow = runtime["flows"][0]
    flow["start"] = True
    flow["service_bindings"] = [{
        "target": "Parse Records",
        "properties": {
            "Record Reader": "Shared Reader",
            "Obsolete Reader": None,
        },
    }]
    assert _validate(config) == []


def test_service_bindings_reject_non_string_values():
    config = _base_config()
    flow = config["deployments"][0]["runtimes"][0]["flows"][0]
    flow["start"] = True
    flow["service_bindings"] = [{
        "target": "Parse Records",
        "properties": {"Record Reader": ["bad"]},
    }]
    errors = _validate(config)
    assert errors == ["['bad'] is not valid under any of the given schemas"]


def test_service_bindings_reject_empty_string_service_name():
    config = _base_config()
    flow = config["deployments"][0]["runtimes"][0]["flows"][0]
    flow["start"] = True
    flow["service_bindings"] = [{
        "target": "Parse Records",
        "properties": {"Record Reader": ""},
    }]
    errors = _validate(config)
    assert errors == ["'' is not valid under any of the given schemas"]


def test_controller_service_bundle_must_be_complete():
    config = _base_config()
    runtime = config["deployments"][0]["runtimes"][0]
    runtime["root_pg_controller_services"] = [{
        "name": "Shared Reader",
        "type": "org.apache.nifi.json.JsonTreeReader",
        "bundle": {"group": "org.apache.nifi", "artifact": "nifi-record-serialization-services-nar"},
    }]
    errors = _validate(config)
    assert any("'version' is a required property" in message for message in errors)


# G3: validate_pr refuses a runtime declaring the same root_pg_controller_services name twice.
def test_validate_rejects_duplicate_root_pg_controller_service_names(import_cd_module):
    config = _base_config()
    service = {"name": "Shared Reader", "type": "org.apache.nifi.json.JsonTreeReader"}
    config["deployments"][0]["runtimes"][0]["root_pg_controller_services"] = [service, dict(service)]

    errors = import_cd_module("validate_pr").validate_runtimes(config)

    assert errors == ["Runtime 'MY_RUNTIME' root_pg_controller_services: Duplicate names declared: Shared Reader"]


# validate_pr reports the schema error, and skips the runtime checks, for structurally invalid input.
def test_validate_schema_reports_schema_error_for_malformed_root_pg_controller_services(import_cd_module, tmp_path):
    config = _base_config()
    config["deployments"][0]["runtimes"][0]["root_pg_controller_services"] = ["x"]
    config_path = tmp_path / "config.yaml"
    config_path.write_text(json.dumps(config))

    _, errors = import_cd_module("validate_pr").validate_schema(str(config_path), SCHEMA_PATH)

    assert errors == ["'x' is not of type 'object'"]


# A missing ${{ secrets }} reference fails before any controller service is looked up or written.
def test_controller_service_missing_secret_fails_before_nifi_calls(fake_nipyapi, import_cd_module, monkeypatch):
    monkeypatch.setenv("GH_SECRETS_JSON", "{}")
    for name in ("get_root_pg_id", "get_process_group", "ensure_controller", "ensure_management_controller"):
        setattr(fake_nipyapi.canvas, name, lambda *a, _n=name, **k: pytest.fail(f"{_n} must not be called"))
    module = import_cd_module("manage_controller_services")

    with pytest.raises(RuntimeError, match="Secret 'MISSING' not found"):
        module.reconcile_controller_services(
            [{"name": "SQL Pool", "type": "org.apache.nifi.dbcp.DBCPConnectionPool", "properties": {"Password": "${{ secrets.MISSING }}"}}],
            root_pg=True,
        )


def test_root_pg_controller_service_resolves_secret_before_ensure(fake_nipyapi, import_cd_module, monkeypatch):
    captured = {}

    def ensure_controller(parent_pg, name, controller_type, properties=None, **kwargs):
        captured["properties"] = properties
        captured["allow_dynamic"] = kwargs.get("allow_dynamic")
        return _controller_service(name, state="ENABLED", entity_id="root-cs-id")

    fake_nipyapi.canvas.ensure_controller = ensure_controller
    fake_nipyapi.canvas.get_root_pg_id = lambda: "root"
    fake_nipyapi.canvas.get_process_group = lambda *args, **kwargs: types.SimpleNamespace(id="root")
    monkeypatch.setenv("GH_SECRETS_JSON", '{"DATABASE_PASSWORD":"resolved-password"}')
    module = import_cd_module("manage_controller_services")

    module.reconcile_controller_services(
        [{"name": "SQL Pool", "type": "org.apache.nifi.dbcp.DBCPConnectionPool", "properties": {"Password": "${{ secrets.DATABASE_PASSWORD }}"}}],
        root_pg=True,
    )

    assert captured["properties"] == {"Password": "resolved-password"}
    assert captured["allow_dynamic"] is True


def test_controller_service_resolves_variable_before_ensure(fake_nipyapi, import_cd_module, monkeypatch):
    captured = {}

    def ensure_management_controller(name, controller_type, properties=None, **kwargs):
        captured["properties"] = properties
        captured["allow_dynamic"] = kwargs.get("allow_dynamic")
        return _controller_service(name, state="ENABLED")

    fake_nipyapi.canvas.ensure_management_controller = ensure_management_controller
    monkeypatch.setenv("GH_VARS_JSON", '{"SERVICE_ENDPOINT":"https://service.example.invalid"}')
    module = import_cd_module("manage_controller_services")

    module.reconcile_controller_services(
        [{"name": "Lookup", "type": "org.example.Lookup", "properties": {"Endpoint": "${{ vars.SERVICE_ENDPOINT }}"}}],
    )

    assert captured["properties"] == {"Endpoint": "https://service.example.invalid"}
    assert captured["allow_dynamic"] is True
