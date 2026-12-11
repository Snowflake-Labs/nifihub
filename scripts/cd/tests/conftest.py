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

import importlib
import inspect
import os
import sys
import types

import pytest


SCRIPTS_CD_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))

if SCRIPTS_CD_DIR not in sys.path:
    sys.path.insert(0, SCRIPTS_CD_DIR)


class _Model:
    def __init__(self, **kwargs):
        self.__dict__.update(kwargs)


class _ReferenceTypeDTO:
    def __init__(self, reference_type=None):
        self._reference_type = reference_type

    @property
    def reference_type(self):
        return self._reference_type

    @reference_type.setter
    def reference_type(self, value):
        self._reference_type = value


class _ParameterGroupConfigurationEntity:
    def __init__(self, parameter_sensitivities=None):
        self._parameter_sensitivities = parameter_sensitivities

    @property
    def parameter_sensitivities(self):
        return self._parameter_sensitivities

    @parameter_sensitivities.setter
    def parameter_sensitivities(self, value):
        self._parameter_sensitivities = value


def _canvas_bridge(api_methods, nifi_models):
    """nipyapi.canvas functions served from the per-test fake NiFi state in api_methods.

    Tests describe NiFi with fake generated-API methods; these give the scripts the
    nipyapi functions they call, reading that state at call time.
    """
    def call(api_name, method_name, **kwargs):
        return api_methods[api_name][method_name](**kwargs)

    def first(api_name, *method_names):
        for name in method_names:
            if name in api_methods[api_name]:
                return name
        raise AssertionError(f"Test did not install any of {api_name}.{method_names}")

    def schedule(entity, state, api_name, method_names, entity_name):
        models = nifi_models()
        method = first(api_name, *method_names)
        call(api_name, method, id=entity.id, body=getattr(models, entity_name)(revision=entity.revision, state=state))
        return True

    def update_processor(processor, update=None, **_kwargs):
        models = nifi_models()
        body = models.ProcessorEntity(
            id=processor.id, revision=processor.revision,
            component=models.ProcessorDTO(id=processor.id, config=update),
        )
        return call("ProcessorsApi", "update_processor", id=processor.id, body=body)

    def update_controller(controller, update, **_kwargs):
        models = nifi_models()
        update.id = controller.id
        body = models.ControllerServiceEntity(id=controller.id, revision=controller.revision, component=update)
        return call("ControllerServicesApi", "update_controller_service", id=controller.id, body=body)

    return {
        "get_process_group": lambda identifier, identifier_type="name", **_kw: call(
            "ProcessGroupsApi", "get_process_group", id=identifier),
        "get_processor": lambda identifier, identifier_type="name", **_kw: call(
            "ProcessorsApi", "get_processor", id=identifier),
        "get_controller": lambda identifier, identifier_type="name", **_kw: call(
            "ControllerServicesApi", "get_controller_service", id=identifier),
        "list_all_processors": lambda pg_id="root": call(
            "ProcessGroupsApi", "get_processors", id=pg_id, include_descendant_groups=True).processors,
        "list_all_controllers": lambda pg_id="root", descendants=True, include_ancestors=True, **_kw: call(
            "FlowApi", "get_controller_services_from_group", id=pg_id,
            include_ancestor_groups=include_ancestors, include_descendant_groups=descendants).controller_services,
        "schedule_processor": lambda processor, scheduled, **_kw: schedule(
            processor, scheduled, "ProcessorsApi", ("update_run_status5", "update_run_status4"), "ProcessorRunStatusEntity"),
        "schedule_controller": lambda controller, scheduled, **_kw: schedule(
            controller, scheduled, "ControllerServicesApi", ("update_run_status2", "update_run_status1"),
            "ControllerServiceRunStatusEntity"),
        "update_processor": update_processor,
        "update_controller": update_controller,
    }


def _parameters_bridge(api_methods):
    """nipyapi.parameters reads served from the per-test fake NiFi state in api_methods."""
    def call(api_name, method_name, **kwargs):
        return api_methods[api_name][method_name](**kwargs)

    def list_assets(context_id):
        return [
            {"id": e.asset.id, "name": e.asset.name, "digest": getattr(e.asset, "digest", None),
             "missing_content": e.asset.missing_content}
            for e in (call("ParameterContextsApi", "get_assets1", context_id=context_id).assets or [])
        ]

    return {
        "list_all_parameter_providers": lambda: call("FlowApi", "get_parameter_providers").parameter_providers,
        "list_all_parameter_contexts": lambda: call("FlowApi", "get_parameter_contexts").parameter_contexts,
        "get_parameter_context": lambda identifier, identifier_type="name", **_kw: call(
            "ParameterContextsApi", "get_parameter_context", id=identifier),
        "list_assets": list_assets,
    }


def _build_fake_nipyapi_module():
    allowed_api_methods = {
        "FlowApi": {
            "get_controller_services_from_group",
            "get_controller_services_from_controller",
            "get_parameter_contexts",
            "get_parameter_providers",
            "get_versions",
            "schedule_components",
            "activate_controller_services",
        },
        "ControllerApi": {
            "create_controller_service",
            "get_flow_registry_clients",
            "create_parameter_provider",
        },
        "ControllerServicesApi": {
            "get_controller_service",
            "update_controller_service",
            "update_run_status1",
            "update_run_status2",
            "remove_controller_service",
        },
        "ProcessGroupsApi": {
            "get_process_group",
            "get_process_groups",
            "get_processors",
            "create_controller_service",
            "create_controller_service1",
            "create_process_group",
            "update_process_group",
            "create_empty_all_connections_request",
            "get_drop_all_flowfiles_request",
            "remove_drop_request1",
            "remove_process_group",
        },
        "ProcessorsApi": {
            "get_processor",
            "update_processor",
            "update_run_status4",
            "update_run_status5",
        },
        "ParameterProvidersApi": {
            "update_parameter_provider",
            "fetch_parameters",
        },
        "ParameterContextsApi": {
            "get_parameter_context",
            "get_assets",
            "get_assets1",
            "create_asset",
            "create_asset1",
            "create_parameter_context",
            "submit_parameter_context_update",
            "get_parameter_context_update",
            "delete_update_request",
        },
    }
    api_methods = {
        "FlowApi": {},
        "ControllerApi": {},
        "ControllerServicesApi": {},
        "ProcessGroupsApi": {},
        "ProcessorsApi": {},
        "ParameterProvidersApi": {},
        "ParameterContextsApi": {},
    }

    def _api_class(api_name):
        class _Api:
            def __getattr__(self, item):
                if item not in allowed_api_methods[api_name]:
                    raise AssertionError(f"Unexpected fake {api_name} method: {item}")
                if item not in api_methods[api_name]:
                    raise AttributeError(item)
                return lambda *args, **kwargs: api_methods[api_name][item](*args, **kwargs)

        return _Api

    module = types.ModuleType("nipyapi")
    module.api_methods = api_methods
    module.config = types.SimpleNamespace(
        nifi_config=types.SimpleNamespace(host="", api_client=None, api_key={}, verify_ssl=True)
    )
    module.security = types.SimpleNamespace(
        service_login=lambda **kwargs: None,
        set_service_auth_token=lambda **kwargs: None,
    )
    module.utils = types.SimpleNamespace(
        set_endpoint=lambda url, **kwargs: setattr(module.config.nifi_config, "host", url),
    )
    module.profiles = types.SimpleNamespace(
        switch=lambda config: setattr(module.config.nifi_config, "host", config["nifi_url"]),
    )
    module.canvas = types.SimpleNamespace(
        get_root_pg_id=lambda: "root",
        schedule_process_group=lambda *args, **kwargs: None,
        **_canvas_bridge(api_methods, nifi_models=lambda: module.nifi),
    )
    module.parameters = types.SimpleNamespace(**_parameters_bridge(api_methods))
    module.layout = types.SimpleNamespace(suggest_pg_position=lambda parent_id: (0.0, 0.0))
    module.versioning = types.SimpleNamespace(
        revert_flow_ver=lambda *args, **kwargs: None,
        update_git_flow_ver=lambda *args, **kwargs: None,
    )

    nifi = types.SimpleNamespace(
        FlowApi=_api_class("FlowApi"),
        ControllerApi=_api_class("ControllerApi"),
        ControllerServicesApi=_api_class("ControllerServicesApi"),
        ProcessGroupsApi=_api_class("ProcessGroupsApi"),
        ProcessorsApi=_api_class("ProcessorsApi"),
        ParameterProvidersApi=_api_class("ParameterProvidersApi"),
        ParameterContextsApi=_api_class("ParameterContextsApi"),
        ControllerServiceReferencingComponentDTO=_ReferenceTypeDTO,
        ParameterGroupConfigurationEntity=_ParameterGroupConfigurationEntity,
    )
    for model_name in [
        "ControllerServiceEntity",
        "RevisionDTO",
        "ControllerServiceDTO",
        "BundleDTO",
        "ControllerServiceRunStatusEntity",
        "ProcessorEntity",
        "ProcessorDTO",
        "ProcessorConfigDTO",
        "ProcessorRunStatusEntity",
        "ActivateControllerServicesEntity",
        "ScheduleComponentsEntity",
        "ProcessGroupEntity",
        "ProcessGroupDTO",
        "PositionDTO",
        "VersionControlInformationDTO",
        "ParameterContextEntity",
        "ParameterContextDTO",
        "ParameterEntity",
        "ParameterDTO",
        "AssetReferenceDTO",
        "ParameterContextReferenceEntity",
        "ParameterContextReferenceDTO",
    ]:
        setattr(nifi, model_name, type(model_name, (_Model,), {}))
    module.nifi = nifi
    module.allowed_api_methods = allowed_api_methods
    return module


if "nipyapi" not in sys.modules:
    sys.modules["nipyapi"] = _build_fake_nipyapi_module()


@pytest.fixture
def fake_nipyapi(monkeypatch):
    module = _build_fake_nipyapi_module()
    monkeypatch.setitem(sys.modules, "nipyapi", module)
    return module


@pytest.fixture(autouse=True)
def cd_sys_path(monkeypatch):
    if SCRIPTS_CD_DIR not in sys.path:
        monkeypatch.syspath_prepend(SCRIPTS_CD_DIR)


@pytest.fixture
def import_cd_module(monkeypatch):
    imported = []

    def _import(module_name, stub_modules=None):
        for name, module in (stub_modules or {}).items():
            monkeypatch.setitem(sys.modules, name, module)
        for existing in list(sys.modules):
            if existing == module_name or existing.startswith(f"{module_name}."):
                sys.modules.pop(existing, None)
        module = importlib.import_module(module_name)
        imported.append(module_name)
        return module

    return _import


@pytest.fixture
def real_nipyapi_method_names():
    fake_module = sys.modules.pop("nipyapi", None)
    try:
        import nipyapi as real_nipyapi  # type: ignore
    except Exception:
        if fake_module is not None:
            sys.modules["nipyapi"] = fake_module
        return {}

    try:
        method_names = {}
        for api_name in (
            "FlowApi",
            "ProcessGroupsApi",
            "ProcessorsApi",
            "ControllerServicesApi",
            "ControllerApi",
        ):
            api_cls = getattr(real_nipyapi.nifi, api_name, None)
            if api_cls is None:
                continue
            method_names[api_name] = {
                name: inspect.signature(value)
                for name, value in inspect.getmembers(api_cls)
                if callable(value) and not name.startswith("_")
            }
        return method_names
    finally:
        for module_name in list(sys.modules):
            if module_name == "nipyapi" or module_name.startswith("nipyapi."):
                sys.modules.pop(module_name, None)
        if fake_module is not None:
            sys.modules["nipyapi"] = fake_module