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

"""Test harness: NiFi Hub's logic tested against stubbed nipyapi functions.

nipyapi's own suite tests what nipyapi does against NiFi. These tests cover
NiFi Hub's decisions, so each test stubs the nipyapi functions the code under
test calls. The stubs are strict: a stubbed function must exist in the
installed nipyapi, and every call is checked against the real signature. A
nipyapi release that removes or renames a function, or an argument, that NiFi
Hub uses therefore fails here.

Layout: this file holds what more than one test module uses. A builder or fake
used by one module stays in that module, beside the tests that read it; when a
second module needs it, move it here rather than copy it.
"""

import functools
import importlib
import inspect
import json
import os
import subprocess
import sys
import types

import nipyapi as _real_nipyapi
import pytest


SCRIPTS_CD_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
SCRIPTS_CI_DIR = os.path.abspath(os.path.join(SCRIPTS_CD_DIR, "..", "ci"))

if SCRIPTS_CD_DIR not in sys.path:
    sys.path.insert(0, SCRIPTS_CD_DIR)

# Pure helpers NiFi Hub relies on, used for real rather than stubbed.
_REAL_UTILS = ("resolve_entity", "filter_obj", "_apply_strict_mode", "is_uuid")


def _checked(name, real_function, stub):
    """Call stub only with arguments the real nipyapi function accepts."""
    signature = inspect.signature(real_function)

    @functools.wraps(stub)
    def call(*args, **kwargs):
        try:
            signature.bind(*args, **kwargs)
        except TypeError as exc:
            raise AssertionError(f"{name} called with arguments the installed nipyapi does not accept: {exc}") from None
        return stub(*args, **kwargs)

    return call


class _StrictNamespace:
    """A nipyapi namespace whose functions a test supplies."""

    def __init__(self, name, real, **attrs):
        object.__setattr__(self, "_name", name)
        object.__setattr__(self, "_real", real)
        for attr, value in attrs.items():
            setattr(self, attr, value)

    def __setattr__(self, attr, value):
        name = f"{self._name}.{attr}"
        if not hasattr(self._real, attr):
            raise AssertionError(f"{name} does not exist in the installed nipyapi")
        real = getattr(self._real, attr)
        if isinstance(value, types.SimpleNamespace) and inspect.ismodule(real):
            value = _StrictNamespace(name, real, **vars(value))
        elif inspect.isfunction(real) and callable(value):
            value = _checked(name, real, value)
        object.__setattr__(self, attr, value)

    def __getattr__(self, attr):
        raise AttributeError(f"test did not stub {self._name}.{attr}")


def _build_fake_nipyapi_module():
    module = _StrictNamespace("nipyapi", _real_nipyapi)
    for name in ("canvas", "parameters", "versioning", "ci", "extensions", "profiles", "layout", "security"):
        object.__setattr__(module, name, _StrictNamespace(f"nipyapi.{name}", getattr(_real_nipyapi, name)))
    utils = _StrictNamespace("nipyapi.utils", _real_nipyapi.utils)
    for name in _REAL_UTILS:
        object.__setattr__(utils, name, getattr(_real_nipyapi.utils, name))
    object.__setattr__(module, "utils", utils)
    object.__setattr__(module, "nifi", _real_nipyapi.nifi)
    object.__setattr__(module, "config", _real_nipyapi.config)
    module.profiles.switch = lambda config, *args, **kwargs: None
    return module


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
    """Import a NiFi Hub module fresh, with stub_modules in place of the named modules.

    Every cached NiFi Hub module is dropped first, so the module and its
    NiFi Hub imports bind to this test's nipyapi stub, not an earlier test's.
    """
    def _import(module_name, stub_modules=None):
        for name, module in list(sys.modules.items()):
            path = getattr(module, "__file__", None) or ""
            if os.path.dirname(os.path.abspath(path)) in (SCRIPTS_CD_DIR, SCRIPTS_CI_DIR):
                monkeypatch.delitem(sys.modules, name)
        for name, module in (stub_modules or {}).items():
            monkeypatch.setitem(sys.modules, name, module)
        return importlib.import_module(module_name)

    return _import


@pytest.fixture
def fake_snow(monkeypatch):
    """Answer snow sql by the first matching statement prefix; return the statements sent.

    An answer is the rows to return, or a function of the SQL returning them.
    """

    def install(answers):
        sent = []

        def run(cmd, **kwargs):
            sql = cmd[cmd.index("-q") + 1]
            sent.append(sql)
            rows = next((rows for prefix, rows in answers.items() if sql.startswith(prefix)), [])
            rows = rows(sql) if callable(rows) else rows
            return types.SimpleNamespace(returncode=0, stdout=json.dumps(rows), stderr="")

        monkeypatch.setattr(subprocess, "run", run)
        return sent

    return install


class HeaderBodyOnlyError(Exception):
    """An error whose text carries HTTP headers and a body, which must not be reported."""

    def __str__(self):
        return (
            "HTTP response headers: Set-Cookie: secret-cookie\n"
            "Authorization: Bearer token\n"
            "HTTP response body: sensitive body"
        )
