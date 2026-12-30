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

"""The conftest boundary contract: stubs must match the installed nipyapi.

nipyapi's lookup semantics NiFi Hub relies on (exact, case-sensitive names;
several matches are an error) are tested in nipyapi's own suite.
"""

import pytest


def test_harness_rejects_functions_the_client_lacks(fake_nipyapi):
    with pytest.raises(AssertionError, match="does not exist in the installed nipyapi"):
        fake_nipyapi.canvas.no_such_function = lambda: None


def test_harness_rejects_arguments_the_client_does_not_accept(fake_nipyapi):
    fake_nipyapi.canvas.schedule_process_group = lambda *args, **kwargs: None
    with pytest.raises(AssertionError, match="does not accept"):
        fake_nipyapi.canvas.schedule_process_group("pg", False, no_such_argument=True)


def test_harness_reports_unstubbed_functions(fake_nipyapi):
    with pytest.raises(AttributeError, match="did not stub nipyapi.canvas.get_processor"):
        fake_nipyapi.canvas.get_processor("x")
