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

"""nipyapi behaviour NiFi Hub relies on, pinned so a client upgrade that changes it fails here.

nipyapi's suite tests these against NiFi; these tests only fix the contract
NiFi Hub's lookups are written against (exact, case-sensitive names; several
matches are an error).
"""

import nipyapi
import pytest


def _service(name):
    return nipyapi.nifi.ControllerServiceEntity(
        id=f"id-{name}", component=nipyapi.nifi.ControllerServiceDTO(name=name))


def _getter(entities):
    def get(identifier, identifier_type="name", greedy=True):
        return nipyapi.utils.filter_obj(entities, identifier, identifier_type, greedy=greedy)
    return get


def test_exact_name_filter_is_case_sensitive():
    services = [_service("CSV Reader"), _service("csv reader"), _service("CSV Reader Extra")]
    found = nipyapi.utils.filter_obj(services, "CSV Reader", "name", greedy=False)
    assert found is services[0]


@pytest.mark.parametrize(
    ("names", "expected"),
    [([], None), (["CSV Reader"], "id-CSV Reader"), (["csv reader"], None)],
)
def test_strict_ambiguous_returns_none_or_the_one_match(names, expected):
    found = nipyapi.utils.resolve_entity(
        "CSV Reader", _getter([_service(n) for n in names]), nipyapi.nifi.ControllerServiceEntity,
        strict="ambiguous", greedy=False, identifier_type="name")
    assert (found.id if found else None) == expected


def test_strict_ambiguous_raises_on_several_matches():
    with pytest.raises(ValueError, match="Ambiguous"):
        nipyapi.utils.resolve_entity(
            "CSV Reader", _getter([_service("CSV Reader"), _service("CSV Reader")]),
            nipyapi.nifi.ControllerServiceEntity, strict="ambiguous", greedy=False, identifier_type="name")


def test_strict_true_raises_when_missing():
    with pytest.raises(ValueError, match="Not found"):
        nipyapi.utils.resolve_entity(
            "CSV Reader", _getter([]), nipyapi.nifi.ControllerServiceEntity,
            greedy=False, identifier_type="name")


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
