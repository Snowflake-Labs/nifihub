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

from diff_live import diff_nifi_state


def test_openflow_provisioned_objects_are_never_planned_for_removal():
    diff = diff_nifi_state({
        "controller_services": [{"name": "Openflow - Snowflake Connection Service", "type": "x"}],
        "parameter_providers": [{"name": "Openflow - Snowflake Parameter Provider", "type": "x"}],
        "flow_registries": [{"name": "ConnectorFlowRegistryClient", "type": "x"}],
    }, {})

    assert diff["controller_services"]["deleted"] == []
    assert diff["parameter_providers"]["deleted"] == []
    assert diff["flow_registries"]["deleted"] == []


def test_nifi_names_match_exactly():
    changes = diff_nifi_state(
        {"controller_services": [{"name": "csv reader", "type": "org.example.Reader", "properties": {}}]},
        {"controller_services": [{"name": "CSV Reader", "type": "org.example.Reader", "properties": {}}]},
    )["controller_services"]

    assert [c["name"] for c in changes["created"]] == ["CSV Reader"]
    assert [d["name"] for d in changes["deleted"]] == ["csv reader"]
