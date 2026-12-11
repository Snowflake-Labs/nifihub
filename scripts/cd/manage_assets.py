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

#!/usr/bin/env python3
from collections import Counter

import nipyapi

from safe_exceptions import format_safe_exception


def validate_asset_specs(assets_spec, scope_name):
    for key, problem in (("name", "Duplicate asset names declared"), ("parameter", "Multiple assets declared for the same parameter")):
        repeated = sorted(value for value, count in Counter(a[key] for a in assets_spec).items() if count > 1)
        if repeated:
            raise RuntimeError(f"[assets] {problem} for {scope_name}: {', '.join(repeated)}")


def ensure_asset(context_id, asset_spec):
    """Return the context's asset with the spec's name, downloading and uploading it if absent."""
    try:
        result = nipyapi.ci.upload_asset(context_id=context_id, url=asset_spec["url"], filename=asset_spec["name"])
    except Exception as exc:
        raise RuntimeError(f"[assets] Asset '{asset_spec['name']}': {format_safe_exception(exc)}") from None
    action = "Uploaded" if result["uploaded"] == "true" else "Using existing"
    print(f"[assets] {action} asset '{result['asset_name']}' in '{result['context_name']}'")
    return {"id": result["asset_id"], "name": result["asset_name"]}
