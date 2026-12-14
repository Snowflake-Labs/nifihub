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

"""Snowflake SQL through the snow CLI, with "not found" kept apart from every other failure.

Snowflake answers a DESCRIBE of a missing object with error 002003, "does not
exist or not authorized": by design it does not say which, so a role without
privileges on an object sees the same answer as for a missing one. Only that
code means "not there". A lost connection, a timeout, a rejected token or a
network policy is an error, never an empty answer, so a plan or apply cannot
mistake an unreachable account for one with nothing in it.
"""
import json
import os
import re
import subprocess
import tempfile

_NOT_FOUND = re.compile(r"\b002003\b")


class SnowflakeNotFound(RuntimeError):
    """The object does not exist, or the role has no privilege on it (Snowflake error 002003)."""


def _parse_account(account_url):
    host = account_url.replace("https://", "").replace("http://", "").rstrip("/")
    account = host.split(".snowflakecomputing.com")[0] if ".snowflakecomputing.com" in host else host
    return account, host


def snow_sql(sql, account_url, pat, user, role, database=None, schema=None, timeout=300):
    """Run sql and return its rows.

    Raises:
        SnowflakeNotFound: Snowflake reported the object missing or not authorized.
        RuntimeError: any other failure, including no connection and timeouts.
    """
    account, host = _parse_account(account_url)
    with tempfile.NamedTemporaryFile(mode="w", suffix=".token", delete=False) as f:
        f.write(pat.strip())
        token_file = f.name
    try:
        cmd = [
            "snow", "sql", "-q", sql,
            "-x",
            "--account", account,
            "--host", host,
            "--user", user,
            "--authenticator", "PROGRAMMATIC_ACCESS_TOKEN",
            "--token-file-path", token_file,
            "--role", role,
            "--format", "json",
        ]
        if database:
            cmd.extend(["--database", database])
        if schema:
            cmd.extend(["--schema", schema])
        try:
            result = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        except subprocess.TimeoutExpired:
            raise RuntimeError(f"snow sql timed out after {timeout}s\nSQL: {sql}") from None
    finally:
        os.unlink(token_file)
    if result.returncode != 0:
        error = SnowflakeNotFound if _NOT_FOUND.search(result.stderr) else RuntimeError
        raise error(f"snow sql failed: {result.stderr}\nSQL: {sql}")
    if result.stdout.strip():
        return json.loads(result.stdout)
    return []


def log_session_identity(**conn):
    """Print who the CD runs as, so a missing object can be read against the role that looked.

    Also the first query of a run, so a connection failure stops it here.
    """
    row = snow_sql("SELECT CURRENT_USER() AS U, CURRENT_ROLE() AS R, CURRENT_SECONDARY_ROLES() AS S", **conn)[0]
    secondary = json.loads(row.get("S") or "{}").get("roles") or "none"
    print(f"[preflight] Operating as user {row.get('U')} with role {row.get('R')} (secondary roles: {secondary})")


def describe(sql, **conn):
    """The first row DESCRIBE returns, or None when the object is not there; other failures raise."""
    try:
        rows = snow_sql(sql, **conn)
    except SnowflakeNotFound:
        return None
    if isinstance(rows, list):
        return rows[0] if rows else None
    return rows or None
