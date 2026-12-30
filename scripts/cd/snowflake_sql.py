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
import time

from safe_exceptions import format_safe_exception

_NOT_FOUND = re.compile(r"\b002003\b")


class SnowflakeNotFound(RuntimeError):
    """The object does not exist, or the role has no privilege on it (Snowflake error 002003)."""


def parse_account(account_url):
    host = account_url.replace("https://", "").replace("http://", "").rstrip("/")
    account = host.split(".snowflakecomputing.com")[0] if ".snowflakecomputing.com" in host else host
    return account, host


def snow_sql(sql, account_url, pat, user, role, database=None, schema=None, timeout=300):
    """Run sql and return its rows.

    Raises:
        SnowflakeNotFound: Snowflake reported the object missing or not authorized.
        RuntimeError: any other failure, including no connection and timeouts.
    """
    account, host = parse_account(account_url)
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


def sql_string(value):
    """value as a single-quoted SQL string literal, with quotes and backslashes escaped."""
    return "'" + str(value).replace("\\", "\\\\").replace("'", "''") + "'"


def fqn(database, schema, name):
    return f"{database}.{schema}.{name}"


def conn_from_env(required=True):
    """Snowflake connection settings from the SNOWFLAKE_* environment variables.

    required: raise KeyError when SNOWFLAKE_ACCOUNT_URL, SNOWFLAKE_PAT or SNOWFLAKE_USER is
    unset; when False they default to "".
    """
    env = os.environ.__getitem__ if required else (lambda key: os.environ.get(key, ""))
    return {
        "account_url": env("SNOWFLAKE_ACCOUNT_URL"),
        "pat": env("SNOWFLAKE_PAT"),
        "user": env("SNOWFLAKE_USER"),
        "role": os.environ.get("SNOWFLAKE_ROLE", "OPENFLOW_ADMIN"),
    }


def log_session_identity(**conn):
    """Print who the CD runs as, so a missing object can be read against the role that looked.

    Also the first query of a run, so a connection failure stops it here.
    """
    row = snow_sql("SELECT CURRENT_USER() AS U, CURRENT_ROLE() AS R, CURRENT_SECONDARY_ROLES() AS S", **conn)[0]
    secondary = json.loads(row.get("S") or "{}").get("roles") or "none"
    print(f"[preflight] Operating as user {row.get('U')} with role {row.get('R')} (secondary roles: {secondary})")


def col(row, key):
    """A column of a snow sql row, whichever case it came back in; None when there is no row."""
    if not row:
        return None
    return row.get(key) or row.get(key.upper()) or row.get(key.lower())


def describe(sql, required=False, **conn):
    """The first row DESCRIBE returns, or None when the object is not there; other failures raise.

    required: raise SnowflakeNotFound instead of returning None for a missing object.
    """
    try:
        rows = snow_sql(sql, **conn)
    except SnowflakeNotFound:
        if required:
            raise
        return None
    if isinstance(rows, list):
        return rows[0] if rows else None
    return rows or None


def run_create(sql, kind, label, exists_note, **conn):
    """Run a CREATE that can outlive snow sql's wait: False when the object already exists, else True (poll it)."""
    print(f"[{kind}] Creating {label}...")
    try:
        snow_sql(sql, timeout=900, **conn)
    except RuntimeError as e:
        err = str(e).lower()
        if "already exists" in err:
            print(f"[{kind}] {label} already exists — {exists_note}")
            return False
        if "timed out" not in err:
            raise
        print(f"[{kind}] CREATE command timed out, polling for status...")
    print(f"[{kind}] Waiting for {label} to become ACTIVE...")
    return True


def wait_status(kind, label, describe_fn, target_statuses, timeout=600, interval=15):
    """Poll describe_fn until the object reaches one of target_statuses; a *FAILED status raises."""
    start = time.time()
    while time.time() - start < timeout:
        try:
            status = col(describe_fn(), "status")
        except Exception as e:
            print(f"[{kind}] {label} describe failed ({format_safe_exception(e)}), retrying...")
            time.sleep(interval)
            continue
        if status in target_statuses:
            print(f"[{kind}] {label} reached status {status}")
            if "FAILED" in status:
                raise RuntimeError(f"{kind.capitalize()} {label} entered failed state: {status}")
            return status
        print(f"[{kind}] {label} status: {status}, waiting...")
        time.sleep(interval)
    raise TimeoutError(f"{kind.capitalize()} {label} did not reach {target_statuses} within {timeout}s")
