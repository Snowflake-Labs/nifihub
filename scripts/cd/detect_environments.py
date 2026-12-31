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
"""Detect changed config environments and output GitHub Actions matrix.

Emits one item per changed config environment, keyed by the account's
github_environment field.
"""
import argparse
import json
import os
import subprocess
import sys

import yaml

from environment_config import load_config
from safe_exceptions import format_safe_exception


def _last_success_sha():
    """Return the HEAD SHA of the last fully-applied CD run.

    After a failure, the next success may have an empty diff (HEAD~1
    already contained the failed changes). To find a reliable base,
    walk runs newest-first and find a success whose immediate
    predecessor was also a success (meaning its diff was computed
    against a clean state).
    """
    token = os.environ.get("GITHUB_TOKEN", "")
    repo = os.environ.get("GITHUB_REPOSITORY", "")
    if not token or not repo:
        return None
    try:
        result = subprocess.run(
            [
                "gh", "api",
                f"repos/{repo}/actions/workflows/environment-cd.yml/runs",
                "--method", "GET",
                "-f", "branch=main",
                "-f", "per_page=30",
                "--jq", "[.workflow_runs[] | {sha: .head_sha, conclusion: .conclusion}]",
            ],
            capture_output=True,
            text=True,
            timeout=15,
        )
        runs = json.loads(result.stdout.strip())
        if not runs:
            return None

        terminal = [r for r in runs if r.get("conclusion") in ("success", "failure")]
        if not terminal:
            return None

        for i in range(len(terminal)):
            if terminal[i]["conclusion"] != "success":
                continue
            if i + 1 >= len(terminal):
                print(f"[detect] First-ever success: {terminal[i]['sha'][:12]}")
                return terminal[i]["sha"]
            if terminal[i + 1]["conclusion"] == "success":
                print(f"[detect] Clean success (preceded by success): {terminal[i]['sha'][:12]}")
                return terminal[i]["sha"]

        print("[detect] No clean success found — full reconciliation needed")
        return None
    except Exception as e:
        print(f"[detect] Could not query last success: {format_safe_exception(e)}")
    return None


def _diff_base():
    sha = _last_success_sha()
    if sha:
        check = subprocess.run(
            ["git", "cat-file", "-t", sha],
            capture_output=True, text=True,
        )
        if check.returncode == 0:
            return sha
        print(f"[detect] SHA {sha[:12]} not in local history, falling back to HEAD~1")
    return "HEAD~1"


def _resolve(rev):
    """rev as a commit SHA, so a later job resolves the same commit; rev itself if unknown."""
    shown = subprocess.run(["git", "rev-parse", "--verify", "--quiet", f"{rev}^{{commit}}"],
                           capture_output=True, text=True)
    return shown.stdout.strip() if shown.returncode == 0 else rev


def github_environment(cfg, config_env):
    """The GitHub Environment whose secrets a config's runs use."""
    return (cfg or {}).get("account", {}).get("github_environment", config_env)


def _changed_configs(base):
    result = subprocess.run(
        ["git", "diff", "--name-only", base, "HEAD", "--", "environments/*/config.yaml"],
        capture_output=True,
        text=True,
    )
    changed = [f.strip() for f in result.stdout.strip().split("\n") if f.strip()]
    return [f for f in changed if len(f.split("/")) >= 3 and os.path.isfile(f)]


def _config_at(rev, path):
    """The config as committed at rev, or None if it did not exist there."""
    shown = subprocess.run(["git", "show", f"{rev}:{path}"], capture_output=True, text=True)
    return yaml.safe_load(shown.stdout) or {} if shown.returncode == 0 else None


def items_for(paths, pinned_base=None):
    """One matrix item per config environment.

    pinned_base: for a pull request, the base commit. A config that exists there
    must keep the github_environment it has there, so a change to a config cannot
    move its run to another environment's secrets before the change is merged.
    """
    items, errors, seen = [], [], set()
    for path in paths:
        config_env = path.split("/")[1]
        if config_env in seen:
            continue
        seen.add(config_env)
        try:
            github_env = github_environment(load_config(path), config_env)
        except Exception as exc:
            errors.append(f"{path}: cannot be read: {format_safe_exception(exc)}")
            continue
        if pinned_base:
            base_cfg = _config_at(pinned_base, path)
            if base_cfg is not None and github_environment(base_cfg, config_env) != github_env:
                errors.append(
                    f"{path}: account.github_environment changes to '{github_env}'; "
                    "a change of environment is applied only after merge"
                )
                continue
        items.append({"config_env": config_env, "github_env": github_env})
    return items, errors


def write_outputs(items, output_path=None, base_sha=""):
    lines = [
        f"has_changes={'true' if items else 'false'}",
        f"items={json.dumps(items)}",
        f"base_sha={base_sha}",
    ]
    output = "\n".join(lines) + "\n"
    if output_path:
        with open(output_path, "a") as f:
            f.write(output)
    else:
        print(output, end="")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", nargs="?", help="GITHUB_OUTPUT file; stdout when omitted")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--env", help="the one config environment to run (workflow_dispatch)")
    mode.add_argument("--pr-base", help="pull request base commit; configs changed since it")
    args = parser.parse_args(argv)

    if args.env:
        path = f"environments/{args.env}/config.yaml"
        if not os.path.isfile(path):
            print(f"Error: {path} not found", file=sys.stderr)
            sys.exit(1)
        paths, pinned, base = [path], None, _diff_base()
    elif args.pr_base:
        print(f"[detect] Diffing {args.pr_base} against HEAD")
        paths, pinned, base = _changed_configs(args.pr_base), args.pr_base, args.pr_base
    else:
        base = _diff_base()
        print(f"[detect] Diffing {base} against HEAD")
        paths, pinned = _changed_configs(base), None

    items, errors = items_for(paths, pinned_base=pinned)
    if errors:
        for error in errors:
            print(f"Error: {error}", file=sys.stderr)
        sys.exit(1)
    write_outputs(items, args.output, base_sha=_resolve(base))


if __name__ == "__main__":
    main()
