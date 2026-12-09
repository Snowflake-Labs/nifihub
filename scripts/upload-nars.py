#!/usr/bin/env python3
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
"""
Upload all NAR files from a directory to a Snowflake NiFi runtime.

Finds every *.nar file under the given directory.  For each NAR, reads
its coordinates (group, artifact, version) from META-INF/MANIFEST.MF and
checks whether an identical NAR is already installed on the runtime.  If
so the upload is skipped.  Otherwise the NAR is uploaded and we wait for
it to reach the "Installed" state.

Writes the list of *newly uploaded* NAR identifiers to stdout (one per
line) so the caller can record them for later cleanup.

Usage:
    python scripts/upload-nars.py --nar-dir extensions/ \
        --runtime-url https://host.snowflakecomputing.app/instance-name --pat <token>
"""

import argparse
import glob
import os
import re
import sys

import nipyapi


def _installed_nar(group, artifact, version):
    """Return the installed NAR with this exact coordinate, or None."""
    nar = nipyapi.extensions.get_nar_by_coordinate(group, artifact, version)
    if nar is not None and (nar.state or "").lower() == "installed":
        return nar
    return None


def upload_nars(nar_dir, runtime_url, pat):
    """Upload all .nar files found under nar_dir and return their identifiers."""
    base = re.sub(r"/nifi/?$", "", runtime_url.rstrip("/"))
    api_base = base + "/nifi-api"
    nipyapi.utils.set_endpoint(api_base)
    nipyapi.security.set_service_auth_token(service="nifi", token=pat)

    nar_files = sorted(glob.glob(os.path.join(nar_dir, "**", "*.nar"), recursive=True))
    if not nar_files:
        print("No .nar files found under %s" % nar_dir, file=sys.stderr)
        return []

    print("Found %d NAR(s) to upload" % len(nar_files), file=sys.stderr)
    uploaded_ids = []

    for nar_path in nar_files:
        filename = os.path.basename(nar_path)
        coord = nipyapi.extensions.read_nar_coordinate(file_path=nar_path)
        group, artifact, version = coord["group"], coord["artifact"], coord["version"]
        print("Processing %s (%s:%s:%s) ..." % (filename, group, artifact, version), file=sys.stderr)

        existing = _installed_nar(group, artifact, version)
        if existing is not None:
            print("  Already installed (id: %s), skipping." % existing.identifier, file=sys.stderr)
            continue

        print("  Uploading and waiting for install ...", file=sys.stderr)
        nar = nipyapi.extensions.upload_nar(file_path=nar_path)
        nar_id = nar.identifier
        print("  Installed — id: %s" % nar_id, file=sys.stderr)
        uploaded_ids.append(nar_id)
        print(nar_id)

    print("Done. %d NAR(s) uploaded, %d already present." % (
        len(uploaded_ids), len(nar_files) - len(uploaded_ids)), file=sys.stderr)
    return uploaded_ids


def main():
    parser = argparse.ArgumentParser(
        description="Upload NAR files to a Snowflake NiFi runtime"
    )
    parser.add_argument(
        "--nar-dir", required=True, help="Directory to search for .nar files"
    )
    parser.add_argument(
        "--runtime-url", required=True, help="Base URL of the Snowflake runtime"
    )
    parser.add_argument(
        "--pat", required=True, help="Personal Access Token for authentication"
    )
    args = parser.parse_args()

    try:
        upload_nars(args.nar_dir, args.runtime_url, args.pat)
    except Exception as exc:
        print("NAR upload failed: %s" % exc, file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
