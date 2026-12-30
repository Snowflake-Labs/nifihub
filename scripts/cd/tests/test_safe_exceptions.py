#!/usr/bin/env python3
# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

import pytest


class _ApiError(Exception):
    def __init__(self, status=None, reason=None):
        super().__init__("HTTP response headers: Set-Cookie: secret\nHTTP response body: sensitive")
        self.status, self.reason = status, reason


class _HeaderBodyOnlyError(Exception):
    def __str__(self):
        return (
            "HTTP response headers: Set-Cookie: secret-cookie\n"
            "Authorization: Bearer token\n"
            "HTTP response body: sensitive body"
        )


# The one shared sanitiser: an API error reports only its status and reason; otherwise response
# headers and bodies are stripped, falling back to the exception's class name.
@pytest.mark.parametrize(
    ("exc", "expected"),
    [
        (_ApiError(409, "Conflict"), "HTTP 409 Conflict"),
        (_ApiError(status=500), "HTTP 500"),
        (_ApiError(reason="Forbidden"), "Forbidden"),
        (_HeaderBodyOnlyError(), "_HeaderBodyOnlyError"),
        (RuntimeError("lookup failed\nCookie: abc"), "lookup failed Cookie: [redacted]"),
    ],
)
def test_format_safe_exception_never_leaks_response_details(import_cd_module, exc, expected):
    module = import_cd_module("safe_exceptions")

    assert module.format_safe_exception(exc) == expected
