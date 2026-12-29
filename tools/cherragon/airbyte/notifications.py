"""Configure native success and failure webhooks for an existing Airbyte workspace."""

import argparse
import json
import os
import re
import ssl
import sys
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import HTTPSHandler, HTTPRedirectHandler, Request, build_opener
from uuid import UUID


TRIGGERS = ("success", "failure")
WEBHOOK_ROUTE = "/v1/webhooks/connectors/airbyte/notifications/"


class InstallationError(Exception):
    pass


class NoRedirects(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def https_address(value: str, setting: str, *, path: str = "") -> str:
    parts = urlsplit(value)
    if (
        parts.scheme != "https"
        or not parts.hostname
        or parts.username is not None
        or parts.password is not None
        or parts.query
        or parts.fragment
        or parts.path.rstrip("/") != path
    ):
        raise InstallationError(
            f"{setting} must be an HTTPS address ending in {path or 'the host'}"
        )
    return value.rstrip("/")


def require(setting: str) -> str:
    value = os.environ.get(setting)
    if not value:
        raise InstallationError(f"Set {setting}")
    return value


def webhook_matches(notifications: dict[str, Any], url: str) -> bool:
    for trigger in TRIGGERS:
        webhook = (notifications.get(trigger) or {}).get("webhook") or {}
        if webhook.get("enabled") is not True or webhook.get("url") != url:
            return False
    return True


def webhook_patch(url: str) -> dict[str, Any]:
    return {trigger: {"webhook": {"enabled": True, "url": url}} for trigger in TRIGGERS}


class Airbyte:
    def __init__(self, base: str, tls: ssl.SSLContext):
        self.base = base
        self.token = None
        self.opener = build_opener(HTTPSHandler(context=tls), NoRedirects())

    def call(
        self, method: str, path: str, body: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        headers = {"Accept": "application/json"}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        if body is not None:
            headers["Content-Type"] = "application/json"
        payload = None if body is None else json.dumps(body).encode()
        request = Request(
            self.base + path, data=payload, headers=headers, method=method
        )
        try:
            with self.opener.open(request, timeout=15) as response:
                raw = response.read()
            answer = json.loads(raw) if raw else {}
        except HTTPError as error:
            raise InstallationError(
                f"{method} {path} returned HTTP {error.code}"
            ) from None
        except (OSError, URLError, ValueError) as error:
            raise InstallationError(
                f"{method} {path} failed ({type(error).__name__})"
            ) from None
        if not isinstance(answer, dict):
            raise InstallationError(f"{method} {path} did not return a JSON object")
        return answer

    def sign_in(self, client_id: str, client_secret: str) -> None:
        response = self.call(
            "POST",
            "/applications/token",
            {
                "client_id": client_id,
                "client_secret": client_secret,
                "grant-type": "client_credentials",
            },
        )
        token = response.get("access_token")
        if not isinstance(token, str) or not token:
            raise InstallationError("Airbyte returned no application token")
        self.token = token


def configure_workspace(
    api: Airbyte, workspace_id: UUID, url: str, *, update: bool
) -> None:
    path = f"/workspaces/{workspace_id}"
    workspace = api.call("GET", path)
    if workspace.get("workspaceId") != str(workspace_id):
        raise InstallationError("Airbyte returned a different workspace identity")
    current = workspace.get("notifications") or {}
    if webhook_matches(current, url):
        return
    if not update:
        raise InstallationError(
            "Native success and failure notification settings differ"
        )
    api.call("PATCH", path, {"notifications": webhook_patch(url)})
    confirmed = api.call("GET", path)
    if confirmed.get("workspaceId") != str(workspace_id) or not webhook_matches(
        confirmed.get("notifications") or {}, url
    ):
        raise InstallationError(
            "Airbyte did not persist the native workspace notification settings"
        )


def check_workload_route() -> None:
    origin = https_address(
        require("AIRBYTE_WORKLOAD_API_ORIGIN"), "AIRBYTE_WORKLOAD_API_ORIGIN"
    )
    tls = ssl.create_default_context()
    if ca_file := os.environ.get("AIRBYTE_WORKLOAD_API_CA_FILE"):
        tls.load_verify_locations(cafile=ca_file)
    path = "/api/v1/workload/00000000-0000-0000-0000-000000000000"
    opener = build_opener(HTTPSHandler(context=tls), NoRedirects())
    try:
        with opener.open(origin + path, timeout=15):
            raise InstallationError(
                "The workload read route accepted an unauthenticated request"
            )
    except HTTPError as error:
        if error.code not in (401, 403):
            raise InstallationError(
                f"The workload read route returned HTTP {error.code}"
            ) from None
    except OSError as error:
        raise InstallationError(
            f"The workload read route failed ({type(error).__name__})"
        ) from None


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("check", "configure"))
    options = parser.parse_args()
    try:
        base = https_address(
            require("AIRBYTE_API_BASE_URL"),
            "AIRBYTE_API_BASE_URL",
            path="/api/public/v1",
        )
        receiver = https_address(
            require("AIRBYTE_WEBHOOK_ORIGIN"), "AIRBYTE_WEBHOOK_ORIGIN"
        )
        secret = require("AIRBYTE_WEBHOOK_SECRET")
        if not re.fullmatch(r"[A-Za-z0-9_-]{32,256}", secret):
            raise InstallationError(
                "AIRBYTE_WEBHOOK_SECRET must have 32 to 256 base64url characters"
            )
        workspace_id = UUID(require("AIRBYTE_WORKSPACE_ID"))
        tls = ssl.create_default_context()
        if ca_file := os.environ.get("AIRBYTE_API_CA_FILE"):
            tls.load_verify_locations(cafile=ca_file)
        api = Airbyte(base, tls)
        api.sign_in(require("AIRBYTE_CLIENT_ID"), require("AIRBYTE_CLIENT_SECRET"))
        configure_workspace(
            api,
            workspace_id,
            receiver + WEBHOOK_ROUTE + secret,
            update=options.command == "configure",
        )
        if options.command == "check":
            check_workload_route()
        print(
            f"Verified native success and failure notifications for Airbyte workspace {workspace_id}."
        )
    except (InstallationError, OSError, ValueError) as error:
        sys.exit(
            str(error)
            if isinstance(error, InstallationError)
            else f"Invalid installation settings ({type(error).__name__})"
        )


if __name__ == "__main__":
    main()
