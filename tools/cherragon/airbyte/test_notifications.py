import unittest
from uuid import UUID

from notifications import (
    InstallationError,
    configure_workspace,
    https_address,
    webhook_matches,
)


class NotificationSettingsTest(unittest.TestCase):
    def test_checks_normalized_readback_and_patches_only_webhooks(self):
        workspace_id = UUID("4ec92e70-37dd-4ba0-99e3-9eab62820c26")
        url = (
            "https://contexts.example/v1/webhooks/connectors/airbyte/notifications/test"
        )

        class Workspace:
            settings = {
                "success": {"email": {"enabled": True}},
                "connectionUpdate": {"email": {"enabled": True}},
            }
            patches = []

            def call(self, method, path, body=None):
                self.assert_path(path)
                if method == "PATCH":
                    self.patches.append(body)
                    for trigger, change in body["notifications"].items():
                        self.settings.setdefault(
                            trigger, {"email": {"enabled": False}}
                        ).update(change)
                    return {}
                return {
                    "workspaceId": str(workspace_id),
                    "notifications": self.settings,
                }

            def assert_path(self, path):
                if path != f"/workspaces/{workspace_id}":
                    raise AssertionError(path)

        api = Workspace()
        configure_workspace(api, workspace_id, url, update=True)
        configure_workspace(api, workspace_id, url, update=False)
        configure_workspace(api, workspace_id, url, update=True)
        webhook = {"webhook": {"enabled": True, "url": url}}
        self.assertEqual(
            api.patches, [{"notifications": {"success": webhook, "failure": webhook}}]
        )
        self.assertTrue(api.settings["success"]["email"]["enabled"])
        self.assertFalse(api.settings["failure"]["email"]["enabled"])
        self.assertTrue(api.settings["connectionUpdate"]["email"]["enabled"])
        api.settings["failure"]["webhook"]["enabled"] = False
        self.assertFalse(webhook_matches(api.settings, url))

    def test_requires_a_bound_https_origin_for_the_notification_receiver(self):
        self.assertEqual(
            https_address("https://contexts.example:443/", "receiver"),
            "https://contexts.example:443",
        )
        for url in (
            "http://contexts.example",
            "https://user:pass@contexts.example",
            "https://contexts.example/foo",
            "https://contexts.example/?query=1",
            "https://contexts.example/#anchor",
        ):
            with self.subTest(url=url), self.assertRaises(InstallationError):
                https_address(url, "receiver")

    def test_api_address_requires_public_api_path(self):
        public = "https://airbyte.example/api/public/v1"
        self.assertEqual(
            https_address(public + "/", "api", path="/api/public/v1"), public
        )
        with self.assertRaises(InstallationError):
            https_address(
                "https://airbyte.example/api/v1", "api", path="/api/public/v1"
            )


if __name__ == "__main__":
    unittest.main()
