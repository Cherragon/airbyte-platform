import unittest

from notifications import InstallationError, https_address, with_context_webhooks


class NotificationSettingsTest(unittest.TestCase):
    def test_updates_sync_webhooks_without_removing_other_workspace_preferences(self):
        current = {
            "success": {"email": {"enabled": True}, "webhook": {"enabled": False}},
            "failure": {"webhook": {"enabled": True, "url": "https://old.example"}},
            "connectionUpdate": {"email": {"enabled": True}},
        }
        url = (
            "https://contexts.example/v1/webhooks/connectors/airbyte/notifications/test"
        )
        patched = with_context_webhooks(current, url)
        self.assertEqual(patched["success"]["email"], {"enabled": True})
        self.assertEqual(patched["success"]["webhook"], {"enabled": True, "url": url})
        self.assertEqual(patched["failure"]["webhook"], {"enabled": True, "url": url})
        self.assertEqual(patched["connectionUpdate"], current["connectionUpdate"])
        self.assertFalse(current["success"]["webhook"]["enabled"])
        self.assertEqual(with_context_webhooks(patched, url), patched)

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
