"""The DSH plugin keeps hardware-agnostic naming and identity.

The firmware and its protocol may legitimately talk about LEDs, pins and device
layouts.  The DSH plugin is a generic host-side layer, so its package identity,
metadata and display copy must not leak a particular board or chip.
"""

from __future__ import annotations

import json
import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

HARDWARE_WORDING = re.compile(
    r"esp32|esp-idf|espressif|waveshare|ws2812|sk6812|gpio|matrix|8x8|8×8|3x3|3×3",
    re.IGNORECASE,
)


class PluginNamingTest(unittest.TestCase):
    def test_plugin_identity_and_display_copy_are_generic(self) -> None:
        package = json.loads((ROOT / "plugin" / "package.json").read_text(encoding="utf-8"))
        self.assertEqual(package["name"], "@local/agent-notifier")
        self.assertNotRegex(package["description"], HARDWARE_WORDING)

        patch = (ROOT / "plugin" / "cordis.patch.yml").read_text(encoding="utf-8")
        self.assertIn("id: agent-notifier", patch)
        self.assertIn("'@local/agent-notifier'", patch)

        for locale in ("zh.json", "en.json"):
            meta = json.loads(
                (ROOT / "plugin" / "locale" / locale).read_text(encoding="utf-8")
            )["meta"]
            self.assertNotRegex(meta["title"], HARDWARE_WORDING)
            self.assertNotRegex(meta["description"], HARDWARE_WORDING)
            self.assertIn("notifierd", meta["description"])

        plugin_source = (ROOT / "plugin" / "index.js").read_text(encoding="utf-8")
        self.assertNotRegex(plugin_source, HARDWARE_WORDING)
        self.assertNotRegex(
            (ROOT / "plugin" / "icon.svg").read_text(encoding="utf-8"), HARDWARE_WORDING
        )


if __name__ == "__main__":
    unittest.main()
