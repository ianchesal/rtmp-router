import json
import sys
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from urllib.parse import parse_qs

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import tailnet  # noqa: E402

SECRET = "tskey-client-secret"


class FakeApi(BaseHTTPRequestHandler):
    def reply(self, status, body):
        self.send_response(status)
        self.end_headers()
        self.wfile.write(json.dumps(body).encode())

    def authorized(self):
        return self.headers["Authorization"] == "Bearer token-1"

    def do_POST(self):
        form = parse_qs(self.rfile.read(int(self.headers["Content-Length"])).decode())
        expected = {"client_id": ["id-1"], "client_secret": [SECRET]}
        ok = self.path == "/api/v2/oauth/token" and form == expected
        self.reply(200 if ok else 401, {"access_token": "token-1"} if ok else {"message": SECRET})

    def do_GET(self):
        ok = self.path == "/api/v2/tailnet/-/devices" and self.authorized()
        self.reply(200 if ok else 403, {"devices": self.server.devices} if ok else {})

    def do_DELETE(self):
        self.server.deleted.append(self.path)
        self.reply(200 if self.authorized() else 403, None)

    def log_message(self, *args):
        pass


class RemoveDevices(unittest.TestCase):
    def setUp(self):
        self.server = HTTPServer(("127.0.0.1", 0), FakeApi)
        self.server.deleted = []
        self.server.devices = [
            {"id": "1", "hostname": "rtmp-router", "tags": ["tag:rtmp-router"]},
            {"id": "2", "hostname": "rtmp-router"},
            {"id": "3", "hostname": "other", "tags": ["tag:rtmp-router"]},
            {"id": "4", "hostname": "rtmp-router", "tags": ["tag:x", "tag:rtmp-router"]},
        ]
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        self.url = f"http://127.0.0.1:{self.server.server_port}"

    def test_removes_only_devices_with_both_the_name_and_the_tag(self):
        self.assertEqual(tailnet.remove_devices(self.url, "id-1", SECRET), 2)
        self.assertEqual(self.server.deleted, ["/api/v2/device/1", "/api/v2/device/4"])

    def test_an_api_error_does_not_reveal_the_secret(self):
        with self.assertRaises(tailnet.ApiError) as raised:
            tailnet.remove_devices(self.url, "wrong-id", SECRET)
        self.assertIn("401", str(raised.exception))
        self.assertNotIn(SECRET, str(raised.exception))
        self.assertEqual(self.server.deleted, [])


if __name__ == "__main__":
    unittest.main()
