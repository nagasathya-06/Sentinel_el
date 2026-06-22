import json
import sys
import time
from http.server import BaseHTTPRequestHandler, HTTPServer


class RejectingNodeHandler(BaseHTTPRequestHandler):
    node_id = "PUBLIC"

    def _send_json(self, status, payload):
        body = json.dumps(payload, indent=2).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, fmt, *args):
        print(f"[{self.node_id}] {self.address_string()} - {fmt % args}")

    def do_GET(self):
        if self.path in ("/", "/status"):
            self._send_json(
                200,
                {
                    "node_id": self.node_id,
                    "status": "ONLINE_BUT_REJECTING_FOR_DEMO",
                    "accepting_complaints": False,
                    "chain_valid": True,
                    "timestamp": time.time(),
                },
            )
            return

        if self.path == "/chain/verify":
            self._send_json(
                200,
                {
                    "valid": True,
                    "message": "Rejecting demo node has no local chain.",
                    "node_id": self.node_id,
                },
            )
            return

        self._send_json(404, {"detail": "Not found"})

    def do_POST(self):
        content_length = int(self.headers.get("Content-Length", "0"))
        if content_length:
            self.rfile.read(content_length)

        if self.path == "/complaint/receive":
            self._send_json(
                503,
                {
                    "success": False,
                    "node_id": self.node_id,
                    "message": "Demo rejection: this node did not acknowledge the complaint.",
                    "timestamp": time.time(),
                },
            )
            return

        if self.path.startswith("/complaint/") and self.path.endswith("/status"):
            self._send_json(
                200,
                {
                    "success": False,
                    "node_id": self.node_id,
                    "message": "Status ignored by rejecting demo node.",
                    "timestamp": time.time(),
                },
            )
            return

        self._send_json(404, {"detail": "Not found"})


def main():
    node_id = sys.argv[1].upper() if len(sys.argv) > 1 else "PUBLIC"
    port = int(sys.argv[2]) if len(sys.argv) > 2 else 8004
    RejectingNodeHandler.node_id = node_id

    server = HTTPServer(("0.0.0.0", port), RejectingNodeHandler)
    print(f"{node_id} rejecting demo node running on port {port}")
    print("It will return HTTP 503 for /complaint/receive")
    server.serve_forever()


if __name__ == "__main__":
    main()
