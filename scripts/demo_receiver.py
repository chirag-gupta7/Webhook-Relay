"""Small configurable HTTP receiver for delivery demos.

Return failures with:
    python scripts/demo_receiver.py --port 9000 --status 500

Return success with:
    python scripts/demo_receiver.py --port 9000 --status 200
"""

import argparse
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class Handler(BaseHTTPRequestHandler):
    status = 200

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length)
        try:
            parsed = json.loads(body)
        except ValueError:
            parsed = {"invalid_json": True}
        print(
            json.dumps(
                {
                    "path": self.path,
                    "delivery": self.headers.get("X-Webhook-Relay-Delivery"),
                    "attempt": self.headers.get("X-Webhook-Relay-Attempt"),
                    "idempotency_key": self.headers.get("Idempotency-Key"),
                    "payload_keys": sorted(parsed)[:10],
                }
            ),
            flush=True,
        )
        self.send_response(self.status)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(b'{"received": true}')

    def log_message(self, *args):
        pass


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=9000)
    parser.add_argument("--status", type=int, default=200)
    args = parser.parse_args()
    Handler.status = args.status
    server = ThreadingHTTPServer(("127.0.0.1", args.port), Handler)
    print(
        f"demo receiver on http://127.0.0.1:{args.port} returning {args.status}",
        flush=True,
    )
    server.serve_forever()


if __name__ == "__main__":
    main()
