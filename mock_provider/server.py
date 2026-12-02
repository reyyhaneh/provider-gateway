
import json
import os
import time
from http.server import (
    BaseHTTPRequestHandler,
    ThreadingHTTPServer,
)


PROVIDER_NAME = os.getenv("PROVIDER_NAME", "A")
DELAY_SECONDS = float(
    os.getenv("DELAY_SECONDS", "1")
)


class ProviderHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_POST(self):
        if self.path != "/v1/process":
            self.send_error(404)
            return

        length = int(
            self.headers.get("Content-Length", "0")
        )

        try:
            payload = json.loads(
                self.rfile.read(length)
            )
        except (ValueError, UnicodeDecodeError):
            self.send_error(400, "Invalid JSON")
            return

        time.sleep(DELAY_SECONDS)

        response = json.dumps({
            "provider": PROVIDER_NAME,
            "status": "success",
            "received": payload,
        }).encode("utf-8")

        self.send_response(200)
        self.send_header(
            "Content-Type",
            "application/json",
        )
        self.send_header(
            "Content-Length",
            str(len(response)),
        )
        self.end_headers()
        self.wfile.write(response)


if __name__ == "__main__":
    server = ThreadingHTTPServer(
        ("0.0.0.0", 9000),
        ProviderHandler,
    )

    print(
        f"Provider {PROVIDER_NAME} running",
        flush=True,
    )

    server.serve_forever()
