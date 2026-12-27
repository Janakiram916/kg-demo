"""Print the notifications that the pipeline sends. Stands in for Slack, Teams or email."""

import json
from http.server import BaseHTTPRequestHandler, HTTPServer


class Receiver(BaseHTTPRequestHandler):
    def do_POST(self) -> None:
        message = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.send_response(200)
        self.end_headers()
        print(message["text"])
        for row in message["failed_rows"][:3]:
            print(f"  {json.dumps(row)}")
        if len(message["failed_rows"]) > 3:
            print(f"  and {len(message['failed_rows']) - 3} more")

    def log_message(self, format: str, *args: object) -> None:
        """Print only the notifications, not every request."""


HTTPServer(("", 8000), Receiver).serve_forever()
