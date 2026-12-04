"""Minimal HTTP API over the LiveWP service (stdlib only): GET /wp/<game_id>, GET /metrics, GET /healthz."""
import json
from http.server import BaseHTTPRequestHandler, HTTPServer

from wp.stream import LiveWP

SERVICE: LiveWP | None = None


class H(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/healthz":
            body, code = {"ok": True}, 200
        elif self.path == "/metrics":
            body, code = {**SERVICE.metrics, **SERVICE.slo()}, 200
        elif self.path.startswith("/wp/"):
            v = SERVICE.get(self.path[4:]); body, code = (v, 200) if v else ({"error": "unknown game"}, 404)
        else:
            body, code = {"error": "not found"}, 404
        self.send_response(code); self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "public, max-age=2"); self.end_headers()     # a CDN can absorb the polling
        self.wfile.write(json.dumps(body, default=float).encode())


if __name__ == "__main__":
    import pandas as pd
    from wp.model import WPModel
    d = pd.read_csv("data/plays.csv.gz")
    SERVICE = LiveWP(WPModel("logit").fit(d[d.season <= 2024]))
    HTTPServer(("0.0.0.0", 8080), H).serve_forever()
