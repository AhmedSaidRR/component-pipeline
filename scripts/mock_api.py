"""A small fake component API, so stage 1 runs with no internet and no API key.

Run:  python scripts\\mock_api.py
It serves http://127.0.0.1:8000/components and answers with 200 component records.

Later we point API_URL at a real API and the pipeline code does not change.
"""
from __future__ import annotations

import argparse
import json
import random
from http.server import BaseHTTPRequestHandler, HTTPServer

MANUFACTURERS = ["TI", "STMicro", "Infineon", "NXP", "Microchip", "Analog Devices"]
CATEGORIES = ["Microcontroller", "Op-Amp", "Capacitor", "Resistor", "MOSFET", "Voltage Regulator"]
LIFECYCLES = ["Active", "Active", "Active", "NRND", "Obsolete"]


def build_records(count: int = 200, seed: int = 42) -> list:
    """Make deterministic fake component records."""
    random.seed(seed)
    records = []
    for index in range(count):
        records.append(
            {
                "part_number": "PN-%04d" % (1000 + index),
                "manufacturer": random.choice(MANUFACTURERS),
                "category": random.choice(CATEGORIES),
                "lifecycle": random.choice(LIFECYCLES),
                "price_usd": round(random.uniform(0.02, 25.0), 2),
            }
        )
    # One deliberately dirty record: the price is missing.
    # Stage 1 keeps it (the key exists), and stage 2 will clean it.
    records[7]["price_usd"] = None
    return records


class Handler(BaseHTTPRequestHandler):
    records: list = []

    def do_GET(self):  # noqa: N802 (name comes from http.server)
        if self.path.startswith("/components"):
            body = json.dumps({"count": len(self.records), "items": self.records}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        else:
            self.send_response(404)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.end_headers()
            self.wfile.write(b"not found. try /components")

    def log_message(self, *args):  # keep the terminal quiet
        pass


def main() -> int:
    parser = argparse.ArgumentParser(description="Fake electronic-component API for stage 1.")
    parser.add_argument("--port", type=int, default=8000, help="port to listen on (default 8000)")
    parser.add_argument("--count", type=int, default=200, help="how many records to serve")
    args = parser.parse_args()

    Handler.records = build_records(args.count)
    server = HTTPServer(("127.0.0.1", args.port), Handler)
    print("mock API ready: http://127.0.0.1:%d/components  (%d records)"
          % (args.port, len(Handler.records)), flush=True)
    print("press Ctrl+C to stop", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("stopped")
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
