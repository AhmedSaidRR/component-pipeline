"""A small fake component service, so the pipeline runs with no internet and no key.

It serves two things on the same port:

  http://127.0.0.1:8000/components       -> JSON API, 200 component records
  http://127.0.0.1:8000/components.html  -> HTML page with a component table (source 2)

Run:  python scripts\\mock_api.py
Later we point API_URL / SCRAPE_URL at real sources and the pipeline code does not change.
"""
from __future__ import annotations

import argparse
import json
import random
from http.server import BaseHTTPRequestHandler, HTTPServer

MANUFACTURERS = ["TI", "STMicro", "Infineon", "NXP", "Microchip", "Analog Devices"]
CATEGORIES = ["Microcontroller", "Op-Amp", "Capacitor", "Resistor", "MOSFET", "Voltage Regulator"]
LIFECYCLES = ["Active", "Active", "Active", "NRND", "Obsolete"]

# Values the HTML page uses on purpose: messy, so the normalizer and the cleaning
# stage have real work to do.
PAGE_MANUFACTURERS = ["TI", "Texas Instruments", " STMicro ", "st", "Analog Devices Inc.",
                      "NXP", "Microchip", "Infineon"]
PAGE_CATEGORIES = ["Microcontroller", "op-amp", "MOSFET", "capacitor", "Voltage Regulator", "resistor"]
PAGE_STATUSES = ["Active", "active", "NRND", "Not Recommended for New Designs",
                 "Obsolete", "EOL", "Discontinued", "", "Last Time Buy", "Preview"]


def build_records(count: int = 200, seed: int = 42) -> list:
    """Deterministic fake component records for the JSON API."""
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
    records[7]["price_usd"] = None
    return records


def build_page_rows(count: int = 80, seed: int = 7) -> list:
    """Rows for the HTML table. Every fourth row repeats an API part number,
    so the duplicate check has cross-source duplicates to find."""
    random.seed(seed)
    rows = []
    for index in range(count):
        if index % 4 == 0:
            part = "PN-%04d" % (1000 + index)          # same part as the API
        else:
            part = "SR-%04d" % (5000 + index)
        if index % 7 == 0:
            part = part.lower()                        # "pn-1000" / "sr-5001"
        price_kind = index % 6
        if price_kind == 0:
            price = "Call for price"
        elif price_kind == 1:
            price = ""
        elif price_kind == 2:
            price = "USD %.2f" % random.uniform(0.5, 20)
        elif price_kind == 3:
            price = "%.2f" % random.uniform(0.5, 20)
        else:
            price = "$%.2f" % random.uniform(0.5, 20)
        rows.append(
            {
                "Part No.": part,
                "Mfr": random.choice(PAGE_MANUFACTURERS),
                "Type": random.choice(PAGE_CATEGORIES),
                "Status": random.choice(PAGE_STATUSES),
                "Price (USD)": price,
            }
        )
    return rows


def rows_to_html(rows: list) -> str:
    headers = ["Part No.", "Mfr", "Type", "Status", "Price (USD)"]
    parts = [
        "<!DOCTYPE html>",
        "<html><head><meta charset='utf-8'><title>Component catalogue</title></head>",
        "<body>",
        "<h1>Component catalogue</h1>",
        "<table id='components'>",
        "<tr>" + "".join("<th>%s</th>" % header for header in headers) + "</tr>",
    ]
    for row in rows:
        parts.append("<tr>" + "".join("<td>%s</td>" % row[header] for header in headers) + "</tr>")
    parts += ["</table>", "</body></html>"]
    return "\n".join(parts)


class Handler(BaseHTTPRequestHandler):
    api_records: list = []
    page_html: str = ""

    def _send(self, body: bytes, content_type: str, status: int = 200) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):  # noqa: N802 (name comes from http.server)
        if self.path.startswith("/components.html"):
            self._send(self.page_html.encode("utf-8"), "text/html; charset=utf-8")
        elif self.path.startswith("/components"):
            body = json.dumps({"count": len(self.api_records), "items": self.api_records})
            self._send(body.encode("utf-8"), "application/json; charset=utf-8")
        else:
            self._send(b"not found. try /components or /components.html",
                       "text/plain; charset=utf-8", status=404)

    def log_message(self, *args):  # keep the terminal quiet
        pass


def main() -> int:
    parser = argparse.ArgumentParser(description="Fake component service for the pipeline.")
    parser.add_argument("--port", type=int, default=8000, help="port to listen on (default 8000)")
    parser.add_argument("--count", type=int, default=200, help="how many API records to serve")
    parser.add_argument("--page-rows", type=int, default=80, help="how many HTML table rows to serve")
    args = parser.parse_args()

    Handler.api_records = build_records(args.count)
    Handler.page_html = rows_to_html(build_page_rows(args.page_rows))
    server = HTTPServer(("127.0.0.1", args.port), Handler)
    print("mock service ready on http://127.0.0.1:%d" % args.port, flush=True)
    print("  /components       %d JSON records" % len(Handler.api_records), flush=True)
    print("  /components.html  %d table rows" % args.page_rows, flush=True)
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
