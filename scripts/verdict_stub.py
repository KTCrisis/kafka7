"""Minimal event7 verdict stub while the real endpoint doesn't exist.

Schema id 42 FAILs, everything else PASSes — enough to demo both paths.
Run: python3 scripts/verdict_stub.py  (listens on :8000)
"""

import http.server
import json
import re


class VerdictHandler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        match = re.search(r"/ids/(\d+)/verdict", self.path)
        if not match:
            self.send_error(404)
            return
        verdict = "FAIL" if match.group(1) == "42" else "PASS"
        body = json.dumps({"verdict": verdict, "subject": "stub", "version": 1}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, fmt, *args):
        print(f"[stub] {fmt % args}")


if __name__ == "__main__":
    print("[stub] event7 verdict stub on :8000 — schema id 42 = FAIL, others = PASS")
    http.server.HTTPServer(("0.0.0.0", 8000), VerdictHandler).serve_forever()
