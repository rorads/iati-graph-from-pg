"""Local server: the static site plus the same API code the Lambda runs. uv run python dev.py [port]"""
import sys, pathlib, http.server
from urllib.parse import urlsplit
ROOT = pathlib.Path(__file__).parent; sys.path.insert(0, str(ROOT / "api")); import handler as api
class H(http.server.SimpleHTTPRequestHandler):
    def __init__(self, *a, **k): super().__init__(*a, directory=str(ROOT / "site"), **k)
    def do_GET(self):
        u = urlsplit(self.path)
        if not u.path.startswith("/api/"): return super().do_GET()
        r = api.handler({"rawPath": u.path, "rawQueryString": u.query}); b = r["body"].encode()
        self.send_response(r["statusCode"]); [self.send_header(k, v) for k, v in r["headers"].items()]; self.send_header("content-length", str(len(b))); self.end_headers(); self.wfile.write(b)
    def log_message(self, *a): pass
port = int(sys.argv[1]) if len(sys.argv) > 1 else 8765; print(f"http://127.0.0.1:{port}/"); http.server.HTTPServer(("127.0.0.1", port), H).serve_forever()
