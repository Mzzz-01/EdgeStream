import argparse
import json
import re
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

from .run import ASSETS


def handler(results):
    class Dashboard(BaseHTTPRequestHandler):
        def do_GET(self):
            path = urlsplit(self.path).path
            if path == "/api/runs":
                runs = []
                for file in results.glob("*/status.json"):
                    try:
                        state = json.loads(file.read_text())
                        updated = file.stat().st_mtime
                    except (FileNotFoundError, PermissionError, json.JSONDecodeError):
                        continue
                    runs.append((updated, {k: state[k] for k in ("run_id", "scenario", "profile")}))
                body = json.dumps([entry for _, entry in sorted(runs, key=lambda entry: entry[0], reverse=True)])
                self.reply(body.encode(), "application/json")
                return
            match = re.fullmatch(r"/api/runs/([a-f0-9]{12})/(status\.json|summary\.json|observed\.csv|acknowledged\.csv|attempts\.csv)", path)
            if match:
                run_id, filename = match.groups()
                self.send_file(results / run_id / filename, "text/csv" if filename.endswith(".csv") else "application/json")
                return
            assets = {
                "/": ("index.html", "text/html; charset=utf-8"),
                "/screen.css": ("screen.css", "text/css"),
                "/screen.js": ("screen.js", "text/javascript"),
            }
            if path in assets:
                name, mime = assets[path]
                self.send_file(ASSETS / "dashboard" / name, mime)
            else:
                self.send_error(404)

        def send_file(self, path, mime):
            try:
                data = path.read_bytes()
            except PermissionError:
                time.sleep(.02)
                try:
                    data = path.read_bytes()
                except (FileNotFoundError, PermissionError):
                    self.send_error(503)
                    return
            except FileNotFoundError:
                self.send_error(404)
                return
            self.reply(data, mime)

        def reply(self, data, mime):
            self.send_response(200)
            self.send_header("Content-Type", mime)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(data)

    return Dashboard


def main():
    parser = argparse.ArgumentParser(description="Serve EdgeStream experiment results on loopback.")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--out", type=Path, default=Path("runs"))
    args = parser.parse_args()
    with ThreadingHTTPServer(("127.0.0.1", args.port), handler(args.out)) as server:
        print(f"EdgeStream dashboard: http://127.0.0.1:{server.server_port}", flush=True)
        server.serve_forever()


if __name__ == "__main__":
    main()
