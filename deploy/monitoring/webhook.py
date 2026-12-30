import json
from http.server import BaseHTTPRequestHandler, HTTPServer


class Webhook(BaseHTTPRequestHandler):
    def do_POST(self):
        payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        for alert in payload["alerts"]:
            labels = alert["labels"]
            print(labels["alertname"], labels["instance"], alert["status"], flush=True)
        self.send_response(204)
        self.end_headers()


HTTPServer(("", 8080), Webhook).serve_forever()
