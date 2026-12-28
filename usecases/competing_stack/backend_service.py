#!/usr/bin/env python3
"""Minimal multi-threaded HTTP backend simulating the payment processor service."""

import json
import socket
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class NoDelayThreadingHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True

    def finish_request(self, request, client_address):
        try:
            request.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass
        super().finish_request(request, client_address)


class PaymentHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format, *args):
        return

    def do_GET(self):
        if self.path == "/health":
            body = b'{"status":"ok"}'
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        self.send_response(404)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length) if length > 0 else b"{}"
        try:
            payload = json.loads(raw.decode("utf-8"))
        except Exception:
            body = b'{"status":"error","reason":"invalid_json"}'
            self.send_response(400)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return

        resp = {
            "status": "success",
            "tx_id": "stripe_tx_88921",
            "customer_ref": payload.get("customer_ref", "unknown"),
        }
        body = json.dumps(resp).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def main():
    server = NoDelayThreadingHTTPServer(("0.0.0.0", 9000), PaymentHandler)
    print("Payment backend listening on :9000", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
