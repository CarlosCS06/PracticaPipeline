from http.server import BaseHTTPRequestHandler, HTTPServer


class H(BaseHTTPRequestHandler):
    def do_POST(self):
        self.rfile.read(int(self.headers["Content-Length"]))
        self.send_response(202)
        self.end_headers()

    def log_message(self, *args):
        pass


print("Receptor de prueba escuchando en http://localhost:8080/evento (Ctrl+C para parar)")
HTTPServer(("", 8080), H).serve_forever()
