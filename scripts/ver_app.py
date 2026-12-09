"""Abre la aplicacion PRIVADA de Cloud Run en http://localhost:8080 usando tu identidad de gcloud.

El servicio no es publico: este puente agrega tu token de identidad a cada peticion.
Solo escucha en 127.0.0.1. Detener con Ctrl+C.
"""
import http.server
import os
import shutil
import subprocess
import time
import urllib.error
import urllib.request
import webbrowser

PUERTO = int(os.environ.get("PUERTO", "8080"))
REGION = os.environ.get("REGION", "us-central1")
GCLOUD = shutil.which("gcloud.cmd") or shutil.which("gcloud") or os.path.join(
    os.environ.get("LOCALAPPDATA", ""), "Google", "Cloud SDK", "google-cloud-sdk", "bin", "gcloud.cmd")
HOSTS = {f"localhost:{PUERTO}", f"127.0.0.1:{PUERTO}"}


def gcloud(*args):
    return subprocess.run([GCLOUD, *args], capture_output=True, text=True, check=True).stdout.strip()


URL = os.environ.get("APP_URL") or gcloud("run", "services", "describe", "andina-ia",
                                          f"--region={REGION}", "--format=value(status.url)")
_token = {"valor": "", "hora": 0.0}


def token():
    if time.time() - _token["hora"] > 1800:
        _token.update(valor=gcloud("auth", "print-identity-token"), hora=time.time())
    return _token["valor"]


class Puente(http.server.BaseHTTPRequestHandler):
    def _responder(self, codigo, tipo, cuerpo):
        self.send_response(codigo)
        self.send_header("Content-Type", tipo)
        self.send_header("Content-Length", str(len(cuerpo)))
        self.end_headers()
        self.wfile.write(cuerpo)

    def _reenviar(self):
        # evita que otra pagina web abierta en el navegador use este puente
        origen = self.headers.get("Origin")
        if self.headers.get("Host") not in HOSTS or (origen and origen.split("//")[-1] not in HOSTS):
            return self._responder(403, "text/plain", b"origen no permitido")
        largo = int(self.headers.get("Content-Length") or 0)
        cuerpo = self.rfile.read(largo) if largo else None
        pet = urllib.request.Request(URL + self.path, data=cuerpo, method=self.command)
        pet.add_header("Authorization", "Bearer " + token())
        if self.headers.get("Content-Type"):
            pet.add_header("Content-Type", self.headers["Content-Type"])
        try:
            with urllib.request.urlopen(pet, timeout=310) as r:
                self._responder(r.status, r.headers.get("Content-Type", "text/plain"), r.read())
        except urllib.error.HTTPError as e:
            self._responder(e.code, e.headers.get("Content-Type", "text/plain"), e.read())

    do_GET = _reenviar
    do_POST = _reenviar

    def log_message(self, formato, *args):
        print(self.command, self.path, "->", args[1] if len(args) > 1 else "")


if __name__ == "__main__":
    servidor = http.server.ThreadingHTTPServer(("127.0.0.1", PUERTO), Puente)
    print(f"Aplicacion: http://localhost:{PUERTO}   (servicio privado {URL})")
    if not os.environ.get("SIN_NAVEGADOR"):
        webbrowser.open(f"http://localhost:{PUERTO}")
    servidor.serve_forever()
