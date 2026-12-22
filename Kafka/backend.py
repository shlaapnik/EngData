import json
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

from frida_decisions import OnnxJudge

from settings import BACKEND, MODEL, log

THREADS = 8

judge = OnnxJudge.from_pretrained(MODEL, threads=THREADS)


class Handler(BaseHTTPRequestHandler):
    def reply(self, status: int, payload: dict) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        if self.path == "/health":
            self.reply(200, {"status": "ok", "model": MODEL})
        else:
            self.reply(404, {"error": "нет такого пути"})

    def do_POST(self) -> None:
        if self.path != "/v1/systemone":
            self.reply(404, {"error": "нет такого пути"})
            return

        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])).decode("utf-8"))
        started = time.perf_counter()
        response = judge({"state": request["state"], "questions": request["questions"]})
        response["model"] = MODEL
        log("backend.log", "токенов", response["usage"]["state_tokens"], "обрезан", response["usage"]["state_truncated"],
            "за", round(time.perf_counter() - started, 3), "с")
        self.reply(200, response)

    def log_message(self, format: str, *args: object) -> None:
        pass


if __name__ == "__main__":
    host, port = BACKEND.split("//")[1].split(":")
    log("backend.log", "модель", MODEL, "потоков", THREADS, "слушаю", BACKEND)
    HTTPServer((host, int(port)), Handler).serve_forever()
