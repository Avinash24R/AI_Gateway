#!/usr/bin/env python3
"""A tiny stand-in for Ollama so the gateway can be demoed and benchmarked
without a GPU or downloading models.

It is NOT a language model: answers are canned text, token counts are derived
from word counts, and "latency" is simulated (large models are slower and more
verbose). Use it to verify routing/caching/budget behaviour and to produce a
reproducible benchmark of the *gateway's* savings. Real quality and real
latency numbers must come from real Ollama.

Usage: python3 tools/mock_ollama.py [--port 11434]
"""
import argparse
import hashlib
import json
import math
import re
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

LARGE_HINTS = ("3b", "7b", "8b", "13b", "70b", "large", "big")
DIMS = 256
lock = threading.Lock()
stats = {"chat_calls": 0, "embed_calls": 0, "models": {}}


def is_large(model: str) -> bool:
    return any(hint in model.lower() for hint in LARGE_HINTS)


def words(text: str):
    return re.findall(r"[a-z0-9]+", text.lower())


def embed(text: str):
    vector = [0.0] * DIMS
    for word in words(text):
        bucket = int(hashlib.sha256(word.encode()).hexdigest(), 16) % DIMS
        vector[bucket] += 1.0
    return vector


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_messages(self, *args):  # keep the console quiet
        pass

    def _send(self, status, payload):
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/stats":
            with lock:
                self._send(200, stats)
        else:
            self._send(200, {"status": "mock ollama"})

    def do_POST(self):
        length = int(self.headers.get("Content-Length", 0))
        body = json.loads(self.rfile.read(length) or b"{}")

        if self.path == "/api/chat":
            model = body.get("model", "")
            messages = body.get("messages", [])
            prompt_words = sum(len(words(m.get("content", ""))) for m in messages)
            large = is_large(model)
            answer_words = 80 if large else 40
            cap = (body.get("options") or {}).get("num_predict")
            if cap:
                answer_words = min(answer_words, int(cap))
            time.sleep((0.25 if large else 0.06) + answer_words * (0.004 if large else 0.0015))
            with lock:
                stats["chat_calls"] += 1
                stats["models"][model] = stats["models"].get(model, 0) + 1
            self._send(200, {
                "model": model,
                "message": {"role": "assistant", "content": f"[{model}] " + "lorem " * answer_words},
                "done": True,
                "done_reason": "stop",
                "prompt_eval_count": math.ceil(prompt_words * 1.3) + 12,
                "eval_count": answer_words,
            })
        elif self.path == "/api/embed":
            with lock:
                stats["embed_calls"] += 1
            time.sleep(0.004)
            self._send(200, {"embeddings": [embed(body.get("input", ""))]})
        else:
            self._send(404, {"error": "not found"})


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=11434)
    args = parser.parse_args()
    server = ThreadingHTTPServer(("127.0.0.1", args.port), Handler)
    print(f"mock ollama listening on :{args.port}")
    server.serve_forever()
