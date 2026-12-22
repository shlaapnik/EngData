import json
import time
import urllib.request
from typing import Any

from huggingface_hub import hf_hub_download
from huggingface_hub.errors import LocalEntryNotFoundError
from tokenizers import Tokenizer

from settings import BACKEND, MODEL

CHUNK_TOKENS = 320
OVERLAP_TOKENS = 32
GRADES = {
    "junior": "junior, младший разработчик",
    "middle": "middle, разработчик среднего уровня",
    "senior": "senior, старший разработчик",
    "lead": "lead, ведущий разработчик или тимлид",
}
FORMATS = {
    "офис": "работа в офисе компании",
    "гибрид": "гибридный формат, часть дней в офисе, часть из дома",
    "удалённо": "полностью удалённая работа из дома",
    "не указано": "в тексте не сказано, где работать",
}
QUESTIONS = {
    "grade": {"type": "choice", "instructions": "Какой грейд у разработчика, которого ищут?", "criteria": GRADES},
    "work_format": {"type": "choice", "instructions": "В каком формате предлагают работать?", "criteria": FORMATS},
}

tokenizer: Tokenizer | None = None


def chunks(text: str) -> list[str]:
    global tokenizer

    if tokenizer is None:
        try:
            path = hf_hub_download(MODEL, "tokenizer.json", local_files_only=True)
        except LocalEntryNotFoundError:
            path = hf_hub_download(MODEL, "tokenizer.json")

        tokenizer = Tokenizer.from_file(path)

    offsets = tokenizer.encode(text, add_special_tokens=False).offsets

    if len(offsets) <= CHUNK_TOKENS:
        return [text]

    parts = []

    for start in range(0, len(offsets), CHUNK_TOKENS - OVERLAP_TOKENS):
        window = offsets[start:start + CHUNK_TOKENS]
        parts.append(text[window[0][0]:window[-1][1]])

        if start + CHUNK_TOKENS >= len(offsets):
            break

    return parts


def ask(state: str) -> dict[str, Any]:
    body = json.dumps({"model": MODEL, "state": state, "questions": QUESTIONS}, ensure_ascii=False).encode("utf-8")
    request = urllib.request.Request(BACKEND + "/v1/systemone", data=body, headers={"Content-Type": "application/json"})

    with urllib.request.urlopen(request, timeout=120) as response:
        return json.loads(response.read().decode("utf-8"))


def decide(name: str, description: str, split: bool = True) -> dict[str, Any]:
    started = time.perf_counter()
    pieces = chunks(description) if split else [description]
    answers = [ask(name + ". " + piece) for piece in pieces]
    grades = [answer["answers"]["grade"] for answer in answers]
    weight = sum(grade["confidence"] for grade in grades) or 1.0
    grade_probability = {key: sum(grade["confidence"] * grade["probabilities"][key] for grade in grades) / weight for key in GRADES}
    formats = [answer["answers"]["work_format"] for answer in answers]
    named = [item for item in formats if item["choice"] != "не указано"]
    best_format = max(named, key=lambda item: item["probabilities"][item["choice"]]) if named else formats[0]

    return {
        "grade": max(grade_probability, key=lambda key: grade_probability[key]),
        "work_format": best_format["choice"],
        "chunks": len(pieces),
        "truncated": any(answer["usage"]["state_truncated"] for answer in answers),
        "seconds": round(time.perf_counter() - started, 3),
    }
