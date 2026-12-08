"""Rejestr narzędzi agenta. Każda zdolność rejestruje się tutaj.

Dodanie nowej funkcji = nowy plik w tools/, który woła register(...).
Router (llm.py) automatycznie pokaże ją GPT i wykona, gdy zostanie wybrana.
"""
import copy
from dataclasses import dataclass, field
from typing import Awaitable, Callable

from jsonschema import Draft202012Validator, FormatChecker

# ctx (1. argument handlera) niesie dane runtime (np. chat_id) — NIE pochodzi od GPT.
# Pozostałe argumenty handlera opisuje "parameters" i wypełnia je GPT.
Handler = Callable[..., Awaitable[str]]


@dataclass
class Tool:
    name: str
    description: str
    parameters: dict          # JSON schema argumentów od GPT
    handler: Handler
    # final=True: zwrócony tekst to gotowa odpowiedź do użytkownika (tanio, 1 zapytanie).
    # final=False: wynik wraca do GPT, by mógł na jego podstawie odpowiedzieć/zareagować
    #              (np. search_notes — GPT czyta notatki i z nimi pracuje).
    final: bool = True
    validator: Draft202012Validator | None = field(init=False, repr=False, default=None)


REGISTRY: dict[str, Tool] = {}


def compile_parameters(parameters: dict) -> tuple[dict, Draft202012Validator]:
    """Zamknij i skompiluj schema argumentów bez mutowania obiektu callera."""
    schema = copy.deepcopy(parameters)
    if schema.get("type") == "object":
        schema.setdefault("additionalProperties", False)
    Draft202012Validator.check_schema(schema)
    validator = Draft202012Validator(schema, format_checker=FormatChecker())
    return schema, validator


def register(tool: Tool) -> None:
    """Rejestruje narzędzie. Duplikat nazwy = błąd przy starcie, nie ciche nadpisanie.

    Dotąd było REGISTRY[tool.name] = tool bez sprawdzenia: dwa narzędzia o tej samej
    nazwie i jedno po prostu przestawało istnieć — bez wyjątku, bez logu, bez śladu
    w journalctl. Router pokazywałby GPT jedną funkcję, a wykonywał drugą.
    Przy 31 narzędziach i kolejnych modułach lepiej, żeby usługa nie wstała, niż
    żeby zdolność zniknęła po cichu na produkcji."""
    istniejace = REGISTRY.get(tool.name)
    if istniejace is not None:
        raise ValueError(
            f"Narzędzie {tool.name!r} jest już zarejestrowane "
            f"(handler {getattr(istniejace.handler, '__module__', '?')}."
            f"{getattr(istniejace.handler, '__qualname__', '?')}). "
            f"Nazwy w REGISTRY muszą być unikalne — zmień nazwę w jednym z modułów tools/."
        )
    tool.parameters, tool.validator = compile_parameters(tool.parameters)
    REGISTRY[tool.name] = tool


def openai_tools() -> list[dict]:
    """Lista narzędzi w formacie function-calling OpenAI."""
    return [
        {"type": "function", "function": {
            "name": t.name, "description": t.description, "parameters": t.parameters,
        }}
        for t in REGISTRY.values()
    ]
