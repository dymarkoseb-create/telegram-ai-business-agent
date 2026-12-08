"""Drugi mózg: dłuższe notatki, myśli, wizje, sentencje — zapis i wyszukiwanie po temacie.

save_note  — zapisuje pełną treść + krótki tytuł i słowa-klucze (lepsze wyszukiwanie).
search_notes — szuka po temacie (FTS5, z odmianami). Jego wynik wraca do GPT (final=False),
               więc model może na podstawie znalezionych notatek odpowiedzieć lub coś z nimi zrobić.
"""
import re
from datetime import datetime, timezone  # noqa: F401  (timezone używane pośrednio przez db)

import config
import database as db
from .base import Tool, register

# Drobne słowa-wypełniacze, których nie warto szukać.
_STOP = {
    "czy", "coś", "cos", "temat", "ostatnio", "mam", "jest", "and", "the", "about",
    "jakieś", "jakies", "się", "sie", "tym", "tego", "tej", "moje", "mój", "moj",
    "napisać", "napisac", "powiedzieć", "powiedziec", "mówiłem", "mowilem",
}


def _keywords(text):
    words = re.findall(r"\w+", (text or "").lower(), flags=re.UNICODE)
    return [w for w in words if len(w) >= 3 and w not in _STOP]


def _stem(w):
    """Zgrubny rdzeń — obcina końcówki fleksyjne, by 'wycena/wyceny/wycen' się spotkały."""
    return w if len(w) <= 5 else w[:5]


def _fts_query(words):
    """Słowa kluczowe → zapytanie FTS5: rdzeń + prefiks * (łapie polskie odmiany)."""
    if not words:
        return None
    return " OR ".join(f'"{_stem(w)}"*' for w in words)


def _fmt(row):
    """Format notatki przekazywanej GPT: id, data, tytuł + pełna treść."""
    nid, title, text, created = row
    when = datetime.fromisoformat(created).astimezone(config.TIMEZONE).strftime("%d.%m.%Y")
    body = text if len(text) <= 1500 else text[:1500] + "…"
    return f"[#{nid} | {when} | {title or 'bez tytułu'}]\n{body}"


# ----------------------------- handlery -----------------------------

async def save_note(ctx, text, title=None, tags=None, category=None):
    nid = await db.save_note(ctx["chat_id"], title, text, tags, category)
    return f"📝 Zapisałem do notatek: {title or 'notatka'} (#{nid})."


async def search_notes(ctx, query, limit=5):
    chat_id = ctx["chat_id"]
    kws = _keywords(query)
    if kws:
        stems = [_stem(w) for w in kws]
        rows = await db.search_notes(chat_id, _fts_query(kws), stems, limit)
    else:
        rows = await db.recent_notes(chat_id, limit)   # brak konkretnego tematu → ostatnie
    if not rows:
        return "BRAK WYNIKÓW: w notatkach nie ma nic na ten temat."
    # Tekst trafia do GPT (final=False), nie wprost do użytkownika.
    return "ZNALEZIONE NOTATKI:\n\n" + "\n\n".join(_fmt(r) for r in rows)


# ----------------------------- rejestracja -----------------------------

register(Tool(
    "save_note",
    "Zapisz dłuższą notatkę, myśl, wizję, przemyślenie lub sentencję użytkownika do "
    "bazy wiedzy (osobny 'drugi mózg', NIE lista zadań). Zapisz pełną treść dosłownie. "
    "Dodaj krótki, trafny tytuł oraz w 'tags' kilka słów-kluczy/tematów w formie "
    "podstawowej (plus synonimy) — to poprawia późniejsze wyszukiwanie.",
    {"type": "object", "properties": {
        "text":     {"type": "string", "description": "Pełna treść notatki, dosłownie"},
        "title":    {"type": "string", "description": "Krótki tytuł (kilka słów)"},
        "tags":     {"type": "string", "description": "Słowa kluczowe/tematy po przecinku, forma podstawowa + synonimy"},
        "category": {"type": "string", "description": "Projekt/obszar, np. 'Cantix', jeśli pasuje"}},
        "required": ["text"]},
    save_note,
))

register(Tool(
    "search_notes",
    "Przeszukaj zapisane notatki/myśli po temacie. Użyj, gdy użytkownik pyta np. "
    "'czy mówiłem coś o X', 'co ostatnio mówiłem o X', 'znajdź moje notatki o X', albo "
    "prosi, żeby coś zrobić z jego wcześniejszymi notatkami (rozwinąć, napisać, zareagować). "
    "Po otrzymaniu wyników odpowiedz na ich podstawie lub wykonaj prośbę użytkownika.",
    {"type": "object", "properties": {
        "query": {"type": "string",  "description": "Temat / słowa kluczowe do wyszukania"},
        "limit": {"type": "integer", "description": "Maks. liczba notatek (domyślnie 5)"}},
        "required": ["query"]},
    search_notes,
    final=False,   # wynik wraca do GPT, by mógł odpowiedzieć/zareagować na notatki
))
