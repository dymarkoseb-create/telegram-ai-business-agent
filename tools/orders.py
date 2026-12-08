"""Zamówienia do dostawców: książka adresowa (Etap A).

Adres e-mail jest jedyną daną w agencie, której NIE da się naprawić dopasowaniem
rozmytym — literówka nie „prawie trafia”, tylko wysyła zamówienie donikąd albo do
obcego. Whisper przekręca nawet nazwy ze słownika ('Simi' → 'firmy'), a model potrafi
uzupełniać dane z kontekstu. Dlatego adres zapisujemy WYŁĄCZNIE wtedy, gdy występuje
dosłownie w wiadomości użytkownika — czyli gdy został wpisany tekstem.

Dostawcę wskazuje się numerem ('wyślij zamówienie do dostawcy #25'), bo numer Whisper
przepisze poprawnie, a adres nigdy.
"""
import logging
import re

import database as db
from .base import Tool, register

logger = logging.getLogger(__name__)

# Format adresu — celowo zachowawczy: ma odrzucić literówkę, nie zgadywać intencji.
_EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[A-Za-z]{2,}$")


def _fmt_supplier(row):
    sid, nazwa, email = row
    return f"#{sid} {nazwa} — {email}"


# ----------------------------- handlery -----------------------------

async def add_supplier(ctx, nazwa, email):
    """Dopisuje dostawcę do książki. Adres MUSI być wpisany tekstem — nie z głosu."""
    chat_id = ctx["chat_id"]
    nazwa = str(nazwa or "").strip()
    email = str(email or "").strip()
    if not nazwa or not email:
        return "Podaj nazwę dostawcy i adres e-mail, np. „dodaj dostawcę ExampleSupplier orders@supplier.example”."
    if not _EMAIL_RE.match(email):
        return f"„{email}” nie wygląda na adres e-mail. Wpisz go tekstem, w całości."

    # BEZPIECZNIK: adres ma pochodzić od Ciebie, nie od modelu. Dwa przypadki, które
    # to łapie: (1) podyktowany głosem — Whisper składa go fonetycznie, (2) wpisany
    # tekstem, ale przekręcony przez GPT przy przepisywaniu (zgubiony myślnik, kropka).
    if email.casefold() not in (ctx.get("text") or "").casefold():
        return (f"Nie zapisuję adresu „{email}” — nie ma go dosłownie w Twojej "
                f"wiadomości, więc nie mam jak sprawdzić, czy jest poprawny.\n"
                f"Wpisz go tekstem, np.: dodaj dostawcę {nazwa} adres@dostawcy.pl")

    result = await db.add_supplier(chat_id, nazwa, email)
    sid = result["supplier"][0]
    if result["status"] == "duplicate_email":
        return f"Ten adres jest już zapisany: {_fmt_supplier(result['supplier'])}"
    if result["status"] == "duplicate_name":
        return (f"Dostawca o tej nazwie już jest: {_fmt_supplier(result['supplier'])}\n"
                f"Jeśli chcesz zmienić adres — usuń go („usuń dostawcę #{sid}”) "
                f"i dodaj na nowo.")

    return (f"📇 Zapisany dostawca:\n{_fmt_supplier((sid, nazwa, email))}\n"
            f"Zamówienie wyślesz mówiąc: „wyślij zamówienie do dostawcy #{sid}”.")


async def show_suppliers(ctx):
    """Pokazuje książkę dostawców z numerami."""
    rows = await db.get_suppliers(ctx["chat_id"])
    if not rows:
        return ("Książka dostawców jest pusta. Dodaj wpisując tekstem, np.: "
                "dodaj dostawcę ExampleSupplier orders@supplier.example")
    return "📇 Dostawcy:\n" + "\n".join("  " + _fmt_supplier(r) for r in rows)


async def delete_supplier(ctx, id):
    """Usuwa dostawcę po numerze."""
    try:
        sid = int(id)
    except (TypeError, ValueError):
        return "Podaj numer dostawcy, np. „usuń dostawcę #25”."
    nazwa = await db.delete_supplier(ctx["chat_id"], sid)
    if nazwa is None:
        return f"Nie ma dostawcy #{sid}. Sprawdź: „pokaż dostawców”."
    return f"🗑 Usunięty dostawca #{sid} {nazwa}"


# ----------------------------- rejestracja -----------------------------

register(Tool(
    "add_supplier",
    "Dopisz dostawcę do książki adresowej (nazwa + e-mail), np. „dodaj dostawcę "
    "ExampleSupplier orders@supplier.example”. Adres przepisz DOSŁOWNIE z wiadomości "
    "użytkownika — znak w znak, bez poprawiania, uzupełniania domeny czy zgadywania. "
    "Jeśli w wiadomości nie ma pełnego adresu, NIE wywołuj tego narzędzia; poproś "
    "użytkownika, żeby wpisał adres tekstem (podyktowany głosem zawsze jest przekręcony).",
    {"type": "object", "properties": {
        "nazwa": {"type": "string", "description": "Nazwa dostawcy, np. 'ExampleSupplier'"},
        "email": {"type": "string",
                  "description": "Adres e-mail przepisany dosłownie z wiadomości użytkownika"}},
        "required": ["nazwa", "email"]},
    add_supplier,
))

register(Tool(
    "show_suppliers",
    "Pokaż książkę dostawców z numerami. Użyj na „pokaż dostawców”, „lista dostawców”, "
    "„jakich mam dostawców”, „na jaki adres wysyłam do X”.",
    {"type": "object", "properties": {}, "required": []},
    show_suppliers,
))

register(Tool(
    "delete_supplier",
    "Usuń dostawcę z książki po numerze („usuń dostawcę #25”). Numer bierz z listy "
    "dostawców — nie zgaduj.",
    {"type": "object", "properties": {
        "id": {"type": "integer", "description": "Numer dostawcy z listy"}},
        "required": ["id"]},
    delete_supplier,
))
