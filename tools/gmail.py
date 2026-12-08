"""Gmail dla wielu kont: lista, czytanie, szukanie, projekty maili i wysyłka.

5 kont, każde z własnym tokenem (token_gmail_<alias>.json), zakres gmail.modify.
Konto wskazuje się aliasem; gdy nie podano — operacje czytające idą po WSZYSTKICH
kontach.

Narzędzia czytające mają final=False: surowe dane wracają do GPT, który je streszcza
i interpretuje (np. 'streść maile'). Projekty (draft_email, draft_reply) mają
final=True. Wysyłka jest DWUETAPOWA (zadanie 25-2): wysyła wyłącznie skrót
deterministyczny „wyślij” w llm.py — patrz sekcja „projekt maila”.
"""
import asyncio
import base64
import html
import logging
import os
import re
from email.message import EmailMessage
from email.utils import parseaddr, parsedate_to_datetime
from time import monotonic as _mono

from googleapiclient.discovery import build
from openai import AsyncOpenAI

import config
import database as db
from .base import Tool, register
from ._google_token import load_google_credentials

logger = logging.getLogger(__name__)

SCOPES = ["https://www.googleapis.com/auth/gmail.modify"]

# alias -> adres. Alias = nazwa pliku tokenu. To po nim GPT wybiera konto.
ACCOUNTS = {
    "private":    "private@example.com",
    "personal":    "personal@example.com",
    "buzzwindmedia": "buzzwindmedia@gmail.com",
    "buzzwindpl":    "buzzwind.pl@gmail.com",
    "msgatesuk":     "msgatesuk@gmail.com",
}

# Słowa, po których GPT/użytkownik może wskazać konto -> alias kanoniczny.
ALIASES = {
    "private": "private", "priv": "private", "prywatne": "private",
    "personal": "personal", "seb": "personal",
    "buzzwindmedia": "buzzwindmedia", "media": "buzzwindmedia",
    "buzzwindpl": "buzzwindpl", "buzzwind": "buzzwindpl", "pl": "buzzwindpl",
    "msgatesuk": "msgatesuk", "msgates": "msgatesuk", "gates": "msgatesuk", "bramy": "msgatesuk",
}

CANONICAL_ACCOUNTS = list(ACCOUNTS)
UNKNOWN_ACCOUNT_MESSAGE = (
    "Nieznane konto Gmail. Dozwolone konta: "
    "private, personal, buzzwindmedia, buzzwindpl, msgatesuk."
)


class UnknownGmailAccount(ValueError):
    """Jawnie podana wartość nie wskazuje żadnego obsługiwanego konta."""


def _token_path(alias):
    return os.path.join(config.GMAIL_TOKEN_DIR, f"token_gmail_{alias}.json")


def _resolve_alias(account):
    """Tekst -> alias kanoniczny; None oznacza wyłącznie brak parametru."""
    if account is None:
        return None
    if not isinstance(account, str):
        raise UnknownGmailAccount
    key = account.strip().lower().replace("@gmail.com", "").replace(".", "").replace(" ", "")
    if key in ACCOUNTS:
        return key
    alias = ALIASES.get(key)
    if alias is None:
        raise UnknownGmailAccount
    return alias


def _service(alias):
    path = _token_path(alias)
    creds = load_google_credentials(path, SCOPES)
    return build("gmail", "v1", credentials=creds, cache_discovery=False)


def _header(payload, name):
    for h in payload.get("headers", []):
        if h.get("name", "").lower() == name.lower():
            return h.get("value", "")
    return ""


# ZADANIE 29 (B1), incydent 17.11.2026 — mail BEZ części text/plain.
# British Gas (M20) przyszedł jako JEDNA część text/html, 35 382 znaki. Kwota
# „We will be taking payment of &#163;140.24” stała na offsecie 21 761, a każdy
# czytelnik treści brał surowy HTML i obcinał go do 1 500–4 000 znaków, czyli do
# `<style>` i `@font-face`. Model odpowiadał zgodnie z prawdą („w treści nie
# widać kwoty, tylko nagłówek i HTML”) i mijał się z pytaniem.
#
# Dlatego czyszczenie: usunięcie `script`/`style`/`head` RAZEM Z TREŚCIĄ (samo
# zdjęcie tagów zostawia CSS, zmierzone: pierwsze ~6 000 znaków to `@font-face`)
# i `html.unescape` (bez niego kwota zostaje jako `&#163;140.24` i żaden wzorzec
# na „£” jej nie widzi). Pomiar na realnym M20: 35 382 → 1 380 znaków, kwota na
# offsecie 110, mieści się w każdym limicie.
#
# WARUNEK: czyścimy TYLKO, gdy w tekście jest znacznik HTML. Mail text/plain
# wraca BAJTOWO bez zmian (pilnuje tego `test_czysty_tekst_plain_bez_zmian`) —
# inaczej `html.unescape` zmieniłby dosłowne „&amp;” w treści zwykłego maila.
_HTML_TAG_RE = re.compile(r"<[a-zA-Z!/][^>]*>")
_HTML_BLOKI_RE = re.compile(r"(?is)<(script|style|head)\b.*?</\1\s*>")
_HTML_KOMENTARZ_RE = re.compile(r"(?is)<!--.*?-->")
_HTML_LAMANIE_RE = re.compile(r"(?i)<br\s*/?>|</p\s*>|</div\s*>|</tr\s*>|</h[1-6]\s*>")
_HTML_POZOSTALE_RE = re.compile(r"<[^>]+>")
_SPACJE_W_LINII_RE = re.compile(r"[ \t\xa0]+")
_PUSTE_LINIE_RE = re.compile(r"\n\s*\n+")


def czysty_tekst(tekst):
    """HTML → czytelny tekst. Tekst bez znaczników wraca BEZ ZMIAN (bajtowo)."""
    if not tekst or not _HTML_TAG_RE.search(tekst):
        return tekst
    out = _HTML_BLOKI_RE.sub(" ", tekst)
    out = _HTML_KOMENTARZ_RE.sub(" ", out)
    out = _HTML_LAMANIE_RE.sub("\n", out)
    out = _HTML_POZOSTALE_RE.sub(" ", out)
    out = html.unescape(out)
    out = _SPACJE_W_LINII_RE.sub(" ", out)
    out = _PUSTE_LINIE_RE.sub("\n", out)
    return "\n".join(linia.strip() for linia in out.split("\n")).strip()


def tresc_maila(payload):
    """Treść wiadomości gotowa do oddania modelowi: `_extract_body` + czyszczenie.
    JEDEN PUNKT PRAWDY dla wszystkich czytelników treści (B1): `_msg_summary`,
    skaner faktur, `read_invoice_source`, klasyfikator monitora poczty."""
    return czysty_tekst(_extract_body(payload))


def _extract_body(payload):
    """Wyciąga tekst wiadomości (preferuje text/plain; w razie potrzeby schodzi w części).

    ZOSTAJE SUROWY — czyszczeniem HTML zajmuje się `czysty_tekst`/`tresc_maila`.
    Oddzielenie jest celowe: testy i diagnostyka nadal widzą oryginał."""
    mime = payload.get("mimeType", "")
    body = payload.get("body", {})
    data = body.get("data")
    if mime == "text/plain" and data:
        return base64.urlsafe_b64decode(data).decode("utf-8", "replace")
    for part in payload.get("parts", []) or []:
        text = _extract_body(part)
        if text:
            return text
    # fallback: html jako ostatnia deska ratunku
    if mime == "text/html" and data:
        raw = base64.urlsafe_b64decode(data).decode("utf-8", "replace")
        return raw
    return ""


def _msg_summary(svc, msg_id, with_body=False):
    fmt = "full" if with_body else "metadata"
    m = svc.users().messages().get(
        userId="me", id=msg_id, format=fmt,
        metadataHeaders=["From", "Subject", "Date"]).execute()
    payload = m.get("payload", {})
    item = {
        "id": msg_id,
        "from": _header(payload, "From"),
        "subject": _header(payload, "Subject") or "(bez tematu)",
        "date": _header(payload, "Date"),
        "snippet": czysty_tekst(m.get("snippet", "")),
    }
    if with_body:
        # B1: czysty tekst PRZED obcięciem — inaczej limit zjada sam HTML.
        item["body"] = tresc_maila(payload)[:4000]
    return item


def _watek_sync(alias, thread_id):
    """Wiadomości wątku od najstarszej: id, from, internal_ms, labels, snippet.

    Zadanie 25-1 (monitor poczty): czy w wątku padła odpowiedź / dopisał klient.
    format=metadata — bez treści, tylko nagłówki i etykiety (SENT, DRAFT)."""
    svc = _service(alias)
    t = svc.users().threads().get(
        userId="me", id=thread_id, format="metadata",
        metadataHeaders=["From", "Date", "Subject"]).execute()
    out = []
    for m in t.get("messages", []):
        out.append({
            "id": m.get("id"),
            "from": _header(m.get("payload", {}), "From"),
            "internal_ms": int(m.get("internalDate") or 0),
            "labels": list(m.get("labelIds") or []),
            # B1: ten snippet idzie do użytkownika („klient dopisał — …”) i do
            # projektu odpowiedzi (`oryginal`), więc też przez czyszczenie.
            "snippet": czysty_tekst(m.get("snippet", "")),
        })
    out.sort(key=lambda x: x["internal_ms"])
    return out


def _is_auth_error(e):
    """True, gdy Google unieważnił refresh token (invalid_grant)."""
    return "invalid_grant" in str(e).lower()


def _auth_msg(adresy):
    """Jednoznaczny komunikat dla GPT — bez tego model zmyśla własne wyjaśnienia."""
    return ("BRAK DOSTĘPU do kont: " + ", ".join(adresy) +
            ". Token wygasł lub został cofnięty przez Google. Wymagana ponowna "
            "autoryzacja na serwerze (google_auth_gmail.py). "
            "Przekaż to użytkownikowi dosłownie — nie podawaj innych przyczyn.")


def _accounts_to_use(account):
    """Zwraca listę aliasów do przeszukania. Brak konta -> wszystkie."""
    if account is None:
        return list(ACCOUNTS.keys())
    return [_resolve_alias(account)]


def _list_emails_sync(alias, limit, query):
    svc = _service(alias)
    params = {"userId": "me", "maxResults": int(limit)}
    if query:
        params["q"] = query
    res = svc.users().messages().list(**params).execute()
    out = []
    for item in res.get("messages", []):
        summary = _msg_summary(svc, item["id"], with_body=False)
        summary["konto"] = ACCOUNTS[alias]
        out.append(summary)
    return out


def _search_emails_sync(alias, query, limit):
    svc = _service(alias)
    res = svc.users().messages().list(
        userId="me", q=query or "", maxResults=int(limit)).execute()
    out = []
    for item in res.get("messages", []):
        summary = _msg_summary(svc, item["id"], with_body=False)
        summary["konto"] = ACCOUNTS[alias]
        out.append(summary)
    return out


def _read_email_sync(alias, query, limit):
    svc = _service(alias)
    res = svc.users().messages().list(
        userId="me", q=query or "", maxResults=int(limit)).execute()
    messages = res.get("messages", [])
    if not messages:
        return None
    return _msg_summary(svc, messages[0]["id"], with_body=True)


# ZADANIE 24a. Zapytanie z datą albo nadawcą jest PRECYZYJNE — użytkownik wie,
# czego szuka, więc obcięcie do 5 trafień na konto gubi właśnie to, o co pytał.
# Incydent 10.10.2026 15:25: mail z 5.10 nie wrócił w wynikach, choć pasował.
_Q_PRECYZYJNE = re.compile(
    r"\b(after:|before:|newer_than:|older_than:|from:)", re.IGNORECASE)
LIMIT_PRECYZYJNY = 20


def _precyzyjne_zapytanie(query):
    return bool(_Q_PRECYZYJNE.search(query or ""))


def _limit_dla_zapytania(query, limit):
    """Podnosi limit do 20, gdy zapytanie zawiera datę albo nadawcę.
    Nigdy nie OBNIŻA limitu podanego jawnie przez wołającego."""
    try:
        podany = int(limit)
    except (TypeError, ValueError):
        podany = 5
    if _precyzyjne_zapytanie(query):
        return max(podany, LIMIT_PRECYZYJNY)
    return podany


def _kandydaci_maili_sync(alias, query, limit):
    """Nagłówki pasujących maili (bez treści) — do rozstrzygnięcia, który czytać."""
    svc = _service(alias)
    res = svc.users().messages().list(
        userId="me", q=query or "", maxResults=int(limit)).execute()
    out = []
    for item in res.get("messages", []):
        s = _msg_summary(svc, item["id"], with_body=False)
        s["alias"] = alias
        out.append(s)
    return out


def _czytaj_po_id_sync(alias, msg_id):
    return _msg_summary(_service(alias), msg_id, with_body=True)


# ----------------------------- handlery -----------------------------

async def list_emails(ctx, account=None, limit=5, unread_only=False, days=None):
    """Najnowsze maile. Bez konta -> ze wszystkich 5. final=False (GPT streszcza).

    days=N ogranicza do wiadomości z ostatnich N dni (Gmail newer_than:Nd).
    """
    try:
        aliases = _accounts_to_use(account)
    except UnknownGmailAccount:
        return UNKNOWN_ACCOUNT_MESSAGE
    out = []
    q_parts = []
    if unread_only:
        q_parts.append("is:unread")
    if days:
        try:
            q_parts.append(f"newer_than:{int(days)}d")
        except (TypeError, ValueError):
            pass
    q = " ".join(q_parts) if q_parts else None
    for alias in aliases:
        try:
            out.extend(await asyncio.to_thread(
                _list_emails_sync, alias, limit, q))
        except Exception:
            logger.exception("Gmail: błąd listowania konta %s", alias)
            out.append({"konto": alias, "blad": True})
    if not out:
        zakres = f" z ostatnich {int(days)} dni" if days else ""
        return f"Brak wiadomości{zakres}."
    lines = []
    for it in out:
        if "blad" in it:
            lines.append(f"Nie udało się odczytać konta {it['konto']}.")
        else:
            lines.append(f"[{it['konto']}] od: {it['from']} | temat: {it['subject']} | {it['snippet']}")
    return "\n".join(lines)


async def search_emails(ctx, account=None, query=None, limit=5):
    """Szukanie po składni Gmaila (q). Bez konta -> wszystkie. final=False."""
    try:
        aliases = _accounts_to_use(account)
    except UnknownGmailAccount:
        return UNKNOWN_ACCOUNT_MESSAGE
    limit = _limit_dla_zapytania(query, limit)
    out = []
    for alias in aliases:
        try:
            out.extend(await asyncio.to_thread(
                _search_emails_sync, alias, query, limit))
        except Exception:
            logger.exception("Gmail: błąd wyszukiwania na koncie %s", alias)
            out.append({"konto": alias, "blad": True})
    if not out:
        return f"Nic nie znaleziono dla zapytania: {query}"
    lines = []
    for it in out:
        if "blad" in it:
            lines.append(f"Nie udało się odczytać konta {it['konto']}.")
        else:
            lines.append(f"[{it['konto']}] od: {it['from']} | temat: {it['subject']} | {it['snippet']}")
    return "\n".join(lines)


async def read_email(ctx, account=None, query=None, limit=1):
    """Pełna treść maila pasującego do zapytania. final=False (GPT streszcza/odpowiada).
    Błąd na jednym koncie NIE przerywa przeszukiwania pozostałych."""
    try:
        aliases = _accounts_to_use(account)
    except UnknownGmailAccount:
        return UNKNOWN_ACCOUNT_MESSAGE
    # ZADANIE 24a: dotąd brało się messages[0], czyli NAJNOWSZE trafienie, i
    # zwracało je jako odpowiedź — bez sprawdzenia, czy to ten mail, o który
    # pytał użytkownik. Incydent 10.10.2026 15:25: przy luźnym zapytaniu
    # odczytany został inny mail, a odpowiedź powstała na jego podstawie.
    # Teraz: 1 trafienie → czytamy (bez zmian), więcej → pytamy, które.
    sonda = _limit_dla_zapytania(query, max(int(limit or 1), 5))
    kandydaci = []
    errors = []
    for alias in aliases:
        try:
            kandydaci.extend(await asyncio.to_thread(
                _kandydaci_maili_sync, alias, query, sonda))
        except Exception as e:
            logger.exception("Gmail: błąd odczytu wiadomości z konta %s", alias)
            errors.append((alias, e))
            continue

    if len(kandydaci) == 1:
        k = kandydaci[0]
        try:
            s = await asyncio.to_thread(_czytaj_po_id_sync, k["alias"], k["id"])
        except Exception as e:
            logger.exception("Gmail: błąd odczytu wiadomości z konta %s", k["alias"])
            errors.append((k["alias"], e))
        else:
            return (f"[{ACCOUNTS[k['alias']]}]\n"
                    f"Od: {s['from']}\nTemat: {s['subject']}\nData: {s['date']}\n\n"
                    f"{s['body']}")
    elif len(kandydaci) > 1:
        linie = [f"Pasuje {len(kandydaci)} maili — powiedz, który przeczytać "
                 f"(numer z listy):"]
        for i, k in enumerate(kandydaci[:10], 1):
            linie.append(f"{i}. {k['date']} | {ACCOUNTS[k['alias']]} | "
                         f"od: {k['from']} | temat: {k['subject']}")
        if len(kandydaci) > 10:
            linie.append(f"(pokazuję pierwsze 10 z {len(kandydaci)} — zawęź "
                         f"zapytanie, np. dodaj from: albo after:/before:)")
        return "\n".join(linie)

    if errors:
        auth = [ACCOUNTS[alias] for alias, e in errors if _is_auth_error(e)]
        if auth:
            return _auth_msg(auth)
        return ("Nie udało się odczytać wiadomości z kont: "
                + ", ".join(alias for alias, _ in errors) + ".")
    return f"Nie znaleziono maila dla: {query}"


# ----------------------------- projekt maila (zadanie 25-2) -----------------------------
# Wysyłka DWUETAPOWA: draft_email / draft_reply tylko pokazują projekt, a wysyła
# wyłącznie skrót deterministyczny „wyślij” w llm.py (wyslij_projekt). Narzędzie
# send_pending, które widzi model, NICZEGO nie wysyła — model nie ma jak wysłać
# maila w ogóle, a tym bardziej jednym wywołaniem z dyktowaniem.
# Powód: incydent 24.10.2026 10:08 London — reply_email(query="M2") wysłał
# odpowiedź do pierwszego trafienia wyszukiwania (powiadomienie Facebooka).
# Granice jak w szablonie (C:\agent_szablon, tools/gmail.py): projekt w pamięci
# procesu, ZERO zapisu do bazy, restart czyści; TTL 10 min; jeden na czat.

PROJEKT_TTL_S = 600
_PROJEKTY = {}                         # chat_id -> (dane, znacznik monotonic)

_M_REF_RE = re.compile(r"^\s*m\s*(\d+)\s*$", re.IGNORECASE)
_ADRES_RE = re.compile(r"^[^@\s<>]+@[^@\s<>]+\.[^@\s<>]+$")


def _zapamietaj_projekt(chat_id, dane):
    """Zwraca True, gdy zastąpił projekt, który jeszcze czekał."""
    bylo = _projekt(chat_id) is not None
    _PROJEKTY[chat_id] = (dane, _mono())
    return bylo


def _projekt(chat_id):
    """Dane ważnego projektu albo None (wygasły = nieistniejący)."""
    zapis = _PROJEKTY.get(chat_id)
    if not zapis or _mono() - zapis[1] > PROJEKT_TTL_S:
        return None
    return zapis[0]


def _byl_wygasly(chat_id):
    zapis = _PROJEKTY.get(chat_id)
    return bool(zapis) and _mono() - zapis[1] > PROJEKT_TTL_S


def _zapomnij_projekt(chat_id):
    _PROJEKTY.pop(chat_id, None)


# Słowa samego polecenia odpisania — po ich zdjęciu z wiadomości użytkownika
# musi zostać TREŚĆ do przekazania. „odpisz na M18” nie niesie nic; „odpisz na
# M18, że przyjadę w piątek” niesie.
_POLECENIE_ODPISANIA_RE = re.compile(
    r"\b(odpowiedz|odpowiedź|odpisz|odpowiadaj|odpisuj|napisz|wyślij|wyslij|"
    r"mu|jej|im|na|to|proszę|prosze|mail|maila|wiadomość|wiadomosc|"
    r"m\s?\d{1,4}|że|ze|mi)\b", re.IGNORECASE)


def _brak_tresci_uzytkownika(text):
    """True, gdy w wiadomości użytkownika nie ma nic poza poleceniem odpisania.

    Celowo liberalnie: wystarczą DWA słowa treści („przyjadę jutro”), żeby
    uznać, że sens pochodzi od użytkownika. Chodzi o przypadek gołego
    „odpowiedz”, nie o ocenianie, czy sens jest wystarczająco bogaty."""
    if not text:
        return False                      # brak kontekstu = nie blokujemy
    reszta = _POLECENIE_ODPISANIA_RE.sub(" ", text)
    slowa = [s for s in re.findall(r"\w+", reszta, re.UNICODE) if len(s) > 1]
    return len(slowa) < 2


def anuluj_projekt(ctx):
    """D2 (18.11.2026): skrót „anuluj” zdejmuje czekający projekt.

    Dotąd projekt schodził wyłącznie przez wysyłkę, TTL 10 min albo restart —
    po incydencie 18.11 (model wymyślił projekt maila do dostawcy) użytkownik
    musi mieć słowo, które go kasuje od razu."""
    chat_id = ctx["chat_id"]
    dane = _projekt(chat_id)
    if not dane:
        _zapomnij_projekt(chat_id)          # sprząta też wpis wygasły
        return "Nie ma projektu do anulowania."
    _zapomnij_projekt(chat_id)
    adresat = dane.get("to") or "(brak adresu)"
    logger.info("Gmail: projekt anulowany (konto %s)", dane["alias"])
    return f"Projekt do {adresat} anulowany — nic nie wysłałem."


def opis_projektu(chat_id):
    """Dla llm.py: krótki opis czekającego projektu albo None."""
    dane = _projekt(chat_id)
    if not dane:
        return None
    ref = f", odpowiedź na M{dane['mail_ref']}" if dane.get("mail_ref") else ""
    return (f"z {ACCOUNTS[dane['alias']]} do {dane.get('to') or '(brak adresu)'}, "
            f"temat {dane.get('subject') or '(bez tematu)'}{ref}")


def tekst_projektu(dane, zastapiony=False):
    adres = dane.get("to")
    if not adres:
        hint = dane.get("hint")
        adres = f"(brak adresu{' — ' + hint if hint else ''})"
    ref = f" · odpowiedź na M{dane['mail_ref']}" if dane.get("mail_ref") else ""
    linie = [f"✉️ PROJEKT z {ACCOUNTS[dane['alias']]} do {adres} · "
             f"temat: {dane.get('subject') or '(bez tematu)'}{ref}",
             "", dane.get("body") or "", ""]
    if dane.get("to"):
        linie.append("Wysłać? — „wyślij” albo podyktuj poprawkę.")
    else:
        linie.append("Podaj adres e-mail odbiorcy — bez niego nie wyślę.")
    if zastapiony:
        linie.append("(zastąpiłem poprzedni projekt)")
    return "\n".join(linie)


def _adres(tekst):
    """Adres e-mail z tekstu („Jan <jan@x.pl>” albo „jan@x.pl”) albo None."""
    _, email = parseaddr(tekst or "")
    email = email.strip()
    return email if _ADRES_RE.match(email) else None


def _numer_m(wartosc):
    """„M2” / „m 2” / 2 → 2. Inne wartości → None."""
    if isinstance(wartosc, int) and not isinstance(wartosc, bool):
        return wartosc
    tekst = str(wartosc or "").strip()
    m = _M_REF_RE.match(tekst) or re.match(r"^(\d+)$", tekst)
    return int(m.group(1)) if m else None


def _alias_z_adresu(adres_konta):
    for alias, adr in ACCOUNTS.items():
        if adr == adres_konta:
            return alias
    return None


def _naglowki_sync(alias, msg_id):
    """Nagłówki JEDNEJ wiadomości po id — bez wyszukiwania."""
    svc = _service(alias)
    m = svc.users().messages().get(
        userId="me", id=msg_id, format="metadata",
        metadataHeaders=["From", "Subject", "Message-ID", "References"]).execute()
    p = m.get("payload", {})
    return {"id": msg_id, "thread_id": m.get("threadId"),
            "from": _header(p, "From"), "subject": _header(p, "Subject"),
            "message_id": _header(p, "Message-ID"),
            "references": _header(p, "References"),
            "snippet": czysty_tekst(m.get("snippet", ""))}      # B1


def _wyslij_sync(alias, dane):
    svc = _service(alias)
    msg = EmailMessage()
    msg["To"] = dane["to"]
    msg["From"] = ACCOUNTS[alias]
    msg["Subject"] = dane.get("subject") or "(bez tematu)"
    if dane.get("message_id"):
        # In-Reply-To/References wiążą odpowiedź z wątkiem u ODBIORCY; threadId
        # działa tylko po stronie Gmaila nadawcy.
        msg["In-Reply-To"] = dane["message_id"]
        msg["References"] = " ".join(
            x for x in (dane.get("references"), dane["message_id"]) if x)
    msg.set_content(dane.get("body") or "")
    zadanie = {"raw": base64.urlsafe_b64encode(msg.as_bytes()).decode()}
    if dane.get("thread_id"):
        zadanie["threadId"] = dane["thread_id"]
    return svc.users().messages().send(userId="me", body=zadanie).execute().get("id")


# ----------------------------- redakcja treści -----------------------------

_ZASADY_REDAKCJI = (
    "Redagujesz treść e-maila w imieniu właściciela firmy na podstawie SENSU, który "
    "podyktował (często z transkrypcji mowy). Zasady:\n"
    "- język: polski; gdy odpowiadasz na mail napisany w innym języku — w języku "
    "ORYGINAŁU;\n"
    "- zwięźle i rzeczowo, uprzejmie; krótkie powitanie;\n"
    "- BEZ podpisu i bez stopki: żadnego „Pozdrawiam, [imię]”, nazwy firmy, telefonu "
    "(decyzja właściciela z 10.09 — podpis dodaje sam);\n"
    "- NIE dodawaj faktów, terminów, kwot, obietnic ani pytań, których nie ma w SENSIE "
    "(albo w POPRZEDNIM PROJEKCIE przy poprawce);\n"
    "- gdy jest POPRAWKA: zastosuj ją do POPRZEDNIEGO PROJEKTU, resztę zostaw bez zmian;\n"
    "- zwróć WYŁĄCZNIE treść maila — bez tematu, bez komentarza, bez cudzysłowów."
)

_REDAKTOR = None


def _redaktor():
    global _REDAKTOR
    if _REDAKTOR is None:
        _REDAKTOR = AsyncOpenAI(
            api_key=config.OPENAI_API_KEY,
            timeout=config.INVOICE_AI_REQUEST_TIMEOUT_SECONDS,
            max_retries=config.INVOICE_AI_MAX_RETRIES,
        )
    return _REDAKTOR


async def _zredaguj(gist, oryginal=None, poprzedni=None):
    """Treść maila z sensu — osobne wywołanie modelu (POST_MODEL, domyślnie
    GPT_MODEL). Model routera NIE pisze treści sam: przekazuje tylko sens."""
    czesci = []
    if oryginal:
        czesci.append(f"ORYGINAŁ (mail, na który odpowiadasz):\n{oryginal}")
    if poprzedni:
        czesci.append(f"POPRZEDNI PROJEKT:\n{poprzedni}")
        czesci.append(f"POPRAWKA:\n{gist}")
    else:
        czesci.append(f"SENS:\n{gist}")
    resp = await asyncio.wait_for(
        _redaktor().chat.completions.create(
            model=config.POST_MODEL,
            messages=[{"role": "system", "content": _ZASADY_REDAKCJI},
                      {"role": "user", "content": "\n\n".join(czesci)}],
        ),
        timeout=config.INVOICE_AI_OPERATION_TIMEOUT_SECONDS,
    )
    tresc = (resp.choices[0].message.content or "").strip()
    if not tresc:
        raise ValueError("redakcja: pusta odpowiedź modelu")
    return tresc


_BLAD_REDAKCJI = ("Nie udało się zredagować treści (błąd modelu) — nic nie "
                  "przygotowałem, podyktuj jeszcze raz.")


# ----------------------------- narzędzia projektu -----------------------------

async def draft_email(ctx, account=None, to=None, subject=None, gist=None):
    """Projekt NOWEGO maila. Nic nie wysyła. final=True."""
    chat_id = ctx["chat_id"]
    czeka = _projekt(chat_id)
    poprzedni = czeka if czeka and czeka["rodzaj"] == "nowy" else None
    adres = _adres(to)
    if poprzedni and adres and poprzedni.get("to") and adres != poprzedni["to"]:
        poprzedni = None                 # inny adresat = inny mail, nie poprawka
    if account:
        try:
            alias = _resolve_alias(account)
        except UnknownGmailAccount:
            return UNKNOWN_ACCOUNT_MESSAGE
    elif poprzedni:
        alias = poprzedni["alias"]
    else:
        return ("Z którego konta wysłać? Podaj jedno z: "
                + ", ".join(ACCOUNTS.values()))
    if not gist and not poprzedni:
        return "Co ma być w mailu? Podyktuj sens — treść zredaguję i pokażę."
    try:
        body = (await _zredaguj(gist, poprzedni=(poprzedni or {}).get("body"))
                if gist else poprzedni["body"])
    except Exception:
        logger.exception("Gmail: błąd redakcji projektu (nowy mail)")
        return _BLAD_REDAKCJI
    dane = {
        "rodzaj": "nowy", "alias": alias,
        "to": adres or (poprzedni or {}).get("to"),
        "hint": None if adres else ((to or "").strip() or (poprzedni or {}).get("hint")),
        "subject": subject or (poprzedni or {}).get("subject") or "(bez tematu)",
        "body": body, "thread_id": None, "message_id": None, "references": None,
        "mail_ref": None, "oryginal": None,
    }
    return tekst_projektu(dane, _zapamietaj_projekt(chat_id, dane))


async def _cel_z_numeru_m(nr, account):
    """Adresat, konto i wątek z mail_watch — ZERO wyszukiwania po treści.
    Zwraca (cel, None) albo (None, komunikat)."""
    w = await db.get_mail_watch(nr)
    if not w:
        return None, f"Nie mam M{nr} w monitorze poczty — nic nie przygotowuję."
    alias = _alias_z_adresu(w["account"])
    if alias is None:
        return None, f"M{nr} jest na nieznanym koncie {w['account']} — nic nie przygotowuję."
    if account:
        try:
            podane = _resolve_alias(account)
        except UnknownGmailAccount:
            podane = None
        if podane != alias:
            logger.info("Gmail: draft_reply M%s — konto od modelu %s pominięte, "
                        "mail jest na %s", nr, account, alias)
    h = await asyncio.to_thread(
        _naglowki_sync, alias, w["last_client_msg_id"] or w["gmail_msg_id"])
    temat = h["subject"] or w["subject"] or "(bez tematu)"
    return {
        "alias": alias, "to": _adres(w["from_addr"]) or w["from_addr"],
        "subject": temat if temat.lower().startswith("re:") else f"Re: {temat}",
        "thread_id": w["thread_id"] or h["thread_id"],
        "message_id": h["message_id"], "references": h["references"],
        "mail_ref": nr,
        "oryginal": f"Od: {w['from_addr']}\nTemat: {temat}\nFragment: {h['snippet']}",
    }, None


async def _cel_z_zapytania(account, query):
    """DOKŁADNIE jedno trafienie albo komunikat z listą — nigdy pierwsze z brzegu."""
    try:
        aliases = _accounts_to_use(account)
    except UnknownGmailAccount:
        return None, UNKNOWN_ACCOUNT_MESSAGE
    wlasne = {a.lower() for a in ACCOUNTS.values()}
    kandydaci, errors = [], []
    for alias in aliases:
        try:
            for k in await asyncio.to_thread(_kandydaci_maili_sync, alias, query, 5):
                if (_adres(k["from"]) or "").lower() not in wlasne:
                    kandydaci.append(k)
        except Exception as e:
            logger.exception("Gmail: błąd wyszukiwania (draft_reply) na koncie %s", alias)
            errors.append((alias, e))
    if errors and not kandydaci:
        auth = [ACCOUNTS[a] for a, e in errors if _is_auth_error(e)]
        return None, (_auth_msg(auth) if auth else
                      "Nie udało się przeszukać kont: "
                      + ", ".join(a for a, _ in errors) + ".")
    if not kandydaci:
        return None, (f"Nie znalazłem maila pasującego do „{query}” — nic nie "
                      f"przygotowuję. Podaj nadawcę albo numer M z alertu.")
    if len(kandydaci) > 1:
        linie = [f"Pasuje {len(kandydaci)} maili — na który odpisać? Nic nie "
                 f"przygotowuję, dopóki nie wskażesz:"]
        for i, k in enumerate(kandydaci[:10], 1):
            linie.append(f"{i}. {k['date']} | {ACCOUNTS[k['alias']]} | "
                         f"od: {k['from']} | temat: {k['subject']}")
        linie.append("Podaj dokładniej (nadawca, temat, data) albo numer M z alertu.")
        return None, "\n".join(linie)
    k = kandydaci[0]
    h = await asyncio.to_thread(_naglowki_sync, k["alias"], k["id"])
    temat = h["subject"] or "(bez tematu)"
    return {
        "alias": k["alias"], "to": _adres(h["from"]) or h["from"],
        "subject": temat if temat.lower().startswith("re:") else f"Re: {temat}",
        "thread_id": h["thread_id"], "message_id": h["message_id"],
        "references": h["references"], "mail_ref": None,
        "oryginal": f"Od: {h['from']}\nTemat: {temat}\nFragment: {h['snippet']}",
    }, None


async def draft_reply(ctx, account=None, mail_ref=None, query=None, gist=None):
    """Projekt ODPOWIEDZI. Nic nie wysyła. final=True.

    Numer M (mail_ref albo query „M2”) → cel z mail_watch, bez wyszukiwania.
    Bez numeru i bez query przy czekającej odpowiedzi → poprawka tamtego projektu.
    query → wyłącznie jedno trafienie; kilka → lista i pytanie."""
    chat_id = ctx["chat_id"]
    czeka = _projekt(chat_id)
    nr = _numer_m(mail_ref)
    if nr is None and query and _M_REF_RE.match(query):
        nr = int(_M_REF_RE.match(query).group(1))   # incydent 24.10: query="M2"
    # 18.11 (decyzja Sebastiana): treść odpowiedzi POCHODZI OD UŻYTKOWNIKA.
    # Incydent 18.11 21:49 — na gołe „odpowiedz” model sam dopisał `gist`
    # („zapytaj o kwotę”) i powstał projekt maila do dostawcy. Sprawdzamy to
    # PRZED sięgnięciem do Gmaila: nie ma po co czytać oryginału, skoro i tak
    # nie ma czego napisać.
    if gist and _brak_tresci_uzytkownika(ctx.get("text")):
        logger.info("Gmail: draft_reply bez treści od użytkownika — pytam")
        return (f"Co mam odpisać na M{nr}?" if nr is not None
                else "Co mam odpisać? Podyktuj treść odpowiedzi.")
    try:
        if nr is not None:
            cel, komunikat = await _cel_z_numeru_m(nr, account)
        elif query:
            cel, komunikat = await _cel_z_zapytania(account, query)
        elif czeka and czeka["rodzaj"] == "odpowiedz":
            cel, komunikat = dict(czeka), None
        else:
            return ("Na który mail odpisać? Podaj numer M z alertu albo nadawcę/temat.")
    except Exception as e:
        logger.exception("Gmail: błąd odczytu oryginału (draft_reply)")
        if _is_auth_error(e):
            return _auth_msg(list(ACCOUNTS.values()))
        return "Nie udało się odczytać maila, na który odpisujesz — nic nie przygotowuję."
    if cel is None:
        return komunikat
    poprzedni = (czeka if czeka and czeka["rodzaj"] == "odpowiedz"
                 and czeka["alias"] == cel["alias"]
                 and czeka.get("thread_id") == cel.get("thread_id") else None)
    if not gist and not poprzedni:
        return "Co odpisać? Podyktuj sens odpowiedzi — treść zredaguję i pokażę."
    try:
        body = (await _zredaguj(gist, oryginal=cel.get("oryginal"),
                                poprzedni=(poprzedni or {}).get("body"))
                if gist else poprzedni["body"])
    except Exception:
        logger.exception("Gmail: błąd redakcji projektu (odpowiedź)")
        return _BLAD_REDAKCJI
    dane = dict(cel, rodzaj="odpowiedz", body=body, hint=None)
    return tekst_projektu(dane, _zapamietaj_projekt(chat_id, dane))


async def send_pending(ctx):
    """Narzędzie widziane przez model — NIE WYSYŁA. Wysyła wyłącznie skrót „wyślij”."""
    chat_id = ctx["chat_id"]
    if _projekt(chat_id):
        return ("Projekt czeka na Twoje potwierdzenie. Wysyłam dopiero po osobnej "
                "wiadomości „wyślij” — napisz samo „wyślij”.")
    if _byl_wygasly(chat_id):
        return "Projekt wygasł (10 min) — podyktuj ponownie."
    return "Nie ma projektu do wysłania — najpierw podyktuj, co napisać."


async def wyslij_projekt(ctx):
    """JEDYNA ścieżka wysyłki — woła ją skrót deterministyczny „wyślij” w llm.py."""
    chat_id = ctx["chat_id"]
    zapis = _PROJEKTY.get(chat_id)
    dane = _projekt(chat_id)
    if not dane:
        if _byl_wygasly(chat_id):
            _zapomnij_projekt(chat_id)
            return "Projekt wygasł (10 min) — nic nie wysłałem, podyktuj ponownie."
        return "Nie ma projektu do wysłania — najpierw podyktuj, co napisać."
    if not dane.get("to"):
        return "Projekt nie ma adresu odbiorcy — podaj adres, zanim wyślę."
    # Zdejmujemy PRZED wysyłką: drugie „wyślij” w trakcie nie wyśle dubla.
    _zapomnij_projekt(chat_id)
    alias = dane["alias"]
    try:
        await asyncio.to_thread(_wyslij_sync, alias, dane)
    except Exception as e:
        _PROJEKTY[chat_id] = zapis       # błąd zostawia projekt do ponowienia
        logger.exception("Gmail: błąd wysyłki projektu z konta %s", alias)
        if _is_auth_error(e):
            return _auth_msg([ACCOUNTS[alias]])
        return ("Nie udało się wysłać — projekt czeka, „wyślij” ponowi "
                f"(konto: {ACCOUNTS[alias]}).")
    logger.info("Gmail: wysłany projekt z %s (%s)", alias, dane["rodzaj"])
    zamkniete = []
    if dane.get("thread_id"):
        try:
            zamkniete = await db.mark_mail_watch_replied(ACCOUNTS[alias], dane["thread_id"])
        except Exception:
            logger.exception("Gmail: wysłane, ale mail_watch nie zaktualizowany")
    tekst = (f"📤 Wysłane z {ACCOUNTS[alias]} do {dane['to']} | "
             f"temat: {dane.get('subject') or '(bez tematu)'}")
    if zamkniete:
        tekst += " · " + ", ".join(f"M{i}" for i in zamkniete) + " → odpowiedziane"
    return tekst


# ----------------------------- rejestracja -----------------------------

_ACCOUNT_DESC = ("Konto (opcjonalne). Jedno z: private, personal, "
                 "buzzwindmedia, buzzwindpl, msgatesuk. Gdy pominięte przy czytaniu — "
                 "sprawdzane są WSZYSTKIE konta.")

_ACCOUNT_SCHEMA = {
    "type": "string",
    "enum": CANONICAL_ACCOUNTS,
    "description": _ACCOUNT_DESC,
}

register(Tool(
    "list_emails",
    "Pokaż najnowsze maile. Bez 'account' sprawdza wszystkie 5 kont. "
    "unread_only=true → tylko nieprzeczytane. "
    "WAŻNE: gdy użytkownik mówi 'z ostatnich X dni', 'z dzisiaj', 'z tego tygodnia' "
    "itp. — ZAWSZE ustaw 'days' (dzisiaj=1, wczoraj/2 dni=2, tydzień=7). Bez tego "
    "pokażesz stare maile, co jest błędem. 'limit' to ile maili NA KONTO (przy zakresie "
    "dni podnieś do np. 20, żeby nie ucinać). Wynik wraca do asystenta, który STRESZCZA "
    "pocztę po polsku (nie wypisuj surowych nagłówków, podsumuj per konto).",
    {"type": "object", "properties": {
        "account":     _ACCOUNT_SCHEMA,
        "limit":       {"type": "integer", "description": "Ile maili na konto (domyślnie 5; przy zakresie dni daj ~20)"},
        "unread_only": {"type": "boolean", "description": "Tylko nieprzeczytane"},
        "days":        {"type": "integer", "description": "Ostatnie N dni (dzisiaj=1, tydzień=7). USTAW przy prośbie o zakres czasu."}},
        "required": []},
    list_emails,
    final=False,
))

register(Tool(
    "search_emails",
    "Szukaj maili składnią Gmaila w polu 'query' (np. 'from:jan faktura', "
    "'subject:zamówienie newer_than:7d', 'has:attachment'). Bez 'account' — wszystkie konta. "
    "Gdy znasz datę albo nadawcę, PODAJ je w zapytaniu ('after:2026/10/04 "
    "before:2026/10/06', 'from:klinika') — narzędzie zwraca wtedy do 20 trafień "
    "na konto zamiast 5, więc starszy mail nie wypada z listy. "
    "Wynik wraca do asystenta, który podsumowuje znalezione maile po polsku.",
    {"type": "object", "properties": {
        "account": _ACCOUNT_SCHEMA,
        "query":   {"type": "string", "description": "Zapytanie w składni Gmaila"},
        "limit":   {"type": "integer", "description": "Ile wyników na konto (domyślnie 5)"}},
        "required": ["query"]},
    search_emails,
    final=False,
))

register(Tool(
    "read_email",
    "Wczytaj PEŁNĄ treść jednego maila pasującego do 'query' (składnia Gmaila). "
    "Bez 'account' — szuka po wszystkich kontach. Gdy pasuje DOKŁADNIE JEDEN mail, "
    "zwraca jego treść; gdy pasuje więcej, zwraca LISTĘ kandydatów (data, konto, "
    "nadawca, temat) i prosi o wskazanie — nie czyta wtedy najnowszego na chybił "
    "trafił. Żeby trafić w jeden mail, zawężaj zapytanie: 'from:', 'after:'/"
    "'before:' albo słowa z tematu. "
    "Wynik wraca do asystenta, który streszcza/odpowiada na pytania o treść.",
    {"type": "object", "properties": {
        "account": _ACCOUNT_SCHEMA,
        "query":   {"type": "string", "description": "Zapytanie w składni Gmaila wskazujące mail"}},
        "required": ["query"]},
    read_email,
    final=False,
))

register(Tool(
    "draft_email",
    "Przygotuj PROJEKT NOWEGO maila — pokazuje go użytkownikowi, NIC NIE WYSYŁA. "
    "Użyj na „napisz do X, że…”, „wyślij maila do X z informacją…”, „przygotuj "
    "maila do X”. W 'gist' podaj SENS (co ma być w mailu), nie gotową treść — treść "
    "zredaguje narzędzie. Poprawka czekającego projektu („zmień drugie zdanie na…”, "
    "„adres to jan@firma.pl”) → to samo narzędzie: w 'gist' sama poprawka, w 'to' "
    "nowy adres. Bez adresu e-mail projekt powstaje, ale nie da się go wysłać.",
    {"type": "object", "properties": {
        "account": {"type": "string", "enum": CANONICAL_ACCOUNTS,
                    "description": "Z którego konta (gdy pominięte — narzędzie zapyta)"},
        "to":      {"type": "string", "description": "Adres e-mail odbiorcy"},
        "subject": {"type": "string", "description": "Temat"},
        "gist":    {"type": "string",
                    "description": "Sens maila albo poprawka — słowami użytkownika"}},
        "required": []},
    draft_email,
    final=True,
))

register(Tool(
    "draft_reply",
    "Przygotuj PROJEKT ODPOWIEDZI na istniejący mail — pokazuje go, NIC NIE WYSYŁA. "
    "Użyj na „odpisz na M2, że…”, „M2 odpisz…”, „odpowiedz Kowalskiemu, że…”. "
    "Numer z literą M to mail z alertu monitora poczty → podaj go w 'mail_ref' "
    "(np. 'M2'); konto, adresata i wątek narzędzie bierze wtedy z alertu — nie "
    "podawaj 'account' ani 'query'. Bez numeru M wskaż mail przez 'query' (składnia "
    "Gmaila, np. 'from:kowalski'); gdy pasuje kilka maili, narzędzie zapyta, który. "
    "W 'gist' SENS odpowiedzi albo sama poprawka czekającego projektu.",
    {"type": "object", "properties": {
        "account":  {"type": "string", "enum": CANONICAL_ACCOUNTS,
                     "description": "Konto (tylko przy 'query'; przy numerze M pomiń)"},
        "mail_ref": {"type": "string", "description": "Numer maila z alertu, np. 'M2'"},
        "query":    {"type": "string",
                     "description": "Zapytanie Gmaila wskazujące mail, gdy nie ma numeru M"},
        "gist":     {"type": "string",
                     "description": "Sens odpowiedzi albo poprawka — słowami użytkownika"}},
        "required": []},
    draft_reply,
    final=True,
))

register(Tool(
    "send_pending",
    "Prośba o wysłanie czekającego projektu maila. NIE WYSYŁA — wysyłka następuje "
    "wyłącznie po osobnej wiadomości użytkownika „wyślij”. Narzędzie tylko mówi, "
    "czy projekt czeka i jak go wysłać. Nigdy nie mów, że mail został wysłany.",
    {"type": "object", "properties": {}, "required": []},
    send_pending,
    final=True,
))
