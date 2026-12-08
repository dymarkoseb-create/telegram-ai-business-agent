"""Faktury (4b): skan poczty, czytanie PDF z załączników, analiza GPT,
archiwizacja plików PDF do folderów wg płatnika, przypomnienia, odhaczanie.

Przepływ (codziennie 18:00 + ręcznie scan_invoices_now):
  1. 5 kont roboczych, maile z newer_than:Nd.
  2. Kandydat = słowo kluczowe w temacie/treści LUB załącznik PDF.
  3. Pomiń maile zakończone wg (konto, gmail_msg_id); dokument deduplikuj po treści/kluczu.
  4. Pobierz załączniki PDF → wyciągnij tekst (pdfplumber).
  5. GPT analizuje treść+PDF: faktura? kwota, waluta, termin, data, status zapłaty,
     nabywca (płatnik), sprzedawca, typ (kosztowa/sprzedazowa).
  6. Zapisz PLIK PDF do folderu wg reguły płatnika:
       koszty/{buzzwind_ltd,uniseb,buzzwind_sp_zoo,prywatne} | sprzedaz/{...} | nieprzypisane
  7. Zapis do bazy, ZAWSZE informacja na Telegram; przypomnienie gdy termin i niezapłacona.

Reguła płatnika (kto w polu Nabywca/Bill to/Płatnik):
  - Buzzwind Ltd / Uniseb Ltd / Buzzwind Sp. z o.o.  → koszty/<firma>
  - samo nazwisko imię i nazwisko właściciela lub partnera     → koszty/prywatne
  - Twoja firma jako SPRZEDAWCA, nabywca = klient     → sprzedaz/<twoja firma>
  - nie rozpoznano / skan bez tekstu                  → nieprzypisane
"""
import base64
import hashlib
import json
import logging
import asyncio
import io
import os
import re
import unicodedata
import uuid
from datetime import datetime, timedelta, time, timezone
from email.message import EmailMessage
from pathlib import Path
from time import monotonic

from openai import (APIConnectionError, APIStatusError, APITimeoutError,
                    AsyncOpenAI, RateLimitError)

import config
import database as db
from .base import Tool, register
from . import gmail as gmail_tool

logger = logging.getLogger(__name__)

# Wspólna blokada dla skanu ręcznego i joba dziennego w tym procesie.
# Spójność między procesami zapewniają osobno transakcje BEGIN IMMEDIATE w DB.
_SCAN_LOCK = asyncio.Lock()

WORK_ACCOUNTS = ["private", "personal", "buzzwindmedia", "buzzwindpl", "msgatesuk"]

ARCHIVE_ROOT = config.INVOICE_ARCHIVE_ROOT
INVOICE_SOURCE_PDF_TEXT_LIMIT = 8000

# 28c — JEDNA OCENA NA WIADOMOŚĆ. Treść maila i WSZYSTKIE załączniki idą do modelu
# razem (decyzja Sebastiana 10.11: nigdy ocena po nazwie pliku, nigdy poprzestanie
# na dokumencie „invoice”). Limity dotyczą wejścia do modelu; każde ucięcie jest
# jawne w samym wejściu („[… ucięto N znaków …]”).
MAIL_BODY_LIMIT = 4000            # treść maila
ZALACZNIK_TEKST_LIMIT = 5000      # tekst JEDNEGO załącznika PDF
SUMA_ZNAKOW_LIMIT = 24000         # twardy limit całości: treść + teksty załączników
OBRAZY_MAX = 3                    # obrazy jpg/png przez wejście wizyjne
# Obrazy filtrowane po RODZAJU części, nie po rozmiarze (decyzja 10.11): skan
# faktury z telefonu bywa mniejszy niż logotyp. Pomijane są wyłącznie obrazy
# osadzone w treści maila — patrz _list_image_attachments.
OBRAZ_MIME = {"image/jpeg": ".jpg", "image/jpg": ".jpg", "image/png": ".png"}

KEYWORDS = [
    "faktura", "rachunek", "do zapłaty", "płatność", "należność", "termin płatności",
    "invoice", "payment due", "amount due", "bill", "outstanding",
]

SCAN_DAYS = 2
MAX_PER_ACCOUNT = 30

# Mapowanie rozpoznanego płatnika/firmy na nazwę podfolderu.
FIRM_FOLDER = {
    "buzzwind_ltd": "buzzwind_ltd",
    "uniseb": "uniseb",
    "buzzwind_sp_zoo": "buzzwind_sp_zoo",
    "prywatne": "prywatne",
}

# --- Pre-filtr: tematy, które NA PEWNO nie są fakturą — odcinamy PRZED GPT. ---
# Deterministyczny (zero halucynacji, zero tokenów). Każdy wzorzec ma pokrycie
# w realnych mailach z bazy (23–25.07.2026): Vodafone 'Your latest bill is here'
# (→ fałszywe zadanie #231), YouLend direct debit / payment failed, C&A Brack
# 'Statement of Account' (→ #220), bilet PKP (→ #227), Runway 'will renew'.
EXCLUDE_SUBJECT_RE = re.compile(
    r"(statement of account"
    r"|your (latest )?bill is (here|ready|available)"
    r"|billing document is ready"
    r"|overdue (balance|reminder)|balance reminder"
    r"|payment .{0,30}(failed|unsuccessful|declined)"
    r"|direct debit"
    r"|will renew|renewal (reminder|notice)"
    r"|payment (received|confirmation)|thank you for your payment"
    r"|receipt (for|from)"
    r"|potwierdzenie (transakcji|płatności|zamówienia|złożenia zamówienia)"
    r"|płatność (nie została|odrzucona)|niepowodzenie rozliczeń"
    r"|\bbilet\b"
    r")",
    re.IGNORECASE)

# Silny sygnał dokumentu w temacie NADPISUJE wykluczenie — 'Faktura za bilet…'
# ma trafić do analizy mimo słowa 'bilet'.
POSITIVE_SUBJECT_RE = re.compile(
    r"\b(faktura|e-faktura|invoice|proforma|rachunek)\b", re.IGNORECASE)


def _excluded_reason(subject):
    """Zwraca dopasowany wzorzec wykluczenia albo None.

    Tylko jednoznaczne kategorie (powiadomienia, przypomnienia, potwierdzenia,
    bilety) — nigdy same dokumenty. Temat z 'faktura'/'invoice' nie jest
    wykluczany nigdy."""
    s = subject or ""
    if POSITIVE_SUBJECT_RE.search(s):
        return None
    m = EXCLUDE_SUBJECT_RE.search(s)
    return m.group(0) if m else None


POWOD_CANTIX = "oferta Cantix"


def _odrzucenie_przed_modelem(subject, has_pdf):
    """Powód odrzucenia maila-kandydata BEZ modelu albo None.

    1. Własne kopie ofert Cantix (temat systemowy „Cantix MSG-…”) nigdy nie są
       fakturą — wykluczenie BEZWZGLĘDNE, także z PDF (oferta+BOM). Powód:
       w pomiarze 27.07 GPT wziął ofertę z kwotą wyceny 4630 za fakturę (id 109).
    2. Pre-filtr tematu (_excluded_reason): jednoznaczne powiadomienia
       i przypomnienia. Bezpiecznik: mail Z ZAŁĄCZNIKIEM PDF nigdy nie jest tu
       wykluczany ('Direct debit' z dołączoną fakturą idzie do pełnej analizy).
    Jedno źródło prawdy dla skanera i harnessu test_scan.py — do 10.11 harness
    nie znał punktu 1 i liczył ofertę Cantix (id 90) jako fałszywą fakturę."""
    if (subject or "").lower().startswith("cantix msg-"):
        return POWOD_CANTIX
    powod = _excluded_reason(subject)
    if powod and not has_pdf:
        return powod
    return None


# ----------------------------- PDF -----------------------------

def _gmail_messages_for_account(alias, query, limit):
    """Read one account synchronously; return only plain message dictionaries."""
    svc = gmail_tool._service(alias)
    result = svc.users().messages().list(
        userId="me", q=query, maxResults=limit).execute()
    messages = []
    for item in result.get("messages", []):
        message_id = item["id"]
        try:
            message = svc.users().messages().get(
                userId="me", id=message_id, format="full").execute()
        except Exception:
            logger.exception(
                "Skan: błąd odczytu maila (%s, %s)", alias, message_id)
            continue
        messages.append((message_id, message))
    return messages


def _list_pdf_attachments(msg):
    """Zwraca [(filename, attachment_id), ...] dla części PDF w mailu."""
    out = []

    def walk(part):
        filename = part.get("filename") or ""
        mime = part.get("mimeType", "")
        body = part.get("body", {})
        att_id = body.get("attachmentId")
        if att_id and (filename.lower().endswith(".pdf") or mime == "application/pdf"):
            out.append((filename or "faktura.pdf", att_id))
        for p in part.get("parts", []) or []:
            walk(p)

    walk(msg.get("payload", {}))
    return out


def _naglowek_czesci(part, nazwa):
    for h in part.get("headers", []) or []:
        if (h.get("name") or "").lower() == nazwa.lower():
            return h.get("value") or ""
    return ""


def _cid_w_html(payload):
    """Identyfikatory Content-ID wskazywane z HTML treści maila („cid:…”).

    WYJĄTEK od B1 (17.11.2026): tutaj HTML musi zostać SUROWY — czyszczenie
    zdejmuje atrybuty, a razem z nimi odwołania `cid:`, po których 28c rozpoznaje
    obrazki wklejone w treść (logo) i nie wysyła ich do modelu jako załączników."""
    ids = set()

    def walk(part):
        if (part.get("mimeType") or "").lower() == "text/html":
            data = (part.get("body") or {}).get("data")
            if data:
                try:
                    html = base64.urlsafe_b64decode(data + "=" * (-len(data) % 4)
                                                    ).decode("utf-8", "replace")
                except Exception:
                    html = ""
                for m in re.finditer(r"cid:([^\"'\s>)]+)", html, re.IGNORECASE):
                    ids.add(m.group(1).strip("<>").lower())
        for p in part.get("parts", []) or []:
            walk(p)

    walk(payload or {})
    return ids


def _list_image_attachments(msg):
    """28c: [(filename, attachment_id, mime), …] — obrazy jpg/png z załączników.

    Pomijane WYŁĄCZNIE obrazy osadzone w treści maila: część z
    „Content-Disposition: inline” albo z Content-ID wskazanym przez „cid:” w HTML
    (logotypy, stopki). Każdy prawdziwy załącznik graficzny idzie do oceny
    niezależnie od rozmiaru. Najwyżej OBRAZY_MAX, kolejność jak w mailu."""
    payload = msg.get("payload", {})
    cidy = _cid_w_html(payload)
    out = []

    def walk(part):
        filename = part.get("filename") or ""
        mime = (part.get("mimeType") or "").lower()
        body = part.get("body", {}) or {}
        att_id = body.get("attachmentId")
        ext = os.path.splitext(filename.lower())[1]
        if att_id and (mime in OBRAZ_MIME or ext in (".jpg", ".jpeg", ".png")):
            dyspozycja = _naglowek_czesci(part, "Content-Disposition").strip().lower()
            cid = _naglowek_czesci(part, "Content-ID").strip().strip("<>").lower()
            osadzony = dyspozycja.startswith("inline") or (cid and cid in cidy)
            if osadzony:
                logger.info("Skan: obraz %s pominięty (osadzony w treści: %s)",
                            filename or "(bez nazwy)",
                            "inline" if dyspozycja.startswith("inline") else "cid")
            else:
                if mime not in OBRAZ_MIME:
                    mime = "image/png" if ext == ".png" else "image/jpeg"
                out.append((filename or f"obraz{len(out) + 1}{OBRAZ_MIME[mime]}",
                            att_id, mime))
        for p in part.get("parts", []) or []:
            walk(p)

    walk(payload)
    return out[:OBRAZY_MAX]


def _download_attachment(alias, msg_id, att_id):
    """Pobiera bajty załącznika."""
    svc = gmail_tool._service(alias)
    att = svc.users().messages().attachments().get(
        userId="me", messageId=msg_id, id=att_id).execute()
    data = att.get("data", "")
    return base64.urlsafe_b64decode(data)


def _read_invoice_email_sync(alias, message_id):
    svc = gmail_tool._service(alias)
    return gmail_tool._msg_summary(svc, message_id, True)


def _invoice_gmail_source_id(invoice):
    """Prawdziwe ID maila; rekord dokumentu może mieć syntetyczny suffix #N."""
    return (invoice.get("gmail_msg_base") or invoice.get("gmail_msg_id") or "").strip()


def _resolve_invoice_archive_path(archive_path):
    """Zwróć bezpieczną ścieżkę wewnątrz archive root albo None."""
    if not archive_path:
        return None
    relative = Path(str(archive_path))
    if relative.is_absolute() or ".." in relative.parts:
        return None
    root = Path(ARCHIVE_ROOT).resolve()
    candidate = (root / relative).resolve()
    try:
        candidate.relative_to(root)
    except ValueError:
        return None
    return candidate


def _read_invoice_pdf_path(path):
    return _pdf_to_text(path.read_bytes())


def _pdf_to_text(pdf_bytes):
    """Wyciąga tekst z PDF (pdfplumber). Pusty string, gdy PDF to skan/obraz."""
    try:
        import pdfplumber
        text_parts = []
        with pdfplumber.open(io.BytesIO(pdf_bytes)) as pdf:
            for page in pdf.pages[:10]:  # max 10 stron
                t = page.extract_text() or ""
                if t:
                    text_parts.append(t)
        return "\n".join(text_parts).strip()
    except Exception as e:
        logger.exception("pdf_to_text błąd: %s", e)
        return ""


# ----------------------------- tożsamość dokumentu -----------------------------
# Faktura jest tym samym dokumentem niezależnie od drogi, jaką przyszła. 13.08
# Sebastian przesłał księgowemu mail z 6.08 (Eleven Labs, 11 USD, OPŁACONA) —
# przesłanie ma nowy gmail_msg_id, więc dedup po mailu nie zadziałał i dokument
# wjechał drugi raz jako #255 „do_zaplaty” z nadawcą „Buzzwind”. Tożsamość liczymy
# więc z TREŚCI dokumentu, nigdy z nagłówków maila.

def _norm_tekst(v):
    """casefold, bez ogonków i interpunkcji: 'Eleven Labs, Inc.' → 'eleven labs inc'."""
    t = unicodedata.normalize("NFKD", str(v or "").casefold())
    t = "".join(ch for ch in t if not unicodedata.combining(ch))
    return " ".join(re.findall(r"[a-z0-9]+", t))


def _norm_kwota(v):
    """Kwota jako liczba w stałym formacie: 11, '11.0', '11,00' → '11.00'."""
    if v is None:
        return ""
    try:
        return f"{float(str(v).replace(',', '.')):.2f}"
    except (TypeError, ValueError):
        return ""


# Waluta bywa zwracana raz kodem, raz symbolem („GBP”, „£”, „gbp”, „zł”) — a wchodzi
# do klucza, więc musi mieć jedną postać.
_WALUTY = {"gbp": "gbp", "\u00a3": "gbp", "eur": "eur", "\u20ac": "eur",
           "usd": "usd", "$": "usd", "pln": "pln", "zl": "pln"}


def _norm_waluta(v):
    """'GBP', '£', ' gbp ', 'zł' → jedna postać ('gbp' / 'pln')."""
    t = unicodedata.normalize("NFKD", str(v or "").strip().casefold())
    t = "".join(ch for ch in t if not unicodedata.combining(ch))
    if not t:
        return ""
    if t in _WALUTY:
        return _WALUTY[t]
    litery = "".join(re.findall(r"[a-z]+", t))
    return _WALUTY.get(litery, litery or t)


def _norm_nip(v):
    """NIP/VAT jako sam token: 'GB 123 4567 89' → 'gb123456789',
    'NIP: 554-304-38-03' → '5543043803'.

    Prefiks kraju zdejmujemy, gdy reszta to same cyfry: ten sam wystawca bywa na
    jednym dokumencie opisany „PL5543043803” (nagłówek), a na drugim „5543043803”
    (stopka) — bez tego znów mielibyśmy jeden dokument pod dwoma kluczami.
    Kolizja dwóch krajów o identycznym ciągu cyfr jest teoretyczna, zdublowana
    faktura jest realna i właśnie ją naprawiamy."""
    t = "".join(re.findall(r"[a-z0-9]+", str(v or "").casefold()))
    t = re.sub(r"^(nipnr|nip|vatregno|vatreg|vatno|vat|taxid)", "", t)
    m = re.match(r"^([a-z]{2})(\d{8,})$", t)
    return m.group(2) if m else t


# Odcisk treści musi mieć z czego powstać. pdfplumber zwraca "" dla skanu/obrazu,
# a dla PDF z samą stopką potrafi zwrócić kilkanaście znaków — gdyby takie ogryzki
# dostawały odcisk, dwa RÓŻNE skany scaliłyby się w jeden wiersz, czyli cicha
# strata faktury. Poniżej progu odcisku nie ma i decyduje warstwa 2.
_MIN_ZNAKOW_ODCISKU = 120


def _odcisk_tresci(tekst):
    """SHA-256 znormalizowanej treści dokumentu albo None (za mało tekstu).

    WARSTWA 1 dedupu, bez udziału modelu: pdfplumber czyta ten sam PDF zawsze tak
    samo. Normalizacja to ta sama, którą liczymy dla pozostałych pól (_norm_tekst):
    casefold, bez ogonków, bez interpunkcji, białe znaki zwinięte do jednej spacji.
    Dzięki temu odcisk przeżywa to, co zmienia bajty pliku, ale nie zmienia
    dokumentu — inny generator PDF, inne metadane, inne łamanie wierszy, spacja
    przed przecinkiem."""
    t = _norm_tekst(tekst)
    if len(t) < _MIN_ZNAKOW_ODCISKU:
        return None
    return hashlib.sha256(t.encode("utf-8")).hexdigest()


# Prefiks wersji odcina klucze NOWEGO formatu od starych („nr:…|nazwa”). Stare
# wiersze zostają nietknięte — decyzja z 21.08: dane w nich bywają przekłamane
# (nadawca zamiast wystawcy), więc przeliczenie ich wstecz groziłoby FAŁSZYWYM
# scaleniem dwóch różnych faktur. Nowy format obowiązuje od wdrożenia.
KLUCZ_WERSJA = "v2"


def _prefiks_numeru(poz):
    """„v2:nr:<numer>” albo None — wspólna część kluczy dokumentu o tym numerze.

    Po niej szukamy możliwej KOREKTY (ten sam numer, inna kwota)."""
    numer = _norm_tekst(poz.get("numer_dokumentu"))
    return f"{KLUCZ_WERSJA}:nr:{numer}" if numer else None


def _klucz_tozsamosci(poz):
    """Klucz tożsamości dokumentu z SAMYCH TOKENÓW albo None.

    a) numer dokumentu + NIP/VAT wystawcy,
    b) numer dokumentu + kwota + waluta — gdy dokument nie podaje NIP-u,
    c) NIP + kwota + waluta + termin — gdy dokument nie ma numeru,
    d) brak numeru i brak NIP-u → None.

    NAZWA SPRZEDAWCY NIE WCHODZI DO KLUCZA W ŻADNYM WARIANCIE. To jest sedno
    incydentu z 24.08: jedna faktura Buzzwind INV021 (425.0 GBP, ten sam plik)
    zapisała się jako DWA wiersze — #264 „inv021|buzzwind ltd” i #265
    „inv021|buzzwind ltd unit 4 abraxus court…”. Oba odczyty modelu poprawne, oba
    nieidentyczne. Klucz tożsamości budowany z prozy generowanej przez model jest
    z natury niepowtarzalny; do klucza wchodzą wyłącznie tokeny (numer, NIP,
    kwota, waluta).

    Wariant (d) świadomie NIE dedupuje: bez numeru i bez NIP-u nie ma czym
    rozróżnić dwóch dokumentów, a zduplikowany wiersz jest do naprawienia —
    ciche scalenie dwóch RÓŻNYCH faktur nie jest. Zostaje wtedy warstwa 1
    (odcisk treści PDF), która łapie ponowne przyjście tego samego dokumentu."""
    numer = _norm_tekst(poz.get("numer_dokumentu"))
    nip = _norm_nip(poz.get("nip_sprzedawcy"))
    kwota = _norm_kwota(poz.get("kwota"))
    waluta = _norm_waluta(poz.get("waluta"))
    if numer and nip:
        return f"{KLUCZ_WERSJA}:nr:{numer}|nip:{nip}"
    if numer:
        return f"{KLUCZ_WERSJA}:nr:{numer}|kwt:{kwota}|{waluta}"
    if nip:
        return (f"{KLUCZ_WERSJA}:nip:{nip}|kwt:{kwota}|{waluta}"
                f"|{_norm_tekst(poz.get('termin'))}")
    return None


def _kwota_sie_rozni(wiersz, poz):
    """True, gdy obie kwoty są znane i RÓŻNE (waluta liczy się razem z kwotą).

    Nieznana kwota po którejkolwiek stronie nie jest różnicą — nie ma czego
    porównać, więc nie strzelamy ostrzeżeniem o korekcie."""
    a, b = _norm_kwota(wiersz.get("amount")), _norm_kwota(poz.get("kwota"))
    if not a or not b:
        return False
    return (a, _norm_waluta(wiersz.get("currency"))) != (b, _norm_waluta(poz.get("waluta")))


def _opis_korekty(poz, wiersz):
    """Zdanie do podsumowania: znany numer, inna kwota — do sprawdzenia przez człowieka.

    To jest OSTRZEŻENIE, nigdy operacja: nic nie scalamy i nic nie nadpisujemy.
    Do 24.08 taki przypadek przechodził bez słowa."""
    def kw(k, w):
        return f"{_norm_kwota(k) or '?'} {(w or '').strip()}".strip()

    numer = (poz.get("numer_dokumentu") or "").strip() or "(bez numeru)"
    return (f"faktura {numer} jest już w archiwum (#{wiersz['id']}) z inną kwotą "
            f"(było {kw(wiersz.get('amount'), wiersz.get('currency'))}, "
            f"jest {kw(poz.get('kwota'), poz.get('waluta'))}) — "
            f"sprawdź, czy to korekta")


# ----------------------------- 28c: dowód zapłaty w wiadomości -----------------------------
# Incydent #439 (08.11): JEDNA wiadomość Anthropic — faktura („Amount due £18.00”)
# i potwierdzenie („Amount paid £18.00”, w treści maila „Paid on November 8”).
# Każdy PDF oceniano osobno; receipt jako nie-faktura przepadał bez śladu, faktura
# zapisała się jako należna. Reguła zapłaty siedzi więc w KODZIE: potwierdzenie
# zapłaty tej samej kwoty w INNYM dokumencie tej samej wiadomości (inny załącznik,
# treść maila, pozycja „potwierdzenie_platnosci” od modelu) przesądza
# o „zapłacona”; potwierdzenie innej kwoty — o weryfikacji. Tekst samej faktury
# NIE jest dla tej reguły dowodem (ocenia go model): rachunek miesięczny z „Payment
# received £45” za poprzedni okres i należnością £45 za bieżący dałby inaczej
# cichą fałszywą zapłatę.

_KWOTA_LICZBA = r"\d{1,3}(?:[ ,.]\d{3})+(?:[.,]\d{1,2})?|\d+(?:[.,]\d{1,2})?"
_WALUTA_ZNAK = r"£|€|\$|GBP|EUR|USD|PLN|zł"
_FRAZA_ZAPLATY = (r"(?:amount\s+paid|total\s+paid|paid\s+amount|payment\s+received"
                  r"|you\s+paid|(?<!un)(?<!be\s)\bpaid\b|zap[łl]acono|op[łl]acono"
                  r"|wp[łl]acono|kwota\s+zap[łl]acona)")
# Kwota MUSI mieć walutę obok: „Paid on November 8, 2026” nie jest kwotą 8.
_ZAPLATA_KWOTA_RE = re.compile(
    _FRAZA_ZAPLATY + r"[^\n\d£€$]{0,30}?"
    rf"(?:(?P<w1>{_WALUTA_ZNAK})\s?(?P<k1>{_KWOTA_LICZBA})"
    rf"|(?P<k2>{_KWOTA_LICZBA})\s?(?P<w2>{_WALUTA_ZNAK}))",
    re.IGNORECASE)

_LINIA_ZAPLATY_RE = re.compile(
    r"amount\s+paid|total\s+paid|payment\s+(?:received|completed|collected|successful)"
    r"|already\s+paid|(?<!un)(?<!be\s)\bpaid\b|zap[łl]acono|op[łl]acon|wp[łl]acon",
    re.IGNORECASE)
_LINIA_NALEZNOSCI_RE = re.compile(
    r"amount\s+due|balance\s+due|payment\s+due|\bdue\s+(?:date|on|by)\b|please\s+pay"
    r"|pay\s+by|pay\s+online|outstanding|do\s+zap[łl]aty|termin\s+p[łl]atno|nale[żz]no",
    re.IGNORECASE)


def _waluta_reguly(v):
    """Waluta dla reguły 28c. Osobno od _norm_waluta (ta wchodzi do kluczy
    tożsamości zapisanych faktur, więc jej nie ruszamy), bo tamta zamienia „zł”
    na „z” — NFKD nie rozkłada litery „ł”."""
    t = str(v or "").strip().casefold()
    if t in ("zł", "zl", "pln"):
        return "pln"
    return _norm_waluta(v)


def _kwota_z_tekstu(tekst):
    """'18.00' / '18,00' / '1,234.56' / '1 234,56' → float albo None."""
    s = re.sub(r"\s", "", tekst or "")
    if "," in s and "." in s:
        if s.rfind(",") > s.rfind("."):
            s = s.replace(".", "").replace(",", ".")
        else:
            s = s.replace(",", "")
    elif "," in s:
        cz = s.split(",")
        s = s.replace(",", ".") if len(cz) == 2 and len(cz[1]) <= 2 else s.replace(",", "")
    elif s.count(".") > 1 or (s.count(".") == 1 and len(s.split(".")[1]) == 3):
        s = s.replace(".", "")
    try:
        return float(s)
    except ValueError:
        return None


def _kwota_liczba(v):
    """Kwota od modelu (liczba albo tekst) → float albo None."""
    if v is None or isinstance(v, bool):
        return None
    if isinstance(v, (int, float)):
        return float(v)
    return _kwota_z_tekstu(str(v))


def _dowody_zaplaty_z_tekstu(tekst, zrodlo, zrodlo_id):
    """Frazy zapłaty z kwotą i walutą: [{kwota, waluta, zrodlo, zrodlo_id, tekst}]."""
    out = []
    for m in _ZAPLATA_KWOTA_RE.finditer(tekst or ""):
        kwota = _kwota_z_tekstu(m.group("k1") or m.group("k2"))
        waluta = _waluta_reguly(m.group("w1") or m.group("w2"))
        if kwota and kwota > 0 and waluta:
            out.append({"kwota": kwota, "waluta": waluta, "zrodlo": zrodlo,
                        "zrodlo_id": zrodlo_id,
                        "tekst": " ".join(m.group(0).split())[:120]})
    return out


def _nazwa_zrodla(dokumenty, indeks):
    if indeks is None:
        return "treść maila"
    return dokumenty[indeks].get("plik") or f"załącznik {indeks + 1}"


def _klucze_nazwy(nazwa):
    t = _norm_tekst(nazwa)
    if not t:
        return set()
    bez = re.sub(r" (pdf|jpe?g|png)$", "", t)
    return {t, bez, t.replace(" ", ""), bez.replace(" ", "")}


def _przypisz_dokumenty(pozycje, dokumenty):
    """poz["_dok"] = indeks dokumentu, z którego pozycja pochodzi, albo None
    (dokument z samej treści maila).

    Kolejność: nazwa z pola „zalacznik” → numer dokumentu obecny w tekście
    DOKŁADNIE jednego załącznika → jedyny załącznik, gdy model pola nie podał
    (odpowiedź po staremu). Jawne „zalacznik”: null znaczy treść maila."""
    for poz in pozycje:
        if "_dok" in poz:
            continue
        cel = None
        klucze = _klucze_nazwy(poz.get("zalacznik"))
        if klucze:
            trafione = [i for i, d in enumerate(dokumenty)
                        if klucze & _klucze_nazwy(d.get("plik"))]
            if len(trafione) == 1:
                cel = trafione[0]
        if cel is None:
            numer = _norm_tekst(poz.get("numer_dokumentu")).replace(" ", "")
            if numer:
                trafione = [i for i, d in enumerate(dokumenty)
                            if numer in _norm_tekst(d.get("tekst")).replace(" ", "")]
                if len(trafione) == 1:
                    cel = trafione[0]
        if cel is None and "zalacznik" not in poz and len(dokumenty) == 1:
            cel = 0
        poz["_dok"] = cel


def _ta_sama_faktura(a, b):
    na = _norm_tekst(a.get("numer_dokumentu")).replace(" ", "")
    nb = _norm_tekst(b.get("numer_dokumentu")).replace(" ", "")
    if na and nb:
        return na == nb
    ka, kb = _norm_kwota(a.get("kwota")), _norm_kwota(b.get("kwota"))
    return bool(ka) and ka == kb and (
        _waluta_reguly(a.get("waluta")) == _waluta_reguly(b.get("waluta")))


def _bez_duplikatow_tresci(pozycje):
    """Faktura „z treści maila”, która powtarza fakturę z załącznika, odpada —
    treść maila streszczająca załącznik nie jest drugim dokumentem."""
    z_zalacznika = [p for p in pozycje
                    if p.get("faktura") and p.get("_dok") is not None]
    wynik = []
    for p in pozycje:
        if (p.get("faktura") and p.get("_dok") is None
                and any(_ta_sama_faktura(p, q) for q in z_zalacznika)):
            logger.info("Skan: pozycja z treści maila powtarza fakturę z załącznika "
                        "(nr %s, %s %s) — pomijam", p.get("numer_dokumentu"),
                        p.get("kwota"), p.get("waluta") or "")
            continue
        wynik.append(p)
    return wynik


def _rozstrzygnij_zaplate(pozycje, dokumenty, mail_body):
    """REGUŁA KODU 28c. Ustawia poz["_regula"] przy fakturach z kwotą, gdy w innym
    dokumencie tej samej wiadomości stoi potwierdzenie zapłaty:
      - ta sama kwota (±0,01) i waluta → paid, evidence z potwierdzenia, receipt
        (indeks dokumentu do archiwum, gdy to osobny załącznik);
      - inna kwota, niepasująca do żadnej faktury z tej wiadomości → unknown
        z powodem „rozbiezna_kwota_zaplaty” (needs_review) — nigdy cichy wybór;
        to samo, gdy obok zgodnego stoi potwierdzenie innej kwoty (sprzeczność).
    Bez potwierdzenia — brak „_regula”, decyduje odpowiedź modelu jak dotąd."""
    dowody = []
    for j, poz in enumerate(pozycje):
        if poz.get("faktura") or poz.get("typ_dokumentu") != "potwierdzenie_platnosci":
            continue
        kwota, waluta = _kwota_liczba(poz.get("kwota")), _waluta_reguly(poz.get("waluta"))
        if kwota and kwota > 0 and waluta:
            d = poz.get("_dok")
            dowody.append({
                "kwota": kwota, "waluta": waluta,
                "zrodlo": _nazwa_zrodla(dokumenty, d), "zrodlo_id": ("model", j),
                "dok": d,
                "tekst": _short_field(poz.get("payment_evidence"), 120)
                or "potwierdzenie zapłaty"})
    for i, dok in enumerate(dokumenty):
        for x in _dowody_zaplaty_z_tekstu(dok.get("tekst"), _nazwa_zrodla(dokumenty, i),
                                          ("dok", i)):
            x["dok"] = i
            dowody.append(x)
    for x in _dowody_zaplaty_z_tekstu(mail_body, "treść maila", ("mail",)):
        x["dok"] = None
        dowody.append(x)

    faktury = [p for p in pozycje
               if p.get("faktura") and _kwota_liczba(p.get("kwota")) is not None]

    def wlasne(p):
        return ("dok", p["_dok"]) if p.get("_dok") is not None else ("mail",)

    def dopuszczalny(p, d):
        return d["zrodlo_id"][0] == "model" or d["zrodlo_id"] != wlasne(p)

    def zgodny(p, d):
        return (_waluta_reguly(p.get("waluta")) == d["waluta"]
                and abs(_kwota_liczba(p.get("kwota")) - d["kwota"]) <= 0.01)

    trafienia, uzyte = {}, set()
    for n, p in enumerate(faktury):
        trafienia[n] = [k for k, d in enumerate(dowody)
                        if dopuszczalny(p, d) and zgodny(p, d)]
        uzyte.update(trafienia[n])

    for n, p in enumerate(faktury):
        kw = f"{_norm_kwota(p.get('kwota'))} {(p.get('waluta') or '').strip()}".strip()
        sprzeczne = [d for k, d in enumerate(dowody)
                     if k not in uzyte and dopuszczalny(p, d)]
        if trafienia[n] and sprzeczne:
            # Zgodne ORAZ niezgodne potwierdzenie w jednej wiadomości (np. treść
            # maila „£18.00”, receipt „£10.00”) — wybór któregokolwiek byłby cichy.
            zgodny_d, inny = dowody[trafienia[n][0]], sprzeczne[0]
            p["_regula"] = {
                "payment_state": "unknown",
                "review_reason": "rozbiezna_kwota_zaplaty",
                "payment_evidence": (f"Sprzeczne potwierdzenia zapłaty: "
                                     f"{zgodny_d['zrodlo']}: {zgodny_d['tekst']}; "
                                     f"{inny['zrodlo']}: {inny['tekst']} — faktura {kw}"),
                "receipt": None}
            continue
        if trafienia[n]:
            def waga(k, p=p):
                d = dowody[k]
                osobny = d["dok"] is not None and d["dok"] != p.get("_dok")
                return (0 if osobny else 1, 0 if d["zrodlo_id"][0] == "dok" else 1)
            d = dowody[min(trafienia[n], key=waga)]
            receipt = (d["dok"] if d["dok"] is not None and d["dok"] != p.get("_dok")
                       else None)
            p["_regula"] = {"payment_state": "paid", "review_reason": None,
                            "payment_evidence": f"{d['zrodlo']}: {d['tekst']}",
                            "receipt": receipt}
            continue
        if sprzeczne:
            d = sprzeczne[0]
            p["_regula"] = {
                "payment_state": "unknown",
                "review_reason": "rozbiezna_kwota_zaplaty",
                "payment_evidence": (f"Rozbieżna kwota zapłaty: {d['zrodlo']}: "
                                     f"{d['tekst']} — faktura {kw}"),
                "receipt": None}


def _linie_dowodow(zrodla, wzorzec, limit=8):
    out, widziane = [], set()
    for nazwa, tekst in zrodla:
        for linia in (tekst or "").splitlines():
            linia = " ".join(linia.split())
            if not linia or not wzorzec.search(linia):
                continue
            wpis = f"  • [{nazwa}] {linia[:160]}"
            if wpis not in widziane:
                widziane.add(wpis)
                out.append(wpis)
    return out[:limit] or ["  (brak)"]


def _zestawienie_dowodow(zrodla, faktura):
    """Nagłówek read_invoice_source: dowody zapłaty i należności z CAŁEJ
    wiadomości oraz werdykt tych samych wzorców, których używa reguła skanera."""
    linie = ["Dowody zapłaty / dowody należności w tej wiadomości:",
             "- Dowody zapłaty:", *_linie_dowodow(zrodla, _LINIA_ZAPLATY_RE),
             "- Dowody należności:", *_linie_dowodow(zrodla, _LINIA_NALEZNOSCI_RE)]
    kwota = _kwota_liczba(faktura.get("amount"))
    waluta = _waluta_reguly(faktura.get("currency"))
    if kwota is not None and waluta:
        kw = f"{_norm_kwota(kwota)} {faktura.get('currency') or ''}".strip()
        dowody = [d for nazwa, tekst in zrodla
                  for d in _dowody_zaplaty_z_tekstu(tekst, nazwa, None)]
        zgodne = [d for d in dowody
                  if d["waluta"] == waluta and abs(d["kwota"] - kwota) <= 0.01]
        if zgodne:
            werdykt = f"TAK — [{zgodne[0]['zrodlo']}] {zgodne[0]['tekst']}"
        elif dowody:
            werdykt = (f"NIE — jest potwierdzenie INNEJ kwoty: "
                       f"[{dowody[0]['zrodlo']}] {dowody[0]['tekst']}")
        else:
            werdykt = "brak potwierdzenia z kwotą w tej wiadomości"
        linie.append(f"- Potwierdzenie zapłaty kwoty faktury ({kw}): {werdykt}")
    return "\n".join(linie)


# ----------------------------- GPT -----------------------------

_INVOICE_AI_CLIENT = None


def _gpt_client():
    global _INVOICE_AI_CLIENT
    if _INVOICE_AI_CLIENT is None:
        _INVOICE_AI_CLIENT = AsyncOpenAI(
            api_key=config.OPENAI_API_KEY,
            timeout=config.INVOICE_AI_REQUEST_TIMEOUT_SECONDS,
            max_retries=config.INVOICE_AI_MAX_RETRIES,
        )
    return _INVOICE_AI_CLIENT


def _log_ai_result(result, started, tokens=None):
    elapsed = monotonic() - started
    log = logger.info if result == "success" else logger.warning
    if tokens is None:
        log("Skan AI: result=%s elapsed_seconds=%.3f", result, elapsed)
    else:
        log("Skan AI: result=%s elapsed_seconds=%.3f tokens=%s", result, elapsed, tokens)


def _wejscie_wiadomosci(mail_body, zalaczniki):
    """28c: treść maila + „[Załącznik k/N: nazwa]” dla każdego załącznika.

    Zwraca (tekst, obrazy). Ucięcie jest zawsze jawne w tekście: limit jednego
    załącznika albo twardy limit sumy całej wiadomości (SUMA_ZNAKOW_LIMIT)."""
    budzet = SUMA_ZNAKOW_LIMIT

    def utnij(tekst, limit):
        nonlocal budzet
        tekst = tekst or ""
        lim = max(0, min(limit, budzet))
        wynik = tekst[:lim]
        if len(tekst) > lim:
            powod = ("limit sumy znaków wiadomości" if budzet < limit
                     else "limit jednego dokumentu")
            wynik += f"\n[… ucięto {len(tekst) - lim} znaków — {powod}]"
        budzet -= min(len(tekst), lim)
        return wynik

    czesci = [f"Treść maila:\n{utnij(mail_body, MAIL_BODY_LIMIT) or '(pusta)'}"]
    n = len(zalaczniki)
    czesci.append(f"Załączniki w tej wiadomości: {n if n else 'brak'}")
    obrazy = []
    for k, zal in enumerate(zalaczniki, 1):
        nazwa = zal.get("plik") or f"załącznik {k}"
        if zal.get("rodzaj") == "obraz":
            obrazy.append(zal)
            czesci.append(f"[Załącznik {k}/{n}: {nazwa}] (obraz — jego treść to "
                          f"obraz nr {len(obrazy)} dołączony do tej wiadomości)")
            continue
        tekst = zal.get("tekst")
        czesci.append(f"[Załącznik {k}/{n}: {nazwa}]\n"
                      + (utnij(tekst, ZALACZNIK_TEKST_LIMIT) if tekst
                         else "(brak tekstu / skan)"))
    return "\n\n".join(czesci), obrazy


def _pozycje(data):
    """JSON od modelu → lista dokumentów księgowych.

    Przyjmuje też STARY kształt (jeden obiekt zamiast listy) — gdyby model
    odpowiedział po dawnemu, faktura ma się zapisać, a nie przepaść."""
    if isinstance(data, list):
        return [x for x in data if isinstance(x, dict)]
    if isinstance(data, dict):
        lst = data.get("faktury")
        if isinstance(lst, list):
            return [x for x in lst if isinstance(x, dict)]
        if "faktura" in data or "typ_dokumentu" in data:
            return [data]
    return []


async def _analyze(subject, from_addr, mail_body, pdf_text=None, filename=None,
                   zalaczniki=None):
    """GPT: analiza CAŁEJ wiadomości (28c). Zwraca (lista_pozycji, blad_techniczny).

    ``zalaczniki`` — [{plik, tekst, rodzaj: "pdf"|"obraz", bajty, mime}], wszystkie
    załączniki wiadomości naraz. Stare wywołanie z jednym ``pdf_text`` (harness,
    testy) daje jeden załącznik o tej treści.

    blad_techniczny=True → wyjątek OpenAI, timeout albo nieparsowalny JSON. To NIE
    jest decyzja „to nie faktura”: mail nie dostaje wtedy wpisu w dzienniku i wraca
    przy następnym skanie. Wcześniej każdy błąd modelu kończył się trwałym
    'nie_faktura' — awaria sieci kasowała fakturę na zawsze."""
    client = _gpt_client()
    if zalaczniki is None:
        zalaczniki = ([{"plik": filename or "dokument.pdf", "tekst": pdf_text,
                        "rodzaj": "pdf"}]
                      if (pdf_text is not None or filename) else [])
    wejscie, obrazy = _wejscie_wiadomosci(mail_body, zalaczniki)
    today = datetime.now(config.TIMEZONE).strftime("%Y-%m-%d")
    prompt = (
        "Przeanalizuj CAŁĄ wiadomość e-mail jako jedną całość: treść maila oraz "
        "WSZYSTKIE załączniki (oznaczone [Załącznik k/N: nazwa]) razem. Wiąż dokumenty "
        "ze sobą; nie oceniaj po nazwie pliku i nie poprzestawaj na dokumencie "
        "„invoice”. "
        f"Dzisiejsza data: {today}.\n\n"
        "Ustal:\n"
        "1. Czy to FAKTURA lub RACHUNEK (dokument księgowy z kwotą do zapłaty)?\n"
        "   NIE są fakturą (faktura=false), nawet gdy dotyczą pieniędzy:\n"
        "   - powiadomienie, że rachunek jest gotowy/dostępny ('Your bill is here/"
        "ready') bez treści samego dokumentu,\n"
        "   - przypomnienie o zaległości lub saldzie (overdue balance, payment "
        "reminder, wezwanie do zapłaty bez dokumentu),\n"
        "   - zestawienie salda / statement of account,\n"
        "   - potwierdzenie płatności, paragon (receipt, payment confirmation),\n"
        "   - powiadomienie o poleceniu zapłaty (direct debit) lub nieudanej "
        "płatności,\n"
        "   - bilet kolejowy/lotniczy/autobusowy (opłacony przy zakupie) — także gdy "
        "na bilecie lub w mailu stoi „bilet stanowi fakturę VAT”; to wciąż "
        "typ_dokumentu='bilet', faktura=false,\n"
        "   - oferta, marketing, newsletter, informacja o odnowieniu subskrypcji.\n"
        "   faktura=true WYŁĄCZNIE gdy w mailu lub PDF widzisz TREŚĆ dokumentu "
        "księgowego z kwotą.\n"
        "   ZAŁĄCZNIK będący fakturą (nagłówek 'Invoice'/'Faktura' i numer faktury) "
        "to faktura=true i typ_dokumentu='faktura' także wtedy, gdy jest już "
        "opłacony, bo treść maila albo inny załącznik potwierdza zapłatę — zapłata "
        "idzie WYŁĄCZNIE do payment_state. Taki załącznik nie jest potwierdzeniem "
        "zapłaty.\n"
        "2. NABYWCA / PŁATNIK (pola 'Nabywca', 'Bill to', 'Invoice to', 'Odbiorca').\n"
        "3. SPRZEDAWCA / WYSTAWCA (pola 'Sprzedawca', 'From', 'Goods supplied from').\n"
        "3b. NIP / NUMER VAT SPRZEDAWCY ('NIP', 'VAT number', 'VAT Reg No', 'Tax ID', "
        "'Company VAT') — SAM numer, dokładnie jak na dokumencie. To numer WYSTAWCY, "
        "nie nabywcy. Gdy dokument go nie podaje → null. NIE zgaduj.\n"
        "4. Kwota do zapłaty (łączna, brutto) i waluta.\n"
        "5. Termin płatności (YYYY-MM-DD) jeśli jest.\n"
        "6. Data wystawienia (YYYY-MM-DD) jeśli jest.\n"
        "6b. NUMER DOKUMENTU — dokładnie tak, jak stoi na dokumencie ('Invoice number', "
        "'Invoice #', 'Nr faktury', 'Faktura nr'), np. '2509-7453-3224'. Gdy nie ma "
        "numeru → null. NIE wymyślaj go.\n"
        "7. Stan płatności: payment_state='paid'|'due'|'unknown'. "
        "BRAK DOWODU ZAPŁATY NIE JEST DOWODEM NALEŻNOŚCI.\n"
        "   paid ustaw WYŁĄCZNIE przy pozytywnym dowodzie zakończonej płatności, "
        "np. 'Paid', 'Amount paid', 'Date paid', 'Payment received', 'Already paid', "
        "'Payment completed', 'Amount due = 0', 'Balance = 0', 'Automatically charged', "
        "'Payment collected', 'Direct debit collected'. Jeśli wśród dokumentów jest "
        "potwierdzenie zapłaty z takim dowodem, paid ma pierwszeństwo przed starszym "
        "'Amount due'/'Pay online'. Potwierdzenie zapłaty TEJ SAMEJ kwoty w treści "
        "maila albo w INNYM załączniku tej wiadomości (receipt, 'Paid', 'Amount paid', "
        "'Payment received', 'Opłacono') oznacza payment_state='paid' dla faktury, "
        "choćby na samej fakturze było 'Amount due'.\n"
        "   due ustaw WYŁĄCZNIE przy pozytywnym dowodzie aktualnego obowiązku zapłaty, "
        "np. 'Amount due' lub 'Balance due' większe od zera, 'Outstanding amount', "
        "'Payment due', 'Please pay', 'Pay by <date>' albo jawne żądanie zapłaty.\n"
        "   Samo słowo 'direct debit' nie dowodzi zapłaty. 'Will be collected by "
        "Direct Debit' nie jest poleceniem ręcznej zapłaty i bez dowodu pobrania oznacza "
        "unknown. Sama nazwa Invoice, kwota, data, subskrypcja lub generyczny temat "
        "nie dowodzą due — ale nie przesądzają też, że to nie faktura: ocena faktura "
        "i typ_dokumentu jest NIEZALEŻNA od payment_state. Mail z danymi faktury bez "
        "załącznika to nadal faktura z payment_state='unknown'. "
        "Gdy brak twardego dowodu paid i due — ustaw unknown.\n\n"
        "8. description — krótki, faktualny opis zakupu/usługi/opłaty, wyłącznie na "
        "podstawie treści dokumentu, maksymalnie 300 znaków. Nie zgaduj z samego "
        "tematu maila ani nazwy sprzedawcy; gdy dokument nie podaje celu → null.\n"
        "9. payment_evidence — krótka, znormalizowana przesłanka dla payment_state, "
        "maksymalnie 250 znaków, bez obszernych cytatów. Np. 'Payment received', "
        "'Amount due £120 by 15 Oct 2026' albo 'No explicit paid or due evidence'.\n\n"
        "REGUŁA PŁATNIKA — ustal pole 'folder' dokładnie wg tego, kto jest NABYWCĄ/PŁATNIKIEM:\n"
        "- Nabywca to 'Buzzwind Ltd' (UK) → folder='koszty/buzzwind_ltd'\n"
        "- Nabywca to 'Uniseb Ltd' → folder='koszty/uniseb'\n"
        "- Nabywca to 'Buzzwind Sp. z o.o.' (VAT PL5543043803) → folder='koszty/buzzwind_sp_zoo'\n"
        "- Nabywca to samo nazwisko osoby: 'Sebastian Dymarkowski' lub 'Partner Name' "
        "(bez nazwy firmy) → folder='koszty/prywatne'\n"
        "- SPRZEDAWCĄ jest jedna z firm: Buzzwind Ltd / Uniseb Ltd / Buzzwind Sp. z o.o., "
        "a nabywcą ktoś inny (klient) → faktura SPRZEDAŻOWA: "
        "folder='sprzedaz/buzzwind_ltd' lub 'sprzedaz/uniseb' lub 'sprzedaz/buzzwind_sp_zoo' "
        "(wg tego, która z Twoich firm wystawia)\n"
        "- Nie da się ustalić (brak danych, skan bez tekstu) → folder='nieprzypisane'\n\n"
        "Zwróć WYŁĄCZNIE JSON (bez znaczników), z LISTĄ dokumentów:\n"
        '{"faktury": [ {'
        '"zalacznik": "<nazwa z nagłówka [Załącznik k/N: nazwa]>"|null, '
        '"faktura": true/false, '
        '"typ_dokumentu": "faktura"|"przypomnienie"|"statement"|"powiadomienie"|'
        '"potwierdzenie_platnosci"|"bilet"|"marketing"|"inne", '
        '"numer_dokumentu": "..."|null, '
        '"nabywca": "...", "sprzedawca": "...", '
        '"nip_sprzedawcy": "..."|null, '
        '"kwota": liczba|null, "waluta": "PLN"/"GBP"/"EUR"|null, '
        '"termin": "YYYY-MM-DD"|null, "data_wystawienia": "YYYY-MM-DD"|null, '
        '"payment_state": "paid"|"due"|"unknown", '
        '"description": "..."|null, "payment_evidence": "...", '
        '"folder": "koszty/..."/"sprzedaz/..."/"nieprzypisane"} ] }\n'
        "Zwróć po JEDNYM elemencie dla KAŻDEGO dokumentu w wiadomości: dla każdego "
        "załącznika (także potwierdzenia zapłaty / receipt — faktura=false, "
        "typ_dokumentu='potwierdzenie_platnosci', z kwotą i walutą zapłaty), "
        "z polem zalacznik = nazwa z jego nagłówka. Treść maila jest osobnym "
        "elementem (zalacznik=null) TYLKO wtedy, gdy sama zawiera dokument, którego "
        "nie ma w załącznikach — treść maila streszczająca załącznik NIE jest "
        "osobnym dokumentem.\n"
        "Gdy w jednym dokumencie są DWIE faktury (np. bieżąca i zaległa z innym "
        "terminem) — zwróć DWA elementy listy, każdy z własną kwotą, własnym "
        "terminem i własnym numerem. Nie sumuj ich i nie pomijaj żadnej.\n"
        "Gdy w wiadomości nie ma żadnego dokumentu — zwróć jeden element z "
        "\"faktura\": false, zalacznik=null i właściwym typ_dokumentu.\n\n"
        f"Nadawca maila: {from_addr}\nTemat: {subject}\n\n"
        f"{wejscie}"
    )
    if obrazy:
        content = [{"type": "text", "text": prompt}] + [
            {"type": "image_url", "image_url": {
                "url": f"data:{z.get('mime') or 'image/jpeg'};base64,"
                       f"{base64.b64encode(z['bajty']).decode('ascii')}"}}
            for z in obrazy]
    else:
        content = prompt
    started = monotonic()
    try:
        resp = await asyncio.wait_for(
            client.chat.completions.create(
                model=config.GPT_MODEL,
                messages=[{"role": "user", "content": content}],
                temperature=0,
            ),
            timeout=config.INVOICE_AI_OPERATION_TIMEOUT_SECONDS,
        )
    except asyncio.TimeoutError:
        _log_ai_result("operation_timeout", started)
        return [], True
    except APITimeoutError:
        _log_ai_result("api_timeout", started)
        return [], True
    except APIConnectionError:
        _log_ai_result("connection_error", started)
        return [], True
    except RateLimitError:
        _log_ai_result("rate_limit", started)
        return [], True
    except APIStatusError:
        _log_ai_result("api_error", started)
        return [], True
    except Exception:
        _log_ai_result("unexpected_error", started)
        logger.exception("Skan AI: nieoczekiwany błąd analizy")
        return [], True
    try:
        raw = (resp.choices[0].message.content or "").strip()
        raw = raw.replace("```json", "").replace("```", "").strip()
        data = json.loads(raw)
    except Exception:
        _log_ai_result("malformed_output", started)
        return [], True
    pozycje = _pozycje(data)
    if not pozycje:
        # Pusta lista jest nierozstrzygalna: „nic tu nie ma” czy „model się pogubił”.
        # Traktujemy jak stan techniczny — okno skanu to SCAN_DAYS, więc ponowienie
        # jest ograniczone, a trwałe 'nie_faktura' zapada tylko po jasnej odpowiedzi.
        _log_ai_result("malformed_output", started)
        return [], True
    _log_ai_result("success", started,
                   getattr(getattr(resp, "usage", None), "total_tokens", None))
    return pozycje, False


async def _pobierz_zalaczniki(alias, mid, pdfs, obrazy):
    """28c: pobiera WSZYSTKIE załączniki wiadomości (PDF → tekst, obrazy → bajty;
    obrazy osadzone w treści odsiewa już _list_image_attachments).

    Zwraca (dokumenty, blad_techniczny). Błąd któregokolwiek załącznika oznacza,
    że wiadomości nie oceniamy wcale — ocena części wiadomości to dokładnie to,
    czego reguła „jedna ocena całości” zabrania; mail wraca przy następnym skanie."""
    dokumenty, blad = [], False
    for fname, att_id in pdfs:
        try:
            b = await asyncio.to_thread(_download_attachment, alias, mid, att_id)
        except Exception:
            logger.exception("Skan: nie pobrano PDF %s (%s)", fname, mid)
            blad = True
            continue
        try:
            t = await asyncio.to_thread(_pdf_to_text, b)
        except Exception:
            logger.exception("Skan: nie odczytano PDF %s (%s)", fname, mid)
            blad = True
            continue
        dokumenty.append({"plik": fname, "bajty": b, "tekst": t, "rodzaj": "pdf",
                          "mime": "application/pdf", "rozszerzenie": ".pdf"})
    for fname, att_id, mime in obrazy:
        try:
            b = await asyncio.to_thread(_download_attachment, alias, mid, att_id)
        except Exception:
            logger.exception("Skan: nie pobrano obrazu %s (%s)", fname, mid)
            blad = True
            continue
        dokumenty.append({"plik": fname, "bajty": b, "tekst": "", "rodzaj": "obraz",
                          "mime": mime, "rozszerzenie": OBRAZ_MIME.get(mime, ".jpg")})
    return dokumenty, blad


async def _ocen_wiadomosc(subject, from_addr, mail_body, dokumenty):
    """28c: JEDNA ocena całej wiadomości + reguła zapłaty w kodzie.

    Zwraca (pozycje, blad_techniczny); każda pozycja ma „_dok” (indeks dokumentu
    albo None = treść maila), faktury z dowodem zapłaty w wiadomości — „_regula”.

    OSŁONA PRZED REGRESJĄ Z 13.08: wspólny prompt dla wszystkich załączników raz
    już zgubił drugą fakturę z maila. Załącznik, do którego analiza łączna nie
    przypisała żadnej pozycji, dostaje więc osobną analizę (z tą samą treścią
    maila) — nic nie ginie bez oceny."""
    pozycje, blad = await _analyze(subject, from_addr, mail_body,
                                   zalaczniki=dokumenty)
    if blad:
        return [], True
    pozycje = [dict(p) for p in pozycje]
    _przypisz_dokumenty(pozycje, dokumenty)
    pokryte = {p.get("_dok") for p in pozycje}
    for i, dok in enumerate(dokumenty):
        if i in pokryte:
            continue
        logger.info("Skan: załącznik %s bez oceny w analizie łącznej — osobna analiza",
                    dok.get("plik"))
        osobne, blad = await _analyze(subject, from_addr, mail_body,
                                      zalaczniki=[dok])
        if blad:
            return [], True
        for p in osobne:
            p = dict(p)
            p["_dok"] = i
            pozycje.append(p)
    pozycje = _bez_duplikatow_tresci(pozycje)
    _rozstrzygnij_zaplate(pozycje, dokumenty, mail_body)
    return pozycje, False


# ----------------------------- archiwum plików -----------------------------

def _safe_name(s, maxlen=60):
    s = (s or "").strip()
    s = re.sub(r"[^\w\-. ]", "_", s, flags=re.UNICODE)
    s = re.sub(r"\s+", "_", s)
    return s[:maxlen] or "faktura"


def _save_pdf(folder_rel, pdf_bytes, nabywca, subject, data_wyst,
              przyrostek="", rozszerzenie=".pdf"):
    """Zapisuje plik dokumentu do archiwum_faktur/<folder_rel>/. Zwraca pełną ścieżkę.
    Jeśli identyczny plik (ta sama treść) już jest w folderze — nie duplikuje,
    zwraca ścieżkę istniejącego. 28c: ``przyrostek`` („_potwierdzenie” dla
    receiptu obok faktury) i ``rozszerzenie`` (obrazy .jpg/.png)."""
    import hashlib
    folder_rel = folder_rel if folder_rel else "nieprzypisane"
    abs_dir = os.path.join(ARCHIVE_ROOT, folder_rel)
    os.makedirs(abs_dir, exist_ok=True)  # gdyby folderu nie było

    # dedup po treści: jeśli w folderze jest plik o tym samym MD5, nie zapisuj drugi raz
    new_hash = hashlib.md5(pdf_bytes).hexdigest()
    try:
        for existing in os.listdir(abs_dir):
            if not existing.lower().endswith(rozszerzenie):
                continue
            ep = os.path.join(abs_dir, existing)
            try:
                with open(ep, "rb") as f:
                    if hashlib.md5(f.read()).hexdigest() == new_hash:
                        return ep  # identyczny plik już jest
            except Exception:
                continue
    except Exception:
        pass

    stamp = data_wyst or datetime.now(config.TIMEZONE).strftime("%Y-%m-%d")
    base = f"{stamp}_{_safe_name(nabywca or subject)}{przyrostek}"
    path = os.path.join(abs_dir, base + rozszerzenie)
    i = 1
    while os.path.exists(path):
        path = os.path.join(abs_dir, f"{base}_{i}{rozszerzenie}")
        i += 1
    with open(path, "wb") as f:
        f.write(pdf_bytes)
    return path


def _short_field(value, limit):
    """Normalizuje krótkie pole modelowe; puste wartości pozostają NULL."""
    if value is None:
        return None
    value = " ".join(str(value).strip().split())
    return value[:limit] if value else None


def _archive_relative_path(saved_path):
    """Bezpieczna, przenośna ścieżka pliku względem katalogu archiwum."""
    if not saved_path:
        return None
    root = os.path.abspath(ARCHIVE_ROOT)
    candidate = os.path.abspath(saved_path)
    try:
        relative = os.path.relpath(candidate, root)
    except (OSError, ValueError):
        return None
    parts = relative.replace("\\", "/").split("/")
    if (os.path.isabs(relative) or not parts
            or any(part in ("", ".", "..") for part in parts)):
        return None
    return "/".join(parts)


def _nazwa_z_adresu(from_addr):
    """Nazwa wyświetlana nadawcy z nagłówka From.

    „Example Accountants Ltd <mail@quickfile.co.uk>” → „Example Accountants
    Partners Ltd”; „"Anthropic, PBC" <invoice@…>” → „Anthropic, PBC”. Gdy
    nagłówek ma sam adres, zostaje jego część lokalna („billing@x.test” →
    „billing”)."""
    tekst = _short_field(from_addr, 300)
    if not tekst:
        return None
    if "<" in tekst:
        nazwa, _, reszta = tekst.partition("<")
        nazwa = nazwa.strip().strip("\"'„”«»").strip()
        if nazwa:
            return _short_field(nazwa, 300)
        tekst = reszta.partition(">")[0]
    adres = tekst.strip().strip("<>").strip()
    return _short_field(adres.partition("@")[0], 300) or _short_field(adres, 300)


def _nazwa_faktury(supplier_name=None, from_addr=None, subject=None):
    """JEDEN punkt prawdy o nazwie faktury: sprzedawca → nadawca → temat.

    Nadawca wszedł do tej kolejności w zadaniu 24h. Dotąd brak pola
    ``sprzedawca`` z modelu oznaczał nazwę z TEMATU maila, więc przypomnienie
    brzmiało „Zapłać fakturę: New Invoice Created” — temat systemowy, identyczny
    dla wszystkich faktur z tego źródła i nie mówiący od kogo faktura jest.
    Nadawca stoi w nagłówku zawsze, więc jest tańszym i pewniejszym źródłem
    niż ponowna analiza dokumentu."""
    for kandydat in (supplier_name, _nazwa_z_adresu(from_addr), subject):
        tekst = _short_field(kandydat, 300)
        if tekst:
            return tekst
    return "(bez nazwy)"


def _invoice_display_name(invoice):
    return _nazwa_faktury(invoice.get("supplier_name"),
                          invoice.get("from_addr"),
                          invoice.get("subject"))


def _invoice_reminder_content(invoice_id, supplier_name, subject, amount_text,
                              doc_number=None, from_addr=None):
    """Publiczna treść nowego reminderu z rzeczywistym numerem faktury."""
    if amount_text is None or not str(amount_text).strip():
        return None
    nazwa = _nazwa_faktury(supplier_name, from_addr, subject)
    content = f"Zapłać fakturę #{invoice_id}: {nazwa} {amount_text}".strip()
    if doc_number:
        content += f" (nr {doc_number})"
    return content


def _invoice_amount(invoice):
    if invoice.get("amount") is None:
        return "kwota ?"
    return f"{invoice['amount']} {invoice.get('currency') or ''}".strip()


def _invoice_summary_line(invoice, include_status=False, include_account=False):
    """Jedna pozycja listy faktur: numer faktury, numer dokumentu, nazwa, kwota.

    Numeru PRZYPOMNIENIA tu nie ma i mieć nie będzie — zasada „jeden numer dla
    faktury” (17.08) obowiązuje, a listy przypomnień i tak podmieniają
    ``tasks.id`` na ``invoices.id`` (``tools/tasks.py``, ``_mapa_faktur``), więc
    numer zadania nie jest numerem, który użytkownik gdziekolwiek widzi.
    Szukanie po nim działa od 24h (``database.find_unpaid_invoice``) wyłącznie
    jako bezpiecznik dla numerów z treści starych przypomnień.
    """
    parts = [f"#{invoice['id']}"]
    if invoice.get("doc_number"):
        parts.append(f"nr {invoice['doc_number']}")
    parts.append(_invoice_display_name(invoice))
    parts.append(_invoice_amount(invoice))
    if invoice.get("due_date"):
        parts.append(f"termin {invoice['due_date']}")
    if include_status:
        parts.append(ETYKIETY_STATUSU_PUBLICZNE.get(
            invoice.get("status"), str(invoice.get("status") or "status ?")))
    line = " · ".join(parts)
    if include_account and invoice.get("account"):
        line += f"  [{invoice['account']}]"
    return line


# ----------------------------- skan -----------------------------

# Etykieta w podsumowaniu ma mówić to, co STOI W BAZIE. Do 24.08 brała się
# bezpośrednio z booleanowej flagi modelu, więc brak dowodu zapłaty wyglądał jak due,
# więc obie faktury sprzedażowe Buzzwind → klient dostały „⏳ do zapłaty”, choć
# w bazie miały status 'sprzedaz' i (poprawnie) żadnego przypomnienia. Podsumowanie
# mówiło Sebastianowi, że ma coś zapłacić, gdy to on wystawił fakturę klientowi.
ETYKIETY_STATUSU = {
    "sprzedaz": "🧾 wystawiona klientowi (Twoja sprzedaż — nie płacisz)",
    "zaplacone": "✅ opłacona",
    "do_zaplaty": "⏳ do zapłaty",
    "needs_review": "🔎 wymaga weryfikacji",
    "not_payable": "🚫 nie jest do zapłaty",
}

# Status needs_review znaczy od zadania 24h DWIE różne rzeczy, a każda wymaga
# innej decyzji: „nie wiem, czy zapłacona” i „nie wiem, czy to mój koszt”.
# NULL to wiersz sprzed 24h — wtedy powodu nie wymyślamy.
POWODY_WERYFIKACJI = {
    "bez_przypisania": "bez przypisania — koszt czy sprzedaż?",
    "niejasny_stan_zaplaty": "niejasny stan zapłaty",
    # 28c: w tej samej wiadomości jest potwierdzenie zapłaty INNEJ kwoty.
    "rozbiezna_kwota_zaplaty": "potwierdzenie zapłaty na inną kwotę niż faktura",
}

ETYKIETY_STATUSU_PUBLICZNE = {
    "do_zaplaty": "do zapłaty",
    "zaplacone": "zapłacona",
    "needs_review": "wymaga weryfikacji",
    "not_payable": "nie do zapłaty",
    "sprzedaz": "sprzedaż",
    "nie_faktura": "nie faktura",
}


def _status_z_powodem(inv):
    """„wymaga weryfikacji” (powód: niejasny stan zapłaty) — status jak w bazie."""
    tekst = f"„{ETYKIETY_STATUSU_PUBLICZNE.get(inv.get('status'), inv.get('status'))}”"
    powod = POWODY_WERYFIKACJI.get(inv.get("review_reason"))
    if inv.get("status") == "needs_review" and powod:
        tekst += f" (powód: {powod})"
    return tekst


def dopisek_poprzedniego_statusu(inv):
    """27i/28a: zamknięcie faktury spoza „do zapłaty” mówi, z czego ją zamknięto."""
    if inv.get("status") in ("do_zaplaty", "zaplacone"):
        return ""
    return f" — wcześniej {_status_z_powodem(inv)}"


def odmowa_ze_statusem(inv):
    """27i: numer/zapytanie trafiło w fakturę, której ta ścieżka nie zamyka.
    28a: odmowa zawsze wskazuje drogę dalej — „zapłacone #N” działa w każdym
    statusie poza zapłaconą, więc to nie jest ślepy zaułek."""
    tekst = (f"Faktura #{inv['id']} jest w statusie {_status_z_powodem(inv)}"
             " — nic nie zmieniam.")
    if inv.get("status") != "zaplacone":
        tekst += f" Zapłacona? Napisz „zapłacone #{inv['id']}”."
    return tekst


def _payment_state(poz):
    """Bezpiecznie normalizuje tri-state; stare false nigdy nie znaczy już due."""
    state = str(poz.get("payment_state") or "").strip().lower()
    if state in ("paid", "due", "unknown"):
        return state
    # Zgodność z odpowiedzią starego modelu podczas rolling deploymentu: tylko
    # jawne true jest dowodem paid. False/brak pozostają niejednoznaczne.
    if poz.get("oplacona") is True:
        return "paid"
    return "unknown"


async def scan_invoices(bot=None, owner_chat_id=None):
    async with _SCAN_LOCK:
        return await _scan_invoices_unlocked(bot, owner_chat_id)


class _InvoiceEmailClaim:
    """Lokalny opiekun trwałego claimu i jego asyncio heartbeat."""

    def __init__(self, account, gmail_msg_id, claim_token):
        self.account = account
        self.gmail_msg_id = gmail_msg_id
        self.claim_token = claim_token
        self.claim_lost = False
        self._heartbeat_task = None

    def start_heartbeat(self):
        self._heartbeat_task = asyncio.create_task(self._heartbeat())

    async def _heartbeat(self):
        try:
            while True:
                await asyncio.sleep(config.INVOICE_CLAIM_HEARTBEAT_SECONDS)
                lease_until = (
                    datetime.now(timezone.utc)
                    + timedelta(seconds=config.INVOICE_CLAIM_LEASE_SECONDS)
                ).isoformat()
                try:
                    renewed = await db.renew_invoice_email_claim(
                        self.account, self.gmail_msg_id, self.claim_token,
                        lease_until)
                except Exception:
                    logger.exception("Skan: heartbeat claimu nie powiódł się (%s)",
                                     self.gmail_msg_id)
                    self.claim_lost = True
                    return
                if not renewed:
                    self.claim_lost = True
                    logger.warning("Skan: utracono claim maila %s", self.gmail_msg_id)
                    return
        except asyncio.CancelledError:
            raise

    async def stop_heartbeat(self):
        task = self._heartbeat_task
        self._heartbeat_task = None
        if task is None:
            return
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

    async def release(self):
        await self.stop_heartbeat()
        if self.claim_lost:
            return False
        return await db.release_invoice_email_claim(
            self.account, self.gmail_msg_id, self.claim_token)

    async def complete(self, status):
        await self.stop_heartbeat()
        if self.claim_lost:
            return "lost"
        result = await db.complete_invoice_email_claim(
            self.account, self.gmail_msg_id, self.claim_token, status)
        if result == "lost":
            self.claim_lost = True
        return result


async def _acquire_invoice_email_claim(account, gmail_msg_id):
    now = datetime.now(timezone.utc)
    claim_token = uuid.uuid4().hex
    result = await db.claim_invoice_email(
        account, gmail_msg_id, claim_token, now.isoformat(),
        (now + timedelta(seconds=config.INVOICE_CLAIM_LEASE_SECONDS)).isoformat(),
    )
    if result != "acquired":
        return result, None
    claim = _InvoiceEmailClaim(account, gmail_msg_id, claim_token)
    claim.start_heartbeat()
    return result, claim


async def _release_active_claim(claim, active_claims):
    try:
        return await claim.release()
    finally:
        active_claims.discard(claim)


async def _complete_active_claim(claim, active_claims, status):
    result = await claim.complete(status)
    active_claims.discard(claim)
    return result


async def _abandon_lost_claim(claim, active_claims):
    try:
        await claim.stop_heartbeat()
    finally:
        active_claims.discard(claim)


async def _scan_invoices_unlocked(bot=None, owner_chat_id=None):
    active_claims = set()
    try:
        return await _scan_invoices_unlocked_impl(bot, owner_chat_id, active_claims)
    finally:
        # Nieoczekiwany wyjątek nie może zostawić orphan heartbeat. DELETE jest
        # token-aware, więc nigdy nie usunie claimu przejętego przez inny proces.
        if active_claims:
            await asyncio.gather(
                *(_release_active_claim(claim, active_claims)
                  for claim in tuple(active_claims)),
                return_exceptions=True,
            )


async def _scan_invoices_unlocked_impl(bot=None, owner_chat_id=None,
                                       active_claims=None):
    if active_claims is None:
        active_claims = set()
    nowe = []
    pominiete = []       # odrzucone twardą bramką — pokazujemy w podsumowaniu (kontrola)
    znane = []           # dokument już w bazie: nic nie zmieniamy, tylko odnotowujemy
    korekty = []         # znany numer, inna kwota — ostrzeżenie, nigdy ciche scalenie
    do_ponowienia = []   # błąd techniczny analizy — mail wróci przy następnym skanie

    q = f"newer_than:{SCAN_DAYS}d"
    for alias in WORK_ACCOUNTS:
        try:
            messages = await asyncio.to_thread(
                _gmail_messages_for_account, alias, q, MAX_PER_ACCOUNT)
        except Exception as e:
            logger.exception("Skan: błąd listy (%s): %s", alias, e)
            continue

        konto = gmail_tool.ACCOUNTS[alias]
        for mid, msg in messages:
            if await db.invoice_email_processed(konto, mid):
                continue

            payload = msg.get("payload", {})
            subject = gmail_tool._header(payload, "Subject") or "(bez tematu)"
            from_addr = gmail_tool._header(payload, "From")
            snippet = msg.get("snippet", "")
            # B1 (17.11.2026): czysty tekst, nie surowy HTML. Mail bez części
            # text/plain dawał modelowi `<style>`/`@font-face` w limicie 4 000.
            tresc_maila = gmail_tool.tresc_maila(payload)
            mail_body = tresc_maila[:MAIL_BODY_LIMIT]          # 28c: wejście do oceny

            pdfs = _list_pdf_attachments(msg)
            obrazy = _list_image_attachments(msg)
            has_pdf = len(pdfs) > 0
            # Kandydat jak dotąd: słowo kluczowe w pierwszych 2000 znakach albo PDF.
            # Obraz sam nie robi kandydata — oceniamy go, gdy mail już nim jest.
            kw_hit = any(kw in f"{subject} {snippet} {tresc_maila[:2000]}".lower()
                         for kw in KEYWORDS)

            # kandydat: słowo kluczowe LUB załącznik PDF
            if not (kw_hit or has_pdf):
                continue

            claim_state, claim = await _acquire_invoice_email_claim(konto, mid)
            if claim_state in ("already_processed", "busy"):
                continue
            active_claims.add(claim)
            claim_result_lengths = (
                len(nowe), len(pominiete), len(znane), len(korekty),
                len(do_ponowienia))

            # Odrzucenie PRZED modelem (oferty Cantix, pre-filtr tematu) — jedna
            # funkcja, którą woła też harness test_scan.py (28c: id 90).
            powod = _odrzucenie_przed_modelem(subject, has_pdf)
            if powod:
                if powod == POWOD_CANTIX:
                    logger.info("Skan: pre-filtr odrzucił (oferta Cantix): %s", subject)
                else:
                    logger.info("Skan: pre-filtr odrzucił (%s): %s | %s",
                                powod, from_addr, subject)
                await _complete_active_claim(
                    claim, active_claims, status="nie_faktura")
                continue

            # 28c: JEDNA OCENA NA WIADOMOŚĆ — treść maila i WSZYSTKIE załączniki
            # (PDF i obrazy) razem, plus reguła zapłaty w kodzie
            # (_rozstrzygnij_zaplate). Do 10.11 każdy PDF szedł osobno i receipt
            # z tej samej wiadomości nie miał wpływu na fakturę (#439, 08.11).
            # Przed zgubieniem drugiej faktury (13.08) chroni osłona pokrycia
            # w _ocen_wiadomosc.
            dokumenty, blad_techniczny = await _pobierz_zalaczniki(
                alias, mid, pdfs, obrazy)
            ma_pdf = any(d["bajty"] is not None for d in dokumenty)

            rozpoznano = False        # cokolwiek zapisanego albo rozpoznanego jako znane

            grupy = []
            if not blad_techniczny and not claim.claim_lost:
                pozycje_wiadomosci, blad = await _ocen_wiadomosc(
                    subject, from_addr, mail_body, dokumenty)
                if blad:
                    blad_techniczny = True
                else:
                    # Pozycje pogrupowane wg dokumentu, z którego pochodzą (treść
                    # maila = dokument bez pliku) — dalej każda jak dotąd.
                    for i in [*range(len(dokumenty)), None]:
                        dok = (dokumenty[i] if i is not None
                               else {"plik": None, "bajty": None, "tekst": ""})
                        swoje = [p for p in pozycje_wiadomosci if p.get("_dok") == i]
                        if swoje:
                            grupy.append((dok, swoje))

            for dok, pozycje in grupy:
                if claim.claim_lost:
                    break

                for poz in pozycje:
                    # Ślad każdej decyzji w journalctl — bez tego diagnoza fałszywych
                    # klasyfikacji wymagała grzebania w bazie (przypadek Vodafone 23.07).
                    logger.info(
                        "Skan: GPT %s | %s [%s] → faktura=%s typ=%s nr=%s nip=%s "
                        "kwota=%s %s termin=%s folder=%s stan=%s",
                        from_addr, subject[:60], dok["plik"] or "mail",
                        poz.get("faktura"), poz.get("typ_dokumentu"),
                        poz.get("numer_dokumentu"), poz.get("nip_sprzedawcy"),
                        poz.get("kwota"), poz.get("waluta") or "", poz.get("termin"),
                        poz.get("folder"), poz.get("payment_state"))

                    if not poz.get("faktura"):
                        continue

                    # TWARDA BRAMKA (kod, nie GPT): faktura=true bez kwoty i bez PDF to
                    # w praktyce powiadomienie (Vodafone: 'Your latest bill is here' →
                    # fałszywe zadanie #231). Degradujemy niezależnie od zdania modelu;
                    # trafia do sekcji „pominięte”, więc nic nie ginie po cichu.
                    if poz.get("kwota") is None and not ma_pdf:
                        logger.info("Skan: BRAMKA odrzuciła (bez kwoty i PDF): %s | %s",
                                    from_addr, subject)
                        pominiete.append(f"{subject}  [{konto}]")
                        continue

                    # DEDUP DWUWARSTWOWY — pierwszy zapis jest wiążący.
                    # WARSTWA 1: odcisk treści PDF. Nie przechodzi przez model,
                    # więc łapie „ten sam dokument przyszedł ponownie” nawet wtedy,
                    # gdy odczyt pól wyszedł inaczej niż poprzednio.
                    # WARSTWA 2: klucz logiczny z tokenów (numer + NIP wystawcy).
                    odcisk = _odcisk_tresci(dok["tekst"])
                    klucz = _klucz_tozsamosci(poz)
                    lookup_odcisk = odcisk
                    znana = await db.find_invoice_by_content_hash(odcisk)
                    warstwa = "odcisk treści PDF"
                    if znana is None:
                        znana = await db.find_invoice_by_identity(klucz)
                        warstwa = "klucz logiczny"

                    # KONFLIKT KWOT nie scala się po cichu. Ten sam numer i ten sam
                    # wystawca, ale inna kwota, to najczęściej KOREKTA — dwa różne
                    # dokumenty. Zapisujemy nowy wiersz (z kwotą w kluczu, żeby miał
                    # własną tożsamość) i mówimy o tym wprost w podsumowaniu.
                    zgloszona_korekta = False
                    if znana is not None and _kwota_sie_rozni(znana, poz):
                        sprzeczna = znana
                        # Poprawiona wersja dostaje WŁASNĄ tożsamość (kwota w kluczu),
                        # więc przy kolejnym przyjściu trafia w swój wiersz zamiast
                        # mnożyć się przy każdym skanie.
                        klucz = (f"{klucz}|kwt:{_norm_kwota(poz.get('kwota'))}"
                                 f"|{_norm_waluta(poz.get('waluta'))}") if klucz else None
                        # Dotychczas rozpoznana korekta nie scalała się ponownie
                        # z pierwotnym dokumentem po odcisku; atomowe sprawdzenie
                        # używa więc jej własnego, rozszerzonego klucza logicznego.
                        lookup_odcisk = None
                        znana = await db.find_invoice_by_identity(klucz)
                        warstwa = "klucz logiczny (wersja po korekcie)"
                        if znana is None:
                            # Ostrzegamy tylko wtedy, gdy naprawdę powstaje nowy
                            # wiersz — nie przy każdym ponownym przyjściu korekty.
                            logger.info(
                                "Skan: KONFLIKT KWOT z #%s (klucz %s) — nie scalam",
                                sprzeczna["id"], klucz)
                            korekty.append(_opis_korekty(poz, sprzeczna))
                            zgloszona_korekta = True
                    if znana is None and not zgloszona_korekta:
                        # Nowy dokument, ale numer już w archiwum z inną kwotą —
                        # to samo ostrzeżenie, gdy kwota siedzi w kluczu (wariant
                        # bez NIP-u) i klucze przez to się rozjechały. Warunek
                        # `not zgloszona_korekta` pilnuje, żeby jedno zdarzenie nie
                        # dało dwóch identycznych zdań w podsumowaniu.
                        prefiks = _prefiks_numeru(poz)
                        for inny in await db.find_invoices_by_number(prefiks):
                            if _kwota_sie_rozni(inny, poz):
                                logger.info("Skan: numer %s znany z inną kwotą (#%s)",
                                            poz.get("numer_dokumentu"), inny["id"])
                                korekty.append(_opis_korekty(poz, inny))
                                break

                    folder_rel = poz.get("folder") or "nieprzypisane"
                    supplier_name = _short_field(poz.get("sprzedawca"), 300)
                    nabywca = _short_field(poz.get("nabywca"), 300)
                    data_wyst = _short_field(poz.get("data_wystawienia"), 32)
                    description = _short_field(poz.get("description"), 300)
                    payment_evidence = _short_field(
                        poz.get("payment_evidence"), 250)
                    supplier_vat_id = _short_field(
                        poz.get("nip_sprzedawcy"), 100)
                    payment_state = _payment_state(poz)
                    # 28c: reguła KODU ma pierwszeństwo przed odpowiedzią modelu —
                    # potwierdzenie zapłaty z innego dokumentu tej wiadomości.
                    regula = poz.get("_regula")
                    if regula:
                        logger.info(
                            "Skan: REGUŁA ZAPŁATY [%s] model=%s → %s (%s)",
                            dok["plik"] or "mail", payment_state,
                            regula["review_reason"] or regula["payment_state"],
                            regula["payment_evidence"][:160])
                        payment_state = regula["payment_state"]
                        payment_evidence = _short_field(regula["payment_evidence"], 250)

                    # PDF tej pozycji do archiwum (_save_pdf sam nie duplikuje treści)
                    if claim.claim_lost:
                        break
                    saved = None
                    if (dok["bajty"] is not None
                            and (znana is None or not znana.get("archive_path"))):
                        try:
                            saved = await asyncio.to_thread(
                                _save_pdf, folder_rel, dok["bajty"], nabywca,
                                subject, data_wyst, "",
                                dok.get("rozszerzenie") or ".pdf")
                        except Exception:
                            logger.exception("Skan: nie zapisano PDF %s (%s)",
                                             dok["plik"], mid)
                    # 28c: potwierdzenie zapłaty (osobny załącznik) obok faktury.
                    receipt_rel, receipt_plik = None, None
                    if regula and regula.get("receipt") is not None:
                        rdok = dokumenty[regula["receipt"]]
                        receipt_plik = rdok.get("plik")
                        try:
                            receipt_rel = _archive_relative_path(await asyncio.to_thread(
                                _save_pdf, folder_rel, rdok["bajty"], nabywca,
                                subject, data_wyst, "_potwierdzenie",
                                rdok.get("rozszerzenie") or ".pdf"))
                        except Exception:
                            logger.exception("Skan: nie zapisano potwierdzenia %s (%s)",
                                             receipt_plik, mid)

                    # Faktura SPRZEDAŻOWA (my wystawiamy klientowi) nigdy nie jest naszym
                    # zobowiązaniem — osobny status, żeby nie trafiała na listę "do zapłaty"
                    # (get_unpaid_invoices filtruje po status='do_zaplaty').
                    is_koszt = folder_rel.startswith("koszty/")
                    if folder_rel.startswith("sprzedaz/"):
                        status = "sprzedaz"
                    else:
                        status = {
                            "paid": "zaplacone",
                            "due": "do_zaplaty",
                            "unknown": "needs_review",
                        }[payment_state]
                    review_reason = ("niejasny_stan_zaplaty"
                                     if status == "needs_review" else None)
                    if (regula and regula.get("review_reason")
                            and status == "needs_review"):
                        review_reason = regula["review_reason"]
                    # NALEŻNOŚĆ BEZ PRZYPISANIA nie ma prawa wyglądać na załatwioną.
                    # Do 24h taki wiersz zostawał jako 'do_zaplaty' („może być
                    # realnym kosztem”), ale przypomnienie wymaga folderu
                    # 'koszty/…', więc faktura wisiała bez zadania i bez wzmianki
                    # w podsumowaniu. Tak przepadły #301 (nr 00066, 100 GBP,
                    # skan 01.09) i #398 (nr 00077, 100 GBP, skan 01.10) — obie
                    # '[mail]' bez PDF, obie folder='nieprzypisane', obie z kwotą
                    # i terminem. Teraz trafiają na listę weryfikacji z jawnym
                    # powodem i wychodzą w podsumowaniu skanu.
                    if (status == "do_zaplaty" and not is_koszt
                            and poz.get("kwota") is not None):
                        status = "needs_review"
                        review_reason = "bez_przypisania"
                    if claim.claim_lost:
                        break
                    try:
                        inv_id, created = await db.get_or_create_invoice(
                            account=konto,
                            gmail_msg_id=mid,
                            from_addr=from_addr,
                            subject=subject,
                            amount=poz.get("kwota"),
                            currency=poz.get("waluta"),
                            due_date=poz.get("termin"),
                            archived=1 if saved else 0,
                            status=status,
                            doc_number=poz.get("numer_dokumentu"),
                            identity_key=klucz,
                            source_file=dok["plik"],
                            content_hash=odcisk,
                            supplier_name=supplier_name,
                            buyer_name=nabywca,
                            description=description,
                            payment_evidence=payment_evidence,
                            archive_path=_archive_relative_path(saved),
                            supplier_vat_id=supplier_vat_id,
                            issued_date=data_wyst,
                            review_reason=review_reason,
                            lookup_content_hash=lookup_odcisk,
                            receipt_file=receipt_rel,
                        )
                    except Exception:
                        logger.exception("Skan: nie zapisano/odczytano faktury (%s | %s)",
                                         mid, dok["plik"])
                        blad_techniczny = True
                        continue
                    rozpoznano = True

                    try:
                        occurrence_status = await db.record_invoice_occurrence(
                            konto, mid, inv_id, claim.claim_token)
                    except Exception:
                        logger.exception(
                            "Skan: nie zapisano wystąpienia faktury #%s (%s)",
                            inv_id, mid)
                        blad_techniczny = True
                        continue
                    if occurrence_status == "lost":
                        claim.claim_lost = True
                        break

                    stored_invoice = None
                    if not created:
                        try:
                            stored_invoice = await db.get_invoice_identity_row(inv_id)
                        except Exception:
                            logger.exception("Skan: nie odczytano znanej faktury #%s",
                                             inv_id)
                            blad_techniczny = True
                            continue
                    effective_status = (status if created
                                        else stored_invoice["status"])

                    # S1 (20.11.2026, decyzja c): faktura NIE dostaje już przypomnienia
                    # (dotąd `ensure_invoice_reminder` — zadanie nękane co 15 min bez
                    # limitu). Należność z terminem pokazuje brief (sekcja 💰) i jedna
                    # wiadomość dzień przed terminem o 08:00 (tools/terminy.py).
                    if claim.claim_lost:
                        break

                    if not created:
                        znana = stored_invoice
                        ile = znana["seen_count"]
                        logger.info(
                            "Skan: znana faktura #%s (%s: %s, wystąpienie %s) — "
                            "bez nowego wiersza, status %s bez zmian",
                            inv_id, warstwa, klucz or odcisk, ile, znana["status"])
                        znane.append(f"#{inv_id} {_invoice_display_name(znana)} — "
                                     f"znana faktura, już w archiwum")
                        continue

                    nowe.append({
                        "id": inv_id, "subject": subject,
                        "supplier_name": supplier_name, "from_addr": from_addr,
                        "konto": konto,
                        "kwota": poz.get("kwota"), "waluta": poz.get("waluta"),
                        "termin": poz.get("termin"),
                        "payment_state": payment_state,
                        "folder": folder_rel, "nabywca": nabywca,
                        "pliki": 1 if saved else 0, "plik": dok["plik"],
                        "potwierdzenie": receipt_plik,
                        "numer": poz.get("numer_dokumentu"),
                        "description": description,
                        "review_reason": review_reason,
                        # Etykieta w podsumowaniu idzie z ZAPISANEGO statusu wiersza,
                        # nie wprost z odpowiedzi modelu (patrz ETYKIETY_STATUSU).
                        "status": status,
                    })

            if claim.claim_lost:
                for items, length in zip(
                        (nowe, pominiete, znane, korekty, do_ponowienia),
                        claim_result_lengths):
                    del items[length:]
                await _abandon_lost_claim(claim, active_claims)
                continue

            # Dziennik przetworzonych maili. Przy błędzie technicznym NIE zapisujemy
            # nic — mail wraca przy następnym skanie, a to, co już zapisaliśmy,
            # rozpozna wtedy dedup po tożsamości.
            if blad_techniczny:
                logger.warning("Skan: mail %s do ponowienia (błąd analizy) — "
                               "bez wpisu w dzienniku", mid)
                do_ponowienia.append(f"{subject}  [{konto}]")
                await _release_active_claim(claim, active_claims)
                continue
            completed = await _complete_active_claim(
                claim, active_claims,
                status="duplikat" if rozpoznano else "nie_faktura")
            if completed == "lost":
                for items, length in zip(
                        (nowe, pominiete, znane, korekty, do_ponowienia),
                        claim_result_lengths):
                    del items[length:]
                continue

    # podsumowanie
    if not nowe:
        linie = ["📊 Skan faktur: brak nowych faktur."]
    else:
        linie = [f"📊 Skan faktur: {len(nowe)} now" +
                 ("a faktura" if len(nowe) == 1 else "e faktury") + ":"]
        for r in nowe:
            kw = f"{r['kwota']} {r['waluta'] or ''}".strip() if r["kwota"] else "kwota ?"
            status = ETYKIETY_STATUSU.get(r["status"], r["status"])
            tm = f", termin {r['termin']}" if r["termin"] else ""
            nr = f"  nr {r['numer']}" if r.get("numer") else ""
            zrodlo = f"  📎 {r['plik']}" if r.get("plik") else ""
            if r.get("potwierdzenie"):
                zrodlo += f"  🧾 {r['potwierdzenie']}"
            nazwa = _nazwa_faktury(r.get("supplier_name"), r.get("from_addr"),
                                   r.get("subject"))
            opis = f"\n  Dotyczy: {r['description']}" if r.get("description") else ""
            linie.append(f"• #{r['id']} {nazwa} — {kw} — {status}{tm}{nr}{opis}\n"
                         f"  📁 {r['folder']}  [{r['konto']}]{zrodlo}")
    # Należność, której nie przypisano do kosztów, musi być WIDOCZNA w tej samej
    # wiadomości, w której powstała — inaczej jedyny jej ślad to lista weryfikacji,
    # o którą trzeba wprost zapytać.
    for r in [x for x in nowe if x.get("review_reason") == "bez_przypisania"]:
        kw = f"{r['kwota']} {r['waluta'] or ''}".strip() if r["kwota"] else "kwota ?"
        nr = f", nr {r['numer']}" if r.get("numer") else ""
        tm = f", termin {r['termin']}" if r.get("termin") else ""
        nazwa = _nazwa_faktury(r.get("supplier_name"), r.get("from_addr"),
                               r.get("subject"))
        linie.append(f"⚠️ Do przypisania (koszt czy sprzedaż?): "
                     f"{nazwa} {kw}{nr}{tm}")
    if znane:
        linie.append("📎 Bez zmian (dokument już znany):")
        linie.extend(f"  • {z}" for z in znane)
    if korekty:
        linie.append("⚠️ Możliwa korekta (nic nie scalam, sprawdź sam):")
        linie.extend(f"  • {k}" for k in korekty)
    if do_ponowienia:
        linie.append("⏳ Do ponowienia przy następnym skanie (błąd analizy, "
                     "NIE odrzucenie):")
        linie.extend(f"  • {p}" for p in do_ponowienia)
    if pominiete:
        linie.append("🚧 Pominięte (kandydat bez kwoty i dokumentu — nie tworzę zadania):")
        linie.extend(f"  • {p}" for p in pominiete)
    text = "\n".join(linie)

    if bot is not None and owner_chat_id:
        try:
            import wyjscie                  # S5: jedno wyjście (podział > 4 000 zn.)
            await wyjscie.wyslij(bot, int(owner_chat_id), text, "skan")
        except Exception:
            logger.exception("Skan: nie wysłano podsumowania")
        else:
            await db.zapisz_wyslane(owner_chat_id, "skan", text)            # 25-4
    return text


def _reminder_due_utc(termin):
    """Termin przypomnienia: dzień przed płatnością, 9:00 czasu lokalnego —
    ale NIGDY w przeszłości.

    Faktura skanowana po terminie (13.08, płatność 05.08) dostawała due_at
    wstecz. Przypomnienie było wtedy od razu „zaległe”: worker wysyłał jeden
    ping i sprawa cichła, zamiast pilnować jej od teraz."""
    if not termin:
        return None
    try:
        d = datetime.fromisoformat(termin).date()
    except (ValueError, TypeError):
        return None
    remind_day = d - timedelta(days=1)
    local_dt = datetime.combine(remind_day, time(9, 0), tzinfo=config.TIMEZONE)
    return max(local_dt.astimezone(timezone.utc),
               datetime.now(timezone.utc)).isoformat()


# ----------------------------- narzędzia agenta -----------------------------

# „Obydwie / obie / oba / wszystkie” — odpowiedź użytkownika na pytanie „doprecyzuj
# którą”. Decyzja zapada deterministycznie na ctx["text"], tak jak bezpieczniki
# w tools/tasks.py:588-604 — model nie ma jak jej pomylić.
_WSZYSTKIE_FAKTURY = re.compile(
    r"\b(obydwie|obydwa|obie|oba|wszystk\w*)\b", re.IGNORECASE)

# Hurtowe zamknięcie idzie w DWÓCH krokach: podgląd listy → potwierdzenie → zmiana.
# Wcześniej „obydwie” zamykało faktury od razu, a słowo działało tylko na dwie
# dopasowane pozycje. Stan czeka w pamięci procesu (tak jak bufor albumów
# w bot.py:91) — modelu danych nie ruszamy.
_OCZEKUJE: dict = {}          # chat_id -> (lista numerów faktur, moment UTC)
_OCZEKUJE_TTL_S = 600         # po 10 min pytanie wygasa: późne „tak” nie zamknie faktur

_POTWIERDZENIE = re.compile(
    r"\s*(tak|potwierdzam|zatwierdzam|zgadza\s+si[ęe]|dawaj|jasne|ok|okej|okay|"
    r"oczywi[śs]cie|r[oó]b|zr[oó]b|yes|confirm)\s*[.!?,…]*\s*", re.IGNORECASE)
_ODMOWA = re.compile(
    r"\s*(nie|anuluj|przerwij|zostaw|stop|no|cancel)\s*[.!?,…]*\s*", re.IGNORECASE)


def _oczekujace(chat_id):
    """Numery faktur czekające na potwierdzenie albo None (także po wygaśnięciu)."""
    wpis = _OCZEKUJE.get(chat_id)
    if not wpis:
        return None
    ids, kiedy = wpis
    if (datetime.now(timezone.utc) - kiedy).total_seconds() > _OCZEKUJE_TTL_S:
        _OCZEKUJE.pop(chat_id, None)
        return None
    return ids


def standalone_confirmation_decision(text):
    """Decyzja tylko z samodzielnej odpowiedzi YES/NO; compound zwraca None."""
    t = "" if text is None else str(text)
    if _POTWIERDZENIE.fullmatch(t):
        return "confirm"
    if _ODMOWA.fullmatch(t):
        return "cancel"
    return None


def get_pending_invoice_confirmation(chat_id):
    """Publiczny, read-only widok aktywnego pending po uwzględnieniu TTL."""
    ids = _oczekujace(chat_id)
    return {
        "active": ids is not None,
        "invoice_ids": list(ids) if ids is not None else [],
    }


def rozstrzyga_potwierdzenie(chat_id, text) -> bool:
    """True, gdy tekst to odpowiedź tak/nie na wiszące pytanie o hurtowe zamknięcie.
    Używane przez skrót deterministyczny w llm.py — gołe „tak” nie ma jak trafić
    do właściwego narzędzia przez model."""
    return (_oczekujace(chat_id) is not None
            and standalone_confirmation_decision(text) is not None)


def _podglad(rows):
    """Lista do podglądu — ten sam format, co lista niezapłaconych."""
    return "\n".join(_invoice_summary_line(r) for r in rows)


async def _wykonaj_hurt(ctx, ids):
    """Zamyka potwierdzone faktury wraz z ich przypomnieniami."""
    zamkniete = []
    bledy = []
    for inv_id in ids:
        inv = await db.get_invoice_by_id(inv_id)
        if inv:
            try:
                result = await _oznacz_zaplacona(ctx, inv)
                if result["status"] == "paid_now":
                    zamkniete.append(inv)
            except Exception:
                logger.exception("Nie oznaczono faktury %s jako zapłaconej", inv_id)
                bledy.append(inv)
    if bledy and not zamkniete:
        raise RuntimeError("Nie udało się oznaczyć faktur jako zapłacone")
    if not zamkniete:
        return "Nic nie zmieniam — te faktury są już zapłacone."
    text = (f"✅ Oznaczone jako zapłacone ({len(zamkniete)}):\n"
            + "\n".join(f"#{i['id']} {_invoice_display_name(i)}"
                         for i in zamkniete))
    if bledy:
        text += (f"\n⚠️ Nie udało się oznaczyć ({len(bledy)}):\n"
                 + "\n".join(f"#{i['id']} {_invoice_display_name(i)}" for i in bledy))
    return text


async def _oznacz_zaplacona(ctx, inv):
    """Zamyka fakturę i jej przypomnienie. Zwraca strukturalny wynik DB."""
    result = await db.mark_invoice_paid_and_close_reminder(inv["id"])
    if result["status"] == "not_found":
        raise RuntimeError(f"Nie istnieje faktura #{inv['id']}")
    return result


async def mark_invoice_paid(ctx, query=None, pending_action=None):
    text = ctx.get("text", "") or ""
    chat_id = ctx.get("chat_id")

    if pending_action not in (None, "confirm", "cancel"):
        return ("Nieprawidłowy pending_action. Dozwolone wartości to "
                "„confirm” albo „cancel”.")

    # KROK 2 hurtu: tylko jawna decyzja strukturalna może skonsumować pending.
    if pending_action is not None:
        oczekujace = _oczekujace(chat_id)
        if oczekujace is None:
            return "Nie ma aktywnego potwierdzenia faktur."
        _OCZEKUJE.pop(chat_id, None)
        if pending_action == "cancel":
            return "Anulowane — nie zmieniam żadnej faktury."
        return await _wykonaj_hurt(ctx, oczekujace)

    # KROK 1 hurtu: „wszystkie faktury zapłacone”, „obydwie” — DOWOLNA liczba.
    # Najpierw podgląd i pytanie; zmiana dopiero po potwierdzeniu.
    if _WSZYSTKIE_FAKTURY.search(text):
        # 27i: hurt zostaje na „do zapłaty” — faktur w weryfikacji nie zamykamy
        # zbiorczo, bo nikt ich jeszcze nie sprawdził.
        zakres = ([z for z in await db.find_unpaid_invoice(query)
                   if z["status"] == "do_zaplaty"] if query else [])
        if len(zakres) < 2:                    # brak zawężenia → cała lista do zapłaty
            zakres = await db.get_unpaid_invoices()
        if not zakres:
            return "Nie masz teraz żadnych niezapłaconych faktur."
        _OCZEKUJE[chat_id] = ([z["id"] for z in zakres], datetime.now(timezone.utc))
        return (f"Oznaczyć jako zapłacone ({len(zakres)})?\n"
                + _podglad(zakres)
                + "\n\nPotwierdź: napisz „tak”. „Nie” = zostawiam bez zmian.")

    if not query:
        return "Którą fakturę oznaczyć jako zapłaconą? Podaj nadawcę lub temat."
    matches = await db.find_unpaid_invoice(query)
    if not matches:
        # Rozróżnienie „nie ma takiej” od „już zapłacona”. Bez tego dubel wywołania
        # albo ponowienie po udanym oznaczeniu odpowiadały „Nie znalazłem”, co czyta
        # się jak porażka — a to jest sukces sprzed chwili (incydent 27.07 22:30-22:31).
        znane = await db.find_invoice_any_status(query)
        oplacone = [z for z in znane if z["status"] == "zaplacone"]
        if oplacone:
            for z in oplacone:
                result = await db.mark_invoice_paid_and_close_reminder(z["id"])
                if result["status"] == "not_found":
                    raise RuntimeError(f"Nie istnieje faktura #{z['id']}")
            if len(oplacone) == 1:
                return f"#{oplacone[0]['id']} jest już oznaczona jako zapłacona."
            lst = "\n".join(f"#{z['id']} {_invoice_display_name(z)}" for z in oplacone)
            return f"✅ Już oznaczone jako zapłacone:\n{lst}"
        # 28a: wskazana NUMEREM faktura w każdym innym statusie (nie do zapłaty,
        # nie faktura, sprzedaż) też przyjmuje zapłatę — dotąd #439 po pomyłkowym
        # „nie do zapłaty” nie miała już żadnej drogi do „zapłacona” (08.11).
        # Szukanie po TREŚCI zostaje zawężone: LIKE po 393 wierszach nie_faktura
        # oznaczałby jako zapłacone przypadkowe powiadomienia.
        ident, tokeny, _jawne = db._referencje_numeru(query)
        po_numerze = ([z for z in await db.find_invoice_by_any_number(query)
                       if z["status"] != "zaplacone"]
                      if ident is not None or tokeny else [])
        if len(po_numerze) == 1:
            inv = po_numerze[0]
            await _oznacz_zaplacona(ctx, inv)
            return (f"✅ Oznaczone jako zapłacone: #{inv['id']} "
                    f"{_invoice_display_name(inv)}" + dopisek_poprzedniego_statusu(inv))
        if po_numerze:
            return ("Pasuje kilka faktur — podaj numer z listy:\n"
                    + "\n".join(_invoice_summary_line(m, include_status=True)
                                for m in po_numerze))
        # B6: goły numer, którego nie ma w `invoices`, a jest przypomnieniem
        # z maila (25-3) — wyjaśniamy, czym jest, zero zmian stanu.
        if ident is not None or tokeny:
            wyjasnienie = await _numer_z_poczty(query)
            if wyjasnienie:
                return f"{wyjasnienie}\nNic nie zmieniam."
        # 27i: faktura istnieje, ale w statusie, którego nie zamykamy (nie do
        # zapłaty, sprzedaż) — mówimy to wprost. „nie_faktura” to nie faktura.
        inne = [z for z in znane if z["status"] != "nie_faktura"]
        if inne:
            return "\n".join(odmowa_ze_statusem(z) for z in inne[:5])
        niezaplacone = await db.get_unpaid_invoices()
        if niezaplacone:
            lst = "\n".join(_invoice_summary_line(r) for r in niezaplacone[:5])
            return (f"Nie znalazłem niezapłaconej faktury pasującej do „{query}”. "
                    f"Napisz: „zapłacone #{niezaplacone[0]['id']}” albo „obydwie”.\n"
                    f"Niezapłacone:\n{lst}")
        return (f"Nie znalazłem faktury pasującej do „{query}” — "
                f"nie masz teraz żadnych niezapłaconych faktur.")
    if len(matches) > 1:
        # DEADLOCK, który to zamyka: dwie faktury o IDENTYCZNYM temacie. Pytanie po
        # temacie zawsze daje 2 trafienia i wraca „doprecyzuj którą”, a odpowiedź
        # „#7” nie pomaga, bo find_unpaid_invoice szuka wyłącznie LIKE po
        # from_addr/subject (database.py:812-825) i numeru nie zna. Jedyne wyjście
        # bez zmiany parsera: uznać odpowiedź „obydwie” — obsługuje ją KROK 1 wyżej
        # (podgląd + potwierdzenie), więc tutaj zostaje samo pytanie.
        lines = [f"#{m['id']} {_invoice_display_name(m)} "
                 f"({m['amount'] or '?'} {m['currency'] or ''}, termin {m['due_date'] or '?'})"
                 for m in matches]
        # Przykład MUSI być zgodny z parserem find_unpaid_invoice — dotąd narzędzie
        # prosiło o doprecyzowanie, którego samo nie umiało przyjąć (luka 7.4 z fazy B).
        return (f"Pasuje kilka faktur — napisz: „zapłacone #{matches[0]['id']}” "
                f"albo „wszystkie”:\n" + "\n".join(lines))
    inv = matches[0]
    await _oznacz_zaplacona(ctx, inv)
    return (f"✅ Oznaczone jako zapłacone: #{inv['id']} {_invoice_display_name(inv)}"
            + dopisek_poprzedniego_statusu(inv))


async def invalidate_invoice_reminder(ctx, invoice_id):
    """Anuluje błędny pay reminder bez fałszywego oznaczania faktury jako paid.

    Numer przyjmujemy w każdej postaci, którą użytkownik widzi na liście: id
    faktury, numer dokumentu („00060”) albo numer przypomnienia — tak samo jak
    ``mark_invoice_paid`` po zadaniu 24h. Dotąd anulowanie wymagało INNEGO
    numeru niż zapłata tej samej faktury, co jest pułapką bez powodu."""
    ref = "" if invoice_id is None else str(invoice_id).strip()
    if not ref or not any(z.isdigit() for z in ref):
        return "Podaj numer faktury z listy, np. #9."

    matches = await db.find_invoice_by_any_number(ref)
    if not matches:
        # B6: numer przypomnienia pocztowego — wyjaśniamy, zero zmian stanu.
        wyjasnienie = await _numer_z_poczty(ref)
        if wyjasnienie:
            return f"{wyjasnienie}\nNic nie zmieniam."
        return f"Nie ma faktury #{ref} w bazie."
    if len(matches) > 1:
        # Kilka faktur pod jednym numerem (np. korekta z tym samym doc_number).
        # Zgadywanie, którą unieważnić, to cicha zła akcja — pytamy.
        return ("Pasuje kilka faktur — podaj numer z listy:\n"
                + "\n".join(_invoice_summary_line(m, include_status=True)
                            for m in matches))
    inv = matches[0]
    # 28a: zmiana statusu na życzenie jednego słowa była cicha i nieodwracalna —
    # 08.11 „439 zamknij” przestawiło zapłaconą fakturę na „nie do zapłaty”.
    # Teraz najpierw pytanie z obecnym statusem; zmiana po „tak, nie do zapłaty”.
    if inv["status"] == "not_payable":
        return f"Faktura #{inv['id']} jest już „nie do zapłaty” — nic nie zmieniam."
    _zapamietaj_zmiane(ctx.get("chat_id"), inv, "not_payable")
    return (f"#{inv['id']} {_invoice_display_name(inv)} obecnie "
            f"{_status_z_powodem(inv)}. Oznaczyć jako NIE DO ZAPŁATY? Napisz „tak, nie "
            f"do zapłaty” albo „zapłacone #{inv['id']}”.")


# 28a: zmiana statusu czeka na potwierdzenie w pamięci procesu — jak hurt
# (_OCZEKUJE) i projekty poczty/kalendarza. Jedno pytanie na czat, TTL 10 min,
# restart je czyści (wtedy „tak” odpowiada, że nie ma czego potwierdzić).
_ZMIANA: dict = {}            # chat_id -> {"id", "z", "na", "kiedy"}


def _zapamietaj_zmiane(chat_id, inv, na_status):
    _ZMIANA[chat_id] = {"id": inv["id"], "z": inv["status"], "na": na_status,
                        "kiedy": datetime.now(timezone.utc)}


def _czekajaca_zmiana(chat_id):
    wpis = _ZMIANA.get(chat_id)
    if wpis and ((datetime.now(timezone.utc) - wpis["kiedy"]).total_seconds()
                 > _OCZEKUJE_TTL_S):
        _ZMIANA.pop(chat_id, None)
        return None
    return wpis


def _etykieta(status):
    return f"„{ETYKIETY_STATUSU_PUBLICZNE.get(status, status)}”"


async def _wykonaj_zmiane(invoice_id, z_statusu, na_status):
    """Zmiana z komunikatem „stary → nowy”; None, gdy faktura zniknęła."""
    wynik = await db.zmien_status_faktury(invoice_id, z_statusu, na_status)
    if wynik is None:
        return f"Nie ma faktury #{invoice_id} w bazie."
    if not wynik["changed"]:
        return (f"Faktura #{invoice_id} ma już status "
                f"{_etykieta(wynik['old_status'])} — nic nie zmieniam.")
    strzalka = f"#{invoice_id}: {_etykieta(z_statusu)} → {_etykieta(na_status)}."
    if na_status == "not_payable":
        return f"🚫 {strzalka} Nie oznaczono jako zapłaconej."
    return f"↩️ {strzalka}"


async def potwierdz_zmiane_statusu(ctx, na_status):
    """Skrót „tak, nie do zapłaty” / „tak, cofnij”. Zwraca (tekst, invoice_id|None)."""
    chat_id = ctx.get("chat_id")
    wpis = _czekajaca_zmiana(chat_id)
    zgodny = wpis is not None and (
        wpis["na"] == "not_payable" if na_status == "not_payable"
        else wpis["na"] != "not_payable")
    if not zgodny:
        return "Nie mam czekającego pytania o fakturę — nic nie zmieniam.", None
    _ZMIANA.pop(chat_id, None)
    return await _wykonaj_zmiane(wpis["id"], wpis["z"], wpis["na"]), wpis["id"]


async def _jedna_po_numerze(numer, pomin=("nie_faktura",)):
    """Faktury wskazane numerem (bez statusów z ``pomin``) — None = to nie faktura."""
    rows = [r for r in await db.find_invoice_by_any_number(numer)
            if r["status"] not in pomin]
    return rows or None


async def nie_do_zaplaty_numer(ctx, numer):
    """„nie do zapłaty #N” — jawna odpowiedź na pytanie „zamknij”: numer i status
    w jednej wiadomości, więc wykonujemy od razu (komunikat pokazuje stary status,
    „cofnij #N” odwraca). Zwraca (tekst, invoice_id|None) albo None."""
    rows = await _jedna_po_numerze(numer, pomin=())
    if rows is None:
        return None
    if len(rows) > 1:
        return ("Pasuje kilka faktur — podaj numer z listy:\n"
                + "\n".join(_invoice_summary_line(m, include_status=True)
                            for m in rows)), None
    inv = rows[0]
    if inv["status"] == "not_payable":
        return (f"Faktura #{inv['id']} jest już „nie do zapłaty” — nic nie zmieniam.",
                None)
    return await _wykonaj_zmiane(inv["id"], inv["status"], "not_payable"), inv["id"]


async def pytanie_o_cofniecie(ctx, numer):
    """„cofnij #N” / „#N nie jest zapłacona” — pytanie, zmiana po „tak, cofnij”.
    Cel: poprzedni status, jeśli znany i inny niż obecny; inaczej „do zapłaty”."""
    rows = await _jedna_po_numerze(numer)
    if rows is None:
        return None
    if len(rows) > 1:
        return ("Pasuje kilka faktur — podaj numer z listy:\n"
                + "\n".join(_invoice_summary_line(m, include_status=True)
                            for m in rows))
    inv = rows[0]
    if inv["status"] not in ("zaplacone", "not_payable"):
        return (f"Faktura #{inv['id']} jest w statusie {_status_z_powodem(inv)} — "
                "nie ma czego cofać.")
    cel = inv.get("poprzedni_status")
    if not cel or cel == inv["status"]:
        cel = "do_zaplaty"
    _zapamietaj_zmiane(ctx.get("chat_id"), inv, cel)
    return (f"#{inv['id']} {_invoice_display_name(inv)} obecnie "
            f"{_etykieta(inv['status'])}. Cofnąć na {_etykieta(cel)}? "
            "Napisz „tak, cofnij”.")


async def pytanie_zamknij(ctx, numer):
    """„zamknij #N” przy fakturze jest niejednoznaczne (zapłacona? nie dotyczy?) —
    pytanie, nigdy zmiana. None = numer nie jest fakturą (idzie do modelu)."""
    rows = await _jedna_po_numerze(numer)
    if rows is None:
        return None
    if len(rows) > 1:
        return ("Pasuje kilka faktur — podaj numer z listy:\n"
                + "\n".join(_invoice_summary_line(m, include_status=True)
                            for m in rows))
    inv = rows[0]
    tekst = (f"#{inv['id']} {_invoice_display_name(inv)}, obecnie "
             f"{_status_z_powodem(inv)}: zapłacona czy nie dotyczy? Napisz "
             f"„zapłacone #{inv['id']}” albo „nie do zapłaty #{inv['id']}”.")
    # Numery faktur i zadań się pokrywają — otwarte przypomnienie o tym samym
    # numerze też może być celem „zamknij”.
    zadanie = await db.get_open_task(ctx.get("chat_id"), int(numer))
    if zadanie and zadanie[0] != inv.get("reminder_task_id"):
        tekst += (f"\nJeśli chodzi o przypomnienie #{zadanie[0]} „{zadanie[2]}” — "
                  f"napisz „{zadanie[0]} załatwione”.")
    return tekst


async def list_unpaid_invoices(ctx):
    rows = await db.get_unpaid_invoices()
    if not rows:
        return "Brak niezapłaconych faktur."
    lines = [_invoice_summary_line(r, include_account=True) for r in rows]
    return "Niezapłacone faktury:\n" + "\n".join(lines)


async def list_review_invoices(ctx):
    rows = await db.get_review_invoices()
    if not rows:
        return "Brak faktur wymagających weryfikacji."
    lines = []
    for row in rows:
        line = _invoice_summary_line(
            row, include_status=True, include_account=True)
        powod = POWODY_WERYFIKACJI.get(row.get("review_reason"))
        if powod:
            line += f"\n  Powód: {powod}"
        if row.get("description"):
            line += f"\n  Dotyczy: {row['description']}"
        lines.append(line)
    return "Faktury wymagające weryfikacji:\n" + "\n".join(lines)


async def _numer_z_poczty(numer):
    """B6 (17.11.2026): numer, którego NIE MA w `invoices`, ale jest
    przypomnieniem z maila (25-3) → wyjaśnienie + czysta treść tego maila.
    None, gdy numer nie wskazuje na takie przypomnienie.

    Powód (incydent 17.11, tury #169 i #171): alert monitora poczty pokazuje
    „⏰ Przypomnienie #653”, a to `tasks.id`. Model wziął ten numer za numer
    faktury i dwa razy dostał „Nie ma faktury #653 w bazie.”, choć mail z kwotą
    był jedno zapytanie dalej. Narzędzie ma powiedzieć, czym ten numer JEST.
    Opis narzędzia bez zmian — to poprawka w ciele."""
    try:
        n = int(str(numer).strip().lstrip("#"))
    except (TypeError, ValueError):
        return None
    w = await db.get_mail_watch_po_task(n)
    if not w:
        return None
    naglowek = (f"#{n} to przypomnienie z maila M{w['id']} "
                f"({w['account']}, „{w['subject']}”) — nie faktura.")
    if w.get("platnosc_auto"):
        naglowek += "\nTen mail to płatność automatyczna (pobranie bez działania)."
    alias = gmail_tool._resolve_alias(w.get("account"))
    if not alias:
        return f"{naglowek}\nTreść maila: niedostępna (konto nieobsługiwane)."
    try:
        mail = await asyncio.to_thread(
            gmail_tool._czytaj_po_id_sync, alias, w["gmail_msg_id"])
    except Exception:
        logger.exception("_numer_z_poczty: błąd Gmail dla M%s", w["id"])
        return f"{naglowek}\nTreść maila: niedostępna (błąd Gmaila)."
    return (f"{naglowek}\n"
            f"From: {mail.get('from') or ''}\n"
            f"Subject: {mail.get('subject') or ''}\n"
            f"Date: {mail.get('date') or ''}\n"
            f"Treść maila:\n{mail.get('body') or '(pusta)'}")


async def read_invoice_email(ctx, invoice_id):
    """Treść maila DOKŁADNIE tej faktury — po gmail_msg_id z bazy.
    Kilka faktur może mieć identyczny temat ('New Invoice Created'), więc
    szukanie po temacie trafia w losową. Tu trafienie jest pewne."""
    try:
        inv = await db.get_invoice_by_id(int(invoice_id))
    except (TypeError, ValueError):
        return "Podaj numer faktury z listy, np. „pokaż mail faktury #9”."
    if not inv:
        return (await _numer_z_poczty(invoice_id)
                or f"Nie ma faktury #{invoice_id} w bazie.")

    alias = gmail_tool._resolve_alias(inv["account"])
    if not alias:
        return f"Faktura #{inv['id']} jest z konta {inv['account']}, którego agent nie obsługuje."

    try:
        s = await asyncio.to_thread(
            _read_invoice_email_sync, alias, _invoice_gmail_source_id(inv))
    except Exception as e:
        logger.exception("read_invoice_email: błąd odczytu faktury %s", inv["id"])
        if "invalid_grant" in str(e).lower():
            return gmail_tool._auth_msg([inv["account"]])
        return (f"Nie udało się odczytać wiadomości dla faktury #{inv['id']} "
                "z powodu błędu technicznego Gmail.")

    kw = f"{inv['amount']} {inv['currency'] or ''}".strip() if inv["amount"] else "kwota ?"
    return (f"Faktura #{inv['id']} — {kw} — termin {inv['due_date'] or '?'}\n"
            f"[{inv['account']}]\n"
            f"Od: {s['from']}\nTemat: {s['subject']}\nData: {s['date']}\n\n"
            f"{s['body']}")


def _invoice_metadata_lines(inv):
    fields = (
        ("Supplier", inv.get("supplier_name")),
        ("Buyer", inv.get("buyer_name")),
        ("Document", inv.get("doc_number")),
        ("Source file", inv.get("source_file")),
        ("Archive path", inv.get("archive_path")),
        ("Receipt file", inv.get("receipt_file")),
        ("Amount", (f"{inv['amount']} {inv.get('currency') or ''}".strip()
                    if inv.get("amount") is not None else None)),
        ("Due date", inv.get("due_date")),
        ("Status", inv.get("status")),
        ("Description", inv.get("description")),
        ("Payment evidence", inv.get("payment_evidence")),
    )
    return [f"{label}: {value}" for label, value in fields
            if value is not None and str(value).strip()]


def _read_invoice_message_sync(alias, message_id):
    """28c: CAŁA wiadomość faktury — nagłówki, treść i KAŻDY załącznik
    (PDF jako tekst, obraz jpg/png jako bajty do opisu)."""
    svc = gmail_tool._service(alias)
    msg = svc.users().messages().get(
        userId="me", id=message_id, format="full").execute()
    payload = msg.get("payload", {})
    zalaczniki = []
    for fname, att_id in _list_pdf_attachments(msg):
        b = _download_attachment(alias, message_id, att_id)
        zalaczniki.append({"plik": fname, "rodzaj": "pdf", "tekst": _pdf_to_text(b)})
    for fname, att_id, mime in _list_image_attachments(msg):
        b = _download_attachment(alias, message_id, att_id)
        zalaczniki.append({"plik": fname, "rodzaj": "obraz", "bajty": b,
                           "mime": mime, "tekst": ""})
    return {"from": gmail_tool._header(payload, "From"),
            "subject": gmail_tool._header(payload, "Subject"),
            "date": gmail_tool._header(payload, "Date"),
            "body": gmail_tool.tresc_maila(payload),           # B1: czysty tekst
            "zalaczniki": zalaczniki}


async def _opis_obrazu(bajty, mime):
    """Tekst z obrazu dokumentu (model z wejściem wizyjnym) albo None."""
    client = _gpt_client()
    url = f"data:{mime or 'image/jpeg'};base64,{base64.b64encode(bajty).decode('ascii')}"
    try:
        resp = await asyncio.wait_for(
            client.chat.completions.create(
                model=config.GPT_MODEL,
                messages=[{"role": "user", "content": [
                    {"type": "text", "text": (
                        "Przepisz dosłownie tekst widoczny na tym obrazie dokumentu: "
                        "kwoty z walutą, daty, numery, słowa typu paid/due/zapłacono. "
                        "Bez komentarza, najwyżej 1500 znaków.")},
                    {"type": "image_url", "image_url": {"url": url}}]}],
                temperature=0),
            timeout=config.INVOICE_AI_OPERATION_TIMEOUT_SECONDS)
        tekst = (resp.choices[0].message.content or "").strip()
        return tekst[:1500] or None
    except Exception:
        logger.warning("read_invoice_source: opis obrazu niedostępny")
        return None


def _utnij_jawnie(tekst, limit):
    tekst = tekst or ""
    if len(tekst) <= limit:
        return tekst
    return tekst[:limit] + f"\n[… ucięto {len(tekst) - limit} znaków]"


async def read_invoice_source(ctx, invoice_id):
    """28c: CAŁE źródło jednej faktury — zestawienie dowodów zapłaty i należności,
    dane z bazy, treść maila z Gmaila i KAŻDY załącznik tej wiadomości (PDF jako
    tekst, obraz jako opis). Do 10.11 wystarczał archiwalny PDF faktury, więc
    przy #439 agent widział tylko „Amount due”, a receipt i „Paid on November 8”
    z treści maila były poza zasięgiem. Archiwum jest już tylko zapasem, gdy
    Gmail jest niedostępny — z jawnym zdaniem, że źródło jest niepełne."""
    try:
        inv = await db.get_invoice_by_id(int(invoice_id))
    except (TypeError, ValueError):
        return "Podaj prawidłowy numer faktury z listy, np. #9."
    if not inv:
        return (await _numer_z_poczty(invoice_id)          # B6
                or f"Nie ma faktury #{invoice_id} w bazie.")

    naglowek = f"Invoice #{inv['id']}"
    metadane = "DB metadata:\n" + "\n".join(_invoice_metadata_lines(inv))

    wiadomosc, niedostepny = None, None
    source_id = _invoice_gmail_source_id(inv)
    alias = gmail_tool._resolve_alias(inv.get("account"))
    if not source_id:
        niedostepny = "Email source: unavailable (message ID not recorded)."
    elif not alias:
        niedostepny = "Email source: unavailable (account not supported)."
    else:
        try:
            wiadomosc = await asyncio.to_thread(
                _read_invoice_message_sync, alias, source_id)
        except Exception:
            logger.exception("read_invoice_source: błąd Gmail faktury %s", inv["id"])
            niedostepny = "Email source: unavailable."

    if wiadomosc is not None:
        zal = wiadomosc.get("zalaczniki") or []
        for z in zal:
            if z.get("rodzaj") == "obraz":
                z["tekst"] = await _opis_obrazu(z.get("bajty"), z.get("mime")) or ""
        body = wiadomosc.get("body") or ""
        zrodla = [("treść maila", body)] + [
            (z.get("plik") or f"załącznik {k}", z.get("tekst"))
            for k, z in enumerate(zal, 1)]
        sekcje = [naglowek, _zestawienie_dowodow(zrodla, inv), metadane,
                  "Email source (Gmail):\n"
                  f"From: {wiadomosc.get('from') or ''}\n"
                  f"Subject: {wiadomosc.get('subject') or ''}\n"
                  f"Date: {wiadomosc.get('date') or ''}\n"
                  f"Body: {_utnij_jawnie(body, MAIL_BODY_LIMIT)}",
                  f"Załączniki w wiadomości: {len(zal) if zal else 'brak'}"]
        for k, z in enumerate(zal, 1):
            nazwa = z.get("plik") or f"załącznik {k}"
            if z.get("rodzaj") == "obraz":
                tresc = (f"(obraz — tekst odczytany przez model)\n{z['tekst']}"
                         if z.get("tekst") else "(obraz — tekstu nie udało się odczytać)")
            else:
                tresc = (_utnij_jawnie(z.get("tekst"), ZALACZNIK_TEKST_LIMIT)
                         if z.get("tekst") else "(brak tekstu / skan)")
            sekcje.append(f"[Załącznik {k}/{len(zal)}: {nazwa}]\n{tresc}")
        return "\n\n".join(sekcje)

    # ZAPAS: Gmail niedostępny — tylko to, co leży w archiwum.
    zrodla, archiwum = [], []
    for etykieta, sciezka in (("PDF source (local PDF)", inv.get("archive_path")),
                              ("Receipt source (local file)", inv.get("receipt_file"))):
        if not sciezka:
            continue
        bezpieczna = _resolve_invoice_archive_path(sciezka)
        if bezpieczna is None:
            archiwum.append(f"{etykieta}: unavailable (unsafe archive path).")
            continue
        if not bezpieczna.is_file():
            archiwum.append(f"{etykieta}: unavailable (archive file missing).")
            continue
        tekst = ""
        if bezpieczna.suffix.lower() == ".pdf":
            try:
                tekst = await asyncio.to_thread(_read_invoice_pdf_path, bezpieczna)
            except Exception:
                logger.exception(
                    "read_invoice_source: błąd lokalnego pliku faktury %s", inv["id"])
        if tekst:
            zrodla.append((Path(sciezka).name, tekst))
            archiwum.append(f"{etykieta}:\n" + tekst[:INVOICE_SOURCE_PDF_TEXT_LIMIT])
        else:
            archiwum.append(f"{etykieta}: unavailable or empty.")
    sekcje = [naglowek]
    if zrodla:
        sekcje.append(_zestawienie_dowodow(zrodla, inv))
    sekcje += [metadane, niedostepny,
               "ŹRÓDŁO NIEPEŁNE: Gmail niedostępny — pokazuję tylko zarchiwizowane "
               "pliki; treść maila i pozostałe załączniki NIE zostały odczytane.",
               *archiwum]
    if not zrodla:
        sekcje.append(
            "Źródłowy PDF/mail niedostępny. Dostępne są tylko zapisane dane faktury.")
    return "\n\n".join(sekcje)


async def scan_invoices_now(ctx):
    owner = config.OWNER_CHAT_ID if hasattr(config, "OWNER_CHAT_ID") else None
    text = await scan_invoices(bot=None, owner_chat_id=owner or ctx.get("chat_id"))
    return text


# ----------------------------- rejestracja -----------------------------

register(Tool(
    "mark_invoice_paid",
    "Oznacz fakturę jako ZAPŁACONĄ. query = fragment nadawcy lub tematu (np. 'prąd', "
    "'orange', 'seohost', 'bilet'). Kasuje powiązane przypomnienie. Użyj przy KAŻDEJ "
    "formie potwierdzenia zapłaty — pierwszoosobowej ('zapłaciłem za X', 'opłaciłem "
    "fakturę Y') i BEZOSOBOWEJ, która na produkcji pada częściej: 'zapłacone bilet', "
    "'bilet Bydgoszcz Główna zapłacony', 'X opłacony', 'uregulowane'. Gdy complete_task "
    "dotyczy powiązanego invoice reminderu, atomowo oznacza fakturę jako zapłaconą "
    "i zamyka reminder. Gdy pasuje kilka "
    "faktur, wywołaj mimo to — narzędzie samo poprosi o doprecyzowanie. A gdy "
    "użytkownik chce zamknąć KILKA naraz („wszystkie faktury zapłacone”, „obydwie”, "
    "„obie”, „oba”) — wywołaj mark_invoice_paid RAZ; narzędzie pokaże wtedy listę "
    "i poprosi o potwierdzenie, a zmiana nastąpi dopiero po nim. Gdy dynamiczny kontekst "
    "wskazuje AKTYWNE POTWIERDZENIE FAKTUR, pending_action='confirm' zatwierdza ten pending, "
    "a pending_action='cancel' go anuluje. Przy wiadomości złożonej wywołaj ten tool "
    "z jawnym pending_action razem z pozostałymi potrzebnymi toolami. Bez pending_action "
    "prefiks wiadomości 'tak'/'nie' NIE rozstrzyga pending. Gdy to odpowiedź na wcześniejsze "
    "pytanie „którą?”, podaj TO SAMO query z poprzedniej tury (nie puste i nie „#7”). "
    "JEDNO wywołanie wystarczy na wszystkie — NIE powtarzaj go osobno dla każdej "
    "faktury, bo drugie wywołanie nie znajdzie już nic i odpowie „Nie znalazłem”.",
    {"type": "object", "properties": {
        "query": {"type": "string", "description": "Fragment nadawcy/tematu faktury"},
        "pending_action": {
            "type": "string",
            "enum": ["confirm", "cancel"],
            "description": "Jawne zatwierdzenie lub anulowanie aktywnego pending faktur",
        }}},
    mark_invoice_paid, final=True,
))

register(Tool(
    "list_unpaid_invoices",
    "Pokaż listę JUŻ ZAPISANYCH niezapłaconych faktur (do zapłaty) z kwotami i terminami. "
    "To tylko ODCZYT z bazy, NIE skanuje poczty. Użyj gdy użytkownik mówi: 'jakie mam "
    "faktury do zapłaty', 'pokaż niezapłacone faktury', 'co mam do zapłaty', 'lista "
    "faktur'. NIE używaj przy słowach 'sprawdź'/'przeskanuj' — wtedy użyj scan_invoices_now.",
    {"type": "object", "properties": {}, "required": []},
    list_unpaid_invoices, final=False,
))

register(Tool(
    "list_review_invoices",
    "Pokaż osobną listę zapisanych faktur wymagających weryfikacji "
    "(status needs_review). To tylko ODCZYT z bazy: nie skanuje poczty, nie tworzy "
    "przypomnień i nie zmienia statusów. Użyj, gdy użytkownik pyta o faktury "
    "niejednoznaczne, niepewne albo wymagające sprawdzenia.",
    {"type": "object", "properties": {}, "required": []},
    list_review_invoices, final=False,
))

register(Tool(
    "invalidate_invoice_reminder",
    "Anuluj BŁĘDNE przypomnienie do konkretnej faktury bez oznaczania jej jako "
    "zapłaconej. Użyj, gdy użytkownik mówi, że faktura nie jest do zapłaty, reminder "
    "jest błędny albo chce anulować przypomnienie do faktury. Wymaga invoice_id z "
    "listy, np. 9 dla '#9'. Operacja ustawia status faktury na not_payable i atomowo "
    "zamyka powiązany reminder. NIE używaj, gdy użytkownik potwierdza zapłatę — wtedy "
    "użyj mark_invoice_paid.",
    {"type": "object", "properties": {
        "invoice_id": {
            "type": "integer",
            "description": "Numer faktury z listy, np. 9 dla '#9'",
        }}, "required": ["invoice_id"]},
    invalidate_invoice_reminder, final=True,
))

register(Tool(
    "read_invoice_source",
    "Odczytaj zapisane dane oraz dokładne dostępne źródło konkretnej faktury po "
    "invoice_id. Korzysta z lokalnego archiwalnego PDF, a gdy PDF jest niedostępny "
    "lub pusty — z dokładnie powiązanego maila na koncie zapisanym przy fakturze. "
    "To narzędzie tylko do odczytu: nie zmienia faktury ani przypomnienia.",
    {"type": "object", "properties": {
        "invoice_id": {"type": "integer", "minimum": 1}},
        "required": ["invoice_id"], "additionalProperties": False},
    read_invoice_source, final=False,
))

register(Tool(
    "read_invoice_email",
    "Pokaż TREŚĆ MAILA konkretnej faktury z listy. Podaj invoice_id = numer z listy "
    "niezapłaconych (np. 9 przy '#9'). Otwiera dokładnie ten mail (po zapisanym id "
    "wiadomości), więc NIE myli faktur o tym samym temacie. UŻYJ ZAWSZE gdy użytkownik "
    "pyta o szczegóły/treść maila konkretnej faktury: 'pokaż treść maila faktury #9', "
    "'szczegóły #7', 'co jest w mailu do tej faktury', 'sprawdź treść maila numer 9'. "
    "NIE używaj do tego read_email ani search_emails — one szukają po temacie i trafiają "
    "w niewłaściwą fakturę, gdy kilka maili ma ten sam temat.",
    {"type": "object", "properties": {
        "invoice_id": {"type": "integer",
                       "description": "Numer faktury z listy (np. 9 dla '#9')"}},
        "required": ["invoice_id"]},
    read_invoice_email, final=False,
))

register(Tool(
    "scan_invoices_now",
    "Przeskanuj pocztę w poszukiwaniu NOWYCH faktur OD RAZU (ręcznie, nie czekając na "
    "18:00). Czyta maile i PDF z załączników, wykrywa faktury, archiwizuje do folderów, "
    "tworzy przypomnienia. UŻYJ ZAWSZE gdy użytkownik mówi: 'sprawdź faktury', 'sprawdź "
    "faktury teraz', 'sprawdź nowe faktury', 'przeskanuj faktury', 'uruchom skan faktur', "
    "'czy są nowe faktury', 'zobacz czy przyszły faktury'. To jest aktywne SKANOWANIE "
    "poczty, a nie pokazywanie listy już zapisanych — gdy pada słowo 'sprawdź'/'przeskanuj' "
    "wybierz TO narzędzie, nie list_unpaid_invoices.",
    {"type": "object", "properties": {}, "required": []},
    scan_invoices_now, final=False,
))
