"""Sprawy z terminem z maila i faktury (S1, decyzja c, 20.11.2026).

NIE są przypomnieniami: dotąd `ensure_mail_reminder` / `ensure_invoice_reminder`
zakładały zadanie nękane co 15 min bez limitu (M19 Tide: 24 wiadomości
20.11). Teraz sprawa dostaje:
- wpis „📌 Terminy” w briefie (dzienny: termin jutro; tygodniowy: w tygodniu)
  — faktury dalej w sekcji 💰, która już pokazuje numer, dostawcę i termin;
- JEDNĄ wiadomość dzień przed terminem o 08:00 (decyzja 4), z numerem
  i źródłem; id tej wiadomości trafia do rejestru wysyłek, więc odpowiedź
  „zapłacone” na nią trafia w fakturę.

Moduł NIE importuje `openai` ani `llm` (jak brief) — importuje go `bot.py`
i `tools/brief.py`. Płatność automatyczna (B4, Direct Debit) wiadomości nie
dostaje — alert już powiedział, że przypomnienia o zapłacie nie będzie."""
import logging
from datetime import date, datetime, timezone
from email.utils import parseaddr

import config
import database as db
import polityka

logger = logging.getLogger(__name__)


def _nadawca(from_addr):
    nazwa, email = parseaddr(from_addr or "")
    return (nazwa or email or "(nieznany)").strip()


def _data(wartosc):
    try:
        return date.fromisoformat(str(wartosc)[:10]) if wartosc else None
    except ValueError:
        return None


def _z_iso(wartosc):
    try:
        d = datetime.fromisoformat(wartosc) if wartosc else None
    except ValueError:
        return None
    if d is not None and d.tzinfo is None:
        d = d.replace(tzinfo=timezone.utc)
    return d


def wiersz_maila(w):
    """„M19 · Tide · do 23.11” — wpis briefu i nagłówek wiadomości."""
    termin = _data(w.get("termin"))
    kiedy = f"do {termin:%d.%m}" if termin else "bez daty"
    return f"M{w['id']} · {_nadawca(w.get('from_addr'))} · {kiedy}"


def wiersz_faktury(inv):
    from . import invoices as faktury_tool       # leniwie: invoices ciągnie Gmail
    nazwa = faktury_tool._nazwa_faktury(
        inv.get("supplier_name"), inv.get("from_addr"), inv.get("subject"))
    termin = _data(inv.get("due_date"))
    czesci = [f"faktura #{inv['id']}", nazwa]
    if inv.get("amount") is not None:
        czesci.append(f"{inv['amount']} {inv.get('currency') or ''}".strip())
    czesci.append(f"do {termin:%d.%m}" if termin else "bez terminu")
    return " · ".join(czesci)


def _kiedy(termin, teraz):
    dzis = polityka.lokalnie(teraz).date()
    return "Dziś" if termin <= dzis else "Jutro"


def tekst_maila(w, teraz):
    termin = _data(w["termin"])
    opis = f"„{w.get('subject') or ''}”"
    if w.get("streszczenie"):
        opis += f" — {w['streszczenie']}"
    return (f"📌 {_kiedy(termin, teraz)} termin: {wiersz_maila(w)}\n{opis}\n"
            f"Napisz „M{w['id']} załatwione”, gdy zrobione.")


def historia_maila(w, teraz):
    """Do historii rozmowy BEZ treści maila (zasada 25-4)."""
    termin = _data(w["termin"])
    return (f"wiadomość o terminie: {_kiedy(termin, teraz).lower()} termin "
            f"{wiersz_maila(w)} („{w.get('subject') or ''}”, skrzynka {w.get('account')}).")


def tekst_faktury(inv, teraz):
    termin = _data(inv["due_date"])
    return (f"📌 {_kiedy(termin, teraz)} termin płatności: {wiersz_faktury(inv)}\n"
            f"Napisz „zapłacone #{inv['id']}” (albo odpowiedz „zapłacone” na tę "
            "wiadomość), gdy zapłacone.")


async def _juz_przekazany(obiekt):
    return (await db.czy_wyslano("termin", obiekt)
            or await db.czy_wyslano("termin_w_zbiorczej", obiekt))


async def do_wyslania(teraz=None):
    """[(obiekt, tekst, tekst_do_historii)] — wiadomości o terminie, których
    pora przyszła i które jeszcze nie wyszły. Cisza nocna, okno D−1 08:00 …
    koniec dnia terminu i „alert już był w tym oknie” — `polityka.termin_do_wyslania`."""
    teraz = teraz or datetime.now(timezone.utc)
    wynik = []
    for w in await db.get_terminy_maili():
        if w.get("platnosc_auto"):
            continue
        termin = _data(w["termin"])
        obiekt = f"M{w['id']}"
        if not polityka.termin_do_wyslania(termin, teraz,
                                           znane_od=_z_iso(w.get("notified_at"))):
            continue
        if await _juz_przekazany(obiekt):
            continue
        wynik.append((obiekt, tekst_maila(w, teraz), historia_maila(w, teraz)))
    for inv in await db.get_faktury_z_terminem():
        termin = _data(inv["due_date"])
        obiekt = f"faktura:{inv['id']}"
        if not polityka.termin_do_wyslania(termin, teraz,
                                           znane_od=_z_iso(inv.get("created_at"))):
            continue
        if await _juz_przekazany(obiekt):
            continue
        wynik.append((obiekt, tekst_faktury(inv, teraz),
                      f"wiadomość o terminie płatności: {wiersz_faktury(inv)}."))
    return wynik


async def wiersze_briefu(d_od, d_do):
    """Sekcja „📌 Terminy” briefu: sprawy z maila z terminem w [d_od, d_do]."""
    try:
        wiersze_m = await db.get_terminy_maili()
    except Exception:
        logger.exception("BRIEF: nie odczytano terminów z maili")
        return []
    wiersze = []
    for w in wiersze_m:
        termin = _data(w["termin"])
        if termin and d_od <= termin <= d_do:
            dopisek = " (pobranie automatyczne)" if w.get("platnosc_auto") else ""
            wiersze.append(f"  {wiersz_maila(w)}{dopisek} → „M{w['id']} załatwione”")
    return wiersze
