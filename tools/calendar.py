"""Google Calendar: JEDNOLITY przepływ projekt → potwierdzenie.

ZADANIE 24b (10.10.2026, port z `C:\\agent_szablon`, tag szablon-v1.2.1-usuwanie).
Dotąd `add_event` / `update_event` / `delete_event` zapisywały do kalendarza OD RAZU,
więc każda pomyłka modelu lądowała w cudzym kalendarzu bez pytania, a usunięcia nie
dało się cofnąć. Teraz każda operacja ma dwa kroki:

  draft_event / draft_move / draft_delete  →  POKAZUJĄ projekt, nie zapisują
  save_pending_event                       →  jedyne miejsce, które zapisuje

Słowo potwierdzenia zależy od typu projektu: dodanie i przesunięcie potwierdza
„zapisz”, usunięcie — „usuń”. Narzędzie odmawia przy złym słowie, niezależnie od
modelu (`_zla_intencja`), bo pomyłka w jedną stronę kasuje cudze wydarzenie,
a w drugą zapisuje coś, czego użytkownik nie chciał.

Do tego dwa narzędzia czytające: `list_events` (nasze, z zakresem start/end
z zadania 23 — NIE wersja szablonu) i `find_event`.

GPT (router w llm.py) zamienia daty względne ('jutro o 15') na ISO 8601 z offsetem,
więc tutaj dostajemy gotowe timestampy — nie parsujemy tekstu (tak jak w tasks.py).

Identyfikacja wydarzeń przy usuwaniu/przesuwaniu jest po fragmencie tytułu w oknie
czasowym (rozmyte dopasowanie, jak _resolve/_pick_list w tasks.py):
  - jedno trafienie  → projekt na nim,
  - kilka trafień    → pokazujemy listę z numerami i prosimy o wskazanie,
  - brak             → mówimy wprost; gdy to przypomnienie agenta, nazywamy je.
"""
import asyncio
import difflib
import logging
import re
import unicodedata
from datetime import datetime, time, timedelta
from time import monotonic as _mono

from googleapiclient.discovery import build

import config
import database as db
from .base import Tool, register
from ._google_token import load_google_credentials
from .tasks import _reanchor_iso

logger = logging.getLogger(__name__)


def _err(op, e):
    """Błąd do logu + czytelny komunikat. invalid_grant dostaje jednoznaczną treść,
    żeby model nie zmyślał przyczyny (jak przy Gmailu)."""
    logger.exception("calendar %s", op)
    if "invalid_grant" in str(e).lower():
        return ("BRAK DOSTĘPU do kalendarza Google — token wygasł lub został cofnięty. "
                "Wymagana ponowna autoryzacja na serwerze (google_auth.py przez tunel "
                "SSH). Przekaż to użytkownikowi dosłownie — nie podawaj innych przyczyn.")
    return "Nie udało się wykonać operacji w Kalendarzu Google."


def _safe(op):
    """Dekorator: żaden handler kalendarza nie wyrzuca surowego wyjątku do routera."""
    def deco(fn):
        async def wrapper(ctx, *a, **kw):
            try:
                return await fn(ctx, *a, **kw)
            except Exception as e:
                return _err(op, e)
        return wrapper
    return deco

# --- Stałe ---
TOKEN_PATH = config.CALENDAR_TOKEN_PATH
SCOPES = ["https://www.googleapis.com/auth/calendar"]
CALENDAR_ID = "primary"               # główny kalendarz konta private
DEFAULT_DURATION_MIN = 60             # gdy nie podano końca wydarzenia
SEARCH_WINDOW_DAYS = 30              # jak daleko w przód szukać przy usuń/przesuń

# ZADANIE 23. Dotąd list_events miało tylko scope today/tomorrow/week i day,
# czyli maksymalne okno 7 dni. Pytanie „co mam w kalendarzu w październiku"
# (incydent 10.10.2026 15:24) model obsłużył najszerszym, co istniało —
# scope='week' — i użytkownik dostał „📅 Najbliższe 7 dni: brak wydarzeń",
# co odczytał jako „nic w październiku". Stąd jawny zakres start/end.
MAX_RANGE_DAYS = 62                  # ~2 miesiące: szerzej każe podać miesiąc
RANGE_LIMIT = 50                     # wydarzeń przy zakresie (scope/day: 20)

# ----------------------------- usługa Google -----------------------------

def _service():
    """Buduje klienta Calendar; sam odświeża access token z refresh tokenu."""
    creds = load_google_credentials(TOKEN_PATH, SCOPES)
    return build("calendar", "v3", credentials=creds, cache_discovery=False)


# ----------------------------- pomocnicze -----------------------------

def _to_local(iso_str):
    """ISO (z 'Z' lub offsetem) → datetime w strefie agenta."""
    dt = datetime.fromisoformat(iso_str.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=config.TIMEZONE)
    return dt.astimezone(config.TIMEZONE)


def _ensure_offset(iso_str):
    """ISO od modelu → ta sama data i godzina ZEGAROWA w config.TIMEZONE.

    Offset od modelu idzie do kosza — ta sama funkcja co w add_task
    (`tasks._reanchor_iso`). Incydent 24.10.2026 (BST): „mam dentystę we wtorek
    o 10” → model dał 2026-10-27T10:00:00+01:00, a 27.10 jest już GMT, więc wpis
    wypadł o 09:00. Wynik w strefie agenta (nie w UTC), żeby ponowne
    przekotwiczenie — np. przez snooze_task w draft_move — było bez zmian."""
    utc = _reanchor_iso(iso_str)
    if utc is None:
        raise ValueError(f"nieprawidłowy termin: {iso_str!r}")
    return datetime.fromisoformat(utc).astimezone(config.TIMEZONE).isoformat()


def _fmt_event(idx, ev, z_id=False):
    """Czytelna linia wydarzenia. z_id=True dokłada eventId — potrzebny tam, gdzie
    użytkownik może wskazać jedno z kilku trafień, a model musi je nazwać."""
    start = ev["start"].get("dateTime") or ev["start"].get("date")
    title = ev.get("summary", "(bez tytułu)")
    if "T" in (start or ""):                       # wydarzenie z godziną
        local = _to_local(start)
        when = local.strftime("%d.%m %H:%M")
    else:                                          # całodniowe (sama data)
        when = datetime.fromisoformat(start).strftime("%d.%m") + " (cały dzień)"
    line = f"#{idx} {title}  🕒 {when}"
    loc = ev.get("location")
    if loc:
        line += f"  📍 {loc}"
    if z_id:
        line += f"  (id: {ev.get('id')})"
    return line


def _day_bounds(d):
    """Początek i koniec dnia (lokalnie) jako ISO z offsetem."""
    start = datetime.combine(d, time(0, 0, 0), tzinfo=config.TIMEZONE)
    end = datetime.combine(d, time(23, 59, 59), tzinfo=config.TIMEZONE)
    return start.isoformat(), end.isoformat()


# ----------------------------- dopasowanie z odmianą -----------------------------
# Smoke 24b 24.10.2026: „przesuń dentystę na 11” → query „dentystę” → BRAK WYNIKÓW,
# bo filtr `q` Google szuka dosłownego słowa, a wydarzenie nazywa się „dentysta”.
# Dlatego przy podanym query pobieramy okno BEZ `q` i dopasowujemy lokalnie:
# słowo z zapytania pasuje, gdy ma ten sam rdzeń (obcięta końcówka przy słowach
# ≥4 litery) albo SequenceMatcher rdzeni ≥ 0.8. Końcówki po zdjęciu ogonków
# (ę→e, ą→a, ów→ow), od najdłuższej.
_KONCOWKI = ("owi", "ach", "ie", "em", "ow", "e", "a", "y", "u")
_PROG_SLOWA = 0.8
_LIMIT_OKNA = 250                    # ile wydarzeń z okna przejrzeć przy szukaniu


def _plain_kal(tekst):
    """Małe litery, bez ogonków (także „ł”, którego NFKD nie rozkłada), same słowa."""
    t = (tekst or "").lower().replace("ł", "l")
    t = "".join(c for c in unicodedata.normalize("NFKD", t)
                if not unicodedata.combining(c))
    return re.sub(r"[^a-z0-9]+", " ", t).strip()


def _rdzen(slowo):
    if len(slowo) >= 4:
        for k in _KONCOWKI:
            if slowo.endswith(k) and len(slowo) - len(k) >= 3:
                return slowo[:-len(k)]
    return slowo


def _slowo_pasuje(z_zapytania, z_tytulu):
    # Fragment słowa („kowal” → „Kowalskim”) — tak jak dawny filtr q Google.
    if len(z_zapytania) >= 4 and z_tytulu.startswith(z_zapytania):
        return True
    a, b = _rdzen(z_zapytania), _rdzen(z_tytulu)
    return a == b or difflib.SequenceMatcher(None, a, b).ratio() >= _PROG_SLOWA


def _pasuje(query, tekst):
    """Każde słowo zapytania (≥3 znaki; krótsze to przyimki) ma odpowiednik w tekście."""
    slowa_q = _plain_kal(query).split()
    znaczace = [w for w in slowa_q if len(w) >= 3] or slowa_q
    slowa_t = _plain_kal(tekst).split()
    return bool(znaczace) and all(
        any(_slowo_pasuje(q, t) for t in slowa_t) for q in znaczace)


def _find_events(svc, query=None, time_min=None, time_max=None, limit=10):
    """Lista wydarzeń w oknie czasowym; opcjonalnie filtr po fragmencie tytułu
    (lokalnie, z tolerancją odmiany — patrz _pasuje)."""
    if time_min is None:
        time_min = datetime.now(config.TIMEZONE).isoformat()
    if time_max is None:
        time_max = (datetime.now(config.TIMEZONE)
                    + timedelta(days=SEARCH_WINDOW_DAYS)).isoformat()
    params = {
        "calendarId": CALENDAR_ID,
        "timeMin": time_min,
        "timeMax": time_max,
        "singleEvents": True,
        "orderBy": "startTime",
        "maxResults": _LIMIT_OKNA if query else limit,
    }
    items = svc.events().list(**params).execute().get("items", [])
    if query:
        items = [ev for ev in items
                 if _pasuje(query, f"{ev.get('summary') or ''} {ev.get('location') or ''}")]
    return items[:limit]


def _list_events_sync(time_min, time_max, limit=20):
    svc = _service()
    return _find_events(
        svc, time_min=time_min, time_max=time_max, limit=limit)


@_safe("list_events")
async def list_events(ctx, scope="today", day=None, start=None, end=None):
    """Pokazuje wydarzenia. scope='today'/'tomorrow'/'week', day='YYYY-MM-DD'
    albo ZAKRES start/end='YYYY-MM-DD' (np. cały miesiąc)."""
    tz = config.TIMEZONE
    now = datetime.now(tz)
    limit = 20

    if start or end:
        # Zakres wymaga OBU końców. Domyślanie brakującego byłoby zgadywaniem
        # intencji („od 1 października" — do kiedy? do końca miesiąca? roku?).
        if not (start and end):
            return ("Podaj oba końce zakresu, np. start=2026-10-01 "
                    "i end=2026-10-31.")
        try:
            d_od = datetime.fromisoformat(str(start)).date()
            d_do = datetime.fromisoformat(str(end)).date()
        except (ValueError, TypeError):
            return "Zakres podaj w formacie RRRR-MM-DD, np. 2026-10-01."
        if d_do < d_od:
            d_od, d_do = d_do, d_od
        dni = (d_do - d_od).days + 1
        if dni > MAX_RANGE_DAYS:
            # Odmowa PRZED wywołaniem Google: szeroki zakres to i tak lista,
            # której nikt nie przeczyta, a zapytanie kosztuje i bywa ucięte.
            return (f"Zakres {d_od.strftime('%d.%m.%Y')}–{d_do.strftime('%d.%m.%Y')} "
                    f"to {dni} dni — za szeroko, żeby to miało sens w jednej "
                    f"odpowiedzi. Podaj konkretny miesiąc, np. start=2026-10-01, "
                    f"end=2026-10-31.")
        tmin = _day_bounds(d_od)[0]
        tmax = _day_bounds(d_do)[1]
        label = f"{d_od.strftime('%d.%m')}–{d_do.strftime('%d.%m')}"
        limit = RANGE_LIMIT
    elif day:
        try:
            d = datetime.fromisoformat(day).date()
        except ValueError:
            d = now.date()
        tmin, tmax = _day_bounds(d)
        label = d.strftime("%d.%m")
    elif scope == "tomorrow":
        d = (now + timedelta(days=1)).date()
        tmin, tmax = _day_bounds(d)
        label = "Jutro"
    elif scope == "week":
        tmin = now.isoformat()
        tmax = (now + timedelta(days=7)).isoformat()
        label = "Najbliższe 7 dni"
    else:                                          # today
        tmin, tmax = _day_bounds(now.date())
        label = "Dziś"

    events = await asyncio.to_thread(_list_events_sync, tmin, tmax, limit)
    if not events:
        return f"📅 {label}: brak wydarzeń."
    lines = [_fmt_event(i + 1, ev) for i, ev in enumerate(events)]
    out = f"📅 {label}:\n" + "\n".join(lines)
    # Ucięcie mówimy wprost. Milcząca lista 50 z 80 wydarzeń to ten sam błąd,
    # co odpowiedź o 7 dniach na pytanie o miesiąc: użytkownik nie wie, że
    # widzi fragment.
    if len(events) >= limit:
        out += f"\n(pokazuję pierwsze {limit} — zakres może mieć więcej)"
    return out


def _kiedy(iso_str):
    return _to_local(iso_str).strftime("%d.%m %H:%M")


def _granice_dnia(day):
    """day='YYYY-MM-DD' → granice dnia; nieparsowalne albo brak → (None, None)."""
    if not day:
        return None, None
    try:
        return _day_bounds(datetime.fromisoformat(day).date())
    except ValueError:
        return None, None


# ----------------------------- projekt wydarzenia -----------------------------
# ZADANIE 24b (port z C:\agent_szablon, tag szablon-v1.2.1-usuwanie): JEDNOLITY
# przepływ projekt → potwierdzenie dla WSZYSTKICH operacji kalendarza. add_event /
# update_event / delete_event zapisywały od razu, więc każda pomyłka modelu lądowała
# w cudzym kalendarzu bez pytania; usunięcia nie da się cofnąć.
#
# Świadome granice (jak przy pending faktur w tools/invoices.py):
#   - wyłącznie pamięć procesu, ZERO zapisu do bazy; restart czyści (celowo),
#   - TTL 10 minut — po nim „zapisz” niczego nie zapisuje, tylko prosi o powtórzenie,
#   - JEDEN projekt naraz na czat: nowy nadpisuje poprzedni i mówi o tym wprost.
_PROJEKT_TTL_S = 600
_PROJEKTY_KAL = {}                           # chat_id -> (rodzaj, dane, znacznik)


def _zapamietaj_projekt(chat_id, rodzaj, dane):
    """Zwraca True, gdy nadpisał projekt, który jeszcze czekał."""
    bylo = _projekt(chat_id) is not None
    _PROJEKTY_KAL[chat_id] = (rodzaj, dane, _mono())
    return bylo


def _projekt(chat_id):
    """(rodzaj, dane) ważnego projektu albo None (wygasły = nieistniejący)."""
    zapis = _PROJEKTY_KAL.get(chat_id)
    if not zapis:
        return None
    rodzaj, dane, znacznik = zapis
    if _mono() - znacznik > _PROJEKT_TTL_S:
        return None
    return rodzaj, dane


def _byl_wygasly(chat_id):
    """Czy projekt leży w pamięci, ale przeterminowany — żeby odróżnić „nic nie
    dyktowałeś” od „dyktowałeś, ale 20 minut temu”."""
    zapis = _PROJEKTY_KAL.get(chat_id)
    return bool(zapis) and (_mono() - zapis[2] > _PROJEKT_TTL_S)


def _zapomnij_projekt(chat_id):
    _PROJEKTY_KAL.pop(chat_id, None)


def opis_projektu(chat_id):
    """Dla llm.py: krótki opis czekającego projektu albo None. Router wstrzykuje go
    do promptu, żeby model wiedział, że „zapisz” ma co zapisać."""
    zapis = _projekt(chat_id)
    if not zapis:
        return None
    _rodzaj, dane = zapis
    return f"{dane.get('title') or '(bez tytułu)'}, {_kiedy(dane['start'])}"


def rodzaj_projektu(chat_id):
    """Dla llm.py: „nowe” / „przesuniecie” / „usuniecie” albo None. Router dobiera
    po tym słowo potwierdzenia w prompcie i w skrócie deterministycznym."""
    zapis = _projekt(chat_id)
    return zapis[0] if zapis else None


def _podglad_nowego(dane, zastapiony):
    linia = (f"{dane['title']} | {_kiedy(dane['start'])}"
             f"–{_to_local(dane['end']).strftime('%H:%M')}")
    if dane.get("location"):
        linia += f" | 📍 {dane['location']}"
    tekst = f"📅 Projekt wydarzenia\n{linia}\n\nNapisz „zapisz” albo podaj poprawkę."
    return tekst + ("\n(zastąpiłem poprzedni projekt)" if zastapiony else "")


def _podglad_usuniecia(dane, zastapiony):
    linia = f"{dane['title']}  🕒 {_kiedy(dane['start'])}"
    if dane.get("location"):
        linia += f"  📍 {dane['location']}"
    # Inne słowo potwierdzenia niż przy zapisie — usunięcia nie da się cofnąć,
    # więc nie może paść przez pomyłkę na „zapisz” wypowiedziane do innego projektu.
    tekst = (f"🗑 Projekt usunięcia\n{linia}\n\n"
             f"Napisz „usuń”, żeby potwierdzić — usunięcia nie da się cofnąć.")
    return tekst + ("\n(zastąpiłem poprzedni projekt)" if zastapiony else "")


def _podglad_przesuniecia(dane, zastapiony):
    tekst = (f"📅 Projekt przesunięcia\n{dane['title']}\n"
             f"z: {_kiedy(dane['stary_start'])} → na: {_kiedy(dane['start'])}\n\n"
             f"Napisz „zapisz” albo podaj poprawkę.")
    return tekst + ("\n(zastąpiłem poprzedni projekt)" if zastapiony else "")


@_safe("find_event")
async def find_event(ctx, query, day=None):
    """Szuka wydarzenia po fragmencie tytułu. final=False — model streszcza."""
    svc = await asyncio.to_thread(_service)
    tmin, tmax = _granice_dnia(day)
    wydarzenia = await asyncio.to_thread(_find_events, svc, query, tmin, tmax, 10)

    if not wydarzenia:
        # Najczęstsza przyczyna „nie ma takiego wydarzenia”: to wcale nie było
        # wydarzenie, tylko przypomnienie agenta. Mówimy to wprost i podajemy numer,
        # żeby użytkownik nie szukał w Google czegoś, co leży w bocie.
        rem = await db.find_open_reminder(ctx["chat_id"], query)
        if rem:
            return (f"BRAK WYDARZENIA „{query}” w kalendarzu, ale to jest "
                    f"przypomnienie agenta (#{rem[0]} {rem[1]}) — nie wydarzenie. "
                    f"Przełożenie: „#{rem[0]} przypomnij o GODZINA”; zamknięcie: "
                    f"„#{rem[0]} załatwione”.")
        return f"BRAK WYNIKÓW: nie znalazłem wydarzenia pasującego do „{query}”."

    return ("ZNALEZIONE WYDARZENIA:\n"
            + "\n".join(_fmt_event(i, ev, z_id=True)
                        for i, ev in enumerate(wydarzenia, 1)))


@_safe("draft_event")
async def draft_event(ctx, title, start, end=None, location=None):
    """Projekt NOWEGO wydarzenia. Nic nie zapisuje — zapis robi save_pending_event."""
    # Sprawdzenie dostępu, choć sam projekt go nie potrzebuje: lepiej powiedzieć
    # „brak dostępu” TERAZ niż pozwolić podyktować wydarzenie i odmówić przy „zapisz”.
    await asyncio.to_thread(_service)
    start_iso = _ensure_offset(start)
    if end:
        end_iso = _ensure_offset(end)
    else:
        end_iso = (datetime.fromisoformat(start_iso)
                   + timedelta(minutes=DEFAULT_DURATION_MIN)).isoformat()

    dane = {"title": title, "start": start_iso, "end": end_iso, "location": location}
    zastapiony = _zapamietaj_projekt(ctx["chat_id"], "nowe", dane)
    return _podglad_nowego(dane, zastapiony)


async def _trafienia(svc, id, query, day):
    """Wydarzenia pasujące do wskazania: po id (jedno) albo po fragmencie tytułu.

    Wspólne dla przesuwania i usuwania — obie operacje wskazują wydarzenie tak samo,
    a różnią się dopiero tym, co z nim robią."""
    if id:
        ev = await asyncio.to_thread(
            lambda: svc.events().get(calendarId=CALENDAR_ID, eventId=id).execute())
        return [ev] if ev else []
    tmin, tmax = _granice_dnia(day)
    return await asyncio.to_thread(_find_events, svc, query, tmin, tmax, 10)


@_safe("draft_move")
async def draft_move(ctx, new_start, id=None, query=None, day=None):
    """Projekt PRZESUNIĘCIA. Długość wydarzenia zostaje bez zmian."""
    svc = await asyncio.to_thread(_service)

    if not id and not query:
        return ("Nie wiem, które wydarzenie przesunąć — podaj nazwę "
                "(np. „przesuń dentystę na 16”).")
    trafienia = await _trafienia(svc, id, query, day)

    if not trafienia:
        # Model myli przypomnienia z wydarzeniami. Gdy nie ma wydarzenia, a JEST
        # przypomnienie o tej treści, robimy to, o co użytkownikowi chodziło:
        # przekładamy przypomnienie. To stan agenta, nie cudzy kalendarz, więc
        # nie wymaga potwierdzenia — ale mówimy wprost, co się stało.
        rem = await db.find_open_reminder(ctx["chat_id"], query)
        if rem:
            from .tasks import snooze_task
            out = await snooze_task(ctx, due_at=_ensure_offset(new_start), id=rem[0])
            return out + "\n(To przypomnienie agenta, nie wydarzenie z kalendarza.)"
        return f"BRAK WYNIKÓW: nie znalazłem wydarzenia pasującego do „{query}”."

    if len(trafienia) > 1:
        return ("Znalazłem kilka pasujących wydarzeń — które przesunąć? "
                "Doprecyzuj nazwę albo dzień:\n"
                + "\n".join(_fmt_event(i, ev, z_id=True)
                            for i, ev in enumerate(trafienia, 1)))

    ev = trafienia[0]
    stary_start = ev["start"].get("dateTime")
    stary_koniec = ev["end"].get("dateTime")
    start_iso = _ensure_offset(new_start)

    # Długość zostaje: „przesuń na 16” znaczy to samo spotkanie o innej porze,
    # a nie spotkanie skrócone do godziny.
    if stary_start and stary_koniec:
        dlugosc = (datetime.fromisoformat(stary_koniec)
                   - datetime.fromisoformat(stary_start))
    else:
        dlugosc = timedelta(minutes=DEFAULT_DURATION_MIN)
    koniec_iso = (datetime.fromisoformat(start_iso) + dlugosc).isoformat()

    dane = {"event_id": ev.get("id"), "title": ev.get("summary") or "(bez tytułu)",
            "start": start_iso, "end": koniec_iso,
            "stary_start": stary_start or start_iso}
    zastapiony = _zapamietaj_projekt(ctx["chat_id"], "przesuniecie", dane)
    return _podglad_przesuniecia(dane, zastapiony)


@_safe("draft_delete")
async def draft_delete(ctx, id=None, query=None, day=None):
    """Projekt USUNIĘCIA. Nic nie kasuje — kasuje save_pending_event po „usuń”."""
    svc = await asyncio.to_thread(_service)

    if not id and not query:
        return ("Nie wiem, które wydarzenie usunąć — podaj nazwę "
                "(np. „usuń dentystę z kalendarza”).")
    trafienia = await _trafienia(svc, id, query, day)

    if not trafienia:
        # Przy usuwaniu NIE robimy nic automatycznie na przypomnieniu — inaczej
        # „usuń dentystę” mogłoby zamknąć przypomnienie, którego użytkownik wcale
        # nie chciał ruszać. Mówimy, co to jest, i zostawiamy decyzję jemu.
        rem = await db.find_open_reminder(ctx["chat_id"], query)
        if rem:
            return (f"BRAK WYDARZENIA „{query}” w kalendarzu, ale to jest "
                    f"przypomnienie agenta (#{rem[0]} {rem[1]}) — nie wydarzenie. "
                    f"Zamknięcie: „#{rem[0]} załatwione”; odwołanie cyklu: "
                    f"„odwołaj {rem[1]}”.")
        return f"BRAK WYNIKÓW: nie znalazłem wydarzenia pasującego do „{query}”."

    if len(trafienia) > 1:
        return ("Znalazłem kilka pasujących wydarzeń — które usunąć? "
                "Doprecyzuj nazwę albo dzień:\n"
                + "\n".join(_fmt_event(i, ev, z_id=True)
                            for i, ev in enumerate(trafienia, 1)))

    ev = trafienia[0]
    start = ev["start"].get("dateTime") or ev["start"].get("date")
    dane = {"event_id": ev.get("id"), "title": ev.get("summary") or "(bez tytułu)",
            "start": start, "location": ev.get("location")}
    zastapiony = _zapamietaj_projekt(ctx["chat_id"], "usuniecie", dane)
    return _podglad_usuniecia(dane, zastapiony)


# Potwierdzenia rozróżniamy TUTAJ, a nie tylko w routerze: „zapisz” i „usuń” to dwie
# różne decyzje i pomyłka w jedną stronę kasuje cudze wydarzenie, a w drugą zapisuje
# coś, czego użytkownik nie chciał. Narzędzie ma odmówić niezależnie od modelu.
_POTWIERDZENIE_ZAPISU = re.compile(r"^(ok\s+|tak\s+)?(zapisz|zapisuj|save)$", re.I)
_POTWIERDZENIE_USUNIECIA = re.compile(r"^(ok\s+|tak\s+)?(usu[nń]|skasuj|delete)$", re.I)


def _intencja(text):
    """„zapis” / „usuniecie” / None — z gołego potwierdzenia w wiadomości."""
    t = re.sub(r"\s+", " ", re.sub(r"[^\w\s]", " ", (text or "").lower())).strip()
    if _POTWIERDZENIE_ZAPISU.match(t):
        return "zapis"
    if _POTWIERDZENIE_USUNIECIA.match(t):
        return "usuniecie"
    return None


def _zla_intencja(rodzaj, intencja):
    """Czy potwierdzenie NIE pasuje do typu czekającego projektu."""
    if rodzaj == "usuniecie":
        return intencja == "zapis"
    return intencja == "usuniecie"


def _wykonaj_usuniecie_sync(event_id):
    _service().events().delete(calendarId=CALENDAR_ID, eventId=event_id).execute()


def _wykonaj_dodanie_sync(body):
    _service().events().insert(calendarId=CALENDAR_ID, body=body).execute()


def _wykonaj_przesuniecie_sync(event_id, start_iso, koniec_iso, strefa):
    svc = _service()
    # Wydarzenie pobieramy PONOWNIE, zamiast trzymać jego kopię przez 10 minut —
    # inaczej zapis cofnąłby zmiany, które w międzyczasie zrobił ktoś inny.
    ev = svc.events().get(calendarId=CALENDAR_ID, eventId=event_id).execute()
    ev["start"] = {"dateTime": start_iso, "timeZone": strefa}
    ev["end"] = {"dateTime": koniec_iso, "timeZone": strefa}
    return svc.events().update(
        calendarId=CALENDAR_ID, eventId=event_id, body=ev).execute()


@_safe("save_pending_event")
async def save_pending_event(ctx):
    """WYKONUJE czekający projekt. Jedyne miejsce, które zapisuje do kalendarza."""
    chat_id = ctx["chat_id"]
    zapis = _projekt(chat_id)
    if not zapis:
        if _byl_wygasly(chat_id):
            _zapomnij_projekt(chat_id)
            return "Projekt wygasł (10 min) — podaj ponownie."
        return "Nie ma projektu do zapisania."

    rodzaj, dane = zapis

    # BEZPIECZNIK TYPU: „zapisz” nie wykonuje usunięcia, a „usuń” nie zapisuje.
    # Projekt zostaje nietknięty — użytkownik może potwierdzić właściwym słowem.
    intencja = _intencja(ctx.get("text", ""))
    if _zla_intencja(rodzaj, intencja):
        if rodzaj == "usuniecie":
            return ("To projekt usunięcia — potwierdź słowem „usuń” albo podaj "
                    "inne polecenie.")
        return ("To projekt zapisu — potwierdź słowem „zapisz” albo podaj "
                "inne polecenie.")

    strefa = config.TIMEZONE.key

    if rodzaj == "usuniecie":
        await asyncio.to_thread(_wykonaj_usuniecie_sync, dane["event_id"])
        _zapomnij_projekt(chat_id)      # dopiero po sukcesie: błąd zostawia projekt
        return (f"🗑 Usunięte z kalendarza: {dane['title']}  "
                f"🕒 {_kiedy(dane['start'])}")

    if rodzaj == "nowe":
        body = {
            "summary": dane["title"],
            "start": {"dateTime": dane["start"], "timeZone": strefa},
            "end": {"dateTime": dane["end"], "timeZone": strefa},
        }
        if dane.get("location"):
            body["location"] = dane["location"]
        await asyncio.to_thread(_wykonaj_dodanie_sync, body)
        _zapomnij_projekt(chat_id)      # dopiero po sukcesie: błąd zostawia projekt
        msg = f"📅 Dodane do kalendarza: {dane['title']}  🕒 {_kiedy(dane['start'])}"
        if dane.get("location"):
            msg += f"  📍 {dane['location']}"
        return msg

    zaktualizowane = await asyncio.to_thread(
        _wykonaj_przesuniecie_sync, dane["event_id"], dane["start"],
        dane["end"], strefa)
    _zapomnij_projekt(chat_id)
    tytul = (zaktualizowane or {}).get("summary") or dane["title"]
    return f"✏️ Przesunięte: {tytul}  🕒 {_kiedy(dane['start'])}"


# ----------------------------- rejestracja -----------------------------

register(Tool(
    "list_events",
    "Pokaż wydarzenia z kalendarza Google. scope='today' (dziś), 'tomorrow' (jutro), "
    "'week' (najbliższe 7 dni). Dla konkretnego dnia podaj day='YYYY-MM-DD'. "
    "Dla ZAKRESU — miesiąca, „od 1 do 15 listopada”, „w październiku” — podaj OBA "
    "końce: start='YYYY-MM-DD' i end='YYYY-MM-DD'. 'Co mam w kalendarzu w "
    "październiku' → start='2026-10-01', end='2026-10-31' (nie scope='week'! "
    "to by zawęziło pytanie do 7 dni). 'Co mam jutro w kalendarzu' → "
    "scope='tomorrow'. 'Jakie mam spotkania w piątek' → day=data. Zakres szerszy "
    "niż ~2 miesiące narzędzie odrzuci i poprosi o konkretny miesiąc. "
    "To wydarzenia z kalendarza, nie zadania (te pokazuje list_tasks).",
    {"type": "object", "properties": {
        "scope": {"type": "string", "enum": ["today", "tomorrow", "week"]},
        "day":   {"type": "string", "format": "date",
                  "description": "Konkretny dzień 'YYYY-MM-DD'"},
        "start": {"type": "string", "format": "date",
                  "description": "Początek zakresu 'YYYY-MM-DD' (razem z end)"},
        "end":   {"type": "string", "format": "date",
                  "description": "Koniec zakresu 'YYYY-MM-DD' (razem ze start)"}},
        "required": []},
    list_events,
))

register(Tool(
    "find_event",
    "Znajdź WYDARZENIE po fragmencie tytułu. Użyj na „kiedy mam dentystę”, "
    "„o której jest spotkanie z Kowalskim”, „czy mam coś w piątek o 15”. "
    "query = sam fragment nazwy („dentysta”, „Kowalski”), bez słów „kiedy” "
    "i „mam”. Opcjonalnie day='YYYY-MM-DD', gdy użytkownik wskazał dzień; bez "
    "tego szukamy w najbliższych 30 dniach. Gdy nic nie ma w kalendarzu, "
    "narzędzie sprawdzi, czy to przypomnienie agenta, i powie o tym wprost.",
    {"type": "object", "properties": {
        "query": {"type": "string", "description": "Fragment tytułu wydarzenia"},
        "day":   {"type": "string", "format": "date",
                  "description": "Dzień 'YYYY-MM-DD' (opcjonalnie)"}},
        "required": ["query"]},
    find_event,
    final=False,
))

register(Tool(
    "draft_event",
    "Przygotuj NOWE wydarzenie w kalendarzu — POKAZUJE projekt do zatwierdzenia, "
    "NIE ZAPISUJE. Użyj, gdy użytkownik mówi o czymś, co ODBĘDZIE SIĘ o "
    "konkretnej porze: „mam spotkanie z Kowalskim w czwartek o 10”, „wizyta "
    "u dentysty w piątek 15:30”, „wpisz do kalendarza montaż w środę o 8”, "
    "„dodaj do kalendarza…”. Użyj TAKŻE, gdy termin wynika z maila, który właśnie "
    "odczytałeś, albo z treści WKLEJONEJ przez użytkownika — wtedy w tej samej "
    "turze podaj dane i utwórz projekt. GRANICA: „PRZYPOMNIJ mi o czymś” → "
    "add_task, NIGDY draft_event — o wyborze decyduje czasownik, nie temat. "
    "start (i opcjonalnie end) podaj jako ISO 8601 z offsetem; bez end przyjmiemy "
    "60 minut. Zapisu dokonuje WYŁĄCZNIE save_pending_event po słowie „zapisz” — "
    "NIGDY nie wołaj go w tej samej turze co to narzędzie.",
    {"type": "object", "properties": {
        "title":    {"type": "string", "description": "Tytuł wydarzenia, np. 'dentysta'"},
        "start":    {"type": "string", "description": "Początek, ISO 8601 z offsetem"},
        "end":      {"type": "string", "description": "Koniec, ISO 8601 z offsetem (opcjonalnie)"},
        "location": {"type": "string", "description": "Miejsce (opcjonalnie)"}},
        "required": ["title", "start"]},
    draft_event,
))

register(Tool(
    "draft_move",
    "Przygotuj PRZESUNIĘCIE istniejącego wydarzenia — POKAZUJE projekt, NIE "
    "ZAPISUJE. Użyj na „przesuń dentystę na 16”, „przełóż spotkanie z Kowalskim "
    "na piątek 10”, „wizyta będzie o 14 zamiast 12”. Wskaż wydarzenie przez "
    "query (fragment tytułu) albo id z find_event. new_start = nowy początek, "
    "ISO 8601 z offsetem; długość wydarzenia zostaje bez zmian. GRANICA: "
    "PRZYPOMNIENIA agenta (#numery z bloku „Aktywne przypomnienia użytkownika”) "
    "przekłada WYŁĄCZNIE snooze_task — „#14 przypomnij o 15” to snooze_task, "
    "NIGDY draft_move. Zapisu dokonuje save_pending_event po słowie „zapisz”.",
    {"type": "object", "properties": {
        "new_start": {"type": "string", "description": "Nowy początek, ISO 8601 z offsetem"},
        "query":     {"type": "string", "description": "Fragment tytułu, np. 'dentysta'"},
        "id":        {"type": "string", "description": "Identyfikator wydarzenia z find_event"},
        "day":       {"type": "string", "format": "date",
                      "description": "Dzień 'YYYY-MM-DD' do zawężenia (opcjonalnie)"}},
        "required": ["new_start"]},
    draft_move,
))

register(Tool(
    "draft_delete",
    "Przygotuj USUNIĘCIE wydarzenia z kalendarza — POKAZUJE projekt, NIE KASUJE. "
    "Użyj na „usuń dentystę z kalendarza”, „skasuj spotkanie z Kowalskim”, "
    "„odwołaj wizytę w czwartek”. Wskaż wydarzenie przez query (fragment tytułu) "
    "albo id z find_event; opcjonalnie day='YYYY-MM-DD'. GRANICE — to narzędzie "
    "dotyczy WYŁĄCZNIE wydarzeń z kalendarza: „usuń X z listy” → remove_list_item; "
    "„usuń/odhacz #NUMER” z bloku aktywnych przypomnień → complete_task; „odwołaj "
    "codzienne przypomnienie o X” → cancel_recurring; faktury → mark_invoice_paid. "
    "Usunięcie wykonuje save_pending_event dopiero po słowie „usuń” — NIGDY w tej "
    "samej turze.",
    {"type": "object", "properties": {
        "query": {"type": "string", "description": "Fragment tytułu, np. 'dentysta'"},
        "id":    {"type": "string", "description": "Identyfikator wydarzenia z find_event"},
        "day":   {"type": "string", "format": "date",
                  "description": "Dzień 'YYYY-MM-DD' do zawężenia (opcjonalnie)"}},
        "required": []},
    draft_delete,
))

register(Tool(
    "save_pending_event",
    "WYKONAJ czekający projekt kalendarza — zapis (dodanie/przesunięcie) albo "
    "usunięcie. Wywołuj WYŁĄCZNIE na wyraźne potwierdzenie użytkownika: „zapisz”, "
    "„zapisuj”, „ok, zapisz”, „tak, zapisz” dla dodania i przesunięcia; „usuń”, "
    "„ok, usuń”, „tak, usuń” dla usunięcia. Słowo MUSI pasować do typu projektu — "
    "narzędzie odmówi, gdy „zapisz” pada na projekt usunięcia i odwrotnie. NIGDY "
    "po „wpisz do kalendarza”, „mam spotkanie”, „przesuń…”, „usuń…” — te tworzą "
    "projekt i wymagają osobnego potwierdzenia. UWAGA: „zapisz, że…” z treścią to "
    "notatka → save_note. Bez argumentów.",
    {"type": "object", "properties": {}, "required": []},
    save_pending_event,
))
