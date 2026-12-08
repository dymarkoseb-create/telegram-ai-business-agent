"""Brief: raz na dobę (i raz na tydzień) agent SAM mówi, co przed nami.

Port z `C:\\agent_szablon` (commit `b3ca03e`, tag `szablon-v1.3-brief`), dostosowany
do tego repo. Decyzje projektowe przeniesione bez zmian, bo są tam uzasadnione:

BEZ MODELU, ZERO TOKENÓW. Tekst składamy z tych samych funkcji, które obsługują
„co mam jutro”, tylko z pominięciem routera. Powód jest kosztowy i niezawodnościowy
naraz: brief chodzi 365 razy w roku, a wołanie modelu po to, żeby skleił dwie listy,
to 365 zapytań rocznie i 365 okazji do halucynacji w wiadomości, której właściciel
nie zamawiał i której nie ma jak zweryfikować o 20:00 nad kolacją.

TEN MODUŁ NIE REJESTRUJE ŻADNEGO NARZĘDZIA i NIE MA GO w `tools/__init__.py`
(tam import = rejestracja). Importuje go wprost `bot.py`. Dzięki temu REGISTRY
zostaje na 36, prompt jest bajt w bajt ten sam (md5 `dbbae820…`), a werdykt bramki
routera z okna #17–#19 nie wygasa. Brief nie jest zdolnością routera — nikt o niego
nie prosi w rozmowie, więc model nie ma powodu go widzieć.

CISZA JEST FUNKCJĄ w briefie DZIENNYM: gdy na jutro nie ma nic, nie idzie nic.
W briefie TYGODNIOWYM jest odwrotnie — cisza raz w tygodniu jest nie do odróżnienia
od awarii joba, więc pusty tydzień dostaje jedną jawną linię.

AWARIA KALENDARZA JEST WIDOCZNA: `_wiersze_kalendarza` ma trzy stany
(`[]` pusto / lista / `None` awaria), więc zerwany token Google daje wiersz
„⚠️ Kalendarz niedostępny”, a nie ciszę nie do odróżnienia od wolnego tygodnia.
Przypomnienia i faktury idą wtedy normalnie.

DLACZEGO PRYWATNE NAZWY Z `tools/tasks.py`: `_fmt` i `_mapa_faktur` są tu
importowane wprost, żeby wiersz przypomnienia w briefie był IDENTYCZNY z wierszem
z „co mam jutro” — włącznie z podmianą numeru zadania na numer faktury (zasada
„jeden numer dla faktury”, 17.08). `test_brief.py` pilnuje tego asercją: wiersze
briefu = wiersze `list_tasks(scope="tomorrow")` MINUS cykliczne.

PRZYPOMNIENIA CYKLICZNE NIE WCHODZĄ DO BRIEFU (decyzja z 11.10.2026, korekta 26).
Codzienna witamina D dawała w tygodniówce siedem wierszy, melatonina kolejne
siedem — i zasłaniały to, po co się do briefu zagląda, czyli terminy jednorazowe.
Cykle dzwonią same i widać je komendą „lista cykliczne”.
"""
import asyncio
import logging
from datetime import datetime, time, timedelta, timezone
from email.utils import parseaddr

import config
import database as db

from . import calendar as kalendarz
from . import invoices as faktury_tool
from . import terminy
from .tasks import _fmt, _mapa_faktur

logger = logging.getLogger(__name__)

# Dzień tygodnia po polsku — mianownik, bo nagłówek brzmi „Jutro, czwartek 11.09”.
# Własna tablica, nie locale: język serwera to nie jest coś, na czym można opierać
# treść wiadomości do właściciela (na czystym Debianie byłoby „Thursday”).
DNI_TYGODNIA = ("poniedziałek", "wtorek", "środa", "czwartek",
                "piątek", "sobota", "niedziela")
DNI_SKROT = ("pon", "wt", "śr", "czw", "pt", "sob", "niedz")

NAGLOWEK_KALENDARZ = "📅 Kalendarz:"
NAGLOWEK_PRZYPOMNIENIA = "⏰ Przypomnienia:"
NAGLOWEK_FAKTURY = "💰 Faktury:"
NAGLOWEK_ZAPYTANIA = "✉️ Zapytania bez odpowiedzi:"
# S1 (20.11.2026): sprawy z terminem z maila (nie są już przypomnieniami).
NAGLOWEK_TERMINY = "📌 Terminy:"
KALENDARZ_NIEDOSTEPNY = "⚠️ Kalendarz niedostępny"

# Wiersze, które są nagłówkami sekcji, a nie treścią — patrz liczba_wierszy().
NAGLOWKI_SEKCJI = (NAGLOWEK_KALENDARZ, NAGLOWEK_PRZYPOMNIENIA,
                   NAGLOWEK_FAKTURY, NAGLOWEK_ZAPYTANIA, NAGLOWEK_TERMINY)

# Górny limit wydarzeń na jedno zapytanie do Google. Tydzień Sebastiana nie ma
# szans zbliżyć się do tej liczby; limit jest po to, żeby zapytanie było skończone.
LIMIT_WYDARZEN = 50


# ----------------------------- wspólne klocki -----------------------------

def _data(wartosc):
    """„2026-10-31” → date; cokolwiek innego → None (bez wyjątku)."""
    if not wartosc:
        return None
    try:
        return datetime.fromisoformat(str(wartosc)).date()
    except (TypeError, ValueError):
        return None


def _granice_dnia(d):
    """(start_utc_iso, koniec_utc_iso) dla jednego dnia w strefie agenta.

    Składamy z DATY i GODZINY osobno, nigdy przez dodawanie 24 h do aware
    datetime — w dobie zmiany czasu (25.10.2026) doba ma 23 albo 25 godzin,
    więc arytmetyka na timedelta wyszłaby poza dzień."""
    tz = config.TIMEZONE
    start = datetime.combine(d, time(0, 0, 0), tzinfo=tz)
    koniec = datetime.combine(d, time(23, 59, 59), tzinfo=tz)
    return (start.astimezone(timezone.utc).isoformat(),
            koniec.astimezone(timezone.utc).isoformat())


def _naglowek_dnia(d):
    return f"  {DNI_SKROT[d.weekday()]} {d.strftime('%d.%m')}"


def _etykieta_zakresu(d_od, d_do):
    """„13–19.10” w jednym miesiącu, „27.10–02.11” na przełomie."""
    if d_od.month == d_do.month and d_od.year == d_do.year:
        return f"{d_od.strftime('%d')}–{d_do.strftime('%d.%m')}"
    return f"{d_od.strftime('%d.%m')}–{d_do.strftime('%d.%m')}"


# ----------------------------- sekcja 📅 -----------------------------

def _wiersz_wydarzenia(ev, wciecie):
    start = ev["start"].get("dateTime") or ev["start"].get("date")
    tytul = ev.get("summary", "(bez tytułu)")
    if "T" in (start or ""):
        kiedy = kalendarz._to_local(start).strftime("%H:%M")
    else:
        kiedy = "cały dzień"
    return f"{wciecie}{kiedy} {tytul}"


def _dzien_wydarzenia(ev):
    start = ev["start"].get("dateTime") or ev["start"].get("date")
    if "T" in (start or ""):
        return kalendarz._to_local(start).date()
    return _data(start)


async def _wiersze_kalendarza(d_od, d_do, grupuj):
    """(wiersze, komunikat): `[]` = pusto, lista = treść, `None` = AWARIA.

    `grupuj=True` daje nagłówki dni (brief tygodniowy); `False` — płaską listę
    godzin dla jednego dnia (brief dzienny, gdzie datę nosi nagłówek)."""
    tmin = kalendarz._day_bounds(d_od)[0]
    tmax = kalendarz._day_bounds(d_do)[1]
    try:
        wydarzenia = await asyncio.to_thread(
            kalendarz._list_events_sync, tmin, tmax, LIMIT_WYDARZEN)
    except Exception:
        logger.exception("BRIEF: kalendarz niedostępny")
        return None, KALENDARZ_NIEDOSTEPNY
    if not wydarzenia:
        return [], ""
    if not grupuj:
        return [_wiersz_wydarzenia(ev, "  ") for ev in wydarzenia], ""
    wiersze = []
    poprzedni = None
    for ev in wydarzenia:
        d = _dzien_wydarzenia(ev)
        if d != poprzedni:
            wiersze.append(_naglowek_dnia(d) if d else "  (bez daty)")
            poprzedni = d
        wiersze.append(_wiersz_wydarzenia(ev, "    "))
    return wiersze, ""


# ----------------------------- sekcja ⏰ -----------------------------

async def _wiersze_przypomnien(chat_id, d_od, d_do, grupuj):
    """WYŁĄCZNIE jednorazowe przypomnienia z `due_at` w zakresie, dzień po dniu.

    CYKLICZNE SĄ WYKLUCZONE — decyzja Sebastiana z 11.10.2026 (korekta 26).
    Powód: witamina D i melatonina wypadają codziennie, więc w tygodniówce dawały
    czternaście wierszy, które nic nie wnoszą i zasłaniały jedyne rzeczy, po które
    się do briefu zagląda — terminy jednorazowe. Cykle widać komendą
    „lista cykliczne”, a dzwonią i tak same.

    Wykluczenie idzie po STANIE, nie po formacie wiersza: zbiór identyfikatorów
    z `db.get_recurring_tasks` (`recur IS NOT NULL AND recur <> ''`) odpada
    z wyniku `get_tasks_for_day`. Samo usunięcie projekcji nie wystarczyłoby —
    cykl, którego bieżące wystąpienie wypada w zakresie, jest ZWYKŁYM wierszem
    bazy i wszedłby jak jednorazówka.

    Format wiersza pozostaje ten sam, co w `tools/tasks.list_tasks` (`_fmt`
    plus numer przez `_num` z mapą faktur), więc brief nazywa rzeczy dokładnie
    tak jak „co mam jutro”."""
    faktury = await _mapa_faktur()
    cykliczne = {r[0] for r in await db.get_recurring_tasks(chat_id)}
    wiersze = []
    d = d_od
    while d <= d_do:
        start, koniec = _granice_dnia(d)
        dzien = [_fmt(r, faktury) for r in
                 await db.get_tasks_for_day(chat_id, start, koniec)
                 if r[0] not in cykliczne]
        if dzien:
            if grupuj:
                # Pod nagłówkiem dnia wiersze idą głębiej — tak samo jak
                # wydarzenia w sekcji kalendarza. Równe wcięcie zlewało nagłówek
                # z treścią i dzień przestawał być widoczny.
                wiersze.append(_naglowek_dnia(d))
                wiersze.extend(f"    {w}" for w in dzien)
            else:
                wiersze.extend(f"  {w}" for w in dzien)
        d += timedelta(days=1)
    return wiersze


# ----------------------------- sekcja 💰 -----------------------------

def _wiersz_faktury(inv, dopisek):
    nazwa = faktury_tool._nazwa_faktury(
        inv.get("supplier_name"), inv.get("from_addr"), inv.get("subject"))
    czesci = [f"#{inv['id']}"]
    if inv.get("doc_number"):
        czesci.append(f"nr {inv['doc_number']}")
    czesci.append(nazwa)
    czesci.append(faktury_tool._invoice_amount(inv))
    if inv.get("due_date"):
        czesci.append(f"termin {inv['due_date']}")
    return "  " + " · ".join(czesci) + (f" — {dopisek}" if dopisek else "")


async def _wiersze_faktur(d_od, d_do):
    """Przeterminowane + z terminem w zakresie + wymagające weryfikacji.

    Przeterminowane są tu NIEZALEŻNIE od zakresu: zaległa płatność nie przestaje
    być zaległa przez to, że jej termin wypadł w poprzednim tygodniu."""
    dzis = datetime.now(config.TIMEZONE).date()
    try:
        niezaplacone = await db.get_unpaid_invoices()
        do_weryfikacji = await db.get_review_invoices()
    except Exception:
        logger.exception("BRIEF: nie odczytano faktur")
        return []
    wiersze = []
    for inv in niezaplacone:
        termin = _data(inv.get("due_date"))
        if termin is not None and termin < dzis:
            wiersze.append(_wiersz_faktury(inv, "PRZETERMINOWANA"))
    for inv in niezaplacone:
        termin = _data(inv.get("due_date"))
        if termin is not None and d_od <= termin <= d_do:
            wiersze.append(_wiersz_faktury(inv, "do zapłaty"))
    for inv in do_weryfikacji:
        powod = faktury_tool.POWODY_WERYFIKACJI.get(inv.get("review_reason"))
        # 27i: wiersz mówi, jak go zamknąć — bez tego #436 wisiała co wieczór.
        wiersze.append(_wiersz_faktury(
            inv, (f"do weryfikacji ({powod})" if powod else "do weryfikacji")
            + f" → „zapłacone #{inv['id']}”"))
    return wiersze


# ----------------------------- sekcja ✉️ -----------------------------

async def _wiersze_zapytan(chat_id, teraz=None):
    """Maile ważne bez odpowiedzi — wiersze `mail_watch` w statusie `open`
    (zadanie 25-1). Wiersz: „M<id> · skrzynka · nadawca · „temat” — N h bez
    odpowiedzi”, liczone od nadejścia maila.

    `chat_id` zostaje dla zgodności podpisu: monitor poczty ma jednego
    właściciela (OWNER_CHAT_ID), więc tabela nie ma kolumny czatu. Formatowanie
    jest TUTAJ, nie w `tools/mail_watch.py`, bo tamten moduł importuje `openai`,
    a brief ma zostać bez modelu (asercja z AST w test_brief.py)."""
    teraz = teraz or datetime.now(config.TIMEZONE)
    wiersze = []
    for w in await db.get_open_mail_watch():
        nazwa, email = parseaddr(w.get("from_addr") or "")
        nadawca = (nazwa or email or "(nieznany)").strip()
        czesci = [f"M{w['id']}", w["account"], nadawca, f"„{w['subject']}”"]
        dopisek = ""
        # D1 (18.11.2026): godziny od OSTATNIEJ wiadomości klienta, a gdy
        # użytkownik w tym wątku odpowiedział — brief NIE MÓWI „bez odpowiedzi”,
        # tylko że klient dopisał po tej odpowiedzi (incydent M18: „59 h bez
        # odpowiedzi” przy odpowiedzi wysłanej 10 h wcześniej).
        odebrany = (_data_czasu(w.get("last_client_at"))
                    or _data_czasu(w.get("received_at")))
        odpowiedz = _data_czasu(w.get("odpowiedz_at"))
        if odebrany:
            godziny = max(int((teraz - odebrany).total_seconds() // 3600), 0)
            dopisek = (f" — klient dopisał po Twojej odpowiedzi "
                       f"z {odpowiedz.astimezone(config.TIMEZONE):%H:%M}, "
                       f"{godziny} h temu" if odpowiedz
                       else f" — {godziny} h bez odpowiedzi")
        wiersze.append("  " + " · ".join(czesci) + dopisek)
    return wiersze


def _data_czasu(wartosc):
    try:
        return datetime.fromisoformat(wartosc) if wartosc else None
    except ValueError:
        return None


# ----------------------------- idempotencja -----------------------------

# Znacznik „ten okres już obsłużony”, w settings — bo musi przeżyć restart.
KLUCZ_DZIENNY = "daily_brief_last"
KLUCZ_TYGODNIOWY = "weekly_brief_last"


async def zajmij_wysylke(chat_id, klucz, znacznik):
    """True = wolno wysłać (znacznik właśnie zapisany). False = już wysłane.

    Chroni przed dwoma rzeczami naraz: restartem usługi po godzinie briefu
    (po restarcie `run_daily` nie strzela wstecz, ale ręczne wywołanie albo
    druga rejestracja joba już tak) i podwójnym jobem w kolejce.

    Znacznik zapisujemy PRZED wysyłką, więc nieudana wysyłka go zużywa i brief
    za ten okres przepada. To świadomy wybór: lepiej raz nie wysłać, niż wysłać
    dwa razy to samo — a nieudana wysyłka i tak krzyczy w logu i przez
    `zglos_awarie`."""
    poprzedni = await db.get_setting(chat_id, klucz)
    if poprzedni == znacznik:
        return False
    await db.set_setting(chat_id, klucz, znacznik)
    return True


def znacznik_dzienny(teraz=None):
    """Data JUTRA — okresem briefu dziennego jest dzień, który opisuje."""
    teraz = teraz or datetime.now(config.TIMEZONE)
    return _zakres_dzienny(teraz)[0].isoformat()


def znacznik_tygodniowy(teraz=None):
    """Data PONIEDZIAŁKU opisywanego tygodnia."""
    teraz = teraz or datetime.now(config.TIMEZONE)
    return _zakres_tygodnia(teraz)[0].isoformat()


# ----------------------------- brief DZIENNY -----------------------------

def _zakres_dzienny(teraz):
    jutro = (teraz + timedelta(days=1)).date()
    return jutro, jutro


def dzienny_ustepuje_tygodniowce(teraz=None):
    """True, gdy brief dzienny ma dziś ustąpić tygodniówce (zadanie 26 ust. 2b).

    Dwie wiadomości o tej samej godzinie, z których jedna zawiera drugą, to szum
    — w dniu tygodniówki dzienny się pomija. Gdy właściciel ROZSUNĄŁ godziny
    (BRIEF_HOUR ≠ WEEKLY_BRIEF_HOUR), zrobił to świadomie i dostaje oba:
    tygodniówkę o jednej porze, „co jutro” o drugiej.

    Funkcja jest tu, a nie w `bot.py`, żeby dała się sprawdzić testem bez
    importowania całej warstwy Telegrama."""
    if not config.WEEKLY_BRIEF_ENABLED:
        return False
    if config.BRIEF_HOUR != config.WEEKLY_BRIEF_HOUR:
        return False
    teraz = teraz or datetime.now(config.TIMEZONE)
    return teraz.weekday() == config.WEEKLY_BRIEF_DAY


async def zloz_brief_dzienny(chat_id, teraz=None):
    """Tekst briefu „co jutro” albo None, gdy nie ma o czym pisać."""
    teraz = teraz or datetime.now(config.TIMEZONE)
    d, _ = _zakres_dzienny(teraz)

    wiersze_kal, komunikat = await _wiersze_kalendarza(d, d, grupuj=False)
    sekcje = []
    if wiersze_kal is None:
        sekcje.append((NAGLOWEK_KALENDARZ, [f"  {komunikat}"]))
    elif wiersze_kal:
        sekcje.append((NAGLOWEK_KALENDARZ, wiersze_kal))

    przypomnienia = await _wiersze_przypomnien(chat_id, d, d, grupuj=False)
    if przypomnienia:
        sekcje.append((NAGLOWEK_PRZYPOMNIENIA, przypomnienia))

    # Faktury w briefie dziennym tylko wtedy, gdy są PILNE: termin jutro albo
    # już po terminie. Pełna lista należności jest w „co mam do zapłaty”.
    faktury = await _wiersze_faktur(d, d)
    if faktury:
        sekcje.append((NAGLOWEK_FAKTURY, faktury))

    # Maile bez odpowiedzi (25-1): niepusta sekcja znosi ciszę briefu dziennego.
    zapytania = await _wiersze_zapytan(chat_id, teraz)
    if zapytania:
        sekcje.append((NAGLOWEK_ZAPYTANIA, zapytania))

    # S1: termin z maila wypada jutro → wpis (jak faktura w 💰); znosi ciszę.
    wiersze_terminow = await terminy.wiersze_briefu(d, d)
    if wiersze_terminow:
        sekcje.append((NAGLOWEK_TERMINY, wiersze_terminow))

    if not sekcje:
        return None
    naglowek = (f"🌙 Jutro, {DNI_TYGODNIA[d.weekday()]} "
                f"{d.strftime('%d.%m')}")
    return _sklej(naglowek, sekcje)


# ----------------------------- brief TYGODNIOWY -----------------------------

def _zakres_tygodnia(teraz):
    """(poniedziałek, niedziela) tygodnia ZAWIERAJĄCEGO JUTRO.

    Brief idzie w niedzielę o 20:00, więc dla tej pory — i tylko dla niej —
    jest to tydzień startujący nazajutrz. Liczone od JUTRA, nie od dziś, bo
    inaczej niedzielny brief opisywałby tydzień, który właśnie się kończy.
    Wywołane w inny dzień (rozsunięte godziny, test, ręczne odpalenie) zwraca
    tydzień, w którym leży jutro — czyli bieżący, częściowo już miniony. To
    świadomie NIE jest „następne siedem dni”: nagłówek ma nazywać tydzień
    kalendarzowy, a nie okno przesuwne."""
    jutro = (teraz + timedelta(days=1)).date()
    poniedzialek = jutro - timedelta(days=jutro.weekday())
    return poniedzialek, poniedzialek + timedelta(days=6)


async def zloz_brief_tygodniowy(chat_id, teraz=None):
    """Tekst briefu tygodniowego. NIGDY None — pusty tydzień ma własną linię."""
    teraz = teraz or datetime.now(config.TIMEZONE)
    d_od, d_do = _zakres_tygodnia(teraz)
    etykieta = _etykieta_zakresu(d_od, d_do)

    wiersze_kal, komunikat = await _wiersze_kalendarza(d_od, d_do, grupuj=True)
    awaria_kalendarza = wiersze_kal is None
    sekcje = []
    if awaria_kalendarza:
        sekcje.append((NAGLOWEK_KALENDARZ, [f"  {komunikat}"]))
    elif wiersze_kal:
        sekcje.append((NAGLOWEK_KALENDARZ, wiersze_kal))

    przypomnienia = await _wiersze_przypomnien(chat_id, d_od, d_do, grupuj=True)
    if przypomnienia:
        sekcje.append((NAGLOWEK_PRZYPOMNIENIA, przypomnienia))

    faktury = await _wiersze_faktur(d_od, d_do)
    if faktury:
        sekcje.append((NAGLOWEK_FAKTURY, faktury))

    zapytania = await _wiersze_zapytan(chat_id, teraz)
    if zapytania:
        sekcje.append((NAGLOWEK_ZAPYTANIA, zapytania))

    wiersze_terminow = await terminy.wiersze_briefu(d_od, d_do)
    if wiersze_terminow:
        sekcje.append((NAGLOWEK_TERMINY, wiersze_terminow))

    # Pusty tydzień MÓWI, że jest pusty. Cisza raz na siedem dni jest nie do
    # odróżnienia od joba, który się nie wykonał — a to dwie bardzo różne rzeczy.
    # (W briefie dziennym jest odwrotnie: tam cisza to normalny wolny wieczór.)
    if not sekcje:
        return (f"🗓 Tydzień {etykieta}: pusto w kalendarzu, "
                f"zero przypomnień i faktur.")
    return _sklej(f"🗓 Tydzień {etykieta}", sekcje)


# ----------------------------- sklejanie i pomiar -----------------------------

def _sklej(naglowek, sekcje):
    linie = [naglowek]
    for tytul, wiersze in sekcje:
        linie.append(tytul)
        linie.extend(wiersze)
    return "\n".join(linie)


def liczba_wierszy(tekst):
    """Ile POZYCJI niesie brief — bez nagłówka i bez nagłówków sekcji.

    Do logu („BRIEF: wysłany (N wierszy)”): po restarcie usługi widać
    w journalctl, czy poszła treść, czy sama ramka."""
    linie = (tekst or "").splitlines()[1:]
    return sum(1 for l in linie if l not in NAGLOWKI_SEKCJI)


# ----------------------------- „co mam <dzień>” (zadanie 24c) -----------------------------

KALENDARZ_PUSTO = "kalendarz: pusto"
PRZYPOMNIENIA_BRAK = "przypomnienia: brak"
NAGLOWEK_PRZYPOMNIEN_DNIA = "⏰ Przypomnienia:"


def _przypomnienia_dnia(tekst):
    """Tekst list_tasks → wiersze sekcji ⏰ albo None, gdy pusto.

    list_tasks zaczyna od „📅 <dzień>:” — tę datę niesie już nagłówek odpowiedzi,
    więc linia znika; „📅 Na dziś / zaległe:” zostaje jako podtytuł (zaległe to
    informacja). Puste odpowiedzi list_tasks zaczynają się od „Na …”."""
    if not tekst or tekst.startswith("Na "):
        return None
    linie = tekst.splitlines()
    if linie and linie[0].startswith("📅 "):
        if "zaległe" in linie[0]:
            linie[0] = linie[0][2:].strip()
        else:
            linie = linie[1:]
    return linie or None


async def odpowiedz_na_dzien(ctx, d, args):
    """JEDNA odpowiedź na „co mam <dzień>” — bez modelu (zadanie 24c).

    Kalendarz z `_wiersze_kalendarza` (trzy stany: pusto / lista / awaria —
    awaria nie zatrzymuje przypomnień), przypomnienia z `tasks.list_tasks`
    z argumentami, jakie dostałby model (`scope` dla dziś/jutro, `day` dla
    innych dni — wtedy z projekcją cyklicznych)."""
    from .tasks import list_tasks
    linie = [f"📅 {DNI_TYGODNIA[d.weekday()]} {d.strftime('%d.%m')}:"]
    wiersze_kal, komunikat = await _wiersze_kalendarza(d, d, grupuj=False)
    if wiersze_kal is None:
        linie.append(f"  {komunikat}")
    elif wiersze_kal:
        linie.extend(wiersze_kal)
    else:
        linie.append(f"  {KALENDARZ_PUSTO}")
    przyp = _przypomnienia_dnia(await list_tasks(ctx, **args))
    if przyp:
        linie.append(NAGLOWEK_PRZYPOMNIEN_DNIA)
        linie.extend(przyp)
    else:
        linie.append(PRZYPOMNIENIA_BRAK)
    return "\n".join(linie)
