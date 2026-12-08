"""Ustawienia agenta zmieniane komendą — na razie jedno: strefa czasowa.

Po co to powstało (31.07.2026): Sebastian napisał „Wróciłem do uk używaj czasu
London”, agent odpowiedział „Jasne — od teraz będę traktować podawane godziny jako
London.” i NIC NIE ZAPISAŁ. Działało, dopóki tamto zdanie siedziało w oknie historii
rozmowy; gdy z niego wypadło, model wrócił do zegara z promptu (Warszawa) i 5.08
nękanie przyszło o złej godzinie. Ta komenda ma być zapisem, nie uprzejmością.

Zapis idzie do tabeli settings (przeżywa restart) ORAZ do config.TIMEZONE w locie,
żeby nie trzeba było restartować usługi.

Reguła Sebastiana (06.08.2026): GODZINA NA ZEGARKU JEST STAŁA niezależnie od kraju.
21:00 w Londynie to 21:00 w Warszawie. Cykliczne przypomnienia trzymają w bazie
konkretną chwilę UTC, więc po zmianie strefy dzwoniły o godzinę obok (21:00 London
→ 22:00 Warszawa). Dlatego ustaw_strefe przekotwicza cykle: zachowuje ścianę zegara,
a przesuwa moment UTC. Jednorazówek, zadań i faktur NIE rusza — tam „za dwie godziny”
znaczy dokładnie tę chwilę, a nie tę cyfrę na tarczy.
"""
import asyncio
import inspect
import logging
import re
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import config
import database as db
from .base import Tool, register
# JEDEN NUMER DLA FAKTURY (zasada z 17.08) — ta sama mapa i ta sama funkcja, co
# listy przypomnień w tools/tasks.py. Osobna kopia rozjechałaby się przy pierwszej
# zmianie, a wtedy ta sama rzecz ma w jednym komunikacie #365, a w drugim #305.
from .tasks import _mapa_faktur, _num

logger = logging.getLogger(__name__)
_TIMEZONE_CHANGE_LOCK = asyncio.Lock()

# Deterministyczna mapa aliasów — bez modelu, bez zgadywania. Klucze porównujemy
# przez casefold(), więc „POLSKA”, „Polska” i „polska” trafiają tak samo.
ALIASY = {
    "polska": "Europe/Warsaw",
    "pl": "Europe/Warsaw",
    "poland": "Europe/Warsaw",
    "warszawa": "Europe/Warsaw",
    "warsaw": "Europe/Warsaw",
    "anglia": "Europe/London",
    "uk": "Europe/London",
    "london": "Europe/London",
    "londyn": "Europe/London",
    "england": "Europe/London",
    "wielka brytania": "Europe/London",
}


def rozpoznaj_strefe(tekst):
    """Alias albo wprost poprawna nazwa IANA → nazwa IANA. Inaczej None."""
    if not tekst:
        return None
    klucz = " ".join(str(tekst).split()).casefold()
    if klucz in ALIASY:
        return ALIASY[klucz]
    # Tekst może BYĆ poprawną nazwą strefy („America/New_York”) — wtedy przyjmujemy
    # go bez pytania. ZoneInfo jest tu jedynym sędzią.
    try:
        return ZoneInfo(str(tekst).strip()).key
    except Exception:
        return None


def _znane_nazwy():
    """Lista aliasów do komunikatu odmowy — bez duplikatów, w stałej kolejności."""
    out = []
    for alias, iana in ALIASY.items():
        wpis = f"{alias} ({iana})"
        if wpis not in out:
            out.append(wpis)
    return out


# ZADANIE 24e. Dowód, po co: w odtworzeniu przypadku `odhaczenie-negacja-02`
# (10.10.2026, 2 na 13 prób) model na „Nie zdążyłem tego zrobić." wywołał
# ustaw_strefe(strefa=…). Narzędzie NIE czytało wtedy ctx["text"] — brało sam
# argument od modelu — więc wykonywało się bez żadnego oparcia w tym, co napisał
# użytkownik. Skutek takiej pomyłki na produkcji jest szeroki: trwała zmiana
# strefy w settings, przestawienie config.TIMEZONE i — po zadaniu 21 —
# przekotwiczenie due_at KAŻDEGO otwartego przypomnienia i zadania.
#
# Dlatego ciało sprawdza teraz WIADOMOŚĆ UŻYTKOWNIKA, tak jak complete_task
# i snooze_task. Lista znaczników jest wąska i jawna; nie zgadujemy intencji
# z samego argumentu modelu.
_ZNACZNIK_STREFY_RE = re.compile(
    r"\bpolsk\w*\b|\bpolsce\b|\banglii\b|\bangielsk\w*\b|\buk\b"
    r"|\bwielk\w*\s+brytani\w*\b|\blondyn\w*\b|\blondon\b"
    r"|\bwarszaw\w*\b|\bwarsaw\b|\bstref[aęy]\b|europe/",
    re.IGNORECASE)

ODMOWA_BEZ_ZNACZNIKA = ("Nie zmieniam strefy — napisz wprost, gdzie jesteś "
                        "(np. „jestem w Polsce”).")


async def ustaw_strefe(ctx, strefa):
    """Ustawia strefę czasową agenta: trwale w bazie i od razu w config.TIMEZONE."""
    chat_id = ctx["chat_id"]
    # Brak tekstu traktujemy jak brak znacznika: odmowa, nie wyjątek. Wywołanie
    # bez wiadomości użytkownika nie ma czego potwierdzać.
    if not _ZNACZNIK_STREFY_RE.search(ctx.get("text") or ""):
        logger.info("STREFA: odmowa — brak znacznika miejsca w wiadomości")
        return ODMOWA_BEZ_ZNACZNIKA
    iana = rozpoznaj_strefe(strefa)
    if not iana:
        return ("Nie znam strefy „{}”. Podaj kraj/miasto albo nazwę IANA.\n"
                "Znane skróty:\n  {}\n"
                "Możesz też podać wprost, np. „America/New_York”."
                .format(strefa, "\n  ".join(_znane_nazwy())))

    nowa_tz = ZoneInfo(iana)                 # walidacja przed transakcją
    async with _TIMEZONE_CHANGE_LOCK:
        fallback = getattr(config.TIMEZONE, "key", str(config.TIMEZONE))
        try:
            result = await db.change_timezone_and_reanchor(
                chat_id, iana, fallback)
        except ZoneInfoNotFoundError:
            logger.exception("STREFA: nieprawidłowa stara timezone w settings")
            return ("⚠️ Zapisana dotąd strefa czasowa jest nieprawidłowa. "
                    "Nic nie zostało zmienione; popraw ustawienie w bazie i "
                    "spróbuj ponownie.")

        # Runtime zmieniamy wyłącznie po udanym COMMIT. Także DB no-op naprawia
        # proces pozostały ze starą strefą po wcześniejszej awarii.
        config.TIMEZONE = nowa_tz
        logger.info("USTAWIENIE: timezone %s → %s (changed=%s, cycles=%s)",
                    result["old_timezone"], iana, result["changed"],
                    result["updated_count"])

        scheduler_warning = None
        reconcile = ctx.get("timezone_job_reconcile")
        if reconcile is None:
            scheduler_warning = (
                "Nie zrekoncyliowano harmonogramu skanera faktur, ponieważ ten "
                "caller nie udostępnił JobQueue. Ponowienie z Telegrama jest "
                "bezpieczne.")
            logger.warning("STREFA: brak callbacka timezone_job_reconcile")
        else:
            try:
                maybe_awaitable = reconcile(nowa_tz)
                if inspect.isawaitable(maybe_awaitable):
                    await maybe_awaitable
            except Exception:
                logger.exception("STREFA: nie udało się zrekoncyliować JobQueue")
                scheduler_warning = (
                    "Nie udało się zrekoncyliować harmonogramu skanera faktur. "
                    "Strefa i cykle są zapisane poprawnie; ponów tę samą komendę, "
                    "aby naprawić harmonogram.")

        if result["changed"]:
            linie = [
                f"🌍 Strefa ustawiona: {iana} — godziny liczę teraz po tutejszemu "
                f"(było: {result['old_timezone']})."
            ]
        else:
            linie = [
                f"Strefa już była zapisana: {iana}. Runtime i harmonogram "
                "zostały ponownie zrekoncyliowane."
            ]

        # ZADANIE 24d: zadanie fakturowe wypisujemy pod numerem FAKTURY. Dotąd ten
        # jeden komunikat pokazywał tasks.id, choć „co mam dzisiaj” dla tego samego
        # przypomnienia pokazuje invoices.id — użytkownik widział dwa numery jednej
        # rzeczy. Mapa pusta przy błędzie odczytu, więc lista wychodzi zawsze.
        faktury_mapa = await _mapa_faktur()

        cykle = result["recurrences"]
        if cykle:
            linie.append("\nCykliczne przestawione — dzwonią o tej samej godzinie "
                         "na zegarku:")
            for rid, content, kiedy in cykle:
                linie.append(f"  #{_num(rid, faktury_mapa)} {content} — {kiedy} "
                             f"(bez zmian na zegarku)")
        # ZADANIE 21: jednorazowe też są przekotwiczane, więc trzeba je pokazać —
        # inaczej użytkownik nie wie, że ruszyły się terminy, których nie wymieniono.
        pojedyncze = result.get("jednorazowe") or []
        if pojedyncze:
            linie.append("\nJednorazowe przestawione — ta sama godzina na zegarku:")
            for rid, content, kiedy in pojedyncze:
                linie.append(f"  #{_num(rid, faktury_mapa)} {content} — {kiedy} "
                             f"(bez zmian na zegarku)")
        if scheduler_warning:
            linie.append(f"\n⚠️ {scheduler_warning}")
        return "\n".join(linie)


register(Tool(
    "ustaw_strefe",
    "Ustaw strefę czasową agenta — TRWALE. Użyj ZAWSZE, gdy użytkownik zmienia "
    "miejsce pobytu albo wprost prosi o inny czas: „jestem w Polsce”, „wróciłem do "
    "UK”, „używaj czasu London”, „stosuj strefę Europe/Warsaw”, „przestaw na czas "
    "polski”, „jestem teraz w Anglii”. To NIE jest zwykła rozmowa — bez tego "
    "narzędzia ustawienie nie zostanie zapisane i wróci do poprzedniego, gdy "
    "wiadomość wypadnie z historii. Parametr strefa: to, co powiedział użytkownik "
    "(„Polska”, „UK”, „London”) albo nazwa IANA („Europe/Warsaw”).",
    {"type": "object", "properties": {
        "strefa": {"type": "string",
                   "description": "Kraj/miasto od użytkownika albo nazwa IANA"}},
        "required": ["strefa"]},
    ustaw_strefe,
))
