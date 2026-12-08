"""S5 (20.11.2026) — JEDNO wyjście do Telegrama dla wszystkich ścieżek.

Powód: tura #202 (20.11 12:13) — odpowiedź routera miała ~8,1 tys. znaków,
Telegram odrzucił ją `BadRequest: Message is too long`, a użytkownik nie dostał
nic. Podział nie istniał w żadnym z 21 miejsc wysyłki, a obsługa błędów była
pełna tylko w ścieżce przypomnień (`bot._deliver_claimed_reminder`).

Co daje ten moduł:
- `podziel` — tekst dłuższy niż `LIMIT_CZESCI` idzie w kilku wiadomościach,
  cięty po liniach (linia dłuższa niż limit — twardo po znakach). Limit 4 000
  zamiast 4 096 to zapas na liczenie Telegrama w jednostkach UTF-16 (emoji
  liczą się podwójnie) — `_dlugosc_utf16` sprawdza to wprost;
- `klasyfikuj_blad` — jedna klasyfikacja wyjątków Telegrama (ta sama, której
  dotąd używała wyłącznie ścieżka przypomnień);
- rejestr wysyłek PROAKTYWNYCH (`database.zapisz_wysylke`) — na nim stoi limit
  6/h (polityka d), reguła „nęka” (decyzja 2) i odpowiedź „zapłacone” na
  wiadomość o terminie faktury.

Wyjątek wysyłki wychodzi do wołającego bez zmian (każde miejsce ma własną
reakcję: przypomnienie oznacza dostawę jako niepewną, odpowiedź routera loguje
`ODPOWIEDZ-NIEPEWNA`). Gdy padnie część 2+ podzielonej wiadomości, wyjątek
dostaje atrybut `wyslane_czesci` z wiadomościami, które doszły."""
import logging

import httpx
from telegram.error import (
    BadRequest,
    ChatMigrated,
    Forbidden,
    InvalidToken,
    NetworkError,
    RetryAfter,
    TelegramError,
    TimedOut,
)

import database as db

logger = logging.getLogger(__name__)

LIMIT_CZESCI = 4000
LIMIT_TELEGRAMA = 4096

# Rodzaje wiadomości, które agent wysyła SAM (nie jako odpowiedź na wiadomość
# użytkownika). Tylko one trafiają do rejestru i liczą się do limitu 6/h.
PROAKTYWNE = {
    "przypomnienie", "powtorka", "zaczepka", "termin", "zbiorcza",
    "mail_alert", "mail_dopisek", "mail_ponaglenie", "mail_ostrzezenie",
    "brief", "brief_t", "skan", "awaria", "zlecenie", "pull_alert",
}


def _dlugosc_utf16(tekst):
    return len(tekst.encode("utf-16-le")) // 2


def podziel(tekst, limit=LIMIT_CZESCI):
    """Części ≤ `limit` jednostek UTF-16, cięte po liniach."""
    tekst = tekst if tekst is not None else ""
    if _dlugosc_utf16(tekst) <= limit:
        return [tekst]
    czesci, biezaca = [], ""
    for linia in tekst.split("\n"):
        while _dlugosc_utf16(linia) > limit:            # linia sama za długa
            if biezaca:
                czesci.append(biezaca)
                biezaca = ""
            kawalek = linia[:limit]
            while _dlugosc_utf16(kawalek) > limit:
                kawalek = kawalek[:-1]
            czesci.append(kawalek)
            linia = linia[len(kawalek):]
        kandydat = f"{biezaca}\n{linia}" if biezaca else linia
        if _dlugosc_utf16(kandydat) > limit:
            czesci.append(biezaca)
            biezaca = linia
        else:
            biezaca = kandydat
    if biezaca or not czesci:
        czesci.append(biezaca)
    return czesci


def klasyfikuj_blad(exc):
    """(klasa, szczegół). Klasy:
    - "retry_after" — Telegram kazał czekać (szczegół: sekundy albo timedelta);
    - "trwaly" — BadRequest/Forbidden/InvalidToken/ChatMigrated: ponowienie nic
      nie da (szczegół: nazwa klasy);
    - "nie_wyslano" — PoolTimeout: żądanie NA PEWNO nie wyszło;
    - "niepewny" — TimedOut, NetworkError, inny TelegramError, timeout
      zewnętrzny albo nieznany wyjątek: nie wiadomo, czy wiadomość doszła.
    Ta sama tabela, którą od CORE stosowała ścieżka przypomnień."""
    if isinstance(exc, RetryAfter):
        return "retry_after", exc.retry_after
    for klasa in (BadRequest, Forbidden, InvalidToken, ChatMigrated):
        if isinstance(exc, klasa):
            return "trwaly", klasa.__name__
    if isinstance(exc, TimedOut):
        if isinstance(exc.__cause__, httpx.PoolTimeout):
            return "nie_wyslano", "PoolTimeout"
        return "niepewny", "TimedOut"
    if isinstance(exc, NetworkError):
        return "niepewny", "NetworkError"
    if isinstance(exc, TelegramError):
        return "niepewny", type(exc).__name__
    if type(exc).__name__ == "TimeoutError":
        return "niepewny", "OuterTimeout"
    return "niepewny", type(exc).__name__


async def wyslij(bot, chat_id, tekst, rodzaj=None, *, obiekt=None, task_id=None,
                 schedule_key=None, **kwargs):
    """Wysyła `tekst` (w częściach, gdy trzeba) i zwraca listę wiadomości.

    `rodzaj` z `PROAKTYWNE` = wpis do rejestru wysyłek (po udanej wysyłce,
    z id PIERWSZEJ części — na nią użytkownik odpowiada „zapłacone”). Błąd
    zapisu rejestru nie psuje wysyłki — wiadomość już doszła."""
    wyslane = []
    for czesc in podziel(tekst):
        try:
            wyslane.append(await bot.send_message(chat_id, czesc, **kwargs))
        except Exception as exc:
            if wyslane:
                exc.wyslane_czesci = wyslane
                logger.warning("WYJSCIE: część %d/%d nie doszła (%s)",
                               len(wyslane) + 1, len(podziel(tekst)), type(exc).__name__)
                await _zarejestruj(chat_id, rodzaj, obiekt, task_id, schedule_key,
                                   wyslane[0])
            raise
    if len(wyslane) > 1:
        logger.info("WYJSCIE: wiadomość %d zn. podzielona na %d części",
                    len(tekst or ""), len(wyslane))
    await _zarejestruj(chat_id, rodzaj, obiekt, task_id, schedule_key, wyslane[0])
    return wyslane


async def _zarejestruj(chat_id, rodzaj, obiekt, task_id, schedule_key, wiadomosc):
    if rodzaj not in PROAKTYWNE:
        return
    try:
        await db.zapisz_wysylke(
            chat_id, rodzaj, obiekt=obiekt, task_id=task_id,
            schedule_key=schedule_key,
            telegram_message_id=getattr(wiadomosc, "message_id", None))
    except Exception:
        logger.exception("WYJSCIE: rejestr wysyłek — nie zapisano (%s)", rodzaj)
