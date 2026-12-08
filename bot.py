"""Wejście Telegram: głos/tekst → router, plus worker przypomnień."""
import asyncio
import json
import logging
import os
import sqlite3
import sys
import tempfile
import threading
import urllib.request
from datetime import datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo

from urllib.error import HTTPError, URLError

import httpx
from telegram import Update
from telegram.constants import ChatAction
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
from telegram.ext import (
    Application,
    ApplicationHandlerStop,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    TypeHandler,
    filters,
)

import config
import database as db
import polityka
import wyjscie
import tools  # noqa: F401  — import pakietu rejestruje wszystkie narzędzia
from tools import msgates  # Cantix: obsługa zrzutu Order Summary (wyzwalana fotką)
from tools import invoices  # Faktury 4b: skan o 18:00 + podsumowanie
# brief NIE jest narzędziem — patrz docstring modułu. Importowany WPROST, bo nie
# ma go w tools/__init__.py; dzięki temu REGISTRY i prompt zostają nietknięte.
from tools import brief
# Monitor poczty (25-1) — też NIE jest narzędziem, import wprost jak brief.
from tools import mail_watch
from tools import autopoprawki
from tools import terminy        # S1: sprawy z terminem z maila/faktury (bez modelu)
from tools import wyciszenie     # S1: „ucisz na dziś”, bramka 6/h
from tools.tasks import _mapa_faktur
from llm import (SIDE_EFFECT_TOOLS, redaguj, route, transcribe,
                 zapisz_historie_po_wysylce)

logging.basicConfig(
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s", level=logging.INFO
)
# httpx loguje pełne adresy (z tokenem) na INFO — wyciszamy do WARNING.
logging.getLogger("httpx").setLevel(logging.WARNING)
logger = logging.getLogger(__name__)


# --- Kontrola właściciela (P0-01) -------------------------------------------
# Do tej pory żaden handler nie sprawdzał, kto pisze: kto trafił na bota, dostawał
# 5 skrzynek Gmail (odczyt + wysyłka) i kalendarz (zmiana + usuwanie).
# Guard wisi w grupie -1, więc wykonuje się PRZED wszystkimi handlerami, a
# ApplicationHandlerStop zatrzymuje przetwarzanie w pozostałych grupach
# (telegram/ext/_application.py:1319). Obcy update kończy się więc, zanim dotknie
# routera, OpenAI, Gmaila, Kalendarza czy Cantixa — bez zmian w samych handlerach.
# Deny-by-default: przechodzi WYŁĄCZNIE chat o id równym config.OWNER_CHAT_ID;
# brak/niepoprawny OWNER_CHAT_ID = nie przechodzi nikt.


def _owner_chat_id():
    """OWNER_CHAT_ID jako int albo None (puste/nieliczbowe = brak właściciela).

    Czytane przy każdym wywołaniu, a nie raz przy imporcie — tak samo jak reszta
    kodu korzystającego z config.OWNER_CHAT_ID."""
    owner = (config.OWNER_CHAT_ID or "").strip()
    try:
        return int(owner)
    except (TypeError, ValueError):
        return None


async def _guard_owner(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Przepuszcza właściciela, każdemu innemu odmawia i ucina przetwarzanie."""
    owner = _owner_chat_id()
    chat = update.effective_chat
    chat_id = chat.id if chat is not None else None
    if owner is not None and chat_id == owner:
        return                       # właściciel — update leci do zwykłych handlerów

    # Log tylko z chat_id, bez treści wiadomości.
    if owner is None:
        logger.warning("Odrzucono wejście od chat_id=%s (brak OWNER_CHAT_ID)", chat_id)
    else:
        logger.warning("Odrzucono wejście od chat_id=%s", chat_id)

    msg = update.effective_message
    if msg is not None:
        try:
            await wyjscie.wyslij(context.bot, chat_id, "Ten bot jest prywatny.")
        except Exception:
            logger.exception("Nie udało się wysłać odmowy do chat_id=%s", chat_id)
    raise ApplicationHandlerStop


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await wyjscie.wyslij(
        context.bot, update.effective_chat.id,
        "Cześć! 👋 Mów albo pisz, a ja ogarnę resztę.\n\n"
        "Przypomnienia z terminem *ponawiam po 15, 30, 60 i 120 min (najwyżej 5 razy "
        "dziennie), aż napiszesz „załatwione”*.\n"
        "Możesz też przełożyć: *„przypomnij za godzinę”*, *„przełóż na jutro 9”*.\n\n"
        "Przykłady: *„przypomnij o 17 zadzwonić do Marka”*, *„co mam dziś”*, *„odhacz 3”*.\n"
        "Kolejne moduły (kalendarz, Gmail, klienci, Cantix) dojdą wkrótce.",
        parse_mode="Markdown",
    )


async def handle_voice(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await context.bot.send_chat_action(update.effective_chat.id, ChatAction.TYPING)
    voice = update.message.voice or update.message.audio
    tg_file = await context.bot.get_file(voice.file_id)

    fd, path = tempfile.mkstemp(suffix=".oga")   # głosówki Telegrama to OGG/Opus
    os.close(fd)
    try:
        await tg_file.download_to_drive(custom_path=path)
        text = await transcribe(path)
    finally:
        if os.path.exists(path):
            os.remove(path)

    if not text.strip():
        await wyjscie.wyslij(context.bot, update.effective_chat.id,
                             "Nie rozpoznałem mowy, spróbuj jeszcze raz 🙏")
        return
    await wyjscie.wyslij(context.bot, update.effective_chat.id, f"🎤 {text}")
    await _handle(update, text, context)


async def handle_text(update: Update, context: ContextTypes.DEFAULT_TYPE):
    text = update.message.text or ""
    # Zlecenie ze strony WWW: przechwytujemy PRZED routerem GPT (dane są gotowe,
    # pomijamy vision i interpretację języka naturalnego).
    if text.lstrip().startswith("CANTIX_ORDER"):
        await context.bot.send_chat_action(update.effective_chat.id, ChatAction.TYPING)
        try:
            reply = await msgates.handle_web_order(update.effective_chat.id, text)
        except Exception:
            logger.exception("Cantix: błąd obsługi zlecenia ze strony")
            reply = "Coś poszło nie tak przy przetwarzaniu zlecenia ze strony — sprawdź logi."
        await wyjscie.wyslij(context.bot, update.effective_chat.id, reply)
        return
    # Log wejścia tekstowego. Bez niego 26% ruchu jest niewidoczne: 57 z 216 interakcji
    # w 14 dniach miało w journalctl tylko wybrane narzędzie, bez treści polecenia
    # (AUDYT_B_LOGI.md §2, dziura 1) — nie dało się ocenić, czy router wybrał dobrze.
    # Głos ma własny log (llm.transcribe → „VOICE:”), więc dopiero te dwie linie razem
    # dają 100% ruchu wchodzącego do routera. Sama TREŚĆ idzie do logu wyłącznie przy
    # LOG_CONTENT=1 (P0-05) — fakt wejścia i jego rozmiar wystarczą, żeby policzyć ruch.
    logger.info("TEXT: %s", redaguj(text))
    await _handle(update, text, context)


# Bufor albumów: kilka zdjęć w jednej wiadomości przychodzi jako osobne update'y
# z tym samym media_group_id — zbieramy je i przetwarzamy razem (jeden przebieg Cantix).
_albums: dict = {}

# Most między wątkiem pobierającym zlecenia (_pull_web_orders_sync, synchroniczny)
# a pętlą zdarzeń, która jako jedyna może wysłać wiadomość na Telegram.
_BLAD_PULLA: list = []


async def _safe_cantix(chat_id, images, caption):
    try:
        return await msgates.handle_photo(chat_id, images, caption)
    except Exception:
        logger.exception("Cantix: błąd obsługi zdjęć")
        return "Coś poszło nie tak przy przetwarzaniu zrzutu — spróbuj ponownie."


async def _download(context, file_id) -> bytes:
    tg_file = await context.bot.get_file(file_id)
    return bytes(await tg_file.download_as_bytearray())


async def _process_album(context: ContextTypes.DEFAULT_TYPE):
    g = _albums.pop(context.job.data, None)
    if not g:
        return
    await context.bot.send_chat_action(g["chat"], ChatAction.TYPING)
    images = [await _download(context, fid) for fid in g["file_ids"]]
    reply = await _safe_cantix(g["chat"], images, g["caption"])
    await wyjscie.wyslij(context.bot, g["chat"], reply)


async def handle_photo(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Zdjęcie(a) = zrzut Order Summary (+ ewentualnie foto bramy) → pipeline Cantix."""
    msg = update.message
    file_id = msg.photo[-1].file_id              # największy rozmiar
    mgid = msg.media_group_id

    if mgid is None:                             # pojedyncze zdjęcie
        await context.bot.send_chat_action(update.effective_chat.id, ChatAction.TYPING)
        img = await _download(context, file_id)
        reply = await _safe_cantix(update.effective_chat.id, [img], msg.caption or "")
        await wyjscie.wyslij(context.bot, update.effective_chat.id, reply)
        return

    # album: dorzuć zdjęcie i (prze)planuj przetwarzanie 2.5 s po ostatnim z grupy
    g = _albums.setdefault(mgid, {"chat": update.effective_chat.id,
                                  "caption": "", "file_ids": []})
    g["file_ids"].append(file_id)
    if msg.caption:
        g["caption"] = msg.caption
    for j in context.job_queue.get_jobs_by_name(f"album_{mgid}"):
        j.schedule_removal()
    context.job_queue.run_once(_process_album, when=2.5, name=f"album_{mgid}", data=mgid)


async def _zglos_niepewne_potwierdzenie(chat_id, wyjatek):
    """WARNING: odpowiedź mogła nie dojść — i co ta tura zmieniła w stanie.

    Nazwy narzędzi bierzemy ze ŚLADU TURY, który `llm.route` zapisał do `tury`
    przed powrotem — nie z ContextVar, bo ta jest już zresetowana
    (`llm.py`, `finally` w `route`). Czytamy turę DOWOLNĄ, także ze skrótu:
    „M18 załatwione” też zmienia stan. Zawodzi po cichu — to ścieżka
    diagnostyczna, nie może przesłonić pierwotnego błędu wysyłki."""
    narzedzia = None
    tura_id = None
    try:
        tura = await db.get_tura_ostatnia(chat_id)
        if tura is not None:
            tura_id = tura["id"]
            slad = json.loads(tura["tools_json"] or "{}")
            narzedzia = [w.get("tool") for w in (slad.get("narzedzia") or [])
                         if w.get("tool")]
    except Exception:
        logger.warning("ODPOWIEDZ-NIEPEWNA: nie udało się odczytać śladu tury",
                       exc_info=True)
    zmieniajace = sorted({n for n in (narzedzia or []) if n in SIDE_EFFECT_TOOLS})
    if narzedzia is None:
        co = "ślad tury niedostępny"
    elif zmieniajace:
        co = "ZMIENIŁA STAN: " + ", ".join(zmieniajace)
    else:
        co = "bez narzędzi zmieniających stan"
    logger.warning("ODPOWIEDZ-NIEPEWNA: wysyłka odpowiedzi padła (%s), tura %s — %s",
                   type(wyjatek).__name__,
                   f"#{tura_id}" if tura_id is not None else "(brak)", co)


async def _handle(update: Update, text: str, context: ContextTypes.DEFAULT_TYPE):
    reply = update.message.reply_to_message
    reply_to_message_id = reply.message_id if reply else None
    ctx = {
        "chat_id": update.effective_chat.id,
        "text": text,
        # Metadane bieżącego update'u służą wyłącznie routingowi. Nie dopisujemy
        # technicznego ID do tekstu ani do zwykłej historii rozmowy.
        "reply_to_message_id": reply_to_message_id,
        # Wąski callback zamiast przekazywania całej Application do narzędzi.
        "timezone_job_reconcile": lambda tz: _reconcile_invoice_daily_job(
            context.job_queue, tz),
        # S5 (20.11.2026): `route` NIE zapisuje wymiany do historii rozmowy —
        # robimy to niżej, dopiero gdy odpowiedź doszła. Tura #202: odpowiedź
        # 8 134 zn. nie doszła (BadRequest), a model „pamiętał” ją w historii.
        "historia_po_wysylce": True,
    }
    try:
        reply = await route(text, ctx)
    except Exception:
        logger.exception("Błąd routera")
        reply = "Coś poszło nie tak — spróbuj inaczej."
    try:
        await wyjscie.wyslij(context.bot, ctx["chat_id"], reply)
    except Exception as blad:
        # Wysyłka odpowiedzi padła. Dla błędu sieciowego NIE DA SIĘ ustalić, czy
        # wiadomość doszła: PTB przy `httpx.TimeoutException` rzuca `TimedOut`
        # (telegram/request/_httpxrequest.py) i nie ponawia, a gwarancję „żądanie
        # NIE poszło” niesie wyłącznie `PoolTimeout`. Bot nie umie też odczytać
        # historii czatu, więc sprawdzić się tego nie da ani wtedy, ani później.
        # Audyt 19.11.2026: dwa takie zdarzenia w 72 dni (17.09 10:48:59 — tura
        # z trzema `complete_task`; 24.10 11:08:29 — tura z `reply_email`, mail
        # wyszedł, a użytkownik nie dostał żadnego potwierdzenia). Dlatego do logu
        # idzie wprost, CO ta tura zmieniła. Ponowienia nie ma — `sendMessage` nie
        # ma klucza idempotencji, więc dałoby duplikat potwierdzenia.
        await _zglos_niepewne_potwierdzenie(ctx["chat_id"], blad)
        raise          # dalej jak dotąd: on_error loguje i powiadamia
    await zapisz_historie_po_wysylce(ctx)


_PUSTY_PULL = {"orders": [], "martwe": [], "uszkodzone": []}


def _pull_web_orders_sync():
    """Odpytuje endpoint strony (agent-pull.php) i zwraca wynik pulla.

    Zwraca dict `{"orders": […], "martwe": […], "uszkodzone": […]}`; przy
    błędzie wszystkie listy są puste. **Stary hosting zna tylko `orders`** —
    dwa pozostałe pola wracają wtedy puste i agent zachowuje się dokładnie jak
    dotąd. To jest ta zgodność wstecz, która pozwala wdrożyć agenta PRZED
    hostingiem (kolejność z 20.11.2026).

    LiteSpeed na hostingu dławi domyślny User-Agent (zwraca 429), dlatego
    ustawiamy własny — sprawdzone, że z nim przepuszcza."""
    url = config.MSGATES_PULL_URL
    secret = config.MSGATES_PULL_SECRET
    if not url or not secret:
        return dict(_PUSTY_PULL)
    req = urllib.request.Request(
        url,
        headers={
            "X-Agent-Secret": secret,
            "User-Agent": "MSGates-Agent/1.0",
            "Accept": "application/json",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            if r.status != 200:
                return dict(_PUSTY_PULL)
            data = json.loads(r.read().decode("utf-8"))
    except Exception as blad:
        # Pełny traceback TYLKO dla błędu trwałego (HTTPError — np. 508 od
        # hostingu, 401 przy złym sekrecie). Dla migotu sieci idzie jedna linia
        # WARNING, a skalę pokazuje podsumowanie serii (decyzja 19.11.2026).
        zaloguj_blad("job", PULL_ZAPYTANIE, blad,
                     "Pull zleceń ze strony: błąd zapytania",
                     traceback_dla_pierwszego=False)
        # Ta funkcja jest SYNCHRONICZNA i chodzi w osobnym wątku (asyncio.to_thread),
        # więc nie może sama wysłać wiadomości. Odkłada wyjątek, a check_web_orders
        # zgłasza go już w pętli zdarzeń. sys.exc_info() zamiast `except … as e`,
        # żeby nie ruszać istniejącej klauzuli.
        _BLAD_PULLA.append(sys.exc_info()[1])
        return dict(_PUSTY_PULL)
    if not isinstance(data, dict) or not data.get("ok"):
        return dict(_PUSTY_PULL)

    def lista(nazwa):
        wartosc = data.get(nazwa)
        return wartosc if isinstance(wartosc, list) else []

    return {"orders": lista("orders"),
            "martwe": lista("martwe"),
            "uszkodzone": lista("uszkodzone")}


def _ack_zlecenia_sync(order_ids):
    """Potwierdza odbiór zleceń (POST `agent-ack.php`). Zwraca `(ok, powód)`.

    Synchronicznie, w wątku — jak pull. **Nigdy nie rzuca**: ack jest
    potwierdzeniem, nie operacją, od której cokolwiek zależy. Koszt nieudanego
    ack to jeden powrót zlecenia po 15 minutach, a dedup przed generowaniem
    zamienia ten powrót w nic nierobiącą turę. Stary hosting bez
    `agent-ack.php` odpowie 404 — w okresie przejściowym to stan spodziewany,
    nie awaria."""
    url = config.MSGATES_ACK_URL
    secret = config.MSGATES_PULL_SECRET
    if not url or not secret:
        return False, "brak MSGATES_ACK_URL albo sekretu"
    dane = json.dumps({"order_ids": list(order_ids)}).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=dane,
        method="POST",
        headers={
            "X-Agent-Secret": secret,
            "User-Agent": "MSGates-Agent/1.0",
            "Accept": "application/json",
            "Content-Type": "application/json",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            if r.status != 200:
                return False, f"HTTP {r.status}"
            odp = json.loads(r.read().decode("utf-8"))
    except Exception as blad:
        # Do logu idzie TYP wyjątku, nigdy komunikat — ten potrafi nieść URL (P0-05).
        return False, type(blad).__name__
    if not isinstance(odp, dict) or not odp.get("ok"):
        return False, "odpowiedź bez ok"
    nieznane = odp.get("unknown")
    if isinstance(nieznane, list) and nieznane:
        # Nie błąd: plik mógł już wrócić do kolejki albo ack przyszedł dwa razy.
        return True, f"unknown: {len(nieznane)}"
    return True, ""


# Wartość `zrodlo`, którą zapisuje `handle_web_order` dla zleceń ze strony —
# ten sam klucz, po którym `add_or_get_client_and_order` rozpoznaje duplikat.
ZRODLO_ZLECEN_WWW = "konfigurator"
_PORZUCONE_KLUCZ = "pull_zgloszone"   # settings: zlecenia już zgłoszone Sebastianowi
_PORZUCONE_PAMIEC = 200               # ile ostatnich identyfikatorów pamiętamy


async def _zglos_porzucone(context, martwe, uszkodzone):
    """Alert o zleceniach, których strona już nie wyda — RAZ na zlecenie.

    Pamięć siedzi w `settings`, nie w procesie: restart agenta nie może
    zamienić „raz” w „za każdym razem”, a porzucone zlecenie to jedyna rzecz
    w tym protokole, o której nikt inny nie powie. Lista jest przycinana do
    `_PORZUCONE_PAMIEC` wpisów — starsze nie wrócą, bo ich plików nie ma już
    w `wydane/`."""
    if not martwe and not uszkodzone:
        return
    owner = _owner_chat_id()
    klucz_czatu = owner if owner is not None else 0
    try:
        surowe = await db.get_setting(klucz_czatu, _PORZUCONE_KLUCZ)
        poprzednie = json.loads(surowe) if surowe else []
        if not isinstance(poprzednie, list):
            poprzednie = []
    except Exception:
        logger.warning("Pull: nie udało się odczytać listy zgłoszonych zleceń",
                       exc_info=True)
        return
    znane = set(poprzednie)

    wiersze = []
    nowe = []

    def ident_rekordu(rec):
        return str(rec.get("order_id") or rec.get("plik") or "?")

    for rec in martwe:
        if not isinstance(rec, dict):
            continue
        ident = ident_rekordu(rec)
        if ident in znane or ident in nowe:
            continue
        proby = rec.get("proby")
        powod = str(rec.get("powod") or "brak potwierdzenia odbioru")[:120]
        wiersze.append(
            f"⚠️ Zlecenie {ident} NIE zostało przetworzone — {powod}"
            + (f" (prób wydania: {proby})" if proby is not None else "")
            + ". Strona odłożyła je do „martwe”.")
        nowe.append(ident)
    for rec in uszkodzone:
        if not isinstance(rec, dict):
            continue
        ident = ident_rekordu(rec)
        if ident in znane or ident in nowe:
            continue
        powod = str(rec.get("powod") or "uszkodzony plik")[:120]
        wiersze.append(
            f"⚠️ Plik zlecenia {ident} jest uszkodzony — {powod}. Strona "
            "odłożyła go do „uszkodzone” (nie skasowała).")
        nowe.append(ident)
    if not wiersze:
        return

    if owner is None:
        logger.warning("Pull: porzucone zlecenia bez odbiorcy (brak OWNER_CHAT_ID): %s",
                       ", ".join(nowe))
        return
    try:
        await wyjscie.wyslij(context.bot, owner, "\n".join(wiersze), "pull_alert")
    except Exception:
        # Bez zapisu do pamięci — alert spróbuje pójść w następnym cyklu.
        logger.exception("Pull: nie wysłano alertu o porzuconych zleceniach")
        await zglos_awarie("Pull zleceń ze strony (alert o porzuconych)",
                           sys.exc_info()[1], context.bot)
        return
    try:
        await db.set_setting(klucz_czatu, _PORZUCONE_KLUCZ,
                             json.dumps((poprzednie + nowe)[-_PORZUCONE_PAMIEC:]))
    except Exception:
        # Alert poszedł, zapis pamięci nie — najwyżej przyjdzie drugi raz.
        logger.warning("Pull: nie zapisano listy zgłoszonych zleceń", exc_info=True)


async def _potwierdz_zlecenie(order_id):
    """Ack jednego zlecenia. Nieudany ack to JEDNA linia WARNING, nigdy traceback.

    Jedna linia, bo w okresie przejściowym 404 z `agent-ack.php` jest stanem
    spodziewanym (hosting jeszcze go nie ma), a skutkiem nieudanego ack jest
    tylko powrót zlecenia po 15 minutach."""
    ok, powod = await asyncio.to_thread(_ack_zlecenia_sync, [order_id])
    if ok:
        logger.info("Pull: ack %s%s", order_id, f" ({powod})" if powod else "")
    else:
        logger.warning("Pull: ACK NIEUDANY dla %s (%s) — zlecenie wróci do kolejki",
                       order_id, powod)
    return ok


async def check_web_orders(context: ContextTypes.DEFAULT_TYPE):
    """Pobiera zlecenia ze strony (kolejka -> pull) i generuje dla każdego
    ofertę+BOM+rysunki przez handle_web_order. Potwierdzenie idzie na Telegram
    (OWNER_CHAT_ID), oferta i tak leci mailem.

    Protokół at-least-once (20.11.2026): strona nie kasuje zlecenia w chwili
    wydania, tylko po ACK-u od agenta. Stąd dwie rzeczy w tej pętli — DEDUP
    PRZED generowaniem (to samo zlecenie może przyjść drugi raz) i ACK dopiero
    PO trwałym zapisie w `client_orders`."""
    wynik = await asyncio.to_thread(_pull_web_orders_sync)
    if not _BLAD_PULLA:
        # Zapytanie przeszło — to jest ten UDANY PRZEBIEG, po którym seria błędów
        # sieciowych liczy się od nowa. Bez tego migot z wieczora i migot z rana
        # zsumowałyby się w fałszywy alarm.
        zeruj_serie("job", PULL_ZAPYTANIE)
        # Udany pull = PEWNY koniec serii: podsumowanie idzie od razu.
        zamknij_serie_logu("job", PULL_ZAPYTANIE)
    # Ten job chodzi co 30 s, więc jest jedynym miejscem, z którego da się
    # domknąć serie ścieżek bez sygnału sukcesu (polling Telegrama) — po
    # przerwie dłuższej niż PRZEJSCIOWA_PRZERWA_S.
    zamknij_serie_logu()
    while _BLAD_PULLA:                       # awaria z wątku pobierającego
        await zglos_awarie(PULL_ZAPYTANIE, _BLAD_PULLA.pop(), context.bot)

    orders = wynik.get("orders") or []
    # Zlecenia, których strona już nie wyda — alert, bo nikt inny o nich nie powie.
    await _zglos_porzucone(context, wynik.get("martwe") or [],
                           wynik.get("uszkodzone") or [])
    if not orders:
        return

    # Jedno źródło prawdy dla całego pliku. isdigit() odrzucało ujemne
    # identyfikatory grup/kanałów ("-100…"), które _guard_owner przepuszcza —
    # dla takiego OWNER_CHAT_ID zlecenie zapisywało się z chat_id=0, a
    # potwierdzenie nie szło wcale.
    owner = _owner_chat_id()
    for rec in orders:
        if not isinstance(rec, dict):
            continue
        order_id = rec.get("order_id") or "?"
        quote_input = rec.get("quote_input")
        if not isinstance(quote_input, dict):
            continue

        # DEDUP PRZED GENEROWANIEM. `add_or_get_client_and_order` jest wprawdzie
        # idempotentne, ale stoi PO `run_pipeline` i PO wysłaniu maila — bez tego
        # sprawdzenia powtórne wydanie dałoby drugą ofertę z tym samym numerem.
        if order_id != "?" and await db.czy_zlecenie_zapisane(
                ZRODLO_ZLECEN_WWW, order_id):
            logger.info("Pull: %s już zapisane — pomijam generowanie, potwierdzam",
                        order_id)
            await _potwierdz_zlecenie(order_id)
            continue

        # Rekonstrukcja tekstu, który rozumie handle_web_order: "CANTIX_ORDER <id>\n<json>".
        text = "CANTIX_ORDER " + str(order_id) + "\n" + json.dumps(
            quote_input, ensure_ascii=False)
        # chat_id dla _finalize/zapisu — owner, jeśli ustawiony; inaczej 0 (i tak mail decyduje).
        chat_id = owner if owner is not None else 0
        zapisane = False
        try:
            reply = await msgates.handle_web_order(chat_id, text)
            # ŹRÓDŁEM PRAWDY jest baza, nie tekst odpowiedzi: `handle_web_order`
            # zapisuje zlecenie tylko przy `status == "sent"` i komplecie
            # zamówionych plików, a tekst zwraca w każdym przypadku. Pytamy więc
            # o to samo, co zdecyduje o duplikacie przy następnym wydaniu.
            zapisane = order_id != "?" and await db.czy_zlecenie_zapisane(
                ZRODLO_ZLECEN_WWW, order_id)
        except Exception:
            logger.exception("Pull: błąd generowania zlecenia %s", order_id)
            await zglos_awarie("Pull zleceń ze strony (generowanie oferty)",
                               sys.exc_info()[1], context.bot)
            reply = f"⚠️ Zlecenie {order_id} ze strony — błąd generowania, sprawdź logi."
        if zapisane:
            await _potwierdz_zlecenie(order_id)
        else:
            logger.warning("Pull: %s BEZ ACK (brak trwałego zapisu) — strona wyda "
                           "je ponownie", order_id)
        if owner is not None:
            try:
                await wyjscie.wyslij(context.bot, owner, reply, "zlecenie",
                                     obiekt=f"zlecenie:{order_id}")
            except Exception:
                logger.exception("Pull: nie wysłano potwierdzenia dla %s", order_id)
                await zglos_awarie("Pull zleceń ze strony (potwierdzenie)",
                                   sys.exc_info()[1], context.bot)


async def _bramka(rodzaj):
    """S1: wyciszenie użytkownika + limit 6/h (tools/wyciszenie.wolno). Bez
    OWNER_CHAT_ID (testy, instalacja jednoosobowa bez właściciela) bramki nie
    ma — zachowanie sprzed 20.11. Cisza nocna jest w `polityka.decyzja`."""
    owner = _owner_chat_id()
    if owner is None:
        return True
    try:
        return await wyciszenie.wolno(owner, rodzaj)
    except Exception:
        logger.exception("Bramka wysyłek (%s) — błąd, przepuszczam", rodzaj)
        return True


async def _delivery_alert(context, name, exc):
    """Best-effort alert techniczny; błąd alertu nie zmienia delivery."""
    try:
        await zglos_awarie(name, exc, context.bot)
    except Exception:
        logger.exception("Nie wysłano alertu delivery: %s", name)


async def _set_delivery_uncertain(context, started, exc, error_class=None):
    changed = await db.mark_reminder_delivery_uncertain(
        started["delivery_id"],
        started["token"],
        error_class or type(exc).__name__,
    )
    if changed:
        await _delivery_alert(
            context,
            (f"Niepewna dostawa #{changed['delivery_id']} "
             f"(task #{changed['task_id']})"),
            exc,
        )


async def _finalize_known_delivery(started, message_id, sent_at):
    """Po known success retryuje wyłącznie SQLite, nigdy Telegram send."""
    deadline = datetime.fromisoformat(started["lease_until"])
    while datetime.now(timezone.utc) < deadline:
        try:
            result = await db.finalize_reminder_delivery(
                started["delivery_id"], started["token"], message_id, sent_at)
            return result in ("sent", "already_sent")
        except sqlite3.OperationalError as exc:
            if getattr(exc, "sqlite_errorcode", None) not in (
                    sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                logger.exception(
                    "Finalizacja delivery #%s nie jest retryowalna",
                    started["delivery_id"],
                )
                return False
            # connect(timeout=30) już odczekał na lock; oddaj sterowanie bez busy-loop.
            await asyncio.sleep(0)
        except Exception:
            logger.exception(
                "Finalizacja delivery #%s nie powiodła się",
                started["delivery_id"],
            )
            return False
    logger.error(
        "Finalizacja delivery #%s nie zdążyła przed końcem lease",
        started["delivery_id"],
    )
    return False


async def _tekst_przypomnienia(started):
    """S1: format z numerem („⏰ #661 wziąć koncerte”). Numer pokazywany
    użytkownikowi — dla starego przypomnienia fakturowego numer faktury (24h(d))."""
    try:
        numer = (await _mapa_faktur()).get(started["task_id"])
    except Exception:
        numer = None
    return polityka.tekst_przypomnienia(
        started["task_id"], started["content"],
        started.get("rodzaj") or polityka.UZYTKOWNIKA,
        started.get("numer_dnia") or 1, numer=numer)


async def _deliver_claimed_reminder(context, claim, *, repeat_allowed=True,
                                    ambient_allowed=True, first_allowed=True):
    started = await db.start_reminder_delivery(
        claim["delivery_id"],
        claim["token"],
        datetime.now(timezone.utc).isoformat(),
        repeat_allowed=repeat_allowed,
        ambient_allowed=ambient_allowed,
        first_allowed=first_allowed,
    )
    if started is None:
        return False

    text = await _tekst_przypomnienia(started)
    if started["delivery_kind"] == "ambient":
        rodzaj = "zaczepka"
    else:
        rodzaj = "przypomnienie" if started.get("numer_dnia", 1) <= 1 else "powtorka"

    try:
        wiadomosci = await asyncio.wait_for(
            wyjscie.wyslij(context.bot, started["chat_id"], text, rodzaj,
                           obiekt=f"zadanie:{started['task_id']}",
                           task_id=started["task_id"],
                           schedule_key=started["schedule_key"]),
            timeout=config.REMINDER_SEND_TIMEOUT_SECONDS,
        )
        message = wiadomosci[0]
    except Exception as exc:
        # Ta sama tabela co dotąd (CORE), teraz w jednym miejscu: wyjscie.klasyfikuj_blad.
        klasa, szczegol = wyjscie.klasyfikuj_blad(exc)
        if klasa == "retry_after":
            delay = szczegol
            if not isinstance(delay, timedelta):
                delay = timedelta(seconds=delay)
            suppress_until = (datetime.now(timezone.utc) + delay).isoformat()
            await db.fail_reminder_delivery(
                started["delivery_id"], started["token"],
                "RetryAfter", suppress_until)
        elif klasa == "trwaly":
            await db.fail_reminder_delivery(
                started["delivery_id"], started["token"], szczegol)
            await _delivery_alert(context, f"Reminder delivery {szczegol}", exc)
        elif klasa == "nie_wyslano":
            suppress_until = (
                datetime.now(timezone.utc)
                + timedelta(seconds=config.REMINDER_INTERVAL)
            ).isoformat()
            await db.fail_reminder_delivery(
                started["delivery_id"], started["token"],
                "PoolTimeout", suppress_until)
        else:
            await _set_delivery_uncertain(context, started, exc, szczegol)
        return False

    sent_at = datetime.now(timezone.utc).isoformat()
    await db.zapisz_wyslane(started["chat_id"], "przypomnienie", text)   # 25-4
    finalized = await _finalize_known_delivery(
        started, message.message_id, sent_at)
    if finalized and started["delivery_kind"] == "timed":
        zeruj_serie("job", "Przypomnienia")
    return finalized


async def _recover_reminder_deliveries(context, now_iso):
    for changed in await db.recover_expired_reminder_deliveries(now_iso):
        await _delivery_alert(
            context,
            (f"Niepewna dostawa #{changed['delivery_id']} "
             f"(task #{changed['task_id']})"),
            RuntimeError("wygasł lease rozpoczętej dostawy"),
        )


async def check_reminders(context: ContextTypes.DEFAULT_TYPE):
    try:
        await _recover_reminder_deliveries(
            context, datetime.now(timezone.utc).isoformat())
        owner = _owner_chat_id()
        if owner is not None:
            # Koniec „ucisz na dziś” → jedna wiadomość zbiorcza, zanim cokolwiek
            # innego wyjdzie (inaczej 08:00 = zalew zaległych przypomnień).
            await wyciszenie.zbiorcza_po_koncu(context.bot, owner)
        for task_id, stary, nowy in await db.przesun_nieodhaczone_nawyki(
                datetime.now(timezone.utc).isoformat()):
            logger.info("Nawyk #%s nieodhaczony — termin %s → %s (bez odhaczania)",
                        task_id, stary, nowy)
        while True:
            first_ok = await _bramka("przypomnienie")
            repeat_ok = await _bramka("powtorka")
            claim = await db.claim_due_reminder(
                datetime.now(timezone.utc).isoformat(),
                repeat_allowed=repeat_ok, first_allowed=first_ok,
            )
            if claim is None:
                break
            await _deliver_claimed_reminder(
                context, claim,
                repeat_allowed=await _bramka("powtorka"),
                first_allowed=await _bramka("przypomnienie"),
            )
        await _wyslij_terminy(context.bot, owner)
    except Exception:
        logger.exception("Worker przypomnień przerwany")
        await _delivery_alert(context, "Przypomnienia", sys.exc_info()[1])


async def _wyslij_terminy(bot, owner):
    """S1 (decyzja c/4): jedna wiadomość dzień przed terminem sprawy z maila
    albo faktury. Bramka odmówiła → próba w następnej minucie."""
    if owner is None:
        return
    for obiekt, tekst, do_historii in await terminy.do_wyslania():
        if not await _bramka("termin"):
            return
        await wyjscie.wyslij(bot, owner, tekst, "termin", obiekt=obiekt)
        await db.zapisz_wyslane(owner, "termin", do_historii)
        logger.info("TERMIN: wysłana wiadomość o terminie %s", obiekt)


async def check_ambient(context: ContextTypes.DEFAULT_TYPE):
    """Łagodna inicjatywa: maksymalnie jeden task bez terminu na przebieg."""
    if polityka.w_ciszy(datetime.now(timezone.utc)):
        return
    try:
        now_iso = datetime.now(timezone.utc).isoformat()
        await _recover_reminder_deliveries(context, now_iso)
        claim = await db.claim_ambient_reminder(
            now_iso, first_allowed=await _bramka("zaczepka"))
        if claim is None:
            return
        await _deliver_claimed_reminder(
            context,
            claim,
            ambient_allowed=not polityka.w_ciszy(datetime.now(timezone.utc)),
            first_allowed=await _bramka("zaczepka"),
        )
    except Exception:
        logger.exception("Worker ambient przerwany")
        await _delivery_alert(
            context, "Zaczepki (zadania bez terminu)", sys.exc_info()[1])


# --- Globalny handler błędów (P2-05) -----------------------------------------
# Wiadomości mają swoją zaporę (ROUTE-ERR w llm.route — użytkownik dostaje „⚠️ Błąd”
# zamiast ciszy). Zadania w tle nie mają żadnej: wyjątek w jobie leciał w pustkę.
# Audyt naliczył historycznie 329 błędów pulla WWW i 38 błędów skanera faktur,
# o których Sebastian nie wiedział — przy pracy w tle cisza jest gorsza niż błąd.
# Tu trafia WYŁĄCZNIE to, czego nie złapał nikt niżej: lokalne try/except w jobach
# zostają nietknięte i nadal same obsługują swoje przypadki (żadnego dublowania).

# Ten sam błąd tego samego zadania zgłaszamy najwyżej raz na godzinę. Pull WWW
# chodzi co 30 s, więc bez tłumienia jedna awaria sieci = 2880 wiadomości na dobę.
# Godzina to kompromis: awaria trwała odzywa się co godzinę, więc nie da się o niej
# zapomnieć, a pojedynczy migot daje dokładnie jedno powiadomienie. Licznik
# stłumionych wraca w następnej wiadomości, żeby było widać SKALĘ, a nie sam fakt.
BLAD_COOLDOWN_S = 3600
_ostatnie_bledy: dict = {}      # (źródło, nazwa, typ) -> [moment UTC, ile stłumiono]

# Nazwa joba w PTB -> nazwa, którą widzi Sebastian. „check_web_orders” nic mu nie
# mówi o 7 rano. Tej samej mapy używa on_error i te same nazwy podają lokalne
# zgłoszenia, więc awaria zgłoszona lokalnie ORAZ globalnie ma IDENTYCZNY klucz
# tłumienia i nie daje dwóch wiadomości.
ZADANIA = {
    "check_web_orders": "Pull zleceń ze strony",
    "check_invoices": "Skan faktur",
    "check_reminders": "Przypomnienia",
    "check_ambient": "Zaczepki (zadania bez terminu)",
}


# --- Awaria TRWAŁA kontra migot sieci ----------------------------------------
# 18–21.08 przyszło dziewięć powiadomień o NetworkError w cztery dni i KAŻDE
# dotyczyło zerwania, z którego połączenie podniosło się samo (18.08 03:12:
# polling_action_cb → get_updates, „Bad Gateway” po stronie Telegrama; pull WWW:
# pojedynczy TimeoutError 23:52 i URLError 00:25, po których pull chodził dalej).
# Powiadomienie o czymś, co samo się naprawia, jest szumem — a szum sprawia, że
# przestaje się je czytać i przegapi się awarię prawdziwą. Dlatego dla błędów
# sieciowych powiadamiamy dopiero wtedy, gdy błąd TRWA.
#
# Skład klasy wzięty z tego, co REALNIE występuje w logach agenta
# (log_audyt_14dni.txt, 14 dni), a nie z listy „na oko”:
#   URLError      576× — pull WWW przez urlopen (Connection refused, reset by peer,
#                        urlopen error timed out, SSL handshake timed out),
#   TimeoutError   55× — pull WWW, „The read operation timed out”,
#   NetworkError   13× — polling Telegrama („Bad Gateway”, „httpx.ReadError”);
#                        TimedOut to jego podklasa, wymieniony dla czytelności,
#   ConnectionError     — samodzielnie w logach się nie pojawił (urlopen pakuje go
#                        w URLError), ale zostaje: zerwane TCP z httpx i bibliotek
#                        Google wychodzi jako ConnectionReset/ConnectionAborted.
# socket.timeout NIE ma osobnego wpisu — od Pythona 3.10 to alias TimeoutError
# (serwer: 3.14), więc byłby duplikatem tego samego typu.
#
# Dwa typy są PODKLASAMI powyższych, a migotem nie są — muszą powiadamiać od razu,
# inaczej wyciszylibyśmy je na zawsze:
#   BadRequest — w PTB 22.8 jest podklasą NetworkError (!), a to błąd żądania
#                (38× w logach): zła treść, zły parametr — sam nie mija,
#   HTTPError  — podklasa URLError, ale niesie kod HTTP; 401/403 przy złym sekrecie
#                pulla nie mija samo. Koszt: jedyne wystąpienie z 14 dni („508
#                Insufficient Resource” od hostingu) da powiadomienie od razu.
BLEDY_PRZEJSCIOWE = (NetworkError, TimedOut, URLError, ConnectionError, TimeoutError)
BLEDY_TRWALE = (BadRequest, HTTPError)

# Próg: seria dłuższa niż 10 minut = awaria trwała. Dobrany na realnych danych —
# 13 serii błędów sieciowych z tych samych 14 dni logów (przerwa >2 min = nowa seria):
#   7 serii ≤1 min, 3 serie ≤5 min, 2 serie po 6 i 9 min — wszystkie podniosły się
#     SAME, żadna nie zasługiwała na wiadomość,
#   1 seria 135 min / 272 wystąpienia (23.07 17:08–19:23) — jedyna realna awaria.
# Przy progu 10 min te 14 dni dałoby DOKŁADNIE jedno powiadomienie zamiast trzynastu.
# Próg 5 min wpuszcza z powrotem dwa fałszywe alarmy (6 i 9 min), próg 15 min tylko
# opóźnia reakcję na to, co i tak trwa godzinami.
PRZEJSCIOWY_PROG_S = 600
# Cisza dłuższa niż 3 min kończy serię tam, gdzie sukcesu nie da się przechwycić.
# Ścieżki objęte tłumieniem powtarzają się co ≤60 s, więc przerwa tej długości
# znaczy, że coś w międzyczasie przeszło — to zapas, nie zgadywanie.
PRZEJSCIOWA_PRZERWA_S = 180
_serie_przejsciowe: dict = {}   # (źródło, nazwa, typ) -> [pierwszy, ostatni, ile]

# --- Ile tego wszystkiego trafia do LOGU (audyt 19.11.2026) ------------------
# W journalu z 72 dni stało 949 nagłówków „Traceback”, a realnych zdarzeń było
# 428: jedno mignięcie sieci zapisuje łańcuch wyjątków, czyli 2–4 bloki po ~30
# linii (zmierzone na 18.11 22:05:23: httpcore.ReadError → httpx.ReadError →
# telegram.error.NetworkError, linie 12–102 jednego zdarzenia). Dwa skupiska
# pulla z 16.10 to 77 tracebacków o jednej i tej samej treści. Log przestaje być
# czytelny, a każdy audyt musi najpierw odsiewać duplikaty.
#
# Dlatego: PEŁNY traceback dostaje błąd TRWAŁY i pierwszy błąd w serii
# przejściowej, a każdy kolejny — jedną linię WARNING z typem i numerem w serii.
# Koniec serii zamyka linia podsumowania (ile, jak długo), żeby SKALA została
# widoczna bez tracebacków.
#
# Serie LOGU są liczone OSOBNO od serii POWIADOMIEŃ (`_serie_przejsciowe`).
# To nie jest dublowanie: tamte decydują, kiedy zawracać głowę Sebastianowi,
# mają własne progi (PRZEJSCIOWY_PROG_S, BLAD_COOLDOWN_S) i ani jeden z nich tu
# się nie zmienia. Gdyby logowanie wołało `_seria_przejsciowa`, każdy błąd
# liczyłby się dwa razy i powiadomienia przyszłyby wcześniej, niż mówi próg.
# Odstęp dzielący serie jest ten sam (PRZEJSCIOWA_PRZERWA_S), bo to ta sama
# obserwacja: przerwa dłuższa niż 3 min przy błędach sypiących co ≤60 s znaczy,
# że w międzyczasie coś przeszło.
_serie_logu: dict = {}          # (źródło, nazwa, typ) -> [pierwszy, ostatni, ile]
# `_pull_web_orders_sync` chodzi w osobnym wątku (asyncio.to_thread), a on_error
# w pętli zdarzeń — bez zamka numer w serii mógłby się przekłamać.
_ZAMEK_LOGU = threading.Lock()


def _opis_wyjatku(wyjatek):
    """Typ wyjątku, a przy URLError także powód („timed out”, tekst SSL).

    Powód jest bezpieczny: `URLError.reason` niesie opis błędu gniazda, nigdy
    adresu endpointu ani sekretu (P0-05 — do Telegrama i tak idzie sam typ)."""
    opis = type(wyjatek).__name__
    powod = getattr(wyjatek, "reason", None)
    if powod is not None and not isinstance(wyjatek, HTTPError):
        tekst = str(powod).strip()
        if tekst:
            opis = f"{opis}: {tekst[:120]}"
    return opis


def _podsumuj_serie_logu(klucz, wpis):
    """Jedna linia na koniec serii — ile błędów, od kiedy do kiedy."""
    zrodlo, nazwa, typ = klucz
    pierwszy, ostatni, ile = wpis
    if ile < 2:
        return                      # pojedynczy błąd ma już swój traceback
    minuty = max(1, int((ostatni - pierwszy).total_seconds() // 60))
    logger.warning(
        "SIEĆ-KONIEC-SERII: %s %s → %s ×%d, %s–%s (%d min)",
        zrodlo, nazwa, typ, ile,
        pierwszy.astimezone().strftime("%H:%M:%S"),
        ostatni.astimezone().strftime("%H:%M:%S"), minuty,
    )


def zamknij_serie_logu(zrodlo=None, nazwa=None, teraz=None):
    """Zamyka serie logu: wskazaną ścieżkę albo wszystkie przeterminowane.

    Wołana z dwóch miejsc: po UDANYM przebiegu pulla (wtedy koniec serii jest
    pewny) i cyklicznie z tego samego joba (wtedy kończy ją przerwa dłuższa niż
    PRZEJSCIOWA_PRZERWA_S — dla pollingu Telegrama innego sygnału nie ma, co
    opisuje `zeruj_serie`). Linia podsumowania niesie własny zakres godzin, więc
    wypisanie jej z opóźnieniem niczego nie myli."""
    teraz = teraz or datetime.now(timezone.utc)
    with _ZAMEK_LOGU:
        do_zamkniecia = [
            k for k, w in _serie_logu.items()
            if (zrodlo is None
                or (k[0] == zrodlo and (nazwa is None or k[1] == nazwa)))
            and (zrodlo is not None
                 or (teraz - w[1]).total_seconds() > PRZEJSCIOWA_PRZERWA_S)
        ]
        zamykane = [(k, _serie_logu.pop(k)) for k in do_zamkniecia]
    for klucz, wpis in zamykane:
        _podsumuj_serie_logu(klucz, wpis)


def zaloguj_blad(zrodlo, nazwa, wyjatek, komunikat, dodatek="",
                 traceback_dla_pierwszego=True):
    """Jedno miejsce decyzji: pełny traceback czy jedna linia WARNING.

    Zwraca True, gdy poszedł pełny traceback. `traceback_dla_pierwszego=False`
    oznacza „traceback wyłącznie dla błędu trwałego” — tak chodzi pull WWW
    (decyzja 19.11.2026): tam cała informacja diagnostyczna mieści się w typie
    i powodzie, a 136 identycznych tracebacków z 16.10 nie dołożyło nic ponad to,
    co mówi linia podsumowania."""
    przejsciowy = _czy_przejsciowy(wyjatek)
    if not przejsciowy:
        logger.error("%s → %s%s", komunikat, type(wyjatek).__name__, dodatek,
                     exc_info=wyjatek)
        return True

    teraz = datetime.now(timezone.utc)
    klucz = (zrodlo, nazwa, type(wyjatek).__name__)
    with _ZAMEK_LOGU:
        wpis = _serie_logu.get(klucz)
        stara = None
        if wpis is None or (teraz - wpis[1]).total_seconds() > PRZEJSCIOWA_PRZERWA_S:
            stara = wpis                    # poprzednia seria tej ścieżki — do podsumowania
            wpis = [teraz, teraz, 0]
            _serie_logu[klucz] = wpis
        wpis[1] = teraz
        wpis[2] += 1
        numer = wpis[2]
    if stara is not None:
        _podsumuj_serie_logu(klucz, stara)

    if numer == 1 and traceback_dla_pierwszego:
        logger.error("%s → %s%s", komunikat, _opis_wyjatku(wyjatek), dodatek,
                     exc_info=wyjatek)
        return True
    logger.warning("%s → %s%s (%d. w serii)", komunikat, _opis_wyjatku(wyjatek),
                   dodatek, numer)
    return False


PULL_ZAPYTANIE = "Pull zleceń ze strony (zapytanie)"
# Tłumienie migotów obowiązuje WYŁĄCZNIE tam, gdzie nieudany przebieg ponawia się
# sam w ciągu minut — tylko tam „poczekaj, może samo przejdzie” jest prawdziwe:
#   ("inne", "-")     — polling Telegrama (get_updates); on_error nie dostaje przy
#                       nim ani update, ani joba, stąd takie źródło. To dokładnie
#                       ścieżka z 18.08 03:12,
#   pull WWW          — co 30 s (config.MSGATES_PULL_INTERVAL),
#   przypomnienia     — co 60 s (config.REMINDER_INTERVAL); pewny brak wysyłki
#                       zapisuje failed, a uncertain nie jest ślepo ponawiany.
# Reszta powiadamia natychmiast, jak dotąd. Świadomie POZA tłumieniem:
#   skan faktur — raz na dobę: błąd sieci to nie migot, tylko utracony skan (i tak
#     nigdy nie uzbierałby 10-minutowej serii, więc tłumienie = wieczna cisza),
#   zaczepki — co godzinę, ten sam powód,
#   generowanie oferty i potwierdzenie z pulla — jednorazowe dla danego zlecenia,
#     nikt ich nie ponawia; cicha strata oferty jest gorsza niż jedna wiadomość,
#   obsługa wiadomości (źródło „handler”) — jednorazowa, użytkownik czeka na odpowiedź.
SCIEZKI_PONAWIANE = {
    ("inne", "-"),
    ("job", PULL_ZAPYTANIE),
    ("job", "Przypomnienia"),
}


def _czy_przejsciowy(wyjatek):
    """Czy to błąd sieci, który zwykle mija sam — a nie trwały błąd żądania."""
    return (isinstance(wyjatek, BLEDY_PRZEJSCIOWE)
            and not isinstance(wyjatek, BLEDY_TRWALE))


def _seria_przejsciowa(klucz):
    """Dopisuje wystąpienie do serii i mówi, czy seria trwa dłużej niż próg.

    Zwraca (czy_awaria_trwala, ile minut trwa, ile było wystąpień)."""
    teraz = datetime.now(timezone.utc)
    wpis = _serie_przejsciowe.get(klucz)
    if wpis is None or (teraz - wpis[1]).total_seconds() > PRZEJSCIOWA_PRZERWA_S:
        wpis = [teraz, teraz, 0]      # pierwsze wystąpienie albo seria po przerwie
        _serie_przejsciowe[klucz] = wpis
    wpis[1] = teraz
    wpis[2] += 1
    trwa = (teraz - wpis[0]).total_seconds()
    return trwa > PRZEJSCIOWY_PROG_S, int(trwa // 60), wpis[2]


def zeruj_serie(zrodlo, nazwa):
    """Udany przebieg = seria przerwana, licznik od zera.

    Bez tego migoty z różnych dni zsumowałyby się w jeden fałszywy alarm. Zeruje
    WSZYSTKIE typy błędów tej ścieżki: jak przebieg przeszedł, to przeszedł —
    niezależnie od tego, czym sypał wcześniej.

    OGRANICZENIE, wprost: dla POLLINGU Telegrama takiego miejsca NIE MA. Udane
    get_updates nie woła niczego, co widzi bot.py (PTB obsługuje je wewnątrz
    Updater._network_loop_retry), a error handler dostaje wyłącznie błędy. Tam
    serię kończy PRZERWA: brak kolejnego błędu przez PRZEJSCIOWA_PRZERWA_S znaczy,
    że w międzyczasie coś przeszło. Przy błędach sypiących co ≤60 s to rozróżnienie
    jest pewne. Gdyby okazało się za słabe, następnym krokiem jest własny podgląd
    ruchu updateów (handler w grupie -1 zeruje serię pollingu, bo skoro update
    przyszedł, to sieć żyje) — a nie dopisywanie się do wnętrza PTB."""
    for klucz in [k for k in _serie_przejsciowe if k[0] == zrodlo and k[1] == nazwa]:
        del _serie_przejsciowe[klucz]


def _czy_powiadomic(klucz):
    """(czy wysłać teraz, ile powtórzeń stłumiono od ostatniego powiadomienia)."""
    teraz = datetime.now(timezone.utc)
    wpis = _ostatnie_bledy.get(klucz)
    if wpis is None or (teraz - wpis[0]).total_seconds() >= BLAD_COOLDOWN_S:
        stlumione = wpis[1] if wpis else 0
        _ostatnie_bledy[klucz] = [teraz, 0]
        return True, stlumione
    wpis[1] += 1
    return False, wpis[1]


async def on_error(update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Ostatnia zapora: wyjątek, którego nie obsłużył nikt niżej.

    Do logu idzie pełny traceback (diagnostyka błędu, nie dane użytkownika),
    na Telegram — sama nazwa zadania i typ wyjątku. Treść wiadomości nie trafia
    nigdzie: z update bierzemy wyłącznie jej ROZMIAR przez redaguj() (P0-05)."""
    try:
        wyjatek = context.error
        job = getattr(context, "job", None)
        if job is not None:                      # PTB: process_error(None, exc, job=…)
            zrodlo = "job"
            # W LOGU zostaje nazwa surowa (taka jest w kodzie i po niej się grepuje),
            # w POWIADOMIENIU idzie nazwa zrozumiała dla człowieka. Klucz tłumienia
            # bierze przyjazną — tę samą, którą podają zgłoszenia lokalne.
            do_logu = getattr(job, "name", None) or "(bez nazwy)"
            nazwa = ZADANIA.get(do_logu, do_logu)
        elif isinstance(update, Update):
            zrodlo = "handler"
            czat = update.effective_chat
            nazwa = do_logu = f"chat_id={czat.id}" if czat is not None else "(bez czatu)"
        else:
            zrodlo, nazwa, do_logu = "inne", "-", "-"

        rozmiar = ""
        if isinstance(update, Update) and update.effective_message is not None:
            rozmiar = f" tekst={redaguj(update.effective_message.text or '')}"
        # Pierwszy błąd w serii i każdy błąd trwały — pełny traceback; kolejne
        # w serii — jedna linia WARNING z tym samym prefiksem (grepy zostają).
        zaloguj_blad(zrodlo, do_logu, wyjatek,
                     f"BLAD-GLOBALNY: {zrodlo} {do_logu}", rozmiar)

        await _powiadom_o_awarii(context.bot, zrodlo, nazwa, wyjatek)
    except Exception:
        # Błąd w obsłudze błędu nie może wywalić bota — to ostatnia warstwa.
        logger.exception("BLAD-GLOBALNY: nie udało się obsłużyć błędu")


async def _powiadom_o_awarii(bot, zrodlo, nazwa, wyjatek):
    """Jedno miejsce, w którym powstaje powiadomienie o awarii.

    Wspólne dla on_error (wyjątek, który uciekł) i zglos_awarie (wyjątek złapany
    lokalnie) — ten sam klucz tłumienia, to samo okno, ten sam licznik. Dwa
    równoległe mechanizmy oznaczałyby, że pull WWW co 30 s i tak zasypie czat.
    Do wiadomości idzie TYP wyjątku, nigdy jego komunikat: ten potrafi nieść
    adres e-mail albo URL (P0-05)."""
    owner = _owner_chat_id()
    if owner is None:
        logger.warning("AWARIA: brak OWNER_CHAT_ID — samo logowanie, bez powiadomienia")
        return False
    klucz = (zrodlo, nazwa, type(wyjatek).__name__)
    trwanie = ""
    if _czy_przejsciowy(wyjatek) and (zrodlo, nazwa) in SCIEZKI_PONAWIANE:
        trwala, minuty, ile = _seria_przejsciowa(klucz)
        if not trwala:
            # Migot. Log z tracebackiem już poszedł i to on pokazuje SKALĘ —
            # powiadomienia nie ma, bo ta ścieżka ponawia się sama.
            return False
        trwanie = f"\nTrwa od {minuty} min, wystąpień: {ile}."
    wyslac, stlumione = _czy_powiadomic(klucz)
    if not wyslac:
        return False
    co = f"Zadanie w tle „{nazwa}”" if zrodlo == "job" else "Obsługa wiadomości"
    tekst = (f"⚠️ {co} przerwane błędem: {type(wyjatek).__name__}{trwanie}\n"
             f"Szczegóły w logu: journalctl -u agent -n 50")
    if stlumione:
        tekst += f"\nOd poprzedniego powiadomienia: {stlumione} takich samych."
    tekst += f"\n(kolejne takie same wyciszam na {BLAD_COOLDOWN_S // 60} min)"
    await wyjscie.wyslij(bot, owner, tekst, "awaria")
    return True


async def zglos_awarie(nazwa, wyjatek, bot=None):
    """Zgłasza awarię z miejsca, w którym wyjątek jest łapany LOKALNIE.

    Takie wyjątki NIE docierają do on_error — lokalne `except` je połyka, więc
    kończyły się w journalctl i nikt się o nich nie dowiadywał (audyt: 329 błędów
    pulla WWW i 38 błędów skanera faktur). Wołana OBOK istniejącego
    logger.exception: niczego nie ponawia, nie przerywa i nie zmienia przepływu.

    bot jest osobnym argumentem, bo bez niego nie ma czym wysłać wiadomości,
    a moduł nie trzyma globalnej referencji do Application."""
    try:
        if bot is None:
            logger.debug("AWARIA „%s”: brak obiektu bota — samo logowanie", nazwa)
            return
        await _powiadom_o_awarii(bot, "job", nazwa, wyjatek)
    except Exception:
        logger.exception("AWARIA: nie udało się zgłosić awarii „%s”", nazwa)


async def on_startup(app: Application):
    await db.init_db()
    logger.info("Baza gotowa.")
    if _owner_chat_id() is None:
        logger.error(
            "OWNER_CHAT_ID puste lub nieliczbowe — bot ODRZUCA wszystkie wejścia "
            "(deny-by-default). Ustaw OWNER_CHAT_ID w .env."
        )
    _wczytaj_strefe_z_bazy()
    _reconcile_invoice_daily_job(app.job_queue, config.TIMEZONE)
    # Brief rejestrujemy TUTAJ, nie w main(): run_daily wiąże godzinę ze strefą
    # w momencie rejestracji, a strefa z bazy jest znana dopiero po powyższym
    # odczycie. Rejestracja w main() dałaby brief o godzinie z .env.
    zarejestruj_brief_dzienny(app.job_queue)
    zarejestruj_brief_tygodniowy(app.job_queue)
    zarejestruj_monitor_poczty(app.job_queue)
    zarejestruj_autopoprawki(app.job_queue)


def _wczytaj_strefe_z_bazy():
    """Strefa zapisana komendą („używaj czasu London”) ma pierwszeństwo przed .env.

    .env jest wartością POCZĄTKOWĄ — obowiązuje, dopóki nikt nie ustawił strefy
    komendą. Bez tego odczytu ustawienie przeżywałoby restart tylko w bazie, a agent
    po restarcie liczyłby godziny po staremu (dokładnie ten błąd dał złą godzinę
    nękania 5.08)."""
    owner = (config.OWNER_CHAT_ID or "").strip()
    if not owner:
        return
    try:
        zapisana = db.read_setting_sync(int(owner), "timezone")
    except (TypeError, ValueError):
        logger.warning("OWNER_CHAT_ID nie jest liczbą — pomijam strefę z bazy")
        return
    if not zapisana:
        return
    try:
        config.TIMEZONE = ZoneInfo(zapisana)
        logger.info("Strefa z bazy: %s (nadpisuje .env)", zapisana)
    except Exception:
        logger.exception("Zapisana strefa %r jest nieprawidłowa — zostaje z .env",
                         zapisana)

async def wyslij_brief_dzienny(context: ContextTypes.DEFAULT_TYPE):
    """Wieczorny brief „co jutro”. Cisza przy pustym jutrze jest POPRAWNA."""
    odbiorca = _owner_chat_id()
    if odbiorca is None:
        logger.warning("BRIEF: brak OWNER_CHAT_ID — nie ma dokąd wysyłać")
        return
    if brief.dzienny_ustepuje_tygodniowce():
        logger.info("BRIEF: brief dzienny pominięty — tygodniówka")
        return
    try:
        tekst = await brief.zloz_brief_dzienny(odbiorca)
        if tekst is None:
            logger.info("BRIEF: cisza (jutro pusto)")
            return
        znacznik = brief.znacznik_dzienny()
        if not await brief.zajmij_wysylke(odbiorca, brief.KLUCZ_DZIENNY, znacznik):
            logger.info("BRIEF: już wysłany na %s — pomijam", znacznik)
            return
        await wyjscie.wyslij(context.bot, odbiorca, tekst, "brief")
        await db.zapisz_wyslane(odbiorca, "brief", tekst)                    # 25-4
        logger.info("BRIEF: wysłany (%d wierszy)", brief.liczba_wierszy(tekst))
    except Exception:
        logger.exception("BRIEF: nie wysłany")
        await zglos_awarie("Wieczorny brief", sys.exc_info()[1], context.bot)


def zarejestruj_brief_dzienny(job_queue):
    """Dokłada wieczorny brief do kolejki; zwraca zadanie albo None.

    Brak OWNER_CHAT_ID albo BRIEF_ENABLED=false = zadanie się NIE rejestruje
    i mówi o tym raz przy starcie. Cicha rejestracja joba, który nie ma dokąd
    wysyłać, to usterka niewidoczna aż do wieczora."""
    if not config.BRIEF_ENABLED:
        logger.info("BRIEF: wyłączony (BRIEF_ENABLED=false).")
        return None
    if _owner_chat_id() is None:
        logger.warning(
            "BRIEF: nieaktywny — brak OWNER_CHAT_ID, nie ma dokąd wysyłać.")
        return None
    zadanie = job_queue.run_daily(
        wyslij_brief_dzienny,
        time=time(config.BRIEF_HOUR, 0, tzinfo=config.TIMEZONE),
        name=BRIEF_DAILY_JOB_NAME,
    )
    logger.info("BRIEF: codziennie o %02d:00 (%s) na chat_id=%s",
                config.BRIEF_HOUR, config.TIMEZONE.key, _owner_chat_id())
    return zadanie


BRIEF_DAILY_JOB_NAME = "brief_dzienny"
WEEKLY_BRIEF_JOB_NAME = "brief_tygodniowy"


async def wyslij_brief_tygodniowy(context: ContextTypes.DEFAULT_TYPE):
    """Brief na nadchodzący tydzień. Tu NIE MA ciszy — pusty tydzień mówi, że
    jest pusty, bo cisza raz na siedem dni jest nie do odróżnienia od joba,
    który się nie wykonał."""
    odbiorca = _owner_chat_id()
    if odbiorca is None:
        logger.warning("BRIEF-T: brak OWNER_CHAT_ID — nie ma dokąd wysyłać")
        return
    try:
        tekst = await brief.zloz_brief_tygodniowy(odbiorca)
        znacznik = brief.znacznik_tygodniowy()
        if not await brief.zajmij_wysylke(odbiorca, brief.KLUCZ_TYGODNIOWY, znacznik):
            logger.info("BRIEF-T: już wysłany na tydzień od %s — pomijam", znacznik)
            return
        await wyjscie.wyslij(context.bot, odbiorca, tekst, "brief_t")
        await db.zapisz_wyslane(odbiorca, "brief_t", tekst)                  # 25-4
        logger.info("BRIEF-T: wysłany (%d wierszy)", brief.liczba_wierszy(tekst))
    except Exception:
        logger.exception("BRIEF-T: nie wysłany")
        await zglos_awarie("Brief tygodniowy", sys.exc_info()[1], context.bot)


def zarejestruj_brief_tygodniowy(job_queue):
    """Dokłada brief tygodniowy; zwraca zadanie albo None.

    `days` idzie w konwencji PTB (0=niedziela) — przeliczone w config na
    WEEKLY_BRIEF_DAY_PTB, patrz komentarz o dwóch konwencjach."""
    if not config.WEEKLY_BRIEF_ENABLED:
        logger.info("BRIEF-T: wyłączony (WEEKLY_BRIEF_ENABLED=false).")
        return None
    if _owner_chat_id() is None:
        logger.warning(
            "BRIEF-T: nieaktywny — brak OWNER_CHAT_ID, nie ma dokąd wysyłać.")
        return None
    zadanie = job_queue.run_daily(
        wyslij_brief_tygodniowy,
        time=time(config.WEEKLY_BRIEF_HOUR, 0, tzinfo=config.TIMEZONE),
        days=(config.WEEKLY_BRIEF_DAY_PTB,),
        name=WEEKLY_BRIEF_JOB_NAME,
    )
    logger.info("BRIEF-T: w %s o %02d:00 (%s) na chat_id=%s",
                brief.DNI_TYGODNIA[config.WEEKLY_BRIEF_DAY],
                config.WEEKLY_BRIEF_HOUR, config.TIMEZONE.key,
                _owner_chat_id())
    return zadanie


async def check_invoices(context: ContextTypes.DEFAULT_TYPE):
    """Codzienny skan faktur o 18:00: wykrywa, archiwizuje, tworzy przypomnienia,
    wysyła podsumowanie właścicielowi na Telegram."""
    owner = config.OWNER_CHAT_ID
    try:
        await invoices.scan_invoices(bot=context.bot, owner_chat_id=owner)
    except Exception:
        logger.exception("Skan faktur (18:00) nie powiódł się")
        await zglos_awarie("Skan faktur", sys.exc_info()[1], context.bot)


INVOICE_DAILY_JOB_NAME = "check_invoices"
AUTOPOPRAWKI_JOB_NAME = "autopoprawki"


async def przeglad_autopoprawek(context: ContextTypes.DEFAULT_TYPE):
    """Nocny przegląd tur (27b). Bez wiadomości: wynik to linia INFO i wiersze
    `kandydat_auto` w `korekty`. Wyjątek nie może zabić joba — tylko log."""
    odbiorca = _owner_chat_id()
    if odbiorca is None:
        return
    try:
        await autopoprawki.przejrzyj(odbiorca)
    except Exception:
        logger.exception("AUTOPOPRAWKI: przegląd nie powiódł się")


def zarejestruj_autopoprawki(job_queue):
    """Dokłada nocny przegląd o AUTOPOPRAWKI_HOUR; zwraca zadanie albo None.
    Jak brief: bez OWNER_CHAT_ID (tam leży znacznik postępu) albo przy
    AUTOPOPRAWKI_ENABLED=false — nie."""
    if not config.AUTOPOPRAWKI_ENABLED:
        logger.info("AUTOPOPRAWKI: wyłączone (AUTOPOPRAWKI_ENABLED=false).")
        return None
    if _owner_chat_id() is None:
        logger.warning("AUTOPOPRAWKI: nieaktywne — brak OWNER_CHAT_ID.")
        return None
    zadanie = job_queue.run_daily(
        przeglad_autopoprawek,
        time=time(config.AUTOPOPRAWKI_HOUR, 0, tzinfo=config.TIMEZONE),
        name=AUTOPOPRAWKI_JOB_NAME,
    )
    logger.info("AUTOPOPRAWKI: codziennie o %02d:00 (%s)",
                config.AUTOPOPRAWKI_HOUR, config.TIMEZONE.key)
    # 27b(3): jednorazowy przegląd wsteczny; po pierwszym udanym przebiegu
    # znacznik `autopoprawki_wstecz=done` robi z tego no-op.
    job_queue.run_once(przeglad_wsteczny_autopoprawek, when=120,
                       name=AUTOPOPRAWKI_JOB_NAME + "_wstecz")
    # 27k(5): jednorazowy PONOWNY przegląd całej tabeli nowymi sygnałami
    # (SPÓR, UPÓR, rozszerzone ODMOWY/SPRZECIWY). Własny znacznik
    # `autopoprawki_ponownie_27k` — po pierwszym przebiegu no-op. 180 s, żeby
    # nie nachodził na przebieg wsteczny 27b (120 s).
    job_queue.run_once(przeglad_ponowny_27k, when=180,
                       name=AUTOPOPRAWKI_JOB_NAME + "_27k")
    return zadanie


async def przeglad_wsteczny_autopoprawek(context: ContextTypes.DEFAULT_TYPE):
    odbiorca = _owner_chat_id()
    if odbiorca is None:
        return
    try:
        await autopoprawki.przebieg_wsteczny(odbiorca)
    except Exception:
        logger.exception("AUTOPOPRAWKI: przebieg wsteczny nie powiódł się")


async def przeglad_ponowny_27k(context: ContextTypes.DEFAULT_TYPE):
    odbiorca = _owner_chat_id()
    if odbiorca is None:
        return
    try:
        await autopoprawki.przebieg_ponowny_27k(odbiorca)
    except Exception:
        logger.exception("AUTOPOPRAWKI 27k: przegląd ponowny nie powiódł się")


MAIL_WATCH_JOB_NAME = "check_mail"


async def check_mail(context: ContextTypes.DEFAULT_TYPE):
    """Monitor poczty (25-1): nowe ważne maile + pilnowanie odpowiedzi."""
    odbiorca = _owner_chat_id()
    if odbiorca is None:
        return
    # Błędy (punkt 7) obsługuje cykl_bezpieczny: WARNING, a trzeci z rzędu → jedna linia.
    await mail_watch.cykl_bezpieczny(context.bot, odbiorca)


def zarejestruj_monitor_poczty(job_queue):
    """Dokłada check_mail co MAIL_WATCH_INTERVAL_MIN; zwraca zadanie albo None.
    Tak jak brief: bez OWNER_CHAT_ID albo przy MAIL_WATCH_ENABLED=false — nie."""
    if not config.MAIL_WATCH_ENABLED:
        logger.info("MAIL: monitor wyłączony (MAIL_WATCH_ENABLED=false).")
        return None
    if _owner_chat_id() is None:
        logger.warning("MAIL: monitor nieaktywny — brak OWNER_CHAT_ID.")
        return None
    zadanie = job_queue.run_repeating(
        check_mail, interval=config.MAIL_WATCH_INTERVAL_MIN * 60, first=90,
        name=MAIL_WATCH_JOB_NAME,
    )
    logger.info("MAIL: monitor co %d min, skrzynki: %s",
                config.MAIL_WATCH_INTERVAL_MIN, ", ".join(config.MAIL_WATCH_ACCOUNTS))
    return zadanie


def _reconcile_invoice_daily_job(job_queue, tz):
    """Zapewnij dokładnie jeden skaner faktur o 18:00 w podanej strefie.

    PTB ``Job.job`` udostępnia publiczny ``apscheduler.job.Job``. Jego publiczne
    ``reschedule`` zmienia trigger istniejącego joba w miejscu, więc przy live
    zmianie nie powstaje ani luka bez joba, ani drugi aktywny skaner.
    """
    jobs = tuple(job_queue.get_jobs_by_name(INVOICE_DAILY_JOB_NAME))
    if jobs:
        keeper = jobs[0]
        keeper.job.reschedule(
            "cron",
            day_of_week="sun,mon,tue,wed,thu,fri,sat",
            hour=18,
            minute=0,
            second=0,
            timezone=tz,
        )
        for duplicate in jobs[1:]:
            duplicate.schedule_removal()
        return keeper
    return job_queue.run_daily(
        check_invoices,
        time=time(hour=18, minute=0, tzinfo=tz),
        name=INVOICE_DAILY_JOB_NAME,
    )


def main():
    app = (
        Application.builder()
        .token(config.TELEGRAM_TOKEN)
        .post_init(on_startup)
        .build()
    )
    # Ostatnia zapora dla wyjątków, których nie złapał nikt niżej (P2-05).
    app.add_error_handler(on_error)
    # Grupa -1: kontrola właściciela przed wszystkim innym (P0-01).
    app.add_handler(TypeHandler(Update, _guard_owner), group=-1)
    app.add_handler(CommandHandler("start", start))
    app.add_handler(MessageHandler(filters.VOICE | filters.AUDIO, handle_voice))
    app.add_handler(MessageHandler(filters.PHOTO, handle_photo))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_text))

    app.job_queue.run_repeating(
        check_reminders, interval=config.REMINDER_INTERVAL, first=10
    )
    app.job_queue.run_repeating(
        check_ambient, interval=config.AMBIENT_INTERVAL, first=120
    )
    # Daily skaner jest rejestrowany dopiero w on_startup, po odczycie timezone
    # z DB. Rejestracja tutaj wiązałaby trigger ze strefą z .env.
    # Zlecenia ze strony (kolejka -> pull). Tylko gdy skonfigurowany URL endpointu.
    if config.MSGATES_PULL_URL and config.MSGATES_PULL_SECRET:
        app.job_queue.run_repeating(
            check_web_orders, interval=config.MSGATES_PULL_INTERVAL, first=20
        )
        logger.info("Pull zleceń ze strony włączony (co %ss).", config.MSGATES_PULL_INTERVAL)
    else:
        logger.info("Pull zleceń ze strony wyłączony (brak MSGATES_PULL_URL/SECRET).")

    logger.info("Agent startuje (polling)…")
    app.run_polling(allowed_updates=Update.ALL_TYPES)


if __name__ == "__main__":
    main()
