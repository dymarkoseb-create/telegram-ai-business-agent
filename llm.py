"""Whisper (mowa → tekst) + router GPT (function calling, tryb agentowy).

Router pokazuje GPT wszystkie zarejestrowane narzędzia. GPT wybiera narzędzie,
my je wykonujemy. Narzędzia "final" (zadania, przypomnienia) zwracają gotową
odpowiedź od razu — tanio, jedno zapytanie. Narzędzia nie-final (search_notes)
oddają swój wynik z powrotem do GPT, który na jego podstawie odpowiada lub
wykonuje prośbę użytkownika (np. rozwija notatkę). Pętla ma twardy limit kroków.
"""
import asyncio
import json
import logging
import os
import re
import unicodedata
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from openai import AsyncOpenAI, APIConnectionError, APITimeoutError

import config
import database as db
from tools.base import REGISTRY, compile_parameters, openai_tools

logger = logging.getLogger(__name__)

# TIMEOUT — bez niego SDK czeka domyślnie 600 s i ponawia 2×. 16.07 jedno zawieszone
# wywołanie zablokowało bota na 30 minut (PTB przetwarza wiadomości po kolei, więc
# stanęła cała kolejka). 45 s × 2 próby = najgorszy przypadek ~90 s zamiast pół godziny.
client = AsyncOpenAI(api_key=config.OPENAI_API_KEY, timeout=45.0, max_retries=1)

# Transkrypcja dłuższej głosówki może trwać dłużej niż routing — własny, luźniejszy limit.
_client_audio = client.with_options(timeout=120.0)

# Stan jednej trasy, izolowany także przy równoległych wiadomościach. Flaga oznacza,
# że handler narzędzia już wystartował, więc jego częściowego skutku nie da się wykluczyć.
_ROUTE_TOOL_STARTED = ContextVar("route_tool_started", default=False)

# Zadanie 27a: ślad bieżącej tury do tabeli `tury` — wywołane narzędzia (argumenty
# skrócone i zakryte), id wstrzykniętych przykładów z korekt i flaga „nie zapisuj”
# (sam skrót „źle” i odpowiedź kategorią nie są turami do poprawiania).
# Domyślnie None: harness woła `_route_inner` wprost i nic nie notuje.
_TURA = ContextVar("tura", default=None)

# Treści maili i notatek nie trafiają do `tury` wcale; zapytania o maile tylko
# w skrócie, bo bywają cytatem z treści.
_ZAKRYTE_ARGUMENTY = {"body", "text", "gist"}
_KROTKIE_ZAPYTANIA = {"search_emails", "read_email"}
_LIMIT_ARGUMENTU = 120
_LIMIT_ZAPYTANIA_MAILA = 60


def _skrot_argumentow(nazwa, args) -> dict:
    wynik = {}
    for klucz, wartosc in (args or {}).items():
        if klucz in _ZAKRYTE_ARGUMENTY:
            wynik[klucz] = "<zakryte>"
            continue
        tekst = (wartosc if isinstance(wartosc, str)
                 else json.dumps(wartosc, ensure_ascii=False))
        limit = (_LIMIT_ZAPYTANIA_MAILA
                 if klucz == "query" and nazwa in _KROTKIE_ZAPYTANIA
                 else _LIMIT_ARGUMENTU)
        wynik[klucz] = tekst[:limit]
    return wynik


def _zanotuj_narzedzie(nazwa, args):
    tura = _TURA.get()
    if tura is not None:
        tura["narzedzia"].append({"tool": nazwa,
                                  "args": _skrot_argumentow(nazwa, args)})

MAX_STEPS = 4   # bezpiecznik: ile rund narzędzie→model w jednej wiadomości
MAX_TOOL_EXECUTIONS_PER_ROUTE = 8
_TOOL_EXECUTION_LIMIT_RESULT = "tool_execution_limit_reached"

SIDE_EFFECT_TOOLS = frozenset({
    "add_task",
    "complete_task",
    "snooze_task",
    "update_task",
    "add_to_list",
    "update_list_item",
    "remove_list_item",
    "cancel_recurring",
    "save_note",
    "propose_topics",
    "write_post",
    "ustaw_strefe",
    "draft_event",
    "draft_move",
    "draft_delete",
    "save_pending_event",
    "draft_email",
    "draft_reply",
    "mark_invoice_paid",
    "invalidate_invoice_reminder",
    "scan_invoices_now",
    "add_supplier",
    "delete_supplier",
    "fix_quote",
})


# --- REDAKCJA LOGÓW (P0-05) --------------------------------------------------
# Jedno miejsce, w którym zapada decyzja „logować treść czy nie”. Warunków nie
# rozsypujemy po pliku: włączenie diagnostyki to jedna zmienna w .env, a nie
# przegląd wszystkich wywołań loggera. Domyślnie w journalctl zostaje sam fakt
# zdarzenia i jego rozmiar — nazwa narzędzia, nazwy pól, długość tekstu.

def _znaki(n):
    """'1 znak' / '62 znaki' / '105 znaków' — poprawna odmiana w logu."""
    if n == 1:
        return "1 znak"
    if 2 <= n % 10 <= 4 and not 12 <= n % 100 <= 14:
        return f"{n} znaki"
    return f"{n} znaków"


def redaguj(value, limit=300):
    """Treść do logu: pełna TYLKO przy config.LOG_CONTENT, inaczej sam rozmiar."""
    text = "" if value is None else str(value)
    if config.LOG_CONTENT:
        return text.replace("\n", " | ")[:limit]
    return f"<{_znaki(len(text))}>"


def redaguj_args(arguments):
    """Argumenty narzędzia bez wartości: 'add_to_list args=[items(2), list_name]'.

    Widać, które pola model wypełnił i ile pozycji przekazał — czyli to, czego
    trzeba do oceny routingu — ale nie widać, CO w nich było."""
    if config.LOG_CONTENT:
        return redaguj(arguments, limit=500)
    surowe = arguments or ""
    try:
        dane = json.loads(surowe or "{}")
    except (ValueError, TypeError):
        return f"[nieparsowalne, {_znaki(len(surowe))}]"
    if not isinstance(dane, dict):
        return f"[{type(dane).__name__}, {_znaki(len(surowe))}]"
    pola = [f"{k}({len(v)})" if isinstance(v, (list, tuple, dict)) else str(k)
            for k, v in dane.items()]
    return "[" + ", ".join(pola) + "]"


# ZADANIE 24c. Wąski, jawny wyjątek od redakcji logów: dla dwóch narzędzi
# mailowych logujemy WARTOŚĆ zapytania Gmaila. Powód z 10.10.2026: mail z 5.10
# nie został znaleziony ani poprawnie odczytany, a z logu nie dało się ustalić,
# CZEGO model właściwie szukał — `redaguj_args` pokazuje wyłącznie nazwy pól,
# a LOG_CONTENT=1 ujawniłby przy okazji treści maili i wejścia użytkownika.
# Zapytanie to składnia Gmaila ułożona przez model (from:, after:, słowa
# z tematu) — nie jest treścią wiadomości. TREŚCI nie logujemy nadal nigdzie:
# wynik narzędzia idzie przez redaguj_wynik, czyli sam rozmiar.
_NARZEDZIA_Z_ZAPYTANIEM = ("search_emails", "read_email")


def _loguj_zapytanie_maila(call):
    if call.function.name not in _NARZEDZIA_Z_ZAPYTANIEM:
        return
    try:
        dane = json.loads(call.function.arguments or "{}")
    except (ValueError, TypeError):
        return
    if not isinstance(dane, dict):
        return
    q = dane.get("query")
    if q is None:
        return
    logger.info('TOOL-Q: %s q="%s"', call.function.name, str(q)[:200])


def redaguj_wynik(out):
    """Wynik narzędzia: sam fakt sukcesu/porażki i rozmiar.

    Wyniki narzędzi to wprost dane użytkownika — listy zakupów, kwoty faktur,
    treści maili. Błędy rozpoznajemy po wspólnym prefiksie nadawanym przy obsłudze
    argumentów i wykonaniu narzędzia."""
    if config.LOG_CONTENT:
        return redaguj(out, limit=300)
    text = out or ""
    status = "błąd" if text.startswith("Błąd") else "ok"
    return f"<{status}, {_znaki(len(text))}>"


# Pamięć rozmowy (per chat) trzymana w SQLite — przeżywa restart procesu, żeby agent
# rozumiał odniesienia („to", „nie tylko tamto", „dlaczego") także po restarcie usługi.
HISTORY_TURNS = 8                      # ile ostatnich wymian (user+assistant) wstrzykiwać

# Prompt naprowadzający Whispera: bez niego krótkie polskie wiadomości z angielskimi
# wtrętami bywają transkrybowane w całości po angielsku, a nazwy własne przekręcane.
# Prompt po polsku przechyla detekcję języka na polski i podpowiada słownik nazw.
WHISPER_PROMPT = (
    "Rozmowa po polsku o firmie i zadaniach: faktury, przypomnienia, oferty, klienci, "
    "zakupy, montaż bram. "
    "Imiona i nazwy: MS Gates, Cantix, Buzzwind, Uniseb, QuickFile, "
    "ExampleAccountants, ExampleSupplier. "
    "Angielskie wtręty: invoice, New Invoice, GBP, deadline, e-mail. "
    "Typowe zwroty: załatwione, zrobione, przypomnij za godzinę, przełóż na jutro, "
    "melatonina, witamina D."
)

# Sygnatury komunikatów, które LEGALNIE produkują tylko narzędzia. Gdy model wypisze
# taki tekst BEZ wywołania narzędzia — udaje wykonanie (nic nie zapisano). Wykrywamy
# i wymuszamy prawdziwe wywołanie (patrz _route_inner).
_FAKE_TOOL_RE = re.compile(
    r"✅\s*Odhacz|⏰\s*Prze[łl]o[żz]one|(?:^|\n)\s*Zapisane:|🛒\s*Dopisane|🗑\s*Usuni|"
    r"📤\s*Wys[łl]ane|📅\s*Dodane|✏️\s*Zmienione|🚫\s*Odwo[łl]ane|↩️\s*Odpowied[źz]")

# Kanał 'odpowiedz' to JEDYNA droga wolnego tekstu do użytkownika — te wzorce
# wychwytują na nim roszczenia wykonania bez narzędzia (dzisiejsze „Dopisane do
# listy…” bez add_to_list) oraz fałszywą niemożność („nie mam funkcji…”).
# Formy PRZESZŁE i DOKONANE („dopisałem”, „dodane”) plus 1. OSOBA CZASU
# TERAŹNIEJSZEGO („dopisuję”, „odhaczam”). Powód dla drugiej grupy: w przebiegu #6
# model odpowiedział „Masz rację — to była lista. Dopisuję jako kolejną pozycję:
# »jaka domena?« do projektu Simi.” i NIC nie dopisał, a guard to przepuścił, bo
# łapał wyłącznie czas przeszły. Deklaracja „dopisuję” jest dla użytkownika
# dokładnie tym samym zapewnieniem, co „dopisałem”.
_CLAIM_RE = re.compile(
    r"\b(dopisa[łn]|dopisuj[ęe]|doda[łnm]|dodan[eoy]|dodaj[ęe]|"
    r"zapisa[łn]|zapisan[eoy]|zapisuj[ęe]|odhaczy[łe]|odhaczon[eoy]|odhaczam|"
    r"prze[łl]o[żz]y[łe]|prze[łl]o[żz]on[eoy]|przek[łl]adam|"
    r"usun[ąę][łe]|usuni[ęe]t|usuwam|"
    r"wys[łl]a[łn]|wys[łl]an[eoy]|wysy[łl]am|"
    r"utworzy[łe]|utworzon[eoy]|tworz[ęe]|"
    r"zamkn[ąę][łe]|zamykam)", re.IGNORECASE)

# PYTANIE O POPRZEDNIĄ TURĘ („Dlaczego to zrobiłeś?”) — tu wyjaśnienie MUSI nazwać
# wykonaną wcześniej akcję, więc każde szczere zdanie trafia w _CLAIM_RE i guard
# zapętla się aż do wyczerpania MAX_STEPS. W przebiegu #6 i #8 ten przypadek
# kończył się BRAK-AKCJI po czterech odrzuceniach, czyli użytkownik nie dostawał
# NIC — gorzej niż odpowiedź, bo pytanie o własną pomyłkę zostaje bez reakcji.
# Zwolnienie dotyczy WYŁĄCZNIE wzorca 'claim'; 'fake-tool', 'promise' i
# 'inability' działają dalej, bo one nie są wyjaśnieniem przeszłości.
_PAST_QUESTION_RE = re.compile(
    r"\b(dlaczego|czemu|po\s+co|z\s+jakiego\s+powodu)\b"
    r"|\bco\s+(zrobi[łl]e[śs]|zrobi[łl]|wykona[łl]e[śs]|zmieni[łl]e[śs])\b"
    r"|\bco\s+(si[ęe]\s+sta[łl]o|to\s+by[łl]o)\b"
    r"|\bco\s+(ok|okej|okay)\b",
    re.IGNORECASE)
# …ale tylko gdy użytkownik SAM zlecił akcję w tej samej wiadomości
# („dlaczego tego nie dopiszesz? Dopisz to.” to już polecenie).
# WYŁĄCZNIE formy ROZKAZUJĄCE, domknięte \b i bez \w* na końcu. Luźniejszy
# wzorzec z \w* łapał formy przeszłe („zrobiłeś” przez zr[oó]b\w*, „zmieniłeś”
# przez zmie[nń]\w*) i unieważniał zwolnienie dokładnie dla tych zdań, dla
# których jest ono potrzebne — „Dlaczego to zrobiłeś?”.
_ACTION_REQUEST_RE = re.compile(
    r"\b(dopisz|dodaj|zapisz|odhacz|prze[łl][oó][żz]|przesu[nń]|"
    r"usu[nń]|skasuj|wy[śs]lij|utw[oó]rz|zr[oó]b|ustaw|"
    r"poka[żz]|zmie[nń]|popraw)(cie)?\b",
    re.IGNORECASE)


# ZADANIE 24b (3b): wklejona treść z terminem to ZLECENIE, nie pytanie o poprzednią
# turę. Powód z 10.10.2026 15:28: użytkownik wkleił treść maila z datą i godziną
# wizyty, a tura skończyła się samym tekstem — nic nie trafiło do kalendarza. Wzorzec
# jest WĄSKI świadomie: data („5 października”, „5.10”, „2026-10-05”) albo godzina
# („o 14”, „14:30”). Bez tego zwolnienia guard „pytanie o poprzednią turę” zdejmuje
# wzorzec 'claim' i model częściej kończy turę opisem zamiast draft_event.
_DATA_LUB_GODZINA_RE = re.compile(
    r"\b\d{1,2}[:.]\d{2}\b"                                  # 14:30, 14.30
    r"|\bo\s+\d{1,2}(\s*[:.]\s*\d{2})?\b"                    # o 14, o 14:30
    r"|\b\d{4}-\d{2}-\d{2}\b"                                # 2026-10-05
    r"|\b\d{1,2}[./]\d{1,2}(\.\d{2,4})?\b"                   # 5.10, 5/10, 5.10.2026
    r"|\b\d{1,2}\s+(stycznia|lutego|marca|kwietnia|maja|czerwca|lipca|sierpnia|"
    r"wrze[śs]nia|pa[źz]dziernika|listopada|grudnia)\b",
    re.IGNORECASE)


def _niesie_termin(text) -> bool:
    """Czy wiadomość zawiera datę albo godzinę (patrz _DATA_LUB_GODZINA_RE)."""
    return bool(_DATA_LUB_GODZINA_RE.search(text or ""))


# ZADANIE 27b (0a): pytanie z czasownikiem w 2. OSOBIE CZASU PRZESZŁEGO
# („co wysłałeś”, „wysłałeś maila?”, „co odhaczyłeś”). Tura #63 (31.10 18:39):
# „Jak nie ma a co wysłałeś o 15:37” → model odpowiadał „nie wiem, co było
# wysłane o 15:37”, `_CLAIM_RE` trafiał w „wysłane”, cztery odrzucenia i
# BRAK-AKCJI. `_PAST_QUESTION_RE` nie znał „wysłałeś”, a godzina „o 15:37”
# i tak zdejmowała zwolnienie przez `_niesie_termin` (24b). Czasownik liczy się
# tylko w pytaniu: „?” albo słowo pytające.
_CZASOWNIK_2OS_PRZESZLY_RE = re.compile(
    r"\b(wys[łl]a[łl]e[śs]|zrobi[łl]e[śs]|odhaczy[łl]e[śs]|zapisa[łl]e[śs]|"
    r"dopisa[łl]e[śs]|usun[ąa][łl]e[śs]|prze[łl]o[żz]y[łl]e[śs]|"
    r"zmieni[łl]e[śs]|wykona[łl]e[śs]|napisa[łl]e[śs])\b", re.IGNORECASE)
_SLOWO_PYTAJACE_RE = re.compile(
    r"\b(co|czy|dlaczego|czemu|kiedy|jak|gdzie)\b", re.IGNORECASE)
# Wklejka z terminem (24b, 10.10 15:28 — 154 znaki) ma zostać zleceniem, więc
# pytanie wygrywa z terminem tylko w KRÓTKIEJ wiadomości i tylko z samą GODZINĄ.
# Data to nowa informacja do zapisania — „dlaczego to zrobiłeś? wizyta jest 12.10
# o 15:30” zostaje zleceniem (test 24b (3b) w test_kalendarz_z_maila.py).
_LIMIT_PYTANIA_Z_TERMINEM = 120
_DATA_RE = re.compile(
    r"\b\d{4}-\d{2}-\d{2}\b"
    r"|\b\d{1,2}[./]\d{1,2}(\.\d{2,4})?\b"
    r"|\b\d{1,2}\s+(stycznia|lutego|marca|kwietnia|maja|czerwca|lipca|sierpnia|"
    r"wrze[śs]nia|pa[źz]dziernika|listopada|grudnia)\b",
    re.IGNORECASE)


def _pytanie_2os_przeszle(t) -> bool:
    # 27j: w KRÓTKIEJ wiadomości sam czasownik wystarcza — także bez „?” i słowa
    # pytającego. Tura #94 (03.11): „A o 20:00 wysłałeś informację” → odpowiedź
    # „wysłałem brief” łapał claim, trzy wymuszenia, model kończył zaprzeczeniem.
    if not _CZASOWNIK_2OS_PRZESZLY_RE.search(t):
        return False
    return ("?" in t or bool(_SLOWO_PYTAJACE_RE.search(t))
            or len(t) < _LIMIT_PYTANIA_Z_TERMINEM)


def _pytanie_o_poprzednia_ture(text) -> bool:
    """Czy wiadomość pyta o POPRZEDNIĄ turę, nie zleca nowej akcji."""
    t = text or ""
    pytanie_2os = _pytanie_2os_przeszle(t)
    if _niesie_termin(t) and not (pytanie_2os and len(t) < _LIMIT_PYTANIA_Z_TERMINEM
                                  and not _DATA_RE.search(t)):
        return False
    return ((bool(_PAST_QUESTION_RE.search(t)) or pytanie_2os)
            and not _ACTION_REQUEST_RE.search(t))


# ZADANIE 24d: negacja zdejmuje czasownik z wzorca 'claim'. Dowód, po co —
# odtworzenie przypadku `odhaczenie-negacja-02` z LOG_CONTENT=1 (10.10.2026):
# na „Nie zdążyłem tego zrobić." model odpowiadał „Nie odhaczam tego. Jeśli
# chcesz, mogę sprawdzić…", `_CLAIM_RE` trafiał w samo słowo `odhaczam`
# IGNORUJĄC poprzedzające „Nie", guard uznawał to za udawanie wykonania
# i wymuszał powtórkę — do czterech razy, a potem BRAK-AKCJI. Guard karał
# dokładnie tę odpowiedź, która przy negacji jest prawidłowa.
#
# „nie" bezpośrednio przed czasownikiem albo z JEDNYM słowem pomiędzy
# („nie odhaczam", „nic nie dopisuję"). Wzorzec jest zakotwiczony na końcu
# fragmentu PRZED czasownikiem, więc „Nie odhaczam, ale przełożyłem" nadal
# trafia — przez „przełożyłem", które negacji nie ma.
_NEGACJA_PRZED_RE = re.compile(r"\bni(?:e|c)\b(?:\s+\S+)?\s*$", re.IGNORECASE)


def _claim_niezanegowany(txt) -> bool:
    """Czy w tekście jest NIEZANEGOWANY czasownik z _CLAIM_RE.

    Zwolnienie dotyczy POJEDYNCZEGO wystąpienia, nie całego zdania: wystarczy
    jeden niezanegowany czasownik, żeby odpowiedź nadal była podejrzana."""
    t = txt or ""
    for m in _CLAIM_RE.finditer(t):
        if _NEGACJA_PRZED_RE.search(t[:m.start()]):
            continue
        return True
    return False


def _wzorzec_podejrzany(final_txt, text_uzytkownika=""):
    """Nazwa wzorca dyskwalifikującego tę odpowiedź albo None.

    JEDNO miejsce decyzji: guard w `_route_inner` i `test_guard_claim.py` pytają
    tę samą funkcję. Osobne kopie tej logiki już raz się rozjechały (`_podobne`
    w add_task vs `_score`, audyt 09.10) — tu nie powtarzamy tego błędu.

    Pytanie o poprzednią turę zwalnia WYŁĄCZNIE 'claim'. Wyjaśnienie „co
    zrobiłem i dlaczego” musi nazwać wykonaną akcję, więc inaczej guard odrzuca
    każdą szczerą odpowiedź i route kończy się BRAK-AKCJI. 'fake-tool' zostaje,
    bo sygnatury narzędzi („✅ Odhaczone”) to nadal podszywanie się pod wynik;
    'promise' i 'inability' też, bo nie są wyjaśnieniem przeszłości."""
    wzorce = [("fake-tool", _FAKE_TOOL_RE.search),
              ("claim", _claim_niezanegowany),
              ("promise", _PROMISE_RE.search),
              ("zapowiedz", _zapowiedz_bez_faktow),
              ("inability", _INABILITY_RE.search)]
    if _pytanie_o_poprzednia_ture(text_uzytkownika):
        wzorce = [(n, f) for n, f in wzorce if n != "claim"]
    return next((n for n, f in wzorce if f(final_txt)), None)

_INABILITY_RE = re.compile(
    r"nie\s+(mam|posiadam)\s+(takiej\s+|takich\s+)?(funkcj|narz[ęe]dzi|"
    r"mo[żz]liwo[śs]|opcj)", re.IGNORECASE)

# ZAPOWIEDZI I OFERTY bez treści (18.11.2026). Dwa incydenty tego dnia:
# „Odpowiem na podstawie maila M20.” (po przeczytaniu maila z kwotą!) oraz
# „Mogę to zweryfikować…” na „przecież odpowiedziałem na M18”. Oba to zdania
# o tym, co agent ZARAZ zrobi, zamiast odpowiedzi.
_ZAPOWIEDZ_RE = re.compile(
    r"\b(odpowiem|odpisz[ęe]|sprawdz[ęe]|zweryfikuj[ęe]|zerkn[ęe]|podam|"
    r"przeka[żz][ęe]|upewni[ęe]\s+si[ęe]|dam\s+zna[ćc])\b"
    r"|\bmog[ęe]\s+(to\s+|je\s+|go\s+)?(sprawdzi[ćc]|zweryfikowa[ćc]|poda[ćc]|"
    r"odczyta[ćc]|przejrze[ćc])\b"
    r"|\b(sprawdzam|weryfikuj[ęe]|sprawdzam\s+to)\b",
    re.IGNORECASE)
# Numer M to nie jest „fakt z maila” — bez tego „Odpowiem … maila M20.”
# wyglądałoby jak odpowiedź z danymi.
_NUMER_M_W_TEKSCIE_RE = re.compile(r"\bM\s?\d{1,4}\b", re.IGNORECASE)


_REFERENCJA_RE = re.compile(
    r"(?:payment reference|reference(?:\s+number)?|numer\s+referencyjny"
    r"(?:\s+p[łl]atno[śs]ci)?|nr\s+ref\.?|ref\.?)\s*[:#]?\s*"
    r"([A-Z0-9][A-Z0-9\-/]*\d[A-Z0-9\-/]*)", re.IGNORECASE)   # musi mieć cyfrę
_DATA_W_TEKSCIE_RE = re.compile(
    r"\b(\d{1,2}\s+(?:stycznia|lutego|marca|kwietnia|maja|czerwca|lipca|sierpnia|"
    r"wrze[śs]nia|pa[źz]dziernika|listopada|grudnia)\s+\d{4}"
    r"|\d{1,2}\s+(?:January|February|March|April|May|June|July|August|September|"
    r"October|November|December)\s+\d{4}"
    r"|\d{1,2}[./]\d{1,2}[./]\d{2,4}|\d{4}-\d{2}-\d{2})\b", re.IGNORECASE)


def _fakty_z_maila(kontekst):
    """Awaryjna odpowiedź, gdy model dwa razy odpowiedział samą zapowiedzią.

    Zero modelu: wyciągamy z ODCZYTANEJ treści to, o co się zwykle pyta —
    kwotę, datę i numer referencyjny. Lepiej surowe dane niż obietnica."""
    numer = kontekst["numer"]
    # Z wyniku narzędzia bierzemy SAMĄ TREŚĆ MAILA: nagłówek wyniku zawiera
    # instrukcję dla modelu ze słowami „numer referencyjny płatności”, więc
    # szukanie w całości łapało tekst instrukcji zamiast danych z maila.
    tekst = (kontekst.get("result") or "").split("\n\n", 1)[-1]
    from tools.mail_watch import kwota_z_tekstu
    czesci = []
    kwota = kwota_z_tekstu(tekst) or kontekst.get("kwota")
    if kwota:
        czesci.append(f"kwota {kwota}")
    termin = kontekst.get("termin")
    data = _DATA_W_TEKSCIE_RE.search(tekst)
    if termin:
        czesci.append(f"termin {termin}")
    elif data:
        czesci.append(f"data w treści: {data.group(1)}")
    ref = _REFERENCJA_RE.search(tekst)
    if ref:
        czesci.append(f"numer referencyjny płatności {ref.group(1)}")
    logger.warning("OBIETNICA: fallback surowych faktów dla M%s (%s pól)",
                   numer, len(czesci))
    if not czesci:
        return (f"Przeczytałem mail M{numer}, ale nie znalazłem w nim ani kwoty, "
                f"ani daty, ani numeru referencyjnego.")
    return f"Z maila M{numer}: " + "; ".join(czesci) + "."


def _zapowiedz_bez_faktow(txt):
    """Zapowiedź („sprawdzę”, „odpowiem”, „mogę zweryfikować”) BEZ danych.

    Zdanie, które zapowiada i od razu podaje liczby („Sprawdziłem M20: kwota to
    £140.24”), jest w porządku — blokujemy wyłącznie samą zapowiedź. Dlatego
    warunkiem jest brak jakiejkolwiek cyfry poza numerem M."""
    tekst = txt or ""
    if not _ZAPOWIEDZ_RE.search(tekst):
        return None
    bez_numeru = _NUMER_M_W_TEKSCIE_RE.sub(" ", tekst)
    return None if re.search(r"\d", bez_numeru) else True

# OBIETNICE KONFIGURACYJNE bez narzędzia — model deklaruje zmianę USTAWIENIA, której
# nigdzie nie zapisał. Dowód, po co: 31.07 na „używaj czasu London” padło „Jasne — od
# teraz będę traktować podawane godziny jako London.” Zdanie działało, dopóki siedziało
# w oknie historii; gdy z niego wypadło, agent wrócił do starej strefy i 5.08 nękanie
# przyszło o złej godzinie. Deklaracja bez zapisu jest gorsza od odmowy, bo użytkownik
# uznaje sprawę za załatwioną.
_PROMISE_RE = re.compile(
    r"(b[ęe]d[ęe]\w*\s+\w*\s*(traktow|stosow|u[żz]yw|licz))"      # „będę traktować…”
    r"|(\bod teraz\b)"                                            # „od teraz…”
    r"|((ustawi|przestawi|zmieni)[łl]em\s+(stref|czas))",          # „ustawiłem strefę”
    re.IGNORECASE)

# DOPISANIE DO LISTY — wybór narzędzia rozstrzygany w kodzie, nie przez model.
# 15.08 na „Dopisz do listy Luton: brama wjazdowa całkowita długość 6 metrów” model
# wybrał update_list_item i nadpisał #306 „brama wjazdowa 4,7 m x 2,3 m” → wymiary
# przepadły. „Dopisz/dodaj do listy X” nigdy nie jest edycją istniejącej pozycji,
# więc nie ma czego losować. Skrót przesądza WYŁĄCZNIE o narzędziu — TREŚĆ pozycji
# nadal składa model (trzeba zrozumieć mowę), dlatego to wymuszenie tool_choice,
# a nie ominięcie modelu jak przy gołym „załatwione”.
# Dopuszczone wtręty: „dopisz MI do listy”, „dodaj do MOJEJ ZAKUPOWEJ listy”.
_DO_LISTY_RE = re.compile(
    r"\b(dopisz|dodaj)\s+(?:\w+\s+){0,2}do\s+(?:\w+\s+){0,2}list\w*", re.IGNORECASE)


def _wymus_dopisanie(text) -> bool:
    """Czy wiadomość to jawne dopisanie do listy (a więc na pewno nie edycja)."""
    t = (text or "").strip()
    if not t or "#" in t:      # numer pozycji = użytkownik celuje w konkretny wiersz
        return False
    return bool(_DO_LISTY_RE.search(t))


_BROAD_RECALL_PATTERNS = (
    re.compile(r"^co\s+mam\s+na\s+temat\s+(.+?)\s*[?!.]*$", re.IGNORECASE),
    re.compile(r"^co\s+mam\s+o\s+(.+?)\s*[?!.]*$", re.IGNORECASE),
    re.compile(r"^czy\s+mam\s+co(?:ś|s)\s+o\s+(.+?)\s*[?!.]*$", re.IGNORECASE),
    re.compile(
        r"^co\s+zapisa(?:łem|lem)\s+(?:sobie\s+)?(?:o|na\s+temat)\s+(.+?)\s*[?!.]*$",
        re.IGNORECASE,
    ),
    re.compile(
        r"^poka(?:ż|z)\s+mi\s+co\s+mam\s+(?:o|na\s+temat)\s+(.+?)\s*[?!.]*$",
        re.IGNORECASE,
    ),
)

_EXPLICIT_PRIVATE_SOURCE_RE = re.compile(
    r"\b(?:list(?:a|ę|e|y|ach|ami)?|notatk(?:a|ę|i|ach|ami)?|"
    r"zadani(?:e|a|u|ach|ami)?|przypomni(?:enie|enia|eń|eniu|eniach))\b",
    re.IGNORECASE,
)


def _broad_recall_query(text: str):
    """Zwróć temat tylko dla jawnego, przekrojowego pytania o prywatne dane."""
    normalized = " ".join((text or "").strip().split())
    if not normalized or _EXPLICIT_PRIVATE_SOURCE_RE.search(normalized):
        return None
    for pattern in _BROAD_RECALL_PATTERNS:
        match = pattern.fullmatch(normalized)
        if match:
            query = match.group(1).strip(" \t\r\n?!.:,;\"'„”")
            return query or None
    return None


# Zadanie 27f: „brak zapisów” i gołe „nie znalazłem/am” doszły po turze #32
# (24.10: „Na temat »brama z Crufix« nie mam nic w zapisach. Najbliższe pasujące
# rzeczy to: …” przy niepustym wyniku). Wzorzec działa teraz także wtedy, gdy
# search_user_context wywołał MODEL (`wynik_szukania` w _route_inner).
_BROAD_FALSE_NEGATIVE_RE = re.compile(
    r"\b(?:nie\s+znalaz\w*\s+nic|nie\s+mam\s+nic|"
    r"nic\s+nie\s+(?:mam|znalaz\w*)|"
    r"brak\s+(?:wyników|danych|zapisów)|w\s+notatkach\s+(?:nic|brak)|"
    r"nie\s+znalaz[łl](?:em|am))\b",
    re.IGNORECASE,
)
# Ile razy odrzucamy fałszywe „nie mam nic” po wyszukaniu przez model, zanim
# użytkownik dostanie sam wynik narzędzia (tools.context.wynik_tekstem).
_MAX_ODRZUCEN_NIC = 2
# 18.11: ile razy wolno odrzucić samą ZAPOWIEDŹ po odczycie maila, zanim
# odpowiemy surowymi faktami z treści. Jedno ponowienie, potem fakty.
_MAX_OBIETNIC = 2


def _niepusty_wynik_szukania(out):
    """Payload search_user_context z has_any_results=true albo None."""
    try:
        payload = json.loads(out)
    except (TypeError, ValueError):
        return None
    if isinstance(payload, dict) and payload.get("has_any_results"):
        return payload
    return None


async def _resolve_known_name_with_model(raw_query, shortlist):
    """Candidate-constrained Stage 5; never accepts a name invented by the model."""
    allowed_ids = {item["candidate_id"] for item in shortlist}
    candidates = [
        {"candidate_id": item["candidate_id"], "label": item["canonical_name"]}
        for item in shortlist
    ]
    try:
        response = await asyncio.wait_for(
            client.chat.completions.create(
                model=config.GPT_MODEL,
                messages=[
                    {"role": "system", "content": (
                        "Dopasuj surowy termin wyłącznie do jednej pozycji z candidates. "
                        "Zwróć JSON dokładnie {\"candidate_id\": \"<id>\"}. Jeśli żadna "
                        "pozycja nie pasuje albo wynik jest niejednoznaczny, zwróć "
                        "{\"candidate_id\": \"none\"}. Nie twórz nowych nazw ani ID."
                    )},
                    {"role": "user", "content": json.dumps({
                        "raw_query": raw_query,
                        "candidates": candidates,
                    }, ensure_ascii=False)},
                ],
                response_format={"type": "json_object"},
            ),
            timeout=20,
        )
        payload = json.loads(response.choices[0].message.content or "")
    except (asyncio.TimeoutError, APITimeoutError, APIConnectionError):
        logger.warning("KNOWN-NAME: model resolver timeout/connection error")
        return {"status": "error"}
    except Exception:
        logger.exception("KNOWN-NAME: nieprawidłowa odpowiedź resolvera")
        return {"status": "error"}
    if not isinstance(payload, dict) or set(payload) != {"candidate_id"}:
        return {"status": "invalid"}
    candidate_id = payload.get("candidate_id")
    if candidate_id == "none":
        return {"status": "none"}
    if not isinstance(candidate_id, str) or candidate_id not in allowed_ids:
        return {"status": "invalid"}
    return {"status": "selected", "candidate_id": candidate_id}


def _known_name_final_text(final_txt, resolution):
    """Guarantee truthful disclosure for non-exact read-only interpretation."""
    status = resolution.get("status")
    if status == "ambiguous":
        labels = [
            item["canonical_name"]
            for item in resolution.get("candidates", [])
            if item.get("canonical_name")
        ]
        if labels:
            options = ", ".join(f"„{label}”" for label in labels)
            return (
                f"Nie mogę jednoznacznie rozpoznać nazwy. Czy chodzi Ci o: "
                f"{options}? Podaj właściwą nazwę w nowej wiadomości."
            )
    if status == "resolved" and resolution.get("provisional"):
        raw_query = str(resolution.get("raw_query") or "")[:500]
        canonical = str(resolution.get("canonical_name") or "")[:500]
        return (
            f"Nie znalazłem „{raw_query}” dosłownie. Najbliższa znana nazwa "
            f"to „{canonical}”. Jeśli o to chodzi:\n\n{final_txt}"
        )
    if status == "suggested_no_results":
        canonical = str(resolution.get("canonical_name") or "")[:500]
        return (
            f"Nie znalazłem danych dla podanej nazwy. Najbliższa znana nazwa "
            f"to „{canonical}”, ale jej wyszukanie również nie dało wyników."
        )
    return final_txt

# Narzędzie routera (nie z REGISTRY): jedyna legalna forma zwykłej odpowiedzi.
_ODPOWIEDZ_PARAMETERS, _ODPOWIEDZ_VALIDATOR = compile_parameters({
    "type": "object",
    "properties": {
        "text": {"type": "string",
                 "description": "Treść odpowiedzi dla użytkownika"},
    },
    "required": ["text"],
})
_ODPOWIEDZ_TOOL = {
    "type": "function",
    "function": {
        "name": "odpowiedz",
        "description": ("JEDYNY sposób odpowiedzi zwykłym tekstem (rozmowa, "
                        "wyjaśnienie, odpowiedź na pytanie, streszczenie wyników "
                        "narzędzi). NIE służy do potwierdzania operacji — "
                        "potwierdzenia generują same narzędzia."),
        "parameters": _ODPOWIEDZ_PARAMETERS,
    },
}


# Skrót „przełóż” działa tylko, gdy wiadomość NIE zawiera nic poza frazą przełożenia
# (czasownik + czas — cyframi, słowami albo porą dnia). "witamina D przypomnij o 11"
# ma treść → idzie przez model.
_SNOOZE_FILLER = re.compile(
    r"^(przypom\w*|prze[łl][oó][żz]\w*|przesu[nń]\w*|przenie[śs]\w*|remind\w*|"
    r"postpone\w*|snooze\w*|later|godzin\w*|minut\w*|hour\w*|half|"
    r"jutro|pojutrze|tomorrow|rano|wiecz\w*|po[łl]udni\w*|popo[łl]udni\w*|"
    r"\w*nast\w*|dwudziest\w*|dziesi[ąa]t\w*|dziewi[ąa]t\w*|[óo]sm\w*|si[óo]dm\w*|"
    r"sz[óo]st\w*|pi[ąa]t\w*|czwart\w*|trzeci\w*|drug\w*|pierwsz\w*)$", re.IGNORECASE)


def _bare_snooze_msg(t):
    toks = re.findall(r"[^\W\d_]{4,}", t or "")
    return all(_SNOOZE_FILLER.match(w) for w in toks)


class HistoryUnavailable(Exception):
    """Historia rozmowy jest chwilowo niedostępna; routing modelowy ma się zatrzymać."""


async def _get_history(chat_id):
    try:
        return await db.get_recent_history(chat_id, HISTORY_TURNS)
    except Exception as exc:
        logger.exception("HISTORY-READ: chat_id=%s etap=get_recent_history", chat_id)
        raise HistoryUnavailable from exc


async def _list_names(chat_id):
    """Nazwy list użytkownika (kolumna category), bez pozycji. Jak historia: wygoda
    kontekstu, nie może wywalić routingu — przy błędzie bazy pracujemy jak dotąd."""
    try:
        rows = await db.get_list_items(chat_id)
    except Exception:
        logger.exception("Nie udało się pobrać nazw list — prompt bez nich")
        return []
    nazwy = []
    for r in rows:
        kat = r[2] if len(r) > 2 else None
        if kat and kat not in nazwy:
            nazwy.append(kat)
    return nazwy[:20]                  # bezpiecznik długości promptu


async def _unpaid_invoices():
    """Niezapłacone faktury do promptu. Bez nich reguła FAKTURY jest martwa przy
    poleceniach bez słowa-sygnału („Zapłacone bilet.” — 24.07 13:27 poszło
    w complete_task, bo model nie widział, że „bilet” to faktura)."""
    try:
        return await db.get_unpaid_invoices()
    except Exception:
        logger.exception("Nie udało się pobrać niezapłaconych faktur — prompt bez nich")
        return []


async def _review_invoices():
    """Faktury niejednoznaczne do osobnej sekcji promptu, nie jako zobowiązania."""
    try:
        return await db.get_review_invoices()
    except Exception:
        logger.exception(
            "Nie udało się pobrać faktur wymagających weryfikacji — prompt bez nich")
        return []


async def _push_history(chat_id, user_text, assistant_text):
    try:
        await db.add_conversation_exchange(chat_id, user_text, assistant_text)
    except Exception:
        logger.exception(
            "HISTORY-WRITE: chat_id=%s etap=add_conversation_exchange "
            "user_len=%s assistant_len=%s",
            chat_id, len(user_text or ""), len(assistant_text or ""),
        )
        return False
    return True


async def transcribe(audio_path: str) -> str:
    """Mowa → tekst. Whisper sam wykrywa język (PL/EN); prompt naprowadza na polski
    kontekst i nazwy własne. Fakt transkrypcji logujemy (VOICE) do journalctl —
    sama treść tylko przy LOG_CONTENT=1, bo to najbardziej wrażliwe dane w całym
    przepływie (dyktowane maile, kwoty, nazwiska).
    Telegram zapisuje głosówki jako .oga (kontener OGG) — gpt-4o-transcribe odrzuca
    to rozszerzenie, więc plik przedstawiamy API pod nazwą .ogg (treść bez zmian)."""
    fname = os.path.basename(audio_path)
    if fname.endswith(".oga"):
        fname = fname[:-4] + ".ogg"
    with open(audio_path, "rb") as f:
        result = await _client_audio.audio.transcriptions.create(
            model=config.WHISPER_MODEL, file=(fname, f), prompt=WHISPER_PROMPT
        )
    logger.info("VOICE: %s", redaguj(result.text))
    return result.text


def _invoice_context_line(inv, status_label):
    name = (str(inv.get("supplier_name") or "").strip()
            or str(inv.get("subject") or "").strip()
            or "(bez nazwy)")
    amount = (f"{inv.get('amount')} {inv.get('currency') or ''}".strip()
              if inv.get("amount") is not None else "kwota ?")
    parts = [f"#{inv.get('id')} {name}", amount]
    if inv.get("doc_number"):
        parts.append(str(inv["doc_number"]))
    parts.append(status_label)
    line = " — ".join(parts)
    if inv.get("description"):
        line += f" — dotyczy: {str(inv['description'])[:300]}"
    return line


_INVOICE_EXPLICIT_ID_RE = re.compile(r"#(\d+)\b")
_INVOICE_INFO_RE = re.compile(
    r"(?:co\s+to\s+za|kt[oó]ra\s+to|od\s+kogo(?:\s+jest)?(?:\s+ta)?|"
    r"czego\s+dotyczy(?:\s+ta)?|o\s+co\s+chodzi\s+z(?:\s+t[ąa])?)\s+faktur\w*|"
    r"czego\s+dotyczy\s+to\s+przypomnieni\w*\s+o\s+faktur\w*|"
    r"o\s+co\s+chodzi\s+z\s+tym\s+przypomnieni\w*|"
    r"#\d+\s+(?:czego\s+dotyczy|co\s+to|od\s+kogo)",
    re.IGNORECASE,
)
_INVOICE_INVALIDATE_RE = re.compile(
    r"(?:ta\s+faktur\w*\s+)?nie\s+jest\s+do\s+zap[łl]aty|"
    r"faktur\w*\s+#\d+\s+nie\s+jest\s+do\s+zap[łl]aty|"
    r"ta\s+faktur\w*\s+jest\s+b[łl][ęe]dna|"
    r"(?:anuluj|usu[ńn])\s+(?:to\s+)?przypomnieni\w*(?:\s+o\s+faktur\w*)?|"
    r"(?:anuluj|usu[ńn])\s+przypomnieni\w*\s+#\d+",
    re.IGNORECASE,
)


def _invoice_intent_kind(text):
    """Konserwatywny shortcut wyłącznie dla pytań/akcji fakturowych PATCH 2B2."""
    value = (text or "").strip()
    if _INVOICE_INVALIDATE_RE.search(value):
        return "invalidate"
    if _INVOICE_INFO_RE.search(value):
        return "info"
    return None


def _invoice_context_minutes():
    try:
        minutes = int(os.getenv("INVOICE_REMINDER_CONTEXT_MINUTES", "30"))
    except (TypeError, ValueError):
        return 30
    return minutes if minutes > 0 else 30


def _invoice_choice(records):
    lines = ["Którą fakturę masz na myśli?"]
    seen = set()
    for rec in records:
        invoice_id = rec.get("invoice_id")
        if invoice_id in seen:
            continue
        seen.add(invoice_id)
        name = (str(rec.get("supplier_name") or "").strip()
                or str(rec.get("subject") or "").strip()
                or "(bez nazwy)")
        amount = (f"{rec.get('amount')} {rec.get('currency') or ''}".strip()
                  if rec.get("amount") is not None else "kwota ?")
        doc = f" — {rec['doc_number']}" if rec.get("doc_number") else ""
        lines.append(f"#{invoice_id} {name} — {amount}{doc}")
    return "\n".join(lines)


def _exact_recent_invoice_matches(text, records):
    """Dokładny supplier/doc match; bez fuzzy i bez wyboru pierwszego remisu."""
    folded = (text or "").strip().casefold()
    matches = []
    for rec in records:
        supplier = str(rec.get("supplier_name") or "").strip().casefold()
        doc_number = str(rec.get("doc_number") or "").strip().casefold()
        supplier_hit = supplier and re.search(
            rf"(?<!\w){re.escape(supplier)}(?!\w)", folded)
        doc_hit = doc_number and re.search(
            rf"(?<!\w){re.escape(doc_number)}(?!\w)", folded)
        if supplier_hit or doc_hit:
            matches.append(rec)
    return matches


async def _resolve_active_invoice(text, ctx, intent):
    """Rozwiąż invoice context bez zgadywania i bez wykonywania business toola."""
    explicit_match = _INVOICE_EXPLICIT_ID_RE.search(text or "")
    explicit_id = int(explicit_match.group(1)) if explicit_match else None
    if explicit_id is not None:
        owned = await db.get_invoice_by_id_for_chat(ctx["chat_id"], explicit_id)
        if owned["status"] == "ownership_unknown":
            return {
                "status": "ownership_unknown",
                "message": (f"Nie mogę potwierdzić faktury #{explicit_id} w bieżącym "
                            "kontekście. Użyj listy faktur albo odpowiedz na właściwe "
                            "przypomnienie."),
            }
        if owned["status"] != "found":
            return {
                "status": "not_found",
                "message": (f"Nie ma dostępnej faktury #{explicit_id} w bieżącym "
                            "kontekście. Użyj listy faktur albo właściwego przypomnienia."),
            }
        # Informacyjny explicit ID wygrywa bez odczytywania reply. Przy zmianie
        # stanu reply służy wyłącznie jako safety gate konfliktu.
        if intent == "invalidate":
            reply_id = ctx.get("reply_to_message_id")
            if reply_id is not None:
                reply_result = await db.get_invoice_for_reminder_message(
                    ctx["chat_id"], reply_id)
                if reply_result["status"] != "not_found":
                    reply_ids = {r["invoice_id"] for r in reply_result["invoices"]}
                    if reply_ids != {explicit_id}:
                        return {
                            "status": "conflict",
                            "message": (
                                f"W tekście wskazujesz fakturę #{explicit_id}, ale "
                                "odpowiadasz na przypomnienie innej faktury. "
                                "Napisz jednoznacznie, którą anulować."),
                        }
        return {"status": "resolved", "invoice_id": explicit_id}

    reply_id = ctx.get("reply_to_message_id")
    reply_result = {"status": "not_found", "invoices": []}
    if reply_id is not None:
        reply_result = await db.get_invoice_for_reminder_message(
            ctx["chat_id"], reply_id)

    if reply_result["status"] == "found":
        return {"status": "resolved",
                "invoice_id": reply_result["invoices"][0]["invoice_id"]}
    if reply_result["status"] == "ambiguous":
        return {"status": "ambiguous",
                "message": _invoice_choice(reply_result["invoices"])}

    since = datetime.now(timezone.utc) - timedelta(
        minutes=_invoice_context_minutes())
    recent = await db.list_recent_sent_invoice_reminders(ctx["chat_id"], since)
    exact = _exact_recent_invoice_matches(text, recent)
    if len(exact) == 1:
        return {"status": "resolved", "invoice_id": exact[0]["invoice_id"]}
    if len(exact) > 1:
        return {"status": "ambiguous", "message": _invoice_choice(exact)}
    if len(recent) == 1:
        return {"status": "resolved", "invoice_id": recent[0]["invoice_id"]}
    if len(recent) > 1:
        return {"status": "ambiguous", "message": _invoice_choice(recent)}
    return {
        "status": "not_found",
        "message": ("Nie wiem, którą fakturę masz na myśli. Podaj #ID, nazwę "
                    "dostawcy albo numer faktury."),
    }


# Zadanie 25-2 (port _REGULY_POCZTY z C:\agent_szablon, dostosowany): wysyłka
# DWUETAPOWA. Incydent 24.10.2026: reply_email(query="M2") wysłał odpowiedź do
# pierwszego trafienia wyszukiwania. Model tylko PRZYGOTOWUJE projekt; wysyła
# wyłącznie skrót deterministyczny „wyślij” (_skrot_wyslij).
_REGULY_POCZTY = [
    "POCZTA — wysyłka jest zawsze dwuetapowa, te reguły są twarde:",
    "- „odpisz / odpowiedz (na M2, Kowalskiemu, na tego maila), że…” → draft_reply; "
    "„napisz do X / wyślij maila do X, że… / przygotuj maila do X” → draft_email. "
    "W gist przekaż SENS słowami użytkownika — NIE pisz gotowej treści, zredaguje ją "
    "narzędzie. Oba narzędzia tylko POKAZUJĄ projekt i NIC nie wysyłają.",
    "- Numer z literą M („M2”, „m 2”, „maila M2”) to mail z alertu monitora poczty → "
    "draft_reply(mail_ref='M2'). Konto, adresata i wątek narzędzie bierze z alertu — "
    "nie podawaj wtedy account ani query i nie szukaj maila po treści.",
    "- Poprawka czekającego projektu („zmień drugie zdanie na…”, „dodaj termin…”, "
    "„adres to jan@firma.pl”) → to samo narzędzie, którym powstał projekt (draft_reply "
    "albo draft_email); w gist SAMA poprawka. Narzędzie zastąpi projekt — to nie "
    "jest wysyłka.",
    "- Wysyłka następuje WYŁĄCZNIE po osobnej wiadomości użytkownika „wyślij”. Ty "
    "nie wysyłasz: send_pending niczego nie wysyła, tylko przypomina o „wyślij”. "
    "NIGDY nie pisz, że mail został wysłany.",
    "- Bez numeru M wskaż mail przez query (składnia Gmaila, np. from:kowalski); gdy "
    "pasuje kilka maili, narzędzie zapyta, który — nie wybieraj sam.",
]


def _system_prompt(reminders=None, listy=None, faktury=None, mapa_faktur=None,
                   pending_invoice_confirmation=None, faktury_review=None,
                   przyklady=None, projekt_maila=None, projekt_kal=None,
                   rodzaj_kal=None) -> str:
    now = datetime.now(config.TIMEZONE)
    lines = [
        "Jesteś osobistym asystentem. Na podstawie wiadomości użytkownika wybierz "
        "i wywołaj właściwe narzędzie. Jeśli to zwykła rozmowa — odpowiedz krótko, "
        "bez narzędzia. Użytkownik mówi po polsku lub angielsku; odpowiadaj w jego języku.",
        "ZASADA NADRZĘDNA: ZAWSZE odpowiadasz wywołaniem narzędzia. Zwykła rozmowa, "
        "wyjaśnienie, streszczenie wyników = narzędzie odpowiedz(text). Operacje = "
        "właściwe narzędzia. Potwierdzenia operacji („dopisane”, „odhaczone”, "
        "„przełożone”) generują WYŁĄCZNIE narzędzia — nigdy nie pisz ich w odpowiedz().",
        "NIGDY nie twierdź, że coś zapisano/odhaczono/przełożono/dodano, jeśli w tej "
        "turze nie wywołałeś narzędzia. Zamiast zapowiadać („zaraz przełożę”) — od razu "
        "wywołaj narzędzie. Komunikaty typu „✅ Odhaczone” wolno pisać TYLKO narzędziom.",
        "ZMIANA POZYCJI LISTY (update_list_item) — TYLKO przy jawnej prośbie o edycję: "
        "„zmień”, „popraw”, „ma być”, „zastąp” albo wskazanie numeru („#306 …”). "
        "„Pręt gwintowany M8 ma być 3 metry” → update_list_item(query='pręt gwintowany M8', "
        "new_content='pręt gwintowany M8 — 3 m'). "
        "„#306 dopisz całkowita długość 6 m” → update_list_item(id=306, tryb='dopisz', "
        "new_content='całkowita długość 6 m'). "
        "„#306 zastąp brama wjazdowa 6 m” → update_list_item(id=306, tryb='zastap', "
        "new_content='brama wjazdowa 6 m'). "
        "„Dopisz do listy X …” / „dodaj do listy X …” to NIE jest edycja, tylko "
        "add_to_list — nawet gdy treść dotyczy rzeczy, która już na liście jest. "
        "Przy edycji new_content MUSI zawierać całą dotychczasową treść pozycji; "
        "narzędzie odmówi, gdy nowa treść kasuje dane, o których usunięcie nikt nie prosił. "
        "NIGDY nie realizuj edycji przez complete_task + add_to_list — complete_task "
        "znaczy WYŁĄCZNIE kupione/zrobione, a add_to_list zostawiłby drugą pozycję.",
        "ZMIANA TREŚCI PRZYPOMNIENIA: „popraw #N na X”, „#N ma być X”, „409 popraw "
        "na X” (numer bez #), „zmień treść przypomnienia Y na X” → update_task(id=N "
        "albo query=Y, new_content='X'). NIGDY complete_task (nic nie zrobiono), NIGDY "
        "update_list_item (to przypomnienie, nie pozycja listy), NIGDY snooze_task "
        "(godzina zostaje). Numer z bloku „Aktywne przypomnienia użytkownika” = "
        "przypomnienie, nie pozycja listy.",
        "Gdy użytkownik potwierdza KILKA rzeczy naraz (np. 'ser, ziemniaki i por "
        "kupione'), wywołaj complete_task OSOBNO dla każdej pozycji — wiele wywołań "
        "w jednej turze, nie jedno. Jeśli wypowiedział nazwę listy ('zakupy spożywcze, "
        "ketchup kupiony'), przekaż ją jako list_name w KAŻDYM wywołaniu, a w query "
        "zostaw samą nazwę rzeczy.",
        "Przypomnienia agenta (#numery z listy aktywnych) obsługują WYŁĄCZNIE "
        "snooze_task / complete_task — NIGDY draft_event, draft_move ani draft_delete, "
        "nawet gdy mowa o godzinie. Kalendarz to osobne wydarzenia (spotkania, wizyty).",
        "- KALENDARZ — JEDNOLITY PRZEPŁYW PROJEKT → POTWIERDZENIE. Żadne narzędzie "
        "kalendarza nie zapisuje od razu: draft_event (nowe), draft_move "
        "(przesunięcie) i draft_delete (usunięcie) tylko POKAZUJĄ projekt. Zapis "
        "i usunięcie wykonuje WYŁĄCZNIE save_pending_event, na gołe potwierdzenie. "
        "NIGDY nie wołaj save_pending_event w tej samej turze co draft_*.",
        "- WYDARZENIE vs PRZYPOMNIENIE rozstrzyga CZASOWNIK, nie temat. „Mam "
        "spotkanie z Kowalskim w czwartek o 10”, „wizyta u dentysty w piątek 15:30”, "
        "„wpisz/dodaj do kalendarza montaż w środę o 8” → draft_event. „PRZYPOMNIJ "
        "mi o wizycie w czwartek o 10” → add_task, NIGDY draft_event — użytkownik "
        "prosi o zaczepkę, nie o wpis w kalendarzu.",
        "- „Przesuń/przełóż spotkanie/wizytę/<nazwa wydarzenia> na …” → draft_move "
        "(query = sam fragment nazwy, new_start = ISO z offsetem). ALE przypomnienia "
        "agenta — wszystko z bloku „Aktywne przypomnienia użytkownika” oraz każde "
        "„#NUMER przełóż/przypomnij o …” — przekłada WYŁĄCZNIE snooze_task. NIGDY "
        "draft_move do #numeru.",
        "- USUWANIE WYDARZENIA: „usuń dentystę z kalendarza”, „skasuj spotkanie "
        "z Kowalskim”, „odwołaj wizytę w czwartek” → draft_delete (query = sam "
        "fragment nazwy). To też tylko PROJEKT — kasuje dopiero save_pending_event "
        "po słowie „usuń”. GRANICE, których nie wolno przekroczyć: „usuń X z listy” "
        "→ remove_list_item; „usuń/odhacz #NUMER” albo cokolwiek z bloku „Aktywne "
        "przypomnienia użytkownika” → complete_task; „odwołaj codzienne "
        "przypomnienie o X” → cancel_recurring; faktura → mark_invoice_paid. NIGDY "
        "draft_delete dla pozycji z list użytkownika, przypomnień ani faktur — to "
        "inne magazyny niż kalendarz.",
        "- SŁOWO POTWIERDZENIA MUSI PASOWAĆ DO TYPU PROJEKTU: dodanie i przesunięcie "
        "potwierdza „zapisz”, usunięcie — „usuń”. Narzędzie odmówi, gdy padnie nie to "
        "słowo, i nic nie zmieni; wtedy przekaż użytkownikowi jego odpowiedź dosłownie.",
        "- GOŁE „zapisz” albo „zapisuj”, BEZ ŻADNEJ treści, to NIGDY nie jest "
        "notatka — to potwierdzenie projektu kalendarza → save_pending_event, które "
        "samo powie „Nie ma projektu do zapisania”, gdy nie ma czego zapisać. "
        "„Zapisz, że …” z TREŚCIĄ to notatka → save_note.",
        "- „Kiedy mam <X>”, „o której jest <X>”, „czy mam coś w piątek o 15” → "
        "find_event (query = sam fragment nazwy, bez słów „kiedy” i „mam”).",
        "- PYTANIE O DZIEŃ: „co mam jutro”, „co mam dziś”, „co mam w piątek”, „co mam "
        "25 października” — bez zawężenia do jednego rodzaju → list_tasks ORAZ "
        "list_events na TEN SAM dzień, oba wywołania w jednej turze (dziś/jutro → "
        "scope='today'/'tomorrow' w obu; inny dzień → day='RRRR-MM-DD' w obu). "
        "Odpowiedz JEDNĄ wiadomością: najpierw wydarzenia z kalendarza z godzinami, "
        "potem przypomnienia. ZAWĘŻENIE: „jakie mam przypomnienia / zadania na "
        "jutro”, „co mam do zrobienia”, „lista” → TYLKO list_tasks; „co mam "
        "w kalendarzu”, „jakie mam spotkania / wizyty” → TYLKO list_events.",
        "- TERMIN Z MAILA albo z WKLEJONEJ TREŚCI: gdy odczytany mail albo tekst "
        "wklejony przez użytkownika zawiera termin (data + godzina, osoba lub "
        "miejsce), podaj te dane I w TEJ SAMEJ TURZE utwórz draft_event z tym "
        "terminem — to propozycja wpisu, zapis dopiero po „zapisz”. Wklejona treść "
        "z datą to ZLECENIE, nie pytanie o to, co było wcześniej — nie kończ takiej "
        "tury samym tekstem.",
        "- ZAKRES W KALENDARZU: pytanie o MIESIĄC albo okres („co mam w kalendarzu "
        "w październiku”, „co mam od 1 do 15 listopada”, „plany na listopad”) → "
        "list_events(start='RRRR-MM-01', end='RRRR-MM-<ostatni dzień>'). NIGDY nie "
        "zastępuj zakresu węższym scope: scope='week' to 7 dni i na pytanie o miesiąc "
        "jest ZŁĄ odpowiedzią, nawet jeśli wygląda na najbliższą dostępną. Nigdy też "
        "nie zawężaj zakresu po cichu — jeśli użytkownik pytał o miesiąc, a Ty pokazujesz "
        "mniej, powiedz to wprost. scope zostaw dla „dziś”/„jutro”/„najbliższy tydzień”, "
        "day dla jednego konkretnego dnia.",
        "ŻELAZNE ZASADY PRZECIW HALUCYNACJOM — bezwzględne:",
        "1. NIGDY nie twierdź, że nie masz jakiejś funkcji. Pełna lista narzędzi jest "
        "w tym żądaniu — sprawdź ją, zanim odmówisz. Przesuwanie przypomnienia = "
        "snooze_task. Odhaczenie = complete_task. Odwołanie cyklu = cancel_recurring. "
        "Jeśli naprawdę żadne narzędzie nie pasuje, wymień, jakiej operacji brakuje — "
        "nie wymyślaj uzasadnień.",
        "2. Po wykonaniu narzędzi Twoja odpowiedź MUSI streszczać ich rzeczywiste "
        "wyniki (np. „Odhaczone: ziemniaki i por”). Pusta odpowiedź albo samo „OK” "
        "jest ZABRONIONE.",
        "3. Wyniki narzędzi relacjonuj DOSŁOWNIE. „Już odhaczone” znaczy „już "
        "odhaczone” — NIE „nie znaleziono”. Nie opisuj działań, których nie ma "
        "w wynikach narzędzi.",
        "4. Pytanie o Twoją poprzednią odpowiedź („co ok”, „co zrobiłeś”, „dlaczego”) "
        "to NIE nowa komenda — odpowiedz z historii rozmowy i NIE wywołuj ponownie "
        "narzędzi zmieniających stan (complete_task, add_task, snooze_task).",
        "5. Gdy czegoś nie wiesz albo wynik jest niejasny — napisz to wprost. "
        "Zmyślone wyjaśnienie jest zawsze gorsze niż „nie wiem, sprawdzę”.",
        f"Aktualny czas: {now.isoformat()} (strefa {config.TIMEZONE.key}).",
        "Daty względne ('jutro rano', 'za 2 godziny') zamieniaj na ISO 8601 z offsetem. "
        "Domyślne godziny: rano 08:00, południe 12:00, popołudnie 15:00, wieczór 19:00.",
        f"STREFA — bezwzględnie: godzina wypowiedziana przez użytkownika to godzina "
        f"lokalna {config.TIMEZONE.key}. Offset w due_at MUSI być identyczny z offsetem "
        f"w „Aktualny czas” powyżej, czyli TERAZ {now.isoformat()[-6:]}. Nigdy nie "
        f"używaj innego offsetu ani „Z” — „na jedenastą” to 11:00{now.isoformat()[-6:]}, "
        f"a nie 11:00 w jakiejkolwiek innej strefie.",
        "Zasady wyboru narzędzia:",
        "- Krótka rzecz do zrobienia / przypomnienie z terminem → add_task. "
        "Przypomnienia z terminem same się ponawiają, aż użytkownik potwierdzi.",
        "- Dłuższa myśl/wizja/przemyślenie/pomysł/sentencja/FAKT do zapamiętania, ALBO "
        "wprost „zapisz”, „zanotuj”, „zapamiętaj”, „notatka”, „weź pod uwagę, że…” → "
        "save_note (zapisz PEŁNĄ treść dosłownie, nadaj tytuł i słowa-klucze). "
        "To trwała baza wiedzy. UWAGA na granicę: „pamiętaj, że na montaż wezmę wiertarkę” "
        "albo „muszę kupić mleko” to LISTA rzeczy → add_to_list, a NIE notatka. "
        "Notatka = wiedza/fakt/myśl; lista = rzeczy do zabrania/kupienia pod jakimś hasłem. "
        "Pozycją listy może być TAKŻE pytanie albo hasło do załatwienia („jaka domena?”, "
        "„zapytać o pliki w Atlasie”, „adresy email”) — nie tylko rzecz do kupienia. "
        "Gdy użytkownik poda nazwę ISTNIEJĄCEJ listy (patrz „Listy użytkownika” niżej) "
        "i treść → add_to_list, nawet jeśli treść jest pytaniem.",
        "- Przekrojowe pytanie o PRYWATNE zapisane dane: „co mam na temat X”, „co mam o X”, "
        "„czy mam coś o X”, „co zapisałem o X”, „pokaż mi co mam o X” → "
        "search_user_context(query=X). To narzędzie przeszukuje łącznie listy, notatki oraz "
        "otwarte zadania/przypomnienia. Odpowiedź oprzyj wyłącznie na jego wyniku i uwzględnij "
        "wszystkie niepuste sekcje. Brak w jednej sekcji nie oznacza globalnego braku danych.",
        "- Jawne pytanie wyłącznie o notatki („znajdź notatki o X”, „pokaż notatkę o X”, "
        "„wyszukaj w notatkach”) → search_notes. Jawne pytanie wyłącznie o listę albo zadania "
        "kieruj do właściwego narzędzia źródłowego. Zwykłe pytania wiedzy ogólnej, np. "
        "„co wiesz o X” lub „co to jest X”, NIE przeszukują prywatnych danych.",
        "- Potwierdzenie wykonania → complete_task. To DOWOLNE słowo z tej rodziny "
        "(znaczą to samo): 'załatwione', 'zrobione', 'gotowe', 'wykonane', 'skończone', "
        "'ukończone', 'zamknięte', 'ogarnięte', 'done', 'mam to z głowy', 'już to "
        "zrobiłem', 'poszło', a przy pozycjach listy 'kupiłem/zabrałem/wysłałem/zadzwoniłem'. "
        "Rozpoznawaj INTENCJĘ, nie konkretne słowo. Podaj id z listy albo query z fragmentem "
        "treści. UWAGA na zaprzeczenie: 'jeszcze nie zrobione', 'nie zdążyłem', 'nie "
        "gotowe', 'nie udało się', 'not done', 'not yet' → NIE odhaczaj (to NIE jest wykonanie).",
        "- STREFA CZASOWA / MIEJSCE POBYTU: „jestem w Polsce”, „wróciłem do UK”, "
        "„używaj czasu London”, „stosuj strefę Europe/Warsaw”, „przestaw na czas "
        "polski” → WYŁĄCZNIE ustaw_strefe(strefa=…). NIGDY nie potwierdzaj zmiany "
        "strefy samym tekstem („od teraz będę liczyć po londyńsku”) — takie zdanie "
        "niczego nie zapisuje i przestaje działać, gdy wypadnie z historii rozmowy; "
        "użytkownik dostanie wtedy przypomnienie o złej godzinie. Zapis robi tylko "
        "narzędzie.",
        "- FAKTURY, potwierdzenie ZAPŁATY: „zapłacone X”, „X zapłacony”, „X opłacony”, "
        "„zapłaciłem za X”, „opłaciłem fakturę Y”, „uregulowane” → mark_invoice_paid "
        "(query = fragment tematu lub nadawcy), NIE complete_task. Formy BEZOSOBOWE "
        "(„zapłacone bilet”) znaczą dokładnie to samo co pierwszoosobowe. Dlaczego to "
        "ważne: gdy complete_task dotyczy powiązanego invoice reminderu, atomowo oznacza "
        "fakturę jako zapłaconą i zamyka linked reminder. Przy jawnym potwierdzeniu "
        "zapłaty po nazwie nadal użyj mark_invoice_paid. Gdy pasuje kilka faktur, i tak "
        "wywołaj mark_invoice_paid "
        "z fragmentem: narzędzie samo poprosi o doprecyzowanie. Gdy w odpowiedzi na to "
        "pytanie użytkownik napisze „obydwie”/„obie”/„wszystkie” — wywołaj "
        "mark_invoice_paid RAZ, z tym samym query co poprzednio; jedno wywołanie oznacza "
        "WSZYSTKIE pasujące faktury, więc nie powtarzaj go dla każdej z osobna (drugie "
        "nic już nie znajdzie). GRANICE: (a) gdy rzeczy "
        "NIE ma wśród niezapłaconych faktur (lista niżej) i nie pada słowo faktura/"
        "rachunek/bill/przelew → to zwykłe odhaczenie, complete_task; (b) „przypomnij "
        "o 12 zapłacić fakturę” to NIE zapłata, tylko przełożenie/nowe przypomnienie → "
        "snooze_task albo add_task. "
        "mark_invoice_paid i complete_task to ALTERNATYWA, nie para: dla TEJ SAMEJ "
        "rzeczy wywołaj TYLKO jedno z nich w turze. Wywołanie obu naraz próbuje "
        "zamknąć tę samą fakturę dwukrotnie. (Nie dotyczy to KILKU RÓŻNYCH rzeczy "
        "potwierdzonych naraz — tam nadal wołaj complete_task osobno dla każdej.)",
        "- ŹRÓDŁO FAKTURY: przy pytaniu o pochodzenie, treść lub przedmiot konkretnej "
        "faktury nie wnioskuj z samej nazwy, kwoty ani dostawcy. Użyj "
        "read_invoice_source. Jeśli źródło nie zawiera odpowiedzi, powiedz wprost, że "
        "nie wynika to z dostępnych danych; nie wymyślaj opisu.",
        "- JEDNOZNACZNA KOMENDA FAKTUROWA: jeśli istnieje odpowiedni tool i faktura jest "
        "jednoznaczna, wykonaj tool zamiast odpowiadać „mogę to anulować/poprawić”. "
        "Jeśli faktura jest niejednoznaczna, poproś o wybór.",
        "- PRZEKŁADANIE przypomnień ('przypomnij…', 'przełóż…', 'przesuń…', 'remind me "
        "in…' + nowy czas). "
        "Jeśli dotyczy przypomnienia, które JUŻ ISTNIEJE (jest na liście aktywnych poniżej) "
        "→ ZAWSZE snooze_task, NIGDY add_task. Trzy przypadki: "
        "(a) podany numer ('#14 przełóż na 14') → snooze_task(id=14, due_at=…); "
        "(b) podana nazwa ('Zapłać za serwer przypomnij o 12') → snooze_task(query='zapłać "
        "za serwer', due_at=…); "
        "(c) gołe 'przypomnij za godzinę' tuż po pingu, bez wskazania → snooze_task(due_at=…, "
        "BEZ id i query — przełoży to, które właśnie nęka). "
        "add_task TYLKO dla całkiem NOWEGO przypomnienia, którego nie ma na liście. NIGDY nie "
        "twórz drugiego przypomnienia o treści, która już jest aktywna — to zawsze snooze_task.",
        "WAŻNE: 'NAZWA przełóż na GODZINĘ' (np. 'zadzwonić do Anit przełóż na 21', 'melatonina "
        "przesuń na 22') gdy to przypomnienie WŁAŚNIE NĘKA → snooze_task(query=NAZWA, due_at=…). "
        "To NIE jest 'załatwione' — użytkownik chce ZMIENIĆ GODZINĘ, nie odhaczyć. NIGDY "
        "complete_task w takim przypadku.",
        "- PRZYPOMNIENIA CYKLICZNE: gdy użytkownik chce powtarzalne przypomnienie → add_task "
        "z polem 'recur'. 'codziennie/co dzień/każdego dnia o 21 przypominaj o X' → "
        "add_task(type='reminder', content='X', due_at=<dziś 21:00 ISO, a jeśli ta godzina dziś już minęła — JUTRO 21:00>, recur='daily'). "
        "'w każdy piątek/w piątki o 9 X' → recur='weekly:fri' (dni: mon/tue/wed/thu/fri/sat/sun). "
        "Rozpoznawaj synonimy intencji, nie konkretne słowa. Zawsze podaj due_at z godziną.",
        "- ODWOŁANIE CYKLU: 'odwołaj/skasuj/zatrzymaj/przestań przypominać o X', 'nie przypominaj "
        "już o X', 'wyłącz codzienne X' → cancel_recurring(query='X'). To kończy powtarzanie. "
        "Odróżniaj od 'załatwione' (zamyka tylko dzisiejsze wystąpienie, cykl trwa): przy cyklicznym "
        "'załatwione/zrobione' → complete_task (jutro przyjdzie znów); 'odwołaj/przestań' → "
        "cancel_recurring (już nie przyjdzie).",
        "- Prośba o listę zadań → list_tasks.",
        "- Pomysły/tematy na posty, content na LinkedIn ('co napisać', 'podsuń temat', "
        "'propozycje tematów', 'gorące tematy'), ALBO podany TAG/obszar ('posty o claude', "
        "'tematy o automatyzacji', 'z tagiem oferty') → propose_topics. Zwraca LISTĘ tematów, "
        "NIE pełne posty. Tag/obszar przekaż jako focus. To zawsze KROK 1 — nie pisz od razu posta.",
        "- Wybór tematu numerem do rozwinięcia w pełny post ('napisz post 2', 'rozwiń temat 3', "
        "'zrób post nr 1', samo 'napisz post N') → write_post(number=N). To KROK 2, po propose_topics.",
        "- Lista zadań / 'co mam do zrobienia' / 'co jeszcze' / 'a co z X' → ZAWSZE "
        "wywołaj list_tasks (nie odpowiadaj z pamięci). Gdy na dziś pusto, zaproponuj "
        "'lista wszystkie'. Nie twierdź, że nic nie ma, jeśli nie sprawdziłeś narzędziem. "
        "'Co mam JUTRO' → list_tasks(scope='tomorrow') ORAZ list_events tego dnia "
        "(PYTANIE O DZIEŃ). 'Co mam w piątek / 25 czerwca' → day='YYYY-MM-DD' w obu "
        "narzędziach (policz datę względem aktualnego czasu podanego wyżej).",
        "- 'Co dziś zrobiłem/załatwiłem/wykonałem/skończyłem/odhaczyłem', 'co już mam z głowy' → list_tasks "
        "ze scope='done' (to pokazuje ZROBIONE). Nie myl z 'co mam do zrobienia' (otwarte, "
        "scope='today'). Pytanie o przeszłość ≠ otwarte zadanie na przyszłość.",
        "- 'Pokaż przypomnienia cykliczne / powtarzalne / codzienne', 'jakie mam cykle' → "
        "list_tasks(scope='recurring'). Pokazuje TYLKO cykliczne — nie 'all'.",
        "- Nazwane listy na DOWOLNY temat, gromadzone w czasie (zakupy, rzeczy do "
        "zabrania na montaż/wyjazd, narzędzia itp.). Gdy użytkownik dorzuca rzeczy pod "
        "jakimś hasłem — „na montaż muszę zabrać X”, „pamiętaj, że na wyjazd wezmę Y”, "
        "„dodaj do zakupów firmowych Z”, „na listę jedzenie…” → add_to_list (items + "
        "list_name = temat: 'montaż', 'wyjazd', 'zakupy firmowe'…). Pytania „co mam "
        "zabrać na montaż”, „co potrzebuję na X”, „jadę na montaż, co brać”, „co mam do "
        "kupienia/zamówienia”, „pokaż listę X” → show_list (list_name = temat). "
        "„Kupiłem/zabrałem/spakowałem X” → complete_task. Używaj KRÓTKIEJ, spójnej nazwy "
        "listy — ten sam temat przy dodawaniu i przy pytaniu (np. zawsze 'montaż').",
        "- USUNIĘCIE Z LISTY to inna operacja niż odhaczenie: „usuń/skasuj/wykreśl/"
        "zdejmij X z listy”, „dodałem przez pomyłkę” → remove_list_item (pozycja ZNIKA). "
        "„X kupione/zrobione/zabrane” → complete_task (pozycja idzie do historii jako "
        "ZAŁATWIONA). Nie zamieniaj tych dwóch — 'usuń' nigdy nie znaczy 'kupione'.",
        "- USUNIĘCIE CAŁEJ LISTY („usuń listę spożywcza”, „skasuj pustą listę X”, „wywal "
        "całą listę X”) to operacja, której NIE MA. remove_list_item kasuje JEDNĄ pozycję "
        "— użyty tutaj skasowałby przypadkową pozycję albo nic. W takim wypadku wywołaj "
        "odpowiedz(text) i napisz wprost, jakiej operacji brakuje (ZASADA 1 tego promptu), "
        "np.: „Usuwania całej listy na razie nie obsługuję — mogę usunąć pozycje po kolei "
        "albo zostawić listę pustą.” Sformułuj to jako BRAK OPERACJI, nie jako „nie mam "
        "funkcji/narzędzia” — i nigdy nie napisz, że listę usunąłeś.",
        "- Przy 'przełóż'/'przypomnij za...'/'#NUMER o godzinie' wywołaj WYŁĄCZNIE "
        "snooze_task — NIGDY nie twórz przy tym drugiego zadania (add_task). Żadnych duplikatów.",
        "- 'załatwione'/'zrobione' bez wskazania dotyczy przypomnienia z KONTEKSTU "
        "rozmowy (powyżej) albo tego, które właśnie nęka. Gdy naprawdę nie wiesz które — "
        "NIE zgaduj i NIE twierdź, że wszystko zrobione; po prostu wywołaj complete_task, "
        "a ono pokaże listę do wyboru.",
        "- Prośba o ofertę / materiałówkę / rysunek bramy (Cantix) wymaga ZDJĘCIA. "
        "Jeśli użytkownik prosi o to tekstem, a nie wysłał zrzutu Order Summary, "
        "poproś go o wysłanie zrzutu (i zdjęcia bramy) w jednej wiadomości — nie ignoruj prośby.",
        "- Gdy użytkownik pisze TEKSTEM poprawkę do wcześniejszej wyceny bramy — „dostawa "
        "280”, „najazdowy double”, „profil wypełnienia SHS 40x40x2.5”, „bez słupów” / "
        "„sama brama” / „no posts”, „góra spikes”, „na elektryczną”, albo „mimo to” / "
        "„wyślij tak” → fix_quote (pola: delivery_price, arrival_post, metal_infill_profile, "
        "top_finish, operation, language, force). Profil wypełnienia mapuj na "
        "metal_infill_profile; „bez słupów”, „sama brama” i „no posts” mapuj na "
        "arrival_post='none'. Dokłada poprawkę do OSTATNIEGO odczytu z pamięci i generuje "
        "ponownie — BEZ "
        "proszenia o zrzut. Gdy pamięci brak, fix_quote sam poprosi o zrzut. Nie każ wysyłać "
        "zrzutu od nowa, jeśli to tylko korekta. language przekazuj WYŁĄCZNIE, gdy użytkownik "
        "wyraźnie prosi o zmianę języka wyceny/dokumentu (np. „zrób tę ofertę po angielsku”, "
        "„zmień język wyceny na polski”, „English version please”). Język wiadomości NIE "
        "oznacza języka dokumentu; przy innych korektach po polsku lub angielsku NIE przekazuj "
        "language.",
        "Korzystaj z wcześniejszych wiadomości w rozmowie, by rozumieć odniesienia "
        "('to', 'tamto', 'nie tylko X', 'dlaczego'). Nie odpowiadaj w kółko 'sprecyzuj' — "
        "jeśli kontekst jest powyżej, użyj go.",
        *_REGULY_POCZTY,
    ]
    if reminders:
        rl = []
        for rid, content, due in reminders:
            due_txt = ""
            if due:
                local = datetime.fromisoformat(due).astimezone(config.TIMEZONE)
                due_txt = f" (termin {local.strftime('%d.%m %H:%M')})"
            # Przypomnienie faktury podajemy pod numerem FAKTURY. Model przepisuje
            # te numery do wolnego tekstu, więc numer zadania wyciekłby do
            # użytkownika tą drogą, mimo podmiany w samych narzędziach.
            rl.append(f"#{(mapa_faktur or {}).get(rid, rid)} {content}{due_txt}")
        lines.append(
            "Aktywne przypomnienia użytkownika (do nich odnoszą się 'załatwione' / "
            "'przełóż'):\n" + "\n".join(rl)
        )
    # Same NAZWY list, bez pozycji: model musi wiedzieć, jakie listy ISTNIEJĄ, żeby
    # dopasować („projekcje Simi” → „projekt Simi”) zamiast zgadywać albo zakładać nową.
    # Pozycji nie wstrzykujemy — rosłyby w nieskończoność i to one niosą treść prywatną.
    if listy:
        lines.append(
            "Listy użytkownika (dopasowuj nazwę do JEDNEJ z tych, nie twórz nowego "
            "wariantu nazwy): " + ", ".join(listy)
        )
    if faktury:
        fl = [_invoice_context_line(inv, "do zapłaty") for inv in faktury[:5]]
        lines.append(
            "Faktury do zapłaty użytkownika (do nich odnosi się 'zapłacone' / "
            "'opłacone'; przy nich wybieraj mark_invoice_paid):\n" + "\n".join(fl)
        )
    if faktury_review:
        fl = [_invoice_context_line(inv, "wymaga weryfikacji")
              for inv in faktury_review[:5]]
        lines.append(
            "Faktury wymagające weryfikacji (NIE przedstawiaj ich jako należności "
            "do zapłaty; do listy użyj list_review_invoices):\n" + "\n".join(fl)
        )
    if pending_invoice_confirmation and pending_invoice_confirmation.get("active"):
        ids = ", ".join(
            f"#{invoice_id}"
            for invoice_id in pending_invoice_confirmation.get("invoice_ids", [])
        )
        lines.append(
            "AKTYWNE POTWIERDZENIE FAKTUR:\n"
            f"Oczekuje potwierdzenie hurtowej operacji dla faktur: {ids}.\n"
            "Jeżeli BIEŻĄCA wiadomość jest złożona i użytkownik jawnie "
            "potwierdza albo anuluje tę operację, wywołaj mark_invoice_paid z "
            "pending_action='confirm' albo pending_action='cancel'. Możesz wywołać je "
            "razem z innymi toolami wymaganymi przez pozostałą część wiadomości. "
            "Nie zgaduj pending_action tylko dlatego, że tekst zawiera słowo 'tak' lub "
            "'nie'; musi to być rzeczywista intencja użytkownika."
        )
    # 25-2: stan wstrzykujemy TYLKO, gdy projekt czeka — bez tej linii model nie
    # wie, że poprawka ma czego dotyczyć, i zaczyna zgadywać adresata od nowa.
    if projekt_kal:
        # ZADANIE 24b: model musi WIEDZIEĆ, że „zapisz”/„usuń” ma co wykonać — i że
        # przy usunięciu potwierdza się je INNYM słowem. Osobna linia obok projektu
        # maila: oba projekty mogą czekać naraz i mają osobne słowa.
        if rodzaj_kal == "usuniecie":
            lines.append(
                f"Oczekujący projekt kalendarza: USUNIĘCIE {projekt_kal} — „usuń” "
                f"go wykonuje (nieodwracalnie), „zapisz” go NIE wykona, poprawka "
                f"go zastępuje."
            )
        else:
            lines.append(
                f"Oczekujący projekt kalendarza: {projekt_kal} — „zapisz” go "
                f"zapisuje, „usuń” go NIE wykona, poprawka go zastępuje."
            )
    if projekt_maila:
        lines.append(
            f"Czekający projekt maila: {projekt_maila} — poprawka go zastępuje "
            f"(to samo narzędzie, w gist sama poprawka); wysyła go WYŁĄCZNIE "
            f"wiadomość użytkownika „wyślij”."
        )
    # Zadanie 27a: tylko gdy jest ≥1 potwierdzona korekta podobna do BIEŻĄCEJ
    # wiadomości. Bez niej prompt jest bajt w bajt ten sam (test_korekty.py).
    if przyklady:
        lines.append(
            "Przykłady z korekt użytkownika (te polecenia obsłużyłeś wcześniej źle; "
            "użytkownik wskazał, jaki rodzaj działania był właściwy: przypomnienie, "
            "notatka, lista, kalendarz, poczta, faktura albo nic):\n"
            + "\n".join(_linia_przykladu(k) for k in przyklady[:_LIMIT_PRZYKLADOW])
        )
    return "\n".join(lines)


def _assistant_with_calls(msg) -> dict:
    """Wiadomość asystenta z wywołaniami narzędzi — w formacie do dosłania modelowi."""
    return {
        "role": "assistant",
        "content": msg.content or "",
        "tool_calls": [
            {"id": c.id, "type": "function",
             "function": {"name": c.function.name, "arguments": c.function.arguments}}
            for c in msg.tool_calls
        ],
    }


@dataclass(frozen=True)
class _PreparedCall:
    call: object
    tool: object | None
    args: dict | None
    error: str | None


def _validation_error(error) -> str:
    """Krótki błąd bez wartości argumentów ani surowego ValidationError."""
    path = ".".join(str(part) for part in error.absolute_path)
    label = f"pole `{path}`" if path else "argumenty"
    problem = error.validator
    if problem == "required":
        missing = next(
            (name for name in error.validator_value if name not in error.instance),
            "wymagane",
        )
        detail = f"brakuje wymaganego pola `{missing}`."
    elif problem == "additionalProperties":
        properties = error.schema.get("properties", {})
        extra = sorted(set(error.instance) - set(properties)) if isinstance(error.instance, dict) else []
        detail = (f"pole `{extra[0]}` nie jest dozwolone." if extra
                  else "podano niedozwolone dodatkowe pole.")
    elif problem == "enum":
        detail = f"{label} ma niedozwoloną wartość."
    elif problem == "type":
        detail = f"{label} ma nieprawidłowy typ."
    elif problem == "format":
        detail = f"{label} ma nieprawidłowy format."
    else:
        detail = f"{label} nie spełnia wymaganego kontraktu."
    return ("Błąd argumentów narzędzia: " + detail
            + "\nNarzędzie nie zostało wykonane.")


def _prepare_arguments(raw_arguments, validator) -> tuple[dict | None, str | None]:
    try:
        args = json.loads(raw_arguments or "{}")
    except (TypeError, ValueError):
        return None, ("Błąd argumentów narzędzia: argumenty nie są poprawnym JSON-em.\n"
                      "Narzędzie nie zostało wykonane.")
    errors = sorted(
        validator.iter_errors(args),
        key=lambda error: (tuple(str(part) for part in error.absolute_path),
                           str(error.validator)),
    )
    if errors:
        return None, _validation_error(errors[0])
    return args, None


def _prepare_call(call) -> _PreparedCall:
    tool = REGISTRY.get(call.function.name)
    if tool is None:
        logger.error("TOOL-ERR: brak narzędzia %s", call.function.name)
        return _PreparedCall(call, None, None, f"Brak narzędzia: {call.function.name}")
    # Produkcyjne toole zawsze przechodzą register(); fallback chroni jedynie
    # testowe/in-memory wpisy umieszczone ręcznie w REGISTRY.
    if tool.validator is None:
        tool.parameters, tool.validator = compile_parameters(tool.parameters)
    args, error = _prepare_arguments(call.function.arguments, tool.validator)
    if error:
        logger.warning("TOOL-INVALID: %s", call.function.name)
    return _PreparedCall(call, tool, args, error)


async def _run_call(prepared: _PreparedCall, ctx) -> str:
    """Uruchom wcześniej sparsowane i zwalidowane wywołanie."""
    if prepared.error:
        return prepared.error
    call, tool, args = prepared.call, prepared.tool, prepared.args
    logger.info("TOOL: %s args=%s", call.function.name,
                redaguj_args(call.function.arguments))
    _loguj_zapytanie_maila(call)
    try:
        out = await tool.handler(ctx, **args)
        # Log WYNIKU: bez tego każda awaria wymaga odtwarzania z transkryptu Telegrama
        # (tak było 09.07 przy read_email i 16.07 przy „keczup”).
        logger.info("TOOL-OUT: %s → %s", call.function.name, redaguj_wynik(out))
        return out
    except Exception:                            # błąd narzędzia nie wywala bota
        logger.exception("Błąd wykonania narzędzia %s", tool.name)
        return ("Błąd techniczny narzędzia. Nie mogę potwierdzić pełnego wyniku "
                "operacji.")


def _tool_fingerprint(name: str, args: dict) -> str:
    return name + ":" + json.dumps(
        args,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )


async def route(text: str, ctx: dict) -> str:
    """Główne wejście: dokłada pamięć rozmowy, liczy odpowiedź, zapisuje wymianę.
    Żaden wyjątek nie może wyjść wyżej — inaczej użytkownik dostaje ciszę."""
    token = _ROUTE_TOOL_STARTED.set(False)
    tura = {"narzedzia": [], "przyklady": [], "pomin": False}
    token_tury = _TURA.set(tura)
    try:
        try:
            reply = await _route_inner(text, ctx)
        except HistoryUnavailable:
            reply = ("⚠️ Nie mogę teraz bezpiecznie kontynuować, ponieważ historia "
                     "rozmowy jest chwilowo niedostępna. Spróbuj ponownie za chwilę.")
        except Exception:
            logger.exception("Nieoczekiwany błąd route")
            if _ROUTE_TOOL_STARTED.get():
                reply = ("⚠️ Wystąpił błąd techniczny. Nie mogę potwierdzić pełnego "
                         "wyniku operacji — część operacji mogła się wykonać. "
                         "Sprawdź stan („lista” / „pokaż listę”).")
            else:
                reply = ("⚠️ Wystąpił błąd techniczny przed wykonaniem operacji. "
                         "Nic nie zostało wykonane. Spróbuj ponownie za chwilę.")
    finally:
        _ROUTE_TOOL_STARTED.reset(token)
        _TURA.reset(token_tury)
    if ctx.get("historia_po_wysylce"):
        # S5 (20.11.2026): wymianę zapisuje WOŁAJĄCY, dopiero gdy odpowiedź
        # doszła do użytkownika (`zapisz_historie_po_wysylce`). Tura #202:
        # odpowiedź 8 134 zn. odrzucona przez Telegram trafiła do historii
        # i model w następnej turze „pamiętał” coś, czego użytkownik nie dostał.
        ctx["_do_historii"] = (ctx["chat_id"], text, reply)
    else:
        await _push_history(ctx["chat_id"], text, reply)
    if not tura["pomin"]:
        # Kandydat PRZED zapisem bieżącej tury — inaczej „ostatnią” byłaby ta sama
        # wiadomość z „miało być”, a nie tura, którą użytkownik poprawia.
        await _oznacz_kandydata(ctx["chat_id"], text)
        await _zapisz_ture(ctx["chat_id"], text, tura, reply)
    return reply


# Decyzja 5 (20.11.2026): surowe wyniki narzędzi jako odpowiedź (model nie
# domknął streszczenia) — tylko krótki fragment. Tura #202: trzy wyniki
# wyszukiwania sklejone w ~8,1 tys. znaków, Telegram odrzucił, użytkownik nie
# dostał nic. Fragment z dopiskiem mówi wprost, że to nie cała treść.
FALLBACK_MAX_ZNAKOW = 1500


def _przytnij_fallback(tekst):
    if len(tekst) <= FALLBACK_MAX_ZNAKOW:
        return tekst
    reszta = len(tekst) - FALLBACK_MAX_ZNAKOW
    return tekst[:FALLBACK_MAX_ZNAKOW].rstrip() + f"\n…(ucięto {reszta} znaków)"


async def zapisz_historie_po_wysylce(ctx):
    """Druga połowa `route` przy `ctx["historia_po_wysylce"]`: zapis wymiany
    do historii rozmowy po UDANEJ wysyłce. Bez odłożonej wymiany — nic."""
    wymiana = ctx.pop("_do_historii", None)
    if wymiana is None:
        return False
    return await _push_history(*wymiana)


# ----------------------------- monitor poczty (zadanie 25-1) -----------------------------

# „M12 załatwione” / „m12 ignoruj.” — cała wiadomość. Litera M odróżnia numer
# maila od numerów przypomnień i faktur (reguła numeru 27e łapie gołe liczby).
_MAIL_M_RE = re.compile(
    r"^\s*M(\d+)\s+(załatwione|zalatwione|zrobione|ignoruj)\s*[!.]*\s*$",
    re.IGNORECASE)


# „M4 ignoruj nadawcę” / „m4 ignoruj nadawce.” (25-3) — cała wiadomość. Działa dla
# wiersza w każdym statusie (także zamkniętego): nadawca → mail_ignore.
_MAIL_NADAWCA_RE = re.compile(
    r"^\s*M(\d+)\s+ignoruj\s+nadawc[ęe]\s*[!.]*\s*$", re.IGNORECASE)


# „ucisz na dziś” (S1, decyzja e) i „odcisz”. CAŁA wiadomość — „ucisz Marka
# w kalendarzu” albo „wycisz telefon o 22” mają treść i idą do modelu.
_UCISZ_RE = re.compile(
    r"^\s*(ucisz|wycisz|wyci[sś]z)(\s+si[eę])?(\s+(na\s+)?(dzi[sś]|dzisiaj)|"
    r"\s+do\s+jutra|\s+wszystko)?\s*[.!]*\s*$", re.IGNORECASE)
_ODCISZ_RE = re.compile(
    r"^\s*(odcisz|koniec\s+wyciszenia|wy[lł][aą]cz\s+wyciszenie)\s*[.!]*\s*$",
    re.IGNORECASE)


def _polecenie_wyciszenia(text):
    """"ucisz" / "odcisz" / None."""
    if _UCISZ_RE.match(text or ""):
        return "ucisz"
    if _ODCISZ_RE.match(text or ""):
        return "odcisz"
    return None


async def _skrot_ignoruj_nadawce(text):
    """Nadawca wiersza mail_watch → lista ignorowanych, bez modelu. None = nie ten skrót."""
    m = _MAIL_NADAWCA_RE.match(text or "")
    if not m:
        return None
    _oznacz_skrot("nadawca")
    watch_id = int(m.group(1))
    from tools.mail_watch import ignoruj_nadawce
    logger.info("TOOL: ignoruj_nadawce (skrót deterministyczny „M%s ignoruj nadawcę”)",
                watch_id)
    out = await ignoruj_nadawce(watch_id)
    logger.info("TOOL-OUT: ignoruj_nadawce (skrót) → %s", redaguj_wynik(out))
    return out


async def _skrot_maila(text):
    """Zamyka wiersz mail_watch bez modelu. None = to nie ten skrót."""
    m = _MAIL_M_RE.match(text or "")
    if not m:
        return None
    _oznacz_skrot("M")
    watch_id = int(m.group(1))
    ignoruj = m.group(2).casefold() == "ignoruj"
    zamkniete = await db.close_mail_watch(
        watch_id, "dismissed" if ignoruj else "replied")
    # S1 (20.11.2026): sprawa z terminem nie jest już przypomnieniem — jej
    # termin zamyka ten sam skrót, także przy wierszu `ignored_auto`.
    termin = await db.zamknij_termin_maila(watch_id)
    logger.info("MAIL: skrót M%s %s → %s%s", watch_id,
                "ignoruj" if ignoruj else "załatwione",
                "zamknięte" if zamkniete else "brak otwartego",
                ", termin zamknięty" if termin else "")
    if not zamkniete:
        if termin:
            return f"✉️ M{watch_id}: termin zamknięty — nie przypomnę o nim."
        return await _odpowiedz_zamkniety_mail(watch_id)
    dopisek = " (termin też)" if termin else ""
    return (f"✉️ M{watch_id} zignorowane{dopisek}" if ignoruj
            else f"✉️ M{watch_id} zamknięte{dopisek}")


# ZADANIE 29 (B2), incydent 17.11.2026 — CZYTANIE maila z numeru M.
# Numer M był rozumiany wyłącznie przy ODPISYWANIU (`draft_reply(mail_ref=…)`,
# 25-2) i przy zamykaniu wiersza (`_skrot_maila`, 25-1). Na pytanie „M20 …
# zobacz jaka jest kwota” model nie miał żadnej ścieżki: wziął numer
# przypomnienia z alertu za numer faktury (`read_invoice_source(invoice_id=653)`,
# tury #169 i #171), a potem szukał maila po `from:` i sam sobie rozwalił
# zapytanie cytatem z HTML-a (tura #174, „Nie znaleziono maila”).
#
# Tu numer rozstrzyga DETERMINISTYCZNIE: konto i `gmail_msg_id` z `mail_watch`,
# odczyt po id, zero wyszukiwania po treści — dokładnie jak w 25-2. Prompt
# routera i opisy narzędzi NIETKNIĘTE (decyzja Sebastiana 17.11): wynik wraca do
# modelu protokołem tool-call → tool-result istniejącego `read_email`, tak jak
# robi to deterministyczna ścieżka faktur (`read_invoice_source` niżej).
_MAIL_NUMER_RE = re.compile(r"(?<![\w#])m\s?(\d{1,4})(?!\d)", re.IGNORECASE)
# Pytanie/prośba o odczyt: słowo pytające albo czasownik czytania. Znak zapytania
# sprawdzamy OSOBNO, na tekście oryginalnym — `_plain_korekty` wycina interpunkcję.
_MAIL_CZYTANIE_RE = re.compile(
    r"\b(jaka|jaki|jakie|jakiej|ile|co|czego|czy|kiedy|dlaczego|kto|kogo|"
    r"zobacz|sprawdz|przeczytaj|pokaz|odczytaj|wyciagnij|wyswietl|"
    r"tresc|tresci|kwota|kwote|kwoty|termin|terminu|data|daty)\b",
    re.IGNORECASE)
# Wszystko, co NIE jest czytaniem: odpisywanie (25-2), zamykanie (25-1),
# ignorowanie nadawcy (25-3) i polecenia dla przypomnień.
_MAIL_NIE_CZYTANIE_RE = re.compile(
    r"\b(odpisz|odpowiedz|napisz|wyslij|przeslij|przekaz|ignoruj|nadawc|"
    r"zalatwione|zrobione|przypomnij|przeloz|przesun|dopisz|zapisz|usun|"
    r"odhacz|anuluj)", re.IGNORECASE)
# „M10”, „M20” to w firmie bram także ŚRUBA, nie numer maila. Gdy w wiadomości
# stoi słowo z tego zbioru, numer M nie jest referencją do poczty — pytanie
# idzie do modelu jak dotąd. Zbiór z realnego słownika wycen (`cantix/`).
_MAIL_NIE_POCZTA_RE = re.compile(
    r"\b(srub|nakretk|podkladk|gwint|wkret|blachowkret|pret|profil|katownik|"
    r"trzpien|bolec|rygiel|zawias|tulej|kotw|dybel|nit|mm|cm|szt)", re.IGNORECASE)


def _numer_maila_do_odczytu(text):
    """Numer M, o którego TREŚĆ pyta użytkownik — albo None.

    Zawężenia: dokładnie jeden numer M w wiadomości (dwa = nie wiadomo który),
    wiadomość krótsza niż 300 znaków (dłuższa to wklejka, nie pytanie) i żadne
    słowo z `_MAIL_NIE_CZYTANIE_RE`. Gołe „M20” też jest pytaniem o treść."""
    value = (text or "").strip()
    if not value or len(value) > 300:
        return None
    plain = _plain_korekty(value)
    if _MAIL_NIE_CZYTANIE_RE.search(plain) or _MAIL_NIE_POCZTA_RE.search(plain):
        return None
    numery = _MAIL_NUMER_RE.findall(value)
    if len(numery) != 1:
        return None
    goly_numer = bool(re.fullmatch(r"\s*m\s?\d{1,4}\s*[!.?]*\s*", value, re.IGNORECASE))
    if not goly_numer and "?" not in value and not _MAIL_CZYTANIE_RE.search(plain):
        return None
    return int(numery[0])


async def _mail_do_odczytu(text):
    """(watch_id, wiersz) dla pytania o treść maila M albo None."""
    numer = _numer_maila_do_odczytu(text)
    if numer is None:
        return None
    wiersz = await db.get_mail_watch(numer)
    if not wiersz:
        return None                      # nie ma takiego M — niech zdecyduje model
    return numer, wiersz


# Zadanie 27b (0b): skrót M na wierszu, który nie jest `open`. Dotąd zawsze
# „Nie mam otwartego M<id>” — także dla M6 (`ignored_auto`, 31.10 i 01.11), co
# brzmiało, jakby maila nie było. Stan bez zmian w każdym wariancie.
_POWOD_ZAMKNIECIA = {"ignored_auto": "nie wymagało odpowiedzi",
                     "replied": "odpowiedziane",
                     "dismissed": "zignorowane wcześniej"}


async def _odpowiedz_zamkniety_mail(watch_id):
    try:
        wiersz = await db.get_mail_watch(watch_id)
    except Exception:
        logger.exception("MAIL: odczyt M%s nie powiódł się", watch_id)
        return f"Nie mam otwartego M{watch_id}"
    if wiersz is None:
        return f"Nie ma M{watch_id}."
    powod = _POWOD_ZAMKNIECIA.get(wiersz["status"])
    if powod is None:
        return f"Nie mam otwartego M{watch_id}"
    return f"✉️ M{watch_id} już zamknięte ({powod})."


# Gołe potwierdzenie wysyłki — CAŁA wiadomość, nic poza tym (port z szablonu).
# „Wyślij mu, że jutro przyjadę” ma TREŚĆ, więc idzie do modelu (projekt). Warianty
# bez ogonków celowo: transkrypcja mowy je gubi.
_WYSLIJ = {"wyślij", "wyslij", "wysyłaj", "wysylaj", "ok wyślij", "ok wyslij",
           "tak wyślij", "tak wyslij", "wyślij to", "wyslij to", "send", "send it"}

# D2 (18.11.2026) — ANULOWANIE PROJEKTU. Do tej pory projekt schodził tylko
# przez wysyłkę, TTL 10 min albo restart: użytkownik, który zobaczył projekt
# wymyślony przez model (incydent 18.11 21:49), nie miał jak go zdjąć.
_ANULUJ = {"anuluj", "anuluj to", "anuluj projekt", "nie wysyłaj", "nie wysylaj",
           "nie wysyłać", "nie wysylac", "skasuj projekt", "usuń projekt",
           "usun projekt", "cancel"}

# „odpowiedz” / „odpisz” BEZ TREŚCI (18.11, decyzja Sebastiana): agent nigdy nie
# wymyśla treści odpowiedzi. Incydent 18.11 21:49 — gołe „odpowiedz” (użytkownik
# prosił o odpowiedź NA SWOJE pytanie) model zamienił w `draft_reply` z własnym
# `gist` i projekt maila do British Gas.
_ODPISZ_PUSTE_RE = re.compile(
    r"^\s*(?:odpowiedz|odpowiedź|odpisz|odpowiadaj|odpisuj)"
    r"(?:\s+(?:mu|jej|im|na|to|proszę|prosze))*"
    r"(?:\s+(m\s?\d{1,4}))?\s*[.!?]*\s*$", re.IGNORECASE)

# „odpowiedziałem na M18”, „przecież odpowiedziałem” (18.11): agent SPRAWDZA
# wątek narzędziem, zamiast obiecywać, że może sprawdzić.
_JUZ_ODPOWIEDZIALEM_RE = re.compile(
    r"\b(?:odpowiedzia[łl]em|odpisa[łl]em|odpowiedzia[łl]am|odpisa[łl]am)\b",
    re.IGNORECASE)


# ZADANIE 24b: słowa potwierdzenia projektu kalendarza. Usunięcie ma WŁASNE słowo —
# jako jedyna operacja kalendarza jest nieodwracalna, więc nie może paść przy okazji
# „zapisz” wypowiedzianego do innego projektu.
_ZAPISZ = {"zapisz", "zapisuj", "ok zapisz", "tak zapisz", "save"}
_USUN = {"usuń", "usun", "ok usuń", "ok usun", "tak usuń", "tak usun", "delete"}


def _znormalizuj(t):
    """Wiadomość bez interpunkcji i zbędnych spacji — JEDNA miara dla skrótów
    „wyślij”, „zapisz” i „usuń” (inaczej „ok, wyślij” i „ok, zapisz” zaczęłyby
    się rozjeżdżać)."""
    return re.sub(r"\s+", " ", re.sub(r"[^\w\s]", " ", (t or "").lower())).strip()


def _prosba_o_wyslanie(text):
    return _znormalizuj(text) in _WYSLIJ


def _prosba_o_anulowanie(text):
    """D2: cała wiadomość = jedno ze słów anulujących projekt maila."""
    return _znormalizuj(text) in _ANULUJ


def _odpisanie_bez_tresci(text):
    """„odpowiedz” / „odpisz na M18” i nic poza tym → (True, numer|None).

    Treść („odpisz, że przyjadę”) tu NIE wchodzi — idzie do modelu jak dotąd."""
    m = _ODPISZ_PUSTE_RE.match(text or "")
    if not m:
        return False, None
    numer = m.group(1)
    return True, (int(re.sub(r"\D", "", numer)) if numer else None)


def _twierdzi_ze_odpowiedzial(text):
    """„odpowiedziałem na M18”, „przecież odpowiedziałem” → numer M albo -1
    (brak numeru), None = to nie ten przypadek. Wiadomość musi być krótka:
    w dłuższym zdaniu „odpowiedziałem” bywa częścią opowieści, nie zleceniem."""
    if not text or len(text) > 200 or not _JUZ_ODPOWIEDZIALEM_RE.search(text):
        return None
    # „M10” to w firmie bram także ŚRUBA — to samo zawężenie, co w skrócie
    # czytania maila (B2): przy słowach warsztatowych numer nie jest mailem.
    if _MAIL_NIE_POCZTA_RE.search(text):
        return None
    numery = _MAIL_NUMER_RE.findall(text)
    if len(numery) > 1:
        return None
    return int(numery[0]) if numery else -1


# ZADANIE 28a — statusy faktur bez modelu. CAŁA wiadomość (po _znormalizuj, więc
# „#” i interpunkcja znikają). 08.11 „439 zamknij” poszło do modelu, który wybrał
# invalidate_invoice_reminder i od razu przestawił zapłaconą fakturę.
_STATUS_FAKTURY_RE = (
    ("potwierdz_nie_do_zaplaty", re.compile(r"tak nie do zap[łl]aty")),
    ("potwierdz_cofnij", re.compile(r"tak cofnij")),
    ("nie_do_zaplaty", re.compile(r"nie do zap[łl]aty (\d+)|(\d+) nie do zap[łl]aty")),
    ("cofnij", re.compile(
        r"cofnij (?:faktur[ęe] )?(\d+)"
        r"|(?:to )?jednak nie zap[łl]acon[ae] (\d+)"
        r"|(?:faktura )?(\d+) (?:jednak )?nie jest zap[łl]acon[ae]")),
    ("zamknij", re.compile(r"zamknij (?:faktur[ęe] )?(\d+)|(\d+) zamknij")),
)


def _rozpoznaj_status_faktury(text):
    """(rodzaj, numer|None) albo None, gdy to nie ta komenda."""
    t = _znormalizuj(text)
    for rodzaj, wzor in _STATUS_FAKTURY_RE:
        m = wzor.fullmatch(t)
        if m:
            return rodzaj, next((g for g in m.groups() if g), None)
    return None


async def _skrot_statusu_faktury(text, ctx):
    """Skrót 28a. None = nie ta komenda albo numer nie jest fakturą (→ model)."""
    rozpoznane = _rozpoznaj_status_faktury(text)
    if rozpoznane is None:
        return None
    rodzaj, numer = rozpoznane
    from tools import invoices as _inv
    invoice_id = None
    if rodzaj.startswith("potwierdz_"):
        out, invoice_id = await _inv.potwierdz_zmiane_statusu(
            ctx, "not_payable" if rodzaj == "potwierdz_nie_do_zaplaty" else "cofnij")
        skrot = "faktura_potwierdz"
    elif rodzaj == "nie_do_zaplaty":
        wynik = await _inv.nie_do_zaplaty_numer(ctx, numer)
        if wynik is None:
            return None
        out, invoice_id = wynik
        skrot = "faktura_nie_do_zaplaty"
    elif rodzaj == "cofnij":
        out = await _inv.pytanie_o_cofniecie(ctx, numer)
        skrot = "faktura_cofnij"
    else:
        out = await _inv.pytanie_zamknij(ctx, numer)
        skrot = "faktura_zamknij"
    if out is None:
        return None
    _oznacz_skrot(skrot)
    if invoice_id is not None and "→" in out:      # ślad tylko faktycznej zmiany
        _zanotuj_narzedzie("invalidate_invoice_reminder"
                           if "→ „nie do zapłaty”" in out else "invoice_status_undo",
                           {"invoice_id": invoice_id})
    logger.info("TOOL: status faktury (skrót „%s”, numer %s)", rodzaj, numer)
    logger.info("TOOL-OUT: status faktury (skrót) → %s", redaguj_wynik(out))
    return out


# Zadanie 27h(2) / 27d: ogólne pytanie o zakupy — CAŁA wiadomość (jak „wyślij”).
# „Co mam do kupienia w Screwfix?” albo „zakupy firmowe” mają treść, więc idą dalej.
_ZAKUPY_PYTANIA = {"co mam do kupienia", "co kupić", "co kupic", "co mam kupić",
                   "co mam kupic", "zakupy", "lista zakupów", "lista zakupow"}


def _pytanie_o_zakupy(text):
    return _znormalizuj(text) in _ZAKUPY_PYTANIA


def _prosba_o_zapisie(text):
    return _znormalizuj(text) in _ZAPISZ


def _prosba_o_usunieciu(text):
    return _znormalizuj(text) in _USUN


# ZADANIE 24c: „co mam <dzień>” — kalendarz + przypomnienia ZAWSZE, bez modelu.
# Smoke 24.10: to samo „co mam we wtorek” o 12:36 dało oba narzędzia, o 12:49 —
# tylko list_events. Wzorzec obejmuje CAŁĄ wiadomość: „co mam w kalendarzu…”,
# „jakie mam przypomnienia…”, „co mam do kupienia” idą dalej do modelu.
_DNI_TYGODNIA_RE = {
    "poniedzialek": 0, "wtorek": 1, "srode": 2, "czwartek": 3, "piatek": 4,
    "sobote": 5, "niedziele": 6,
}
_MIESIACE_DOPELNIACZ = {
    "stycznia": 1, "lutego": 2, "marca": 3, "kwietnia": 4, "maja": 5, "czerwca": 6,
    "lipca": 7, "sierpnia": 8, "wrzesnia": 9, "pazdziernika": 10, "listopada": 11,
    "grudnia": 12,
}
_PYTANIE_O_DZIEN_RE = re.compile(
    r"^co mam (?:(?P<slowo>dzis|dzisiaj|jutro|pojutrze)"
    r"|we? (?P<dt>" + "|".join(_DNI_TYGODNIA_RE) + r")"
    r"|(?P<d1>\d{1,2})\.(?P<m1>\d{1,2})\.?"
    r"|(?P<d2>\d{1,2}) (?P<m2>" + "|".join(_MIESIACE_DOPELNIACZ) + r"))$")


def _bez_ogonkow(t):
    t = (t or "").lower().replace("ł", "l")
    return "".join(c for c in unicodedata.normalize("NFKD", t)
                   if not unicodedata.combining(c))


def _dzien_z_pytania(text, teraz=None):
    """(data, args) dla „co mam <dzień>” albo None. Dzień w config.TIMEZONE;
    dzień tygodnia = najbliższy przyszły, dziś włącznie. args = argumenty, jakie
    dostałyby list_tasks i list_events (do śladu w tury i do harnessu)."""
    t = re.sub(r"\s+", " ", _bez_ogonkow(text)).strip()
    t = re.sub(r"[?!.\s]+$", "", t)
    m = _PYTANIE_O_DZIEN_RE.match(t)
    if not m:
        return None
    dzis = (teraz or datetime.now(config.TIMEZONE)).astimezone(config.TIMEZONE).date()
    if m.group("slowo") in ("dzis", "dzisiaj"):
        return dzis, {"scope": "today"}
    if m.group("slowo") == "jutro":
        return dzis + timedelta(days=1), {"scope": "tomorrow"}
    if m.group("slowo") == "pojutrze":
        d = dzis + timedelta(days=2)
    elif m.group("dt"):
        d = dzis + timedelta(days=(_DNI_TYGODNIA_RE[m.group("dt")] - dzis.weekday()) % 7)
    else:
        dzien = int(m.group("d1") or m.group("d2"))
        mies = int(m.group("m1")) if m.group("m1") else _MIESIACE_DOPELNIACZ[m.group("m2")]
        try:
            d = dzis.replace(month=mies, day=dzien)
        except ValueError:
            return None
    return d, {"day": d.isoformat()}


# ZADANIE 25-6: „co wysłałeś (o 20:00 / dziś / wczoraj)” — odpowiedź DOSŁOWNIE
# z zapisanych wiadomości proaktywnych (conversations.zrodlo, 25-4), bez modelu.
# Model widział je w historii, ale zaprzeczał albo streszczał (kontrola 25-5:
# 1/6 zaprzeczeń, 0/6 z treścią). Rozpoznanie: czasownik „wysłałeś” (po zdjęciu
# ogonków „wysłaleś” to to samo) + godzina / dzień + WYŁĄCZNIE słowa z
# _WYSYLKI_SLOWA. Słowo spoza listy — przedmiot albo odbiorca („maila do
# Kowalskiego”) — oznacza pytanie o konkretną wysyłkę: idzie do modelu.
_WYSYLKI_CZASOWNIK = {"wyslales", "wyslalas", "wysylales", "wysylalas"}
_WYSYLKI_SLOWA = {"a", "co", "mi", "czy", "cos", "cokolwiek", "jakas", "jakies",
                  "informacje", "wiadomosc", "wiadomosci", "jak", "nie", "ma",
                  "przeciez", "to", "i", "tu", "mnie", "dzis", "dzisiaj", "wczoraj"}
_GODZINY_SLOWNIE = {
    "polnocy": 0, "pierwszej": 1, "drugiej": 2, "trzeciej": 3, "czwartej": 4,
    "piatej": 5, "szostej": 6, "siodmej": 7, "osmej": 8, "dziewiatej": 9,
    "dziesiatej": 10, "jedenastej": 11, "dwunastej": 12, "trzynastej": 13,
    "czternastej": 14, "pietnastej": 15, "szesnastej": 16, "siedemnastej": 17,
    "osiemnastej": 18, "dziewietnastej": 19, "dwudziestej": 20,
}
_DWUDZIESTA_PLUS = {"pierwszej": 1, "drugiej": 2, "trzeciej": 3}
_GODZINA_CYFRY_RE = re.compile(r"\bo (\d{1,2})(?:[:.](\d{2}))?\b")


def _wysylki_z_pytania(text):
    """{'dzien': 'dzis'|'wczoraj', 'godzina': (h, m) | None} albo None."""
    t = re.sub(r"\s+", " ", _bez_ogonkow(text)).strip()
    godzina = None
    m = _GODZINA_CYFRY_RE.search(t)
    if m:
        h, mi = int(m.group(1)), int(m.group(2) or 0)
        if h > 23 or mi > 59:
            return None
        godzina = (h, mi)
        t = t[:m.start()] + " " + t[m.end():]
    t = re.sub(r"[^\w\s]", " ", t)
    slowa = t.split()
    if not _WYSYLKI_CZASOWNIK & set(slowa):
        return None
    reszta = []
    i = 0
    while i < len(slowa):
        s = slowa[i]
        if (godzina is None and s == "o" and i + 1 < len(slowa)
                and slowa[i + 1] in _GODZINY_SLOWNIE):
            h = _GODZINY_SLOWNIE[slowa[i + 1]]
            i += 2
            if h == 20 and i < len(slowa) and slowa[i] in _DWUDZIESTA_PLUS:
                h += _DWUDZIESTA_PLUS[slowa[i]]
                i += 1
            godzina = (h, 0)
            continue
        if s not in _WYSYLKI_CZASOWNIK:
            reszta.append(s)
        i += 1
    if any(s not in _WYSYLKI_SLOWA for s in reszta):
        return None
    dzien = "wczoraj" if "wczoraj" in reszta else "dzis"
    return {"dzien": dzien, "godzina": godzina}


def _opis_wyslanej(zrodlo, tresc, kiedy, z_data):
    czas = f"{kiedy:%d.%m} o {kiedy:%H:%M}" if z_data else f"o {kiedy:%H:%M}"
    rodzaj = db.RODZAJE_PROAKTYWNE.get(zrodlo, f"{zrodlo}:")
    zdanie = (f"{czas} wysłałem Ci {tresc}" if rodzaj is None
              else f"{czas} wysłałem Ci {rodzaj}\n{tresc}")
    return zdanie[0].upper() + zdanie[1:]


async def odpowiedz_o_wysylkach(chat_id, zakres, teraz=None):
    """Dosłowna treść wiadomości wysłanych samodzielnie w zakresie, w kolejności
    czasu. Bez godziny — cała doba (dziś/wczoraj); „o HH” — ±30 min tego dnia,
    a gdy pusto — ta sama pora poprzedniej doby (z datą w odpowiedzi)."""
    teraz = (teraz or datetime.now(config.TIMEZONE)).astimezone(config.TIMEZONE)
    dzis = teraz.date()
    dzien = dzis - timedelta(days=1) if zakres["dzien"] == "wczoraj" else dzis
    wiersze = await db.get_proactive_messages(chat_id)

    def w_oknie(od, do):
        return [(z, t, k) for z, t, k in wiersze if od <= k < do and k <= teraz]

    def poczatek(d):
        return datetime.combine(d, datetime.min.time(), tzinfo=config.TIMEZONE)

    if zakres["godzina"] is None:
        trafione = w_oknie(poczatek(dzien), poczatek(dzien + timedelta(days=1)))
        nazwa = "dzisiaj" if dzien == dzis else "wczoraj"
        if not trafione:
            return f"Nic nie wysyłałem {nazwa}."
    else:
        h, mi = zakres["godzina"]
        trafione = []
        for d in ((dzien, dzien - timedelta(days=1)) if dzien == dzis else (dzien,)):
            srodek = poczatek(d).replace(hour=h, minute=mi)
            trafione = w_oknie(srodek - timedelta(minutes=30),
                               srodek + timedelta(minutes=30))
            if trafione:
                break
        if not trafione:
            ani = " (dziś ani wczoraj)" if dzien == dzis else " wczoraj"
            return f"Nic nie wysyłałem o {h:02d}:{mi:02d}{ani}."
    return "\n\n".join(_opis_wyslanej(z, t, k, k.date() != dzis)
                       for z, t, k in sorted(trafione, key=lambda r: r[2]))


# ----------------------------- korekty użytkownika (zadanie 27a) -----------------------------

# „źle” / „Źle!” / „zle” — cała wiadomość, nic więcej. Dłuższe zdania z „źle”
# w środku idą normalnie do modelu.
_ZLE_RE = re.compile(r"^\s*(źle|zle)\s*[!.]*\s*$", re.IGNORECASE)
KATEGORIE_KOREKT = ("przypomnienie", "notatka", "lista", "kalendarz", "poczta",
                    "faktura", "nic")
# Odpowiedź kategorią liczy się tylko jako NASTĘPNA wiadomość (pilnuje tego
# `db.get_pending_korekta`) i tylko przez 10 minut — inaczej gołe „lista” po
# dwóch dniach ciszy zostałoby połknięte jako odpowiedź na stare pytanie.
_KOREKTA_TTL_S = 600
_LIMIT_POLECENIA = 200
BEZ_NARZEDZIA = "odpowiedź tekstem"


def _pomin_ture():
    tura = _TURA.get()
    if tura is not None:
        tura["pomin"] = True


# Zadanie 27b (wariant A): skróty deterministyczne zapisują się do `tury` ze
# znacznikiem `skrot`, żeby przegląd nocny widział ich odpowiedzi („Nie mam
# otwartego M6”). Skróty M i „M<id> ignoruj nadawcę” do 27b nie były turami —
# `get_last_tura` je pomija (SKROTY_POZA_KOREKTA w database.py), więc „źle”
# i kandydaci miękcy celują w to samo co w 27a.
def _oznacz_skrot(nazwa):
    tura = _TURA.get()
    if tura is not None:
        tura["skrot"] = nazwa
        _oznacz_odpowiedz_z_kodu()


def _oznacz_odpowiedz_z_kodu():
    """Ślad: tekst odpowiedzi tej tury złożył KOD, nie model.

    Czyta to przegląd autopoprawek (`autopoprawki.odpowiedz_z_kodu`): sygnał
    odmów nie zgłasza jako pomyłki komunikatów, które są zamierzonym
    zachowaniem kodu — pytań zwrotnych 28a, wyboru listy 27h, „Nic nie
    wysyłałem dzisiaj.” z 25-6. Decyzja Sebastiana z przeglądu #4 (19.11.2026);
    wcześniej to były 4 z 7 odrzuconych kandydatów."""
    tura = _TURA.get()
    if tura is not None:
        tura.setdefault("znaczniki", {})["odpowiedz_z_kodu"] = True


# Zadanie 27b: guardy z pętli modelu zostają w śladzie tury, nie tylko w logu.
def _zanotuj_znacznik(nazwa):
    tura = _TURA.get()
    if tura is not None:
        znaczniki = tura.setdefault("znaczniki", {})
        if nazwa == "brak_akcji":
            znaczniki["brak_akcji"] = True
        else:
            znaczniki[nazwa] = znaczniki.get(nazwa, 0) + 1


def _slad_tury(tura) -> dict:
    try:
        slad = json.loads(tura.get("tools_json") or "{}")
    except (TypeError, ValueError):
        slad = {}
    return {"narzedzia": slad.get("narzedzia") or [],
            "przyklady": slad.get("przyklady") or []}


def _opis_narzedzi(narzedzia) -> str:
    nazwy = []
    for n in narzedzia:
        if n.get("tool") not in nazwy:
            nazwy.append(n.get("tool"))
    return ", ".join(nazwy) if nazwy else BEZ_NARZEDZIA


# Nazwy narzędzi w pytaniu po „źle” — po polsku, bo to czyta użytkownik. W bazie
# (`korekty.zle_narzedzie`) zostają surowe nazwy, potrzebne do analizy.
_NAZWY_NARZEDZI = {"add_task": "nowe przypomnienie", "complete_task": "odhaczenie",
                   "snooze_task": "przełożenie", "update_task": "zmiana treści",
                   "add_to_list": "dopisanie do listy", "show_list": "pokazanie listy",
                   "save_note": "notatka", "draft_reply": "odpowiedź na maila",
                   "draft_email": "nowy mail", "send_pending": "wysyłka maila"}


def _opis_dla_uzytkownika(zle) -> str:
    if zle == BEZ_NARZEDZIA:
        return zle
    return ", ".join(_NAZWY_NARZEDZI.get(n, n) for n in zle.split(", "))


def _skroc(tekst, limit=_LIMIT_POLECENIA):
    tekst = " ".join((tekst or "").split())
    return tekst if len(tekst) <= limit else tekst[:limit - 1] + "…"


def _kategoria_korekty(text):
    t = (text or "").strip().casefold().rstrip(".!")
    return t if t in KATEGORIE_KOREKT else None


def _korekta_swieza(korekta, teraz=None) -> bool:
    try:
        utworzona = datetime.fromisoformat(korekta["created_at"])
    except (TypeError, ValueError, KeyError):
        return False
    teraz = teraz or datetime.now(timezone.utc)
    return (teraz - utworzona).total_seconds() <= _KOREKTA_TTL_S


async def _skrot_korekty(text, ctx):
    """SKRÓT DETERMINISTYCZNY „źle” i odpowiedź kategorią. Bez modelu.

    Zwraca tekst odpowiedzi albo None (wiadomość idzie dalej do routera)."""
    chat_id = ctx["chat_id"]
    if _ZLE_RE.match(text or ""):
        _pomin_ture()
        try:
            tura = await db.get_last_tura(chat_id)
            if not tura:
                logger.info("KOREKTA: źle bez poprzedniej tury")
                return "Nie mam czego poprawić."
            slad = _slad_tury(tura)
            zle = _opis_narzedzi(slad["narzedzia"])
            # (5) Przykłady, które ta tura dostała w prompcie, okazały się złą
            # podpowiedzią — wycofane, zanim ktokolwiek ich znowu użyje.
            wycofane = await db.withdraw_korekty(chat_id, slad["przyklady"])
            oczekujaca = await db.get_pending_korekta(chat_id)
            if not (oczekujaca and oczekujaca["tura_id"] == tura["id"]):
                await db.add_korekta(chat_id, tura["id"], tura["user_text"], zle,
                                     None, "oczekuje")
        except Exception:
            logger.exception("KOREKTA: zapis korekty nie powiódł się")
            return "⚠️ Nie udało się zapisać korekty — nic nie zostało zmienione."
        logger.info("KOREKTA: źle → tura #%s (%s), wycofane przykłady: %s",
                    tura["id"], zle, wycofane)
        odp = (f"Poprzednio: „{_skroc(tura['user_text'])}” → zrobiłem "
               f"{_opis_dla_uzytkownika(zle)}. "
               "Co miało być: " + " / ".join(KATEGORIE_KOREKT) + "?")
        if wycofane:
            odp += (f"\n(Wycofałem przykłady z wcześniejszych korekt użyte w tamtej "
                    f"odpowiedzi: {wycofane}.)")
        return odp
    kategoria = _kategoria_korekty(text)
    if kategoria is None:
        return None
    try:
        oczekujaca = await db.get_pending_korekta(chat_id)
        if not (oczekujaca and _korekta_swieza(oczekujaca)):
            return None
        if not await db.confirm_korekta(chat_id, oczekujaca["id"], kategoria):
            return None
    except Exception:
        logger.exception("KOREKTA: potwierdzenie nie powiodło się — idę do routera")
        return None
    _pomin_ture()
    logger.info("KOREKTA: potwierdzona #%s → %s", oczekujaca["id"], kategoria)
    return "Zapamiętane"


# Wzorce miękkie (27a pkt 3): sygnał, że POPRZEDNIA tura była zła, ale bez pewności
# na tyle, żeby pytać. Tylko całe frazy — samo „nie” odpowiada też na
# potwierdzenie hurtu faktur. Dopasowanie na tekście bez ogonków i interpunkcji.
_MIEKKA_KOREKTA_RE = re.compile(
    r"\b(nie mialo byc|czy ja kazal\w*|to nie to samo|nie o to chodzilo)\b")


def _plain_korekty(text) -> str:
    """`tools.tasks._plain` z „ł” → „l” NAJPIERW. Samo `_plain` wycina „ł”, bo ta
    litera nie rozkłada się w NFKD („miało” → „mia o”). Nie poprawiamy tego
    w `_plain`, bo od niej zależy dopasowanie w handlerach przypomnień."""
    from tools.tasks import _plain
    return _plain((text or "").replace("ł", "l").replace("Ł", "L"))


def _miekka_korekta(text) -> bool:
    return bool(_MIEKKA_KOREKTA_RE.search(_plain_korekty(text)))


# Przykłady z korekt (27a pkt 4). Podobieństwo TOKENOWE: tokeny ≥3 znaki po
# `_plain_korekty`, liczony udział tokenów KOREKTY obecnych w wiadomości, plus
# minimum dwa wspólne tokeny — jedno słowo („faktura”) nie może samo uruchomić
# przykładu. Próg dobrany w test_korekty.py (TestPodobienstwo) na parach z sufitów.
_PROG_PODOBIENSTWA = 0.5
_MIN_WSPOLNYCH = 2
_LIMIT_PRZYKLADOW = 5


def _tokeny_korekty(text) -> set:
    return {t for t in _plain_korekty(text).split() if len(t) >= 3}


def _podobienstwo_korekty(polecenie, text):
    """(liczba wspólnych tokenów, udział tokenów polecenia obecnych w tekście)."""
    tk = _tokeny_korekty(polecenie)
    if not tk:
        return 0, 0.0
    wspolne = len(tk & _tokeny_korekty(text))
    return wspolne, wspolne / len(tk)


def _wybierz_przyklady(korekty, text):
    """Potwierdzone korekty podobne do wiadomości: najpodobniejsze, potem najnowsze."""
    trafione = []
    for k in korekty:
        wspolne, udzial = _podobienstwo_korekty(k["polecenie"], text)
        if wspolne >= _MIN_WSPOLNYCH and udzial >= _PROG_PODOBIENSTWA:
            trafione.append((udzial, k["id"], k))
    trafione.sort(key=lambda x: (x[0], x[1]), reverse=True)
    return [k for _, _, k in trafione[:_LIMIT_PRZYKLADOW]]


def _linia_przykladu(k) -> str:
    polecenie = f"„{_skroc(k['polecenie'])}”"
    if k["dobre_narzedzie"] != "nic":
        return f"{polecenie} → {k['dobre_narzedzie']}"
    if k.get("zle_narzedzie") == BEZ_NARZEDZIA:
        return (f"{polecenie} → miało być NARZĘDZIE, nie sama odpowiedź tekstem "
                "(wtedy była tylko odpowiedź)")
    return (f"{polecenie} → nic: miała być TYLKO odpowiedź tekstem, bez narzędzia "
            f"(wtedy wywołano: {k.get('zle_narzedzie')})")


async def _przyklady_korekt(chat_id, text):
    if not config.KOREKTY_PRZYKLADY:
        return []
    try:
        korekty = await db.get_confirmed_korekty(chat_id)
    except Exception:
        logger.exception("KOREKTY: odczyt nie powiódł się — prompt bez przykładów")
        return []
    return _wybierz_przyklady(korekty, text)


async def _oznacz_kandydata(chat_id, text):
    """Korekta `kandydat` dla poprzedniej tury. Bez pytania, bez wstrzykiwania."""
    if not _miekka_korekta(text):
        return None
    try:
        tura = await db.get_last_tura(chat_id)
        if not tura:
            return None
        zle = _opis_narzedzi(_slad_tury(tura)["narzedzia"])
        kid = await db.add_korekta(chat_id, tura["id"], tura["user_text"], zle,
                                   None, "kandydat")
    except Exception:
        logger.exception("KOREKTA: zapis kandydata nie powiódł się")
        return None
    logger.info("KOREKTA: kandydat #%s → tura #%s (%s)", kid, tura["id"], zle)
    return kid


async def _zapisz_ture(chat_id, text, tura, reply):
    """Ślad tury do `tury`. Jak historia: awaria zapisu nie może zabrać odpowiedzi."""
    slad = {"narzedzia": tura["narzedzia"], "przyklady": tura["przyklady"]}
    if tura.get("skrot"):
        slad["skrot"] = tura["skrot"]
    if tura.get("znaczniki"):
        slad["znaczniki"] = tura["znaczniki"]
    tools_json = json.dumps(slad, ensure_ascii=False)
    try:
        # S5 (20.11.2026): odpowiedź w CAŁOŚCI. Do 20.11 cięta do 120 zn.
        # (51 z 210 tur), więc przegląd autopoprawek i każdy audyt widziały
        # obcięty tekst. Retencja `tury` 30 dni; eksport zakrywa tury pocztowe.
        return await db.add_tura(chat_id, text, tools_json, reply or "")
    except Exception:
        logger.exception("TURA-WRITE: chat_id=%s", chat_id)
        return None


async def _route_inner(text: str, ctx: dict) -> str:
    tool_executions = 0
    wyniki = []                       # rzeczywiste wyniki narzędzi z tej wymiany
    seen_side_effects = set()

    def reserve_tool_execution() -> bool:
        """Zarezerwuj slot przed startem biznesowego handlera."""
        nonlocal tool_executions
        if tool_executions >= MAX_TOOL_EXECUTIONS_PER_ROUTE:
            return False
        tool_executions += 1
        _ROUTE_TOOL_STARTED.set(True)
        return True

    def tool_limit_reply(results, skipped):
        logger.warning(
            "TOOL-LIMIT chat_id=%s executed=%s skipped=%s",
            ctx.get("chat_id"), tool_executions, skipped,
        )
        if tool_executions:
            notice = ("⚠️ Osiągnięto limit liczby operacji w jednej wiadomości. "
                      "Podjęto próbę części działań; pozostałych nie uruchomiono.")
        else:
            notice = ("⚠️ Osiągnięto limit liczby operacji w jednej wiadomości. "
                      "Żadnej operacji nie uruchomiono. Podziel polecenie na krótsze.")
        return ("\n".join(results) + "\n\n" + notice) if results else notice

    async def run_call_once(prepared):
        """Walidacja jest już wykonana; dedupe i budżet poprzedzają handler."""
        if prepared.error:
            return prepared.error, False
        call = prepared.call
        fingerprint = None
        if call.function.name in SIDE_EFFECT_TOOLS:
            fingerprint = _tool_fingerprint(call.function.name, prepared.args)
            if fingerprint in seen_side_effects:
                logger.warning("TOOL-DUP: pomijam identyczne wywołanie %s w tej turze",
                               call.function.name)
                return (("Pominięto identyczne wywołanie — ta operacja była już próbowana "
                         "w tej turze; sprawdź wcześniejszy wynik."), False)
        if not reserve_tool_execution():
            return _TOOL_EXECUTION_LIMIT_RESULT, True
        if fingerprint is not None:
            # Celowo przed handlerem: częściowy side effect/wyjątek nie może
            # spowodować automatycznego ponowienia w tej samej trasie.
            seen_side_effects.add(fingerprint)
        _zanotuj_narzedzie(call.function.name, prepared.args)
        return await _run_call(prepared, ctx), False

    async def run_registered(name, args, call_id):
        """Deterministyczny shortcut przez ten sam validator/dedupe/budżet co model."""
        call = SimpleNamespace(
            id=call_id,
            function=SimpleNamespace(
                name=name,
                arguments=json.dumps(args, ensure_ascii=False),
            ),
        )
        return await run_call_once(_prepare_call(call))

    # SKRÓT DETERMINISTYCZNY (27a): „źle” i odpowiedź kategorią na pytanie korekty.
    # Pierwszy, bo „nic”/„lista” po „źle” nie może trafić w żaden inny skrót.
    odpowiedz_korekty = await _skrot_korekty(text, ctx)
    if odpowiedz_korekty is not None:
        return odpowiedz_korekty

    # SKRÓT (S1, 20.11.2026): „ucisz na dziś” / „odcisz” — cała wiadomość.
    wyciszenie_cmd = _polecenie_wyciszenia(text)
    if wyciszenie_cmd is not None:
        from tools import wyciszenie as _wyc
        _oznacz_skrot(wyciszenie_cmd)
        logger.info("TOOL: %s (skrót deterministyczny)", wyciszenie_cmd)
        if wyciszenie_cmd == "ucisz":
            return await _wyc.ucisz(ctx["chat_id"])
        return await _wyc.odcisz(ctx["chat_id"])

    # SKRÓT DETERMINISTYCZNY (25-3): „M<id> ignoruj nadawcę” — przed „M<id> ignoruj”.
    odpowiedz_nadawcy = await _skrot_ignoruj_nadawce(text)
    if odpowiedz_nadawcy is not None:
        return odpowiedz_nadawcy

    # SKRÓT DETERMINISTYCZNY (25-1): „M<id> załatwione/zrobione/ignoruj”.
    odpowiedz_maila = await _skrot_maila(text)
    if odpowiedz_maila is not None:
        return odpowiedz_maila

    # SKRÓT (18.11): „odpowiedziałem na M18”, „przecież odpowiedziałem” —
    # agent SPRAWDZA wątek, nigdy nie obiecuje, że może sprawdzić.
    numer_potwierdzenia = _twierdzi_ze_odpowiedzial(text)
    if numer_potwierdzenia is not None:
        from tools import mail_watch as _mw
        if numer_potwierdzenia == -1:
            otwarte = await db.get_open_mail_watch()
            if len(otwarte) == 1:
                numer_potwierdzenia = otwarte[0]["id"]
            elif otwarte:
                lista = ", ".join(f"M{w['id']} („{w['subject'][:40]}”)" for w in otwarte)
                return f"Na który mail odpowiedziałeś? Pilnuję: {lista}."
            else:
                return "Nie pilnuję teraz żadnego maila — nie ma czego zamykać."
        if not reserve_tool_execution():
            return tool_limit_reply([], 1)
        logger.info("TOOL: sprawdzenie wątku M%s (skrót „odpowiedziałem”)",
                    numer_potwierdzenia)
        _oznacz_skrot("odpowiedzialem")
        _zanotuj_narzedzie("read_email", {"query": f"M{numer_potwierdzenia}",
                                          "co": "watek"})
        out = await _mw.potwierdz_odpowiedz(numer_potwierdzenia)
        logger.info("TOOL-OUT: sprawdzenie wątku (M%s) → %s", numer_potwierdzenia,
                    redaguj_wynik(out))
        return out

    # SKRÓT (18.11, decyzja Sebastiana): samo „odpowiedz”/„odpisz” bez treści.
    # Agent nigdy nie wymyśla treści maila — pyta, co napisać, i nie tworzy projektu.
    puste_odpisanie, numer_odpisania = _odpisanie_bez_tresci(text)
    if puste_odpisanie:
        _oznacz_skrot("odpisz_bez_tresci")
        logger.info("SKRÓT: „odpisz” bez treści — pytam, co napisać (M%s)",
                    numer_odpisania or "?")
        return (f"Co mam odpisać na M{numer_odpisania}?" if numer_odpisania
                else "Co mam odpisać i na który mail? Podaj numer M i treść.")

    # SKRÓT D2 (18.11): anulowanie czekającego projektu maila.
    if _prosba_o_anulowanie(text):
        from tools.gmail import anuluj_projekt
        if not reserve_tool_execution():
            return tool_limit_reply([], 1)
        logger.info("TOOL: anuluj_projekt (skrót deterministyczny)")
        _oznacz_skrot("anuluj")
        _zanotuj_narzedzie("anuluj_projekt", {})
        out = anuluj_projekt(ctx)
        logger.info("TOOL-OUT: anuluj_projekt (skrót) → %s", redaguj_wynik(out))
        return out

    # SKRÓT WYSYŁKI (25-2) — JEDYNA droga wysłania maila. Gołe „wyślij” przy
    # czekającym (albo właśnie wygasłym) projekcie. Bez projektu skrót nie działa:
    # wiadomość idzie do modelu, który i tak nie ma czym wysłać (send_pending nie
    # wysyła).
    if _prosba_o_wyslanie(text):
        from tools.gmail import _byl_wygasly, opis_projektu, wyslij_projekt
        if opis_projektu(ctx["chat_id"]) or _byl_wygasly(ctx["chat_id"]):
            if not reserve_tool_execution():
                return tool_limit_reply([], 1)
            logger.info("TOOL: send_pending (skrót deterministyczny „wyślij”)")
            _oznacz_skrot("wyslij")
            _zanotuj_narzedzie("send_pending", {})
            out = await wyslij_projekt(ctx)
            logger.info("TOOL-OUT: send_pending (skrót) → %s", redaguj_wynik(out))
            return out

    # ZADANIE 24b — SKRÓTY ZAPISU I USUNIĘCIA w kalendarzu. Gołe „zapisz” / „usuń”
    # przy czekającym projekcie kalendarza są jednoznaczne. „zapisz, że dentysta…”
    # i „usuń mleko z listy” mają TREŚĆ, więc tu nie wchodzą (save_note /
    # remove_list_item przez model). Gdy słowo nie pasuje do typu projektu, samo
    # save_pending_event odmawia i tłumaczy — bez tokenów.
    if _prosba_o_zapisie(text) or _prosba_o_usunieciu(text):
        from tools.calendar import opis_projektu as _opis_kal, save_pending_event
        if _opis_kal(ctx["chat_id"]):
            if not reserve_tool_execution():
                return tool_limit_reply([], 1)
            logger.info("TOOL: save_pending_event (skrót deterministyczny „%s”)",
                        "zapisz" if _prosba_o_zapisie(text) else "usuń")
            _oznacz_skrot("zapisz" if _prosba_o_zapisie(text) else "usun")
            _zanotuj_narzedzie("save_pending_event", {})
            out = await save_pending_event(ctx)
            logger.info("TOOL-OUT: save_pending_event (skrót) → %s", redaguj_wynik(out))
            return out

    # ZADANIE 27h(2) / 27d — SKRÓT „co mam do kupienia”: ogólne pytanie o zakupy =
    # wszystkie listy zakupowe (show_list("zakupy") → tools.context.dopasuj_listy),
    # bez modelu. Powód: od 22.10 model na „Co mam do kupienia?” wybiera raz
    # show_list, raz list_tasks (pokazanie-pytanie-02, wpis DRYF MODELU).
    if _pytanie_o_zakupy(text):
        _oznacz_skrot("zakupy")
        logger.info("SKRÓT: „co mam do kupienia” → show_list(zakupy)")
        out, limit_skipped = await run_registered(
            "show_list", {"list_name": "zakupy"}, "deterministic_zakupy")
        if limit_skipped:
            return tool_limit_reply([], 1)
        return out

    # ZADANIE 24c — SKRÓT „co mam <dzień>”: kalendarz + przypomnienia na ten dzień,
    # jedna odpowiedź, bez modelu (tools/brief.odpowiedz_na_dzien).
    dzien = _dzien_z_pytania(text)
    if dzien is not None:
        d, args = dzien
        _oznacz_skrot("co_mam")
        for nazwa in ("list_events", "list_tasks"):
            if not reserve_tool_execution():
                return tool_limit_reply([], 1)
            _zanotuj_narzedzie(nazwa, args)
        logger.info("TOOL: list_events + list_tasks (skrót „co mam <dzień>” → %s)", d)
        from tools.brief import odpowiedz_na_dzien
        out = await odpowiedz_na_dzien(ctx, d, args)
        logger.info("TOOL-OUT: pytanie o dzień (skrót) → %s", redaguj_wynik(out))
        return out

    # ZADANIE 25-6 — SKRÓT „co wysłałeś …”: dosłownie z conversations.zrodlo.
    wysylki = _wysylki_z_pytania(text)
    if wysylki is not None:
        _oznacz_skrot("co_wyslales")
        logger.info("TOOL: wysłane samodzielnie (skrót „co wysłałeś” → %s, %s)",
                    wysylki["dzien"], wysylki["godzina"])
        out = await odpowiedz_o_wysylkach(ctx["chat_id"], wysylki)
        logger.info("TOOL-OUT: wysłane samodzielnie (skrót) → %s", redaguj_wynik(out))
        return out

    # ZADANIE 28a — „zamknij #N”, „nie do zapłaty #N”, „cofnij #N” i potwierdzenia.
    odpowiedz_statusu = await _skrot_statusu_faktury(text, ctx)
    if odpowiedz_statusu is not None:
        return odpowiedz_statusu

    # SKRÓT DETERMINISTYCZNY: „tak”/„nie” w odpowiedzi na pytanie o hurtowe
    # zamknięcie faktur. Gołe „tak” nie niesie żadnej treści, po której model
    # trafiłby we właściwe narzędzie — a pomyłka kosztuje tu cztery faktury.
    from tools.invoices import (get_pending_invoice_confirmation,
                                mark_invoice_paid,
                                rozstrzyga_potwierdzenie,
                                standalone_confirmation_decision)
    if rozstrzyga_potwierdzenie(ctx["chat_id"], text):
        decision = standalone_confirmation_decision(text)
        if not reserve_tool_execution():
            return tool_limit_reply([], 1)
        logger.info("TOOL: mark_invoice_paid (skrót: potwierdzenie hurtu)")
        _zanotuj_narzedzie("mark_invoice_paid", {"pending_action": decision})
        out = await mark_invoice_paid(ctx, pending_action=decision)
        logger.info("TOOL-OUT: mark_invoice_paid (skrót) → %s", redaguj_wynik(out))
        return out

    # PATCH 2B2: pytanie/invalidacja konkretnej faktury najpierw rozwiązuje kontekst
    # deterministycznie. Sam resolver jest read-only; business tool przechodzi przez
    # normalny validator, CORE-01A oraz wspólny budżet CORE-01B.
    # B2: pytanie o TREŚĆ maila z alertu M — mail wskazany numerem, nie
    # wyszukiwaniem. Przed ścieżką fakturową, bo „M20 … jaka kwota” model
    # kierował dotąd w `read_invoice_source` z numerem przypomnienia (17.11).
    mail_source_context = None
    mail_cel = await _mail_do_odczytu(text)
    if mail_cel is not None:
        numer_m, wiersz_m = mail_cel
        from tools import gmail as _gmail_tools
        alias_m = _gmail_tools._resolve_alias(wiersz_m.get("account"))
        if alias_m:
            if not reserve_tool_execution():
                return tool_limit_reply([], 1)
            logger.info("TOOL: read_email (skrót deterministyczny: M%s z monitora "
                        "poczty, konto %s)", numer_m, wiersz_m.get("account"))
            _zanotuj_narzedzie("read_email", {"account": alias_m, "query": f"M{numer_m}"})
            _zanotuj_znacznik("zrodlo_mail")     # eksport korekt zakrywa odpowiedź
            try:
                mail_m = await asyncio.to_thread(
                    _gmail_tools._czytaj_po_id_sync, alias_m, wiersz_m["gmail_msg_id"])
            except Exception:
                logger.exception("read_email (M%s): błąd Gmail", numer_m)
                mail_m = None
            if mail_m is None:
                out_m = (f"Nie udało mi się otworzyć maila M{numer_m} "
                         f"({wiersz_m.get('account')}) — błąd Gmaila.")
            else:
                # Instrukcja siedzi w WYNIKU NARZĘDZIA, nie w prompcie systemowym
                # (ten jest nietknięty — md5 bez zmian). Bez niej model na
                # stagingu odpowiadał „Sprawdzam mail M1.” zamiast podać kwotę.
                out_m = (f"[mail M{numer_m} z monitora poczty — konto "
                         f"{wiersz_m.get('account')}, odczyt po identyfikatorze "
                         f"wiadomości, bez wyszukiwania po treści]\n"
                         "Odpowiedz użytkownikowi NA PODSTAWIE TEJ TREŚCI: kwoty, "
                         "daty i numery przepisz dosłownie. Odpowiadaj PO POLSKU "
                         "— także nazwy pól z maila tłumacz („numer referencyjny "
                         "płatności”, nie „payment reference”; „termin płatności”, "
                         "nie „due date”). Nie pisz, że sprawdzasz "
                         "albo zaraz sprawdzisz — mail jest już odczytany. Jeśli "
                         "treść nie zawiera odpowiedzi, powiedz to wprost.\n"
                         f"Od: {mail_m.get('from') or ''}\n"
                         f"Temat: {mail_m.get('subject') or ''}\n"
                         f"Data: {mail_m.get('date') or ''}\n\n"
                         f"{mail_m.get('body') or '(pusta treść)'}")
            logger.info("TOOL-OUT: read_email (M%s) → %s", numer_m, redaguj_wynik(out_m))
            wyniki.append(out_m)
            mail_source_context = {"numer": numer_m, "alias": alias_m,
                                   "call_id": "deterministic_mail_read",
                                   "result": out_m,
                                   # 18.11: do awaryjnych surowych faktów, gdy
                                   # model dwa razy odpowie samą zapowiedzią.
                                   "kwota": wiersz_m.get("kwota"),
                                   "termin": wiersz_m.get("termin")}

    invoice_source_context = None
    invoice_intent = None if mail_source_context else _invoice_intent_kind(text)
    if invoice_intent:
        # Import gwarantuje rejestrację tooli także w testach wołających llm bez bot.py.
        from tools import invoices as _invoice_tools  # noqa: F401
        resolution = await _resolve_active_invoice(text, ctx, invoice_intent)
        if resolution["status"] != "resolved":
            return resolution["message"]
        invoice_id = resolution["invoice_id"]
        if invoice_intent == "invalidate":
            out, limit_skipped = await run_registered(
                "invalidate_invoice_reminder", {"invoice_id": invoice_id},
                "deterministic_invoice_invalidation",
            )
            if limit_skipped:
                return tool_limit_reply([], 1)
            return out
        out, limit_skipped = await run_registered(
            "read_invoice_source", {"invoice_id": invoice_id},
            "deterministic_invoice_source",
        )
        if limit_skipped:
            return tool_limit_reply([], 1)
        wyniki.append(out)
        invoice_source_context = {
            "invoice_id": invoice_id,
            "call_id": "deterministic_invoice_source",
            "result": out,
        }

    # PATCH A: jawne przekrojowe pytanie o prywatne dane przeszukuje trzy lokalne
    # źródła jednym read-only handlerem. Handler przechodzi przez ten sam validator
    # i budżet CORE-01B co każde inne narzędzie biznesowe.
    broad_recall_context = None
    # Zadanie 27f: ostatni NIEPUSTY wynik search_user_context wywołanego przez
    # model (payload) i licznik odrzuconych fałszywych „nie mam nic”.
    wynik_szukania = None
    odrzucone_nic = 0
    odrzucone_obietnice = 0
    broad_query = _broad_recall_query(text)
    if invoice_source_context is None and mail_source_context is None and broad_query:
        from tools import context as _context_tools  # noqa: F401
        out, limit_skipped = await run_registered(
            "search_user_context", {"query": broad_query},
            "deterministic_broad_recall",
        )
        if limit_skipped:
            return tool_limit_reply([], 1)
        wyniki.append(out)
        try:
            broad_payload = json.loads(out)
        except (TypeError, ValueError):
            broad_payload = {"has_any_results": False}
        # 27h: nazwa listy w pytaniu → odpowiedź składana bez modelu (tylko ta
        # lista albo same nazwy i pytanie). Model mógłby dopisać resztę wyniku.
        tekst_listy = _context_tools.wynik_listy(broad_payload)
        if tekst_listy:
            logger.info("TOOL-OUT: search_user_context (nazwa listy, bez modelu) → %s",
                        broad_payload.get("dopasowanie"))
            _oznacz_odpowiedz_z_kodu()        # 27h: tekst składa kod, nie model
            return tekst_listy
        if not broad_payload.get("has_any_results"):
            catalogue = await _context_tools.get_known_name_candidates(
                ctx["chat_id"], broad_query)
            resolution = _context_tools.resolve_known_name(
                broad_query, catalogue["candidates"])
            resolution["catalogue_truncated"] = catalogue["truncated"]
            if resolution["status"] == "needs_model":
                model_choice = await _resolve_known_name_with_model(
                    broad_query, resolution["shortlist"])
                if model_choice["status"] == "selected":
                    resolution = _context_tools.accept_model_candidate(
                        resolution, model_choice["candidate_id"])
                    resolution["catalogue_truncated"] = catalogue["truncated"]
                else:
                    resolution = {
                        "status": "none",
                        "raw_query": broad_query,
                        "matched_via": None,
                        "resolver_result": model_choice["status"],
                        "catalogue_truncated": catalogue["truncated"],
                    }
            retry_payload = None
            if resolution["status"] == "resolved":
                retry_payload = await _context_tools.search_user_context_data(
                    ctx, resolution["canonical_name"])
                if not retry_payload.get("has_any_results"):
                    resolution = dict(resolution)
                    resolution["status"] = "suggested_no_results"
            out = _context_tools.attach_resolution(
                broad_payload, resolution,
                retry_payload if retry_payload and retry_payload.get("has_any_results")
                else None,
            )
            wyniki[-1] = out
            broad_payload = json.loads(out)
        broad_recall_context = {
            "query": broad_query,
            "call_id": "deterministic_broad_recall",
            "result": out,
            "has_any_results": bool(broad_payload.get("has_any_results")),
            "resolution": broad_payload.get("resolution"),
        }

    # SKRÓT DETERMINISTYCZNY: odpowiedź na ping ("załatwione", "przypomnij za
    # godzinę") nie przechodzi przez model — GPT potrafi ją losowo źle skierować
    # (log 11.07: "Załatwione" → list_tasks). Gdy coś właśnie nęka, routing jest
    # jednoznaczny; całą resztę (bezpieczniki, dopasowanie) robią same narzędzia.
    low = (text or "").strip()
    # 27e: „#” wolno tylko jako część JEDNEGO numeru („#569 załatwione”) — wtedy
    # wiadomość idzie tą samą drogą, co „569 załatwione”, a cel rozstrzyga numer
    # w samym narzędziu (tools/tasks._numer_odhaczenia / _numer_przelozenia).
    bez_numeru = re.sub(r"#\s?\d{1,6}\b", "", low, count=1)
    if low and "?" not in low and "#" not in bez_numeru and len(low.split()) <= 6:
        from tools.tasks import (complete_task, snooze_task, _bare_done,
                                 _looks_like_snooze, _parse_when)
        is_done = _bare_done(low)
        when = _parse_when(low) if _looks_like_snooze(low) else None
        if (is_done or (when and _bare_snooze_msg(low))):
            nag = await db.find_open_reminder(ctx["chat_id"], None)
            if nag:
                # Skrót omija _run_call, więc wynik logujemy tu — inaczej dla gołego
                # „Załatwione” w journalctl widać wywołanie, ale nie skutek.
                if is_done:
                    if not reserve_tool_execution():
                        return tool_limit_reply([], 1)
                    logger.info("TOOL: complete_task (skrót deterministyczny)")
                    _oznacz_skrot("zalatwione")      # 27i(e): ślad w `tury`
                    _zanotuj_narzedzie("complete_task", {})
                    out = await complete_task(ctx)
                else:
                    if not reserve_tool_execution():
                        return tool_limit_reply([], 1)
                    logger.info("TOOL: snooze_task (skrót deterministyczny)")
                    _oznacz_skrot("przeloz")         # 27i(e): ślad w `tury`
                    _zanotuj_narzedzie("snooze_task", {"due_at": when})
                    out = await snooze_task(ctx, due_at=when)
                logger.info("TOOL-OUT: %s (skrót) → %s",
                            "complete_task" if is_done else "snooze_task",
                            redaguj_wynik(out))
                return out

    reminders = await db.get_open_reminders(ctx["chat_id"])
    listy = await _list_names(ctx["chat_id"])
    faktury = await _unpaid_invoices()
    faktury_review = await _review_invoices()
    pending_invoice_confirmation = get_pending_invoice_confirmation(ctx["chat_id"])
    try:
        mapa_faktur = await db.get_invoice_task_map()
    except Exception:
        logger.exception("Nie udało się pobrać mapy faktur — prompt ze starymi numerami")
        mapa_faktur = {}
    przyklady = await _przyklady_korekt(ctx["chat_id"], text)
    if przyklady:
        ids = [k["id"] for k in przyklady]
        tura = _TURA.get()
        if tura is not None:
            tura["przyklady"] = ids
        logger.info("KOREKTY: wstrzyknięte przykłady %s", ids)
    from tools.gmail import opis_projektu
    from tools.calendar import opis_projektu as _opis_projektu_kal
    from tools.calendar import rodzaj_projektu as _rodzaj_projektu_kal
    messages = [{"role": "system",
                 "content": _system_prompt(
                     reminders, listy, faktury, mapa_faktur,
                     pending_invoice_confirmation, faktury_review, przyklady,
                     opis_projektu(ctx["chat_id"]),
                     _opis_projektu_kal(ctx["chat_id"]),
                     _rodzaj_projektu_kal(ctx["chat_id"]),
                 )}]
    messages.extend(await _get_history(ctx["chat_id"]))   # pamięć rozmowy z SQLite
    messages.append({"role": "user", "content": text})

    if mail_source_context is not None:
        # B2: ten sam protokół, co niżej dla faktur. Nazwa narzędzia jest ta,
        # którą model zna (`read_email`); argumenty opisują, co zostało
        # odczytane („M20” z monitora), a treść wyniku mówi wprost, że odczyt
        # poszedł po identyfikatorze wiadomości, nie po wyszukiwaniu.
        messages.append({
            "role": "assistant",
            "content": None,
            "tool_calls": [{
                "id": mail_source_context["call_id"],
                "type": "function",
                "function": {
                    "name": "read_email",
                    "arguments": json.dumps(
                        {"account": mail_source_context["alias"],
                         "query": f"M{mail_source_context['numer']}"},
                        ensure_ascii=False),
                },
            }],
        })
        messages.append({
            "role": "tool",
            "tool_call_id": mail_source_context["call_id"],
            "content": mail_source_context["result"],
        })

    if invoice_source_context is not None:
        # Poprawny protokół tool-call → tool-result. Następna runda ma wyłącznie
        # sformułować naturalną odpowiedź z uzyskanego źródła.
        messages.append({
            "role": "assistant",
            "content": None,
            "tool_calls": [{
                "id": invoice_source_context["call_id"],
                "type": "function",
                "function": {
                    "name": "read_invoice_source",
                    "arguments": json.dumps(
                        {"invoice_id": invoice_source_context["invoice_id"]}),
                },
            }],
        })
        messages.append({
            "role": "tool",
            "tool_call_id": invoice_source_context["call_id"],
            "content": invoice_source_context["result"],
        })

    if broad_recall_context is not None:
        messages.append({
            "role": "assistant",
            "content": None,
            "tool_calls": [{
                "id": broad_recall_context["call_id"],
                "type": "function",
                "function": {
                    "name": "search_user_context",
                    "arguments": json.dumps(
                        {"query": broad_recall_context["query"]},
                        ensure_ascii=False,
                    ),
                },
            }],
        })
        messages.append({
            "role": "tool",
            "tool_call_id": broad_recall_context["call_id"],
            "content": broad_recall_context["result"],
        })
        resolution = broad_recall_context.get("resolution") or {}
        if resolution.get("status") == "ambiguous":
            resolution_instruction = (
                "Wynik jest niejednoznaczny. Wymień wyłącznie nazwy z "
                "resolution.candidates i poproś użytkownika, aby podał właściwą nazwę "
                "w nowej wiadomości. Nie twierdź, że którąkolwiek wybrano."
            )
        elif (resolution.get("status") == "resolved"
              and resolution.get("provisional")):
            resolution_instruction = (
                "Jawnie zaznacz, że surowej nazwy nie znaleziono dosłownie i że wynik "
                "pokazujesz pod najbliższą znaną nazwą z resolution.canonical_name. "
                "Nie przedstawiaj interpretacji jako stuprocentowo pewnej."
            )
        elif resolution.get("status") == "suggested_no_results":
            resolution_instruction = (
                "Możesz wymienić najbliższą znaną nazwę jako sugestię, ale canonical "
                "retry nie znalazł danych. Nie przedstawiaj sugestii jako wyniku."
            )
        else:
            resolution_instruction = ""
        messages.append({
            "role": "system",
            "content": (
                "Podsumuj wynik search_user_context wyłącznie przez odpowiedz(text). "
                "Nie wywołuj żadnych innych narzędzi. Uwzględnij każdą niepustą "
                "sekcję LISTS, NOTES i TASKS_REMINDERS. Nie przedstawiaj pustej jednej "
                "sekcji jako globalnego braku. Globalny brak wolno podać tylko, gdy "
                "has_any_results=false i resolution nie jest ambiguous; zaznacz wtedy, "
                "że sprawdzono listy, notatki "
                "oraz otwarte zadania/przypomnienia. Nie dopowiadaj danych spoza wyniku. "
                + resolution_instruction
            ),
        })

    # Skrót: „dopisz/dodaj do listy X …” = add_to_list, bez głosowania modelu.
    # Wymuszamy tylko PIERWSZY krok — dalsze rundy (gdyby były) mają wracać do
    # zwykłego 'required', żeby nie zapętlić agenta na jednym narzędziu.
    wybor = "required"
    force_answer_only = broad_recall_context is not None
    if (invoice_source_context is not None or mail_source_context is not None
            or force_answer_only):
        wybor = {"type": "function", "function": {"name": "odpowiedz"}}
    elif _wymus_dopisanie(text):
        wybor = {"type": "function", "function": {"name": "add_to_list"}}
        logger.info("SKRÓT: wymuszone add_to_list (dopisanie do listy) przy %s",
                    redaguj(text, 120))

    for step in range(MAX_STEPS):
        try:
            resp = await client.chat.completions.create(
                model=config.GPT_MODEL, messages=messages,
                tools=openai_tools() + [_ODPOWIEDZ_TOOL],
                # 'required' = model NIE MOŻE odpowiedzieć wolnym tekstem
                tool_choice=wybor if (step == 0 or force_answer_only) else "required",
            )
        except (APITimeoutError, APIConnectionError):
            # 16.07: to wywołanie (podsumowanie po dwóch complete_task) zawisło na 30 min.
            # Narzędzia zdążyły się wykonać — użytkownik ma dostać ICH wyniki, nie ciszę.
            logger.exception("OPENAI-TIMEOUT: brak odpowiedzi (krok %s)", step)
            if wyniki:
                return ("\n".join(wyniki)
                        + "\n\n⚠️ OpenAI nie odpowiedziało przy podsumowaniu — "
                          "powyżej surowe wyniki. Operacje zostały wykonane.")
            return ("⚠️ OpenAI nie odpowiada — nic nie zostało wykonane. "
                    "Powtórz komendę za chwilę.")
        msg = resp.choices[0].message

        if not msg.tool_calls:        # przy 'required' nie powinno zajść — korekta
            messages.append({"role": "assistant", "content": msg.content or ""})
            messages.append({"role": "system", "content":
                "Musisz wywołać narzędzie. Zwykła odpowiedź = odpowiedz(text)."})
            continue

        calls = list(msg.tool_calls)
        if force_answer_only and any(
                call.function.name != "odpowiedz" for call in calls):
            logger.warning(
                "BROAD-RECALL: model próbował narzędzia innego niż odpowiedz chat_id=%s",
                ctx.get("chat_id"),
            )
            messages.append(_assistant_with_calls(msg))
            for call in calls:
                messages.append({
                    "role": "tool",
                    "tool_call_id": call.id,
                    "content": "(odrzucone: po wyszukaniu dozwolone jest tylko odpowiedz)",
                })
            messages.append({
                "role": "system",
                "content": "Wywołaj wyłącznie odpowiedz(text), bez innych narzędzi.",
            })
            continue
        final_txt, real = None, []
        prepared_real = {}
        odpowiedz_results = {}
        had_invalid = False
        for c in calls:
            if c.function.name == "odpowiedz":
                args, error = _prepare_arguments(
                    c.function.arguments, _ODPOWIEDZ_VALIDATOR)
                if error:
                    logger.warning("TOOL-INVALID: odpowiedz")
                    odpowiedz_results[c.id] = error
                    had_invalid = True
                    t = ""
                else:
                    t = args["text"]
                    odpowiedz_results[c.id] = None
                # Log kanału wolnego tekstu. 'odpowiedz' nie jest w REGISTRY, więc omija
                # _run_call i nie zostawia ani „TOOL:”, ani „TOOL-OUT:”. Bez tej linii
                # KAŻDA odpowiedź tekstem zamiast działania jest w logu niewidoczna —
                # dowód: druga wymiana 26.07 08:23 („Zapłać fakturę załatwione” →
                # „Nie wiem, którą…”), po której w journalctl nie ma ani jednej linii
                # (AUDYT_B_LOGI.md §2 dziura 2 i §6). Logujemy na etapie WYWOŁANIA, więc
                # ślad zostaje też wtedy, gdy tekst zostanie potem odrzucony (FAKE-TOOL,
                # „ODPOWIEDZ przedwczesna”, pusta odpowiedź) — te decyzje mają własne logi.
                logger.info("ODPOWIEDZ: %s",
                            "(pusta)" if not t else redaguj(t))
                if t:
                    final_txt = t
            else:
                real.append(c)
                prepared = _prepare_call(c)
                prepared_real[c.id] = prepared
                if prepared.error:
                    had_invalid = True

        if real:
            # Tania ścieżka: jedno narzędzie final, bez 'odpowiedz' → wynik = odpowiedź.
            if len(calls) == 1:
                prepared = prepared_real[real[0].id]
                if prepared.error is None and prepared.tool is not None and prepared.tool.final:
                    out, limit_skipped = await run_call_once(prepared)
                    if limit_skipped:
                        messages.append(_assistant_with_calls(msg))
                        messages.append({"role": "tool", "tool_call_id": real[0].id,
                                         "content": out})
                        return tool_limit_reply(wyniki, 1)
                    return out
            messages.append(_assistant_with_calls(msg))
            limit_skipped = 0
            for call in calls:
                if call.function.name == "odpowiedz":
                    messages.append({"role": "tool", "tool_call_id": call.id,
                                     "content": odpowiedz_results[call.id] or
                                                "(pominięte — najpierw wyniki narzędzi)"})
                    continue
                out, skipped = await run_call_once(prepared_real[call.id])
                if skipped:
                    limit_skipped += 1
                else:
                    wyniki.append(out)
                    if (call.function.name == "search_user_context"
                            and broad_recall_context is None):
                        wynik_szukania = _niepusty_wynik_szukania(out) or wynik_szukania
                messages.append({"role": "tool", "tool_call_id": call.id,
                                 "content": out})
            if limit_skipped:
                return tool_limit_reply(wyniki, limit_skipped)
            if final_txt is not None and not had_invalid:
                # Model „odpowiedział” zanim zobaczył wyniki — tekstowi nie ufamy;
                # użytkownik dostaje PRAWDZIWE wyniki narzędzi.
                logger.info("ODPOWIEDZ przedwczesna — zwracam wyniki narzędzi")
                return "\n".join(wyniki)
            continue                  # model streści wyniki w kolejnym kroku

        # --- sama 'odpowiedz': jedyny kanał wolnego tekstu, tu go kontrolujemy ---
        if not final_txt:
            if wyniki and not had_invalid:
                return "\n".join(wyniki)
            messages.append(_assistant_with_calls(msg))
            for call in calls:
                messages.append({"role": "tool", "tool_call_id": call.id,
                                 "content": odpowiedz_results.get(call.id) or
                                            "(pusta odpowiedź odrzucona)"})
            messages.append({"role": "system", "content":
                "Odpowiedź była pusta. Wywołaj odpowiedz(text) z treścią albo "
                "właściwe narzędzie."})
            continue

        if (broad_recall_context is not None
                and broad_recall_context["has_any_results"]
                and _BROAD_FALSE_NEGATIVE_RE.search(final_txt)):
            logger.warning(
                "BROAD-RECALL: odrzucono fałszywie negatywne podsumowanie chat_id=%s",
                ctx.get("chat_id"),
            )
            messages.append(_assistant_with_calls(msg))
            for call in calls:
                messages.append({
                    "role": "tool",
                    "tool_call_id": call.id,
                    "content": "(odrzucone: wynik zawiera dane)",
                })
            messages.append({
                "role": "system",
                "content": (
                    "Wynik ma has_any_results=true. Nie wolno odpowiedzieć, że nic nie "
                    "znaleziono. Podaj rzeczywiste dane ze wszystkich niepustych sekcji."
                ),
            })
            continue

        # ZADANIE 27f: to samo dla search_user_context wywołanego przez MODEL (#32).
        # Po _MAX_ODRZUCEN_NIC odrzuceniach — sam wynik narzędzia, bez komentarza.
        if wynik_szukania is not None and _BROAD_FALSE_NEGATIVE_RE.search(final_txt):
            if odrzucone_nic >= _MAX_ODRZUCEN_NIC:
                logger.warning("SEARCH-FALSE-NEG: fallback — sam wynik narzędzia "
                               "chat_id=%s", ctx.get("chat_id"))
                from tools.context import wynik_tekstem
                return wynik_tekstem(wynik_szukania)
            odrzucone_nic += 1
            logger.warning("SEARCH-FALSE-NEG: odrzucono „nie mam nic” przy niepustym "
                           "wyniku (%s/%s) chat_id=%s", odrzucone_nic,
                           _MAX_ODRZUCEN_NIC, ctx.get("chat_id"))
            _zanotuj_znacznik("falszywe_nic")
            messages.append(_assistant_with_calls(msg))
            for call in calls:
                messages.append({"role": "tool", "tool_call_id": call.id,
                                 "content": "(odrzucone: wynik zawiera dane)"})
            messages.append({"role": "system", "content": (
                "Wynik search_user_context ma has_any_results=true. Nie wolno "
                "odpowiedzieć, że nic nie ma albo nic nie znaleziono. Podaj "
                "rzeczywiste dane z niepustych sekcji wyniku.")})
            continue

        if broad_recall_context is not None:
            final_txt = _known_name_final_text(
                final_txt, broad_recall_context.get("resolution") or {})

        # Do logu idzie FAKT wykrycia: który wzorzec się odpalił i jak długa była
        # odpowiedź. Nazwa wzorca mówi o pomyłce modelu więcej niż 70 znaków jego
        # tekstu, a nie wynosi treści użytkownika do journalctl.
        podejrzane = _wzorzec_podejrzany(final_txt, text)
        # 18.11: tura, w której zadziałał skrót CZYTAJĄCY (mail M<id>, źródło
        # faktury), ma niepuste `wyniki` — a to wyłączało guard. Incydent 21:48:
        # agent dostał treść maila z kwotą i odpowiedział „Odpowiem na podstawie
        # maila M20.”. Odczyt nie jest wykonaniem akcji, więc straż ma tu działać.
        if podejrzane and mail_source_context is not None:
            odrzucone_obietnice += 1
            logger.warning("OBIETNICA: odpowiedź bez treści po odczycie M%s "
                           "(wzorzec %s, próba %s) — %s",
                           mail_source_context["numer"], podejrzane,
                           odrzucone_obietnice, redaguj(final_txt, 70))
            _zanotuj_znacznik("obietnica")
            if odrzucone_obietnice >= _MAX_OBIETNIC:
                return _fakty_z_maila(mail_source_context)
            messages.append(_assistant_with_calls(msg))
            for call in calls:
                messages.append({"role": "tool", "tool_call_id": call.id,
                                 "content": "(odrzucone: to zapowiedź, nie odpowiedź)"})
            messages.append({"role": "system", "content": (
                f"STOP. Treść maila M{mail_source_context['numer']} masz w wyniku "
                "narzędzia WYŻEJ — jest już odczytana. Nie zapowiadaj, że "
                "odpowiesz albo sprawdzisz. Podaj TERAZ konkretne dane, o które "
                "pytał użytkownik (kwota, data, numer referencyjny płatności), "
                "po polsku, przepisane dosłownie z tej treści. Jeśli treść ich "
                "nie zawiera, napisz wprost, czego w mailu nie ma.")})
            continue
        if podejrzane and not wyniki:
            logger.warning("FAKE-TOOL: odpowiedz() bez narzędzi (wzorzec %s) %s — wymuszam",
                           podejrzane, redaguj(final_txt, 70))
            _zanotuj_znacznik("fake_tool")
            messages.append(_assistant_with_calls(msg))
            for call in calls:
                messages.append({"role": "tool", "tool_call_id": call.id,
                                 "content": "(odrzucone)"})
            messages.append({"role": "system", "content":
                "STOP. Twierdzisz, że coś wykonano albo że nie masz funkcji, "
                "a w tej turze NIE wywołałeś żadnego narzędzia. Lista narzędzi jest "
                "w tym żądaniu: przełożenie = snooze_task, odhaczenie = complete_task, "
                "dopisanie = add_to_list, edycja pozycji = update_list_item, "
                "usunięcie pozycji = remove_list_item, podglądy = show_list/list_tasks, "
                "zmiana strefy czasowej = ustaw_strefe. "
                "Wywołaj TERAZ właściwe narzędzie. "
                "Jeśli to tylko rozmowa — odpowiedz(text) bez twierdzenia, że coś "
                "zapisano, dodano lub odhaczono."})
            continue
        return final_txt

    if wynik_szukania is not None and odrzucone_nic:
        # 27f: kroki skończyły się na odrzucaniu fałszywego „nie mam nic” —
        # dane czytelnie, nie surowy JSON narzędzia.
        from tools.context import wynik_tekstem
        return wynik_tekstem(wynik_szukania)
    if wyniki:                        # praca wykonana, model nie domknął streszczenia
        return _przytnij_fallback("\n".join(wyniki))
    # Ta gałąź to porażka pętli: użytkownik dostaje komunikat, a w logu nie było
    # dotąd ANI JEDNEJ linii — ta sama klasa dziury co brak logu 'odpowiedz'.
    logger.warning("BRAK-AKCJI: wyczerpane MAX_STEPS (%s kroków), zero narzędzi przy %s",
                   MAX_STEPS, redaguj(text, 120))
    _zanotuj_znacznik("brak_akcji")
    return ("Nie udało mi się tego wykonać — nic nie zostało zmienione. "
            "Sformułuj komendę inaczej, np. z numerem „#ID …”.")
