"""Konfiguracja agenta. Sekrety wyłącznie ze zmiennych środowiskowych (.env)."""
import os
from pathlib import Path
from zoneinfo import ZoneInfo

from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent
load_dotenv(dotenv_path=BASE_DIR / ".env", override=False)

# Katalog agenta (gdzie leży ten plik) — do wczytywania brand_voice.txt / topic_rules.txt.
_BASE_DIR = BASE_DIR


def resolve_runtime_path(value):
    """Ścieżka absolutna; wartości względne zawsze liczone od katalogu repo."""
    path = Path(value).expanduser()
    if not path.is_absolute():
        path = BASE_DIR / path
    return path.resolve(strict=False)


def _read_config_text(filename, env_key):
    """Najpierw plik tekstowy obok agenta (wygodny do długich treści),
    potem zmienna z .env, na końcu pusty string."""
    path = os.path.join(_BASE_DIR, filename)
    try:
        if os.path.exists(path):
            with open(path, encoding="utf-8") as f:
                txt = f.read().strip()
            if txt:
                return txt
    except OSError:
        pass
    return os.getenv(env_key, "").strip()

# --- Sekrety (wymagane) ---
TELEGRAM_TOKEN = os.environ["TELEGRAM_TOKEN"]
OPENAI_API_KEY = os.environ["OPENAI_API_KEY"]

# --- Ustawienia (opcjonalne, z domyślnymi) ---
DB_PATH = str(resolve_runtime_path(os.getenv("DB_PATH", "agent.db")))
GMAIL_TOKEN_DIR = str(resolve_runtime_path(os.getenv("GMAIL_TOKEN_DIR", ".")))
CALENDAR_TOKEN_PATH = str(resolve_runtime_path(
    os.getenv("CALENDAR_TOKEN_PATH", "token.json")))
GOOGLE_CREDENTIALS_PATH = str(resolve_runtime_path(
    os.getenv("GOOGLE_CREDENTIALS_PATH", "credentials.json")))
INVOICE_ARCHIVE_ROOT = str(resolve_runtime_path(
    os.getenv("INVOICE_ARCHIVE_ROOT", "archiwum_faktur")))

GOOGLE_TOKEN_LOCK_TIMEOUT_SECONDS = float(
    os.getenv("GOOGLE_TOKEN_LOCK_TIMEOUT_SECONDS", "180"))
if GOOGLE_TOKEN_LOCK_TIMEOUT_SECONDS <= 0:
    raise ValueError(
        "GOOGLE_TOKEN_LOCK_TIMEOUT_SECONDS musi być większe od 0")

# Cross-process claim skanera faktur. Wartości konserwatywne dla repo developerskiego;
# przed deploymentem trzeba je ponownie zweryfikować po zamknięciu CORE-02 i testach
# heartbeat podczas rzeczywistych operacji Google API.
INVOICE_CLAIM_LEASE_SECONDS = int(os.getenv("INVOICE_CLAIM_LEASE_SECONDS", "1800"))
INVOICE_CLAIM_HEARTBEAT_SECONDS = int(
    os.getenv("INVOICE_CLAIM_HEARTBEAT_SECONDS", "60"))
if INVOICE_CLAIM_HEARTBEAT_SECONDS <= 0:
    raise ValueError("INVOICE_CLAIM_HEARTBEAT_SECONDS musi być większe od 0")
if INVOICE_CLAIM_LEASE_SECONDS <= INVOICE_CLAIM_HEARTBEAT_SECONDS:
    raise ValueError(
        "INVOICE_CLAIM_LEASE_SECONDS musi być większe od "
        "INVOICE_CLAIM_HEARTBEAT_SECONDS")


def _invoice_ai_timeout(name, default):
    try:
        return float(os.getenv(name, str(default)))
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} musi być liczbą") from exc


def _invoice_ai_retries(name, default):
    try:
        return int(os.getenv(name, str(default)))
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} musi być liczbą całkowitą") from exc


# Timeout requestu HTTPX jest fazowy, a nie limitem całej próby. Typowy pesymistyczny
# przebieg to 90 s pierwszej próby + do 60 s Retry-After + 90 s drugiej = 240 s;
# 250 s jest osobnym, twardym limitem całej operacji i zostawia mały margines.
INVOICE_AI_REQUEST_TIMEOUT_SECONDS = _invoice_ai_timeout(
    "INVOICE_AI_REQUEST_TIMEOUT_SECONDS", 90)
INVOICE_AI_MAX_RETRIES = _invoice_ai_retries("INVOICE_AI_MAX_RETRIES", 1)
INVOICE_AI_OPERATION_TIMEOUT_SECONDS = _invoice_ai_timeout(
    "INVOICE_AI_OPERATION_TIMEOUT_SECONDS", 250)

if INVOICE_AI_REQUEST_TIMEOUT_SECONDS <= 0:
    raise ValueError(
        "INVOICE_AI_REQUEST_TIMEOUT_SECONDS musi być większe od 0")
if not 0 <= INVOICE_AI_MAX_RETRIES <= 1:
    raise ValueError("INVOICE_AI_MAX_RETRIES musi być w zakresie 0..1")
if INVOICE_AI_OPERATION_TIMEOUT_SECONDS <= 0:
    raise ValueError(
        "INVOICE_AI_OPERATION_TIMEOUT_SECONDS musi być większe od 0")
if INVOICE_AI_OPERATION_TIMEOUT_SECONDS <= INVOICE_AI_REQUEST_TIMEOUT_SECONDS:
    raise ValueError(
        "INVOICE_AI_OPERATION_TIMEOUT_SECONDS musi być większe od "
        "INVOICE_AI_REQUEST_TIMEOUT_SECONDS")

# Strefa czasowa do interpretacji "jutro rano", "wieczorem" itd.
# Nazwa IANA, np. Europe/London albo Europe/Warsaw.
TIMEZONE = ZoneInfo(os.getenv("TIMEZONE", "Europe/London"))

# Co ile sekund worker sprawdza zaległe przypomnienia.
REMINDER_INTERVAL = int(os.getenv("REMINDER_INTERVAL", "60"))

# Twarda granica całej korutyny wysyłającej reminder do Telegrama. Timeouty
# transportu PTB dotyczą poszczególnych faz requestu, nie całego await.
REMINDER_SEND_TIMEOUT_SECONDS = float(
    os.getenv("REMINDER_SEND_TIMEOUT_SECONDS", "20"))
if REMINDER_SEND_TIMEOUT_SECONDS <= 0:
    raise ValueError(
        "REMINDER_SEND_TIMEOUT_SECONDS musi być większe od 0")

# Ambient: lagodna inicjatywa przypominania o zadaniach BEZ terminu.
AMBIENT_INTERVAL    = int(os.getenv("AMBIENT_INTERVAL", "3600"))   # co ile s sprawdzac (1h)
AMBIENT_COOLDOWN_H  = int(os.getenv("AMBIENT_COOLDOWN_H", "6"))    # nie zaczepiaj o to samo czesciej niz co 6h

# S1 (20.11.2026): odstępy powtórek, limity i cisza nocna wiadomości
# proaktywnych są w JEDNYM miejscu — `polityka.py`. Usunięte stąd:
# NAG_INTERVAL_MINUTES (15 min bez limitu), NAG_QUIET_* (22–06),
# AMBIENT_QUIET_* (22–08), MAIL_QUIET_* (22–08), MAIL_TERMIN_WYPRZEDZENIE_DNI.
# Wpisy o tych nazwach w `.env` nic już nie zmieniają.


def w_ciszy(hour, start, end):
    """Czy godzina (0-23) wpada w przedział ciszy; obsługuje przejście przez północ."""
    if start == end:
        return False
    return (start <= hour < end) if start < end else (hour >= start or hour < end)

# --- Redakcja danych wrażliwych w logach (P0-05) ---
# journalctl trzymał pełne transkrypcje głosówek, treści wiadomości i argumenty
# narzędzi: adresy e-mail, kwoty, nazwiska klientów. Log nie ma retencji ani
# ograniczenia dostępu, więc dostęp do niego = dostęp do korespondencji.
# Domyślnie do logu idzie sam FAKT zdarzenia i jego rozmiar — nazwy narzędzi,
# nazwy pól, długości. Na czas diagnozy ustaw w .env LOG_CONTENT=1 i zrestartuj
# usługę; po diagnozie WYŁĄCZ. Nazwa po angielsku, jak reszta stałych w tym pliku.
LOG_CONTENT = os.getenv("LOG_CONTENT", "0").strip().lower() in ("1", "true", "yes", "tak")

# --- Moduł trendów / propozycji postów (Buzzwind AI) ---
# Feedy RSS, z których agent bierze ŚWIEŻE tematy. Zmienna TRENDS_FEEDS w .env
# (adresy po przecinku) nadpisuje listę domyślną. Domyślnie Google News PL/UK —
# oficjalne feedy bez logowania i klucza (12.09.2026: sprawdzone na serwerze, curl -L,
# pozycje z tego samego dnia). Poprzedni zestaw (dev.to, nextjs.org) był dla
# programistów i prompt sam go odrzucał — stąd wciąż te same tematy z matrycy.
_DEFAULT_TRENDS_FEEDS = [
    "https://news.google.com/rss/headlines/section/topic/BUSINESS?hl=pl&gl=PL&ceid=PL:pl",
    "https://news.google.com/rss/headlines/section/topic/TECHNOLOGY?hl=pl&gl=PL&ceid=PL:pl",
    "https://news.google.com/rss/search?q=automatyzacja+firma+when:7d&hl=pl&gl=PL&ceid=PL:pl",
    "https://news.google.com/rss/search?q=ma%C5%82e+firmy+przedsi%C4%99biorcy+when:7d&hl=pl&gl=PL&ceid=PL:pl",
    "https://news.google.com/rss/headlines/section/topic/TECHNOLOGY?hl=en-GB&gl=GB&ceid=GB:en",
]
TRENDS_FEEDS = [u.strip() for u in os.getenv("TRENDS_FEEDS", "").split(",")
                if u.strip()] or _DEFAULT_TRENDS_FEEDS
# Jak świeże pozycje brać pod uwagę (dni) — informacyjnie dla promptu.
TRENDS_DAYS = int(os.getenv("TRENDS_DAYS", "10"))


def _trend_int(name, default):
    try:
        return int(os.getenv(name, str(default)))
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} musi być liczbą całkowitą") from exc


TREND_REQUEST_TIMEOUT_SECONDS = _trend_int("TREND_REQUEST_TIMEOUT_SECONDS", 90)
TREND_MAX_RETRIES = _trend_int("TREND_MAX_RETRIES", 1)
TREND_OPERATION_TIMEOUT_SECONDS = _trend_int("TREND_OPERATION_TIMEOUT_SECONDS", 180)
TREND_CLAIM_LEASE_SECONDS = _trend_int("TREND_CLAIM_LEASE_SECONDS", 210)

if TREND_REQUEST_TIMEOUT_SECONDS <= 0:
    raise ValueError("TREND_REQUEST_TIMEOUT_SECONDS musi być większe od 0")
if TREND_MAX_RETRIES < 0:
    raise ValueError("TREND_MAX_RETRIES nie może być mniejsze od 0")
if TREND_OPERATION_TIMEOUT_SECONDS <= 0:
    raise ValueError("TREND_OPERATION_TIMEOUT_SECONDS musi być większe od 0")
if TREND_CLAIM_LEASE_SECONDS <= TREND_OPERATION_TIMEOUT_SECONDS:
    raise ValueError(
        "TREND_CLAIM_LEASE_SECONDS musi być większe od "
        "TREND_OPERATION_TIMEOUT_SECONDS")

# Styl pisania (JAK pisać) — plik brand_voice.txt obok agenta albo zmienna BUZZWIND_VOICE.
# Pusty = styl domyślny.
BUZZWIND_VOICE = _read_config_text("brand_voice.txt", "BUZZWIND_VOICE")
# Reguły wyboru tematów (O CZYM pisać / czego unikać + ocena) — plik topic_rules.txt
# albo zmienna POST_TOPIC_RULES. Pusty = wbudowane reguły z trends.py.
POST_TOPIC_RULES = _read_config_text("topic_rules.txt", "POST_TOPIC_RULES")

# --- Cantix / MS Gates (oferty + rysunki + materiałówka, wysyłka mailem) ---
# Folder ze źródłami silnika Cantix (gate_engine_v2_nowy.py, msgates_quote.py, itd.).
CANTIX_DIR = str(resolve_runtime_path(os.getenv("CANTIX_DIR", "cantix")))
# Dokąd lecą gotowe dokumenty (zawsze do Ciebie — i tak wszystko zatwierdzasz).
CANTIX_RECIPIENT = os.getenv("CANTIX_RECIPIENT", "msgatesuk@gmail.com")

# Domyślny język dokumentów Cantix (oferta + materiałówka + DXF): "pl" lub "en".
# Per zlecenie można nadpisać słowem w podpisie ("PL"/"po polsku" albo "EN"/"english").
CANTIX_DEFAULT_LANG = os.getenv("CANTIX_DEFAULT_LANG", "en").strip().lower()
# Model z vision do odczytu zrzutu Order Summary.
VISION_MODEL = os.getenv("VISION_MODEL", "gpt-4o")


def _msgates_ai_timeout(name, default):
    try:
        return float(os.getenv(name, str(default)))
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} musi być liczbą") from exc


def _msgates_ai_retries(name, default):
    try:
        return int(os.getenv(name, str(default)))
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} musi być liczbą całkowitą") from exc


# Interaktywny odczyt zrzutu: request timeout jest fazowy, a 180 s to osobny,
# twardy limit UX całej operacji. Może celowo przerwać drugą próbę SDK.
MSGATES_AI_REQUEST_TIMEOUT_SECONDS = _msgates_ai_timeout(
    "MSGATES_AI_REQUEST_TIMEOUT_SECONDS", 90)
MSGATES_AI_MAX_RETRIES = _msgates_ai_retries("MSGATES_AI_MAX_RETRIES", 1)
MSGATES_AI_OPERATION_TIMEOUT_SECONDS = _msgates_ai_timeout(
    "MSGATES_AI_OPERATION_TIMEOUT_SECONDS", 180)

if MSGATES_AI_REQUEST_TIMEOUT_SECONDS <= 0:
    raise ValueError(
        "MSGATES_AI_REQUEST_TIMEOUT_SECONDS musi być większe od 0")
if not 0 <= MSGATES_AI_MAX_RETRIES <= 1:
    raise ValueError("MSGATES_AI_MAX_RETRIES musi być w zakresie 0..1")
if MSGATES_AI_OPERATION_TIMEOUT_SECONDS <= 0:
    raise ValueError(
        "MSGATES_AI_OPERATION_TIMEOUT_SECONDS musi być większe od 0")
if MSGATES_AI_OPERATION_TIMEOUT_SECONDS <= MSGATES_AI_REQUEST_TIMEOUT_SECONDS:
    raise ValueError(
        "MSGATES_AI_OPERATION_TIMEOUT_SECONDS musi być większe od "
        "MSGATES_AI_REQUEST_TIMEOUT_SECONDS")

# --- Zlecenia ze strony WWW (kolejka + pull) ---
# Agent co MSGATES_PULL_INTERVAL sekund odpytuje endpoint strony agent-pull.php,
# pobiera zlecenia z kolejki i generuje dla nich ofertę+BOM+rysunki (mailem).
# Telegram jest pominięty (bot nie odbiera wiadomości wysłanej własnym tokenem).
MSGATES_PULL_URL = os.getenv("MSGATES_PULL_URL", "").strip()           # np. https://msgates.co.uk/api/agent-pull.php
MSGATES_PULL_SECRET = os.getenv("MSGATES_PULL_SECRET", "").strip()     # ten sam sekret co AGENT_PULL_SECRET na hostingu
MSGATES_PULL_INTERVAL = int(os.getenv("MSGATES_PULL_INTERVAL", "30"))  # co ile s odpytywać (LiteSpeed dławi częste)
# Potwierdzenie odbioru zlecenia (at-least-once). Agent woła ten endpoint PO
# trwałym zapisie zlecenia w `client_orders`; strona dopiero wtedy kasuje plik
# z kolejki. Domyślnie ten sam katalog co pull, plik `agent-ack.php` — żeby
# wdrożenie nie wymagało zmiany serwerowego `.env` (ten nie jest w paczce).
# Pusty pull URL = pull wyłączony, więc i ack nie ma czego potwierdzać.
MSGATES_ACK_URL = os.getenv("MSGATES_ACK_URL", "").strip() or (
    MSGATES_PULL_URL.replace("agent-pull.php", "agent-ack.php")
    if MSGATES_PULL_URL else "")
# Hosty, z których wolno pobrać zdjęcie bramy do oferty (SSRF, P0-04).
# gate_photo_url przychodzi w JSON-ie ze strony, czyli jest wejściem NIEZAUFANYM —
# ta lista jest jedyną granicą między „pobierz zdjęcie" a „pobierz cokolwiek,
# łącznie z 169.254.169.254". Lista, nie pojedynczy napis, bo zdjęcia mogą kiedyś
# iść z CDN. Subdomeny dozwolone automatycznie (www.msgates.co.uk ⊂ msgates.co.uk).
MSGATES_PHOTO_HOSTS = tuple(
    h.strip().lower().rstrip(".")
    for h in os.getenv("MSGATES_PHOTO_HOSTS", "msgates.co.uk").split(",")
    if h.strip()
)
# Dokąd wysłać potwierdzenie przetworzenia zlecenia ze strony (Twój chat z botem).
# Pusty = nie wysyłaj potwierdzeń (oferta i tak idzie mailem).
OWNER_CHAT_ID = os.getenv("OWNER_CHAT_ID", "").strip()

# --- SMTP (wysyłka e-mail) ---
# Domyślnie Gmail; podaj tylko SMTP_USER (adres) i SMTP_PASS (HASŁO APLIKACJI Google).
SMTP_HOST = os.getenv("SMTP_HOST", "smtp.gmail.com")
SMTP_PORT = int(os.getenv("SMTP_PORT", "587"))
SMTP_USER = os.getenv("SMTP_USER", "")
SMTP_PASS = os.getenv("SMTP_PASS", "")
SMTP_FROM = os.getenv("SMTP_FROM", "") or SMTP_USER

# --- Brief (zadanie 26) ---
# Raz dziennie agent SAM pisze, co jest jutro w kalendarzu i w przypomnieniach.
# Domyślnie włączony, bo nic nie kosztuje: tekst składa się z tych samych funkcji,
# co odpowiedź na „co mam jutro”, MODEL NIE JEST WOŁANY — zero tokenów.
# Wysyłka wymaga jednak OWNER_CHAT_ID: bot nie zna adresata, dopóki ktoś do niego
# nie napisze, więc bez tej zmiennej brief się nie rejestruje (patrz bot.py).
BRIEF_ENABLED = os.getenv("BRIEF_ENABLED", "true").strip().lower() in (
    "1", "true", "tak", "yes", "on")


def _godzina(nazwa, domyslna):
    """Godzina 0–23 ze zmiennej środowiskowej. Zła wartość = błąd konfiguracji.

    Nie przemilczamy literówki cichym defaultem: „BRIEF_HOUR=20:00” albo „ósma”
    zamiast 8 znaczy, że właściciel ustawił porę świadomie i chce ją mieć — brief
    o innej godzinie byłby dla niego niezauważalną usterką."""
    surowa = (os.getenv(nazwa, "") or "").strip() or str(domyslna)
    try:
        godzina = int(surowa)
    except ValueError:
        godzina = -1
    if not 0 <= godzina <= 23:
        raise SystemExit(
            f"\nBŁĄD KONFIGURACJI: {nazwa}=„{surowa}” to nie jest godzina.\n\n"
            f"  Podaj samą liczbę 0–23 (np. {domyslna} = {domyslna}:00) "
            f"w pliku .env i uruchom ponownie.\n"
        )
    return godzina


BRIEF_HOUR = _godzina("BRIEF_HOUR", 20)

# --- Brief TYGODNIOWY (zadanie 26) ---
# Raz w tygodniu, wieczorem przed startem tygodnia: kalendarz, przypomnienia
# i faktury na siedem dni do przodu. Też bez modelu.
WEEKLY_BRIEF_ENABLED = os.getenv(
    "WEEKLY_BRIEF_ENABLED", "true").strip().lower() in (
        "1", "true", "tak", "yes", "on")

# DWIE KONWENCJE NUMEROWANIA DNI, których nie wolno pomylić:
#   - datetime.date.weekday(): 0 = poniedziałek … 6 = niedziela,
#   - JobQueue.run_daily(days=…) w python-telegram-bot 22.8: 0 = NIEDZIELA … 6 = sobota
#     (zmienione w v20 z monday-sunday na sunday-saturday — patrz docstring
#     telegram/ext/_jobqueue.py:577-582).
# Pomyłka tutaj nie wywala niczego: brief po prostu idzie w innym dniu i nikt
# tego nie zauważy przez tydzień. Dlatego obie wartości liczymy jawnie i osobno.
_DNI_WEEKDAY = {
    "mon": 0, "monday": 0, "pon": 0, "poniedzialek": 0, "poniedziałek": 0,
    "tue": 1, "tuesday": 1, "wt": 1, "wtorek": 1,
    "wed": 2, "wednesday": 2, "sr": 2, "środa": 2, "sroda": 2,
    "thu": 3, "thursday": 3, "czw": 3, "czwartek": 3,
    "fri": 4, "friday": 4, "pt": 4, "piatek": 4, "piątek": 4,
    "sat": 5, "saturday": 5, "sob": 5, "sobota": 5,
    "sun": 6, "sunday": 6, "niedz": 6, "niedziela": 6,
}


def _dzien_tygodnia(nazwa, domyslny):
    """Nazwa dnia ze zmiennej środowiskowej → indeks `date.weekday()` (0=pon).

    Zła wartość = błąd konfiguracji, nie cichy default. „WEEKLY_BRIEF_DAY=sunday”
    i „=sun” mają działać oba, ale „=niedzlea” ma zatrzymać start, bo właściciel
    wybrał dzień świadomie i brief w inny dzień byłby dla niego niezauważalną
    usterką."""
    surowa = (os.getenv(nazwa, "") or "").strip() or domyslny
    klucz = surowa.lower().replace("_", "").replace("-", "")
    if klucz not in _DNI_WEEKDAY:
        raise SystemExit(
            f"\nBŁĄD KONFIGURACJI: {nazwa}=„{surowa}” to nie jest dzień tygodnia.\n\n"
            f"  Podaj jedną z nazw: mon, tue, wed, thu, fri, sat, sun "
            f"(domyślnie {domyslny}) w pliku .env i uruchom ponownie.\n"
        )
    return _DNI_WEEKDAY[klucz]


WEEKLY_BRIEF_DAY = _dzien_tygodnia("WEEKLY_BRIEF_DAY", "sun")
# Ten sam dzień w konwencji PTB (0=niedziela): pon 0 → 1, …, niedz 6 → 0.
WEEKLY_BRIEF_DAY_PTB = (WEEKLY_BRIEF_DAY + 1) % 7
WEEKLY_BRIEF_HOUR = _godzina("WEEKLY_BRIEF_HOUR", 20)

# Modele OpenAI
WHISPER_MODEL = os.getenv("WHISPER_MODEL", "whisper-1")
GPT_MODEL = os.getenv("GPT_MODEL", "gpt-5.4-mini")   # router/decyzje; nadpisywalne przez .env
POST_MODEL = os.getenv("POST_MODEL", "").strip() or GPT_MODEL   # model do pisania postów; pusty = jak router

# --- Przykłady z korekt użytkownika (zadanie 27a) ---
# Gdy true, router wstrzykuje do promptu potwierdzone korekty („źle” → kategoria)
# podobne do bieżącej wiadomości. Domyślnie WYŁĄCZONE: pomiar 27a (okno B) dał
# jeden pęknięty sufit i dwa pogorszone, więc włączenie wymaga osobnej decyzji.
# Przy false prompt jest bajt w bajt ten sam, co przed 27a; tury, korekty, „źle”,
# kandydaci i wycofywanie działają niezależnie od tej flagi.
KOREKTY_PRZYKLADY = os.getenv("KOREKTY_PRZYKLADY", "false").strip().lower() in (
    "1", "true", "tak", "yes", "on")

# --- Kontekst nękania (zadanie 27e) ---
# Gołe „załatwione” / „przełóż” dotyczy przypomnienia, które nękało w ostatnich
# NAG_CONTEXT_MINUTES minutach (last_reminded_at). Starsze → pytanie z listą.
# Powód: 22.10.2026 jednorazowy ping #523 sprzed trzech dni był nadal „tym, co
# nęka” i przejął „569 załatwione”. Przypomnienia z ponawianiem odświeżają
# last_reminded_at co repeat_minutes, więc trwające nękanie zawsze się mieści.
NAG_CONTEXT_MINUTES = int(os.getenv("NAG_CONTEXT_MINUTES", "60"))

# --- Monitor poczty (zadanie 25-1) ---
# Job check_mail w bot.py (tools/mail_watch.py, POZA routerem): klasyfikuje nowe
# maile ze wskazanych skrzynek, alarmuje o ważnych i pilnuje, czy w wątku padła
# odpowiedź. msgatesuk świadomie POZA domyślną listą (skrzynka ofert bram).
MAIL_WATCH_ENABLED = os.getenv("MAIL_WATCH_ENABLED", "true").strip().lower() in (
    "1", "true", "tak", "yes", "on")
MAIL_WATCH_ACCOUNTS = [
    a.strip().lower() for a in os.getenv(
        "MAIL_WATCH_ACCOUNTS",
        "private,personal,buzzwindmedia,buzzwindpl").split(",")
    if a.strip()]
MAIL_WATCH_INTERVAL_MIN = int(os.getenv("MAIL_WATCH_INTERVAL_MIN", "30"))
MAIL_WATCH_MAX_PER_ACCOUNT = int(os.getenv("MAIL_WATCH_MAX_PER_ACCOUNT", "30"))
# Ponaglenie po MAIL_NAG_HOURS godzinach bez odpowiedzi — liczonych TYLKO poza
# ciszą — najwyżej MAIL_NAG_MAX razy; potem mail zostaje już tylko w briefie.
MAIL_NAG_HOURS = int(os.getenv("MAIL_NAG_HOURS", "4"))
MAIL_NAG_MAX = int(os.getenv("MAIL_NAG_MAX", "3"))

# --- Autopoprawki (zadanie 27b) ---
# Nocny przegląd tur bez modelu: kandydaci do korekty w tabeli `korekty`
# (status kandydat_auto). Nic nie wysyła i niczego w agencie nie zmienia.
AUTOPOPRAWKI_ENABLED = os.getenv("AUTOPOPRAWKI_ENABLED", "true").strip().lower() in (
    "1", "true", "tak", "yes", "on")
AUTOPOPRAWKI_HOUR = _godzina("AUTOPOPRAWKI_HOUR", 3)
