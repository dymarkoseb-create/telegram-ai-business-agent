"""Warstwa SQLite (async). Jedna tabela trzyma każdy zapisany element."""
import json
import logging
import re
import sqlite3
import uuid
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import aiosqlite

import config
import polityka

logger = logging.getLogger(__name__)

SCHEMA = """
CREATE TABLE IF NOT EXISTS tasks (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    chat_id          INTEGER NOT NULL,
    raw_text         TEXT    NOT NULL,            -- oryginalna treść / transkrypcja
    type             TEXT    NOT NULL,            -- task | reminder | note | idea
    content          TEXT    NOT NULL,            -- zwięzła treść
    due_at           TEXT,                        -- ISO 8601 w UTC, albo NULL
    category         TEXT,                        -- np. "MS Gates", albo NULL
    priority         TEXT    NOT NULL DEFAULT 'normal',
    status           TEXT    NOT NULL DEFAULT 'todo',   -- todo | done
    repeat_minutes   INTEGER,                     -- co ile min ponawiać; NULL = jednorazowo
    last_reminded_at TEXT,                        -- ISO UTC ostatniego ponowienia, albo NULL
    recur            TEXT,                         -- cykl: 'daily' | 'weekly:mon'.. | NULL=jednorazowo
    created_at       TEXT    NOT NULL,
    done_at          TEXT,
    recurrence_anchor_at TEXT                     -- bazowy termin bieżącego wystąpienia cyklu
);

CREATE TABLE IF NOT EXISTS conversations (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    chat_id    INTEGER NOT NULL,
    role       TEXT    NOT NULL,            -- user | assistant
    content    TEXT    NOT NULL,
    created_at TEXT    NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_conv_chat ON conversations(chat_id, id);

CREATE TABLE IF NOT EXISTS last_quotes (
    chat_id    INTEGER PRIMARY KEY,
    payload    TEXT NOT NULL,               -- ostatni quote_input (JSON) z odczytu zrzutu
    want       TEXT,                        -- co generować (JSON: ["offer","material","dxf"])
    photo      TEXT,                         -- zdjęcie bramy (base64) do ponownej oferty
    updated_at TEXT NOT NULL,
    version    INTEGER NOT NULL DEFAULT 1
);
"""

# Kolumny zwracane do warstwy prezentacji, w stałej kolejności.
COLS = "id, type, content, due_at, category, priority"

# --- Drugi mózg: dłuższe notatki + pełnotekstowy indeks (FTS5) ---
# notes_fts jest sprzężony z 'notes' triggerami, więc indeks zawsze jest aktualny.
# unicode61 + remove_diacritics: "łodz" znajdzie "łódź"; prefiksy * łapią odmiany.
NOTES_SCHEMA = """
CREATE TABLE IF NOT EXISTS notes (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    chat_id    INTEGER NOT NULL,
    title      TEXT,
    text       TEXT    NOT NULL,
    tags       TEXT,
    category   TEXT,
    created_at TEXT    NOT NULL
);
CREATE VIRTUAL TABLE IF NOT EXISTS notes_fts USING fts5(
    title, text, tags,
    content='notes', content_rowid='id',
    tokenize="unicode61 remove_diacritics 2"
);
CREATE TRIGGER IF NOT EXISTS notes_ai AFTER INSERT ON notes BEGIN
    INSERT INTO notes_fts(rowid, title, text, tags)
    VALUES (new.id, new.title, new.text, new.tags);
END;
CREATE TRIGGER IF NOT EXISTS notes_ad AFTER DELETE ON notes BEGIN
    INSERT INTO notes_fts(notes_fts, rowid, title, text, tags)
    VALUES ('delete', old.id, old.title, old.text, old.tags);
END;
CREATE TRIGGER IF NOT EXISTS notes_au AFTER UPDATE ON notes BEGIN
    INSERT INTO notes_fts(notes_fts, rowid, title, text, tags)
    VALUES ('delete', old.id, old.title, old.text, old.tags);
    INSERT INTO notes_fts(rowid, title, text, tags)
    VALUES (new.id, new.title, new.text, new.tags);
END;
"""

# --- Pamięć ogranych tematów (żeby moduł trendów się nie powtarzał) ---
COVERED_SCHEMA = """
CREATE TABLE IF NOT EXISTS covered_topics (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    chat_id    INTEGER NOT NULL,
    topic_key  TEXT    NOT NULL,
    title      TEXT,
    created_at TEXT    NOT NULL
);
"""

PENDING_SCHEMA = """
CREATE TABLE IF NOT EXISTS pending_topics (
    chat_id     INTEGER PRIMARY KEY,
    topics_json TEXT    NOT NULL,
    created_at  TEXT    NOT NULL,
    version     INTEGER NOT NULL DEFAULT 1
);
"""

# gmail_msg_id zostaje UNIQUE jako techniczny identyfikator rekordu faktury, ale
# nie jest tożsamością DOKUMENTU ani dziennikiem ukończonych maili. Ten sam dokument
# przesłany dalej przychodzi z nowym identyfikatorem wiadomości (incydent 13.08:
# Eleven Labs zapisane drugi raz jako #255/do_zaplaty), a jeden mail może nieść
# kilka faktur. Dlatego:
#   identity_key   — tożsamość DOKUMENTU (numer albo kwota+waluta+termin+kontrahent),
#   gmail_msg_base — właściwy identyfikator maila; gmail_msg_id bywa sztucznie
#                    rozszerzony („<id>#2”), gdy z jednego maila wychodzi kilka faktur,
#                    bo UNIQUE musi zostać spełniony bez przebudowy tabeli.
INVOICES_SCHEMA = """
CREATE TABLE IF NOT EXISTS invoices (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    account          TEXT    NOT NULL,
    gmail_msg_id     TEXT    NOT NULL UNIQUE,
    from_addr        TEXT,
    subject          TEXT,
    amount           REAL,
    currency         TEXT,
    due_date         TEXT,
    status           TEXT    NOT NULL DEFAULT 'do_zaplaty',
    archived         INTEGER NOT NULL DEFAULT 0,
    reminder_task_id INTEGER,
    created_at       TEXT    NOT NULL,
    doc_number       TEXT,
    identity_key     TEXT,
    gmail_msg_base   TEXT,
    source_file      TEXT,
    seen_count       INTEGER NOT NULL DEFAULT 0,
    last_seen_at     TEXT,
    content_hash     TEXT,
    supplier_name    TEXT,
    buyer_name       TEXT,
    description      TEXT,
    payment_evidence TEXT,
    archive_path     TEXT,
    supplier_vat_id  TEXT,
    issued_date      TEXT,
    review_reason    TEXT,
    poprzedni_status TEXT,
    receipt_file     TEXT
);
"""

# Kolumny dokładane do ISTNIEJĄCEJ tabeli invoices. Wyłącznie ALTER TABLE ADD COLUMN —
# żadnej przebudowy, żaden wiersz nie jest przepisywany ani kasowany.
INVOICE_COLUMNS_ADD = [
    ("doc_number", "TEXT"),
    ("identity_key", "TEXT"),
    ("gmail_msg_base", "TEXT"),
    ("source_file", "TEXT"),
    ("seen_count", "INTEGER NOT NULL DEFAULT 1"),
    ("last_seen_at", "TEXT"),
    # 24.08: odcisk znormalizowanej treści PDF — warstwa dedupu, która nie zależy
    # od tego, co model wypisze w polach tekstowych.
    ("content_hash", "TEXT"),
    ("supplier_name", "TEXT"),
    ("buyer_name", "TEXT"),
    ("description", "TEXT"),
    ("payment_evidence", "TEXT"),
    ("archive_path", "TEXT"),
    ("supplier_vat_id", "TEXT"),
    ("issued_date", "TEXT"),
    # 24h: dlaczego wiersz trafił do needs_review. Dotąd ten status znaczył
    # wyłącznie „model nie rozstrzygnął, czy zapłacona”; od 24h znaczy też
    # „nie wiadomo, czy to koszt, czy sprzedaż”, a to dwie różne sprawy do
    # załatwienia. Stare wiersze dostają NULL i zostają nietknięte.
    ("review_reason", "TEXT"),
    # 28a: status sprzed ostatniej zmiany — bez niego „cofnij #N” nie wie, dokąd
    # wrócić. Ustawia go wyłącznie _apply_invoice_status_transition.
    ("poprzedni_status", "TEXT"),
    # 28c: potwierdzenie zapłaty (receipt) z TEJ SAMEJ wiadomości, zarchiwizowane
    # obok faktury — ścieżka względem archiwum. NULL = brak osobnego dokumentu
    # zapłaty (dowód mógł stać w treści maila albo nie było go wcale).
    ("receipt_file", "TEXT"),
]

INVOICE_INDEXES = """
CREATE INDEX IF NOT EXISTS idx_inv_identity ON invoices(identity_key);
CREATE INDEX IF NOT EXISTS idx_inv_msgbase  ON invoices(gmail_msg_base);
CREATE INDEX IF NOT EXISTS idx_inv_content  ON invoices(content_hash);
"""
PROCESSED_INVOICE_EMAILS_SCHEMA = """
CREATE TABLE IF NOT EXISTS processed_invoice_emails (
    account      TEXT NOT NULL,
    gmail_msg_id TEXT NOT NULL,
    status       TEXT NOT NULL,
    processed_at TEXT NOT NULL,
    PRIMARY KEY (account, gmail_msg_id)
);
"""

TREND_GENERATION_CLAIMS_SCHEMA = """
CREATE TABLE IF NOT EXISTS trend_generation_claims (
    operation   TEXT    NOT NULL,
    chat_id     INTEGER NOT NULL,
    scope_key   TEXT    NOT NULL,
    claim_token TEXT    NOT NULL,
    claimed_at  TEXT    NOT NULL,
    lease_until TEXT    NOT NULL,
    PRIMARY KEY (operation, chat_id, scope_key)
);
"""
INVOICE_EMAIL_CLAIMS_SCHEMA = """
CREATE TABLE IF NOT EXISTS invoice_email_claims (
    account       TEXT NOT NULL,
    gmail_msg_id  TEXT NOT NULL,
    claim_token   TEXT NOT NULL,
    claimed_at    TEXT NOT NULL,
    lease_until   TEXT NOT NULL,
    PRIMARY KEY (account, gmail_msg_id)
);
"""
INVOICE_EMAIL_OCCURRENCES_SCHEMA = """
CREATE TABLE IF NOT EXISTS invoice_email_occurrences (
    account       TEXT NOT NULL,
    gmail_msg_id  TEXT NOT NULL,
    invoice_id    INTEGER NOT NULL,
    created_at    TEXT NOT NULL,
    PRIMARY KEY (account, gmail_msg_id, invoice_id)
);
"""
INVOICE_EMAIL_OCCURRENCES_INDEXES = """
CREATE INDEX IF NOT EXISTS idx_invoice_occurrences_invoice
ON invoice_email_occurrences(invoice_id);
"""
CLIENTS_SCHEMA = """
CREATE TABLE IF NOT EXISTS clients (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    imie          TEXT,
    email         TEXT    UNIQUE,
    telefon       TEXT,
    adres         TEXT,
    postcode      TEXT,
    kraj          TEXT,
    nazwa_firmy   TEXT,
    nip_vat       TEXT,
    notatki       TEXT,
    created_at    TEXT    NOT NULL,
    updated_at    TEXT
);
"""

CLIENT_ORDERS_SCHEMA = """
CREATE TABLE IF NOT EXISTS client_orders (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    client_id     INTEGER NOT NULL,
    order_seq     INTEGER NOT NULL,
    quote_no      TEXT,
    source_order_id TEXT,
    gate_config   TEXT,
    kwota         REAL,
    waluta        TEXT,
    zrodlo        TEXT,
    status        TEXT    NOT NULL DEFAULT 'nowy',
    created_at    TEXT    NOT NULL,
    updated_at    TEXT
);
"""
CLIENT_ORDER_INDEXES = """
CREATE UNIQUE INDEX IF NOT EXISTS idx_client_orders_source_order
ON client_orders(zrodlo, source_order_id)
WHERE source_order_id IS NOT NULL;
"""
SUPPLIERS_SCHEMA = """
CREATE TABLE IF NOT EXISTS suppliers (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    chat_id    INTEGER NOT NULL,
    nazwa      TEXT    NOT NULL,
    email      TEXT    NOT NULL,
    created_at TEXT    NOT NULL
);
"""

# Ustawienia per czat — trwałe, przeżywają restart. Powstało dla strefy czasowej:
# 31.07 komenda „używaj czasu London” była tylko uprzejmą odpowiedzią modelu i zniknęła
# razem z oknem historii rozmowy, więc 5.08 nękanie przyszło o złej godzinie.
SETTINGS_SCHEMA = """
CREATE TABLE IF NOT EXISTS settings (
    chat_id INTEGER NOT NULL,
    key     TEXT    NOT NULL,
    value   TEXT    NOT NULL,
    PRIMARY KEY (chat_id, key)
);
"""

# Zadanie 27a: ślad tury (co użytkownik napisał, jakie narzędzia poszły) i korekty
# użytkownika do niego. `conversations` trzyma sam tekst, więc „źle” nie miałoby
# do czego się odnieść. Argumenty są już skrócone i zakryte po stronie llm.py.
TURY_SCHEMA = """
CREATE TABLE IF NOT EXISTS tury (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    chat_id    INTEGER NOT NULL,
    user_text  TEXT    NOT NULL,
    tools_json TEXT    NOT NULL,     -- {"narzedzia": [...], "przyklady": [id korekt]}
    reply      TEXT,
    created_at TEXT    NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_tury_chat ON tury(chat_id, id);
CREATE TABLE IF NOT EXISTS korekty (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    chat_id         INTEGER NOT NULL,
    tura_id         INTEGER,
    polecenie       TEXT    NOT NULL,
    zle_narzedzie   TEXT,
    dobre_narzedzie TEXT,
    status          TEXT    NOT NULL,  -- oczekuje | potwierdzona | kandydat | wycofana
                                       -- | kandydat_auto | odrzucona (27b)
    created_at      TEXT    NOT NULL,
    powod           TEXT,              -- 27b: sygnał(y), które zrobiły kandydata
    sygnal_tura_id  INTEGER            -- 27b: tura niosąca sygnał (np. sprzeciw)
);
CREATE INDEX IF NOT EXISTS idx_korekty_chat ON korekty(chat_id, status);
-- Zadanie 27b: jeden automatyczny kandydat na turę (idempotencja przeglądu nocnego).
CREATE UNIQUE INDEX IF NOT EXISTS idx_korekty_auto_tura
    ON korekty(tura_id) WHERE status = 'kandydat_auto';
-- Zadanie 27b: dziennik przeglądów tygodniowych (procedura w CLAUDE.md).
CREATE TABLE IF NOT EXISTS przeglady (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    data           TEXT    NOT NULL,
    kandydatow     INTEGER NOT NULL,
    potwierdzonych INTEGER NOT NULL,
    odrzuconych    INTEGER NOT NULL,
    notatka        TEXT
);
"""
TURY_RETENCJA_DNI = 30

# Zadanie 27b: kolumny korekt dokładane starym bazom (ALTER jak w 25-3).
KOREKTY_COLUMNS_ADD = (
    ("powod", "TEXT"),
    ("sygnal_tura_id", "INTEGER"),
)

# Zadanie 25-1: monitor poczty. `mail_seen` — każdy mail oceniany RAZ (także
# odsiany filtrem; powód w `powod`), retencja MAIL_SEEN_RETENCJA_DNI.
# `mail_watch` — maile ważne (zapytanie_klienta / urzad_ksiegowosc /
# hosting_domeny), numerowane dla użytkownika jako „M<id>”.
# Statusy: open | replied | dismissed | ignored_auto.
MAIL_WATCH_SCHEMA = """
CREATE TABLE IF NOT EXISTS mail_watch (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    account             TEXT    NOT NULL,
    gmail_msg_id        TEXT    NOT NULL,
    thread_id           TEXT,
    from_addr           TEXT,
    subject             TEXT,
    received_at         TEXT,
    kategoria           TEXT    NOT NULL,
    streszczenie        TEXT,
    oczekuje_odpowiedzi INTEGER NOT NULL DEFAULT 1,
    status              TEXT    NOT NULL DEFAULT 'open',
    notified_at         TEXT,
    replied_at          TEXT,
    last_nag_at         TEXT,
    nag_count           INTEGER NOT NULL DEFAULT 0,
    last_client_msg_id  TEXT,
    created_at          TEXT    NOT NULL,
    termin              TEXT,
    task_id             INTEGER,
    kwota               TEXT,
    platnosc_auto       INTEGER,
    regula              TEXT,
    last_client_at      TEXT,
    odpowiedz_at        TEXT,
    UNIQUE(account, gmail_msg_id)
);
CREATE INDEX IF NOT EXISTS idx_mail_watch_status ON mail_watch(status);
CREATE TABLE IF NOT EXISTS mail_seen (
    account      TEXT NOT NULL,
    gmail_msg_id TEXT NOT NULL,
    powod        TEXT,
    seen_at      TEXT NOT NULL,
    PRIMARY KEY (account, gmail_msg_id)
);
CREATE TABLE IF NOT EXISTS mail_ignore (
    adres       TEXT PRIMARY KEY,
    z_watch_id  INTEGER,
    created_at  TEXT NOT NULL
);
"""
MAIL_SEEN_RETENCJA_DNI = 30

# Zadanie 25-3: termin z maila (YYYY-MM-DD) i przypomnienie założone z tego wiersza.
# Stare bazy dostają kolumny przez ALTER (jak review_reason w 24h), wiersze NULL.
MAIL_WATCH_COLUMNS_ADD = (
    ("termin", "TEXT"),
    ("task_id", "INTEGER"),
    # B3/B4 (17.11.2026): kwota i data płatności z klasyfikacji — do alertu M,
    # oraz znacznik płatności automatycznej (Direct Debit), która NIE dostaje
    # przypomnienia o zapłacie (decyzja Sebastiana 17.11).
    ("kwota", "TEXT"),
    ("platnosc_auto", "INTEGER"),
    # 29b (18.11.2026): nazwa reguły deterministycznej, która zdecydowała
    # o alercie. NULL = decydował model — po tym widać w przeglądzie, co było
    # czyją decyzją. Reguły „bez alertu” nie tworzą wiersza; ich ślad jest
    # w `mail_seen.powod` jako „regula:<nazwa>”.
    ("regula", "TEXT"),
    # D1 (18.11.2026, po incydencie M18): czas OSTATNIEJ wiadomości klienta
    # i czas ostatniej odpowiedzi użytkownika w wątku. Dotąd godziny liczyło się
    # od `received_at` (pierwszy mail), więc ponaglenie mówiło „bez odpowiedzi
    # od 59 h”, choć użytkownik odpisał 10 h wcześniej, a klient dopisał po nim.
    # `odpowiedz_at` NIE jest czyszczone przy ponownym otwarciu wiersza — to
    # jedyny ślad, że odpowiedź padła.
    ("last_client_at", "TEXT"),
    ("odpowiedz_at", "TEXT"),
    # S1 (20.11.2026): sprawa z terminem z maila NIE jest już przypomnieniem.
    # Termin ma własny stan — zamyka go „M<id> załatwione” także wtedy, gdy
    # wiersz jest `ignored_auto` (zamknięty dla pilnowania odpowiedzi).
    ("termin_zalatwiony_at", "TEXT"),
)

# S5/S1 (20.11.2026): rejestr wiadomości PROAKTYWNYCH (te, które agent wysyła
# sam). Na nim stoi limit 6/h, reguła „nęka” (nowsza wiadomość o innym zadaniu)
# i odpowiedź „zapłacone” na wiadomość o terminie faktury (telegram_message_id).
# `rodzaj = 'zbiorcza_poz'` to znacznik pozycji wiadomości zbiorczej po
# wyciszeniu (liczy się jak ping w epizodzie zadania), nie osobna wiadomość —
# nie wchodzi do limitu.
WYSYLKI_SCHEMA = """
CREATE TABLE IF NOT EXISTS wysylki (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    chat_id             INTEGER NOT NULL,
    rodzaj              TEXT    NOT NULL,
    obiekt              TEXT,
    task_id             INTEGER,
    schedule_key        TEXT,
    telegram_message_id INTEGER,
    sent_at             TEXT    NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_wysylki_chat_czas ON wysylki(chat_id, sent_at);
CREATE INDEX IF NOT EXISTS idx_wysylki_obiekt ON wysylki(obiekt, rodzaj);
"""
WYSYLKI_RETENCJA_DNI = 45

REMINDER_DELIVERIES_SCHEMA = """
CREATE TABLE IF NOT EXISTS reminder_deliveries (
    id                      INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id                 INTEGER NOT NULL,
    delivery_kind           TEXT NOT NULL
                            CHECK (delivery_kind IN ('timed', 'ambient')),
    schedule_key            TEXT NOT NULL,
    state                   TEXT NOT NULL
                            CHECK (
                                state IN (
                                    'claimed',
                                    'sending',
                                    'sent',
                                    'cancelled',
                                    'uncertain',
                                    'failed'
                                )
                            ),
    claim_token             TEXT,
    lease_until             TEXT,
    claimed_at              TEXT NOT NULL,
    send_started_at         TEXT,
    sent_at                 TEXT,
    telegram_message_id     INTEGER,
    repeat_minutes_snapshot INTEGER,
    suppress_until          TEXT,
    error_class             TEXT,
    CHECK (
        state NOT IN ('claimed', 'sending')
        OR (claim_token IS NOT NULL AND lease_until IS NOT NULL)
    ),
    CHECK (state != 'sending' OR send_started_at IS NOT NULL),
    CHECK (
        state != 'sent'
        OR (
            send_started_at IS NOT NULL
            AND sent_at IS NOT NULL
            AND telegram_message_id IS NOT NULL
        )
    ),
    CHECK (
        state NOT IN ('uncertain', 'failed')
        OR error_class IS NOT NULL
    )
);
"""

REMINDER_DELIVERIES_INDEXES = """
CREATE UNIQUE INDEX IF NOT EXISTS uq_reminder_deliveries_active
ON reminder_deliveries(task_id, delivery_kind)
WHERE state IN ('claimed', 'sending');

CREATE INDEX IF NOT EXISTS idx_reminder_deliveries_task_history
ON reminder_deliveries(task_id, delivery_kind, schedule_key, id DESC);

CREATE INDEX IF NOT EXISTS idx_reminder_deliveries_recovery
ON reminder_deliveries(state, lease_until);
"""


async def init_db() -> None:
    async with aiosqlite.connect(config.DB_PATH) as db:
        await db.executescript(SCHEMA)
        await _migrate(db)
        await _migrate_last_quotes(db)
        await db.executescript(NOTES_SCHEMA)
        await db.execute(COVERED_SCHEMA)
        await db.execute(PENDING_SCHEMA)
        await _migrate_pending_topics(db)
        await db.execute(TREND_GENERATION_CLAIMS_SCHEMA)
        await db.execute(INVOICES_SCHEMA)
        await _migrate_invoices(db)
        await db.executescript(INVOICE_INDEXES)
        await db.execute(PROCESSED_INVOICE_EMAILS_SCHEMA)
        await db.execute(INVOICE_EMAIL_CLAIMS_SCHEMA)
        await db.execute(INVOICE_EMAIL_OCCURRENCES_SCHEMA)
        await db.executescript(INVOICE_EMAIL_OCCURRENCES_INDEXES)
        await db.execute(CLIENTS_SCHEMA)
        await db.execute(CLIENT_ORDERS_SCHEMA)
        await _migrate_client_orders(db)
        await db.executescript(CLIENT_ORDER_INDEXES)
        await db.execute(SUPPLIERS_SCHEMA)
        await db.execute(SETTINGS_SCHEMA)
        await db.executescript(TURY_SCHEMA)
        await _migrate_korekty(db)
        await db.executescript(MAIL_WATCH_SCHEMA)
        await _migrate_mail_watch(db)
        await _migrate_conversations(db)
        await db.execute(REMINDER_DELIVERIES_SCHEMA)
        await db.executescript(REMINDER_DELIVERIES_INDEXES)
        await db.executescript(WYSYLKI_SCHEMA)
        await db.commit()


# ----------------------------- ustawienia (per czat) -----------------------------

async def get_setting(chat_id, key, default=None):
    """Wartość ustawienia albo default, gdy nie ustawiono."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            "SELECT value FROM settings WHERE chat_id = ? AND key = ?", (chat_id, key))
        row = await cur.fetchone()
    return row[0] if row else default


async def set_setting(chat_id, key, value):
    """Zapisuje ustawienie (UPSERT po kluczu głównym `(chat_id, key)`).

    Do 26 ust. 3 jedyny zapis do `settings` siedział w transakcji zmiany strefy.
    Brief potrzebuje własnego znacznika „wysłane za ten okres”, a znacznik bez
    settera trzymałby się w pamięci procesu i gubił się przy restarcie — czyli
    dokładnie w sytuacji, przed którą ma chronić."""
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        await db.execute(
            """INSERT INTO settings (chat_id, key, value) VALUES (?, ?, ?)
               ON CONFLICT(chat_id, key) DO UPDATE SET value = excluded.value""",
            (chat_id, key, str(value)),
        )
        await db.commit()


def read_setting_sync(chat_id, key, default=None):
    """Synchroniczny odczyt ustawienia — WYŁĄCZNIE do jednorazowego użycia przy
    starcie bota, zanim ruszy pętla zdarzeń. W kodzie działającym normalnie używaj
    get_setting. Brak tabeli (baza sprzed tej zmiany) nie jest błędem — zwracamy
    default, a init_db i tak tabelę utworzy."""
    # UWAGA: `with sqlite3.connect(...)` domyka TRANSAKCJĘ, nie połączenie — użyte tak
    # zostawia otwarty uchwyt do pliku bazy. Zamykamy jawnie w finally.
    polaczenie = None
    try:
        polaczenie = sqlite3.connect(config.DB_PATH)
        cur = polaczenie.execute(
            "SELECT value FROM settings WHERE chat_id = ? AND key = ?", (chat_id, key))
        row = cur.fetchone()
        return row[0] if row else default
    except sqlite3.Error:
        return default
    finally:
        if polaczenie is not None:
            polaczenie.close()


async def get_recurring_tasks(chat_id):
    """Otwarte przypomnienia CYKLICZNE (kolumna recur — ta sama, której używają
    _next_occurrence i mark_done). Zwraca (id, content, due_at, recur)."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            """SELECT id, content, due_at, recur FROM tasks
               WHERE chat_id = ? AND status = 'todo'
                 AND type IN ('reminder', 'task')
                 AND recur IS NOT NULL AND recur <> ''
               ORDER BY (due_at IS NULL), due_at""",
            (chat_id,))
        return await cur.fetchall()


async def _migrate(db) -> None:
    """Dla istniejących baz dokłada brakujące kolumny — bez utraty danych."""
    cur = await db.execute("PRAGMA table_info(tasks)")
    cols = {row[1] for row in await cur.fetchall()}
    if "repeat_minutes" not in cols:
        await db.execute("ALTER TABLE tasks ADD COLUMN repeat_minutes INTEGER")
    if "last_reminded_at" not in cols:
        await db.execute("ALTER TABLE tasks ADD COLUMN last_reminded_at TEXT")
    if "done_at" not in cols:
        await db.execute("ALTER TABLE tasks ADD COLUMN done_at TEXT")
    if "recur" not in cols:
        await db.execute("ALTER TABLE tasks ADD COLUMN recur TEXT")
    if "recurrence_anchor_at" not in cols:
        await db.execute(
            "ALTER TABLE tasks ADD COLUMN recurrence_anchor_at TEXT")
    # Best-effort dla dawnych aktywnych cykli: historycznego anchoru sprzed snooze
    # nie da się wiarygodnie odtworzyć, więc punktem bazowym zostaje obecne due_at.
    await db.execute(
        """UPDATE tasks
           SET recurrence_anchor_at = due_at
           WHERE status = 'todo'
             AND recur IS NOT NULL AND recur <> ''
             AND recurrence_anchor_at IS NULL"""
    )


async def _migrate_last_quotes(db) -> None:
    """Dodaje rewizję CAS do istniejącej pamięci ostatniej wyceny."""
    cur = await db.execute("PRAGMA table_info(last_quotes)")
    cols = {row[1] for row in await cur.fetchall()}
    if "version" not in cols:
        await db.execute(
            "ALTER TABLE last_quotes ADD COLUMN version INTEGER NOT NULL DEFAULT 1")


async def _migrate_pending_topics(db) -> None:
    """Dodaje rewizję CAS do istniejącej listy proponowanych tematów."""
    cur = await db.execute("PRAGMA table_info(pending_topics)")
    cols = {row[1] for row in await cur.fetchall()}
    if "version" not in cols:
        await db.execute(
            "ALTER TABLE pending_topics ADD COLUMN version INTEGER NOT NULL DEFAULT 1")


async def _migrate_client_orders(db) -> None:
    """Dokłada identyfikator źródłowy do istniejącej tabeli zamówień."""
    cur = await db.execute("PRAGMA table_info(client_orders)")
    cols = {row[1] for row in await cur.fetchall()}
    if "source_order_id" not in cols:
        await db.execute("ALTER TABLE client_orders ADD COLUMN source_order_id TEXT")


async def _migrate_invoices(db) -> None:
    """Dokłada kolumny tożsamości dokumentu do istniejącej tabeli invoices.

    Wołane PO INVOICES_SCHEMA, więc tabela na pewno istnieje. Sam ALTER ADD COLUMN:
    stare wiersze dostają NULL w nowych kolumnach i zostają nietknięte (żaden nie
    ma identity_key, więc żaden nie zostanie z niczym scalony)."""
    cur = await db.execute("PRAGMA table_info(invoices)")
    cols = {row[1] for row in await cur.fetchall()}
    for nazwa, typ in INVOICE_COLUMNS_ADD:
        if nazwa not in cols:
            await db.execute(f"ALTER TABLE invoices ADD COLUMN {nazwa} {typ}")


async def _migrate_korekty(db) -> None:
    """Dokłada kolumny 27b do istniejącej `korekty` (wołane PO TURY_SCHEMA).
    Stare wiersze dostają NULL; `przeglady` powstaje w samym schemacie."""
    cur = await db.execute("PRAGMA table_info(korekty)")
    cols = {row[1] for row in await cur.fetchall()}
    for nazwa, typ in KOREKTY_COLUMNS_ADD:
        if nazwa not in cols:
            await db.execute(f"ALTER TABLE korekty ADD COLUMN {nazwa} {typ}")


async def _migrate_mail_watch(db) -> None:
    """Dokłada kolumny 25-3 do istniejącej mail_watch (wołane PO MAIL_WATCH_SCHEMA).
    mail_ignore powstaje w samym schemacie (CREATE TABLE IF NOT EXISTS)."""
    cur = await db.execute("PRAGMA table_info(mail_watch)")
    cols = {row[1] for row in await cur.fetchall()}
    for nazwa, typ in MAIL_WATCH_COLUMNS_ADD:
        if nazwa not in cols:
            await db.execute(f"ALTER TABLE mail_watch ADD COLUMN {nazwa} {typ}")


async def _migrate_conversations(db) -> None:
    """25-4: kolumna `zrodlo` — NULL = rozmowa (para user→assistant), wartość =
    wiadomość wysłana przez agenta samodzielnie (brief, alert M, przypomnienie…)."""
    cur = await db.execute("PRAGMA table_info(conversations)")
    if "zrodlo" not in {row[1] for row in await cur.fetchall()}:
        await db.execute("ALTER TABLE conversations ADD COLUMN zrodlo TEXT")


async def add_task(chat_id, raw_text, type_, content, due_at, category, priority,
                   repeat_minutes=None, recur=None) -> int:
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        try:
            await db.execute("BEGIN IMMEDIATE")
            # Anty-duplikat: jeśli istnieje już otwarte zadanie o tej samej treści
            # (bez względu na wielkość liter i spacje), nie twórz drugiego — nadaj
            # termin istniejącemu. Chroni przed sytuacją, gdy model woła add_task
            # zamiast snooze_task ("przypomnij o X o 9", gdy X już jest na liście).
            cur = await db.execute(
                """SELECT id FROM tasks
                   WHERE chat_id = ? AND status = 'todo'
                     AND type IN ('task', 'reminder')
                     AND LOWER(TRIM(content)) = LOWER(TRIM(?))
                   ORDER BY created_at LIMIT 1""",
                (chat_id, content),
            )
            existing = await cur.fetchone()
            if existing:
                eid = existing[0]
                if due_at is not None:    # nowy wpis ma termin → nadaj go istniejącemu
                    await db.execute(
                        """UPDATE tasks
                           SET due_at = ?, last_reminded_at = NULL,
                               recurrence_anchor_at = CASE
                                   WHEN recur IS NOT NULL AND recur <> '' THEN ?
                                   ELSE recurrence_anchor_at
                               END
                           WHERE id = ?""",
                        (due_at, due_at, eid),
                    )
                await db.commit()
                return eid                # zwróć istniejące id, ZERO duplikatu

            cur = await db.execute(
                """INSERT INTO tasks
                       (chat_id, raw_text, type, content, due_at, category, priority,
                        status, repeat_minutes, recur, recurrence_anchor_at, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, 'todo', ?, ?, ?, ?)""",
                (chat_id, raw_text, type_, content, due_at, category, priority,
                 repeat_minutes, recur, due_at if recur else None,
                 datetime.now(timezone.utc).isoformat()),
            )
            await db.commit()
            return cur.lastrowid
        except Exception:
            await db.rollback()
            raise


async def get_open_tasks(chat_id):
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            f"""SELECT {COLS} FROM tasks
                WHERE chat_id = ? AND status = 'todo'
                  AND type IN ('task', 'reminder')
                ORDER BY (due_at IS NULL), due_at""",
            (chat_id,),
        )
        return await cur.fetchall()


async def get_today_tasks(chat_id, before_iso):
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            f"""SELECT {COLS} FROM tasks
                WHERE chat_id = ? AND status = 'todo'
                  AND type IN ('task', 'reminder')
                  AND (due_at IS NULL OR due_at <= ?)
                ORDER BY (due_at IS NULL), due_at""",
            (chat_id, before_iso),
        )
        return await cur.fetchall()


# ----------------------------- listy (zakupy itp.) -----------------------------

async def get_list_items(chat_id, list_name=None):
    """Otwarte pozycje listy. Z list_name — tylko ta lista (dopasowanie rozmyte po nazwie)."""
    q = ("SELECT id, content, category FROM tasks "
         "WHERE chat_id = ? AND status = 'todo' AND type = 'list'")
    params = [chat_id]
    if list_name:
        q += " AND category LIKE ?"
        params.append(f"%{list_name}%")
    q += " ORDER BY category, created_at"
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(q, params)
        return await cur.fetchall()


async def find_open_list_item(chat_id, query):
    """Pozycja listy po fragmencie treści (do odhaczania 'kupiłem X')."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            """SELECT id, content FROM tasks
               WHERE chat_id = ? AND status = 'todo' AND type = 'list'
                 AND content LIKE ?
               ORDER BY created_at DESC LIMIT 1""",
            (chat_id, f"%{query}%"),
        )
        return await cur.fetchone()


async def get_list_item(chat_id, item_id):
    """Otwarta pozycja listy po numerze — (id, content, category) albo None.
    Potrzebne edycji po #ID: bez odczytu starej treści narzędzie nie wie, CO
    nadpisuje, a więc nie może ostrzec przed skasowaniem (incydent 15.08)."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            """SELECT id, content, category FROM tasks
               WHERE id = ? AND chat_id = ? AND type = 'list' AND status = 'todo'""",
            (item_id, chat_id),
        )
        return await cur.fetchone()


async def update_list_item(chat_id, item_id, new_content) -> bool:
    """Zmienia treść OTWARTEJ pozycji listy w miejscu. Jedno UPDATE, więc pozycja
    nie znika nawet przy błędzie i nie trafia do historii jako 'kupiona', gdy
    użytkownik tylko doprecyzował ilość. Zwraca True, gdy zmieniono jeden wiersz."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            """UPDATE tasks SET content = ?
               WHERE id = ? AND chat_id = ? AND type = 'list' AND status = 'todo'""",
            (str(new_content).strip(), item_id, chat_id),
        )
        await db.commit()
        return cur.rowcount == 1


async def change_timezone_and_reanchor(chat_id, new_timezone_name,
                                       fallback_old_timezone_name,
                                       now_utc=None):
    """Atomowo zmień strefę i przekotwicz wszystkie otwarte cykle tego czatu.

    Godzina ścienna pozostaje bez zmian: 09:00 w starej strefie staje się
    09:00 w nowej. Setting i wszystkie ``due_at`` są zapisywane jednym commitem.
    """
    new_timezone = ZoneInfo(str(new_timezone_name))
    fallback_old_timezone_name = str(fallback_old_timezone_name)
    if now_utc is None:
        now = datetime.now(timezone.utc)
    elif isinstance(now_utc, str):
        now = datetime.fromisoformat(now_utc.replace("Z", "+00:00"))
    else:
        now = now_utc
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    else:
        now = now.astimezone(timezone.utc)

    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        try:
            await db.execute("BEGIN IMMEDIATE")
            cur = await db.execute(
                "SELECT value FROM settings WHERE chat_id = ? AND key = 'timezone'",
                (chat_id,),
            )
            setting_row = await cur.fetchone()
            old_timezone_name = (setting_row[0] if setting_row
                                 else fallback_old_timezone_name)
            # Nieprawidłowy trwały setting jest błędem integralności: niczego nie
            # przeliczamy według domyślnej strefy i wycofujemy całą transakcję.
            old_timezone = ZoneInfo(old_timezone_name)

            if setting_row and old_timezone.key == new_timezone.key:
                await db.commit()
                return {
                    "old_timezone": old_timezone.key,
                    "new_timezone": new_timezone.key,
                    "changed": False,
                    "updated_count": 0,
                    "recurrences": [],
                    "jednorazowe": [],
                }

            # ZADANIE 21: przekotwiczamy WSZYSTKIE otwarte zadania z terminem, nie
            # tylko cykle. Dotąd filtr `recur IS NOT NULL` zostawiał jednorazowe
            # przypomnienia na starym MOMENCIE: po przelocie UK→PL „przypomnij
            # o 15” dzwoniło o 16. Ściana zegara jest kontraktem dla wszystkich
            # terminów, nie tylko powtarzalnych.
            cur = await db.execute(
                """SELECT id, content, due_at, recur, recurrence_anchor_at FROM tasks
                   WHERE chat_id = ? AND status = 'todo'
                     AND type IN ('reminder', 'task')
                   ORDER BY (due_at IS NULL), due_at""",
                (chat_id,),
            )
            zadania = await cur.fetchall()
            recurrences = []
            jednorazowe = []
            updated_count = 0
            for task_id, content, due_at, recur, recurrence_anchor_at in zadania:
                cykl = bool(recur)
                if not due_at:
                    # Cykl bez godziny nadal raportujemy (dotychczasowa semantyka);
                    # jednorazowe bez terminu po prostu pomijamy — nie ma czego
                    # przekotwiczać, a wypisywanie ich zalałoby odpowiedź.
                    if cykl:
                        recurrences.append((task_id, content, "bez godziny"))
                    continue
                try:
                    wall_time = datetime.fromisoformat(due_at).astimezone(old_timezone)
                    # Anchor dotyczy WYŁĄCZNIE cyklu. Dla jednorazowego nie
                    # wymyślamy go: gdy kolumna jest pusta, ma taka zostać.
                    anchor_time = (
                        datetime.fromisoformat(recurrence_anchor_at or due_at)
                        .astimezone(old_timezone) if cykl
                        else (datetime.fromisoformat(recurrence_anchor_at)
                              .astimezone(old_timezone)
                              if recurrence_anchor_at else None))
                except ValueError:
                    # Zachowuje dotychczasową semantykę: uszkodzony pojedynczy termin
                    # jest pomijany, a pozostałe poprawne zadania nadal przeliczamy.
                    continue
                new_due = wall_time.replace(
                    tzinfo=new_timezone).astimezone(timezone.utc)
                new_anchor = (anchor_time.replace(
                    tzinfo=new_timezone).astimezone(timezone.utc)
                    if anchor_time else None)

                # Pętla „do przodu” TYLKO dla cykli. Jednorazowe przeterminowane
                # ma zostać przeterminowane — przesunięcie go na przyszłość byłoby
                # wymyśleniem nowego terminu, a nękanie i tak trwa do odhaczenia.
                if cykl:
                    steps = 0
                    while new_due < now and steps < 400:
                        following = _next_occurrence(new_due.isoformat(), recur)
                        following_anchor = _next_occurrence(
                            new_anchor.isoformat(), recur)
                        if not following or not following_anchor:
                            break
                        new_due = datetime.fromisoformat(following)
                        new_anchor = datetime.fromisoformat(following_anchor)
                        steps += 1

                nowy_anchor = (new_anchor.isoformat() if new_anchor
                               else recurrence_anchor_at)
                updated = await db.execute(
                    """UPDATE tasks
                       SET due_at = ?, recurrence_anchor_at = ?,
                           last_reminded_at = NULL
                       WHERE id = ? AND chat_id = ? AND status = 'todo'
                         AND type IN ('reminder', 'task')
                         AND recur IS ? AND due_at = ?""",
                    (new_due.isoformat(), nowy_anchor,
                     task_id, chat_id, recur, due_at),
                )
                if updated.rowcount != 1:
                    raise RuntimeError(
                        f"Nie udało się atomowo przekotwiczyć zadania #{task_id}")
                updated_count += 1
                wpis = (task_id, content,
                        new_due.astimezone(new_timezone).strftime("%H:%M"))
                (recurrences if cykl else jednorazowe).append(wpis)

            await db.execute(
                """INSERT INTO settings (chat_id, key, value)
                   VALUES (?, 'timezone', ?)
                   ON CONFLICT(chat_id, key) DO UPDATE SET value = excluded.value""",
                (chat_id, new_timezone.key),
            )
            await db.commit()
            return {
                "old_timezone": old_timezone.key,
                "new_timezone": new_timezone.key,
                "changed": True,
                "updated_count": updated_count,
                "recurrences": recurrences,
                "jednorazowe": jednorazowe,
            }
        except Exception:
            await db.rollback()
            raise


async def update_list_item_cas(chat_id, item_id, expected_content, new_content):
    """Zmienia otwartą pozycję tylko, gdy jej treść nie zmieniła się od odczytu."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            """UPDATE tasks SET content = ?
               WHERE id = ? AND chat_id = ? AND type = 'list' AND status = 'todo'
                 AND content = ?""",
            (str(new_content).strip(), item_id, chat_id, expected_content),
        )
        if cur.rowcount == 1:
            await db.commit()
            return "updated"
        cur = await db.execute(
            """SELECT 1 FROM tasks
               WHERE id = ? AND chat_id = ? AND type = 'list' AND status = 'todo'""",
            (item_id, chat_id),
        )
        exists = await cur.fetchone() is not None
        await db.commit()
        return "conflict" if exists else "missing"


async def update_task_content(chat_id, task_id, new_content) -> bool:
    """Zmienia treść OTWARTEGO zadania/przypomnienia w miejscu. Termin, cykl,
    kategoria i licznik ponowień zostają. Przy cyklu następne wystąpienie powstaje
    w mark_done z kolumny content, więc dziedziczy nową treść. Zwraca True, gdy
    zmieniono dokładnie jeden wiersz."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            """UPDATE tasks SET content = ?
               WHERE id = ? AND chat_id = ? AND status = 'todo'
                 AND type IN ('task', 'reminder')""",
            (str(new_content).strip(), task_id, chat_id),
        )
        await db.commit()
        return cur.rowcount == 1


# ----------------------------- dostawcy -----------------------------

async def add_supplier(chat_id, nazwa, email):
    """Atomowo dopisuje dostawcę albo zwraca pasujący istniejący rekord.

    Wynik: {"status": "inserted" | "duplicate_name" | "duplicate_email",
            "supplier": (id, nazwa, email)}.
    """
    nazwa = str(nazwa).strip()
    email = str(email).strip()
    normalized_name = nazwa.casefold()
    normalized_email = email.casefold()
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        try:
            await db.execute("BEGIN IMMEDIATE")
            cur = await db.execute(
                "SELECT id, nazwa, email FROM suppliers WHERE chat_id = ? ORDER BY id",
                (chat_id,),
            )
            for sid, existing_name, existing_email in await cur.fetchall():
                supplier = (sid, existing_name, existing_email)
                if existing_email.strip().casefold() == normalized_email:
                    await db.commit()
                    return {"status": "duplicate_email", "supplier": supplier}
                if existing_name.strip().casefold() == normalized_name:
                    await db.commit()
                    return {"status": "duplicate_name", "supplier": supplier}

            cur = await db.execute(
                "INSERT INTO suppliers (chat_id, nazwa, email, created_at) VALUES (?, ?, ?, ?)",
                (chat_id, nazwa, email, datetime.now(timezone.utc).isoformat()),
            )
            await db.commit()
            return {"status": "inserted", "supplier": (cur.lastrowid, nazwa, email)}
        except Exception:
            await db.rollback()
            raise


async def get_suppliers(chat_id):
    """Wszyscy dostawcy: [(id, nazwa, email), ...] — najstarsi pierwsi."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            "SELECT id, nazwa, email FROM suppliers WHERE chat_id = ? ORDER BY id",
            (chat_id,),
        )
        return await cur.fetchall()


async def get_supplier(chat_id, supplier_id):
    """Jeden dostawca po numerze → (id, nazwa, email) albo None."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            "SELECT id, nazwa, email FROM suppliers WHERE chat_id = ? AND id = ?",
            (chat_id, supplier_id),
        )
        return await cur.fetchone()


async def delete_supplier(chat_id, supplier_id):
    """Kasuje dostawcę. Zwraca jego nazwę albo None, gdy takiego nie było."""
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        try:
            await db.execute("BEGIN IMMEDIATE")
            cur = await db.execute(
                "SELECT nazwa FROM suppliers WHERE chat_id = ? AND id = ?",
                (chat_id, supplier_id),
            )
            row = await cur.fetchone()
            if not row:
                await db.commit()
                return None
            cur = await db.execute(
                "DELETE FROM suppliers WHERE chat_id = ? AND id = ?",
                (chat_id, supplier_id),
            )
            await db.commit()
            return row[0] if cur.rowcount == 1 else None
        except Exception:
            await db.rollback()
            raise


async def get_tasks_for_day(chat_id, start_iso, end_iso):
    """Zadania/przypomnienia z terminem w danym dniu [start, end] (nie zaległe)."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            f"""SELECT {COLS} FROM tasks
                WHERE chat_id = ? AND status = 'todo'
                  AND type IN ('task', 'reminder')
                  AND due_at IS NOT NULL AND due_at >= ? AND due_at <= ?
                ORDER BY due_at""",
            (chat_id, start_iso, end_iso),
        )
        return await cur.fetchall()


# ----------------------------- historia rozmowy -----------------------------

HISTORY_KEEP = 40   # ile ostatnich wiadomości trzymać per czat (auto-sprzątanie)


async def add_conversation_exchange(chat_id, user_content,
                                    assistant_content) -> None:
    """Atomowo zapisz sąsiadującą parę user -> assistant i przytnij historię."""
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        try:
            await db.execute("BEGIN")
            created_at = datetime.now(timezone.utc).isoformat()
            await db.execute(
                """INSERT INTO conversations (chat_id, role, content, created_at)
                   VALUES (?, 'user', ?, ?)""",
                (chat_id, user_content or "", created_at),
            )
            await db.execute(
                """INSERT INTO conversations (chat_id, role, content, created_at)
                   VALUES (?, 'assistant', ?, ?)""",
                (chat_id, assistant_content or "", created_at),
            )

            # Granica retencji nie może przeciąć rozpoznanej, sąsiadującej pary.
            # Przy legacy orphan zachowujemy 41 rekordów zamiast usuwać pół exchange.
            # 25-4: wiadomości proaktywne mają własny limit (add_proactive_message)
            # i nie wypychają rozmowy — tu liczy się sama rozmowa.
            cur = await db.execute(
                """SELECT id, role FROM conversations
                   WHERE chat_id = ? AND zrodlo IS NULL ORDER BY id""",
                (chat_id,),
            )
            rows = await cur.fetchall()
            keep_from = max(0, len(rows) - HISTORY_KEEP)
            if (keep_from > 0
                    and rows[keep_from - 1][1] == "user"
                    and rows[keep_from][1] == "assistant"):
                keep_from -= 1
            if keep_from > 0:
                await db.execute(
                    """DELETE FROM conversations
                       WHERE chat_id = ? AND id < ? AND zrodlo IS NULL""",
                    (chat_id, rows[keep_from][0]),
                )
            await db.commit()
        except Exception:
            await db.rollback()
            raise


async def get_recent_history(chat_id, turns):
    """Ostatnie `turns` wymian (user+assistant) jako [{'role','content'}], od najstarszej."""
    if turns <= 0:
        return []
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            """SELECT role, content, id, zrodlo, created_at FROM conversations
               WHERE chat_id = ? ORDER BY id""",
            (chat_id,),
        )
        wszystkie = await cur.fetchall()
    rows = [r for r in wszystkie if r[3] is None]
    exchanges = []
    index = 0
    while index + 1 < len(rows):
        user_row, assistant_row = rows[index], rows[index + 1]
        if user_row[0] == "user" and assistant_row[0] == "assistant":
            exchanges.append((user_row, assistant_row))
            index += 2
        else:
            index += 1
    # 25-4: wiadomości proaktywne z okna wybranych wymian (od pierwszej z nich),
    # najwyżej PROAKTYWNE_W_HISTORII ostatnich, wplecione wg kolejności zapisu.
    wybrane = exchanges[-turns:]
    od_id = wybrane[0][0][2] if wybrane else 0
    proaktywne = [r for r in wszystkie
                  if r[3] is not None and r[2] > od_id][-PROAKTYWNE_W_HISTORII:]
    elementy = [(u[2], [u, a]) for u, a in wybrane] + [(p[2], [p]) for p in proaktywne]
    result = []
    for _id, wiersze in sorted(elementy, key=lambda e: e[0]):
        for r in wiersze:
            tresc = r[1] if r[3] is None else _opis_proaktywnej(r[3], r[1], r[4])
            result.append({"role": r[0], "content": tresc})
    return result


# ----------------------------- wiadomości proaktywne (25-4) -----------------------------
# Brief, alerty M, ponaglenia, przypomnienia i podsumowanie skanu idą do Telegrama
# z pominięciem rozmowy, więc model nie wiedział, co agent sam wysłał (tura #63:
# „co wysłałeś o 15:37” → „nie widzę”; #94/#96: zaprzeczył briefowi z 20:00).
# Zapis: wiersz `assistant` z `zrodlo`; odczyt: wplecione w historię z czasem
# wysyłki. Bez treści maili — o to dba wołający (mail_watch.do_historii_*).

PROAKTYWNE_MAX_ZNAKOW = 600   # przycięcie treści w historii
PROAKTYWNE_KEEP = 20          # ile wierszy proaktywnych trzymać per czat
PROAKTYWNE_W_HISTORII = 6     # ile najwyżej wstrzykiwać do jednej tury

# 25-5: w historii wiadomość proaktywna ma brzmieć jak MOJA wypowiedź, nie jak
# metadana — przy nagłówku „[wysłane przeze mnie samodzielnie …]” model widział
# brief, ale odpowiadał „nie mam potwierdzenia, że cokolwiek wysłałem”.
# Zdanie składane przy ODCZYCIE (czas odświeża się przy ponowieniu): „Wysłałem
# Ci 03.11 o 20:00 brief dzienny:” + treść. Dla `mail` dalszą część zdania niesie
# sama treść (mail_watch.do_historii_*: „alert M11 o mailu od …”).
RODZAJE_PROAKTYWNE = {
    "brief": "brief dzienny:",
    "brief_t": "brief tygodniowy:",
    "mail": None,
    "przypomnienie": "przypomnienie:",
    "skan": "podsumowanie skanu faktur:",
    # S1 (20.11.2026): tekst do historii zaczyna się już od „wiadomość o
    # terminie: …” (tools/terminy.historia_maila) — jak poczta, bez etykiety.
    "termin": None,
    "zbiorcza": "wiadomość zbiorczą po wyciszeniu:",
}


def _opis_proaktywnej(zrodlo, tresc, created_at):
    try:
        kiedy = datetime.fromisoformat(created_at).astimezone(config.TIMEZONE)
        kiedy = f"{kiedy:%d.%m} o {kiedy:%H:%M}"
    except (TypeError, ValueError):
        kiedy = "wcześniej"
    rodzaj = RODZAJE_PROAKTYWNE.get(zrodlo, f"{zrodlo}:")
    if rodzaj is None:
        return f"Wysłałem Ci {kiedy} {tresc}"
    return f"Wysłałem Ci {kiedy} {rodzaj}\n{tresc}"


async def add_proactive_message(chat_id, zrodlo, tresc) -> None:
    """Zapisz wiadomość wysłaną bez pytania. Ta sama treść co ostatnia proaktywna
    (ponowienie przypomnienia co kilkanaście minut) tylko odświeża czas —
    inaczej nękające przypomnienie zapchałoby historię."""
    tresc = (tresc or "").strip()
    if len(tresc) > PROAKTYWNE_MAX_ZNAKOW:
        tresc = tresc[:PROAKTYWNE_MAX_ZNAKOW].rstrip() + "…"
    teraz = datetime.now(timezone.utc).isoformat()
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        try:
            await db.execute("BEGIN")
            cur = await db.execute(
                """SELECT id, zrodlo, content FROM conversations
                   WHERE chat_id = ? AND zrodlo IS NOT NULL
                   ORDER BY id DESC LIMIT 1""", (chat_id,))
            ostatnia = await cur.fetchone()
            if ostatnia and ostatnia[1] == zrodlo and ostatnia[2] == tresc:
                await db.execute("UPDATE conversations SET created_at = ? WHERE id = ?",
                                 (teraz, ostatnia[0]))
            else:
                await db.execute(
                    """INSERT INTO conversations (chat_id, role, content, created_at, zrodlo)
                       VALUES (?, 'assistant', ?, ?, ?)""",
                    (chat_id, tresc, teraz, zrodlo))
                await db.execute(
                    """DELETE FROM conversations
                       WHERE chat_id = ? AND zrodlo IS NOT NULL AND id NOT IN (
                           SELECT id FROM conversations
                           WHERE chat_id = ? AND zrodlo IS NOT NULL
                           ORDER BY id DESC LIMIT ?)""",
                    (chat_id, chat_id, PROAKTYWNE_KEEP))
            await db.commit()
        except Exception:
            await db.rollback()
            raise


async def get_proactive_messages(chat_id):
    """25-6: zapisane wiadomości proaktywne czatu jako (zrodlo, treść, czas
    w config.TIMEZONE), od najstarszej. Retencja PROAKTYWNE_KEEP — tyle wraca."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            """SELECT zrodlo, content, created_at FROM conversations
               WHERE chat_id = ? AND zrodlo IS NOT NULL ORDER BY id""", (chat_id,))
        rows = await cur.fetchall()
    wynik = []
    for zrodlo, tresc, kiedy in rows:
        try:
            wynik.append((zrodlo, tresc,
                          datetime.fromisoformat(kiedy).astimezone(config.TIMEZONE)))
        except (TypeError, ValueError):
            continue
    return wynik


async def zapisz_wyslane(chat_id, zrodlo, tresc) -> None:
    """Wołane PO udanej wysyłce. Błąd zapisu nigdy nie psuje wysyłki."""
    if chat_id is None:
        return
    try:
        await add_proactive_message(int(chat_id), zrodlo, tresc)
    except Exception:
        logger.exception("HISTORY-PROAKTYWNE: chat_id=%s zrodlo=%s — nie zapisano",
                         chat_id, zrodlo)


# ----------------------------- tury i korekty (zadanie 27a) -----------------------------

def _wiersz_korekty(r):
    return {"id": r[0], "chat_id": r[1], "tura_id": r[2], "polecenie": r[3],
            "zle_narzedzie": r[4], "dobre_narzedzie": r[5], "status": r[6],
            "created_at": r[7]}


_KOLUMNY_KOREKTY = ("id, chat_id, tura_id, polecenie, zle_narzedzie, "
                    "dobre_narzedzie, status, created_at")


async def add_tura(chat_id, user_text, tools_json, reply, teraz=None) -> int:
    """Zapisz turę i przytnij `tury` do TURY_RETENCJA_DNI (jak HISTORY_KEEP)."""
    teraz = teraz or datetime.now(timezone.utc)
    granica = (teraz - timedelta(days=TURY_RETENCJA_DNI)).isoformat()
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        cur = await db.execute(
            """INSERT INTO tury (chat_id, user_text, tools_json, reply, created_at)
               VALUES (?, ?, ?, ?, ?)""",
            (chat_id, user_text or "", tools_json, reply, teraz.isoformat()),
        )
        await db.execute("DELETE FROM tury WHERE created_at < ?", (granica,))
        await db.commit()
        return cur.lastrowid


# Zadanie 27b (wariant A): skróty, które do 27b NIE były turami. Zapisują się już
# do `tury` (dla przeglądu nocnego), ale „źle” i kandydaci miękcy dalej celują
# w turę sprzed nich — jak w 27a. „wyślij”, „zapisz”, „usuń”, „co mam” były
# turami od początku, więc zostają celem.
SKROTY_POZA_KOREKTA = ("M", "nadawca")


async def get_last_tura(chat_id):
    znaki = ", ".join("?" for _ in SKROTY_POZA_KOREKTA)
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            f"""SELECT id, user_text, tools_json, reply, created_at FROM tury
                WHERE chat_id = ?
                  AND COALESCE(json_extract(tools_json, '$.skrot'), '') NOT IN ({znaki})
                ORDER BY id DESC LIMIT 1""",
            (chat_id, *SKROTY_POZA_KOREKTA),
        )
        r = await cur.fetchone()
    if not r:
        return None
    return {"id": r[0], "user_text": r[1], "tools_json": r[2], "reply": r[3],
            "created_at": r[4]}


async def czy_zlecenie_zapisane(zrodlo, source_order_id) -> bool:
    """Czy zlecenie ze strony jest już TRWALE zapisane w `client_orders`.

    Pull strony jest „at-least-once”: to samo zlecenie może przyjść drugi raz
    (zwrot niepotwierdzonego po 15 min). `add_or_get_client_and_order` jest
    idempotentne, ale to OSTATNI krok — przed nim stoi `run_pipeline` i wysyłka
    maila, więc bez tego sprawdzenia powtórka wygenerowałaby drugą ofertę z tym
    samym numerem. Pytanie zadajemy tym samym kluczem, którym tamta funkcja
    rozpoznaje duplikat: `(zrodlo, source_order_id)`."""
    source_order_id = (str(source_order_id).strip()
                       if source_order_id is not None else None)
    if not source_order_id:
        return False            # bez identyfikatora nie ma czego porównywać
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            """SELECT 1 FROM client_orders
               WHERE zrodlo IS ? AND source_order_id = ? LIMIT 1""",
            (zrodlo, source_order_id),
        )
        return await cur.fetchone() is not None


async def get_tura_ostatnia(chat_id):
    """Ostatnia tura BEZ pomijania skrótów — do diagnostyki niedostarczonej odpowiedzi.

    `get_last_tura` celowo pomija skróty `M`/`nadawca`, bo tam pytanie brzmi
    „którą turę poprawia użytkownik”. Tutaj pytanie jest inne: „czy tura, której
    odpowiedź mogła nie dojść, zmieniła stan” — a „M18 załatwione” stan zmienia
    (`close_mail_watch`), więc pominięcie jej zafałszowałoby odpowiedź."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            """SELECT id, user_text, tools_json, reply, created_at FROM tury
               WHERE chat_id = ? ORDER BY id DESC LIMIT 1""",
            (chat_id,),
        )
        r = await cur.fetchone()
    if not r:
        return None
    return {"id": r[0], "user_text": r[1], "tools_json": r[2], "reply": r[3],
            "created_at": r[4]}


async def add_korekta(chat_id, tura_id, polecenie, zle_narzedzie, dobre_narzedzie,
                      status) -> int:
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        cur = await db.execute(
            """INSERT INTO korekty (chat_id, tura_id, polecenie, zle_narzedzie,
                                    dobre_narzedzie, status, created_at)
               VALUES (?, ?, ?, ?, ?, ?, ?)""",
            (chat_id, tura_id, polecenie or "", zle_narzedzie, dobre_narzedzie,
             status, datetime.now(timezone.utc).isoformat()),
        )
        await db.commit()
        return cur.lastrowid


async def get_tury_po(po_id):
    """Tury o id > po_id (wszystkie czaty), od najstarszej — wejście przeglądu
    nocnego 27b. Zwraca słowniki z chat_id."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            """SELECT id, chat_id, user_text, tools_json, reply, created_at FROM tury
               WHERE id > ? ORDER BY id""",
            (int(po_id),),
        )
        rows = await cur.fetchall()
    return [{"id": r[0], "chat_id": r[1], "user_text": r[2], "tools_json": r[3],
             "reply": r[4], "created_at": r[5]} for r in rows]


async def tury_z_korekta() -> set:
    """id tur, które mają już wiersz w `korekty` (DOWOLNY status) — 27k pomija
    je w przebiegu ponownym. UNIQUE `idx_korekty_auto_tura` chroni tylko przed
    drugim `kandydat_auto`; tura oceniona ręcznie (`odrzucona`, `potwierdzona`)
    mogłaby bez tego dostać nowego kandydata na tę samą pomyłkę."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            "SELECT DISTINCT tura_id FROM korekty WHERE tura_id IS NOT NULL")
        return {r[0] for r in await cur.fetchall()}


async def add_kandydat_auto(chat_id, tura_id, polecenie, zle_narzedzie, powod,
                            sygnal_tura_id):
    """Kandydat z przeglądu nocnego (27b); None, gdy ta tura już go ma
    (UNIQUE idx_korekty_auto_tura)."""
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        cur = await db.execute(
            """INSERT OR IGNORE INTO korekty
                   (chat_id, tura_id, polecenie, zle_narzedzie, dobre_narzedzie,
                    status, created_at, powod, sygnal_tura_id)
               VALUES (?, ?, ?, ?, NULL, 'kandydat_auto', ?, ?, ?)""",
            (chat_id, tura_id, polecenie or "", zle_narzedzie,
             datetime.now(timezone.utc).isoformat(), powod, sygnal_tura_id),
        )
        await db.commit()
        return cur.lastrowid if cur.rowcount == 1 else None


async def get_pending_korekta(chat_id):
    """Najnowsza korekta `oczekuje`, ale tylko gdy po poprawianej turze nie było
    już żadnej innej tury — odpowiedź kategorią musi być NASTĘPNĄ wiadomością."""
    znaki = ", ".join("?" for _ in SKROTY_POZA_KOREKTA)
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            f"""SELECT {_KOLUMNY_KOREKTY} FROM korekty k
                WHERE k.chat_id = ? AND k.status = 'oczekuje'
                  AND NOT EXISTS (SELECT 1 FROM tury t
                                  WHERE t.chat_id = k.chat_id AND t.id > k.tura_id
                                    AND COALESCE(json_extract(t.tools_json, '$.skrot'), '')
                                        NOT IN ({znaki}))
                ORDER BY k.id DESC LIMIT 1""",
            (chat_id, *SKROTY_POZA_KOREKTA),
        )
        r = await cur.fetchone()
    return _wiersz_korekty(r) if r else None


async def confirm_korekta(chat_id, korekta_id, dobre_narzedzie) -> bool:
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        cur = await db.execute(
            """UPDATE korekty SET status = 'potwierdzona', dobre_narzedzie = ?
               WHERE chat_id = ? AND id = ? AND status = 'oczekuje'""",
            (dobre_narzedzie, chat_id, korekta_id),
        )
        await db.commit()
        return cur.rowcount == 1


async def get_confirmed_korekty(chat_id):
    """Potwierdzone korekty, od najnowszej — źródło przykładów do promptu."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            f"""SELECT {_KOLUMNY_KOREKTY} FROM korekty
                WHERE chat_id = ? AND status = 'potwierdzona' ORDER BY id DESC""",
            (chat_id,),
        )
        rows = await cur.fetchall()
    return [_wiersz_korekty(r) for r in rows]


async def withdraw_korekty(chat_id, ids) -> int:
    """Potwierdzone → wycofana. Inne statusy zostają; zwraca liczbę zmienionych."""
    ids = [int(i) for i in ids or []]
    if not ids:
        return 0
    znaki = ", ".join("?" for _ in ids)
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        cur = await db.execute(
            f"""UPDATE korekty SET status = 'wycofana'
                WHERE chat_id = ? AND status = 'potwierdzona' AND id IN ({znaki})""",
            (chat_id, *ids),
        )
        await db.commit()
        return cur.rowcount


# ----------------------------- ostatnia wycena (Cantix) -----------------------------

async def save_last_quote(chat_id, quote_input, want, photo_b64=None) -> None:
    """Zapamiętaj ostatni odczyt wyceny (+ zdjęcie), by tekstowa poprawka (np. „dostawa
    280") dołożyła brakujące bez ponownego wysyłania zrzutu."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        await db.execute(
            """INSERT INTO last_quotes (chat_id, payload, want, photo, updated_at)
               VALUES (?, ?, ?, ?, ?)
               ON CONFLICT(chat_id) DO UPDATE SET
                   payload=excluded.payload, want=excluded.want,
                   photo=excluded.photo, updated_at=excluded.updated_at,
                   version=last_quotes.version+1""",
            (chat_id, json.dumps(quote_input, ensure_ascii=False),
             json.dumps(want or []), photo_b64, datetime.now(timezone.utc).isoformat()),
        )
        await db.commit()


async def save_last_quote_cas(chat_id, quote_input, want, photo_b64,
                              expected_version) -> bool:
    """Zapisuje korektę tylko wtedy, gdy caller nadal pracuje na bieżącej rewizji."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            """UPDATE last_quotes
               SET payload = ?, want = ?, photo = ?, updated_at = ?,
                   version = version + 1
               WHERE chat_id = ? AND version = ?""",
            (json.dumps(quote_input, ensure_ascii=False), json.dumps(want or []),
             photo_b64, datetime.now(timezone.utc).isoformat(), chat_id,
             expected_version),
        )
        await db.commit()
        return cur.rowcount == 1


async def get_last_quote(chat_id):
    """Zwraca ostatnią wycenę wraz z rewizją do zapisu CAS albo None."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            "SELECT payload, want, photo, version FROM last_quotes WHERE chat_id = ?",
            (chat_id,))
        row = await cur.fetchone()
    if not row:
        return None
    want = json.loads(row[1]) if row[1] else ["offer", "material", "dxf"]
    return {"quote_input": json.loads(row[0]),
            "want": want or ["offer", "material", "dxf"], "photo": row[2],
            "version": row[3]}


def _next_occurrence(due_iso, recur):
    """Liczy następny termin wystąpienia cyklicznego (w UTC ISO).
    recur: 'daily' albo 'weekly:mon'..'weekly:sun'. Zwraca None, gdy brak cyklu.

    P5 (DST): krok liczymy po ŚCIANIE ZEGARA w config.TIMEZONE, nie przez
    timedelta na UTC. Dotąd było `base + timedelta(days=1)` na timestampie UTC,
    czyli dokładnie 24 godziny — a to zachowuje godzinę UTC, nie lokalną.
    Na granicy zmiany czasu cykl przesuwał się więc o godzinę: „melatonina
    codziennie o 21:00” zapisana 24.10.2026 (BST, 20:00 UTC) dzwoniłaby 25.10
    o 20:00 czasu lokalnego (GMT), bo 20:00 UTC + 24 h to nadal 20:00 UTC.
    Użytkownik umawia się na GODZINĘ NA ZEGARKU, nie na odstęp w UTC.

    Kolejność: UTC → lokalne → +1 dzień / +7 dni na ścianie zegara → UTC.
    Arytmetyka na dacie świadomej ze ZoneInfo jest właśnie arytmetyką ścienną,
    a offset wylicza się dopiero przy astimezone — dlatego to działa.

    Dwa przypadki brzegowe, świadomie zostawione na domyślnych regułach
    ZoneInfo (fold=0): godzina NIEISTNIEJĄCA (noc przesunięcia wiosną, np.
    02:30) dostaje offset sprzed przejścia, a godzina DWUKROTNA (noc jesienna)
    pierwsze z dwóch wystąpień. Dla realnych godzin przypomnień to nie zachodzi;
    gdyby kiedyś miało znaczenie, trzeba podjąć decyzję produktową, a nie
    zgadywać ją tutaj."""
    if not recur or not due_iso:
        return None
    if recur == "daily":
        krok = timedelta(days=1)
    elif recur.startswith("weekly:"):
        # następne wystąpienie tego samego dnia tygodnia = +7 dni ściany zegara
        krok = timedelta(days=7)
    else:
        return None
    try:
        base = datetime.fromisoformat(str(due_iso).replace("Z", "+00:00"))
    except (ValueError, TypeError):
        return None
    if base.tzinfo is None:
        # Baza trzyma UTC; bez tego astimezone wzięłoby strefę SYSTEMU.
        base = base.replace(tzinfo=timezone.utc)
    lokalnie = base.astimezone(config.TIMEZONE)
    return (lokalnie + krok).astimezone(timezone.utc).isoformat()


async def mark_done(chat_id, task_id):
    """Odhacza zadanie. Zwraca jego treść (str) gdy faktycznie odhaczono,
    albo None gdy nie było takiego OTWARTEGO zadania (np. już zrobione).
    Jeśli zadanie było CYKLICZNE (recur), tworzy następne wystąpienie."""
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        try:
            await db.execute("BEGIN IMMEDIATE")
            cur = await db.execute(
                "SELECT content, due_at, recur, recurrence_anchor_at, repeat_minutes, "
                "category, priority, raw_text, type "
                "FROM tasks WHERE id = ? AND chat_id = ? AND status = 'todo'",
                (task_id, chat_id),
            )
            row = await cur.fetchone()
            if not row:
                await db.commit()
                return None
            (content, due_at, recur, recurrence_anchor_at, repeat_minutes,
             category, priority, raw_text, type_) = row
            cur = await db.execute(
                "UPDATE tasks SET status = 'done', done_at = ? "
                "WHERE id = ? AND chat_id = ? AND status = 'todo'",
                (datetime.now(timezone.utc).isoformat(), task_id, chat_id),
            )
            if cur.rowcount != 1:
                await db.rollback()
                return None
            # cykl: utwórz następne wystąpienie z tym samym recur i godziną
            if recur:
                anchor = recurrence_anchor_at or due_at
                nxt = _next_occurrence(anchor, recur)
                if nxt:
                    await db.execute(
                        """INSERT INTO tasks
                               (chat_id, raw_text, type, content, due_at, category, priority,
                                status, repeat_minutes, recur, recurrence_anchor_at, created_at)
                           VALUES (?, ?, ?, ?, ?, ?, ?, 'todo', ?, ?, ?, ?)""",
                        (chat_id, raw_text, type_, content, nxt, category, priority,
                         repeat_minutes, recur, nxt,
                         datetime.now(timezone.utc).isoformat()),
                    )
            await db.commit()
            return content
        except Exception:
            await db.rollback()
            raise


async def cancel_recur(chat_id, query=None):
    """Odwołuje cykl: znajduje otwarte zadanie cykliczne pasujące do query,
    zamyka je i wyłącza recur (następne się nie utworzy). Zwraca treść albo None."""
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        try:
            await db.execute("BEGIN IMMEDIATE")
            if query:
                q = f"%{query.strip().lower()}%"
                cur = await db.execute(
                    """SELECT id, content FROM tasks
                       WHERE chat_id = ? AND status = 'todo' AND recur IS NOT NULL
                         AND LOWER(content) LIKE ?
                       ORDER BY id LIMIT 1""",
                    (chat_id, q),
                )
            else:
                cur = await db.execute(
                    """SELECT id, content FROM tasks
                       WHERE chat_id = ? AND status = 'todo' AND recur IS NOT NULL
                       ORDER BY id LIMIT 1""",
                    (chat_id,),
                )
            row = await cur.fetchone()
            if not row:
                await db.commit()
                return None
            tid, content = row
            # zamknij bieżące wystąpienie i wyłącz cykl (recur=NULL), by nie tworzyć kolejnych
            cur = await db.execute(
                """UPDATE tasks
                   SET status = 'done', recur = NULL, done_at = ?
                   WHERE id = ? AND chat_id = ?
                     AND status = 'todo' AND recur IS NOT NULL""",
                (datetime.now(timezone.utc).isoformat(), tid, chat_id),
            )
            await db.commit()
            return content if cur.rowcount == 1 else None
        except Exception:
            await db.rollback()
            raise


async def get_done_tasks(chat_id, since_iso=None):
    """Zrobione zadania/przypomnienia (opcjonalnie od czasu since_iso). Najnowsze pierwsze."""
    q = ("SELECT id, type, content, done_at, category FROM tasks "
         "WHERE chat_id = ? AND status = 'done'")
    params = [chat_id]
    if since_iso:
        q += " AND done_at IS NOT NULL AND done_at >= ?"
        params.append(since_iso)
    q += " ORDER BY (done_at IS NULL), done_at DESC LIMIT 30"
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(q, params)
        return await cur.fetchall()


def _delivery_dt(value):
    """Timestamp delivery jako świadomy datetime UTC."""
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _delivery_plus(value, *, seconds=0, minutes=0, hours=0):
    return (_delivery_dt(value)
            + timedelta(seconds=seconds, minutes=minutes, hours=hours)).isoformat()


async def _latest_delivery_outcome(db, task_id, delivery_kind, schedule_key):
    cur = await db.execute(
        """SELECT state, suppress_until
           FROM reminder_deliveries
           WHERE task_id = ? AND delivery_kind = ? AND schedule_key = ?
             AND state IN ('sent', 'uncertain', 'failed')
           ORDER BY id DESC LIMIT 1""",
        (task_id, delivery_kind, schedule_key),
    )
    return await cur.fetchone()


async def _pingi_epizodu(db, task_id, schedule_key):
    """Chwile wysyłek epizodu (UTC): dostawy `sent`/`uncertain` tego terminu
    plus pozycje wiadomości zbiorczej po wyciszeniu (`wysylki.zbiorcza_poz`)."""
    cur = await db.execute(
        """SELECT COALESCE(sent_at, send_started_at) FROM reminder_deliveries
           WHERE task_id = ? AND delivery_kind = 'timed' AND schedule_key = ?
             AND state IN ('sent', 'uncertain')
             AND COALESCE(sent_at, send_started_at) IS NOT NULL
           UNION ALL
           SELECT sent_at FROM wysylki
           WHERE task_id = ? AND schedule_key = ? AND rodzaj = 'zbiorcza_poz'""",
        (task_id, schedule_key, task_id, schedule_key))
    return sorted(_delivery_dt(r[0]) for r in await cur.fetchall())


async def _nastepna_pora_nawyku(db, task_id, due_at, recur, content):
    """Najbliższa przyszła pora tego nawyku: następne wystąpienie tego zadania
    albo otwarty nawyk o tej samej treści z terminem po bieżącym (kilka pór
    dnia = osobne zadania). Polityka (a): „+2 h” odpada, gdy pora jest wcześniej."""
    kandydaci = []
    nxt = _next_occurrence(due_at, recur)
    if nxt:
        kandydaci.append(_delivery_dt(nxt))
    cur = await db.execute(
        """SELECT due_at FROM tasks
           WHERE id <> ? AND status = 'todo' AND recur IS NOT NULL AND recur <> ''
             AND due_at > ? AND LOWER(TRIM(content)) = LOWER(TRIM(?))""",
        (task_id, due_at, content))
    kandydaci.extend(_delivery_dt(r[0]) for r in await cur.fetchall())
    return min(kandydaci) if kandydaci else None


async def stan_epizodu(db, task_id, schedule_key, now):
    """(rodzaj, pingi, nastepna_pora) — wejście do `polityka.decyzja`."""
    cur = await db.execute(
        "SELECT recur, due_at, content FROM tasks WHERE id = ?", (task_id,))
    row = await cur.fetchone()
    recur, due_at, content = row if row else (None, None, "")
    rodzaj = polityka.rodzaj_przypomnienia(recur, due_at)
    pingi = await _pingi_epizodu(db, task_id, schedule_key)
    nastepna = None
    if rodzaj == polityka.NAWYK:
        nastepna = await _nastepna_pora_nawyku(db, task_id, due_at, recur, content)
    return rodzaj, pingi, nastepna


async def _delivery_schedule_eligible(db, task, delivery_kind, schedule_key,
                                      now_iso, repeat_allowed=True, first_allowed=True):
    """Czy aktualny harmonogram taska pozwala utworzyć/uruchomić delivery.

    S1 (20.11.2026): o tym, CZY i KIEDY idzie kolejna wysyłka, decyduje
    `polityka.decyzja` (rodzaj, wysyłki epizodu, teraz). Tu zostaje mechanika
    dostaw: niepewna/nieudana poprzednia dostawa i jej wstrzymanie.
    `first_allowed` / `repeat_allowed` niosą bramki wołającego (wyciszenie
    użytkownika i limit 6/h — osobno dla pierwszej wysyłki i powtórki)."""
    task_id, _chat_id, _content, due_at, repeat_minutes, last_reminded_at = task
    now = _delivery_dt(now_iso)
    outcome = await _latest_delivery_outcome(
        db, task_id, delivery_kind, schedule_key)

    if outcome:
        state, suppress_until = outcome
        if state == "uncertain":
            if suppress_until is None or not repeat_allowed:
                return False
            return now >= _delivery_dt(suppress_until)
        if state == "failed":
            if suppress_until is None:
                return False
            return now >= _delivery_dt(suppress_until)
        if state == "sent" and last_reminded_at is None:
            # Finalizacja sent i marker są atomowe. Ten przypadek oznacza, że
            # marker świadomie nie dotknął już zmienionego harmonogramu.
            return False

    if delivery_kind == "ambient":
        pingi = [_delivery_dt(last_reminded_at)] if last_reminded_at else []
        ok, _ = polityka.decyzja(polityka.BEZ_TERMINU, pingi, now)
        return ok and first_allowed
    if last_reminded_at is None:
        # Pierwsza wysyłka epizodu — o godzinie użytkownika, także w ciszy
        # nocnej (decyzja 1). Wyciszenie i limit mówią przez first_allowed.
        return first_allowed
    if repeat_minutes is None:
        return False                 # wiersz bez powtórek: jedna wysyłka
    rodzaj, pingi, nastepna = await stan_epizodu(db, task_id, schedule_key, now)
    if not pingi:
        pingi = [_delivery_dt(last_reminded_at)]      # stary wiersz bez dostaw
    ok, typ = polityka.decyzja(rodzaj, pingi, now, nastepna_pora=nastepna)
    if not ok:
        return False
    return first_allowed if typ == "pierwsza" else repeat_allowed


async def recover_expired_reminder_deliveries(now_iso):
    """Odzyskuje wygasłe claimy; zwraca nowe uncertain do technicznego alertu."""
    changed = []
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        try:
            await db.execute("BEGIN IMMEDIATE")
            await db.execute(
                """UPDATE reminder_deliveries
                   SET state = 'cancelled'
                   WHERE state = 'claimed' AND lease_until <= ?""",
                (now_iso,),
            )
            cur = await db.execute(
                """SELECT id, task_id, delivery_kind, send_started_at,
                          repeat_minutes_snapshot
                   FROM reminder_deliveries
                   WHERE state = 'sending' AND lease_until <= ?
                   ORDER BY id""",
                (now_iso,),
            )
            for delivery_id, task_id, kind, started_at, repeat_snapshot in await cur.fetchall():
                if kind == "ambient":
                    suppress_until = _delivery_plus(
                        started_at, hours=config.AMBIENT_COOLDOWN_H)
                elif repeat_snapshot is None:
                    suppress_until = None
                else:
                    suppress_until = _delivery_plus(
                        started_at, minutes=repeat_snapshot)
                updated = await db.execute(
                    """UPDATE reminder_deliveries
                       SET state = 'uncertain', suppress_until = ?,
                           error_class = 'lease_expired_sending'
                       WHERE id = ? AND state = 'sending' AND lease_until <= ?""",
                    (suppress_until, delivery_id, now_iso),
                )
                if updated.rowcount == 1:
                    changed.append({"delivery_id": delivery_id, "task_id": task_id})
            await db.commit()
            return changed
        except Exception:
            await db.rollback()
            raise


async def claim_due_reminder(now_iso, repeat_allowed=True, first_allowed=True):
    """Atomowo claimuje jeden kwalifikujący reminder z terminem."""
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        try:
            await db.execute("BEGIN IMMEDIATE")
            cur = await db.execute(
                """SELECT id, chat_id, content, due_at, repeat_minutes,
                          last_reminded_at
                   FROM tasks
                   WHERE status = 'todo'
                     AND type IN ('reminder', 'task')
                     AND due_at IS NOT NULL AND due_at <= ?
                   ORDER BY due_at, id""",
                (now_iso,),
            )
            for task in await cur.fetchall():
                task_id, _chat, _content, schedule_key, _repeat, _last = task
                active = await db.execute(
                    """SELECT 1 FROM reminder_deliveries
                       WHERE task_id = ? AND delivery_kind = 'timed'
                         AND state IN ('claimed', 'sending')""",
                    (task_id,),
                )
                if await active.fetchone():
                    continue
                if not await _delivery_schedule_eligible(
                        db, task, "timed", schedule_key, now_iso,
                        repeat_allowed=repeat_allowed,
                        first_allowed=first_allowed):
                    continue
                token = uuid.uuid4().hex
                lease_until = _delivery_plus(
                    now_iso, seconds=config.REMINDER_INTERVAL)
                inserted = await db.execute(
                    """INSERT INTO reminder_deliveries
                           (task_id, delivery_kind, schedule_key, state,
                            claim_token, lease_until, claimed_at)
                       VALUES (?, 'timed', ?, 'claimed', ?, ?, ?)""",
                    (task_id, schedule_key, token, lease_until, now_iso),
                )
                await db.commit()
                return {
                    "delivery_id": inserted.lastrowid,
                    "task_id": task_id,
                    "token": token,
                    "delivery_kind": "timed",
                    "schedule_key": schedule_key,
                }
            await db.commit()
            return None
        except Exception:
            await db.rollback()
            raise


async def claim_ambient_reminder(now_iso, first_allowed=True):
    """Atomowo claimuje najwyżej jeden task bez terminu, według kolejności ID."""
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        try:
            await db.execute("BEGIN IMMEDIATE")
            cur = await db.execute(
                """SELECT id, chat_id, content, due_at, repeat_minutes,
                          last_reminded_at
                   FROM tasks
                   WHERE status = 'todo'
                     AND type IN ('reminder', 'task')
                     AND due_at IS NULL
                   ORDER BY id"""
            )
            for task in await cur.fetchall():
                task_id = task[0]
                active = await db.execute(
                    """SELECT 1 FROM reminder_deliveries
                       WHERE task_id = ? AND delivery_kind = 'ambient'
                         AND state IN ('claimed', 'sending')""",
                    (task_id,),
                )
                if await active.fetchone():
                    continue
                if not await _delivery_schedule_eligible(
                        db, task, "ambient", "ambient", now_iso,
                        first_allowed=first_allowed):
                    continue
                token = uuid.uuid4().hex
                lease_until = _delivery_plus(
                    now_iso, seconds=config.REMINDER_INTERVAL)
                inserted = await db.execute(
                    """INSERT INTO reminder_deliveries
                           (task_id, delivery_kind, schedule_key, state,
                            claim_token, lease_until, claimed_at)
                       VALUES (?, 'ambient', 'ambient', 'claimed', ?, ?, ?)""",
                    (task_id, token, lease_until, now_iso),
                )
                await db.commit()
                return {
                    "delivery_id": inserted.lastrowid,
                    "task_id": task_id,
                    "token": token,
                    "delivery_kind": "ambient",
                    "schedule_key": "ambient",
                }
            await db.commit()
            return None
        except Exception:
            await db.rollback()
            raise


async def start_reminder_delivery(delivery_id, token, now_iso,
                                  repeat_allowed=True, ambient_allowed=True,
                                  first_allowed=True):
    """Końcowa rewalidacja i punkt linearizacji claimed -> sending."""
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        try:
            await db.execute("BEGIN IMMEDIATE")
            cur = await db.execute(
                """SELECT task_id, delivery_kind, schedule_key, state,
                          claim_token, lease_until
                   FROM reminder_deliveries WHERE id = ?""",
                (delivery_id,),
            )
            delivery = await cur.fetchone()
            if (not delivery or delivery[3] != "claimed"
                    or delivery[4] != token
                    or delivery[5] <= now_iso):
                await db.commit()
                return None

            task_id, kind, schedule_key = delivery[:3]
            cur = await db.execute(
                """SELECT id, chat_id, content, due_at, repeat_minutes,
                          last_reminded_at
                   FROM tasks
                   WHERE id = ? AND status = 'todo'
                     AND type IN ('reminder', 'task')""",
                (task_id,),
            )
            task = await cur.fetchone()
            valid = task is not None
            if valid and kind == "timed":
                valid = (task[3] is not None
                         and task[3] == schedule_key
                         and task[3] <= now_iso)
            elif valid and kind == "ambient":
                valid = (ambient_allowed and task[3] is None
                         and schedule_key == "ambient")
            else:
                valid = False
            if valid:
                valid = await _delivery_schedule_eligible(
                    db, task, kind, schedule_key, now_iso,
                    repeat_allowed=repeat_allowed, first_allowed=first_allowed)
            if not valid:
                await db.execute(
                    """UPDATE reminder_deliveries SET state = 'cancelled'
                       WHERE id = ? AND state = 'claimed' AND claim_token = ?""",
                    (delivery_id, token),
                )
                await db.commit()
                return None

            lease_until = _delivery_plus(
                now_iso,
                seconds=(config.REMINDER_SEND_TIMEOUT_SECONDS
                         + config.REMINDER_INTERVAL),
            )
            updated = await db.execute(
                """UPDATE reminder_deliveries
                   SET state = 'sending', send_started_at = ?, lease_until = ?,
                       repeat_minutes_snapshot = ?
                   WHERE id = ? AND state = 'claimed' AND claim_token = ?""",
                (now_iso, lease_until, task[4], delivery_id, token),
            )
            if updated.rowcount != 1:
                await db.rollback()
                return None
            # Format z numerem (S1): rodzaj i która to wysyłka dnia w epizodzie.
            rodzaj, pingi, _ = await stan_epizodu(
                db, task_id, schedule_key, _delivery_dt(now_iso))
            numer_dnia = len(polityka.pingi_dnia(pingi, _delivery_dt(now_iso))) + 1
            await db.commit()
            return {
                "delivery_id": delivery_id,
                "task_id": task_id,
                "token": token,
                "chat_id": task[1],
                "content": task[2],
                "delivery_kind": kind,
                "rodzaj": rodzaj if kind == "timed" else polityka.BEZ_TERMINU,
                "numer_dnia": numer_dnia,
                "schedule_key": schedule_key,
                "send_started_at": now_iso,
                "lease_until": lease_until,
            }
        except Exception:
            await db.rollback()
            raise


async def mark_reminder_delivery_uncertain(delivery_id, token, error_class):
    """Warunkowo kończy ambiguous send jako uncertain."""
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        try:
            await db.execute("BEGIN IMMEDIATE")
            cur = await db.execute(
                """SELECT task_id, delivery_kind, send_started_at,
                          repeat_minutes_snapshot
                   FROM reminder_deliveries
                   WHERE id = ? AND claim_token = ? AND state = 'sending'""",
                (delivery_id, token),
            )
            row = await cur.fetchone()
            if not row:
                await db.commit()
                return None
            task_id, kind, started_at, repeat_snapshot = row
            if kind == "ambient":
                suppress_until = _delivery_plus(
                    started_at, hours=config.AMBIENT_COOLDOWN_H)
            elif repeat_snapshot is None:
                suppress_until = None
            else:
                suppress_until = _delivery_plus(
                    started_at, minutes=repeat_snapshot)
            updated = await db.execute(
                """UPDATE reminder_deliveries
                   SET state = 'uncertain', suppress_until = ?, error_class = ?
                   WHERE id = ? AND claim_token = ? AND state = 'sending'""",
                (suppress_until, error_class, delivery_id, token),
            )
            await db.commit()
            if updated.rowcount != 1:
                return None
            return {"delivery_id": delivery_id, "task_id": task_id}
        except Exception:
            await db.rollback()
            raise


async def fail_reminder_delivery(delivery_id, token, error_class,
                                 suppress_until=None):
    """Warunkowo zapisuje pewny brak wysyłki."""
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        try:
            await db.execute("BEGIN IMMEDIATE")
            cur = await db.execute(
                """UPDATE reminder_deliveries
                   SET state = 'failed', suppress_until = ?, error_class = ?
                   WHERE id = ? AND claim_token = ? AND state = 'sending'""",
                (suppress_until, error_class, delivery_id, token),
            )
            await db.commit()
            return cur.rowcount == 1
        except Exception:
            await db.rollback()
            raise


async def finalize_reminder_delivery(delivery_id, token, telegram_message_id,
                                     sent_at):
    """Idempotentnie zapisuje known success i monotoniczny marker taska."""
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        try:
            await db.execute("BEGIN IMMEDIATE")
            cur = await db.execute(
                """SELECT task_id, delivery_kind, schedule_key, state,
                          claim_token, telegram_message_id
                   FROM reminder_deliveries WHERE id = ?""",
                (delivery_id,),
            )
            row = await cur.fetchone()
            if not row or row[4] != token:
                await db.commit()
                return "conflict"
            task_id, kind, schedule_key, state, _saved_token, saved_message_id = row
            if state == "sent":
                await db.commit()
                return ("already_sent" if saved_message_id == telegram_message_id
                        else "conflict")
            if state not in ("sending", "uncertain"):
                await db.commit()
                return "conflict"
            updated = await db.execute(
                """UPDATE reminder_deliveries
                   SET state = 'sent', sent_at = ?, telegram_message_id = ?
                   WHERE id = ? AND claim_token = ?
                     AND state IN ('sending', 'uncertain')""",
                (sent_at, telegram_message_id, delivery_id, token),
            )
            if updated.rowcount != 1:
                await db.rollback()
                return "conflict"

            marker_sql = """UPDATE tasks
                SET last_reminded_at = CASE
                    WHEN last_reminded_at IS NULL OR last_reminded_at < ? THEN ?
                    ELSE last_reminded_at END
                WHERE id = ? AND status = 'todo'
                  AND type IN ('reminder', 'task')"""
            params = [sent_at, sent_at, task_id]
            if kind == "timed":
                marker_sql += " AND due_at = ?"
                params.append(schedule_key)
            else:
                marker_sql += " AND due_at IS NULL"
            await db.execute(marker_sql, params)
            await db.commit()
            return "sent"
        except Exception:
            await db.rollback()
            raise


async def snooze(chat_id, task_id, new_due_iso) -> bool:
    """Przełóż termin i wyzeruj licznik ponowień (cykl rusza od nowa o nowej godzinie)."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            """UPDATE tasks
               SET due_at = ?, last_reminded_at = NULL
               WHERE id = ? AND chat_id = ? AND status = 'todo'""",
            (new_due_iso, task_id, chat_id),
        )
        await db.commit()
        return cur.rowcount > 0


async def get_open_reminders(chat_id):
    """Otwarte przypomnienia (kontekst dla GPT + dopasowanie 'załatwione').
    Najpierw te aktualnie ponawiane (najświeższe last_reminded_at).
    Obejmuje TEŻ zadania bez terminu (np. auto-faktury) — 26.07 gołe
    „załatwione” po nęknięciu #231 pokazywało listę bez tej faktury,
    bo filtr due_at IS NOT NULL ją ukrywał; bezterminowe idą na koniec."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            """SELECT id, content, due_at FROM tasks
               WHERE chat_id = ? AND status = 'todo'
                 AND type IN ('reminder', 'task')
               ORDER BY (last_reminded_at IS NULL), last_reminded_at DESC,
                        (due_at IS NULL), due_at""",
            (chat_id,),
        )
        return await cur.fetchall()


async def find_open_reminder(chat_id, query=None):
    """Zwraca (id, content) jednego przypomnienia: po fragmencie treści,
    a bez query — to aktualnie ponawiane (czyli to, które właśnie nęka)."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        if query:
            cur = await db.execute(
                """SELECT id, content FROM tasks
                   WHERE chat_id = ? AND status = 'todo'
                     AND type IN ('reminder', 'task')
                     AND content LIKE ?
                   ORDER BY created_at DESC LIMIT 1""",
                (chat_id, f"%{query}%"),
            )
        else:
            return await _nekajace(db, chat_id, datetime.now(timezone.utc))
        return await cur.fetchone()


async def _nekajace(db, chat_id, now):
    """Decyzja 2 (20.11.2026): „nęka” = ostatni ping w BIEŻĄCYM epizodzie, nie
    starszy niż jego odstęp (`polityka.odstep_po` — 15/30/60/120 min, nawyk
    2 h), i bez nowszej wiadomości proaktywnej o innym zadaniu.

    Dotąd (27e) okno było stałe, 60 min. Przy odstępach 60 i 120 min gołe
    „załatwione” 61–120 min po pingu dostawałoby „Które odhaczyć?”. Wiersz bez
    żadnej dostawy w `reminder_deliveries` (stary albo z testu) zostaje przy
    dawnym oknie `NAG_CONTEXT_MINUTES`."""
    cur = await db.execute(
        """SELECT id, content, recur, due_at, last_reminded_at FROM tasks
           WHERE chat_id = ? AND status = 'todo'
             AND type IN ('reminder', 'task')
             AND (due_at IS NULL OR due_at <= ?)
             AND last_reminded_at IS NOT NULL
           ORDER BY last_reminded_at DESC LIMIT 1""",
        (chat_id, now.isoformat()))
    row = await cur.fetchone()
    if not row:
        return None
    task_id, content, recur, due_at, last = row
    ostatni = _delivery_dt(last)
    pingi = await _pingi_epizodu(db, task_id, due_at) if due_at else []
    if pingi:
        rodzaj = polityka.rodzaj_przypomnienia(recur, due_at)
        dzis = polityka.pingi_dnia(pingi, ostatni) or pingi
        okno = polityka.odstep_po(rodzaj, len(dzis))
    else:
        okno = timedelta(minutes=config.NAG_CONTEXT_MINUTES)
    if now - ostatni > okno:
        return None
    # Nowsza wiadomość proaktywna o czymś innym — „załatwione” nie wiadomo do
    # czego. Wiadomość zbiorcza ma task_id NULL, więc też liczy się jako „inna”.
    cur = await db.execute(
        """SELECT 1 FROM wysylki
           WHERE chat_id = ? AND sent_at > ?
             AND rodzaj IN ('przypomnienie', 'powtorka', 'zaczepka', 'termin',
                            'zbiorcza')
             AND (task_id IS NULL OR task_id <> ?)
           LIMIT 1""",
        (chat_id, ostatni.isoformat(), task_id))
    if await cur.fetchone():
        return None
    return (task_id, content)


async def get_invoice_for_reminder_message(chat_id, telegram_message_id):
    """Rozwiąż dokładną wysłaną wiadomość Telegram do faktury.

    ``telegram_message_id`` jest unikalne tylko w obrębie czatu, dlatego lookup
    zawsze obejmuje także ``tasks.chat_id``. Lista ``invoices`` jest celowa:
    historycznie jeden task mógł zostać przypięty do więcej niż jednej faktury
    i caller musi wtedy potraktować wynik jako niejednoznaczny.
    """
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            """SELECT i.id, rd.task_id, rd.telegram_message_id, MAX(rd.sent_at),
                      i.supplier_name, i.subject, i.amount, i.currency,
                      i.doc_number
               FROM reminder_deliveries rd
               JOIN tasks t ON t.id = rd.task_id
               JOIN invoices i ON i.reminder_task_id = rd.task_id
               WHERE t.chat_id = ?
                 AND rd.telegram_message_id = ?
                 AND rd.state = 'sent'
               GROUP BY i.id, rd.task_id, rd.telegram_message_id,
                        i.supplier_name, i.subject, i.amount, i.currency,
                        i.doc_number
               ORDER BY i.id ASC""",
            (chat_id, telegram_message_id),
        )
        rows = await cur.fetchall()
        # S1 (20.11.2026): wiadomość o terminie faktury NIE jest dostawą
        # zadania — jej id leży w rejestrze wysyłek (`obiekt = faktura:<id>`).
        cur = await db.execute(
            """SELECT i.id, NULL, w.telegram_message_id, w.sent_at,
                      i.supplier_name, i.subject, i.amount, i.currency,
                      i.doc_number
               FROM wysylki w
               JOIN invoices i ON w.obiekt = 'faktura:' || i.id
               WHERE w.chat_id = ? AND w.telegram_message_id = ?
                 AND w.rodzaj = 'termin'""",
            (chat_id, telegram_message_id))
        znane = {r[0] for r in rows}
        rows = list(rows) + [r for r in await cur.fetchall() if r[0] not in znane]
    invoices = [
        {"invoice_id": r[0], "task_id": r[1], "telegram_message_id": r[2],
         "sent_at": r[3], "supplier_name": r[4], "subject": r[5],
         "amount": r[6], "currency": r[7], "doc_number": r[8]}
        for r in rows
    ]
    if not invoices:
        status = "not_found"
    elif len(invoices) == 1:
        status = "found"
    else:
        status = "ambiguous"
    return {"status": status, "invoices": invoices}


async def list_recent_sent_invoice_reminders(chat_id, since):
    """Najnowsze aktywne invoice remindery wysłane od technicznego czasu ``since``.

    Kolejne nagi tego samego reminderu są redukowane do najnowszego delivery.
    Nie używamy ``find_open_reminder``: ten helper dotyczy wyłącznie faktur i
    faktycznie wysłanych wiadomości.
    """
    since_iso = since.isoformat() if hasattr(since, "isoformat") else str(since)
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            """SELECT i.id, t.id, rd.telegram_message_id, rd.sent_at,
                      i.supplier_name, i.subject, i.amount, i.currency,
                      i.doc_number
               FROM invoices i
               JOIN tasks t ON t.id = i.reminder_task_id
               JOIN reminder_deliveries rd ON rd.task_id = t.id
               WHERE t.chat_id = ?
                 AND i.status = 'do_zaplaty'
                 AND t.status = 'todo'
                 AND rd.state = 'sent'
                 AND rd.sent_at >= ?
                 AND rd.id = (
                     SELECT rd2.id
                     FROM reminder_deliveries rd2
                     WHERE rd2.task_id = rd.task_id
                       AND rd2.state = 'sent'
                       AND rd2.sent_at >= ?
                     ORDER BY rd2.sent_at DESC, rd2.id DESC
                     LIMIT 1
                 )
               ORDER BY rd.sent_at DESC, i.id ASC""",
            (chat_id, since_iso, since_iso),
        )
        rows = await cur.fetchall()
    return [
        {"invoice_id": r[0], "task_id": r[1], "telegram_message_id": r[2],
         "sent_at": r[3], "supplier_name": r[4], "subject": r[5],
         "amount": r[6], "currency": r[7], "doc_number": r[8]}
        for r in rows
    ]


# ----------------------------- notatki (drugi mózg) -----------------------------

async def save_note(chat_id, title, text, tags, category) -> int:
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            """INSERT INTO notes (chat_id, title, text, tags, category, created_at)
               VALUES (?, ?, ?, ?, ?, ?)""",
            (chat_id, title, text, tags, category,
             datetime.now(timezone.utc).isoformat()),
        )
        await db.commit()
        return cur.lastrowid


async def search_notes(chat_id, fts_query, fallback_words, limit=5):
    """Najpierw FTS5 (po temacie, z odmianami), zapasowo proste LIKE po słowach."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        rows = []
        if fts_query:
            try:
                cur = await db.execute(
                    """SELECT n.id, n.title, n.text, n.created_at
                       FROM notes_fts JOIN notes n ON n.id = notes_fts.rowid
                       WHERE notes_fts MATCH ? AND n.chat_id = ?
                       ORDER BY rank LIMIT ?""",
                    (fts_query, chat_id, limit),
                )
                rows = await cur.fetchall()
            except Exception:
                rows = []
        if not rows and fallback_words:
            cond = " OR ".join(["(title LIKE ? OR text LIKE ? OR tags LIKE ?)"]
                               * len(fallback_words))
            params = []
            for w in fallback_words:
                params += [f"%{w}%", f"%{w}%", f"%{w}%"]
            cur = await db.execute(
                f"""SELECT id, title, text, created_at FROM notes
                    WHERE chat_id = ? AND ({cond})
                    ORDER BY created_at DESC LIMIT ?""",
                (chat_id, *params, limit),
            )
            rows = await cur.fetchall()
        return rows


async def recent_notes(chat_id, limit=5):
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            """SELECT id, title, text, created_at FROM notes
               WHERE chat_id = ? ORDER BY created_at DESC LIMIT ?""",
            (chat_id, limit),
        )
        return await cur.fetchall()


# ----------------------------- ograne tematy (trendy) -----------------------------

async def acquire_trend_generation_claim(operation, chat_id, scope_key,
                                         claim_token, now, lease_until):
    """Atomowo rezerwuje generowanie albo zwraca ``busy`` dla aktywnego lease."""
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        try:
            await db.execute("BEGIN IMMEDIATE")
            cur = await db.execute(
                """SELECT lease_until FROM trend_generation_claims
                   WHERE operation = ? AND chat_id = ? AND scope_key = ?""",
                (operation, chat_id, scope_key),
            )
            row = await cur.fetchone()
            if row is not None and row[0] > now:
                await db.commit()
                return "busy"
            if row is None:
                await db.execute(
                    """INSERT INTO trend_generation_claims
                           (operation, chat_id, scope_key, claim_token,
                            claimed_at, lease_until)
                       VALUES (?, ?, ?, ?, ?, ?)""",
                    (operation, chat_id, scope_key, claim_token, now, lease_until),
                )
            else:
                await db.execute(
                    """UPDATE trend_generation_claims
                       SET claim_token = ?, claimed_at = ?, lease_until = ?
                       WHERE operation = ? AND chat_id = ? AND scope_key = ?""",
                    (claim_token, now, lease_until, operation, chat_id, scope_key),
                )
            await db.commit()
            return "acquired"
        except BaseException:
            await db.rollback()
            raise


async def release_trend_generation_claim(operation, chat_id, scope_key,
                                         claim_token):
    """Zwalnia wyłącznie claim nadal należący do podanego tokenu."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            """DELETE FROM trend_generation_claims
               WHERE operation = ? AND chat_id = ? AND scope_key = ?
                 AND claim_token = ?""",
            (operation, chat_id, scope_key, claim_token),
        )
        await db.commit()
        return cur.rowcount == 1


async def complete_propose_generation(chat_id, claim_token, topics,
                                      expected_version, now):
    """Atomowo sprawdza fencing, zapisuje pending przez CAS i zwalnia claim."""
    payload = json.dumps(topics, ensure_ascii=False)
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        try:
            await db.execute("BEGIN IMMEDIATE")
            cur = await db.execute(
                """SELECT lease_until FROM trend_generation_claims
                   WHERE operation = 'propose' AND chat_id = ? AND scope_key = ''
                     AND claim_token = ?""",
                (chat_id, claim_token),
            )
            claim = await cur.fetchone()
            if claim is None or claim[0] <= now:
                await db.commit()
                return "lost_claim"

            if expected_version == 0:
                cur = await db.execute(
                    """INSERT INTO pending_topics
                           (chat_id, topics_json, created_at, version)
                       VALUES (?, ?, ?, 1)
                       ON CONFLICT(chat_id) DO NOTHING""",
                    (chat_id, payload, now),
                )
            else:
                cur = await db.execute(
                    """UPDATE pending_topics
                       SET topics_json = ?, created_at = ?, version = version + 1
                       WHERE chat_id = ? AND version = ?""",
                    (payload, now, chat_id, expected_version),
                )
            if cur.rowcount != 1:
                await db.execute(
                    """DELETE FROM trend_generation_claims
                       WHERE operation = 'propose' AND chat_id = ? AND scope_key = ''
                         AND claim_token = ?""",
                    (chat_id, claim_token),
                )
                await db.commit()
                return "conflict"

            cur = await db.execute(
                """DELETE FROM trend_generation_claims
                   WHERE operation = 'propose' AND chat_id = ? AND scope_key = ''
                     AND claim_token = ?""",
                (chat_id, claim_token),
            )
            if cur.rowcount != 1:
                raise RuntimeError("Utracono claim podczas zapisu listy tematów")
            await db.commit()
            return "saved"
        except BaseException:
            await db.rollback()
            raise


async def complete_write_generation(chat_id, topic_key, title, claim_token, now):
    """Atomowo sprawdza fencing, zapisuje covered i zwalnia claim generowania."""
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        try:
            await db.execute("BEGIN IMMEDIATE")
            cur = await db.execute(
                """SELECT lease_until FROM trend_generation_claims
                   WHERE operation = 'write' AND chat_id = ? AND scope_key = ?
                     AND claim_token = ?""",
                (chat_id, topic_key, claim_token),
            )
            claim = await cur.fetchone()
            if claim is None or claim[0] <= now:
                await db.commit()
                return "lost_claim"

            cur = await db.execute(
                """SELECT 1 FROM covered_topics
                   WHERE chat_id = ? AND topic_key = ? LIMIT 1""",
                (chat_id, topic_key),
            )
            if await cur.fetchone() is None:
                await db.execute(
                    """INSERT INTO covered_topics
                           (chat_id, topic_key, title, created_at)
                       VALUES (?, ?, ?, ?)""",
                    (chat_id, topic_key, title, now),
                )

            cur = await db.execute(
                """DELETE FROM trend_generation_claims
                   WHERE operation = 'write' AND chat_id = ? AND scope_key = ?
                     AND claim_token = ?""",
                (chat_id, topic_key, claim_token),
            )
            if cur.rowcount != 1:
                raise RuntimeError("Utracono claim podczas zapisu wykorzystanego tematu")
            await db.commit()
            return "accepted"
        except BaseException:
            await db.rollback()
            raise


async def get_pending_topics_with_version(chat_id):
    """Zwraca {'topics': [...], 'version': N} albo None, gdy rekordu nie ma."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            "SELECT topics_json, version FROM pending_topics WHERE chat_id = ?",
            (chat_id,),
        )
        row = await cur.fetchone()
    if not row:
        return None
    return {"topics": json.loads(row[0]), "version": row[1]}


async def get_pending_topics(chat_id):
    """Zwraca listę ostatnio zaproponowanych tematów (lista dictów) albo []."""
    state = await get_pending_topics_with_version(chat_id)
    return state["topics"] if state else []


async def recent_covered_topics(chat_id, days=30):
    cutoff = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            """SELECT topic_key, title FROM covered_topics
               WHERE chat_id = ? AND created_at >= ?
               ORDER BY created_at DESC LIMIT 50""",
            (chat_id, cutoff),
        )
        return await cur.fetchall()


# ============================================================
# FAKTURY (4b) — zapis, dedup, odczyt niezapłaconych, odhaczanie
# ============================================================

_INVOICE_TOZSAMOSC_SELECT = """
    SELECT id, subject, status, amount, currency, due_date, doc_number,
           seen_count, reminder_task_id, identity_key, supplier_name, buyer_name,
           description, payment_evidence, archive_path, supplier_vat_id, issued_date,
           from_addr
    FROM invoices
"""

_DEFAULT_CONTENT_HASH_LOOKUP = object()


def _wiersz_tozsamosci(r):
    """Wiersz faktury w postaci, której używa dedup w skanerze."""
    if not r:
        return None
    return {"id": r[0], "subject": r[1], "status": r[2], "amount": r[3],
            "currency": r[4], "due_date": r[5], "doc_number": r[6],
            "seen_count": r[7], "reminder_task_id": r[8], "identity_key": r[9],
            "supplier_name": r[10], "buyer_name": r[11], "description": r[12],
            "payment_evidence": r[13], "archive_path": r[14],
            "supplier_vat_id": r[15], "issued_date": r[16],
            "from_addr": r[17]}


async def find_invoice_by_identity(identity_key):
    """Faktura o tej tożsamości DOKUMENTU albo None.

    To jest właściwy dedup: ten sam dokument, obojętnie którą drogą przyszedł
    (oryginał, przesłanie dalej, kopia do księgowego), ma trafić w ten sam wiersz."""
    if not identity_key:
        return None
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            _INVOICE_TOZSAMOSC_SELECT + """WHERE identity_key = ?
               ORDER BY id LIMIT 1""", (identity_key,))
        r = await cur.fetchone()
    return _wiersz_tozsamosci(r)


async def find_invoice_by_content_hash(content_hash):
    """Faktura o tym samym ODCISKU TREŚCI dokumentu albo None.

    Warstwa dedupu niezależna od modelu: pdfplumber czyta PDF deterministycznie,
    więc ten sam dokument daje ten sam odcisk niezależnie od tego, co model
    wypisze w polach tekstowych."""
    if not content_hash:
        return None
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            _INVOICE_TOZSAMOSC_SELECT + """WHERE content_hash = ?
               ORDER BY id LIMIT 1""", (content_hash,))
        r = await cur.fetchone()
    return _wiersz_tozsamosci(r)


async def find_invoices_by_number(numer_klucz):
    """Wiersze o TYM SAMYM numerze dokumentu (klucze w formacie v2).

    Do wykrywania możliwej KOREKTY: ten sam numer, inna kwota. Szuka po prefiksie
    klucza tożsamości (jest na nim indeks), więc nie przegląda całej tabeli.
    numer_klucz to gotowy prefiks „v2:nr:<numer>” zbudowany przez skaner —
    baza nie normalizuje niczego sama."""
    if not numer_klucz:
        return []
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            _INVOICE_TOZSAMOSC_SELECT + """WHERE identity_key = ?
                  OR identity_key LIKE ?
               ORDER BY id""", (numer_klucz, numer_klucz + "|%"))
        rows = await cur.fetchall()
    return [_wiersz_tozsamosci(r) for r in rows]


_INVOICE_IDENTIFICATION_FIELDS = (
    "supplier_name",
    "buyer_name",
    "description",
    "payment_evidence",
    "archive_path",
    "supplier_vat_id",
    "issued_date",
    "receipt_file",
)


def _invoice_field_present(value):
    return value is not None and str(value).strip() != ""


def _invoice_field_normalized(value):
    return " ".join(str(value).strip().split()).casefold()


async def _reconcile_invoice_identification(db, invoice_id, current, incoming,
                                            replace_payment_evidence=False):
    """Konserwatywnie uzupełnia identyfikację istniejącej faktury.

    Istniejącej niepustej wartości nie nadpisujemy inną odpowiedzią modelu. Jedyny
    wyjątek stanowi silniejszy dowód płatności towarzyszący legalnej zmianie statusu.
    Caller utrzymuje transakcję.
    """
    updates = {}
    for field in _INVOICE_IDENTIFICATION_FIELDS:
        new_value = incoming.get(field)
        if not _invoice_field_present(new_value):
            continue
        old_value = current.get(field)
        if (field == "payment_evidence" and replace_payment_evidence
                and (not _invoice_field_present(old_value)
                     or _invoice_field_normalized(old_value)
                     != _invoice_field_normalized(new_value))):
            updates[field] = new_value
        elif not _invoice_field_present(old_value):
            updates[field] = new_value
        elif _invoice_field_normalized(old_value) == _invoice_field_normalized(new_value):
            continue

    if updates:
        assignments = ", ".join(f"{field} = ?" for field in updates)
        await db.execute(
            f"UPDATE invoices SET {assignments} WHERE id = ?",
            (*updates.values(), invoice_id),
        )


async def get_or_create_invoice(account, gmail_msg_id, from_addr=None, subject=None,
                                amount=None, currency=None, due_date=None,
                                archived=0, reminder_task_id=None,
                                status='do_zaplaty', doc_number=None,
                                identity_key=None, source_file=None,
                                content_hash=None,
                                supplier_name=None, buyer_name=None,
                                description=None, payment_evidence=None,
                                archive_path=None, supplier_vat_id=None,
                                issued_date=None, review_reason=None,
                                lookup_content_hash=_DEFAULT_CONTENT_HASH_LOOKUP,
                                receipt_file=None):
    """Atomowo znajduje dokument albo dopisuje nową fakturę.

    ``lookup_content_hash`` jest odciskiem używanym do deduplikacji. Zwykle jest
    równy ``content_hash``; skaner może go pominąć dla rozpoznanej korekty kwoty,
    zachowując dotychczasową semantykę korekt. Zwraca ``(invoice_id, created)``.
    """
    baza = gmail_msg_id
    now = datetime.now(timezone.utc).isoformat()
    if lookup_content_hash is _DEFAULT_CONTENT_HASH_LOOKUP:
        lookup_content_hash = content_hash
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        try:
            await db.execute("BEGIN IMMEDIATE")

            row = None
            if lookup_content_hash:
                cur = await db.execute(
                    "SELECT id FROM invoices WHERE content_hash = ? ORDER BY id LIMIT 1",
                    (lookup_content_hash,),
                )
                row = await cur.fetchone()
            if row is None and identity_key:
                cur = await db.execute(
                    "SELECT id FROM invoices WHERE identity_key = ? ORDER BY id LIMIT 1",
                    (identity_key,),
                )
                row = await cur.fetchone()
            if row is not None:
                cur = await db.execute(
                    """SELECT status, supplier_name, buyer_name, description,
                              payment_evidence, archive_path, supplier_vat_id,
                              issued_date, receipt_file
                       FROM invoices WHERE id = ?""", (row[0],))
                current = await cur.fetchone()
                current_status = current[0] if current else None
                target_status = None
                if (status == "zaplacone"
                        and current_status in ("do_zaplaty", "needs_review")):
                    target_status = "zaplacone"
                elif (status == "do_zaplaty"
                      and current_status == "needs_review"):
                    target_status = "do_zaplaty"
                if target_status is not None:
                    await _apply_invoice_status_transition(
                        db, row[0], target_status)
                current_fields = dict(zip(
                    _INVOICE_IDENTIFICATION_FIELDS, current[1:] if current else ()))
                incoming_fields = {
                    "supplier_name": supplier_name,
                    "buyer_name": buyer_name,
                    "description": description,
                    "payment_evidence": payment_evidence,
                    "archive_path": archive_path,
                    "supplier_vat_id": supplier_vat_id,
                    "issued_date": issued_date,
                    "receipt_file": receipt_file,
                }
                await _reconcile_invoice_identification(
                    db, row[0], current_fields, incoming_fields,
                    replace_payment_evidence=target_status is not None,
                )
                await db.commit()
                return row[0], False

            for n in range(0, 50):
                kandydat = baza if n == 0 else f"{baza}#{n}"
                cur = await db.execute(
                    "SELECT 1 FROM invoices WHERE gmail_msg_id = ? LIMIT 1",
                    (kandydat,),
                )
                if await cur.fetchone() is not None:
                    continue
                cur = await db.execute(
                    """INSERT INTO invoices
                       (account, gmail_msg_id, gmail_msg_base, from_addr, subject,
                        amount, currency, due_date, status, archived,
                       reminder_task_id, created_at, doc_number, identity_key,
                        source_file, seen_count, last_seen_at, content_hash,
                        supplier_name, buyer_name, description, payment_evidence,
                        archive_path, supplier_vat_id, issued_date, review_reason,
                        receipt_file)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, NULL, ?,
                                ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (account, kandydat, baza, from_addr, subject, amount, currency,
                     due_date, status, archived, reminder_task_id, now, doc_number,
                     identity_key, source_file, content_hash, supplier_name,
                     buyer_name, description, payment_evidence, archive_path,
                     supplier_vat_id, issued_date, review_reason, receipt_file),
                )
                await db.commit()
                return cur.lastrowid, True

            raise RuntimeError("Brak wolnego identyfikatora faktury dla wiadomości")
        except Exception:
            await db.rollback()
            raise


async def record_invoice_occurrence(account, gmail_msg_id, invoice_id,
                                    claim_token):
    """Atomowo rejestruje jedno wystąpienie faktury w konkretnym mailu."""
    now = datetime.now(timezone.utc).isoformat()
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        try:
            await db.execute("BEGIN IMMEDIATE")
            cur = await db.execute(
                """SELECT 1 FROM invoice_email_claims
                   WHERE account = ? AND gmail_msg_id = ? AND claim_token = ?""",
                (account, gmail_msg_id, claim_token),
            )
            if await cur.fetchone() is None:
                await db.commit()
                return "lost"

            cur = await db.execute(
                """INSERT INTO invoice_email_occurrences
                       (account, gmail_msg_id, invoice_id, created_at)
                   VALUES (?, ?, ?, ?)
                   ON CONFLICT(account, gmail_msg_id, invoice_id) DO NOTHING""",
                (account, gmail_msg_id, invoice_id, now),
            )
            if cur.rowcount != 1:
                await db.commit()
                return "already_recorded"

            cur = await db.execute(
                """UPDATE invoices
                   SET seen_count = COALESCE(seen_count, 0) + 1,
                       last_seen_at = ?
                   WHERE id = ?""",
                (now, invoice_id),
            )
            if cur.rowcount != 1:
                raise RuntimeError(f"Nie istnieje faktura #{invoice_id}")

            await db.commit()
            return "recorded"
        except Exception:
            await db.rollback()
            raise


async def get_invoice_identity_row(invoice_id):
    """Zwraca dane faktury używane przez skaner po atomowym get-or-create."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            _INVOICE_TOZSAMOSC_SELECT + "WHERE id = ?", (invoice_id,))
        return _wiersz_tozsamosci(await cur.fetchone())


async def ensure_invoice_reminder(invoice_id, chat_id, raw_text, type_, content,
                                  due_at, category, priority,
                                  repeat_minutes=None, recur=None):
    """Atomowo zapewnia fakturze jedno istniejące przypomnienie."""
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        try:
            await db.execute("BEGIN IMMEDIATE")
            cur = await db.execute(
                """SELECT i.reminder_task_id, t.id, t.status, t.type,
                          (SELECT COUNT(*) FROM invoices other
                           WHERE other.reminder_task_id = i.reminder_task_id)
                   FROM invoices i
                   LEFT JOIN tasks t ON t.id = i.reminder_task_id
                   WHERE i.id = ?""",
                (invoice_id,),
            )
            row = await cur.fetchone()
            if row is None:
                raise ValueError(f"Nie istnieje faktura #{invoice_id}")
            if (row[0] is not None and row[1] is not None
                    and row[2] == 'todo' and row[3] == 'reminder'
                    and row[4] == 1):
                await db.commit()
                return row[0]

            cur = await db.execute(
                """INSERT INTO tasks
                       (chat_id, raw_text, type, content, due_at, category,
                        priority, status, repeat_minutes, recur, created_at)
                   VALUES (?, ?, 'reminder', ?, ?, ?, ?, 'todo', ?, ?, ?)""",
                (chat_id, raw_text, content, due_at, category, priority,
                 repeat_minutes, recur,
                 datetime.now(timezone.utc).isoformat()),
            )
            task_id = cur.lastrowid

            await db.execute(
                "UPDATE invoices SET reminder_task_id = ? WHERE id = ?",
                (task_id, invoice_id),
            )
            await db.commit()
            return task_id
        except Exception:
            await db.rollback()
            raise


async def set_invoice_archived(invoice_id, archived=1):
    """Oznacza, że faktura została przesłana na skrzynkę-archiwum."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        await db.execute(
            "UPDATE invoices SET archived = ? WHERE id = ?", (archived, invoice_id))
        await db.commit()


_INVOICE_POLA = """SELECT id, account, from_addr, subject, amount, currency, due_date,
                          reminder_task_id, supplier_name, doc_number, status,
                          description, buyer_name, payment_evidence, archive_path,
                          supplier_vat_id, issued_date, review_reason,
                          poprzedni_status
                   FROM invoices"""


def _invoice_wiersze(rows):
    return [
        {"id": r[0], "account": r[1], "from_addr": r[2], "subject": r[3],
         "amount": r[4], "currency": r[5], "due_date": r[6],
         "reminder_task_id": r[7], "supplier_name": r[8], "doc_number": r[9],
         "status": r[10], "description": r[11], "buyer_name": r[12],
         "payment_evidence": r[13], "archive_path": r[14],
         "supplier_vat_id": r[15], "issued_date": r[16],
         "review_reason": r[17], "poprzedni_status": r[18]}
        for r in rows
    ]


async def get_unpaid_invoices():
    """Lista niezapłaconych faktur (status='do_zaplaty'), najstarsze terminy pierwsze."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            _INVOICE_POLA + """ WHERE status = 'do_zaplaty'
               ORDER BY (due_date IS NULL), due_date ASC""")
        rows = await cur.fetchall()
    return _invoice_wiersze(rows)


async def get_review_invoices():
    """Faktury wymagające weryfikacji; celowo oddzielone od zobowiązań do zapłaty."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            _INVOICE_POLA + """ WHERE status = 'needs_review'
               ORDER BY (due_date IS NULL), due_date ASC, id ASC""")
        rows = await cur.fetchall()
    return _invoice_wiersze(rows)


# Numer faktury w zapytaniu. Narzędzie samo prosi o „#7”, a model — jak pokazał
# incydent 27.07 22:30 — podaje „#7 New Invoice Created”. Obie formy muszą trafiać
# w id, bo LIKE '%#7 New Invoice Created%' nie pasuje do tematu „New Invoice Created”
# i przy dwóch fakturach o tym samym temacie robił się deadlock bez wyjścia.
_FAKTURA_SAM_NUMER = re.compile(r"^\s*#?(\d+)\s*$")
_FAKTURA_PREFIKS   = re.compile(r"^\s*#(\d+)\b\s*")

# Numer dokumentu bywa nienumeryczny („INV3096892”, „6YBWFSVA-0013”) i ma
# ZNACZĄCE wiodące zera („00060” to nie 60), więc do porównania z doc_number
# idzie SUROWY napis, nigdy int.
_DOC_TOKEN = re.compile(r"^[0-9A-Za-z][0-9A-Za-z/_.\-]*$")

# Znaki, które użytkownik dokleja do numeru („#9.”, „(00060)”, „»00060«”).
_ZNAKI_OBOK_NUMERU = ".,;:!?()[]„”«»\"'"


def _referencje_numeru(query):
    """Rozpoznaje numer, KTÓRY WIDZI UŻYTKOWNIK (zadanie 24h).

    Zwraca ``(ident, tokeny, jawne)``:
    - ``ident`` — liczba do szukania po ``invoices.id`` oraz
      ``invoices.reminder_task_id``. Dla „00060” jest None: wiodące zero znaczy
      numer dokumentu, a nie numer wiersza, więc ``int("00060")=60`` trafiłoby
      w zupełnie obcą fakturę.
    - ``tokeny`` — surowe napisy do porównania z ``doc_number`` (wiodące zera
      zachowane). Bierzemy wyłącznie to, co użytkownik podał JAKO numer: całe
      jednowyrazowe zapytanie albo wyraz z prefiksem „#”. Bez tego zawężenia
      „Buz 17” stałoby się numerem 17 i straciłoby szukanie po temacie.
    - ``jawne`` — True dla formy „#N”; wtedy nie ma odwrotu do LIKE (zasada z 27.07).
    """
    q = (query or "").strip()
    if not q:
        return None, [], False
    m = _FAKTURA_SAM_NUMER.match(q) or _FAKTURA_PREFIKS.match(q)
    cyfry = m.group(1) if m else None
    ident = None
    if cyfry is not None and (cyfry == "0" or not cyfry.startswith("0")):
        ident = int(cyfry)
    slowa = q.split()
    tokeny = []
    for slowo in slowa:
        if not (slowo.startswith("#") or len(slowa) == 1):
            continue
        czysty = slowo.lstrip("#").strip(_ZNAKI_OBOK_NUMERU)
        if (czysty and any(z.isdigit() for z in czysty)
                and _DOC_TOKEN.match(czysty) and czysty not in tokeny):
            tokeny.append(czysty)
    # 27e(6): goła liczba („305”, „00060”, „0006”) jest tak samo jawna jak „#305” —
    # bez pełnego trafienia po id / doc_number / reminder_task_id NIE ma odwrotu
    # do LIKE (fragment „305” złapałby obcą fakturę). LIKE zostaje wyłącznie dla
    # zapytań, które nie są samym numerem („Buz 17”, „#7 New Invoice Created”).
    return ident, tokeny, bool(m) and (q.startswith("#")
                                       or bool(_FAKTURA_SAM_NUMER.match(q)))


def _numer_faktury(query):
    """id z zapytania („#7”, „7”, „#7 New Invoice Created”) albo None."""
    return _referencje_numeru(query)[0]


_FAKTURA_LIKE = ("(from_addr LIKE ? OR subject LIKE ? OR doc_number LIKE ? "
                 "OR supplier_name LIKE ?)")


def _like_fragment(query):
    return f"%{_FAKTURA_PREFIKS.sub('', query or '')}%"


async def _faktury_where(db, where, params):
    cur = await db.execute(_INVOICE_POLA + " WHERE " + where, params)
    return _invoice_wiersze(await cur.fetchall())


async def _faktury_po_numerze(db, filtr, ident, tokeny):
    """Kolejno: ``invoices.id`` → ``doc_number`` → ``tasks.id``
    (przez ``invoices.reminder_task_id``).

    Pierwsze trafienie wygrywa. Gdy jedna próba daje kilka wierszy, wracają
    WSZYSTKIE — rozstrzyga użytkownik, narzędzie nie zgaduje."""
    proby = []
    if ident is not None:
        proby.append((f"{filtr} AND id = ?", (ident,)))
    if tokeny:
        marki = ", ".join("?" * len(tokeny))
        proby.append((
            f"{filtr} AND doc_number IS NOT NULL"
            f" AND UPPER(TRIM(doc_number)) IN ({marki})"
            " ORDER BY id ASC",
            tuple(t.upper() for t in tokeny)))
    if ident is not None:
        proby.append((f"{filtr} AND reminder_task_id = ?", (ident,)))
    for where, params in proby:
        rows = await _faktury_where(db, where, params)
        if rows:
            return rows
    return []


# 27i: faktura w weryfikacji (needs_review) też daje się wskazać i zamknąć jako
# zapłacona — inaczej „zapłacone #436” nie miało dokąd trafić (tury #74/#93/#99,
# 01–03.11), a brief pokazywał ją co wieczór. Listy do promptu
# (get_unpaid_invoices, get_review_invoices) zostają rozdzielone bez zmian.
_DO_ZAMKNIECIA = "status IN ('do_zaplaty', 'needs_review')"


async def find_unpaid_invoice(query):
    """Szuka NIEZAPŁACONEJ faktury (do zapłaty albo w weryfikacji — 27i) po
    numerze albo po fragmencie nadawcy/tematu. Zwraca listę dopasowań (dict).

    Numer rozpoznajemy w KAŻDEJ postaci, którą użytkownik widzi w komunikatach:
    id faktury, numer dokumentu i numer przypomnienia (zadanie 24h). Dotąd
    działała tylko pierwsza, więc „zapłacone 00060” — numer, który agent sam
    wypisał w treści zadania — nie trafiało w fakturę nr 00060.

    Jawne „#N” NIE ma odwrotu do szukania po treści: gdy użytkownik wskazał „#7”,
    a #7 jest już zapłacona, wolno odpowiedzieć „nie ma”, ale nie wolno oznaczyć
    #9 o tym samym temacie — to byłaby cicha zła akcja."""
    ident, tokeny, jawne = _referencje_numeru(query)
    async with aiosqlite.connect(config.DB_PATH) as db:
        if ident is not None or tokeny:
            rows = await _faktury_po_numerze(
                db, _DO_ZAMKNIECIA, ident, tokeny)
            if rows or jawne:
                return rows
        return await _faktury_where(
            db,
            _DO_ZAMKNIECIA + " AND " + _FAKTURA_LIKE
            + " ORDER BY (due_date IS NULL), due_date ASC",
            (_like_fragment(query),) * 4)


async def find_invoice_any_status(query):
    """To samo wyszukiwanie, ale BEZ filtra statusu — wyłącznie po to, by odróżnić
    „nie ma takiej faktury” od „ta faktura jest już zapłacona”. Nic nie zmienia."""
    ident, tokeny, jawne = _referencje_numeru(query)
    async with aiosqlite.connect(config.DB_PATH) as db:
        if ident is not None or tokeny:
            rows = await _faktury_po_numerze(db, "1 = 1", ident, tokeny)
            if rows or jawne:
                return rows
        return await _faktury_where(
            db, _FAKTURA_LIKE + " ORDER BY (due_date IS NULL), due_date ASC",
            (_like_fragment(query),) * 4)


async def find_invoice_by_any_number(ref):
    """Faktura wskazana NUMEREM, w dowolnym statusie — bez szukania po treści.

    Używa tego anulowanie błędnego przypomnienia: dostaje numer z listy, więc
    nie ma prawa trafić w cokolwiek po fragmencie tematu. Przyjmuje te same
    trzy postacie numeru co ``find_unpaid_invoice``."""
    ident, tokeny, _jawne = _referencje_numeru(ref)
    if ident is None and not tokeny:
        return []
    async with aiosqlite.connect(config.DB_PATH) as db:
        return await _faktury_po_numerze(db, "1 = 1", ident, tokeny)


async def get_invoice_by_id(invoice_id):
    """Faktura po numerze z listy (#7, #9…). Zwraca dict albo None.
    Kluczowe pole: gmail_msg_id — pozwala otworzyć DOKŁADNIE ten mail,
    bez zgadywania po temacie (kilka maili może mieć identyczny temat)."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            """SELECT id, account, gmail_msg_id, gmail_msg_base, from_addr,
                      subject, amount, currency, due_date, status, supplier_name,
                      doc_number, description, buyer_name, payment_evidence,
                      archive_path, source_file, supplier_vat_id, issued_date,
                      review_reason, receipt_file
               FROM invoices WHERE id = ?""", (invoice_id,))
        r = await cur.fetchone()
    if not r:
        return None
    return {"id": r[0], "account": r[1], "gmail_msg_id": r[2],
            "gmail_msg_base": r[3], "from_addr": r[4], "subject": r[5],
            "amount": r[6], "currency": r[7], "due_date": r[8],
            "status": r[9], "supplier_name": r[10], "doc_number": r[11],
            "description": r[12], "buyer_name": r[13],
            "payment_evidence": r[14], "archive_path": r[15],
            "source_file": r[16], "supplier_vat_id": r[17],
            "issued_date": r[18], "review_reason": r[19],
            "receipt_file": r[20]}


async def get_invoice_by_id_for_chat(chat_id, invoice_id):
    """Potwierdź ownership explicit invoice ID przez linked reminder task.

    Faktura bez reminderu albo z brakującym taskiem nie ma w obecnym schemacie
    wiarygodnego właściciela. Faktura powiązana z innym chatem jest publicznie
    nierozróżnialna od nieistniejącej, żeby nie ujawniać cudzych rekordów.
    """
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            """SELECT i.id, i.reminder_task_id, t.chat_id
               FROM invoices i
               LEFT JOIN tasks t ON t.id = i.reminder_task_id
               WHERE i.id = ?""",
            (invoice_id,),
        )
        row = await cur.fetchone()
    if row is None:
        return {"status": "not_found", "invoice_id": None}
    if row[1] is None or row[2] is None:
        return {"status": "ownership_unknown", "invoice_id": None}
    if row[2] != chat_id:
        return {"status": "not_found", "invoice_id": None}
    return {"status": "found", "invoice_id": row[0]}


async def _apply_invoice_status_transition(db, invoice_id, target_status):
    """Zmień status faktury i, dla stanów końcowych, domknij reminder.

    Caller utrzymuje transakcję. Ten wspólny rdzeń obsługuje ręczne oznaczenie
    zapłaty, korektę błędnego reminderu i bezpieczną reconciliation skanera.
    """
    cur = await db.execute(
        "SELECT status, reminder_task_id FROM invoices WHERE id = ?",
        (invoice_id,),
    )
    row = await cur.fetchone()
    if row is None:
        return None

    old_status, reminder_task_id = row
    if old_status != target_status:
        await db.execute(
            "UPDATE invoices SET status = ?, poprzedni_status = ? WHERE id = ?",
            (target_status, old_status, invoice_id),
        )

    if target_status not in ("zaplacone", "not_payable"):
        reminder = "unchanged"
    elif reminder_task_id is None:
        reminder = "none"
    else:
        cur = await db.execute(
            "SELECT status FROM tasks WHERE id = ?", (reminder_task_id,))
        task = await cur.fetchone()
        if task is None:
            reminder = "missing"
        elif task[0] == "todo":
            await db.execute(
                "UPDATE tasks SET status = 'done', done_at = ? WHERE id = ?",
                (datetime.now(timezone.utc).isoformat(), reminder_task_id),
            )
            reminder = "closed"
        else:
            reminder = "already_done"

    return {
        "old_status": old_status,
        "new_status": target_status,
        "changed": old_status != target_status,
        "reminder": reminder,
        "reminder_task_id": reminder_task_id,
    }


async def mark_invoice_paid_and_close_reminder(invoice_id):
    """Atomowo oznacza fakturę jako zapłaconą i zamyka jej reminder.

    Nie używa ``mark_done``: zapłata jest końcowa, więc nawet historyczny reminder
    z ``recur`` nie może utworzyć kolejnego wystąpienia.
    """
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        try:
            await db.execute("BEGIN IMMEDIATE")
            result = await _apply_invoice_status_transition(
                db, invoice_id, "zaplacone")
            if result is None:
                await db.rollback()
                return {
                    "status": "not_found",
                    "reminder": "none",
                    "reminder_task_id": None,
                }
            await db.commit()
            return {
                "status": ("already_paid" if result["old_status"] == "zaplacone"
                           else "paid_now"),
                "reminder": result["reminder"],
                "reminder_task_id": result["reminder_task_id"],
            }
        except Exception:
            await db.rollback()
            raise


async def invalidate_invoice_reminder(invoice_id):
    """Atomowo oznacza fakturę jako niebędącą należnością i zamyka reminder."""
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        try:
            await db.execute("BEGIN IMMEDIATE")
            result = await _apply_invoice_status_transition(
                db, invoice_id, "not_payable")
            if result is None:
                await db.rollback()
                return {
                    "status": "not_found",
                    "reminder": "none",
                    "reminder_task_id": None,
                }
            await db.commit()
            return {
                "status": ("already_invalidated"
                           if result["old_status"] == "not_payable"
                           else "invalidated_now"),
                "reminder": result["reminder"],
                "reminder_task_id": result["reminder_task_id"],
            }
        except Exception:
            await db.rollback()
            raise


async def zmien_status_faktury(invoice_id, z_statusu, na_status):
    """28a: zmiana statusu potwierdzona przez użytkownika („tak, nie do zapłaty”,
    „tak, cofnij”, „nie do zapłaty #N”). Wykonuje się TYLKO, gdy faktura nadal ma
    status, o który pytano — inaczej potwierdzenie sprzed zmiany nadpisałoby
    nowszy stan. Zwraca None (brak faktury) albo wynik przejścia z ``changed``."""
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        try:
            await db.execute("BEGIN IMMEDIATE")
            cur = await db.execute(
                "SELECT status FROM invoices WHERE id = ?", (invoice_id,))
            row = await cur.fetchone()
            if row is None or row[0] != z_statusu:
                await db.rollback()
                return None if row is None else {
                    "changed": False, "old_status": row[0], "new_status": row[0]}
            result = await _apply_invoice_status_transition(db, invoice_id, na_status)
            await db.commit()
            return result
        except Exception:
            await db.rollback()
            raise


# --- JEDEN NUMER DLA FAKTURY -------------------------------------------------
# Faktura żyje w dwóch tabelach: rekord w `invoices` i przypomnienie w `tasks`,
# spięte przez invoices.reminder_task_id. Do 17.08 użytkownik widział OBA numery:
# „co mam dzisiaj” pokazywało #299/#266/#268 (tasks.id), a „niezapłacone faktury”
# #255/#178/#180 (invoices.id) — dla tych samych czterech faktur. Poniższe funkcje
# to jedyne źródło zamiany numerów; SAM ODCZYT, schemat bez zmian.

async def get_invoice_task_map():
    """{reminder_task_id: invoice_id} dla wszystkich faktur z przypomnieniem.
    Bez filtra statusu — numer zadania nie ma prawa wypłynąć także w historii
    („zrobione dziś”), gdzie faktura jest już zapłacona."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            "SELECT reminder_task_id, id FROM invoices WHERE reminder_task_id IS NOT NULL")
        return {r[0]: r[1] for r in await cur.fetchall()}


async def get_invoice_id_for_task(task_id):
    """Numer faktury powiązanej z zadaniem albo None (gdy to zwykłe zadanie)."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            "SELECT id FROM invoices WHERE reminder_task_id = ?", (task_id,))
        r = await cur.fetchone()
    return r[0] if r else None


async def get_invoice_by_task(task_id):
    """Faktura powiązana z zadaniem albo None."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            """SELECT id, subject, status, supplier_name, doc_number, description
               FROM invoices WHERE reminder_task_id = ?""",
            (task_id,))
        r = await cur.fetchone()
    return ({"id": r[0], "subject": r[1], "status": r[2],
             "supplier_name": r[3], "doc_number": r[4], "description": r[5]}
            if r else None)


async def get_unpaid_invoice_by_id(invoice_id, z_weryfikacja=False):
    """Niezapłacona faktura po numerze albo None. ``z_weryfikacja`` (27i, tylko
    odhaczanie) dopuszcza też needs_review; przełożenie i edycja zostają na
    „do zapłaty”, bo faktura w weryfikacji zwykle nie ma przypomnienia.
    Status i powód wracają, żeby komunikat zamknięcia je podał."""
    filtr = _DO_ZAMKNIECIA if z_weryfikacja else "status = 'do_zaplaty'"
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            f"""SELECT id, subject, reminder_task_id, supplier_name, doc_number,
                      description, status, review_reason
               FROM invoices
               WHERE id = ? AND {filtr}""", (invoice_id,))
        r = await cur.fetchone()
    return ({"id": r[0], "subject": r[1], "reminder_task_id": r[2],
             "supplier_name": r[3], "doc_number": r[4], "description": r[5],
             "status": r[6], "review_reason": r[7]}
            if r else None)


async def get_open_task(chat_id, task_id):
    """Otwarte zadanie/przypomnienie po numerze (jak COLS) albo None.
    Służy wyłącznie do wykrycia kolizji „#N to faktura czy zadanie”."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            f"""SELECT {COLS} FROM tasks
                WHERE id = ? AND chat_id = ? AND status = 'todo'
                  AND type IN ('task', 'reminder')""",
            (task_id, chat_id),
        )
        return await cur.fetchone()


async def get_invoice_open_tasks(chat_id):
    """Otwarte zadania przypięte do NIEZAPŁACONYCH faktur (kolumny jak COLS).
    Potrzebne, by faktura z terminem w przyszłości nie znikała z „co mam dzisiaj”:
    get_today_tasks tnie po `due_at <= koniec dnia`, więc termin 30.09 wypadał
    z widoku aż do dnia przypomnienia."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            f"""SELECT {COLS} FROM tasks
                WHERE chat_id = ? AND status = 'todo'
                  AND type IN ('task', 'reminder')
                  AND id IN (SELECT reminder_task_id FROM invoices
                             WHERE status = 'do_zaplaty'
                               AND reminder_task_id IS NOT NULL)
                ORDER BY (due_at IS NULL), due_at""",
            (chat_id,),
        )
        return await cur.fetchall()


async def invoice_email_processed(account, gmail_msg_id) -> bool:
    """True wyłącznie po pełnym zakończeniu obsługi tego maila na tym koncie."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            """SELECT 1 FROM processed_invoice_emails
               WHERE account = ? AND gmail_msg_id = ? LIMIT 1""",
            (account, gmail_msg_id),
        )
        return await cur.fetchone() is not None


async def claim_invoice_email(account, gmail_msg_id, claim_token, now, lease_until):
    """Atomowo zdobywa lub przejmuje wygasły claim pojedynczego maila."""
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        try:
            await db.execute("BEGIN IMMEDIATE")
            cur = await db.execute(
                """SELECT 1 FROM processed_invoice_emails
                   WHERE account = ? AND gmail_msg_id = ? LIMIT 1""",
                (account, gmail_msg_id),
            )
            if await cur.fetchone() is not None:
                await db.commit()
                return "already_processed"

            cur = await db.execute(
                """SELECT lease_until FROM invoice_email_claims
                   WHERE account = ? AND gmail_msg_id = ?""",
                (account, gmail_msg_id),
            )
            row = await cur.fetchone()
            if row is not None and row[0] > now:
                await db.commit()
                return "busy"

            if row is None:
                await db.execute(
                    """INSERT INTO invoice_email_claims
                           (account, gmail_msg_id, claim_token, claimed_at, lease_until)
                       VALUES (?, ?, ?, ?, ?)""",
                    (account, gmail_msg_id, claim_token, now, lease_until),
                )
            else:
                await db.execute(
                    """UPDATE invoice_email_claims
                       SET claim_token = ?, claimed_at = ?, lease_until = ?
                       WHERE account = ? AND gmail_msg_id = ?""",
                    (claim_token, now, lease_until, account, gmail_msg_id),
                )
            await db.commit()
            return "acquired"
        except Exception:
            await db.rollback()
            raise


async def renew_invoice_email_claim(account, gmail_msg_id, claim_token,
                                    new_lease_until) -> bool:
    """Przedłuża lease wyłącznie aktualnemu właścicielowi claimu."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            """UPDATE invoice_email_claims
               SET lease_until = ?
               WHERE account = ? AND gmail_msg_id = ? AND claim_token = ?""",
            (new_lease_until, account, gmail_msg_id, claim_token),
        )
        await db.commit()
        return cur.rowcount == 1


async def release_invoice_email_claim(account, gmail_msg_id, claim_token) -> bool:
    """Usuwa claim tylko wtedy, gdy token nadal należy do callera."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            """DELETE FROM invoice_email_claims
               WHERE account = ? AND gmail_msg_id = ? AND claim_token = ?""",
            (account, gmail_msg_id, claim_token),
        )
        await db.commit()
        return cur.rowcount == 1


async def complete_invoice_email_claim(account, gmail_msg_id, claim_token,
                                       status='nie_faktura'):
    """Atomowo zapisuje terminalny marker i usuwa należący do callera claim."""
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        try:
            await db.execute("BEGIN IMMEDIATE")
            cur = await db.execute(
                """SELECT 1 FROM invoice_email_claims
                   WHERE account = ? AND gmail_msg_id = ? AND claim_token = ?""",
                (account, gmail_msg_id, claim_token),
            )
            if await cur.fetchone() is None:
                await db.commit()
                return "lost"

            await db.execute(
                """INSERT INTO processed_invoice_emails
                       (account, gmail_msg_id, status, processed_at)
                   VALUES (?, ?, ?, ?)
                   ON CONFLICT(account, gmail_msg_id) DO UPDATE SET
                       status = excluded.status,
                       processed_at = excluded.processed_at""",
                (account, gmail_msg_id, status,
                 datetime.now(timezone.utc).isoformat()),
            )
            cur = await db.execute(
                """DELETE FROM invoice_email_claims
                   WHERE account = ? AND gmail_msg_id = ? AND claim_token = ?""",
                (account, gmail_msg_id, claim_token),
            )
            if cur.rowcount != 1:
                raise RuntimeError("Utracono claim podczas kończenia maila")
            await db.commit()
            return "completed"
        except Exception:
            await db.rollback()
            raise


# ============================================================
# KLIENCI (etap 5) — klienci + zamówienia (relacja 1:wiele)
# ============================================================

async def find_client_by_email(email):
    """Zwraca klienta (dict) po e-mailu lub None. Rozpoznanie klienta po e-mailu."""
    if not email:
        return None
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            """SELECT id, imie, email, telefon, adres, postcode, kraj,
                      nazwa_firmy, nip_vat, notatki, created_at, updated_at
               FROM clients WHERE email = ?""", (email,))
        r = await cur.fetchone()
    if not r:
        return None
    keys = ["id", "imie", "email", "telefon", "adres", "postcode", "kraj",
            "nazwa_firmy", "nip_vat", "notatki", "created_at", "updated_at"]
    return dict(zip(keys, r))


async def add_client(imie=None, email=None, telefon=None, adres=None,
                     postcode=None, kraj=None, nazwa_firmy=None, nip_vat=None,
                     notatki=None):
    """Tworzy klienta. Zwraca id nowego wiersza, albo None gdy e-mail już istnieje
    (UNIQUE). Dane fakturowe (telefon/adres/nip) mogą być puste na etapie oferty."""
    now = datetime.now(timezone.utc).isoformat()
    async with aiosqlite.connect(config.DB_PATH) as db:
        try:
            cur = await db.execute(
                """INSERT INTO clients
                   (imie, email, telefon, adres, postcode, kraj,
                    nazwa_firmy, nip_vat, notatki, created_at, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (imie, email, telefon, adres, postcode, kraj,
                 nazwa_firmy, nip_vat, notatki, now, now),
            )
            await db.commit()
            return cur.lastrowid
        except aiosqlite.IntegrityError:
            return None  # e-mail już istnieje


async def update_client(client_id, **fields):
    """Uzupełnia dane klienta (np. telefon/adres/nip przy akceptacji oferty).
    Aktualizuje tylko przekazane pola. Zwraca True/False."""
    allowed = {"imie", "email", "telefon", "adres", "postcode", "kraj",
               "nazwa_firmy", "nip_vat", "notatki"}
    sets, vals = [], []
    for k, v in fields.items():
        if k in allowed:
            sets.append(f"{k} = ?")
            vals.append(v)
    if not sets:
        return False
    sets.append("updated_at = ?")
    vals.append(datetime.now(timezone.utc).isoformat())
    vals.append(client_id)
    async with aiosqlite.connect(config.DB_PATH) as db:
        await db.execute(f"UPDATE clients SET {', '.join(sets)} WHERE id = ?", vals)
        await db.commit()
    return True


async def _add_order_on_connection(db, client_id, quote_no=None, gate_config=None,
                                   kwota=None, waluta=None, zrodlo=None,
                                   status="oferta_wyslana", source_order_id=None):
    """Dodaje order na przekazanym połączeniu, bez COMMIT-u."""
    now = datetime.now(timezone.utc).isoformat()
    cur = await db.execute(
        """SELECT COALESCE(MAX(order_seq), 0) + 1
           FROM client_orders WHERE client_id = ?""",
        (client_id,),
    )
    order_seq = (await cur.fetchone())[0]
    cur = await db.execute(
        """INSERT INTO client_orders
           (client_id, order_seq, quote_no, source_order_id, gate_config,
            kwota, waluta, zrodlo, status, created_at, updated_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
        (client_id, order_seq, quote_no, source_order_id, gate_config,
         kwota, waluta, zrodlo, status, now, now),
    )
    return cur.lastrowid, order_seq


async def add_order(client_id, quote_no=None, gate_config=None, kwota=None,
                    waluta=None, zrodlo=None, status="oferta_wyslana",
                    source_order_id=None):
    """Atomowo dodaje zamówienie z kolejnym order_seq danego klienta."""
    source_order_id = (str(source_order_id).strip()
                       if source_order_id is not None else None)
    source_order_id = source_order_id or None
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        try:
            await db.execute("BEGIN IMMEDIATE")
            result = await _add_order_on_connection(
                db, client_id, quote_no=quote_no, gate_config=gate_config,
                kwota=kwota, waluta=waluta, zrodlo=zrodlo, status=status,
                source_order_id=source_order_id,
            )
            await db.commit()
            return result
        except Exception:
            await db.rollback()
            raise


async def get_client_orders(client_id):
    """Historia zamówień klienta (najnowsze pierwsze)."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            """SELECT id, order_seq, quote_no, kwota, waluta, zrodlo, status, created_at
               FROM client_orders WHERE client_id = ?
               ORDER BY order_seq DESC""", (client_id,))
        rows = await cur.fetchall()
    keys = ["id", "order_seq", "quote_no", "kwota", "waluta", "zrodlo",
            "status", "created_at"]
    return [dict(zip(keys, r)) for r in rows]


async def update_order_status(order_id, status):
    """Zmienia status zamówienia (oferta_wyslana → czeka → zaakceptowana → ...)."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        await db.execute(
            "UPDATE client_orders SET status = ?, updated_at = ? WHERE id = ?",
            (status, datetime.now(timezone.utc).isoformat(), order_id))
        await db.commit()
    return True


def _same_gate_config(old, new):
    if old == new:
        return True
    try:
        return json.loads(old) == json.loads(new)
    except (TypeError, ValueError, json.JSONDecodeError):
        return False


def _same_amount(old, new):
    if old is None or new is None:
        return old is new
    try:
        return float(old) == float(new)
    except (TypeError, ValueError):
        return old == new


def _same_order_payload(row, quote_no, gate_config, kwota, waluta):
    return (row[3] == quote_no
            and _same_gate_config(row[4], gate_config)
            and _same_amount(row[5], kwota)
            and row[6] == waluta)


async def add_or_get_client_and_order(imie=None, email=None, quote_no=None,
                                      gate_config=None, kwota=None, waluta=None,
                                      zrodlo=None, source_order_id=None):
    """Atomowo znajduje/tworzy klienta i zapisuje idempotentny order źródłowy."""
    normalized_email = (str(email).strip().lower() if email is not None else None)
    normalized_email = normalized_email or None
    source_order_id = (str(source_order_id).strip()
                       if source_order_id is not None else None)
    source_order_id = source_order_id or None

    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        try:
            await db.execute("BEGIN IMMEDIATE")

            if source_order_id is not None:
                cur = await db.execute(
                    """SELECT id, client_id, order_seq, quote_no, gate_config,
                              kwota, waluta
                       FROM client_orders
                       WHERE zrodlo IS ? AND source_order_id = ?""",
                    (zrodlo, source_order_id),
                )
                existing_order = await cur.fetchone()
                if existing_order is not None:
                    if not _same_order_payload(
                            existing_order, quote_no, gate_config, kwota, waluta):
                        raise ValueError(
                            "Konflikt danych zamówienia: ten identyfikator źródłowy "
                            "jest już zapisany z innym payloadem.")
                    await db.commit()
                    return {
                        "client_id": existing_order[1],
                        "order_id": existing_order[0],
                        "order_seq": existing_order[2],
                        "nowy_klient": False,
                        "existing_order": True,
                    }

            if normalized_email is not None:
                cur = await db.execute(
                    """SELECT id FROM clients
                       WHERE LOWER(TRIM(email)) = ?
                       ORDER BY id""",
                    (normalized_email,),
                )
                clients = await cur.fetchall()
                if len(clients) > 1:
                    raise ValueError(
                        "Niejednoznaczne dane klienta: w bazie istnieje więcej niż "
                        "jeden klient z tym samym adresem e-mail.")
            else:
                clients = []

            if clients:
                client_id = clients[0][0]
                nowy = False
            else:
                now = datetime.now(timezone.utc).isoformat()
                cur = await db.execute(
                    """INSERT INTO clients (imie, email, created_at, updated_at)
                       VALUES (?, ?, ?, ?)""",
                    (imie, normalized_email, now, now),
                )
                client_id = cur.lastrowid
                nowy = True

            order_id, order_seq = await _add_order_on_connection(
                db, client_id, quote_no=quote_no, gate_config=gate_config,
                kwota=kwota, waluta=waluta, zrodlo=zrodlo,
                source_order_id=source_order_id,
            )
            await db.commit()
            return {
                "client_id": client_id,
                "order_id": order_id,
                "order_seq": order_seq,
                "nowy_klient": nowy,
                "existing_order": False,
            }
        except Exception:
            await db.rollback()
            raise


async def remove_list_item_by_id(chat_id, item_id):
    """USUWA pozycję listy po NUMERZE — kasuje wiersz, nie oznacza jako zrobione.
    Wariant po numerze, bo DELETE jest nieodwracalny: dopasowanie po fragmencie
    treści (remove_list_item poniżej) potrafi trafić w rekord nowszy niż ten, który
    użytkownik miał na myśli, gdy jedna treść zawiera drugą ('olej' w 'olej rzepakowy').
    Wybór właściwej pozycji robi warstwa narzędzia (tools/tasks.py), tak samo jak
    przy edycji. Zwraca treść usuniętej pozycji albo None."""
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        try:
            await db.execute("BEGIN IMMEDIATE")
            cur = await db.execute(
                """SELECT content FROM tasks
                   WHERE id = ? AND chat_id = ? AND status = 'todo' AND type = 'list'""",
                (item_id, chat_id),
            )
            row = await cur.fetchone()
            if not row:
                await db.commit()
                return None
            cur = await db.execute(
                """DELETE FROM tasks
                   WHERE id = ? AND chat_id = ? AND status = 'todo' AND type = 'list'""",
                (item_id, chat_id),
            )
            await db.commit()
            return row[0] if cur.rowcount == 1 else None
        except Exception:
            await db.rollback()
            raise


async def remove_list_item(chat_id, query):
    """USUWA pozycję listy (dodaną przez pomyłkę) — kasuje wiersz, NIE oznacza
    jako zrobione. Dopasowanie po fragmencie treści (jak przy odhaczaniu).
    Zwraca treść usuniętej pozycji albo None, gdy nic nie pasuje."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            """SELECT id, content FROM tasks
               WHERE chat_id = ? AND status = 'todo' AND type = 'list'
                 AND content LIKE ?
               ORDER BY created_at DESC LIMIT 1""",
            (chat_id, f"%{query}%"),
        )
        row = await cur.fetchone()
        if not row:
            return None
        await db.execute("DELETE FROM tasks WHERE id = ?", (row[0],))
        await db.commit()
        return row[1]


# ----------------------------- monitor poczty (25-1) -----------------------------

_KOLUMNY_MAIL_WATCH = (
    "id, account, gmail_msg_id, thread_id, from_addr, subject, received_at, "
    "kategoria, streszczenie, oczekuje_odpowiedzi, status, notified_at, "
    "replied_at, last_nag_at, nag_count, last_client_msg_id, created_at, "
    "termin, task_id, kwota, platnosc_auto, regula, last_client_at, odpowiedz_at, "
    "termin_zalatwiony_at")


def _wiersz_mail_watch(r):
    return dict(zip([k.strip() for k in _KOLUMNY_MAIL_WATCH.split(",")], r))


async def mail_known_ids(account, ids):
    """Id spośród `ids`, które ta skrzynka już oceniła (mail_seen) albo pilnuje
    (mail_watch). Oba źródła, bo wiersz mail_watch powstaje PRZED wpisem
    mail_seen — przerwa między nimi nie może dać drugiego alertu."""
    ids = list(ids or [])
    if not ids:
        return set()
    znaki = ", ".join("?" for _ in ids)
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            f"""SELECT gmail_msg_id FROM mail_seen
                WHERE account = ? AND gmail_msg_id IN ({znaki})
                UNION
                SELECT gmail_msg_id FROM mail_watch
                WHERE account = ? AND gmail_msg_id IN ({znaki})""",
            (account, *ids, account, *ids),
        )
        return {r[0] for r in await cur.fetchall()}


async def mark_mail_seen(account, gmail_msg_id, powod, teraz=None):
    """Wpis „oceniony” + przycięcie mail_seen do MAIL_SEEN_RETENCJA_DNI."""
    teraz = teraz or datetime.now(timezone.utc)
    granica = (teraz - timedelta(days=MAIL_SEEN_RETENCJA_DNI)).isoformat()
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        await db.execute(
            """INSERT OR IGNORE INTO mail_seen (account, gmail_msg_id, powod, seen_at)
               VALUES (?, ?, ?, ?)""",
            (account, gmail_msg_id, powod, teraz.isoformat()),
        )
        await db.execute("DELETE FROM mail_seen WHERE seen_at < ?", (granica,))
        await db.commit()


async def mail_is_invoice(account_addr, gmail_msg_id) -> bool:
    """Czy skaner faktur ma ten mail jako dokument (status ≠ nie_faktura).

    `nie_faktura` NIE wyklucza: skaner zapisuje tak każdy kandydat ze słowem
    „płatność”/„bill”, także zapytania klientów. Dopasowanie po gmail_msg_base,
    a gmail_msg_id tylko dla starych wierszy bez gmail_msg_base."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            """SELECT 1 FROM invoices
               WHERE account = ? AND status <> 'nie_faktura'
                 AND (gmail_msg_base = ?
                      OR (gmail_msg_base IS NULL AND gmail_msg_id = ?))
               LIMIT 1""",
            (account_addr, gmail_msg_id, gmail_msg_id),
        )
        return await cur.fetchone() is not None


async def add_mail_watch(account, gmail_msg_id, thread_id, from_addr, subject,
                         received_at, kategoria, streszczenie, oczekuje_odpowiedzi,
                         last_client_msg_id=None, termin=None,
                         kwota=None, platnosc_auto=False, regula=None):
    """Nowy wiersz `open`; zwraca id albo None, gdy ten mail już jest (UNIQUE).
    `termin` (25-3) — data YYYY-MM-DD z maila albo None.
    `kwota`, `platnosc_auto` (B3/B4) — liczone z treści, nie z modelu.
    `regula` (29b) — nazwa reguły deterministycznej albo None, gdy decydował model."""
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        cur = await db.execute(
            """INSERT OR IGNORE INTO mail_watch
                   (account, gmail_msg_id, thread_id, from_addr, subject, received_at,
                    kategoria, streszczenie, oczekuje_odpowiedzi, status,
                    last_client_msg_id, created_at, termin,
                    kwota, platnosc_auto, regula, last_client_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'open', ?, ?, ?, ?, ?, ?, ?)""",
            (account, gmail_msg_id, thread_id, from_addr, subject, received_at,
             kategoria, streszczenie, 1 if oczekuje_odpowiedzi else 0,
             last_client_msg_id or gmail_msg_id,
             datetime.now(timezone.utc).isoformat(), termin,
             kwota, 1 if platnosc_auto else 0, regula, received_at),
        )
        await db.commit()
        return cur.lastrowid if cur.rowcount == 1 else None


async def get_mail_watch(watch_id):
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            f"SELECT {_KOLUMNY_MAIL_WATCH} FROM mail_watch WHERE id = ?", (watch_id,))
        r = await cur.fetchone()
    return _wiersz_mail_watch(r) if r else None


async def get_mail_watch_po_task(task_id):
    """Wiersz monitora poczty, którego przypomnieniem jest `tasks.id` = task_id.

    B6 (17.11.2026): numery przypomnień POCZTOWYCH (25-3) i numery FAKTUR siedzą
    w różnych tabelach, a użytkownik widzi w alercie „⏰ Przypomnienie #653”.
    Narzędzia fakturowe muszą umieć powiedzieć, czym ten numer jest, zamiast
    odmawiać „nie widzę faktury #653” (incydent 17.11, tura #169)."""
    if task_id is None:
        return None
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            f"SELECT {_KOLUMNY_MAIL_WATCH} FROM mail_watch WHERE task_id = ? "
            "ORDER BY id DESC LIMIT 1", (task_id,))
        r = await cur.fetchone()
    return _wiersz_mail_watch(r) if r else None


async def get_open_mail_watch():
    """Wiersze `open`, od najstarszego — do pilnowania odpowiedzi i do briefu."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            f"""SELECT {_KOLUMNY_MAIL_WATCH} FROM mail_watch
                WHERE status = 'open' ORDER BY id""")
        rows = await cur.fetchall()
    return [_wiersz_mail_watch(r) for r in rows]


async def update_mail_watch(watch_id, **pola):
    """UPDATE wybranych kolumn (nazwy z _KOLUMNY_MAIL_WATCH, poza id)."""
    dozwolone = {k.strip() for k in _KOLUMNY_MAIL_WATCH.split(",")} - {"id"}
    nieznane = set(pola) - dozwolone
    if nieznane:
        raise ValueError(f"mail_watch: nieznane kolumny {sorted(nieznane)}")
    if not pola:
        return
    ustaw = ", ".join(f"{k} = ?" for k in pola)
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        await db.execute(f"UPDATE mail_watch SET {ustaw} WHERE id = ?",
                         (*pola.values(), watch_id))
        await db.commit()


async def close_mail_watch(watch_id, status) -> bool:
    """open → replied/dismissed (skrót „M<id> załatwione/ignoruj”).
    False, gdy nie ma OTWARTEGO wiersza o tym id — zero zmian."""
    if status not in ("replied", "dismissed"):
        raise ValueError(f"mail_watch: niedozwolony status zamknięcia {status!r}")
    teraz = datetime.now(timezone.utc).isoformat()
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        cur = await db.execute(
            """UPDATE mail_watch
               SET status = ?, replied_at = CASE WHEN ? = 'replied' THEN ? ELSE replied_at END
               WHERE id = ? AND status = 'open'""",
            (status, status, teraz, watch_id),
        )
        await db.commit()
        return cur.rowcount == 1


async def mail_thread_watched(account, thread_id) -> bool:
    """Czy wątek jest pilnowany (wiersz `open` albo `replied` z ostatnich 7 dni,
    jak DNI_PO_ODPOWIEDZI w mail_watch) — wtedy nowa wiadomość w nim to
    „klient dopisał” (pilnowanie wątku), a nie drugi alert."""
    if not thread_id:
        return False
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            """SELECT 1 FROM mail_watch
               WHERE account = ? AND thread_id = ?
                 AND (status = 'open' OR (status = 'replied' AND replied_at >= ?))
               LIMIT 1""",
            (account, thread_id,
             (datetime.now(timezone.utc) - timedelta(days=7)).isoformat()),
        )
        return await cur.fetchone() is not None


async def mark_mail_watch_replied(account, thread_id):
    """Po wysłaniu odpowiedzi z agenta (25-2): wszystkie wiersze tego wątku →
    `replied`, replied_at = teraz. Zwraca id zmienionych (do komunikatu „M2 →
    odpowiedziane”). Pilnowanie dopisków klienta trwa dalej (mail_watch)."""
    if not thread_id:
        return []
    teraz = datetime.now(timezone.utc).isoformat()
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        cur = await db.execute(
            "SELECT id FROM mail_watch WHERE account = ? AND thread_id = ? ORDER BY id",
            (account, thread_id))
        ids = [r[0] for r in await cur.fetchall()]
        if ids:
            await db.execute(
                """UPDATE mail_watch SET status = 'replied', replied_at = ?
                   WHERE account = ? AND thread_id = ?""",
                (teraz, account, thread_id))
            await db.commit()
        return ids


async def ensure_mail_reminder(watch_id, chat_id, raw_text, content, due_at,
                               category, priority, repeat_minutes=None):
    """Atomowo zapewnia wierszowi mail_watch JEDNO przypomnienie (25-3).

    Ten sam wzorzec i ten sam INSERT do `tasks`, co ensure_invoice_reminder:
    task_id już zapisany → zwraca go bez zakładania drugiego (także gdy zadanie
    jest już odhaczone albo przełożone — użytkownik nim rządzi). Zwraca
    (task_id, due_at zadania)."""
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        try:
            await db.execute("BEGIN IMMEDIATE")
            cur = await db.execute(
                """SELECT m.task_id, t.due_at
                   FROM mail_watch m LEFT JOIN tasks t ON t.id = m.task_id
                   WHERE m.id = ?""",
                (watch_id,),
            )
            row = await cur.fetchone()
            if row is None:
                raise ValueError(f"Nie istnieje mail_watch M{watch_id}")
            if row[0] is not None:
                await db.commit()
                return row[0], row[1]

            cur = await db.execute(
                """INSERT INTO tasks
                       (chat_id, raw_text, type, content, due_at, category,
                        priority, status, repeat_minutes, recur, created_at)
                   VALUES (?, ?, 'reminder', ?, ?, ?, ?, 'todo', ?, NULL, ?)""",
                (chat_id, raw_text, content, due_at, category, priority,
                 repeat_minutes, datetime.now(timezone.utc).isoformat()),
            )
            task_id = cur.lastrowid
            await db.execute(
                "UPDATE mail_watch SET task_id = ? WHERE id = ?", (task_id, watch_id))
            await db.commit()
            return task_id, due_at
        except Exception:
            await db.rollback()
            raise


async def mail_sender_ignored(adres) -> bool:
    """Czy nadawca jest na liście ignorowanych (25-3). Dokładny adres, nie domena."""
    if not adres:
        return False
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            "SELECT 1 FROM mail_ignore WHERE adres = ?", (adres.strip().lower(),))
        return await cur.fetchone() is not None


async def add_mail_ignore(adres, z_watch_id=None):
    """Dopisuje nadawcę do mail_ignore. Już obecny → bez zmian (pierwszy wpis zostaje)."""
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        await db.execute(
            """INSERT OR IGNORE INTO mail_ignore (adres, z_watch_id, created_at)
               VALUES (?, ?, ?)""",
            (adres.strip().lower(), z_watch_id, datetime.now(timezone.utc).isoformat()),
        )
        await db.commit()


async def get_watched_mail_rows(replied_since):
    """Wiersze do pilnowania: `open` oraz `replied` z replied_at >= replied_since
    (25-2: po odpowiedzi czekamy jeszcze na dopisek klienta)."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            f"""SELECT {_KOLUMNY_MAIL_WATCH} FROM mail_watch
                WHERE status = 'open' OR (status = 'replied' AND replied_at >= ?)
                ORDER BY id""", (replied_since,))
        rows = await cur.fetchall()
    return [_wiersz_mail_watch(r) for r in rows]


# ----------------------------- S1/S5: rejestr wysyłek (20.11.2026) -----------------------------

async def zapisz_wysylke(chat_id, rodzaj, *, obiekt=None, task_id=None,
                         schedule_key=None, telegram_message_id=None, teraz=None):
    """Wpis do rejestru wiadomości proaktywnych + retencja WYSYLKI_RETENCJA_DNI."""
    teraz = teraz or datetime.now(timezone.utc)
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        await db.execute(
            """INSERT INTO wysylki (chat_id, rodzaj, obiekt, task_id, schedule_key,
                                    telegram_message_id, sent_at)
               VALUES (?, ?, ?, ?, ?, ?, ?)""",
            (int(chat_id), rodzaj, obiekt, task_id, schedule_key,
             telegram_message_id, teraz.isoformat()))
        await db.execute(
            "DELETE FROM wysylki WHERE sent_at < ?",
            ((teraz - timedelta(days=WYSYLKI_RETENCJA_DNI)).isoformat(),))
        await db.commit()


async def ile_wysylek_od(chat_id, od):
    """Wiadomości proaktywne od chwili `od` (limit 6/h). Pozycje zbiorczej to
    znaczniki, nie wiadomości — nie liczą się."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            """SELECT COUNT(*) FROM wysylki
               WHERE chat_id = ? AND sent_at > ?
                 AND rodzaj NOT IN ('zbiorcza_poz', 'termin_w_zbiorczej')""",
            (int(chat_id), od.isoformat()))
        return (await cur.fetchone())[0]


async def czy_wyslano(rodzaj, obiekt):
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            "SELECT 1 FROM wysylki WHERE rodzaj = ? AND obiekt = ? LIMIT 1",
            (rodzaj, obiekt))
        return await cur.fetchone() is not None


async def zapisz_pozycje_zbiorczej(chat_id, pozycje, teraz=None):
    """Zadania wymienione w wiadomości zbiorczej: (task_id, schedule_key).
    Liczą się jak ping w swoim epizodzie — następna wysyłka idzie po odstępie
    od zbiorczej, a nie od razu (inaczej koniec wyciszenia = zalew)."""
    teraz = teraz or datetime.now(timezone.utc)
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        for task_id, schedule_key in pozycje:
            await db.execute(
                """INSERT INTO wysylki (chat_id, rodzaj, task_id, schedule_key, sent_at)
                   VALUES (?, 'zbiorcza_poz', ?, ?, ?)""",
                (int(chat_id), task_id, schedule_key, teraz.isoformat()))
        await db.commit()


async def przesun_nieodhaczone_nawyki(now_iso):
    """Polityka (a): nawyk nieodhaczony do następnej pory — termin przechodzi
    na tę porę BEZ odhaczania (nowy epizod, pierwsza wysyłka o porze).

    Dotąd taki wiersz zostawał `todo` z wczorajszym terminem i nękał co 15 min
    bez końca, a następne wystąpienie powstawało dopiero po „załatwione”. Przy
    dłuższej przerwie (restart po kilku dniach) skok idzie na NAJPÓŹNIEJSZĄ
    porę ≤ teraz — zaległych pór się nie odtwarza. Zwraca [(id, stary, nowy)]."""
    now = _delivery_dt(now_iso)
    zmiany = []
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        try:
            await db.execute("BEGIN IMMEDIATE")
            cur = await db.execute(
                """SELECT id, due_at, recur, recurrence_anchor_at FROM tasks
                   WHERE status = 'todo' AND recur IS NOT NULL AND recur <> ''
                     AND due_at IS NOT NULL AND due_at <= ?""",
                (now.isoformat(),))
            for task_id, due_at, recur, anchor in await cur.fetchall():
                baza = anchor or due_at
                nowy = None
                nxt = _next_occurrence(baza, recur)
                while nxt and _delivery_dt(nxt) <= now:
                    nowy = nxt
                    nxt = _next_occurrence(nxt, recur)
                if nowy is None:
                    continue
                upd = await db.execute(
                    """UPDATE tasks SET due_at = ?, recurrence_anchor_at = ?,
                              last_reminded_at = NULL
                       WHERE id = ? AND status = 'todo' AND due_at = ?""",
                    (nowy, nowy, task_id, due_at))
                if upd.rowcount == 1:
                    zmiany.append((task_id, due_at, nowy))
            await db.commit()
        except Exception:
            await db.rollback()
            raise
    return zmiany


async def get_terminy_maili():
    """Sprawy z terminem z maila (decyzja c): wiersze z `termin`, kategorią
    z terminem, nie odrzucone, z OTWARTYM terminem. Termin jest zamknięty, gdy
    `termin_zalatwiony_at` jest ustawione albo gdy wiersz ma stare
    przypomnienie (`task_id`, sprzed 20.11), które już odhaczono — wtedy
    sprawę rozliczyło tamto zadanie."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            f"""SELECT {", ".join("m." + k.strip() for k in _KOLUMNY_MAIL_WATCH.split(","))}
                FROM mail_watch m
                LEFT JOIN tasks t ON t.id = m.task_id
                WHERE m.termin IS NOT NULL AND m.termin <> ''
                  AND m.termin_zalatwiony_at IS NULL
                  AND m.status <> 'dismissed'
                  AND m.kategoria IN ('urzad_ksiegowosc', 'hosting_domeny')
                  AND (m.task_id IS NULL OR t.status = 'todo')
                ORDER BY m.termin, m.id""")
        rows = await cur.fetchall()
    return [_wiersz_mail_watch(r) for r in rows]


async def zamknij_termin_maila(watch_id, teraz=None):
    """„M<id> załatwione” zamyka termin. True = był otwarty i został zamknięty."""
    teraz = teraz or datetime.now(timezone.utc)
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as db:
        cur = await db.execute(
            """UPDATE mail_watch SET termin_zalatwiony_at = ?
               WHERE id = ? AND termin IS NOT NULL AND termin <> ''
                 AND termin_zalatwiony_at IS NULL""",
            (teraz.isoformat(), watch_id))
        await db.commit()
        return cur.rowcount == 1


async def get_faktury_z_terminem():
    """Faktury `do_zaplaty` z terminem — do wiadomości dzień przed terminem
    (S1, decyzja c). `created_at` potrzebne do reguły „skan już o niej
    powiedział w oknie wiadomości”."""
    async with aiosqlite.connect(config.DB_PATH) as db:
        cur = await db.execute(
            """SELECT id, supplier_name, from_addr, subject, amount, currency,
                      due_date, created_at
               FROM invoices
               WHERE status = 'do_zaplaty' AND due_date IS NOT NULL AND due_date <> ''
               ORDER BY due_date, id""")
        rows = await cur.fetchall()
    klucze = ("id", "supplier_name", "from_addr", "subject", "amount", "currency",
              "due_date", "created_at")
    return [dict(zip(klucze, r)) for r in rows]
