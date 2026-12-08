"""Polityka wiadomości proaktywnych (S1, 20.11.2026) — JEDNO miejsce decyzji
„czy i kiedy wysłać”.

Zastępuje rozsiane dotąd reguły:
- `NAG_INTERVAL_MINUTES` (15 min, bez limitu) w trzech miejscach tworzenia
  zadań (`tools/tasks.py`, `tools/mail_watch.py`, `tools/invoices.py`),
- trzy cisze nocne (`NAG_QUIET_*` 22–06, `AMBIENT_QUIET_*` 22–08,
  `MAIL_QUIET_*` 22–08),
- regułę powtórki `now >= last + repeat_minutes`
  (`database._delivery_schedule_eligible`).

Moduł jest CZYSTY (bez bazy, bez Telegrama, bez modelu): same decyzje na
podanych danych, żeby każdą gałąź dało się sprawdzić testem i żeby symulacja
historii szła przez TEN SAM kod co produkcja. Odczyt bazy robi warstwa
`database.py`, wysyłkę — `wyjscie.py`.

Decyzje Sebastiana (20.11.2026, ostateczne):
a) nawyk cykliczny: jedna wysyłka o porze + jedno przypomnienie po 2 h, potem
   cisza do następnej pory; „+2 h” odpada w ciszy nocnej i gdy następna pora
   tego nawyku wypada wcześniej; nieodhaczony — termin przechodzi na następną
   porę bez odhaczania;
b) przypomnienie użytkownika: powtórki po 15 → 30 → 60 → 120 min, najwyżej 5
   wysyłek dziennie; nieodhaczone — następnego dnia od nowa od 08:00, znów max 5;
c) sprawy z maila i faktury NIE są przypomnieniami: wpis w briefie + jedna
   wiadomość DZIEŃ PRZED terminem o 08:00 (`chwila_wiadomosci_o_terminie`);
d) najwyżej 6 wiadomości proaktywnych na godzinę (`limit_pozwala`);
e) „ucisz na dziś” (`tools/wyciszenie.py`);
1) jedna cisza nocna 22:00–08:00 dla wszystkich wysyłek proaktywnych —
   pierwsza wysyłka przypomnienia ustawionego przez użytkownika idzie o jego
   godzinie, także w ciszy;
2) „nęka” = ostatni ping w bieżącym epizodzie, nie starszy niż jego odstęp
   (`odstep_po`), bez nowszej wiadomości proaktywnej o innym zadaniu.

Epizod = jeden termin zadania (`tasks.due_at`, w `reminder_deliveries` jako
`schedule_key`). „Przypomnij za godzinę” zmienia termin, więc zaczyna NOWY
epizod — eskalacja i licznik dzienny od zera.
"""
from datetime import datetime, time, timedelta

import config

# --- cisza nocna (decyzja 1) -------------------------------------------------
CISZA_OD = 22
CISZA_DO = 8

# --- rodzaje przypomnień -----------------------------------------------------
NAWYK = "nawyk"                  # recur ustawiony
UZYTKOWNIKA = "uzytkownika"      # jednorazowe z terminem
BEZ_TERMINU = "bez_terminu"      # zaczepka (zadanie bez due_at)

# (b) odstępy po 1., 2., 3., 4. wysyłce dnia; po 5. — koniec na dziś.
ODSTEPY_UZYTKOWNIKA_MIN = (15, 30, 60, 120)
MAX_WYSYLEK_DZIENNIE = 5
RESTART_DNIA = time(8, 0)        # „następnego dnia od nowa od 08:00”
# (a)
NAWYK_DRUGA_PO = timedelta(hours=2)
# zaczepki (zadania bez terminu) — wartość z dotychczasowego config
ZACZEPKA_CO = timedelta(hours=config.AMBIENT_COOLDOWN_H)

# Wartość wpisywana do `tasks.repeat_minutes` przy nowych przypomnieniach.
# Kolumna przestaje być ODSTĘPEM — dla polityki znaczy tylko „powtórki
# włączone” (NOT NULL). Liczba zostaje 15, bo to pierwszy odstęp eskalacji
# i tak wyglądają wszystkie dotychczasowe wiersze.
ZNACZNIK_POWTOREK = ODSTEPY_UZYTKOWNIKA_MIN[0]

# --- limit ogólny (decyzja d) -----------------------------------------------
LIMIT_NA_GODZINE = 6
# Priorytety: 0 — liczone, ale nigdy nie opóźniane (awaria, brief, skan,
# zbiorcza, zlecenie); 1 — alert/dopisek poczty i wiadomość o terminie;
# 2 — pierwsza wysyłka przypomnienia w epizodzie albo dniu, zaczepka;
# 3 — powtórka przypomnienia i ponaglenie poczty. Dla priorytetu 3 jedno
# miejsce w godzinie zostaje zarezerwowane dla wyższych — bez pamięci procesu
# to jest cała „kolejność”: opóźniona wiadomość nie jest nigdzie kolejkowana,
# jej producent (claim przypomnienia, cykl poczty, job terminów) sprawdza
# limit ponownie przy następnym przebiegu, więc nic nie ginie przy restarcie.
PRIORYTET = {
    "awaria": 0, "brief": 0, "brief_t": 0, "skan": 0, "zbiorcza": 0,
    "zlecenie": 0, "pull_alert": 0, "mail_ostrzezenie": 0,
    "mail_alert": 1, "mail_dopisek": 1, "termin": 1,
    "przypomnienie": 2, "zaczepka": 2,
    "powtorka": 3, "mail_ponaglenie": 3,
}
REZERWA_DLA_WYZSZYCH = 1

# --- wątek bez odpowiedzi (poczta) -------------------------------------------
PONAGLENIE_WATKU_PO_H = config.MAIL_NAG_HOURS
PONAGLEN_WATKU_MAX = config.MAIL_NAG_MAX

# --- terminy z maila i faktury (decyzja 4 do c) ------------------------------
TERMIN_DNI_PRZED = 1
TERMIN_GODZINA = time(8, 0)


def lokalnie(chwila):
    return chwila.astimezone(config.TIMEZONE)


def w_ciszy(chwila):
    """Cisza nocna 22:00–08:00 w `config.TIMEZONE` (decyzja 1)."""
    return config.w_ciszy(lokalnie(chwila).hour, CISZA_OD, CISZA_DO)


def rodzaj_przypomnienia(recur, due_at):
    if not due_at:
        return BEZ_TERMINU
    return NAWYK if recur else UZYTKOWNIKA


def _dzien(chwila):
    return lokalnie(chwila).date()


def pingi_dnia(pingi, teraz):
    """Wysyłki epizodu z bieżącego dnia (lokalnie), rosnąco."""
    d = _dzien(teraz)
    return sorted(p for p in pingi if _dzien(p) == d)


def odstep_po(rodzaj, numer):
    """Odstęp po `numer`-tej wysyłce dnia (1 = pierwsza). Używa go też reguła
    „nęka” (decyzja 2). Po ostatniej wysyłce dnia zostaje ostatni odstęp —
    tyle trwa jeszcze kontekst gołego „załatwione”."""
    if rodzaj == NAWYK:
        return NAWYK_DRUGA_PO
    if rodzaj == BEZ_TERMINU:
        return timedelta(minutes=60)
    i = min(max(numer, 1), len(ODSTEPY_UZYTKOWNIKA_MIN)) - 1
    return timedelta(minutes=ODSTEPY_UZYTKOWNIKA_MIN[i])


def decyzja(rodzaj, pingi, teraz, *, due_at=None, nastepna_pora=None):
    """Czy TERAZ wysłać kolejną wiadomość tego epizodu.

    Zwraca (wyslac: bool, typ: str|None), gdzie typ to „pierwsza” (pierwsza
    w epizodzie albo pierwsza dnia — priorytet 2) albo „powtorka” (priorytet 3).
    `pingi` — chwile UTC wysyłek tego epizodu (wszystkie dni). Cisza nocna jest
    liczona TUTAJ, bo zależy od rodzaju (pierwsza wysyłka idzie także w ciszy).
    Wyciszenie użytkownika i limit godzinowy sprawdza wołający."""
    pingi = sorted(pingi)
    if rodzaj == BEZ_TERMINU:
        if w_ciszy(teraz):
            return False, None
        if not pingi or teraz >= pingi[-1] + ZACZEPKA_CO:
            return True, "pierwsza"
        return False, None

    if not pingi:
        # Pierwsza wysyłka epizodu — o godzinie użytkownika, także w ciszy.
        return True, "pierwsza"

    if rodzaj == NAWYK:
        if len(pingi) >= 2:
            return False, None
        druga = pingi[0] + NAWYK_DRUGA_PO
        if teraz < druga:
            return False, None
        if w_ciszy(druga) or w_ciszy(teraz) or _dzien(teraz) != _dzien(druga):
            return False, None      # „+2 h” w ciszy odpada, nie przechodzi na rano
        if nastepna_pora is not None and nastepna_pora <= druga:
            return False, None      # następna pora tego nawyku wcześniej
        return True, "powtorka"

    # UZYTKOWNIKA
    if w_ciszy(teraz):
        return False, None
    dzis = pingi_dnia(pingi, teraz)
    if not dzis:
        start = datetime.combine(_dzien(teraz), RESTART_DNIA, tzinfo=config.TIMEZONE)
        return (True, "pierwsza") if teraz >= start else (False, None)
    if len(dzis) >= MAX_WYSYLEK_DZIENNIE:
        return False, None
    if teraz >= dzis[-1] + odstep_po(UZYTKOWNIKA, len(dzis)):
        return True, "powtorka"
    return False, None


def limit_pozwala(liczba_w_ostatniej_godzinie, rodzaj):
    """Decyzja d): 6/h. Priorytet 0 zawsze (liczony, nie opóźniany)."""
    p = PRIORYTET.get(rodzaj, 2)
    if p == 0:
        return True
    prog = LIMIT_NA_GODZINE - (REZERWA_DLA_WYZSZYCH if p >= 3 else 0)
    return liczba_w_ostatniej_godzinie < prog


def ponaglenie_watku_dozwolone(nag_count, godziny_aktywne):
    return nag_count < PONAGLEN_WATKU_MAX and godziny_aktywne >= PONAGLENIE_WATKU_PO_H


def chwila_wiadomosci_o_terminie(termin):
    """Dzień przed terminem, 08:00 w `config.TIMEZONE` (decyzja 4)."""
    dzien = termin - timedelta(days=TERMIN_DNI_PRZED)
    return datetime.combine(dzien, TERMIN_GODZINA, tzinfo=config.TIMEZONE)


POMIN_GDY_ALERT_W_OSTATNICH = timedelta(hours=24)


def termin_do_wyslania(termin, teraz, *, znane_od=None):
    """Czy teraz jest pora na wiadomość o terminie. Okno wysyłki: od D−1 08:00
    do końca dnia terminu (pominięty ranek — restart, cisza, wyciszenie — nie
    gubi wiadomości).

    Pominięcie (decyzja Sebastiana 21.11.2026): WYŁĄCZNIE gdy alert M albo skan
    o tej sprawie wyszedł w ciągu 24 h PRZED planowaną wiadomością (D−1 08:00),
    czyli w [D−2 08:00, D−1 08:00]. W każdym innym przypadku wiadomość idzie —
    także gdy alert przyszedł później niż planowana wiadomość (mail z terminem
    na jutro, który dotarł D−1 po 08:00)."""
    if termin is None or w_ciszy(teraz):
        return False
    planowana = chwila_wiadomosci_o_terminie(termin)
    do = datetime.combine(termin + timedelta(days=1), time(0, 0), tzinfo=config.TIMEZONE)
    if not (planowana <= teraz < do):
        return False
    if (znane_od is not None
            and planowana - POMIN_GDY_ALERT_W_OSTATNICH <= znane_od <= planowana):
        return False
    return True


def koniec_wyciszenia(teraz):
    """„ucisz na dziś” trwa do najbliższej 08:00 (koniec ciszy nocnej)."""
    lok = lokalnie(teraz)
    kandydat = datetime.combine(lok.date(), time(CISZA_DO, 0), tzinfo=config.TIMEZONE)
    if kandydat <= lok:
        kandydat = datetime.combine(lok.date() + timedelta(days=1),
                                    time(CISZA_DO, 0), tzinfo=config.TIMEZONE)
    return kandydat


# --- tekst przypomnienia (format z numerem) ---------------------------------

def tekst_przypomnienia(task_id, content, rodzaj, numer_dnia, *, numer=None):
    """`numer_dnia` — która to wysyłka dnia w tym epizodzie (1…). `numer` —
    numer, który widzi użytkownik (dla przypomnień fakturowych to numer
    faktury, zasada 24h(d)); domyślnie id zadania."""
    nr = numer if numer is not None else task_id
    if rodzaj == BEZ_TERMINU:
        return (f"📌 #{nr} wciąż wisi: {content}\n"
                f"Napisz „{nr} załatwione”, albo „przypomnij o…”, żeby ustawić termin.")
    linia = f"⏰ #{nr} {content}"
    if rodzaj == NAWYK and numer_dnia >= 2:
        linia += " (drugie i ostatnie dziś)"
    elif rodzaj == UZYTKOWNIKA and numer_dnia >= MAX_WYSYLEK_DZIENNIE:
        linia += f" ({MAX_WYSYLEK_DZIENNIE}/{MAX_WYSYLEK_DZIENNIE} dziś — jutro od 08:00)"
    return (linia + "\n"
            f"Napisz „{nr} załatwione”, gdy zrobione — albo „przypomnij za godzinę”, "
            "żeby przełożyć.")


def opis_polityki_dla_uzytkownika(rodzaj):
    """Jedno zdanie w potwierdzeniu `add_task` — mówi wprost, jak będzie."""
    if rodzaj == NAWYK:
        return "przypomnę o tej porze i raz po 2 h, jeśli nie odhaczysz"
    if rodzaj == UZYTKOWNIKA:
        return ("przypomnę o czasie, potem po 15, 30, 60 i 120 min — najwyżej "
                f"{MAX_WYSYLEK_DZIENNIE} razy dziennie, aż napiszesz „załatwione”")
    return ""
