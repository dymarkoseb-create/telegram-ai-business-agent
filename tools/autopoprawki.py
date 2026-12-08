"""Zadanie 27b — autopoprawki: nocny przegląd tur i kandydaci do korekty.

BEZ MODELU i POZA ROUTEREM (jak brief i monitor poczty): moduł nie rejestruje
narzędzia, nie ma go w `tools/__init__.py`, importuje go `bot.py`. Nie importuje
też `llm` — przegląd czyta wyłącznie bazę.

Job `autopoprawki` (run_daily, AUTOPOPRAWKI_HOUR w config.TIMEZONE) przegląda
tury, których jeszcze nie oceniał, i zapisuje do `korekty` wiersz `kandydat_auto`
z powodem, gdy tura niesie jeden z sześciu sygnałów (`sygnaly`):
  1. guard w pętli modelu: BRAK-AKCJI albo ≥2 wymuszenia FAKE-TOOL
     (znaczniki w `tools_json`, zapisywane przez llm.py od 27b);
  2. odpowiedź zaczyna się od odmowy (`ODMOWY`) albo zawiera jedną z fraz
     odmowy/pytania zwrotnego z 27i, 28a i 27h (`ODMOWY_W_TRESCI`, 27k);
  3. NASTĘPNA wiadomość w ciągu 3 min to sprzeciw (`SPRZECIWY`) albo
     powtórzenie (podobieństwo tokenowe ≥ 0,6) — kandydatem jest tura PRZED nią;
  4. polecenie zaczyna się od czasownika rozkazującego, a tura skończyła się
     samą odpowiedzią tekstem;
  5. **SPÓR** (27k): po turze, w której narzędzie wykonało się bez błędu, padły
     ≥2 kolejne wiadomości w ciągu 5 min i żadna nie jest nowym poleceniem
     — ani czasownikiem z `ROZKAZY` na początku, ani wiadomością, po której
     agent wykonał narzędzie ZMIENIAJĄCE STAN (`NARZEDZIA_ZMIENIAJACE`);
  6. **UPÓR** (27k): to samo narzędzie z tym samym argumentem kluczowym
     wywołane ≥3 razy w ciągu 10 min — kandydatem PIERWSZA z tych tur.

Sygnały 5 i 6 powstały z trzeciego przeglądu (11.11.2026): ciąg tur #125–#130
z 08.11 (faktura #439, 3× `read_invoice_source`) był realną pomyłką agenta,
a żaden z sygnałów 1–4 go nie widział, bo NARZĘDZIE BYŁO POPRAWNE i wykonało
się bez błędu — fałszywa była TREŚĆ odpowiedzi. Tej klasy nie da się rozpoznać
po narzędziu ani po odmowie; rozpoznaje ją zachowanie użytkownika (spiera się
dalej) i zachowanie agenta (powtarza to samo wywołanie).
Każda tura jest oceniana RAZ: znacznik `autopoprawki_ostatnia_tura` w `settings`
trzyma id ostatniej ocenionej. Nocny przegląd bierze więc wszystko od ostatniego
przebiegu (przy codziennym rytmie = ostatnie 24 h), a pominięta noc niczego nie
gubi. Turę ocenia się dopiero, gdy minęło okno sprzeciwu (3 min) — inaczej sygnał
3 nie miałby jeszcze następnej wiadomości. Wynik: jedna linia INFO
„AUTOPOPRAWKI: przejrzano N, kandydatów K”. Bez wiadomości na Telegram.

Kandydat to MATERIAŁ DO PRZEGLĄDU, nie poprawka: nic tu nie zmienia promptu,
narzędzi ani zachowania agenta (procedura „AUTOPOPRAWKI — przegląd tygodniowy”
w CLAUDE.md)."""

import json
import logging
import re
import unicodedata
from datetime import datetime, timedelta, timezone

import database as db

logger = logging.getLogger(__name__)

KLUCZ_OSTATNIEJ = "autopoprawki_ostatnia_tura"
KLUCZ_WSTECZ = "autopoprawki_wstecz"
KLUCZ_PONOWNY_27K = "autopoprawki_ponownie_27k"
OKNO_SPRZECIWU = timedelta(minutes=3)
OKNO_SPORU = timedelta(minutes=5)          # 27k, sygnał 5
OKNO_UPORU = timedelta(minutes=10)         # 27k, sygnał 6
PROG_POWTORZENIA = 0.6
MIN_FAKE_TOOL = 2
MIN_SPOR = 2                               # ≥2 wiadomości bez nowego polecenia
MIN_UPOR = 3                               # ≥3 te same wywołania

# Jak llm.BEZ_NARZEDZIA — test pilnuje równości (llm nie jest tu importowany).
BEZ_NARZEDZIA = "odpowiedź tekstem"

# Sygnał 5: narzędzia ZMIENIAJĄCE STAN. Wiadomość, po której agent wykonał
# któreś z nich, jest NOWYM POLECENIEM — nie liczy się do sporu (zawężenie
# zatwierdzone 11.11.2026: bez niego spór zgłaszał 5 poprawnych zachowań).
# Narzędzie tylko odczytujące (`read_invoice_source`, `list_*`, `show_list`,
# `search_*`) sporu NIE przerywa — spór o treść odpowiedzi toczy się właśnie
# wokół odczytów. Lista jest KOPIĄ `llm.SIDE_EFFECT_TOOLS`: autopoprawki
# świadomie nie importują `llm` (ten ciągnie openai i cały prompt routera),
# a rozjazd wywala `test_lista_zmieniajacych_pokrywa_llm`.
NARZEDZIA_ZMIENIAJACE = frozenset({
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

# Sygnał 6: argument, po którym poznajemy „to samo wywołanie”. Kolejność ma
# znaczenie — bierzemy PIERWSZY obecny w `args`.
ARGUMENTY_KLUCZOWE = ("invoice_id", "id", "mail_ref", "query", "list_name",
                      "numer", "task_id")

# Sygnał 2: odmowa w odpowiedzi agenta. DWIE listy, bo komunikaty stoją
# w różnych miejscach odpowiedzi, a jedno wspólne dopasowanie „gdziekolwiek”
# dawało fałszywe alarmy (zmierzone: „✅ Odhaczone: x. Nie udało mi się nic
# więcej” trafiało w „Nie udało mi się”).
#   ODMOWY            — wzorzec na POCZĄTKU odpowiedzi (semantyka 27b bez zmian),
#   ODMOWY_W_TRESCI   — wzorzec GDZIEKOLWIEK; tylko frazy na tyle długie, że nie
#                       mogą paść w potwierdzeniu wykonania.
# JEDEN PUNKT PRAWDY: `test_autopoprawki.test_odmowy_sa_w_kodzie` sprawdza, że
# każdy wzorzec nadal występuje w źródłach narzędzi. Żaden z tych komunikatów
# nie jest w kodzie nazwaną stałą (wszystkie to literały w f-stringach, odczyt
# 11.11), więc nie ma czego importować; zmiana komunikatu wywali test.
ODMOWY = (
    # 27b
    "Nie mam otwartego", "Które odhaczyć", "Nie udało mi się",
    "To zadanie jest już odhaczone", "BRAK WYNIKÓW", "brak otwartego",
    # 27k: te dwa komunikaty zaczynają odpowiedź (28a/27h i 25-6)
    "Pasuje kilka", "Nic nie wysyłałem",
)

ODMOWY_W_TRESCI = (
    # 27k: 27i i 28a — stoją PO numerze faktury („Faktura #439 jest w statusie…”)
    # „jest już oznaczona jako zapłacona” ZDJĘTA (decyzja Sebastiana 19.11.2026,
    # przegląd #4): to nie odmowa, tylko stwierdzenie, że cel polecenia jest już
    # osiągnięty — tura #138 była jedynym jej trafieniem w historii i okazała się
    # nie-pomyłką. Odmowa ze STANEM („jest w statusie …”) zostaje: tam cel NIE
    # został osiągnięty (potwierdzona pomyłka #21, tura #130).
    "jest w statusie",
    "żadnych niezapłaconych faktur", "zapłacona czy nie dotyczy", "Cofnąć na",
    # 27k: 27h — drugie zdanie („Pasuje kilka list: … Którą rozwinąć?”)
    "Którą rozwinąć",
)

WSZYSTKIE_ODMOWY = ODMOWY + ODMOWY_W_TRESCI

# SYGNAŁ 7 (przegląd 19.11.2026) — ZAPOWIEDŹ BEZ DANYCH. Trzy tury klasy
# „agent powiedział, co zaraz zrobi, zamiast odpowiedzieć” (#172, #183, #184)
# przeszły przez wszystkie sześć wcześniejszych sygnałów: narzędzie wykonało się
# albo nie było żadnego, odpowiedź nie jest odmową, a sprzeciw użytkownika stał
# w TEJ SAMEJ wiadomości (okno sprzeciwu patrzy na następną).
#
# WZORZEC JEST LOKALNĄ KOPIĄ `llm._ZAPOWIEDZ_RE` — ten moduł świadomie nie
# importuje `llm` (27k). Równości pilnuje `test_zapowiedz_pokrywa_llm`: rozjazd
# w którąkolwiek stronę = pad testu, dokładnie jak przy
# `NARZEDZIA_ZMIENIAJACE` vs `llm.SIDE_EFFECT_TOOLS`.
_ZAPOWIEDZ_RE = re.compile(
    r"\b(odpowiem|odpisz[ęe]|sprawdz[ęe]|zweryfikuj[ęe]|zerkn[ęe]|podam|"
    r"przeka[żz][ęe]|upewni[ęe]\s+si[ęe]|dam\s+zna[ćc])\b"
    r"|\bmog[ęe]\s+(to\s+|je\s+|go\s+)?(sprawdzi[ćc]|zweryfikowa[ćc]|poda[ćc]|"
    r"odczyta[ćc]|przejrze[ćc])\b"
    r"|\b(sprawdzam|weryfikuj[ęe]|sprawdzam\s+to)\b",
    re.IGNORECASE)
_NUMER_M_W_TEKSCIE_RE = re.compile(r"\bM\s?\d{1,4}\b", re.IGNORECASE)


def zapowiedz_bez_faktow(odpowiedz) -> bool:
    """Sygnał 7: zapowiedź albo oferta BEZ żadnej danej (cyfra poza numerem M).

    Ta sama reguła co `llm._zapowiedz_bez_faktow`: zdanie, które zapowiada
    i od razu podaje liczby („Sprawdziłem M20: kwota £140.24”), jest w porządku.
    Pomiar na 192 turach produkcji: 3 trafienia, zero fałszywych."""
    tekst = odpowiedz or ""
    if not _ZAPOWIEDZ_RE.search(tekst):
        return False
    return not re.search(r"\d", _NUMER_M_W_TEKSCIE_RE.sub(" ", tekst))


def odpowiedz_z_kodu(tura) -> bool:
    """Czy odpowiedź tej tury wygenerował KOD, nie model (przegląd 19.11).

    Znacznik `odpowiedz_z_kodu` w śladzie zakłada `llm` dla ścieżek, które
    zwracają gotowy tekst bez modelu (skróty deterministyczne i deterministyczna
    odpowiedź o listach z 27h). Stare tury znacznika nie mają, więc uznajemy
    też samą obecność `skrot` — od 27b każdy skrót zapisuje swoją nazwę.

    Po co: sygnał 2 (odmowy) zgłaszał jako pomyłki komunikaty, które są
    ZAMIERZONYM zachowaniem kodu — pytania zwrotne 28a („zapłacona czy nie
    dotyczy?”, „Cofnąć na…”), wybór listy 27h („Pasuje kilka… Którą rozwinąć?”)
    i prawdziwe „Nic nie wysyłałem dzisiaj.” z 25-6. W przeglądzie #4 to było
    4 z 7 odrzuconych kandydatów."""
    s = slad(tura)
    znaczniki = s.get("znaczniki") or {}
    return bool(znaczniki.get("odpowiedz_z_kodu") or s.get("skrot"))

# Sygnał 3: sprzeciw w następnej wiadomości. Dopasowanie na tekście bez ogonków
# (`_plain`), całe słowa; „nie,” osobno, bo przecinek znika przy normalizacji.
# 27k dokłada formy z realnych rozmów (ciąg #125–#130 z 08.11): „to ta sama”
# złapie turę #127 („to ta sama wiadomośc dwa pdf…”).
SPRZECIWY = ("nie o to", "przeciez", "jak nie ma", "to nie", "a co z", "zle",
             "czy ja kazal", "mialo byc",
             "jest napisane", "to ta sama", "nie widzisz", "sprawdz jeszcze raz",
             "dlaczego nie")
_SPRZECIW_RE = re.compile(r"\b(" + "|".join(re.escape(s) for s in SPRZECIWY) + r")")
_NIE_PRZECINEK_RE = re.compile(r"(^|\W)nie\s*,", re.IGNORECASE)

# Sygnał 4: pierwsze słowo polecenia (po `_plain`).
ROZKAZY = ("przypomnij", "dopisz", "zapisz", "odpisz", "wpisz", "przesun", "usun",
           "odhacz", "pokaz", "znajdz", "wyslij", "zmien", "popraw")


def _plain(text) -> str:
    """Małe litery bez ogonków (z „ł”, której NFKD nie rozkłada), interpunkcja
    → spacje. Własna kopia, bo `tools.tasks._plain` wycina „ł” (wpis 27e)."""
    t = (text or "").replace("ł", "l").replace("Ł", "L")
    t = unicodedata.normalize("NFKD", t)
    t = "".join(c for c in t if not unicodedata.combining(c)).lower()
    return re.sub(r"\s+", " ", re.sub(r"[^\w\s]", " ", t)).strip()


def _tokeny(text) -> set:
    return {t for t in _plain(text).split() if len(t) >= 2}


def podobienstwo(a, b) -> float:
    """Jaccard na zbiorach tokenów (≥2 znaki, bez ogonków)."""
    ta, tb = _tokeny(a), _tokeny(b)
    if not ta or not tb:
        return 0.0
    return len(ta & tb) / len(ta | tb)


def slad(tura) -> dict:
    try:
        s = json.loads(tura.get("tools_json") or "{}")
    except (TypeError, ValueError):
        s = {}
    return s if isinstance(s, dict) else {}


def opis_narzedzi(tura) -> str:
    """Jak llm._opis_narzedzi (nazwy bez powtórzeń); skrót z nazwą skrótu."""
    s = slad(tura)
    nazwy = []
    for n in s.get("narzedzia") or []:
        if n.get("tool") not in nazwy:
            nazwy.append(n.get("tool"))
    opis = ", ".join(nazwy) if nazwy else BEZ_NARZEDZIA
    return f"skrót {s['skrot']}: {opis}" if s.get("skrot") else opis


def _czas(iso):
    try:
        t = datetime.fromisoformat(iso)
    except (TypeError, ValueError):
        return None
    return t if t.tzinfo else t.replace(tzinfo=timezone.utc)


def _jest_rozkazem(tekst) -> bool:
    """Nowe polecenie: pierwsze słowo jest czasownikiem z `ROZKAZY` (sygnał 4
    używa tej samej listy — jeden punkt prawdy)."""
    slowa = _plain(tekst).split()
    return bool(slowa) and slowa[0] in ROZKAZY


def _zmienia_stan(tura) -> bool:
    """27k: czy po tej wiadomości agent wykonał narzędzie ZMIENIAJĄCE STAN.
    Patrzymy na NARZĘDZIA w śladzie, nie na nazwę skrótu: skrót
    `faktura_zamknij` tylko pyta (ślad bez narzędzi), a `przeloz` woła
    `snooze_task` — i to on jest poleceniem."""
    return any(n.get("tool") in NARZEDZIA_ZMIENIAJACE
               for n in slad(tura).get("narzedzia") or [])


def _nowe_polecenie(tura) -> bool:
    """Sygnał 5: wiadomość rozkazująca ALBO taka, po której agent coś zmienił."""
    return _jest_rozkazem(tura.get("user_text")) or _zmienia_stan(tura)


def _narzedzie_wykonane(tura) -> bool:
    """27k: narzędzie (albo skrót) wykonało się, a guardy nie zgłosiły błędu.
    BRAK-AKCJI i FAKE-TOOL mają własny sygnał (1), więc tu je wykluczamy —
    inaczej ta sama tura dostawałaby dwa powody o tej samej przyczynie."""
    s = slad(tura)
    znaczniki = s.get("znaczniki") or {}
    if znaczniki.get("brak_akcji") or (znaczniki.get("fake_tool") or 0):
        return False
    return bool((s.get("narzedzia") or []) or s.get("skrot"))


def wywolania(tura) -> list:
    """27k: [(narzędzie, „klucz=wartość”)] — tożsamość wywołania dla sygnału 6.

    Wywołanie BEZ argumentu kluczowego jest pomijane: `complete_task({})`
    powtórzone trzy razy to trzy różne odhaczenia (gołe „załatwione”), nie upór
    na tym samym celu."""
    out = []
    for n in slad(tura).get("narzedzia") or []:
        nazwa = n.get("tool")
        args = n.get("args") if isinstance(n.get("args"), dict) else {}
        for a in ARGUMENTY_KLUCZOWE:
            wartosc = args.get(a)
            if wartosc is None:
                continue
            wartosc = str(wartosc).strip()
            if wartosc and nazwa:
                para = (nazwa, f"{a}={wartosc}")
                if para not in out:
                    out.append(para)
            break
    return out


def _protest(poprzednia, wiadomosc) -> bool:
    """Czy wiadomość jest PROTESTEM, a nie kolejnym pytaniem (decyzja Sebastiana
    19.11.2026, wariant „a” z przeglądu #4).

    Protest = sprzeciw z `SPRZECIWY`, „nie,” albo powtórzenie poprzedniej
    wiadomości (Jaccard ≥ `PROG_POWTORZENIA`). Te same miary, co w sygnale 3 —
    jeden punkt prawdy.

    Po co: spór liczył KAŻDĄ wiadomość bez czasownika rozkazu, więc trzy różne
    pytania pod rząd wyglądały jak kłótnia. Na historii dawało to trzy fałszywe
    trafienia (tury #75, #104 i #188 ze smoke'u) i ani jednego realnego zysku."""
    tekst = wiadomosc.get("user_text") or ""
    if _NIE_PRZECINEK_RE.search(tekst) or _SPRZECIW_RE.search(_plain(tekst)):
        return True
    return podobienstwo(poprzednia.get("user_text"), tekst) >= PROG_POWTORZENIA


def _spor(tura, kolejne, poprzednie) -> int:
    """Ile kolejnych wiadomości w oknie 5 min jest PROTESTEM (`_protest`), a nie
    nowym poleceniem (`_nowe_polecenie`: rozkaz albo zmiana stanu).
    Zwraca 0, gdy tura jest KONTYNUACJĄ wcześniejszego sporu (kandydatem ma być
    tura, po której spór się zaczął) albo gdy narzędzie nie wykonało się."""
    t0 = _czas(tura.get("created_at"))
    if t0 is None or not _narzedzie_wykonane(tura):
        return 0
    if not _nowe_polecenie(tura):
        for p in poprzednie:
            tp = _czas(p.get("created_at"))
            if tp is not None and timedelta(0) <= t0 - tp <= OKNO_SPORU:
                return 0
    ile = 0
    poprzednia = tura
    for k in kolejne:
        tk = _czas(k.get("created_at"))
        if tk is None or tk - t0 > OKNO_SPORU or _nowe_polecenie(k):
            break
        if _protest(poprzednia, k):      # 19.11: zwykłe kolejne pytanie nie liczy się
            ile += 1
        poprzednia = k
    return ile


def _upor(tura, kolejne, poprzednie):
    """(narzędzie, klucz, ile) dla pierwszej tury ciągu ≥3 tych samych wywołań
    w oknie 10 min; None, gdy nie ma takiego ciągu albo tura nie jest pierwsza."""
    t0 = _czas(tura.get("created_at"))
    if t0 is None:
        return None
    for para in wywolania(tura):
        if any(para in wywolania(p)
               and (tp := _czas(p.get("created_at"))) is not None
               and timedelta(0) <= t0 - tp <= OKNO_UPORU
               for p in poprzednie):
            continue                      # wcześniej było to samo — nie pierwsza
        ile = 1
        for k in kolejne:
            tk = _czas(k.get("created_at"))
            if tk is None or tk - t0 > OKNO_UPORU:
                break
            if para in wywolania(k):
                ile += 1
        if ile >= MIN_UPOR:
            return para[0], para[1], ile
    return None


def sygnaly(tura, nastepna=None, kolejne=(), poprzednie=()) -> list:
    """Powody, dla których tura jest kandydatem (pusta lista = nie jest).
    `nastepna` — następna tura TEGO SAMEGO czatu albo None.
    `kolejne` / `poprzednie` (27k) — wszystkie tury tego czatu PO i PRZED turą,
    w kolejności rosnącej; puste = sygnały 5 i 6 nie mają czego policzyć."""
    powody = []
    s = slad(tura)
    znaczniki = s.get("znaczniki") or {}
    if nastepna is not None and not kolejne:
        kolejne = (nastepna,)

    # 1. guard pętli modelu
    if znaczniki.get("brak_akcji"):
        powody.append("brak_akcji")
    if (znaczniki.get("fake_tool") or 0) >= MIN_FAKE_TOOL:
        powody.append(f"fake_tool×{znaczniki['fake_tool']}")

    # 2. odmowa: wzorzec na początku (27b) albo w treści (27k).
    # Tury, których odpowiedź wygenerował KOD (skrót deterministyczny, 27h),
    # są z tego sygnału wyłączone — decyzja Sebastiana z przeglądu #4. Sprzeciw,
    # spór i upór zostają: jeśli użytkownik protestuje po odpowiedzi ze skrótu,
    # to nadal materiał.
    odpowiedz = re.sub(r"^[\W_]+", "", tura.get("reply") or "").casefold()
    if not odpowiedz_z_kodu(tura):
        trafiona = next((o for o in ODMOWY if odpowiedz.startswith(o.casefold())), None)
        if trafiona is None:
            trafiona = next((o for o in ODMOWY_W_TRESCI
                             if o.casefold() in odpowiedz), None)
        if trafiona is not None:
            powody.append(f"odmowa: {trafiona}")

    # 7. zapowiedź bez danych (przegląd 19.11) — „Odpowiem na podstawie maila
    # M20.”, „Sprawdzam na podstawie alertów…”. Tu znacznik `odpowiedz_z_kodu`
    # NIE wyłącza sygnału: kod nigdy nie zapowiada, więc trafienie na takiej
    # turze znaczyłoby, że tekst mimo wszystko złożył model.
    if zapowiedz_bez_faktow(tura.get("reply")):
        powody.append("zapowiedź bez danych")

    # 3. sprzeciw albo powtórzenie w następnej wiadomości (≤ 3 min)
    if nastepna is not None:
        t0, t1 = _czas(tura.get("created_at")), _czas(nastepna.get("created_at"))
        if t0 and t1 and timedelta(0) <= t1 - t0 <= OKNO_SPRZECIWU:
            tekst = nastepna.get("user_text") or ""
            m = _SPRZECIW_RE.search(_plain(tekst))
            if _NIE_PRZECINEK_RE.search(tekst):
                powody.append(f"sprzeciw: nie, (tura #{nastepna['id']})")
            elif m:
                powody.append(f"sprzeciw: {m.group(1)} (tura #{nastepna['id']})")
            else:
                p = podobienstwo(tura.get("user_text"), tekst)
                if p >= PROG_POWTORZENIA:
                    powody.append(f"powtorzenie {p:.2f} (tura #{nastepna['id']})")

    # 4. rozkaz zakończony samym tekstem
    slowa = _plain(tura.get("user_text")).split()
    if (slowa and slowa[0] in ROZKAZY and not s.get("skrot")
            and not (s.get("narzedzia") or [])):
        powody.append(f"rozkaz_bez_narzedzia: {slowa[0]}")

    # 5. SPÓR: użytkownik pisze dalej, a nowego polecenia nie wydaje (27k)
    ile_sporu = _spor(tura, kolejne, poprzednie)
    if ile_sporu >= MIN_SPOR:
        powody.append(f"spór: {ile_sporu} wiadomości bez nowego polecenia")

    # 6. UPÓR: agent powtarza to samo wywołanie (27k)
    upor = _upor(tura, kolejne, poprzednie)
    if upor is not None:
        powody.append(f"upór: {upor[2]}× to samo narzędzie ({upor[0]} {upor[1]})")
    return powody


def _ten_czat(tury, i, chat_id):
    """(tury tego czatu PRZED i, tury tego czatu PO i) — wejście sygnałów 5 i 6.

    ZNANE OGRANICZENIE: `poprzednie` sięga tylko do początku bieżącego przebiegu
    (`get_tury_po(ostatnia)`), więc tura leżąca na granicy przebiegu może wyjść
    jako „pierwsza” w ciągu, choć w bazie ma wcześniejszą parę. Spór i upór
    trwają 5–10 min, a przegląd idzie raz na dobę, więc trafienie w granicę jest
    rzadkie; przebieg ponowny 27k widzi całą tabelę."""
    przed = [t for t in tury[:i] if t["chat_id"] == chat_id]
    po = [t for t in tury[i + 1:] if t["chat_id"] == chat_id]
    return przed, po


async def przejrzyj(chat_ustawien, teraz=None):
    """Ocenia tury od ostatnio ocenionej; zwraca (przejrzano, kandydatów).
    `chat_ustawien` — czat, pod którym w `settings` leży znacznik postępu."""
    teraz = teraz or datetime.now(timezone.utc)
    ostatnia = int(await db.get_setting(chat_ustawien, KLUCZ_OSTATNIEJ, 0) or 0)
    tury = await db.get_tury_po(ostatnia)
    przejrzano = kandydatow = 0
    for i, tura in enumerate(tury):
        t0 = _czas(tura["created_at"])
        if t0 is not None and teraz - t0 < OKNO_SPRZECIWU:
            break                      # okno sprzeciwu jeszcze trwa — następny przebieg
        przed, po = _ten_czat(tury, i, tura["chat_id"])
        powody = sygnaly(tura, po[0] if po else None, kolejne=po, poprzednie=przed)
        if powody:
            sygnal = next((int(x) for x in re.findall(r"tura #(\d+)", "; ".join(powody))),
                          tura["id"])
            kid = await db.add_kandydat_auto(
                tura["chat_id"], tura["id"], tura["user_text"], opis_narzedzi(tura),
                "; ".join(powody), sygnal)
            if kid is not None:
                kandydatow += 1
        przejrzano += 1
        ostatnia = tura["id"]
        await db.set_setting(chat_ustawien, KLUCZ_OSTATNIEJ, ostatnia)
    logger.info("AUTOPOPRAWKI: przejrzano %d, kandydatów %d", przejrzano, kandydatow)
    return przejrzano, kandydatow


async def przebieg_wsteczny(chat_ustawien):
    """Jednorazowy przegląd WSZYSTKICH tur przy pierwszym starcie z 27b.
    Znacznik `autopoprawki_wstecz=done` w `settings` — drugi start nic nie robi
    (zwraca None). Zakres wynika ze znacznika postępu: przy pierwszym starcie go
    nie ma, więc `przejrzyj` bierze tury od początku tabeli (retencja 30 dni)."""
    if await db.get_setting(chat_ustawien, KLUCZ_WSTECZ) == "done":
        return None
    logger.info("AUTOPOPRAWKI: przebieg wsteczny — start")
    wynik = await przejrzyj(chat_ustawien)
    await db.set_setting(chat_ustawien, KLUCZ_WSTECZ, "done")
    return wynik


async def przebieg_ponowny_27k(chat_ustawien, teraz=None):
    """27k(5): JEDNORAZOWY ponowny przegląd całej tabeli `tury` sygnałami 5 i 6
    oraz rozszerzonymi `ODMOWY`/`SPRZECIWY`. Znacznik `autopoprawki_ponownie_27k`
    w `settings` — drugi start zwraca None.

    Znacznika postępu (`autopoprawki_ostatnia_tura`) NIE rusza: ocenę bieżących
    tur prowadzi dalej `przejrzyj`. Tury, które MAJĄ już wiersz w `korekty`
    (w dowolnym statusie), są pomijane — były ocenione ręcznie w przeglądzie
    i drugi kandydat na tę samą turę to tylko szum. Tury młodsze niż okno uporu
    zostawiamy nocnemu przebiegowi: ich ciąg może być jeszcze niekompletny."""
    if await db.get_setting(chat_ustawien, KLUCZ_PONOWNY_27K) == "done":
        return None
    teraz = teraz or datetime.now(timezone.utc)
    tury = await db.get_tury_po(0)
    ocenione = await db.tury_z_korekta()
    przejrzano = kandydatow = 0
    for i, tura in enumerate(tury):
        t0 = _czas(tura["created_at"])
        if t0 is not None and teraz - t0 < OKNO_UPORU:
            break
        przejrzano += 1
        if tura["id"] in ocenione:
            continue
        przed, po = _ten_czat(tury, i, tura["chat_id"])
        powody = sygnaly(tura, po[0] if po else None, kolejne=po, poprzednie=przed)
        if not powody:
            continue
        sygnal = next((int(x) for x in re.findall(r"tura #(\d+)", "; ".join(powody))),
                      tura["id"])
        kid = await db.add_kandydat_auto(
            tura["chat_id"], tura["id"], tura["user_text"], opis_narzedzi(tura),
            "; ".join(powody), sygnal)
        if kid is not None:
            kandydatow += 1
    await db.set_setting(chat_ustawien, KLUCZ_PONOWNY_27K, "done")
    logger.info("AUTOPOPRAWKI 27k: przegląd ponowny — przejrzano %d, kandydatów %d",
                przejrzano, kandydatow)
    return przejrzano, kandydatow
