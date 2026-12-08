"""Pierwsze narzędzie: zadania, przypomnienia, notatki, pomysły."""
import difflib
import logging
import re
import unicodedata
from datetime import datetime, time, timezone, timedelta

import aiosqlite

import config
import database as db
import polityka
from .base import Tool, register

logger = logging.getLogger(__name__)

ICON = {"task": "✅", "reminder": "⏰", "note": "📝", "idea": "💡"}


# --- JEDEN NUMER DLA FAKTURY -------------------------------------------------
# Zadanie „Zapłać fakturę …” to przypomnienie faktury, a nie osobna rzecz. Numer
# zadania nie pojawia się nigdzie w komunikatach — wszędzie, gdzie użytkownik widzi
# takie zadanie, świeci numer FAKTURY. Rozpoznanie idzie po powiązaniu w bazie
# (invoices.reminder_task_id), nigdy po treści tekstu ani po kategorii.

async def _mapa_faktur():
    """{task_id: invoice_id}. Pusty słownik, gdy odczyt padnie — lista ma się
    pokazać nawet wtedy, tylko ze starymi numerami."""
    try:
        return await db.get_invoice_task_map()
    except Exception:
        logger.exception("Nie udało się pobrać mapy faktur — numery zadań bez zamiany")
        return {}


def _num(item_id, faktury=None):
    """Numer POKAZYWANY użytkownikowi: faktura ma swój, reszta zostaje przy id zadania."""
    return (faktury or {}).get(item_id, item_id)


def _to_utc(value):
    """Każdy ISO timestamp normalizujemy do UTC, by porównania w bazie były spójne."""
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=config.TIMEZONE)
    return dt.astimezone(timezone.utc).isoformat()


def _reanchor_iso(value):
    """ISO od modelu → UTC, ale z offsetem PRZEKOTWICZONYM na config.TIMEZONE.

    Z timestampu bierzemy WYŁĄCZNIE część naiwną (datę i godzinę ścienną), a strefę
    doklejamy z konfiguracji. Offset wygenerowany przez model — +01:00, +02:00, „Z”,
    cokolwiek — ląduje w koszu. Powód: model potrafi podać poprawną godzinę ścienną
    z błędnym offsetem, a wtedy „na jedenastą” zapisuje się jako 10:00 albo 12:00
    czasu lokalnego. Godzina, którą wypowiedział użytkownik, jest godziną w strefie
    z konfiguracji — i tylko tak ją interpretujemy.

    Zwraca None, gdy nie da się sparsować."""
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (ValueError, TypeError):
        return None
    naiwny = dt.replace(tzinfo=None)                  # tniemy offset od modelu
    return naiwny.replace(tzinfo=config.TIMEZONE).astimezone(timezone.utc).isoformat()


def _fmt(row, faktury=None):
    item_id, type_, content, due_at, category, _prio = row
    line = f"{ICON.get(type_, '•')} #{_num(item_id, faktury)} {content}"
    if due_at:
        local = datetime.fromisoformat(due_at).astimezone(config.TIMEZONE)
        line += f"  🕒 {local.strftime('%d.%m %H:%M')}"
    if category:
        line += f"  🏷 {category}"
    return line


def _fmt_done(row, faktury=None):
    item_id, type_, content, done_at, category = row[:5]
    line = f"✅ #{_num(item_id, faktury)} {content}"
    if done_at:
        local = datetime.fromisoformat(done_at).astimezone(config.TIMEZONE)
        line += f"  ✓ {local.strftime('%d.%m %H:%M')}"
    if category:
        line += f"  🏷 {category}"
    return line


# ----------------------------- handlery -----------------------------

# Treść będąca samym czasownikiem ("Przypomnij") — GPT czasem bierze komendę za nazwę.
_BARE_SNOOZE = re.compile(r"^(przypom\w*|remind\w*|prze[łl][oó][żz]\w*|przesu[nń]\w*|snooze)$",
                          re.IGNORECASE)


async def add_task(ctx, type, content, due_at=None, category=None, priority="normal", recur=None):
    # Samo przekotwiczenie offsetu. Tekstu użytkownika NIE parsujemy tu jako pierwszego
    # kroku: _parse_when nie rozumie pełnych dat („25 sierpnia”) i zgubiłoby je.
    due = _reanchor_iso(due_at)
    # Cykl założony PO godzinie wystąpienia („codziennie o 8” o 12:11) zaczyna od
    # następnego wystąpienia — inaczej pierwsze nękanie idzie natychmiast (18.09.2026).
    if recur and due:
        teraz = datetime.now(timezone.utc).isoformat()
        while due <= teraz:
            nastepne = db._next_occurrence(due, recur)
            if not nastepne:
                break
            due = nastepne
    chat_id = ctx["chat_id"]
    text = ctx.get("text", "")

    # BEZPIECZNIK DUPLIKATÓW: GPT woła add_task, gdy powinien snooze_task.
    # Pomijany, gdy użytkownik jawnie chce NOWE ("nowe przypomnienie ...") albo przy cyklu.
    if type in ("reminder", "task") and not recur and not re.search(r"\bnow[ey]\b", text, re.IGNORECASE):
        c = (content or "").strip()
        # 1) sama komenda zamiast treści ("Przypomnij") → to przełożenie nękającego
        if _BARE_SNOOZE.match(c):
            if due:
                nag = await db.find_open_reminder(chat_id, None)
                if nag:
                    return await snooze_task(ctx, due_at=due, id=nag[0])
            return "Co mam przypomnieć? Podaj treść, np. „przypomnij o fakturze o 15”."
        # 2) podobna treść już aktywna → przełóż istniejące, zero duplikatu.
        #
        # Ten sam miernik, co przy odhaczaniu: _kandydaci + _wybierz z _PROG/_MARGIN,
        # zawężone do domeny 'reminder' (pozycje list nie są przypomnieniami).
        # Dotąd stało tu własne _podobne: zawieranie albo ratio ≥ 0.8 na CAŁYM
        # stringu. Ten próg nie łączył „zapłacić fakturę” z „Zapłać fakturę: Your
        # latest bill is here” (ratio 0.50) i powstawał DRUGI nękający wpis o tej
        # samej fakturze — pomyłka nowe-vs-przelozenie-01, klasa „zły stan w bazie”
        # z audytu 09.10. _score liczy też słowo po słowie (tasks.py:386-391), więc
        # tę parę wycenia na ~0.84, czyli powyżej _PROG.
        #
        # Przy remisie NIE zgadujemy: pytamy, które przełożyć, i podajemy drogę do
        # założenia nowego. Milcząco wybrany „najlepszy” kandydat przesuwałby
        # losowe przypomnienie.
        if due:
            kand = [k for k in await _kandydaci(chat_id, c) if k[1] == "reminder"]
            trafne = [k for k in kand if k[0] >= _PROG]
            if trafne:
                trafne, pewne = _wybierz(trafne, text)
                faktury = await _mapa_faktur()
                if pewne:
                    rid, rcontent = trafne[0][2], trafne[0][3]
                    resp = await snooze_task(ctx, due_at=due, id=rid)
                    if _plain(c) != _plain(rcontent):
                        nr = _num(rid, faktury)
                        resp += (f"\n(uznałem „{c}” za to samo, co #{nr} {rcontent} — "
                                 f"jeśli to miało być NOWE, napisz: nowe przypomnienie {c})")
                    return resp
                return (_ask_which(c, trafne, akcja="zakładam nowego",
                                   wzor="„#{id} przypomnij o 12”", faktury=faktury)
                        + f"\nJeśli to miało być NOWE, napisz: nowe przypomnienie {c}")

    # Przypomnienia/zadania z terminem ponawiamy aż do potwierdzenia — KIEDY,
    # decyduje polityka (S1, 20.11.2026); kolumna niesie tylko „powtórki włączone”.
    repeat = (polityka.ZNACZNIK_POWTOREK
              if (type in ("reminder", "task") and due) else None)
    new_id = await db.add_task(
        ctx["chat_id"], ctx.get("text", content), type, content, due, category, priority,
        repeat, recur
    )
    msg = "Zapisane:\n" + _fmt((new_id, type, content, due, category, priority))
    if recur:
        opis = "codziennie" if recur == "daily" else _recur_label(recur)
        msg += (f"\n🔁 Cykl: {opis} — "
                f"{polityka.opis_polityki_dla_uzytkownika(polityka.NAWYK)}; "
                "„odwołaj” kończy cykl.")
    elif repeat:
        msg += f"\n({polityka.opis_polityki_dla_uzytkownika(polityka.UZYTKOWNIKA)})"
    return msg


_DOW = {"mon": "poniedziałki", "tue": "wtorki", "wed": "środy", "thu": "czwartki",
        "fri": "piątki", "sat": "soboty", "sun": "niedziele"}


def _recur_label(recur):
    """Czytelny opis cyklu dla użytkownika."""
    if recur == "daily":
        return "codziennie"
    if recur.startswith("weekly:"):
        return f"w {_DOW.get(recur.split(':')[1], recur)}"
    return recur


async def list_tasks(ctx, scope="today", day=None):
    tz = config.TIMEZONE
    faktury = await _mapa_faktur()
    if scope == "done":
        now = datetime.now(tz)
        start = datetime.combine(now.date(), time(0, 0, 0), tzinfo=tz)
        rows = await db.get_done_tasks(
            ctx["chat_id"], start.astimezone(timezone.utc).isoformat())
        if not rows:
            return "Dziś jeszcze nic nie odhaczyłeś."
        return "✅ Zrobione dziś:\n" + "\n".join(_fmt_done(r, faktury) for r in rows)
    if scope == "recurring":
        rows = await db.get_recurring_tasks(ctx["chat_id"])
        if not rows:
            return "Nie masz przypomnień cyklicznych."
        out = []
        for rid, content, due, recur in rows:
            line = f"🔁 #{_num(rid, faktury)} {content} — {_recur_label(recur)}"
            if due:
                local = datetime.fromisoformat(due).astimezone(tz)
                line += f"  🕒 {local.strftime('%H:%M')} (najbliższe {local.strftime('%d.%m')})"
            out.append(line)
        return "🔁 Cykliczne:\n" + "\n".join(out)
    if scope == "all":
        rows = await db.get_open_tasks(ctx["chat_id"])
        if not rows:
            return "Nie masz otwartych zadań. 🎉"
        return "🗂 Otwarte:\n" + "\n".join(_fmt(r, faktury) for r in rows)
    # konkretny dzień: 'jutro' albo podana data YYYY-MM-DD
    if scope == "tomorrow" or day:
        if day:
            try:
                d = datetime.fromisoformat(day).date()
            except ValueError:
                d = (datetime.now(tz) + timedelta(days=1)).date()
        else:
            d = (datetime.now(tz) + timedelta(days=1)).date()
        is_tomorrow = d == (datetime.now(tz) + timedelta(days=1)).date()
        label = "Jutro" if is_tomorrow else d.strftime("%d.%m")
        start = datetime.combine(d, time(0, 0, 0), tzinfo=tz)
        end = datetime.combine(d, time(23, 59, 59), tzinfo=tz)
        rows = await db.get_tasks_for_day(
            ctx["chat_id"],
            start.astimezone(timezone.utc).isoformat(),
            end.astimezone(timezone.utc).isoformat())
        # Cykliczne bez wiersza na ten dzień — mark_done tworzy następne wystąpienie
        # dopiero po odhaczeniu bieżącego (19.09.2026: „co mam jutro” gubiło
        # melatoninę 21:00). Projekcja z recur, bez zapisu do bazy.
        cykl = []
        for rid, content, due, recur in await db.get_recurring_tasks(ctx["chat_id"]):
            if not due:
                continue
            local = datetime.fromisoformat(due).astimezone(tz)
            delta = (d - local.date()).days
            if delta <= 0:
                continue
            if recur == "daily" or (recur.startswith("weekly:") and delta % 7 == 0):
                cykl.append(f"🔁 #{_num(rid, faktury)} {content}  🕒 "
                            f"{d.strftime('%d.%m')} {local.strftime('%H:%M')}")
        if not rows and not cykl:
            return f"Na {label.lower()} nic nie masz zaplanowane."
        czesci = []
        if rows:
            czesci.append(f"📅 {label}:\n" + "\n".join(_fmt(r, faktury) for r in rows))
        if cykl:
            czesci.append("🔁 Cykliczne:\n" + "\n".join(cykl))
        return "\n".join(czesci)
    # domyślnie: dziś + zaległe
    now = datetime.now(tz)
    end = datetime.combine(now.date(), time(23, 59, 59), tzinfo=tz)
    rows = await db.get_today_tasks(ctx["chat_id"], end.astimezone(timezone.utc).isoformat())
    # Faktury z terminem PRZYSZŁYM: get_today_tasks tnie po „due_at <= koniec dnia”,
    # więc faktura z terminem 30.09 znikała z widoku na kilka tygodni. Pieniądze do
    # zapłaty mają być widoczne cały czas — dokładamy je osobną sekcją, żeby nie
    # udawać, że są „na dziś”.
    pozniej = [r for r in await db.get_invoice_open_tasks(ctx["chat_id"])
               if r[0] not in {x[0] for x in rows}]
    if not rows and not pozniej:
        return ("Na dziś i zaległe — pusto. Napisz „lista wszystkie”, "
                "żeby zobaczyć też zadania bez terminu.")
    czesci = []
    if rows:
        czesci.append("📅 Na dziś / zaległe:\n"
                      + "\n".join(_fmt(r, faktury) for r in rows))
    if pozniej:
        czesci.append("💳 Faktury z terminem później:\n"
                      + "\n".join(_fmt(r, faktury) for r in pozniej))
    return "\n".join(czesci)


async def _kandydaci_przypomnien(chat_id, query):
    """Kandydaci z domeny 'reminder' nad progiem, najlepszy pierwszy.

    Jedno miejsce liczenia dopasowania dla _resolve i snooze_task. Osobne
    implementacje już raz się rozjechały — add_task miał własne _podobne
    (zawieranie albo ratio >= 0.8), które nie łączyło „zapłacić fakturę”
    z „Zapłać fakturę: …” i tworzyło duplikat (audyt 09.10.2026)."""
    return [k for k in await _kandydaci(chat_id, query)
            if k[1] == "reminder" and k[0] >= _PROG]


def _pewny_kandydat(kand):
    """Czoło listy rozstrzygnięte: jeden kandydat albo wyraźna przewaga."""
    return bool(kand) and (len(kand) == 1 or (kand[0][0] - kand[1][0]) >= _MARGIN)


def _z_zawierania(k, query):
    """Czy ten kandydat wygrał WYŁĄCZNIE przez zawieranie, a nie tożsamość.

    _score daje 0.95 na kroku 2 (tasks.py:445-446: jedno _plain jest podnapisem
    drugiego, min. 4 znaki). Przy tożsamości napisów krok 1 zwraca 1.0, więc
    0.95 samo w sobie już znaczy „inna treść” — porównanie _plain zostawiam
    jawnie, bo to ono jest tu warunkiem z definicji, nie liczba."""
    return k[0] == 0.95 and _plain(query) != _plain(k[3])


def _pytanie_nowe_czy_przelozenie(k, query, nowy_termin, faktury=None):
    """Zawieranie + nowy termin = dwie sensowne intencje. Nie wybieramy za
    użytkownika; podajemy dokładne frazy, które realizują każdą z nich.

    Obie podpowiedzi muszą działać bez dalszego zgadywania: „#N przypomnij o HH”
    idzie na snooze_task z jawnym id (ścieżka nietknięta przez ten bezpiecznik),
    a „nowe przypomnienie …” omija bezpiecznik anty-duplikat w add_task, bo ten
    pomija się przy \\bnow[ey]\\b w tekście (tasks.py:121)."""
    nr = _num(k[2], faktury)
    godzina = "?"
    try:
        godzina = (datetime.fromisoformat(nowy_termin)
                   .astimezone(config.TIMEZONE).strftime("%H:%M"))
    except (ValueError, TypeError):
        pass
    return (f"Masz #{nr} {k[3]}. Przełożyć je na {godzina} "
            f"(napisz „#{nr} przypomnij o {godzina}”), czy to NOWE przypomnienie "
            f"„{query}” (napisz „nowe przypomnienie {query} o {godzina}”)?")


def _na_sciane_zegara(iso):
    """UTC → ten sam moment zapisany jako ściana zegara w config.TIMEZONE.

    Potrzebne, gdy gotowy termin przekazujemy do add_task: ono woła
    _reanchor_iso (tasks.py:53-71), a to bierze z timestampu WYŁĄCZNIE część
    naiwną i dokleja strefę z konfiguracji. _reanchor_iso NIE jest więc
    idempotentne — podanie mu stringa w UTC przesunęłoby termin o offset
    strefy (w BST o godzinę). Po przeliczeniu na ścianę zegara add_task
    odtwarza dokładnie ten sam moment."""
    if not iso:
        return None
    try:
        return datetime.fromisoformat(str(iso)).astimezone(config.TIMEZONE).isoformat()
    except (ValueError, TypeError):
        return None


async def _resolve(chat_id, id, query):
    """Ustal, którego PRZYPOMNIENIA dotyczy komenda → (id, content).
    Kolejność: jawne id → dopasowanie tym samym miernikiem, co przy odhaczaniu
    (łapie odmiany i fonetykę: 'melatonine' → 'melatonina') → to, które nęka.
    Listy zakupów tu nie wchodzą — snooze dotyczy wyłącznie przypomnień."""
    if id is not None:
        return int(id), None
    if query:
        kand = await _kandydaci_przypomnien(chat_id, query)
        if _pewny_kandydat(kand):
            return kand[0][2], kand[0][3]
        # Query podane, ale nic pewnego → NIE przekładamy nękającego. Inaczej
        # „przełóż płatność za serwer” po cichu przesunęłoby melatoninę.
        return (None, None)
    # Bez query → to, które właśnie nęka (odpowiedź na ping).
    found = await db.find_open_reminder(chat_id, None)
    return found if found else (None, None)


async def _pick_list(chat_id, verb):
    """Komunikat z ponumerowaną listą otwartych przypomnień (zamiast ślepego 'podaj numer')."""
    rows = await db.get_open_reminders(chat_id)
    if not rows:
        return f"Nie masz teraz aktywnych przypomnień do {verb}."
    faktury = await _mapa_faktur()
    lst = "\n".join(f"#{_num(r[0], faktury)} {r[1]}" for r in rows)
    return (f"Które {verb}? Podaj numer, np. „#{_num(rows[0][0], faktury)} załatwione”.\n"
            f"Aktywne przypomnienia:\n{lst}")


async def _rozstrzygnij_numer(chat_id, numer, z_weryfikacja=False):
    """Czym jest „#N” podane przez użytkownika.

    Zwraca ('faktura', inv) | ('zadanie', None) | ('kolizja', (inv, zadanie)).
    Numer FAKTURY ma pierwszeństwo, bo to jedyny numer, jaki użytkownik widzi.
    Numer zadania nadal działa jako wejście (zgodność wstecz) i wygrywa, gdy N nie
    jest numerem niezapłaconej faktury. Gdy N jest jednym i drugim — pytamy,
    zamiast po cichu zamknąć nie tę rzecz. ``z_weryfikacja`` — patrz
    ``db.get_unpaid_invoice_by_id`` (27i: tylko odhaczanie)."""
    faktura = await db.get_unpaid_invoice_by_id(numer, z_weryfikacja)
    if not faktura:
        return "zadanie", None
    zadanie = await db.get_open_task(chat_id, numer)
    if zadanie and zadanie[0] != faktura.get("reminder_task_id"):
        return "kolizja", (faktura, zadanie)
    return "faktura", faktura


def _pytanie_o_kolizje(numer, faktura, zadanie):
    return (f"„#{numer}” pasuje do dwóch różnych rzeczy — nie zgaduję:\n"
            f"💳 faktura #{faktura['id']} {faktura['subject']}\n"
            f"{ICON.get(zadanie[1], '•')} zadanie „{zadanie[2]}”\n"
            f"Napisz „zapłacone #{numer}” (faktura) albo nazwij zadanie "
            f"(np. „{zadanie[2]} zrobione”).")


async def _zamknij_fakture(chat_id, faktura):
    """Faktura I jej przypomnienie w JEDNEJ operacji — o to chodzi w „jeden numer”."""
    from .invoices import dopisek_poprzedniego_statusu
    result = await db.mark_invoice_paid_and_close_reminder(faktura["id"])
    if result["status"] == "not_found":
        raise RuntimeError(f"Nie istnieje faktura #{faktura['id']}")
    return (f"✅ Zapłacone: #{faktura['id']} {faktura['subject']}"
            + dopisek_poprzedniego_statusu(faktura))


# ----------------------------- rdzeń dopasowania -----------------------------
# Jedno miejsce, w którym rozstrzyga się „o czym mówi użytkownik”. Wcześniej każda
# ścieżka miała własną logikę: SQL LIKE (literalny), pętla po słowach i ślepy fallback
# na przypomnienia. Stąd 16.07: „keczup” nie trafił w „ketchup” i pokazała się
# melatonina. Teraz: obie domeny są sprawdzane tym samym miernikiem, żadna nie ma
# pierwszeństwa, a remis = pytanie zamiast zgadywania.

_PROG = 0.75      # minimum, by w ogóle być kandydatem ("keczup"/"ketchup" = 0.77)
_MARGIN = 0.05    # o tyle najlepszy musi wyprzedzać drugiego, żeby działać bez pytania
_BLISKO = 0.50    # poniżej progu, ale warte pokazania jako „może o to chodziło”

# Czasowniki zakupowe. UWAGA: używane WYŁĄCZNIE do rozstrzygania remisu, nigdy do
# ograniczania wyszukiwania — twardy filtr po tym słowie gubi przypomnienia
# („kupiłem prezent dla Anity” to przypomnienie, nie pozycja listy).
_LIST_HINTS = re.compile(
    r"\b(kupi\w*|zabra\w*|spakowa\w*|zapakowa\w*|wzi[ąa][łl]\w*|bought|packed)\b",
    re.IGNORECASE)


def _plain(value):
    """Bez ogonków i interpunkcji: 'Śmietanka 36%' → 'smietanka 36'.
    Whisper zapisuje raz 'mięso', raz 'mieso' — to ta sama rzecz."""
    t = unicodedata.normalize("NFKD", (value or "").casefold())
    t = "".join(ch for ch in t if not unicodedata.combining(ch))
    return " ".join(re.findall(r"[a-z0-9]+", t))


def _score(query, content):
    """0..1 — jak bardzo 'query' pasuje do treści pozycji."""
    q = (query or "").casefold().strip()
    c = (content or "").casefold().strip()
    if not q or not c:
        return 0.0
    qp, cp = _plain(q), _plain(c)
    # 1) to samo — także gdy Whisper zgubił ogonki ('mieso mielone' = 'mięso mielone')
    if qp and qp == cp:
        return 1.0
    # 2) zawieranie ('mięso' ⊂ 'mięso mielone'); min. 4 znaki, by krótkie cząstki
    #    nie łapały wszystkiego
    if qp and cp and min(len(qp), len(cp)) >= 4 and (qp in cp or cp in qp):
        return 0.95
    # 3) różnica w CAŁYM słowie = inna rzecz, choćby napisy były podobne:
    #    'witamina C' vs 'witamina D' = 0.90, '36%' vs '30%' = 0.92.
    #    Liczone na formie Z OGONKAMI — po ich zdjęciu 'wódka' i 'woda' zrobiłyby
    #    się sztucznie podobne (0.67 → 0.89) i wódka odhaczyłaby wodę.
    qt, ct = q.split(), c.split()
    if len(qt) == len(ct):
        for a, b in zip(qt, ct):
            if a != b and difflib.SequenceMatcher(None, a, b).ratio() < _PROG:
                return 0.0
    calosc = difflib.SequenceMatcher(None, q, c).ratio()
    # 4) słowo po słowie — ratuje krótkie query w długiej nazwie
    #    ('faktura' w 'Zapłać fakturę QuickFile od ExampleAccountants': całość ≈ 0.3,
    #     ale słowo 'faktura'→'fakturę' = 0.86)
    slowa = sum(max(difflib.SequenceMatcher(None, a, b).ratio() for b in ct)
                for a in qt) / len(qt)
    return max(calosc, slowa * 0.94)


def _duplikat(nowa, istniejaca):
    """Czy dopisywana pozycja to ta sama rzecz, co już na liście.
    Celowo WĘŻSZE niż _score: 'mleko' i 'mleko kozie' to dwie osobne pozycje,
    choć przy odhaczaniu jedna pasuje do drugiej."""
    a, b = _plain(nowa), _plain(istniejaca)
    if not a or not b:
        return False
    if a == b:                       # 'mieso' = 'mięso'
        return True
    if len(a.split()) != len(b.split()):
        return False
    return _score(nowa, istniejaca) >= _PROG    # 'keczup' = 'ketchup', bez słownika


# ----------------------------- nazwy list -----------------------------
# GPT bywa niekonsekwentny: 15.07 o 10:43 na gołe „ketchup” wymyślił listę
# „spożywcza”, a 61 sekund później dopisał do „zakupy spożywcze”. Pozycja wylądowała
# na liście, której nie widać, dopóki nie poprosisz o WSZYSTKIE listy. Promptem tego
# nie da się wymusić — rozstrzygamy w kodzie: przed zapisem sprowadzamy nazwę do
# rdzenia i sprawdzamy, czy taka lista już istnieje.

_LIST_FILLER = {"lista", "listy", "liscie", "zakupy", "zakup", "zakupowa",
                "zakupowe", "zakupowy", "rzeczy"}

_PROG_LISTY = 0.90     # nazwy list scalamy tylko przy bardzo pewnym trafieniu
_MARGIN_LISTY = 0.08   # i tylko gdy druga w kolejce jest wyraźnie dalej


def _rdzen_slowa(word):
    """Obcina polskie końcówki fleksyjne: spożywcza/spożywcze → spozywcz.
    Warunek len>=4 chroni krótkie nazwy ('targ' zostaje 'targ')."""
    for koncowka in ("owego", "owej", "owych", "owym", "owe", "owa", "owy",
                     "ego", "ej", "ie", "ych", "a", "e", "y", "i"):
        if word.endswith(koncowka) and len(word) - len(koncowka) >= 4:
            return word[:-len(koncowka)]
    return word


def _rdzen_listy(value):
    """Nazwa listy → rdzeń: 'Zakupy spożywcze' i 'spożywcza' → 'spozywcz'.
    Słowa-wypełniacze ('lista', 'zakupy') odpadają, bo nie odróżniają list."""
    slowa = [w for w in _plain(value).split() if w not in _LIST_FILLER]
    if not slowa:                       # sama 'zakupy' → zostaw, to pełna nazwa
        slowa = _plain(value).split()
    return " ".join(_rdzen_slowa(w) for w in slowa)


def _list_name_score(a, b):
    ra, rb = _rdzen_listy(a), _rdzen_listy(b)
    if not ra or not rb:
        return 0.0
    if ra == rb:
        return 1.0
    if ra in rb or rb in ra:
        return 0.95
    return difflib.SequenceMatcher(None, ra, rb).ratio()


def _scal_nazwe_listy_z_kategorii(list_name, kategorie):
    """Czysta część scalania nazwy, działająca na przekazanym snapshotcie."""
    if not list_name:
        return list_name
    for kat in kategorie:
        if kat.casefold().strip() == list_name.casefold().strip():
            return kat
    oceny = sorted(((_list_name_score(list_name, kat), kat) for kat in kategorie),
                   reverse=True)
    if not oceny:
        return list_name
    najlepsza, kat = oceny[0]
    druga = oceny[1][0] if len(oceny) > 1 else 0.0
    if najlepsza >= _PROG_LISTY and (najlepsza - druga) >= _MARGIN_LISTY:
        return kat
    return list_name


async def _scal_nazwe_listy(chat_id, list_name):
    """Zwraca nazwę ISTNIEJĄCEJ listy, jeśli podana to jej oczywity wariant.
    Inaczej zwraca nazwę bez zmian (czyli powstaje nowa lista — to poprawne)."""
    rows = await db.get_list_items(chat_id, None)
    kategorie = sorted({r[2] for r in rows if r[2]})
    return _scal_nazwe_listy_z_kategorii(list_name, kategorie)


async def _kandydaci(chat_id, query):
    """Wszystkie otwarte pozycje z OBU domen, posortowane po dopasowaniu.
    Krotka: (score, domena, id, treść, kategoria); domena: 'reminder' albo 'list'.
    Źródło przypomnień to get_open_tasks (NIE get_open_reminders — tamta ma
    'due_at IS NOT NULL' i zgubiłaby zadania bez terminu)."""
    out = []
    for row in await db.get_open_tasks(chat_id):        # id, type, content, due_at, cat, prio
        out.append((_score(query, row[2]), "reminder", row[0], row[2], None))
    for iid, content, kat in await db.get_list_items(chat_id, None):
        out.append((_score(query, content), "list", iid, content, kat))
    out.sort(key=lambda k: -k[0])
    return out


def _na_czolo(trafne, k):
    return [k] + [x for x in trafne if x[2] != k[2]]


def _wybierz(trafne, text, list_name=None):
    """(kandydaci, czy_pewne). Remis rozstrzyga najpierw wskazana lista, potem
    czasownik zakupowy — ale obie domeny były już przeszukane, więc nic nie ginie."""
    if len(trafne) == 1:
        return trafne, True
    if (trafne[0][0] - trafne[1][0]) >= _MARGIN:
        return trafne, True
    remis = [k for k in trafne if (trafne[0][0] - k[0]) < _MARGIN]
    # 1) użytkownik nazwał listę („zakupy spożywcze, ketchup kupiony”)
    if list_name:
        z_listy = [k for k in remis
                   if k[1] == "list" and _list_name_score(list_name, k[4] or "") >= _PROG]
        if len(z_listy) == 1:
            return _na_czolo(trafne, z_listy[0]), True
    # 2) czasownik zakupowy → pozycja listy wygrywa z przypomnieniem
    #    („mięso kupione” przy „mięso mielone” na liście i „wyjąć mięso od Gośki”)
    if _LIST_HINTS.search(text or ""):
        z_listy = [k for k in remis if k[1] == "list"]
        if len(z_listy) == 1:
            return _na_czolo(trafne, z_listy[0]), True
    return trafne, False


def _linia(k, faktury=None):
    _score_, dom, iid, content, kat = k
    return (("🛒 " if dom == "list" else "⏰ ") + f"#{_num(iid, faktury)} {content}"
            + (f"  🏷 {kat}" if kat else ""))


def _etykieta(k):
    """Treść do potwierdzenia — z nazwą listy, żeby było widać, co dokładnie zeszło."""
    return k[3] + (f"  🏷 {k[4]}" if k[4] else "")


def _ask_which(query, kand, akcja="odhaczam", wzor="„#{id} załatwione”", faktury=None):
    """Niepewne dopasowanie → pokazujemy TYCH kandydatów (z ich domeną), a nie
    losową listę przypomnień."""
    lines = "\n".join(_linia(k, faktury) for k in kand[:6])
    co = f" przy „{query}”" if query else ""
    return (f"Nie {akcja} sam — nie jestem pewien, o które chodzi{co}.\n"
            f"{lines}\n"
            f"Napisz np. " + wzor.format(id=_num(kand[0][2], faktury)))


def _bez_potwierdzenia(k, faktury=None):
    """Wiadomo, o którą pozycję chodzi, ale w wiadomości nie padło słowo
    potwierdzenia (np. użytkownik dyktował poprawkę, nie odhaczenie).
    Mów prawdziwy powód — komunikat o 'niepewności' był tu kłamstwem."""
    return (f"Znalazłem: {_linia(k, faktury)}\n"
            f"Nie odhaczam bez potwierdzenia — napisz „#{_num(k[2], faktury)} załatwione”.")


def _brak_dopasowania(query, kand, faktury=None):
    """Nic nie pasuje — mówimy to wprost i podpowiadamy najbliższe trafienia
    z właściwej domeny, zamiast wysypywać przypomnienia."""
    bliskie = [k for k in kand if k[0] >= _BLISKO][:3]
    msg = f"Nie znalazłem „{query}” — ani na listach, ani wśród przypomnień."
    if bliskie:
        msg += ("\nNajbliższe:\n" + "\n".join(_linia(k, faktury) for k in bliskie)
                + f"\nJeśli o to chodzi — napisz „#{_num(bliskie[0][2], faktury)} załatwione”.")
    return msg


# Słowa sygnalizujące PRZEŁOŻENIE (nie odhaczenie), PO POLSKU I ANGIELSKU — Whisper
# potrafi zapisać polską komendę po angielsku. GPT czasem mimo to woła complete_task —
# bezpiecznik w complete_task przechwytuje to na poziomie kodu, niezależnie od modelu.
# przypom(?!nien) / remind(?!er): czasowniki tak, rzeczowniki „przypomnienie/reminder" nie.
_SNOOZE_HINTS = re.compile(
    r"\b(przypom(?!nien)\w*|prze[łl][oó][zż]|przesu[nń]|przenie[śs]|odsu[nń]|p[oó][źz]niej|"
    r"zmie[nń]\s+(godzin|termin|czas)|na\s+(jutro|p[oó][źz]niej)|"
    r"remind(?!er)\w*|postpone\w*|snooze\w*|resched\w*|delay\w*|later)", re.IGNORECASE)
# Goła fraza czasu względnego ("za godzinę" / "in an hour") — w kontekście
# odhaczania zawsze oznacza przełożenie, nigdy wykonanie.
_RELATIVE_TIME = re.compile(
    r"\bza\s+(\d+\s*(min|godz|h)|godzin|p[oó][łl]\s*godzin|chwil|moment)|"
    r"\bin\s+(\d+\s*(min|hour|h)|an?\s+hour|one\s+hour|half\s+an?\s+hour|"
    r"a\s+(minute|moment|bit|while))|\btomorrow\b", re.IGNORECASE)
# Zaprzeczenie ("nie odhaczone" / "nieodhaczony" / "not done") — complete_task ma NIE odhaczać.
# UWAGA: po polsku "nie" z imiesłowem pisze się ŁĄCZNIE ("niezrobione", "nieodhaczony") —
# i tak zapisuje to Whisper. Dlatego \s* (zero lub więcej spacji), nie \s+.
# Bez tego "nieodhaczony" przechodziłby dalej i trafiał w _DONE_HINTS na fragment "odhacz".
_NEGATION = re.compile(
    r"\bjeszcze\s+nie\b|\bnie\s*(jest\s+)?(odhacz|zrobi|za[łl]atwi|sko[ńn]cz|gotow|"
    r"wykona|zap[łl]ac|op[łl]ac|wys[łl]a|napisa|uda[łl]|zd[ąa][żz])|"
    r"\bnot\s+(\w+\s+)?(done|yet|finish|complet|check|paid|sent)|\bnot\s+yet\b|"
    r"\bunfinished\b|\bunpaid\b|"
    r"\bhaven'?t\b|\bhasn'?t\b|\bdidn'?t\b|\bisn'?t\b|\bdon'?t\b", re.IGNORECASE)
# Słowa potwierdzające wykonanie — bez któregoś z nich nie odhaczamy „w ciemno".
# Zaprzeczenie sprawdzane jest WCZEŚNIEJ, więc "not done" nie wpada tu na "done".
_DONE_HINTS = re.compile(
    r"\b(za[łl]atwi[łon]|zrobi[łon]|gotow|wykona[łn]|sko[ńn]cz[oy]|odhacz|potwierdz|"
    r"kupi[łon]|zap[łl]ac|op[łl]ac|wys[łl]a[łn]|napisa[łn]|zam[oó]wi[łon]|"
    r"done|finish|complet|paid|sent|bought|wrote|written)",
    re.IGNORECASE)
# Słowa EDYCJI treści — przy nich complete_task nie ma prawa odhaczyć (19.09.2026:
# „409 popraw na wziąć koncerte” → complete_task(id=409) zamknął cykl ze złą nazwą).
_EDIT_HINTS = re.compile(
    r"\b(popraw\w*|zmie[ńn]\w*|zast[ąa]p\w*|przemianuj\w*|ma\s+by[ćc]|zamiast)\b",
    re.IGNORECASE)


def _looks_like_snooze(text):
    """True, gdy wiadomość to przełożenie: czasownik typu 'przełóż/przypomnij'
    albo goła fraza czasu względnego ('za godzinę')."""
    if not text:
        return False
    return bool(_SNOOZE_HINTS.search(text) or _RELATIVE_TIME.search(text))


def _bare_done(text):
    """True, gdy wiadomość to samo potwierdzenie („Załatwione”) bez nazwania celu."""
    toks = re.findall(r"\w{4,}", text or "")
    other = [t for t in toks if not _DONE_HINTS.search(t)]
    return bool(toks) and not other


# Zadanie 27e: numer, którym użytkownik WSKAZAŁ zadanie. Incydenty: 20.10.2026
# 09:40 „523 załatwione” zamknęło #522, „522 załatwione” zamknęło #558, a 22.10
# 18:29 „569 załatwione” zamknęło #523 — liczba do 3 cyfr nie jest dla
# `_bare_done` żadnym słowem, więc wiadomość szła jako gołe „załatwione” i trafiała
# w to, co nęka. Bot sam podpowiadał „Napisz „#523 załatwione””, a użytkownik
# pisał to samo bez „#”.
# Wąsko, bo w wiadomościach są też liczby, które numerem NIE są („za 15 minut”,
# „o 15”, „2 mleka kupione”): wskazaniem jest „#N” w dowolnym miejscu albo goła
# liczba NA POCZĄTKU, gdy reszta to same słowa sterujące danego narzędzia.
_NUMER_HASH_RE = re.compile(r"#\s?(\d{1,6})\b")
_NUMER_NA_POCZATKU_RE = re.compile(r"^\s*(\d{1,6})\b[\s,.:;!\-–—]*(.*)$", re.DOTALL)


def _numer_z_tekstu(text, reszta_sterujaca):
    """int albo None. `reszta_sterujaca(reszta)` mówi, czy tekst po gołej liczbie
    to same słowa sterujące (np. „załatwione”). Dwa różne „#N” → None."""
    hashe = set(_NUMER_HASH_RE.findall(text or ""))
    if len(hashe) == 1:
        return int(hashe.pop())
    if hashe:
        return None
    m = _NUMER_NA_POCZATKU_RE.match(text or "")
    if m and m.group(2).strip() and reszta_sterujaca(m.group(2)):
        return int(m.group(1))
    return None


def _numer_odhaczenia(text):
    return _numer_z_tekstu(text, lambda r: _bare_done(r) and not re.search(r"\d", r))


def _numer_przelozenia(text):
    return _numer_z_tekstu(
        text, lambda r: _looks_like_snooze(r) and _bare_snooze_rest(r))


def _numer_edycji(text):
    return _numer_z_tekstu(text, lambda r: bool(_EDIT_HINTS.match(r.strip())))


def _bare_snooze_rest(text):
    """Reszta po numerze to samo „przypomnij za godzinę” — bez nazwy zadania.
    Wypełniacz bierzemy z llm (skrót przełożenia), żeby nie było drugiej kopii;
    import w funkcji, bo llm importuje tools przy starcie."""
    from llm import _bare_snooze_msg
    return _bare_snooze_msg(text)


async def _cel_numeru(chat_id, numer, listy=True):
    """Czy „#N” wskazuje coś OTWARTEGO: niezapłaconą fakturę, zadanie/przypomnienie
    albo (dla odhaczania) pozycję listy. Odhaczanie (``listy=True``) widzi też
    fakturę w weryfikacji — 27i."""
    if await db.get_unpaid_invoice_by_id(numer, z_weryfikacja=listy):
        return True
    if await db.get_open_task(chat_id, numer):
        return True
    return bool(listy and await db.get_list_item(chat_id, numer))


async def _numer_bez_celu(chat_id, numer, verb):
    """Użytkownik wskazał numer, którego nie ma wśród otwartych — pytamy z listą.
    NIGDY nie przechodzimy do „tego, co nęka” ani do dopasowania treści."""
    lista = await _pick_list(chat_id, verb)
    # 27i: numer to faktura w statusie, którego nie zamykamy — mówimy to wprost
    # (dotąd „Nie mam otwartego #436”, choć faktura #436 istniała).
    faktura = await db.get_invoice_by_id(numer)
    if faktura and faktura["status"] != "nie_faktura":
        from .invoices import odmowa_ze_statusem
        return f"{odmowa_ze_statusem(faktura)}\n{lista}"
    return f"Nie mam otwartego #{numer} — nic nie zmieniam.\n{lista}"


# Godziny słowami — Whisper często tak zapisuje mowę ("na czternastą").
# Złożone (dwudziesta pierwsza) sprawdzane przed prostymi. \b ogranicza fałszywe trafienia.
_WORD_HOURS = [
    (re.compile(r"\bdwudziest\w*\s+trzeci"), 23),
    (re.compile(r"\bdwudziest\w*\s+drug"), 22),
    (re.compile(r"\bdwudziest\w*\s+pierwsz"), 21),
    (re.compile(r"\bdwudziest"), 20),
    (re.compile(r"\bdziewi[ęe]tnast"), 19),
    (re.compile(r"\bosiemnast"), 18),
    (re.compile(r"\bsiedemnast"), 17),
    (re.compile(r"\bszesnast"), 16),
    (re.compile(r"\bpi[ęe]tnast"), 15),
    (re.compile(r"\bczternast"), 14),
    (re.compile(r"\btrzynast"), 13),
    (re.compile(r"\bdwunast"), 12),
    (re.compile(r"\bjedenast"), 11),
    (re.compile(r"\bdziesi[ąa]t"), 10),
    (re.compile(r"\bdziewi[ąa]t"), 9),
    (re.compile(r"\b[óo]sm"), 8),
    (re.compile(r"\bsi[óo]dm"), 7),
    (re.compile(r"\bsz[óo]st"), 6),
    (re.compile(r"\bpi[ąa]t(?!nast|ek|k)"), 5),
    (re.compile(r"\bczwart"), 4),
    (re.compile(r"\btrzeci"), 3),
    (re.compile(r"\bdrug"), 2),
    (re.compile(r"\bpierwsz"), 1),
]

# --- DATY DZIENNE --------------------------------------------------------
# Powod (incydent 08.08.2026): parser rozumial WYLACZNIE godziny, wiec
# „przeloz na 15.08” trafialo w regex HH:MM i dawalo 15:08 tego samego dnia,
# a „15 sierpnia” spadalo do reguly „gola liczba” i dawalo 15:00. Uzytkownik
# probowal trzy razy, za kazdym razem dostajac godzine zamiast daty.

_MIESIACE = {
    "stycz": 1, "luty": 2, "lute": 2, "marc": 3, "marz": 3, "kwiet": 4,
    "maj": 5, "czerw": 6, "lip": 7, "sierp": 8, "wrze": 9, "wrzesn": 9,
    "pazdzier": 10, "paździer": 10, "listopad": 11, "grud": 12,
}
_MIESIAC_RX = re.compile(
    r"\b(\d{1,2})\s*(stycz\w*|lut\w*|marc\w*|marz\w*|kwiet\w*|maj\w*|czerw\w*|"
    r"lip\w*|sierp\w*|wrze[śs]\w*|wrzes\w*|pa[źz]dzier\w*|listopad\w*|grud\w*)"
)
# „15.08”, „15.08.2026”, „15/08”, „15-08”. Rok opcjonalny (2 lub 4 cyfry).
_DATA_RX = re.compile(r"\b(\d{1,2})[./-](\d{1,2})(?:[./-](\d{2,4}))?\b")
# Godzina jawnie zapowiedziana slowem — wtedy „15.30” to NIE data.
_GODZ_SLOWO = re.compile(r"\b(godz\w*|o\s+godzin\w*)\s*$")

_DNI_TYGODNIA = [
    (re.compile(r"\bponiedzia[łl]"), 0), (re.compile(r"\bwtor"), 1),
    (re.compile(r"\b[śs]rod"), 2), (re.compile(r"\bczwart(?!ej)"), 3),
    (re.compile(r"\bpi[ąa]tek|\bpi[ąa]tk"), 4), (re.compile(r"\bsobot"), 5),
    (re.compile(r"\bniedziel"), 6),
]

GODZINA_DOMYSLNA_DLA_DATY = 8   # data bez godziny → rano


def _znajdz_date(t, now):
    """
    Szuka DATY DZIENNEJ (nie godziny). Zwraca (rok, miesiac, dzien) albo None.
    Kolejnosc: nazwa miesiaca → zapis cyfrowy → dzien tygodnia → za N dni/tygodni.
    """
    # 1) „15 sierpnia”, „15 sierpien”
    m = _MIESIAC_RX.search(t)
    if m:
        dzien = int(m.group(1))
        nazwa = m.group(2)
        for pref, nr in _MIESIACE.items():
            if nazwa.startswith(pref):
                rok = now.year
                if (nr, dzien) < (now.month, now.day):   # data juz minela → rok nastepny
                    rok += 1
                return rok, nr, dzien
    # 2) „15.08”, „15.08.2026”, „15/08”
    for m in _DATA_RX.finditer(t):
        dzien, mies = int(m.group(1)), int(m.group(2))
        # Rozstrzygniecie kropki: miesiaca > 12 nie ma, wiec „15.30” to godzina.
        # Jesli tuz przed liczba pada slowo „godzina” — tez traktujemy jak godzine.
        if mies > 12 or dzien > 31 or dzien == 0 or mies == 0:
            continue
        if _GODZ_SLOWO.search(t[:m.start()]):
            continue
        rok = now.year
        if m.group(3):
            r = int(m.group(3))
            rok = r if r > 100 else 2000 + r
        elif (mies, dzien) < (now.month, now.day):
            rok += 1
        return rok, mies, dzien
    # 3) „za tydzien”, „za 2 tygodnie”, „za 3 dni”
    m = re.search(r"za\s+(\d+)\s*(dni|dzie[ńn]|tygodn)", t)
    if m:
        n = int(m.group(1))
        d = now + timedelta(weeks=n) if m.group(2).startswith("tygodn") else now + timedelta(days=n)
        return d.year, d.month, d.day
    if re.search(r"za\s+tydzie[ńn]", t):
        d = now + timedelta(weeks=1)
        return d.year, d.month, d.day
    # 4) „w poniedzialek”, „na piatek” — najblizszy taki dzien (zawsze w przyszlosci)
    for rx, nr in _DNI_TYGODNIA:
        if rx.search(t):
            ile = (nr - now.weekday()) % 7 or 7
            d = now + timedelta(days=ile)
            return d.year, d.month, d.day
    return None


def _parse_when(text):
    """Wyciąga z tekstu nowy termin jako ISO UTC. Zwraca ISO albo None.

    Godziny:  'na 21', '21:30', 'jutro o 9', 'na jedenastą', 'wieczorem'
    Względne: 'za godzinę', 'za 30 minut', 'za 3 dni', 'za tydzień'
    Daty:     '15.08', '15.08.2026', '15 sierpnia', 'w poniedziałek'

    Data i godzina łączą się: '15.08 o 14' → 15 sierpnia 14:00.
    Data bez godziny → GODZINA_DOMYSLNA_DLA_DATY.
    """
    if not text:
        return None
    t = text.lower()
    now = datetime.now(config.TIMEZONE)

    # "za X godzin(y)/minut" — względne
    m = re.search(r"za\s+(\d+)\s*(godz|h|minut|min)", t)
    if m:
        n = int(m.group(1))
        delta = timedelta(hours=n) if m.group(2).startswith(("godz", "h")) else timedelta(minutes=n)
        return (now + delta).astimezone(timezone.utc).isoformat()
    if re.search(r"za\s+p[oó][łl]\s*godzin", t):
        return (now + timedelta(minutes=30)).astimezone(timezone.utc).isoformat()
    if re.search(r"za\s+godzin", t):
        return (now + timedelta(hours=1)).astimezone(timezone.utc).isoformat()

    # angielskie względne: "in 2 hours", "in 30 minutes", "in (an/one) hour"
    m = re.search(r"\bin\s+(\d+)\s*(hour|h\b|min)", t)
    if m:
        n = int(m.group(1))
        delta = timedelta(hours=n) if m.group(2).startswith(("hour", "h")) else timedelta(minutes=n)
        return (now + delta).astimezone(timezone.utc).isoformat()
    if re.search(r"\bin\s+half\s+an?\s+hour", t):
        return (now + timedelta(minutes=30)).astimezone(timezone.utc).isoformat()
    if re.search(r"\bin\s+(an?\s+|one\s+)?hour", t):
        return (now + timedelta(hours=1)).astimezone(timezone.utc).isoformat()

    jutro = "jutro" in t or "tomorrow" in t
    pojutrze = "pojutrze" in t

    # DATA DZIENNA — sprawdzana PRZED godziną, bo „15.08” musi zostać sierpniem,
    # a nie wpaść w regex HH:MM jako 15:08 (incydent 08.08.2026).
    data = _znajdz_date(t, now)
    if data:
        # Fragment zjedzony przez datę usuwamy z tekstu, żeby te same cyfry nie
        # zostały odczytane po raz drugi jako godzina.
        t_godz = _MIESIAC_RX.sub(" ", _DATA_RX.sub(" ", t))
        t_godz = re.sub(r"za\s+\d+\s*(dni|dzie[ńn]|tygodn\w*)|za\s+tydzie[ńn]", " ", t_godz)
    else:
        t_godz = t

    # Kolejność ma znaczenie: jawne cyfry wygrywają ze słowami ("przełóż drugi raz
    # na 15" → 15:00, nie 2:00), słowa z porami dnia, pora dnia z gołą liczbą.
    t = t_godz
    hh = mm = None
    mh = re.search(r"\b(\d{1,2})[:.](\d{2})\b", t)                 # 1) HH:MM
    if mh:
        hh, mm = int(mh.group(1)), int(mh.group(2))
    if hh is None:
        m2 = re.search(r"\b(?:na|o)\s+(\d{1,2})\b", t)             # 2) "na 15" / "o 9"
        if m2:
            hh, mm = int(m2.group(1)), 0
    if hh is None:                                                  # 3) godzina słowami
        for rx, hw in _WORD_HOURS:
            if rx.search(t):
                hh, mm = hw, 0
                break
    if hh is None:                                                  # 4) pora dnia
        if re.search(r"\bpopo[łl]udni", t):
            hh, mm = 15, 0
        elif re.search(r"\bpo[łl]udni", t):
            hh, mm = 12, 0
        elif re.search(r"\bwiecz", t):
            hh, mm = 19, 0
        elif re.search(r"\brano\b", t):
            hh, mm = 8, 0
    if hh is None and not data:
        # 5) goła liczba — TYLKO gdy nie ma daty. Przy dacie liczba w zdaniu
        # to zwykle część treści („Zapłać fakturę Buz 16 przełóż na 15.08”),
        # a nie godzina; branie jej za godzinę dawało 16:00 zamiast 8:00.
        m3 = re.search(r"\b(\d{1,2})\b", t)
        if m3:
            hh, mm = int(m3.group(1)), 0
    if hh is None:
        if not data:
            return None
        hh, mm = GODZINA_DOMYSLNA_DLA_DATY, 0      # sama data → domyślna pora
    if not (0 <= hh <= 23 and 0 <= mm <= 59):
        return None

    if data:
        rok, mies, dzien = data
        try:
            target = now.replace(year=rok, month=mies, day=dzien,
                                 hour=hh, minute=mm, second=0, microsecond=0)
        except ValueError:                          # np. 31.02
            return None
        # Data podana wprost jest wiążąca — żadnego przesuwania „na jutro”.
        return target.astimezone(timezone.utc).isoformat()

    target = now.replace(hour=hh, minute=mm, second=0, microsecond=0)
    if pojutrze:
        target += timedelta(days=2)
    elif jutro:
        target += timedelta(days=1)
    elif target <= now:               # godzina dziś już minęła → jutro
        target += timedelta(days=1)
    return target.astimezone(timezone.utc).isoformat()


async def _do_done(chat_id, rid, label=None):
    """Faktyczne odhaczenie + komunikat.

    Gdy odhaczane zadanie jest przypomnieniem faktury DO ZAPŁATY, domykamy TEŻ
    fakturę. Bez tego complete_task zamykał samo przypomnienie, a
    `invoices.status` zostawał `do_zaplaty` — faktura wracała na listę do zapłaty
    jako wisząca.

    Filtr statusu jest tu konieczny: get_invoice_by_task wybiera po
    reminder_task_id BEZ filtru statusu, więc bez niego powtórzone
    „#N załatwione" na już zamkniętej fakturze odpowiadało „✅ Zapłacone" —
    fałszywe potwierdzenie operacji finansowej. Dla faktur w innym statusie
    (zaplacone, needs_review, not_payable, sprzedaz) idziemy normalną ścieżką
    mark_done, która sama powie, że zadanie jest już odhaczone."""
    faktura = await db.get_invoice_by_task(rid)
    if faktura and faktura["status"] == "do_zaplaty":
        result = await db.mark_invoice_paid_and_close_reminder(faktura["id"])
        if result["status"] == "not_found":
            raise RuntimeError(f"Nie istnieje faktura #{faktura['id']}")
        return f"✅ Zapłacone: #{faktura['id']} {faktura['subject']}"
    done_content = await db.mark_done(chat_id, rid)
    if done_content is None:                         # nie było otwartego (np. już zrobione)
        return "To zadanie jest już odhaczone albo nie istnieje."
    text = label or done_content
    return f"✅ Odhaczone: {text}" if text else "✅ Odhaczone."


async def complete_task(ctx, id=None, query=None, list_name=None):
    """Odhacza przypomnienie/zadanie LUB pozycję listy (np. 'kupiłem mleko').
    Odhacza WYŁĄCZNIE przy pewnym dopasowaniu: jawny #ID, albo jednoznaczna nazwa
    plus słowo potwierdzenia. Przy jakiejkolwiek wątpliwości pyta, zamiast zgadywać.
    list_name (opcjonalne) rozstrzyga remis, gdy ta sama rzecz jest na dwóch listach —
    NIE ogranicza wyszukiwania, żeby nie zgubić przypomnień."""
    chat_id = ctx["chat_id"]
    text = ctx.get("text", "")
    faktury = await _mapa_faktur()

    # BEZPIECZNIK 1: zaprzeczenie („nie odhaczone”, „jeszcze nie…”) — nigdy nie
    # odhaczaj, niezależnie od tego, co wywołał model.
    if _NEGATION.search(text):
        rows = await db.get_open_reminders(chat_id)
        lst = "\n".join(f"#{_num(r[0], faktury)} {r[1]}" for r in rows) or "(brak)"
        return ("Nie odhaczam — zrozumiałem, że to jeszcze NIE jest zrobione.\n"
                "Napisz, co zrobić, np. „#ID przypomnij o 15” albo „#ID załatwione”.\n"
                f"Aktywne przypomnienia:\n{lst}")

    # BEZPIECZNIK 2: wiadomość brzmi jak PRZEŁOŻENIE („przypomnij za godzinę”,
    # „przełóż na 21”) — przekieruj na snooze; bez czytelnego terminu dopytaj.
    if _looks_like_snooze(text):
        when = _parse_when(text)
        if when:
            return await snooze_task(ctx, due_at=when, id=id, query=query)
        rid, rcontent = await _resolve(chat_id, id, query)
        if rid is not None:
            nr = _num(rid, faktury)
            label = f"#{nr}" + (f" {rcontent}" if rcontent else "")
            return (f"Rozumiem, że przełożyć {label} — na którą godzinę? "
                    f"Napisz np. „#{nr} przypomnij o 15”.")
        return ("Rozumiem, że przełożyć — tylko na kiedy? "
                "Napisz np. „za godzinę” albo „na 15:30”.")

    # BEZPIECZNIK 3: słowa edycji BEZ słowa wykonania = poprawka treści, nie
    # odhaczenie. Nie zamykamy niczego — kierujemy do update_task.
    if _EDIT_HINTS.search(text) and not _DONE_HINTS.search(text):
        cel = f" #{_num(int(id), faktury)}" if id is not None else ""
        return (f"Nie odhaczam{cel} — to wygląda na poprawkę treści, nie wykonanie.\n"
                "Napisz: „popraw #ID na <nowa treść>”.")

    # 27e: numer w wiadomości („569 załatwione”, „#569 załatwione”) = wskazanie
    # palcem. Ma pierwszeństwo przed id od modelu, dopasowaniem treści i tym, co
    # nęka. Numer, który niczego otwartego nie wskazuje → pytanie, zero zmian.
    numer = _numer_odhaczenia(text)
    if numer is not None and (id is None or int(id) != numer):
        if not await _cel_numeru(chat_id, numer):
            return await _numer_bez_celu(chat_id, numer, "odhaczyć")
        id, query = numer, None

    # Jawny numer — użytkownik wskazał palcem. Widzi WYŁĄCZNIE numery faktur,
    # więc „#178 załatwione” musi zamknąć fakturę 178 i jej przypomnienie naraz;
    # numer zadania nadal działa jako wejście.
    if id is not None:
        # 27f: jawny numer bez otwartego celu (także id od modelu równe numerowi
        # z wiadomości — wtedy reguła wyżej się nie włącza) → ten sam komunikat
        # co reguła numeru. Dotąd „To zadanie jest już odhaczone albo nie
        # istnieje.” (tura #5, 22.10, „999 załatwione”).
        if not await _cel_numeru(chat_id, int(id)):
            return await _numer_bez_celu(chat_id, int(id), "odhaczyć")
        rodzaj, dane = await _rozstrzygnij_numer(chat_id, int(id), z_weryfikacja=True)
        if rodzaj == "kolizja":
            return _pytanie_o_kolizje(int(id), dane[0], dane[1])
        if rodzaj == "faktura":
            return await _zamknij_fakture(chat_id, dane)
        return await _do_done(chat_id, int(id))

    has_done_word = bool(_DONE_HINTS.search(text))

    # BEZPIECZNIK KONTEKSTU: gołe „załatwione” po pingu dotyczy PINGU. GPT lubi
    # dopisać query ze starszej rozmowy — ignorujemy je, gdy użytkownik nie nazwał celu,
    # a jakieś przypomnienie właśnie nęka.
    if query and _bare_done(text):
        if re.search(r"\d", text):          # 27e: liczby bez wskazania → pytanie
            return await _pick_list(chat_id, "odhaczyć")
        nag = await db.find_open_reminder(chat_id, None)
        if nag:
            return await _do_done(chat_id, nag[0], nag[1])
        # 27e: nic nie nęka (ping starszy niż NAG_CONTEXT_MINUTES) — query od
        # modelu nie jest celem wskazanym przez użytkownika → pytanie z listą.
        return await _pick_list(chat_id, "odhaczyć")

    if query:
        # Jeden miernik na obie domeny. Wygrywa lepsze dopasowanie, nie kolejność
        # sprawdzania — dlatego „mięso” nie trafi już automatycznie w przypomnienie
        # „wyjąć mięso od Gośki”, gdy na liście leży „mięso mielone”: to remis → pytanie.
        kand = await _kandydaci(chat_id, query)
        trafne = [k for k in kand if k[0] >= _PROG]
        if not trafne:
            return _brak_dopasowania(query, kand, faktury)
        trafne, pewne = _wybierz(trafne, text, list_name)
        if not pewne:                       # pasuje kilka → pokaż kandydatów
            return _ask_which(query, trafne, faktury=faktury)
        if has_done_word:
            return await _do_done(chat_id, trafne[0][2], _etykieta(trafne[0]))
        return _bez_potwierdzenia(trafne[0], faktury)   # wiem które, brak potwierdzenia

    # 27e: liczby w wiadomości, z których żadna nie jest jednoznacznym wskazaniem
    # („569 i 570 załatwione”) — użytkownik celował w numery, nie w ping. Pytamy.
    if re.search(r"\d", text):
        return await _pick_list(chat_id, "odhaczyć")

    # Bez wskazania → to, które właśnie nęka; odhaczamy tylko przy słowie potwierdzenia.
    found = await db.find_open_reminder(chat_id, None)
    if not found:
        return await _pick_list(chat_id, "odhaczyć")
    if has_done_word:
        return await _do_done(chat_id, found[0], found[1])
    return _bez_potwierdzenia((1.0, "reminder", found[0], found[1], None), faktury)


async def snooze_task(ctx, due_at, id=None, query=None):
    """Przekłada przypomnienie na nowy termin; cykl ponawiania rusza od nowa.
    NIE tworzy nowego zadania — tylko przesuwa istniejące."""
    chat_id = ctx["chat_id"]
    # Kolejność jest istotna: najpierw SŁOWA UŻYTKOWNIKA („na jedenastą”, „za godzinę”),
    # bo one nie przechodzą przez model i nie mają jak dostać złego offsetu. ISO od
    # modelu jest tylko zapasem — i to z przekotwiczonym offsetem (_reanchor_iso).
    new_due = _parse_when(ctx.get("text", ""))
    if not new_due:
        new_due = _reanchor_iso(due_at)
    if not new_due:
        return "Nie zrozumiałem nowego terminu."
    # 27e: „569 przypomnij za godzinę” = wskazanie palcem (jak w complete_task).
    numer = _numer_przelozenia(ctx.get("text", ""))
    if numer is not None and (id is None or int(id) != numer):
        if not await _cel_numeru(chat_id, numer, listy=False):
            return await _numer_bez_celu(chat_id, numer, "przełożyć")
        id, query = numer, None
    # „#178 przypomnij o 15”: użytkownik podaje numer FAKTURY, bo tylko taki widzi —
    # przekładamy jej przypomnienie.
    if id is not None:
        if not await _cel_numeru(chat_id, int(id), listy=False):    # 27f
            return await _numer_bez_celu(chat_id, int(id), "przełożyć")
        rodzaj, dane = await _rozstrzygnij_numer(chat_id, int(id))
        if rodzaj == "kolizja":
            return _pytanie_o_kolizje(int(id), dane[0], dane[1])
        if rodzaj == "faktura" and dane.get("reminder_task_id"):
            id = int(dane["reminder_task_id"])
    # Query podane rozstrzygamy TU, bo trzy wyniki dopasowania mają trzy różne
    # skutki, a _resolve zwraca na dwa z nich to samo (None, None).
    if id is None and query:
        kand = await _kandydaci_przypomnien(chat_id, query)
        if not kand:
            # Nic z aktywnych nie pasuje TREŚCIĄ → to nie przełożenie, tylko NOWE
            # przypomnienie. Dotąd leciał _pick_list i żądanie przepadało:
            # incydent 10.10.2026 13:20 — „przypomnij za 2 minuty test wdrożenia”
            # przy pięciu aktywnych, model wołał snooze_task(query='test
            # wdrożenia'), nic nie pasowało, użytkownik dostał listę do wyboru
            # i przypomnienie nie powstało (tasks 514, zero nowych wierszy).
            # Zakładamy ścieżką add_task, żeby nie dublować ponawiania ani
            # formatu „Zapisane:”; termin idzie jako ściana zegara, bo add_task
            # ponownie wywoła _reanchor_iso.
            return await add_task(ctx, "reminder", query,
                                  due_at=_na_sciane_zegara(new_due))
        if not _pewny_kandydat(kand):
            # Remis → pytamy, zamiast przesuwać losowe. Ta sama zasada, co
            # w bezpieczniku add_task (tasks.py:141-143).
            return _ask_which(query, kand, akcja="przekładam",
                              wzor="„#{id} przypomnij o 12”",
                              faktury=await _mapa_faktur())
        if _z_zawierania(kand[0], query):
            # Dopasowanie WYŁĄCZNIE przez zawieranie + nowy jawny termin.
            # Incydent 10.10.2026 13:57 i 13:59: przy aktywnym „test wdrożenia”
            # (termin 16:00) polecenie „przypomnij za dwie minuty test” dwa razy
            # po cichu przestawiło #519 na ~14:00 — bo _score('test',
            # 'test wdrożenia') = 0.95 (zawieranie), a kandydat był jeden, więc
            # _resolve brał go bez pytania. Użytkownik nie dostał ani nowego
            # „test”, ani informacji, że podmieniono mu cel; stracił też 16:00.
            # add_task w tej samej sytuacji UJAWNIA podmianę (tasks.py:153-156) —
            # tu bezpiecznika nie było, choć skutek identyczny.
            return _pytanie_nowe_czy_przelozenie(kand[0], query, new_due,
                                                 await _mapa_faktur())
    rid, content = await _resolve(chat_id, id, query)
    if rid is None:
        return await _pick_list(chat_id, "przełożyć")
    ok = await db.snooze(chat_id, rid, new_due)
    if not ok:
        return "Nie znalazłem takiego przypomnienia."
    local = datetime.fromisoformat(new_due).astimezone(config.TIMEZONE)
    when = local.strftime("%d.%m %H:%M")
    return f"⏰ Przełożone na {when}" + (f": {content}" if content else "")


def _bez_zmiany_tresci(nr):
    """Nowa treść jest tożsama ze starą — nie udajemy, że coś zmieniliśmy.

    Powód (audyt 09.10.2026): na „Witamina D zmień godzinę codziennie na
    jedenastą” model wołał update_task(id=173, new_content='witamina D'), czyli
    podstawiał tę samą treść. Odpowiedź brzmiała „✏️ Zmienione: #173 witamina D
    → witamina D”, a godzina cyklu nie zmieniała się wcale (update_task z zasady
    nie rusza terminu ani cyklu). Użytkownik dostawał potwierdzenie zmiany,
    której nie było, i nie miał powodu ponawiać polecenia."""
    return ("Treść jest już taka sama — nic nie zmieniam. "
            f"Jeśli chodziło o godzinę, napisz „#{nr} przypomnij o HH”.")


async def update_task(ctx, new_content, id=None, query=None):
    """Zmienia TREŚĆ istniejącego przypomnienia/zadania w miejscu (poprawka nazwy
    po przekręconej transkrypcji). NIE odhacza i NIE tworzy nowego; termin i cykl
    zostają. Powód (18.09.2026): „409 popraw na …” nie miało narzędzia — model
    wybrał update_list_item (odmowa: to nie lista), a potem complete_task
    (odhaczył i cykl poszedł dalej ze złą nazwą)."""
    chat_id = ctx["chat_id"]
    tresc = str(new_content or "").strip()
    if not tresc:
        return "Nie podałeś nowej treści przypomnienia."
    faktury = await _mapa_faktur()

    # 27e: „569 popraw na X” = wskazanie palcem (jak w complete_task).
    numer = _numer_edycji(ctx.get("text", ""))
    if numer is not None and (id is None or int(id) != numer):
        if not await _cel_numeru(chat_id, numer, listy=False):
            return await _numer_bez_celu(chat_id, numer, "zmienić")
        id, query = numer, None

    if id is not None:                      # jawny numer — użytkownik wskazał palcem
        if not await _cel_numeru(chat_id, int(id), listy=False):    # 27f
            return await _numer_bez_celu(chat_id, int(id), "zmienić")
        rodzaj, dane = await _rozstrzygnij_numer(chat_id, int(id))
        if rodzaj == "kolizja":
            return _pytanie_o_kolizje(int(id), dane[0], dane[1])
        tid = int(id)
        if rodzaj == "faktura" and dane.get("reminder_task_id"):
            tid = int(dane["reminder_task_id"])
        zadanie = await db.get_open_task(chat_id, tid)
        if not zadanie:
            return f"Nie ma otwartego przypomnienia #{id}."
        stara = zadanie[2]
        if _plain(tresc) == _plain(stara):
            return _bez_zmiany_tresci(_num(tid, faktury))
        if not await db.update_task_content(chat_id, tid, tresc):
            return f"Nie udało się zmienić #{id} — sprawdź listę."
        return f"✏️ Zmienione: #{_num(tid, faktury)} {stara} → {tresc}"

    if not query:
        return "Które przypomnienie zmienić? Podaj jego nazwę albo numer."

    # Tylko przypomnienia/zadania — pozycji list to narzędzie nie dotyka.
    kand = [k for k in await _kandydaci(chat_id, query) if k[1] == "reminder"]
    trafne = [k for k in kand if k[0] >= _PROG]
    if not trafne:
        return _brak_dopasowania(query, kand, faktury)
    trafne, pewne = _wybierz(trafne, "")
    if not pewne:
        return _ask_which(query, trafne, akcja="zmieniam",
                          wzor="„popraw #{id} na …”", faktury=faktury)
    z = trafne[0]
    if _plain(tresc) == _plain(z[3]):
        return _bez_zmiany_tresci(_num(z[2], faktury))
    if not await db.update_task_content(chat_id, z[2], tresc):
        return f"Nie udało się zmienić #{_num(z[2], faktury)} — sprawdź listę."
    return f"✏️ Zmienione: #{_num(z[2], faktury)} {z[3]} → {tresc}"


# ----------------------------- listy zakupów -----------------------------

async def add_to_list(ctx, items, list_name="zakupy"):
    """Dorzuca jedną lub kilka pozycji do nazwanej listy (np. 'montaż', 'zakupy firmowe').
    Pomija pozycje, które już są na tej liście (bez duplikatów przy powtórkach)."""
    chat_id = ctx["chat_id"]
    if isinstance(items, str):
        items = [items]
    items = [str(i).strip() for i in items if str(i).strip()]
    if not items:
        return "Nie podałeś, co dopisać do listy."
    # Wariant nazwy („spożywcza”) trafia do istniejącej listy („zakupy spożywcze”),
    # zamiast tworzyć drugą, niewidoczną przy pytaniu o konkretną listę.
    requested_list_name = list_name
    async with aiosqlite.connect(config.DB_PATH, timeout=30) as conn:
        try:
            await conn.execute("BEGIN IMMEDIATE")
            cur = await conn.execute(
                """SELECT category FROM tasks
                   WHERE chat_id = ? AND status = 'todo' AND type = 'list'""",
                (chat_id,),
            )
            kategorie = sorted({r[0] for r in await cur.fetchall() if r[0]})
            list_name = _scal_nazwe_listy_z_kategorii(list_name, kategorie)

            q = ("SELECT content FROM tasks "
                 "WHERE chat_id = ? AND status = 'todo' AND type = 'list'")
            params = [chat_id]
            if list_name:
                q += " AND category LIKE ?"
                params.append(f"%{list_name}%")
            cur = await conn.execute(q, params)
            existing = [r[0] for r in await cur.fetchall()]

            added, dup = [], []
            for it in items:
                juz = next((c for c in existing if _duplikat(it, c)), None)
                if juz is not None:
                    dup.append(it if _plain(it) == _plain(juz)
                               else f"{it} (jest jako „{juz}”)")
                    continue
                cur = await conn.execute(
                    """INSERT INTO tasks
                           (chat_id, raw_text, type, content, due_at, category,
                            priority, status, repeat_minutes, last_reminded_at,
                            created_at)
                       VALUES (?, ?, 'list', ?, NULL, ?, 'normal', 'todo',
                               NULL, NULL, ?)""",
                    (chat_id, it, it, list_name,
                     datetime.now(timezone.utc).isoformat()),
                )
                existing.append(it)
                added.append((cur.lastrowid, it))
            await conn.commit()
        except Exception:
            await conn.rollback()
            raise
    zmiana = list_name != requested_list_name
    parts = []
    if added:
        # Numer od razu — po podyktowaniu 12 rzeczy chcesz dopisać ilość do jednej
        # z nich, a bez numeru trzeba osobno prosić o listę.
        parts.append(f"🛒 Dopisane do listy „{list_name}”:\n" +
                     "\n".join(f"  #{iid} {c}" for iid, c in added))
    if dup:
        parts.append("Już było na liście: " + ", ".join(dup))
    if zmiana and added:
        parts.append(f"(dopisałem do istniejącej listy „{list_name}”)")
    return "\n".join(parts) if parts else "Nic nowego do dopisania."


def _brakujace_slowa(stara, nowa):
    """Słowa STAREJ treści, których nowa nie zawiera. Mierzone _plain — tym samym
    miernikiem co dopasowanie pozycji — więc „4,7” rozpada się na cząstki „4” i „7”
    i nie da się go zgubić przez samą interpunkcję."""
    nowe = set(_plain(nowa).split())
    brak = []
    for slowo in (stara or "").split():
        czastki = set(_plain(slowo).split())
        if czastki and not czastki <= nowe:
            brak.append(slowo)
    return brak


def _zawiera_stara(stara, nowa):
    """Czy nowa treść niesie całą starą (po _plain). To jest warunek bezpiecznika:
    edycja ma UZUPEŁNIAĆ pozycję, nie kasować to, co już o niej wiadomo."""
    s, n = _plain(stara), _plain(nowa)
    return bool(s) and s in n


def _sklej(stara, dodatek):
    """Tryb „dopisz”: stara treść + „ — ” + dopisek. Gdy model przysłał już PEŁNĄ
    treść (zaczyna się od starej), nie doklejamy jej drugi raz."""
    if _plain(stara) and _plain(dodatek).startswith(_plain(stara)):
        return dodatek
    return f"{stara} — {dodatek}".strip()


def _ostrzezenie(item_id, stara, nowa):
    """Komunikat zamiast cichego nadpisania: co przepadnie i dwie drogi wyjścia."""
    ginie = " ".join(_brakujace_slowa(stara, nowa)) or stara
    dopisek = " ".join(_brakujace_slowa(nowa, stara)) or nowa
    return (f"⚠️ To skasuje: «{ginie}»\n"
            f"Dopisać:  «#{item_id} dopisz {dopisek}»\n"
            f"Zastąpić: «#{item_id} zastąp {nowa}»")


async def _zastosuj_zmiane(chat_id, item_id, stara, nowa, tryb):
    """Wspólny finał obu ścieżek (po #ID i po nazwie). Zwraca (treść, komunikat_błędu)."""
    if tryb == "zastap":                    # użytkownik świadomie kasuje starą treść
        docelowa = nowa
    elif tryb == "dopisz":
        current = stara
        for proba in range(3):
            docelowa = _sklej(current, nowa)
            wynik = await db.update_list_item_cas(
                chat_id, item_id, current, docelowa)
            if wynik == "updated":
                return docelowa, None
            if wynik == "missing":
                return (None, f"Pozycja #{item_id} już nie istnieje albo nie jest "
                              "otwarta. Nie dopisałem danych.")
            if proba < 2:
                pozycja = await db.get_list_item(chat_id, item_id)
                if not pozycja:
                    return (None, f"Pozycja #{item_id} już nie istnieje albo nie jest "
                                  "otwarta. Nie dopisałem danych.")
                current = pozycja[1]
        return (None, "Pozycja została w międzyczasie zmieniona. "
                      "Nie dopisałem danych — ponów polecenie.")
    else:                                   # brak trybu = bezpiecznik
        if not _zawiera_stara(stara, nowa):
            return None, _ostrzezenie(item_id, stara, nowa)
        docelowa = nowa
    if not await db.update_list_item(chat_id, item_id, docelowa):
        return None, f"Nie udało się zmienić pozycji #{item_id} — sprawdź listę."
    return docelowa, None


async def update_list_item(ctx, new_content, id=None, query=None, list_name=None,
                           tryb=None):
    """Zmienia treść pozycji listy W MIEJSCU (dopisanie ilości, poprawka nazwy).
    NIE odhacza starej i NIE tworzy drugiej — jedna operacja, więc historia zostaje
    czysta: „nakrętki M12” nie stają się „kupione”, gdy tylko podałeś ilość.
    Słowo potwierdzenia nie jest potrzebne — to edycja, nie odhaczenie.

    BEZPIECZNIK (15.08.2026): bez trybu narzędzie nadpisze pozycję TYLKO wtedy, gdy
    nowa treść niesie całą starą. Powód: na „Dopisz do listy Luton: brama wjazdowa
    całkowita długość 6 metrów” model wywołał tę funkcję i #306 „brama wjazdowa
    4,7 m x 2,3 m” zamieniło się w „brama wjazdowa — całkowita długość 6 metrów”.
    Wymiary przepadły bezgłośnie. tryb='dopisz' skleja, tryb='zastap' nadpisuje
    świadomie — decyzja wraca do użytkownika, zamiast być zgadywana."""
    chat_id = ctx["chat_id"]
    tresc = str(new_content or "").strip()
    if not tresc:
        return "Nie podałeś nowej treści pozycji."
    # _plain zdejmuje ogonki, więc „zastąp” i „zastap” to jedno słowo. Nieznana
    # wartość NIE jest zgadywana — spada do bezpiecznika.
    tryb = _plain(tryb) if tryb else None
    if tryb not in ("dopisz", "zastap"):
        tryb = None

    if id is not None:                      # jawny numer — użytkownik wskazał palcem
        pozycja = await db.get_list_item(chat_id, int(id))
        if not pozycja:
            return f"Nie ma otwartej pozycji #{id} na żadnej liście."
        stara = pozycja[1]
        docelowa, blad = await _zastosuj_zmiane(chat_id, int(id), stara, tresc, tryb)
        if blad:
            return blad
        return f"✏️ Zmienione: {stara} → {docelowa}"
    if not query:
        return "Którą pozycję zmienić? Podaj jej nazwę albo numer."

    # Tylko pozycje list — przypomnień to narzędzie nie dotyka.
    kand = [k for k in await _kandydaci(chat_id, query) if k[1] == "list"]
    trafne = [k for k in kand if k[0] >= _PROG]
    if not trafne:
        return _brak_dopasowania(query, kand)
    trafne, pewne = _wybierz(trafne, "", list_name)
    if not pewne:
        return _ask_which(query, trafne, akcja="zmieniam",
                          wzor="„zmień #{id} na …”")
    z = trafne[0]
    docelowa, blad = await _zastosuj_zmiane(chat_id, z[2], z[3], tresc, tryb)
    if blad:
        return blad
    return f"✏️ Zmienione: {z[3]} → {docelowa}" + (f"  🏷 {z[4]}" if z[4] else "")


async def remove_list_item(ctx, id=None, query=None, list_name=None):
    """USUWA pozycję z listy (dodana przez pomyłkę, przestała być potrzebna).
    To NIE odhaczenie: pozycja nie trafia do historii jako zrobiona — znika.
    Rozstrzyganie jak przy edycji: przy kilku pasujących pytamy, bo DELETE jest
    nieodwracalny (log 27.07 12:27: „usuń jaka domena” trafiło w list_tasks, bo
    tej operacji w ogóle nie było na liście narzędzi)."""
    chat_id = ctx["chat_id"]

    if id is not None:                      # jawny numer — użytkownik wskazał palcem
        usuniete = await db.remove_list_item_by_id(chat_id, int(id))
        return (f"🗑 Usunięte z listy: {usuniete}" if usuniete
                else f"Nie ma otwartej pozycji #{id} na żadnej liście.")
    if not query:
        return "Którą pozycję usunąć? Podaj jej nazwę albo numer."

    kand = [k for k in await _kandydaci(chat_id, query) if k[1] == "list"]
    trafne = [k for k in kand if k[0] >= _PROG]
    if not trafne:
        return _brak_dopasowania(query, kand)
    trafne, pewne = _wybierz(trafne, "", list_name)
    if not pewne:
        return _ask_which(query, trafne, akcja="usuwam",
                          wzor="„usuń #{id}”")
    z = trafne[0]
    usuniete = await db.remove_list_item_by_id(chat_id, z[2])
    if not usuniete:
        return f"Nie udało się usunąć pozycji #{z[2]} — sprawdź listę."
    return f"🗑 Usunięte z listy: {usuniete}" + (f"  🏷 {z[4]}" if z[4] else "")


async def show_list(ctx, list_name=None):
    """Pokazuje pozycje listy (lub wszystkich list, pogrupowane)."""
    chat_id = ctx["chat_id"]
    if list_name:
        # 27h: ta sama reguła nazw co search_user_context (tools.context.dopasuj_listy):
        # „zakupy” → wszystkie zakupowe (27d), pełna nazwa albo jedna trafiona
        # częściowo → tylko ona, kilka trafionych częściowo → same nazwy i pytanie.
        from .context import dopasuj_listy
        wszystkie = await db.get_list_items(chat_id, None)
        kategorie = []
        for r in wszystkie:
            if r[2] and r[2] not in kategorie:
                kategorie.append(r[2])
        rodzaj, nazwy = dopasuj_listy(list_name, kategorie)
        if rodzaj == "kilka":
            return ("Pasuje kilka list: " + ", ".join(f"„{n}”" for n in nazwy)
                    + ". Którą rozwinąć? Podaj jej nazwę.")
        if rodzaj == "listy":
            rows = [r for r in wszystkie if r[2] in nazwy]
            list_name = None                    # komunikat pustki niżej nie dotyczy
        else:
            list_name = await _scal_nazwe_listy(chat_id, list_name)
            rows = await db.get_list_items(chat_id, list_name)
    else:
        rows = await db.get_list_items(chat_id, list_name)
    if not rows:
        if list_name:
            return f"Lista „{list_name}” jest pusta."
        return "Nie masz żadnych otwartych list."
    groups = {}
    for iid, content, category in rows:
        groups.setdefault(category or "zakupy", []).append((iid, content))
    out = []
    for cat, its in groups.items():
        out.append(f"🛒 {cat}:")
        # Numer musi być widoczny — narzędzia proszą o „#ID załatwione”, więc bez
        # niego użytkownik nie ma skąd go wziąć. Format jak przy przypomnieniach (_fmt).
        out += [f"  #{iid} {content}" for iid, content in its]
    return "\n".join(out)


async def cancel_recurring(ctx, query=None):
    """Odwołuje cykliczne przypomnienie (np. 'przestań przypominać o melatoninie').
    Wyłącza cykl — kolejne wystąpienia nie powstaną."""
    content = await db.cancel_recur(ctx["chat_id"], query)
    if content is None:
        return "Nie znalazłem cyklicznego przypomnienia do odwołania."
    return f"🚫 Odwołane: „{content}” nie będzie się już powtarzać."


# ----------------------------- rejestracja -----------------------------

register(Tool(
    "add_task",
    "Zapisz zadanie, przypomnienie, notatkę lub pomysł użytkownika. Dla przypomnień "
    "CYKLICZNYCH ustaw 'recur': 'daily' gdy użytkownik chce codziennie (synonimy: "
    "'codziennie', 'co dzień', 'każdego dnia', 'codziennie o…'); 'weekly:mon'/'weekly:tue'/"
    "'weekly:wed'/'weekly:thu'/'weekly:fri'/'weekly:sat'/'weekly:sun' gdy chce w konkretny "
    "dzień tygodnia (synonimy: 'w każdy piątek', 'w piątki', 'co poniedziałek', 'co tydzień "
    "w…'). Przy cyklu PODAJ też due_at z godziną pierwszego wystąpienia. Bez cyklu pomiń recur.",
    {"type": "object", "properties": {
        "type":     {"type": "string", "enum": ["task", "reminder", "note", "idea"]},
        "content":  {"type": "string", "description": "Zwięzła treść w języku użytkownika"},
        "due_at":   {"type": "string", "description": "ISO 8601 z offsetem; pomiń gdy brak terminu"},
        "category": {"type": "string", "description": "Klient/projekt, np. 'MS Gates'"},
        "priority": {"type": "string", "enum": ["low", "normal", "high"]},
        "recur":    {"type": "string",
                     "enum": ["daily", "weekly:mon", "weekly:tue", "weekly:wed",
                              "weekly:thu", "weekly:fri", "weekly:sat", "weekly:sun"],
                     "description": "Cykl: 'daily' albo 'weekly:<dzień>' (mon/tue/wed/thu/fri/sat/sun). Pomiń, gdy jednorazowe."}},
        "required": ["type", "content"]},
    add_task,
))

register(Tool(
    "list_tasks",
    "Pokaż zadania. scope='today' (dziś + zaległe), 'tomorrow' (jutro), 'all' (wszystkie "
    "otwarte), 'done' (zrobione dziś), 'recurring' (TYLKO cykliczne: 'pokaż przypomnienia cykliczne/powtarzalne/codzienne'). Dla innego konkretnego dnia podaj day='YYYY-MM-DD'. "
    "'Co mam jutro' → scope='tomorrow'. 'Co mam w piątek/25 czerwca' → day=data.",
    {"type": "object", "properties": {
        "scope": {"type": "string", "enum": ["today", "tomorrow", "all", "done", "recurring"]},
        "day": {"type": "string", "format": "date",
                "description": "Konkretny dzień 'YYYY-MM-DD' (gdy użytkownik poda datę/dzień tygodnia)"}},
        "required": []},
    list_tasks,
))

register(Tool(
    "complete_task",
    "Odhacz JEDNĄ rzecz jako zrobioną: przypomnienie/zadanie (przestaje ponawiać) "
    "ALBO pozycję listy zakupów ('ketchup kupiony'). Podaj id, gdy użytkownik wskazał "
    "numer; albo query = sama NAZWA rzeczy, tak jak ją wypowiedział, BEZ nazwy listy "
    "i bez słowa 'kupione' (np. 'ketchup', nie 'zakupy spożywcze ketchup kupiony'); "
    "albo nic — wtedy odhacza to, które właśnie przypomina. Gdy użytkownik wypowiedział "
    "nazwę listy („zakupy spożywcze, ketchup kupiony”), podaj ją w list_name — pomaga "
    "wybrać właściwą pozycję, gdy ta sama rzecz jest na dwóch listach. Narzędzie samo "
    "znajdzie pozycję (radzi sobie z odmianą i literówkami) i samo zapyta, gdy pasuje "
    "kilka. Przy KILKU rzeczach naraz wywołaj je OSOBNO dla każdej. "
    "FAKTURY: jawne potwierdzenie zapłaty po nazwie („zapłacone bilet”, „faktura "
    "QuickFile zapłacona”) kieruj do mark_invoice_paid. Jeżeli complete_task dotyczy "
    "już powiązanego invoice reminderu, atomowo oznaczy fakturę jako zapłaconą i "
    "zamknie linked reminder.",
    {"type": "object", "properties": {
        "id":    {"type": "integer", "description": "Numer z listy (gdy użytkownik go podał)"},
        "query": {"type": "string",  "description": "Sama nazwa rzeczy, np. 'ketchup', 'Marek'"},
        "list_name": {"type": "string",
                      "description": "Nazwa listy, JEŚLI użytkownik ją wypowiedział (np. 'zakupy spożywcze'). Pomiń, gdy nie padła."}},
        "required": []},
    complete_task,
))

register(Tool(
    "snooze_task",
    "PRZEŁÓŻ istniejące przypomnienie na nowy termin — nie odhacza go i nie tworzy "
    "drugiego. Użyj na 'przełóż', 'przesuń', 'przenieś', 'przypomnij (jeszcze) o…', "
    "'przypomnij za godzinę', 'remind me in…', 'później' + nowy czas. Trzy przypadki: "
    "(a) podany numer ('#14 przełóż na 14') → id=14 + due_at; "
    "(b) podana nazwa ('zapłać za serwer przypomnij o 12', 'wizyta lekarz przełóż na "
    "18:35') → query = sama nazwa rzeczy + due_at; "
    "(c) gołe 'przypomnij za godzinę' tuż po pingu → tylko due_at, bez id i query "
    "(przełoży to, które właśnie nęka). "
    "due_at zawsze ISO 8601 z offsetem. To NIE jest 'załatwione' — użytkownik chce "
    "ZMIENIĆ GODZINĘ, nie zamknąć sprawę; nigdy nie używaj tu complete_task. "
    "Dla CAŁKIEM NOWEGO przypomnienia (nie ma go wśród aktywnych) → add_task.",
    {"type": "object", "properties": {
        "due_at": {"type": "string",
                   "description": "Nowy termin, ISO 8601 z offsetem, np. '2026-07-27T18:35:00+02:00'"},
        "id":     {"type": "integer", "description": "Numer przypomnienia (gdy użytkownik go podał)"},
        "query":  {"type": "string",
                   "description": "Sama nazwa przypomnienia, np. 'wizyta lekarz'. Pomiń przy gołym 'przypomnij za godzinę'."}},
        "required": ["due_at"]},
    snooze_task,
))

register(Tool(
    "update_task",
    "Zmień TREŚĆ istniejącego przypomnienia/zadania — w miejscu, bez odhaczania "
    "i bez tworzenia nowego; termin i cykl zostają. Użyj na: „popraw #N na X”, "
    "„#N ma być X”, „zmień treść przypomnienia Y na X”, „w #N zamiast Y ma być X” — "
    "TAKŻE gdy numer padł bez znaku # („409 popraw na …”). new_content = PEŁNA nowa "
    "treść. id, gdy użytkownik podał numer z listy przypomnień; inaczej query = obecna "
    "nazwa. To NIE jest complete_task (użytkownik nic nie zrobił), NIE snooze_task "
    "(godzina się nie zmienia) i NIE update_list_item (to przypomnienie, nie pozycja "
    "listy zakupów).",
    {"type": "object", "properties": {
        "new_content": {"type": "string", "description": "Pełna nowa treść przypomnienia"},
        "id":          {"type": "integer", "description": "Numer przypomnienia, gdy podany"},
        "query":       {"type": "string", "description": "Obecna nazwa przypomnienia, np. 'wziąć koncerty'"}},
        "required": ["new_content"]},
    update_task,
))

register(Tool(
    "add_to_list",
    "Dopisz rzecz(y) do nazwanej listy na DOWOLNY temat — zakupy LUB rzeczy do "
    "zabrania/przygotowania pod jakimś hasłem (np. 'montaż', 'wyjazd', 'narzędzia', "
    "'zakupy firmowe', 'jedzenie'). list_name = temat/wydarzenie (np. 'montaż'). "
    "Użyj zawsze, gdy użytkownik gromadzi rzeczy pod hasłem: 'na montaż muszę zabrać…', "
    "'pamiętaj, że na wyjazd wezmę…', 'dodaj do zakupów firmowych…'. "
    "To NIE zadanie ani przypomnienie — pozycje listy nie nękają.",
    {"type": "object", "properties": {
        "items": {"type": "array", "items": {"type": "string"},
                  "description": "Rzeczy do dopisania, np. ['wiertarka','kotwy','poziomica']"},
        "list_name": {"type": "string",
                      "description": "Temat/nazwa listy, np. 'montaż', 'wyjazd', 'zakupy firmowe'"}},
        "required": ["items"]},
    add_to_list,
))

register(Tool(
    "update_list_item",
    "Zmień treść ISTNIEJĄCEJ pozycji listy. WYŁĄCZNIE gdy użytkownik prosi o EDYCJĘ "
    "wprost: „zmień”, „popraw”, „ma być”, „zastąp”, albo wskazuje pozycję numerem "
    "(„#306 …”). Przykłady: „pręt M8 ma być 3 metry”, „zmień śruby na ocynkowane”. "
    "To NIE jest narzędzie do „dopisz/dodaj do listy X …” — tam wybierz add_to_list, "
    "nawet jeśli treść dotyczy rzeczy, która już na liście jest. "
    "new_content = PEŁNA nowa treść i MUSI zawierać całą dotychczasową (inaczej "
    "narzędzie odmówi, żeby nie skasować danych, których użytkownik nie kazał usuwać). "
    "tryb='dopisz' → w new_content podaj SAMĄ dopisywaną część, narzędzie doklei ją "
    "do starej treści. tryb='zastap' → świadome nadpisanie starej treści w całości. "
    "query = obecna nazwa pozycji. NIGDY nie realizuj edycji przez complete_task + "
    "add_to_list, bo stara pozycja trafi do historii jako kupiona, a na liście zostaną dwie.",
    {"type": "object", "properties": {
        "new_content": {"type": "string",
                        "description": "Pełna nowa treść, np. 'nakrętki M12 — 1 kg'; "
                                       "przy tryb='dopisz' sama dopisywana część"},
        "query":       {"type": "string",
                        "description": "Obecna nazwa pozycji, np. 'nakrętki M12'"},
        "id":          {"type": "integer", "description": "Numer pozycji, gdy podany"},
        "list_name":   {"type": "string", "description": "Nazwa listy, jeśli padła"},
        "tryb":        {"type": "string", "enum": ["dopisz", "zastap"],
                        "description": "'dopisz' = doklej do starej treści (użytkownik "
                                       "powiedział „#ID dopisz …”); 'zastap' = nadpisz "
                                       "całą pozycję (użytkownik powiedział „#ID zastąp "
                                       "…”). Pomiń, gdy nie padło żadne z tych słów."}},
        "required": ["new_content"]},
    update_list_item,
))

register(Tool(
    "remove_list_item",
    "USUŃ pozycję z listy — fizycznie, bez oznaczania jako zrobiona. Użyj, gdy "
    "użytkownik chce ją WYKREŚLIĆ: 'usuń jaka domena', 'skasuj z listy X', 'wykreśl "
    "pomidory', 'wywal to z listy', 'zdejmij z listy', 'dodałem przez pomyłkę'. "
    "Różnica jest istotna: complete_task znaczy KUPIONE/ZROBIONE (pozycja idzie do "
    "historii jako załatwiona), a remove_list_item znaczy TEGO TAM NIE MA (pozycja "
    "znika, bo była pomyłką albo przestała być potrzebna). query = sama nazwa pozycji, "
    "albo id, gdy użytkownik podał numer. Przy kilku pasujących narzędzie samo zapyta. "
    "Kasuje JEDNĄ pozycję, NIGDY całą listę — na „usuń listę X”, „skasuj pustą listę X” "
    "NIE używaj tego narzędzia (skasowałoby przypadkową pozycję); usuwania całych list "
    "agent nie obsługuje.",
    {"type": "object", "properties": {
        "query":     {"type": "string", "description": "Sama nazwa pozycji, np. 'jaka domena'"},
        "id":        {"type": "integer", "description": "Numer pozycji, gdy podany"},
        "list_name": {"type": "string", "description": "Nazwa listy, jeśli padła"}},
        "required": []},
    remove_list_item,
))

register(Tool(
    "show_list",
    "Pokaż nazwaną listę. Użyj na 'co mam zabrać na montaż', 'co potrzebuję na X', "
    "'jadę na montaż, co brać', 'co mam do kupienia', 'co do zamówienia firmowego', "
    "'pokaż listę X'. Bez list_name → wszystkie listy. list_name dopasowuje się rozmyte "
    "(np. 'firmowe' znajdzie 'zakupy firmowe', 'montaż' znajdzie listę montażową).",
    {"type": "object", "properties": {
        "list_name": {"type": "string", "description": "Temat/fragment nazwy listy (opcjonalnie)"}},
        "required": []},
    show_list,
))

register(Tool(
    "cancel_recurring",
    "Odwołaj/zatrzymaj cykliczne przypomnienie. Użyj, gdy użytkownik chce ZAKOŃCZYĆ "
    "powtarzanie (synonimy: 'odwołaj', 'skasuj', 'zatrzymaj', 'przestań przypominać', "
    "'usuń cykl', 'nie przypominaj już o…', 'wyłącz codzienne przypomnienie o…'). "
    "Podaj query = fragment treści (np. 'melatonina'). To wyłącza cykl — kolejne "
    "wystąpienia nie powstaną. NIE myl ze zwykłym 'załatwione' (które zamyka tylko "
    "dzisiejsze wystąpienie, a cykl trwa dalej).",
    {"type": "object", "properties": {
        "query": {"type": "string", "description": "Fragment treści cyklicznego przypomnienia, np. 'melatonina'"}},
        "required": []},
    cancel_recurring,
))
