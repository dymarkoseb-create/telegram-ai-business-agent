"""„ucisz na dziś” / „odcisz” i bramka wiadomości proaktywnych (S1, 20.11.2026).

Bramka (`wolno`) to jedno miejsce, które każdy producent wiadomości
proaktywnej pyta przed wysyłką: wyciszenie użytkownika (decyzja e) i limit
6/h z priorytetami (decyzja d, `polityka.limit_pozwala`). Cisza nocna NIE jest
tu — zależy od rodzaju wysyłki i liczy ją `polityka.decyzja` /
`polityka.termin_do_wyslania`.

Wyciszenie:
- wstrzymuje przypomnienia (pierwsze i powtórki), zaczepki, alerty, dopiski
  i ponaglenia poczty oraz wiadomości o terminie;
- NIE wstrzymuje odpowiedzi na wiadomości użytkownika, briefu, skanu faktur,
  awarii ani potwierdzeń zleceń (priorytet 0) — brief zbiera to, co wyciszone,
  więc nic nie znika;
- trwa do najbliższej 08:00 (`polityka.koniec_wyciszenia`), stan w `settings`
  (`wyciszenie_do`), więc przeżywa restart;
- kończy się JEDNĄ wiadomością zbiorczą (o 08:00 albo w odpowiedzi na
  „odcisz”) zamiast zalewu: zaległe przypomnienia z numerami, wstrzymane
  alerty poczty, wiadomości o terminie. Zadania z niej liczą się jak ping
  w swoim epizodzie (`database.zapisz_pozycje_zbiorczej`)."""
import logging
from datetime import datetime, timedelta, timezone

import database as db
import polityka

logger = logging.getLogger(__name__)

KLUCZ = "wyciszenie_do"


def _z_iso(wartosc):
    try:
        return datetime.fromisoformat(wartosc) if wartosc else None
    except ValueError:
        return None


async def wyciszone_do(chat_id):
    return _z_iso(await db.get_setting(int(chat_id), KLUCZ, None))


async def wyciszone(chat_id, teraz=None):
    teraz = teraz or datetime.now(timezone.utc)
    do = await wyciszone_do(chat_id)
    return do is not None and teraz < do


async def wolno(chat_id, rodzaj, teraz=None):
    """Czy wiadomość proaktywna `rodzaj` może wyjść TERAZ (wyciszenie + 6/h).
    Odmowa = producent spróbuje przy następnym przebiegu (nic nie jest
    kolejkowane w pamięci procesu)."""
    if chat_id is None:
        return False
    teraz = teraz or datetime.now(timezone.utc)
    p = polityka.PRIORYTET.get(rodzaj, 2)
    if p > 0 and await wyciszone(chat_id, teraz):
        return False
    ile = await db.ile_wysylek_od(int(chat_id), teraz - timedelta(hours=1))
    return polityka.limit_pozwala(ile, rodzaj)


async def ucisz(chat_id, teraz=None):
    teraz = teraz or datetime.now(timezone.utc)
    do = polityka.koniec_wyciszenia(teraz)
    await db.set_setting(int(chat_id), KLUCZ, do.astimezone(timezone.utc).isoformat())
    kiedy = ("jutra 08:00" if do.date() != polityka.lokalnie(teraz).date()
             else "08:00")
    logger.info("WYCISZENIE: do %s", do.isoformat())
    return (f"🔕 Wyciszone do {kiedy}. Przypomnienia, poczta i terminy poczekają — "
            "odpowiedzi na Twoje wiadomości, brief i awarie dalej przychodzą.\n"
            "Napisz „odcisz”, żeby zakończyć wcześniej.")


async def odcisz(chat_id, teraz=None):
    """Odpowiedź na „odcisz”: koniec wyciszenia + to, co czekało."""
    teraz = teraz or datetime.now(timezone.utc)
    if not await wyciszone(chat_id, teraz):
        return "Nic nie jest wyciszone."
    await db.set_setting(int(chat_id), KLUCZ, "")
    tresc = await _zbierz_i_oznacz(chat_id, teraz)
    logger.info("WYCISZENIE: zakończone przez „odcisz”")
    if not tresc:
        return "🔔 Wyciszenie zakończone. Nic w tym czasie nie czekało."
    return "🔔 Wyciszenie zakończone. W tym czasie czekało:\n" + tresc


async def zbiorcza_po_koncu(bot, chat_id, teraz=None):
    """Job (co minutę, z workera przypomnień): wyciszenie minęło → jedna
    wiadomość zbiorcza. True = wyciszenie właśnie się skończyło."""
    if chat_id is None:
        return False
    teraz = teraz or datetime.now(timezone.utc)
    do = await wyciszone_do(chat_id)
    if do is None or teraz < do:
        return False
    await db.set_setting(int(chat_id), KLUCZ, "")
    import wyjscie
    tresc = await _zbierz_i_oznacz(chat_id, teraz, wyslij=True)
    if tresc:
        tekst = "🔔 Koniec wyciszenia. W tym czasie czekało:\n" + tresc
        await wyjscie.wyslij(bot, int(chat_id), tekst, "zbiorcza")
        await db.zapisz_wyslane(int(chat_id), "zbiorcza", tekst)
    logger.info("WYCISZENIE: koniec o %s — zbiorcza %s", do.isoformat(),
                "wysłana" if tresc else "pusta")
    return True


async def _zbierz_i_oznacz(chat_id, teraz, wyslij=False):
    """Treść zbiorczej i oznaczenie pozycji jako przekazanych: zadania — ping
    w epizodzie, alerty poczty — `notified_at`, terminy — wpis w rejestrze."""
    from tools import mail_watch            # leniwie: mail_watch ciągnie openai
    from tools import terminy
    linie, pozycje = [], []
    for task_id, content, due_at in await db.get_open_reminders(int(chat_id)):
        if due_at and datetime.fromisoformat(due_at) <= teraz:
            linie.append(f"⏰ #{task_id} {content}")
            pozycje.append((task_id, due_at))
    alerty = [w for w in await db.get_open_mail_watch() if not w["notified_at"]]
    for w in alerty:
        linie.append(mail_watch.tekst_alertu(w))
    terminy_teraz = await terminy.do_wyslania(teraz)
    for _obiekt, tekst, _hist in terminy_teraz:
        linie.append(tekst)
    if pozycje:
        await db.zapisz_pozycje_zbiorczej(int(chat_id), pozycje, teraz)
    for w in alerty:
        pola = {"notified_at": teraz.isoformat()}
        if not w["oczekuje_odpowiedzi"]:
            pola["status"] = "ignored_auto"
        await db.update_mail_watch(w["id"], **pola)
    for obiekt, _tekst, _hist in terminy_teraz:
        # Termin przekazany w zbiorczej — nie wyjdzie drugi raz osobno.
        await db.zapisz_wysylke(int(chat_id), "termin_w_zbiorczej", obiekt=obiekt)
    return "\n\n".join(linie)
