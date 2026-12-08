"""Zadanie 27b(4) — eksport kandydatów i potwierdzonych korekt do przeglądu.

Uruchamiany LOKALNIE przez ssh, skrypt idzie na stdin pythona z venv produkcji,
baza otwierana TYLKO DO ODCZYTU (`mode=ro`), wynik JSON na stdout:

    ssh user@your-server "/home/user/agent/venv/bin/python - \\
        --db /home/user/agent/agent.db" < korekty_eksport.py \\
        > dowody/korekty_$(date +%F).json

Bez importów z agenta (sam sqlite3), więc nie dotyka konfiguracji ani .env.

Pola pozycji: korekta_id, status, tura_id, data, polecenie, narzedzia (z
argumentami — już zredagowane przy zapisie tury: body/text/gist zakryte,
zapytania o maile do 60 zn.), odpowiedz (≤200 zn.), powod, sygnal_tura_id,
nastepna (następna wiadomość użytkownika w tym czacie, ≤120 zn.).
BEZ TREŚCI MAILI: odpowiedź tury z narzędziem pocztowym (odczyt, szukanie,
projekt, wysyłka) jest zakryta — to tam ląduje treść maila."""

import argparse
import json
import sqlite3
import sys
from datetime import datetime, timezone

STATUSY = ("kandydat_auto", "kandydat", "potwierdzona")
NARZEDZIA_POCZTY = {"read_email", "search_emails", "draft_reply", "draft_email",
                    "send_pending"}
LIMIT_ODPOWIEDZI = 200
LIMIT_NASTEPNEJ = 120
LIMIT_POLECENIA = 200
ZAKRYTE = "<zakryte: poczta>"


def _slad(tools_json):
    try:
        s = json.loads(tools_json or "{}")
    except (TypeError, ValueError):
        s = {}
    return s if isinstance(s, dict) else {}


# S5 (20.11.2026): `tury.reply` jest od teraz zapisywany w CAŁOŚCI, więc
# zakrycie musi łapać każdą turę, w której odpowiedź mogła powstać z treści
# maila: narzędzia pocztowe, odczyt źródła faktury (treść maila + załączniki,
# 28c), skrót B2 „jaka kwota w M20” (znacznik `zrodlo_mail`) i skrót
# „odpowiedziałem na M<id>” (streszczenie dopisku klienta).
NARZEDZIA_Z_TRESCIA_MAILA = {"read_invoice_source", "read_invoice_email"}
SKROTY_Z_TRESCIA_MAILA = {"odpowiedzialem"}


def _odpowiedz(reply, slad):
    nazwy = {n.get("tool") for n in slad.get("narzedzia") or []}
    znaczniki = slad.get("znaczniki") or {}
    if (nazwy & (NARZEDZIA_POCZTY | NARZEDZIA_Z_TRESCIA_MAILA)
            or "zrodlo_mail" in znaczniki
            or slad.get("skrot") in SKROTY_Z_TRESCIA_MAILA):
        return ZAKRYTE
    return (reply or "")[:LIMIT_ODPOWIEDZI]


def eksport(sciezka_bazy, statusy=STATUSY):
    c = sqlite3.connect(f"file:{sciezka_bazy}?mode=ro", uri=True)
    try:
        znaki = ", ".join("?" for _ in statusy)
        korekty = c.execute(
            f"""SELECT k.id, k.status, k.tura_id, k.powod, k.sygnal_tura_id,
                       t.chat_id, t.created_at, t.user_text, t.tools_json, t.reply
                FROM korekty k LEFT JOIN tury t ON t.id = k.tura_id
                WHERE k.status IN ({znaki}) ORDER BY k.tura_id, k.id""",
            tuple(statusy)).fetchall()
        pozycje = []
        for (kid, status, tura_id, powod, sygnal, chat_id, data, polecenie,
             tools_json, reply) in korekty:
            slad = _slad(tools_json)
            nastepna = None
            if tura_id is not None and chat_id is not None:
                r = c.execute(
                    """SELECT user_text FROM tury WHERE chat_id = ? AND id > ?
                       ORDER BY id LIMIT 1""", (chat_id, tura_id)).fetchone()
                nastepna = (r[0] or "")[:LIMIT_NASTEPNEJ] if r else None
            pozycje.append({
                "korekta_id": kid, "status": status, "tura_id": tura_id,
                "data": data, "polecenie": (polecenie or "")[:LIMIT_POLECENIA],
                "narzedzia": slad.get("narzedzia") or [],
                "skrot": slad.get("skrot"), "znaczniki": slad.get("znaczniki") or {},
                "odpowiedz": _odpowiedz(reply, slad), "powod": powod,
                "sygnal_tura_id": sygnal, "nastepna": nastepna,
            })
    finally:
        c.close()
    return {"wygenerowano": datetime.now(timezone.utc).isoformat(),
            "statusy": list(statusy), "liczba": len(pozycje), "pozycje": pozycje}


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default="/home/user/agent/agent.db")
    args = ap.parse_args(argv)
    # Bajty UTF-8 wprost: kodowanie stdout zależy od terminala (cp1250 lokalnie),
    # a plik wynikowy ma być zawsze UTF-8.
    tekst = json.dumps(eksport(args.db), ensure_ascii=False, indent=1) + "\n"
    sys.stdout.buffer.write(tekst.encode("utf-8"))


if __name__ == "__main__":
    main()
