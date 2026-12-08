"""Autoryzacja Gmaila — JEDNO konto na uruchomienie (serwer bez przeglądarki, tunel SSH).

Skrypt bierze PIERWSZE konto z listy, które nie ma jeszcze tokenu, autoryzuje je
i kończy działanie. Dzięki temu port 8765 zwalnia się czysto (proces się zamyka),
bez błędu 'Address already in use'.

Po prostu uruchamiaj ponownie, aż wszystkie 5 kont będzie miało token:
    venv/bin/python google_auth_gmail.py

Zakres: gmail.modify (czytanie, wysyłanie, odpowiadanie, etykiety; bez trwałego kasowania).
"""
import os

from google_auth_oauthlib.flow import InstalledAppFlow

import config

CREDENTIALS = config.GOOGLE_CREDENTIALS_PATH
SCOPES = ["https://www.googleapis.com/auth/gmail.modify"]
PORT = 8765

# alias -> adres (alias = nazwa pliku tokenu, adres = na ktore konto sie logowac)
ACCOUNTS = {
    "private":    "private@example.com",
    "personal":    "personal@example.com",
    "buzzwindmedia": "buzzwindmedia@gmail.com",
    "buzzwindpl":    "buzzwind.pl@gmail.com",
    "msgatesuk":     "msgatesuk@gmail.com",
    # Skrzynka, której bot NIE używa: nie ma jej ani w tools/gmail.py::ACCOUNTS,
    # ani w invoices.WORK_ACCOUNTS — i ma tak zostać. Alias jest tu wyłącznie po
    # to, żeby dało się token odtworzyć. Odkryte 09.10.2026 przy porównaniu
    # z produkcją: serwerowa wersja tego skryptu ten alias ma, HEAD go zgubił,
    # a token_gmail_rachunkibuzzwind.json leży w katalogu tokenów na serwerze
    # od 30.06.2026. Deploy bez tej linii odciąłby reautoryzację tej skrzynki.
    "rachunkibuzzwind": "rachunkibuzzwind@gmail.com",
}


def token_path(alias):
    return os.path.join(config.GMAIL_TOKEN_DIR, f"token_gmail_{alias}.json")


def main():
    done = [a for a in ACCOUNTS if os.path.exists(token_path(a))]
    todo = [a for a in ACCOUNTS if not os.path.exists(token_path(a))]

    print("Zautoryzowane:", ", ".join(done) if done else "(zadne)")
    if not todo:
        print("\nWszystkie 5 kont ma token. Nic do zrobienia.")
        return

    alias = todo[0]
    email = ACCOUNTS[alias]
    remaining = len(todo)

    print(f"Pozostalo do autoryzacji: {remaining}")
    print("\n" + "=" * 60)
    print(f">>> Autoryzuj konto: {email}")
    print("    W przegladarce zaloguj sie DOKLADNIE na to konto.")
    print("=" * 60)

    flow = InstalledAppFlow.from_client_secrets_file(CREDENTIALS, SCOPES)
    creds = flow.run_local_server(host="localhost", port=PORT, open_browser=False)

    with open(token_path(alias), "w") as f:
        f.write(creds.to_json())
    print(f"\n[OK] Zapisano token: token_gmail_{alias}.json")

    still = remaining - 1
    if still:
        print(f"\nZostalo {still} kont. Uruchom skrypt PONOWNIE ta sama komenda.")
    else:
        print("\nTo bylo ostatnie konto - wszystkie 5 gotowe.")


if __name__ == "__main__":
    main()
