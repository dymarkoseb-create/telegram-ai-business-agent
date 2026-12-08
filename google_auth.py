"""Jednorazowa autoryzacja Google (serwer bez przeglądarki, przez tunel SSH).
Uruchom raz: tworzy token.json z refresh tokenem dla kalendarza.
"""
from google_auth_oauthlib.flow import InstalledAppFlow

import config

SCOPES = ["https://www.googleapis.com/auth/calendar"]
CREDENTIALS = config.GOOGLE_CREDENTIALS_PATH
TOKEN = config.CALENDAR_TOKEN_PATH

flow = InstalledAppFlow.from_client_secrets_file(CREDENTIALS, SCOPES)
# Serwer nasłuchuje na porcie 8765; nie próbuje sam otwierać przeglądarki.
creds = flow.run_local_server(host="localhost", port=8765, open_browser=False)

with open(TOKEN, "w") as f:
    f.write(creds.to_json())

print("OK — token zapisany:", TOKEN)
