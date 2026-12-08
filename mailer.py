"""Wysyłka e-maila z załącznikami przez SMTP (czysta biblioteka standardowa).

Domyślnie skonfigurowane pod Gmaila (smtp.gmail.com:587, STARTTLS) z HASŁEM
APLIKACJI Google. Działa też z dowolnym SMTP (np. domena przez SEOHost) —
wystarczy ustawić SMTP_HOST/PORT/USER/PASS w .env.
"""
import smtplib
import ssl
from email.message import EmailMessage
from pathlib import Path

import config

# Rozszerzenie → (maintype, subtype) dla załączników.
_MIME = {
    ".pdf":  ("application", "pdf"),
    ".dxf":  ("application", "dxf"),
    ".txt":  ("text", "plain"),
    ".json": ("application", "json"),
    ".png":  ("image", "png"),
    ".jpg":  ("image", "jpeg"),
    ".jpeg": ("image", "jpeg"),
}


def build_message(to, subject, body, attachments=None) -> EmailMessage:
    msg = EmailMessage()
    msg["From"] = config.SMTP_FROM or config.SMTP_USER
    msg["To"] = to
    msg["Subject"] = subject
    msg.set_content(body)
    for f in attachments or []:
        f = Path(f)
        maintype, subtype = _MIME.get(f.suffix.lower(), ("application", "octet-stream"))
        msg.add_attachment(f.read_bytes(), maintype=maintype, subtype=subtype, filename=f.name)
    return msg


def send_email(to, subject, body, attachments=None) -> None:
    """Wyślij e-mail. Rzuca wyjątek przy błędzie SMTP — woła się to w wątku,
    a wołający łapie i raportuje użytkownikowi."""
    if not (config.SMTP_USER and config.SMTP_PASS):
        raise RuntimeError("Brak SMTP_USER / SMTP_PASS w .env — ustaw, żeby wysyłać maile.")
    msg = build_message(to, subject, body, attachments)
    ctx = ssl.create_default_context()
    if config.SMTP_PORT == 465:
        with smtplib.SMTP_SSL(config.SMTP_HOST, config.SMTP_PORT, context=ctx, timeout=30) as s:
            s.login(config.SMTP_USER, config.SMTP_PASS)
            s.send_message(msg)
    else:
        with smtplib.SMTP(config.SMTP_HOST, config.SMTP_PORT, timeout=30) as s:
            s.starttls(context=ctx)
            s.login(config.SMTP_USER, config.SMTP_PASS)
            s.send_message(msg)
