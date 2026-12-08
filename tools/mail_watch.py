"""Monitor poczty (zadanie 25-1): alerty o ważnych mailach i pilnowanie odpowiedzi.

Job `check_mail` w `bot.py` woła `cykl()` co MAIL_WATCH_INTERVAL_MIN minut.

TEN MODUŁ NIE REJESTRUJE ŻADNEGO NARZĘDZIA i NIE MA GO w `tools/__init__.py`
(tam import = rejestracja) — tak samo jak `tools/brief.py`. REGISTRY zostaje
na 36, prompt routera bajt w bajt (md5 `dbbae820…`). Jedyny styk z rozmową to
skrót „M<id> załatwione/ignoruj” w `llm.py`, wykonywany PRZED routerem.

Przebieg cyklu:
  1. każda skrzynka z MAIL_WATCH_ACCOUNTS: `newer_than:1d`, max
     MAIL_WATCH_MAX_PER_ACCOUNT; id znane z `mail_seen`/`mail_watch` odpadają;
  2. filtr ZEROKOSZTOWY (bez modelu) — własny nadawca, lista mailingowa,
     no-reply, mail fakturowy (te zostają skanerowi faktur);
  3. reszta → jedno wywołanie GPT_MODEL na mail: kategoria, streszczenie,
     oczekuje_odpowiedzi;
  4. `zwykle` → tylko `mail_seen`; trzy pozostałe → `mail_watch` (open) i alert.
Cisza nocna 22–08 (`polityka.w_ciszy`, wspólna dla wszystkich wysyłek
proaktywnych od 20.11): alerty czekają (notified_at NULL) do pierwszego cyklu po
końcu ciszy. Tak samo przy „ucisz na dziś” i przy limicie 6/h
(`tools/wyciszenie.wolno`).

Liczba „M<id>” ma literę, żeby nie kolidowała z numerami przypomnień i faktur
(reguła numeru 27e łapie gołe liczby).

Zadanie 25-3 → S1 (20.11.2026): urząd/księgowość i hosting/domeny z terminem
w mailu NIE dostają już przypomnienia (było: zadanie nękane co 15 min bez
limitu — M19 Tide, 24 wiadomości 20.11). Termin idzie do briefu („📌 Terminy”)
i jedną wiadomością dzień przed terminem o 08:00 (`tools/terminy.py`). Nadawca z `mail_ignore` („M<id> ignoruj nadawcę”) odpada
w filtrze bez modelu.
"""
import asyncio
import json
import logging
import re
from datetime import date, datetime, time, timedelta, timezone
from email.utils import parseaddr

from openai import AsyncOpenAI

import config
import database as db
import polityka
import wyjscie

from . import gmail as gmail_tool
from . import wyciszenie
from . import invoices as faktury_tool

logger = logging.getLogger(__name__)

# Jeden cykl naraz w tym procesie (jak _SCAN_LOCK skanera faktur).
_WATCH_LOCK = asyncio.Lock()

KATEGORIE_WAZNE = ("zapytanie_klienta", "urzad_ksiegowosc", "hosting_domeny")
KATEGORIE = KATEGORIE_WAZNE + ("zwykle",)
NAZWA_KATEGORII = {
    "zapytanie_klienta": "zapytanie klienta",
    "urzad_ksiegowosc": "urząd/księgowość",
    "hosting_domeny": "hosting/domeny",
}
STRESZCZENIE_MAX = 140
TRESC_DO_MODELU = 1500
# 25-3: tu termin z maila to CZYNNOŚĆ do terminu → przypomnienie. Zapytanie klienta
# z terminem przypomnienia nie dostaje — tam pilnują ponaglenia.
KATEGORIE_Z_TERMINEM = ("urzad_ksiegowosc", "hosting_domeny")
_TERMIN_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

_NOREPLY_RE = re.compile(
    r"^(no-?reply|do-?not-?reply|donotreply|mailer-daemon)", re.IGNORECASE)
_PRECEDENCE_RE = re.compile(r"\b(bulk|list|junk)\b", re.IGNORECASE)
_SPACJE_RE = re.compile(r"\s+")      # streszczenia/tematy w komunikatach
# `_TAG_RE` usunięty w B1 (17.11.2026): zdejmowanie samych tagów zostawiało CSS
# z `<style>`. Czyszczeniem zajmuje się `gmail.czysty_tekst` (jeden punkt prawdy).

_AI_CLIENT = None

# Ile dni po odpowiedzi wątek jest dalej pilnowany pod kątem dopisków klienta (25-2).
DNI_PO_ODPOWIEDZI = 7

# Błędy (punkt 7, izolacja per skrzynka). Oba liczniki w pamięci procesu:
# restart je zeruje, co najwyżej opóźnia ostrzeżenie albo daje mailowi nowe próby.
PROG_OSTRZEZENIA = 3
MAX_PROB_MODELU = 3
_nieudane_skrzynki = {}      # alias → cykle z rzędu z błędem tej skrzynki
_proby_modelu = {}           # (konto, gmail_msg_id) → nieudane próby modelu


def _gpt_client():
    global _AI_CLIENT
    if _AI_CLIENT is None:
        _AI_CLIENT = AsyncOpenAI(
            api_key=config.OPENAI_API_KEY,
            timeout=config.INVOICE_AI_REQUEST_TIMEOUT_SECONDS,
            max_retries=config.INVOICE_AI_MAX_RETRIES,
        )
    return _AI_CLIENT


# ----------------------------- adresy -----------------------------

def adres(naglowek):
    """Nagłówek From → znormalizowany adres (małe litery; dla Gmaila bez kropek
    i „+dopisku” w części lokalnej — `buzzwind.pl@gmail.com` == `buzzwindpl@…`)."""
    _, email = parseaddr(naglowek or "")
    email = email.strip().lower()
    if "@" not in email:
        return email
    lokalna, domena = email.rsplit("@", 1)
    if domena in ("gmail.com", "googlemail.com"):
        lokalna = lokalna.split("+", 1)[0].replace(".", "")
        domena = "gmail.com"
    return f"{lokalna}@{domena}"


def wlasne_adresy():
    """Adresy WSZYSTKICH skrzynek z tools/gmail.py, także spoza monitora."""
    return {adres(a) for a in gmail_tool.ACCOUNTS.values()}


def _nadawca(naglowek):
    nazwa, email = parseaddr(naglowek or "")
    return (nazwa or email or naglowek or "(nieznany)").strip()


def _alias_konta(konto):
    for alias, adr in gmail_tool.ACCOUNTS.items():
        if adr == konto:
            return alias
    return None


# ----------------------------- czas i cisza -----------------------------

def w_ciszy(teraz=None):
    """Cisza nocna — ta sama dla wszystkich wysyłek proaktywnych (polityka)."""
    return polityka.w_ciszy(teraz or datetime.now(timezone.utc))


def _z_ms(ms):
    return datetime.fromtimestamp(int(ms) / 1000, tz=timezone.utc)


def _z_iso(s):
    return datetime.fromisoformat(s) if s else None


def godziny_aktywne(od, do):
    """Godziny między `od` a `do` liczone TYLKO poza ciszą nocną.

    Krok po pełnych godzinach UTC — przy strefach z offsetem całogodzinnym
    (London, Warsaw) to te same granice, co godziny lokalne."""
    if od is None or do <= od:
        return 0.0
    suma = timedelta()
    t = od
    while t < do:
        nastepna = min(do, t.replace(minute=0, second=0, microsecond=0)
                       + timedelta(hours=1))
        if not w_ciszy(t):
            suma += nastepna - t
        t = nastepna
    return suma.total_seconds() / 3600


# ----------------------------- Gmail (sync, w wątku) -----------------------------

def _lista_ids_sync(alias, limit):
    svc = gmail_tool._service(alias)
    res = svc.users().messages().list(
        userId="me", q="newer_than:1d", maxResults=limit).execute()
    return [m["id"] for m in res.get("messages", [])]


def _pobierz_sync(alias, msg_id):
    svc = gmail_tool._service(alias)
    return svc.users().messages().get(userId="me", id=msg_id, format="full").execute()


# ----------------------------- filtr zerokosztowy -----------------------------

def powod_odsiewu(msg, wlasne):
    """Powód odrzucenia BEZ modelu albo None (mail idzie do klasyfikacji).

    Sprawdzenie „już w invoices” jest osobno (`db.mail_is_invoice`), bo wymaga bazy."""
    payload = msg.get("payload", {})
    naglowek = gmail_tool._header
    od = adres(naglowek(payload, "From"))
    if od in wlasne:
        return "wlasny_adres"
    if naglowek(payload, "List-Unsubscribe") or _PRECEDENCE_RE.search(
            naglowek(payload, "Precedence")):
        return "lista_mailingowa"
    if _NOREPLY_RE.match(od.split("@", 1)[0]):
        return "noreply"
    temat = naglowek(payload, "Subject")
    # Powiadomienia płatnicze (Direct Debit, statement, „bill is here”…) — ten sam
    # wzorzec, którym skaner faktur odrzuca je przed modelem: na pewno nie zapytanie.
    if faktury_tool._excluded_reason(temat):
        return "powiadomienie_platnicze"
    # Mail fakturowy zostaje skanerowi faktur.
    if faktury_tool._list_pdf_attachments(msg) and \
            faktury_tool.POSITIVE_SUBJECT_RE.search(temat or ""):
        return "faktura_pdf"
    return None


# ----------------------------- reguły deterministyczne (29b) -----------------------------
# Cel: ten sam mail = zawsze ta sama decyzja. Pomiar klasyfikatora 17.11.2026
# pokazał, że sam model gubi ~5 alertów na 129 maili przy BAJTOWO IDENTYCZNYM
# wejściu (9 zmian kategorii w dwóch przebiegach tego samego kodu), więc
# oczywiste klasy rozstrzygamy PRZED modelem. Reguły stoją POZA `klasyfikuj`,
# więc prompt klasyfikatora zostaje bajtowo bez zmian (md5 9f55dc18…).
#
# Sygnał decyzyjny bierzemy z TEMATU i z kanału NADAWCY, nigdy z całej treści:
# pierwsza wersja liczyła frazy w całym tekście i łapała STOPKI — „get in touch”,
# „payment received”, „guidance” w podpisie dawały fałszywe trafienia na Virgin
# Money, PayPal, Microsoft i Companies House. Po zawężeniu do tematu fałszywych
# trafień na realnej populacji 130 maili jest zero.

def _zb(*wzorce):
    return re.compile("|".join(wzorce), re.IGNORECASE)


# --- kanały nadawcy ---
NAD_URZAD = _zb(r"@(?:[\w.-]+\.)?hmrc\.gov\.uk", r"@(?:[\w.-]+\.)?companieshouse\.gov\.uk",
                r"@(?:[\w.-]+\.)?gov\.uk", r"@(?:[\w.-]+\.)?(?:gov|zus|podatki)\.pl")
NAD_BIULETYN_URZAD = _zb(r"@advice\.hmrc\.gov\.uk", r"@(?:news|newsletter|bulletin)\.",
                         r"help and support")
NAD_HOSTING = _zb(r"@(?:[\w.-]+\.)?seohost\.", r"@(?:[\w.-]+\.)?ovh\.",
                  r"@(?:[\w.-]+\.)?hostinger\.", r"@(?:[\w.-]+\.)?godaddy\.",
                  r"@(?:[\w.-]+\.)?namecheap\.", r"@(?:[\w.-]+\.)?home\.pl",
                  r"@(?:[\w.-]+\.)?nazwa\.pl")
# Platformy wdrożeniowe — rozpoznanie incydentu bezpieczeństwa (decyzja 5).
NAD_PLATFORMA = _zb(r"@(?:[\w.-]+\.)?railway\.app", r"@(?:[\w.-]+\.)?vercel\.",
                    r"@(?:[\w.-]+\.)?netlify\.", r"@(?:[\w.-]+\.)?heroku",
                    r"@(?:[\w.-]+\.)?cloudflare\.", r"@(?:[\w.-]+\.)?digitalocean\.",
                    r"@(?:[\w.-]+\.)?hetzner\.", r"@(?:[\w.-]+\.)?amazonaws\.com",
                    r"@(?:[\w.-]+\.)?github\.com")
# NADAWCY FINANSOWI — wierzyciele i dostawcy mediów z REALNYCH skrzynek
# (odczyt populacji 30 dni, 18.11.2026). Tylko przy nich działają OGÓLNE frazy
# windykacyjne reguły c) („get in touch”, „we can help”) — poprawka Sebastiana
# 18.11: te same słowa w marketingu znaczą co innego. Dopisanie nowego banku to
# jedna linia tutaj; frazy jednoznaczne działają od KAŻDEGO nadawcy.
NAD_FINANSOWY = _zb(r"@(?:[\w.-]+\.)?banka\.", r"@(?:[\w.-]+\.)?bankb\.co",
                    r"@(?:[\w.-]+\.)?lendera\.", r"@(?:[\w.-]+\.)?bankc\.",
                    r"@(?:[\w.-]+\.)?bankd\.", r"@(?:[\w.-]+\.)?energyco",
                    r"@(?:[\w.-]+\.)?vodafone\.", r"@(?:[\w.-]+\.)?paypal\.",
                    r"@(?:[\w.-]+\.)?stripe\.", r"@(?:[\w.-]+\.)?2checkout\.")

# --- a) ALERT: pismo urzędowe z terminem albo sankcją (decyzja 1) ---
_T_A_PISMO = _zb(r"confirmation statement", r"accounts? (?:now )?(?:due|overdue)",
                 r"file your accounts", r"penalt", r"late filing", r"strike[- ]off",
                 r"dissolution", r"final reminder", r"you must (?:pay|file)",
                 r"wezwanie", r"zezna[nń]", r"\bkara\b", r"upomnienie")
# --- a) BEZ ALERTU: potwierdzenie złożenia (decyzja 1: M14, M15) ---
_T_A_POTWIERDZENIE = _zb(r"accounts? (?:received|accepted)",
                         r"(?:statement|document|return)s? (?:was |were |have been |"
                         r"has been )?(?:accepted|received)",
                         r"(?:have been|has been|was) (?:received|accepted|filed)",
                         r"filed successfully", r"przyj[eę]t[oy] (?:do )?z[łl]o[żz]on")
# --- a) BEZ ALERTU: biuletyn urzędowy ---
_T_A_BIULETYN = _zb(r"webinar", r"newsletter", r"bulletin", r"what'?s new",
                    r"know what to pay", r"are you paying", r"simplify your",
                    r"\btips\b", r"e[- ]?learning", r"biuletyn", r"poradnik")
# --- b) BEZ ALERTU: potwierdzenie spłaty ---
_T_B_POTWIERDZENIE = _zb(r"thanks for your repayment", r"thank you for your payment",
                         r"payment received", r"we'?ve received your payment",
                         r"dzi[eę]kujemy za (?:wp[łl]at|p[łl]atno)",
                         r"potwierdzenie (?:wp[łl]aty|sp[łl]aty)")
# --- c) ALERT: kontakt w sprawie zaległości ---
# jednoznaczne — od każdego nadawcy; ogólne — tylko od nadawcy finansowego.
_T_C_JEDNOZNACZNE = _zb(r"arrears", r"repayment plan", r"payment plan",
                        r"please send us payment", r"settle your",
                        r"zaleg[łl]o", r"zad[łl]u[żz]en", r"windykacj")
_T_C_OGOLNE = _zb(r"get in touch", r"let'?s get this sorted",
                  r"find the best solution", r"we can help", r"could help you")
# --- B) ALERT: bank wymaga działania (decyzja Sebastiana 18.11) ---
# TYLKO od nadawców finansowych z listy c) — „action required” i „verify your
# details” w marketingu znaczą co innego. Przykład: Tide „An update on your
# unused online debit card” (M19), którego dotąd oceniał model i był chwiejny.
_T_B_BANK_DZIALANIE = _zb(r"unused (?:\w+ )*card", r"card (?:is |will be |being )?"
                          r"(?:cancel|clos|block|suspend|deactivat)",
                          r"account (?:is |will be |being )?(?:clos|suspend|restrict)",
                          r"action required", r"verify your (?:details|identity|account)",
                          r"aktualizacj[aię] karty", r"wymagane dzia[łl]anie")
# --- d) ALERT: zaległe/nieudane płatności ---
_T_D_BRAK = _zb(r"missed (?:\w+ )?payments?", r"you'?ve missed", r"failed payment",
                r"payment failed", r"payment (?:was )?declined", r"unpaid",
                r"overdue", r"nieop[łl]acon", r"brak p[łl]atno[śs]ci")
# --- e) BEZ ALERTU: wyciąg ---
# Samo słowo „statement” wystarczy — wzorzec „your … statement” nie łapał
# realnego „Your November lendera account statement” (audyt luk 18.11). Alertów
# to nie zabiera: wszystkie reguły alertowe są sprawdzane PRZED tą, więc
# „Your statement shows an overdue balance” dalej idzie w `d_zalegle_platnosci`,
# a „File your confirmation statement” w `a_pismo_urzedowe`.
_T_E_WYCIAG = _zb(r"\bstatement\b", r"e[- ]?statement", r"wyci[ąa]g")
# --- f) ALERT: prośba o odczyt licznika ---
_T_F_LICZNIK = _zb(r"meter reading", r"odczyt licznika", r"stan licznika")
# --- g) ALERT: stan domeny/hostingu (poprawka Sebastiana 18.11: samo „renew”
#        NIE wystarcza — musi być wygaśnięcie/usunięcie/zawieszenie albo
#        odnowienie DO ZAPŁATY; promocja z „odnów” nie daje alertu) ---
_T_G_STAN = _zb(r"wygas", r"expir", r"usuni[eę]t", r"deleted", r"suspend",
                r"zawieszon", r"zablokowan")
_T_G_ODNOWIENIE = _zb(r"renew", r"odnowien", r"odn[oó]w")
_T_G_DO_ZAPLATY = _zb(r"invoice", r"faktur", r"payment due", r"due for payment",
                      r"do zap[łl]aty", r"p[łl]atno[śs][ćc]")
# --- g) BEZ ALERTU: promocja domen/hostingu ---
_T_G_PROMO = _zb(r"promocj", r"black (?:month|friday|week)", r"rabat", r"zni[żz]k",
                 r"wyj[ąa]tkowych cenach", r"\d+\s?% ?(?:off|taniej)", r"cyber monday",
                 r"oferta specjalna", r"\bsale\b", r"taniej")
_T_DOMENOWY = _zb(r"domen", r"domain", r"hosting", r"\bssl\b", r"\bdns\b",
                  r"certyfikat", r"serwer")
# --- 3) ALERT: termin płatności (decyzja 3). Przy płatności automatycznej (B4)
#        alert jest informacyjny i BEZ przypomnienia — robi to już
#        `zapewnij_przypomnienie`, które przy `platnosc_auto` zwraca None.
_T_TERMIN_PLATNOSCI = _zb(r"payment is due", r"payment due", r"bill is due",
                          r"due (?:tomorrow|today)", r"zap[łl]a[ćc] do",
                          r"termin p[łl]atno[śs]ci")
# --- 4) BEZ ALERTU: kod logowania/weryfikacyjny (decyzja 4) ---
_T_K_KOD = _zb(r"log ?in to\b", r"login code", r"verification code",
               r"security code", r"one[- ]time (?:code|password)", r"\botp\b",
               r"single[- ]use code", r"access code", r"\bpasscode\b",
               r"kod (?:logowania|weryfikacyjny|jednorazowy|dost[eę]pu)")
# --- 5) ALERT: incydent bezpieczeństwa u dostawcy (decyzja 5) ---
_T_I_SECURITY = _zb(r"security (?:update|incident|breach|advisory|notice)",
                    r"data breach", r"incydent bezpiecze[nń]stwa",
                    r"naruszenie (?:danych|bezpiecze[nń]stwa)")
# Rozmowa (odpowiedź w wątku) — zawsze model, żadna reguła.
_ODPOWIEDZ_W_WATKU_RE = re.compile(r"^\s*(re|odp|fwd|fw)\s*:", re.IGNORECASE)
# Apostrof typograficzny: realne tematy mają „You’ve missed…”, „It’s statement
# time” (odczyt skrzynek 18.11), a wzorce piszemy prostym apostrofem.
_APOSTROF_RE = re.compile(r"[’‘`´]")


def ocena_regulowa(od, temat):
    """Deterministyczna decyzja PRZED modelem albo None (wtedy decyduje model).

    → {"decyzja": "alert"|"bez", "regula": <nazwa>, "kategoria": <nazwa|None>}.

    KOLEJNOŚĆ WIĄŻĄCA: najpierw WSZYSTKIE reguły alertowe, potem „bez alertu” —
    reguła negatywna nie może wyłączyć maila, który pasuje też do alertowej
    (newsletter HMRC z terminem płatności → alert). Jedyny wyjątek jest wpisany
    w samą regułę a): potwierdzenie złożenia („Accounts accepted”) nie jest
    pismem z terminem ani sankcją, więc do alertu nie wchodzi (decyzja
    Sebastiana 18.11 — M14, M15)."""
    od = od or ""
    temat = _APOSTROF_RE.sub("'", temat or "")
    if _ODPOWIEDZ_W_WATKU_RE.search(temat):
        return None
    urzad = bool(NAD_URZAD.search(od))
    hostdom = bool(NAD_HOSTING.search(od)) or bool(_T_DOMENOWY.search(temat))
    finansowy = bool(NAD_FINANSOWY.search(od))
    platforma = bool(NAD_PLATFORMA.search(od))
    potwierdzenie_zlozenia = bool(_T_A_POTWIERDZENIE.search(temat))

    # ---- ALERTY (priorytet bezwarunkowy) ----
    if urzad and _T_A_PISMO.search(temat) and not potwierdzenie_zlozenia:
        return {"decyzja": "alert", "regula": "a_pismo_urzedowe",
                "kategoria": "urzad_ksiegowosc"}
    if _T_F_LICZNIK.search(temat):
        return {"decyzja": "alert", "regula": "f_odczyt_licznika",
                "kategoria": "urzad_ksiegowosc"}
    if _T_D_BRAK.search(temat):
        return {"decyzja": "alert", "regula": "d_zalegle_platnosci",
                "kategoria": "urzad_ksiegowosc"}
    if _T_C_JEDNOZNACZNE.search(temat) or (finansowy and _T_C_OGOLNE.search(temat)):
        return {"decyzja": "alert", "regula": "c_kontakt_zaleglosc",
                "kategoria": "urzad_ksiegowosc"}
    if finansowy and _T_B_BANK_DZIALANIE.search(temat):
        return {"decyzja": "alert", "regula": "j_bank_wymaga_dzialania",
                "kategoria": "urzad_ksiegowosc"}
    if _T_TERMIN_PLATNOSCI.search(temat):
        return {"decyzja": "alert", "regula": "t_termin_platnosci",
                "kategoria": "urzad_ksiegowosc"}
    if hostdom and (_T_G_STAN.search(temat)
                    or (_T_G_ODNOWIENIE.search(temat)
                        and _T_G_DO_ZAPLATY.search(temat)
                        and not _T_G_PROMO.search(temat))):
        return {"decyzja": "alert", "regula": "g_stan_domeny",
                "kategoria": "hosting_domeny"}
    if (platforma or hostdom) and _T_I_SECURITY.search(temat):
        return {"decyzja": "alert", "regula": "i_incydent_bezpieczenstwa",
                "kategoria": "hosting_domeny"}

    # ---- BEZ ALERTU (model nie jest wołany wcale) ----
    if urzad and potwierdzenie_zlozenia:
        return {"decyzja": "bez", "regula": "a_potwierdzenie_zlozenia", "kategoria": None}
    if urzad and (_T_A_BIULETYN.search(temat) or NAD_BIULETYN_URZAD.search(od)):
        return {"decyzja": "bez", "regula": "a_biuletyn_urzedowy", "kategoria": None}
    # Reguły „bez alertu” z frazą, która może stać w PIERWSZYM mailu klienta
    # („Statement of work for website project”, „Payment received – please start
    # the project”, „Promocja na hosting i domenę”), działają WYŁĄCZNIE od
    # nadawcy z własnego kanału — decyzja Sebastiana 18.11. Odsianie zapytania
    # klienta jest najdroższym błędem monitora, a sam temat go nie rozpoznaje.
    if finansowy and _T_B_POTWIERDZENIE.search(temat):
        return {"decyzja": "bez", "regula": "b_potwierdzenie_splaty", "kategoria": None}
    if _T_K_KOD.search(temat):
        # Jedyna reguła „bez alertu” bez ograniczenia nadawcy (decyzja
        # Sebastiana 18.11): kod logowania nigdy nie jest zapytaniem klienta.
        return {"decyzja": "bez", "regula": "k_kod_logowania", "kategoria": None}
    if finansowy and _T_E_WYCIAG.search(temat):
        return {"decyzja": "bez", "regula": "e_wyciag", "kategoria": None}
    if NAD_HOSTING.search(od) and _T_G_PROMO.search(temat):
        # Tu NIE `hostdom`: samo słowo „hosting”/„domena” w temacie wystarczyło
        # do wyciszenia maila od dowolnego nadawcy. Alertowa `g_stan_domeny`
        # zostaje na `hostdom` — ona niczego nie wycisza.
        return {"decyzja": "bez", "regula": "g_promocja_hostingu", "kategoria": None}
    return None


async def ignoruj_nadawce(watch_id):
    """Skrót „M<id> ignoruj nadawcę” (25-3, woła go llm.py przed routerem).

    Działa dla wiersza w KAŻDYM statusie: adres nadawcy → mail_ignore; wiersz
    jeszcze `open` → dodatkowo `dismissed`. Porównanie po dokładnym adresie."""
    w = await db.get_mail_watch(watch_id)
    if not w:
        return f"Nie ma M{watch_id}."
    od = adres(w["from_addr"])
    if "@" not in od:
        return f"M{watch_id} nie ma adresu nadawcy — nic nie zmieniam."
    await db.add_mail_ignore(od, watch_id)
    if w["status"] == "open":
        await db.close_mail_watch(watch_id, "dismissed")
    logger.info("MAIL: M%s — nadawca ignorowany (status był %s)", watch_id, w["status"])
    return f"✉️ Nadawca {od} ignorowany — kolejne maile od niego pomijam bez alertu."


async def potwierdz_odpowiedz(watch_id):
    """Skrót „odpowiedziałem na M<id>” (18.11) — SPRAWDZA wątek i mówi, co widzi.

    Incydent 18.11 20:26 London: na „przecież o 10:04 odpowiedziałem” agent
    odpisał „Mogę to zweryfikować…” i nie zrobił nic. Tu nie ma obietnic: albo
    zamknięcie z godziną, albo opis tego, co jest w wątku, i pytanie."""
    w = await db.get_mail_watch(watch_id)
    if not w:
        return f"Nie ma M{watch_id}."
    if not w["thread_id"]:
        return f"M{watch_id} nie ma wątku do sprawdzenia — nic nie zmieniam."
    alias = _alias_konta(w["account"])
    if alias is None:
        return f"M{watch_id} jest ze skrzynki {w['account']}, której nie monitoruję."
    try:
        watek = await asyncio.to_thread(gmail_tool._watek_sync, alias, w["thread_id"])
    except Exception as e:
        logger.warning("MAIL: M%s — wątek nieczytelny przy potwierdzeniu — %s: %s",
                       watch_id, type(e).__name__, e)
        return (f"Nie udało się odczytać wątku M{watch_id} z Gmaila — "
                f"nic nie zmieniam, spróbuj za chwilę.")
    wlasny = adres(w["account"])
    bez_szkicow = [m for m in watek if "DRAFT" not in m["labels"]]
    moje = [m for m in bez_szkicow
            if "SENT" in m["labels"] or adres(m["from"]) == wlasny]
    klienta = [m for m in bez_szkicow if m not in moje]
    if not moje:
        if not klienta:
            return f"W wątku M{watch_id} nie widzę żadnej wiadomości — nic nie zmieniam."
        ost = klienta[-1]
        return (f"W wątku M{watch_id} nie widzę Twojej odpowiedzi. Ostatnia "
                f"wiadomość: {_nadawca(ost['from'])}, "
                f"{_z_ms(ost['internal_ms']).astimezone(config.TIMEZONE):%d.%m %H:%M}. "
                f"Zamknąć mimo to? Napisz „M{watch_id} załatwione”.")
    moja = moje[-1]
    kiedy = _z_ms(moja["internal_ms"]).astimezone(config.TIMEZONE)
    pozniejsze = [m for m in klienta if m["internal_ms"] > moja["internal_ms"]]
    if pozniejsze:
        ost = pozniejsze[-1]
        kiedy_k = _z_ms(ost["internal_ms"]).astimezone(config.TIMEZONE)
        # TA SAMA ścieżka streszczenia co alert D1 (`_czy_wymaga_odpowiedzi` →
        # istniejący klasyfikator, prompt bez zmian). Smoke 19.11: tu był surowy
        # snippet Gmaila — angielski, urwany w pół zdania.
        _, streszczenie, _tok = await _czy_wymaga_odpowiedzi(alias, ost["id"], None)
        return (f"Widzę Twoją odpowiedź z {kiedy:%H:%M}, ale {_nadawca(ost['from'])} "
                f"dopisał po niej o {kiedy_k:%H:%M}: "
                f"{opis_dopisku(streszczenie, watch_id)} — "
                f"zamknąć M{watch_id}? Napisz „M{watch_id} załatwione”.")
    if w["status"] != "open":
        return (f"Widzę Twoją odpowiedź z {kiedy:%H:%M} — M{watch_id} jest już "
                f"zamknięte, nic nie zmieniam.")
    await db.update_mail_watch(watch_id, status="replied",
                               replied_at=_z_ms(moja["internal_ms"]).isoformat(),
                               odpowiedz_at=_z_ms(moja["internal_ms"]).isoformat())
    logger.info("MAIL: M%s — potwierdzenie użytkownika, odpowiedź z %s, zamknięte",
                watch_id, kiedy.isoformat())
    return f"Widzę Twoją odpowiedź z {kiedy:%H:%M} — M{watch_id} zamknięte."


def _tresc(payload):
    """Treść do klasyfikacji. B1 (17.11.2026): czyszczenie przez wspólny
    `gmail.tresc_maila`, nie przez lokalne zdjęcie tagów — stare `_TAG_RE`
    zostawiało TREŚĆ `<style>`, więc w limicie 1 500 znaków mieścił się sam CSS
    (zmierzone na M20: zero kwot, zero zdań z maila).

    Zwijanie białych znaków ZOSTAJE (było w `_tresc` od 25-1). Bez niego mail
    `text/plain` dostawał do klasyfikacji inny układ niż na produkcji (nowe linie
    zamiast spacji) — a B1 ma ruszać WYŁĄCZNIE maile HTML. Pomiar klasyfikatora
    17.11 pokazał, że przy 130 realnych mailach różniło to wejście w ~100
    z nich, choć żadnego HTML-a tam nie było."""
    tekst = gmail_tool.tresc_maila(payload) or ""
    return _SPACJE_RE.sub(" ", tekst).strip()[:TRESC_DO_MODELU]


# ----------------------------- klasyfikacja -----------------------------

_PROMPT_KLASYFIKACJI = (
    "Oceniasz jeden e-mail ze skrzynki właściciela małej firmy (bramy, strony WWW, "
    "media). Zwróć JSON dokładnie z polami:\n"
    '{"kategoria": "...", "streszczenie": "...", "oczekuje_odpowiedzi": true|false, '
    '"termin": "YYYY-MM-DD"|null}\n'
    "kategoria — JEDNA z:\n"
    "- zapytanie_klienta: klient lub potencjalny klient pyta, zamawia, prosi o wycenę, "
    "termin, reklamuje, odpisuje w sprawie zlecenia;\n"
    "- urzad_ksiegowosc: urząd (HMRC, Companies House, ZUS, US, sąd), księgowa/biuro "
    "rachunkowe, bank w sprawie wymagającej działania;\n"
    "- hosting_domeny: hosting, domeny, certyfikaty SSL, DNS, poczta firmowa — "
    "wygasanie, awaria, blokada, płatność za usługę;\n"
    "- zwykle: wszystko inne (newsletter, reklama, powiadomienie systemowe, "
    "prywatne bez pilności).\n"
    f"streszczenie — po polsku, najwyżej {STRESZCZENIE_MAX} znaków, co jest do zrobienia.\n"
    "oczekuje_odpowiedzi — true, gdy nadawca czeka na odpowiedź właściciela.\n"
    "termin — data YYYY-MM-DD TYLKO wtedy, gdy mail wprost podaje datę, do której "
    "właściciel ma coś zrobić (złożyć, zapłacić, odnowić, odpowiedzieć). Nie zgaduj "
    "i nie wyliczaj: „w ciągu 14 dni” bez daty w mailu → null. Brak takiej daty → null."
)
# PROMPT KLASYFIKATORA JEST BAJTOWO TAKI JAK NA PRODUKCJI (612983d) — pilnuje
# tego `test_prompt_klasyfikatora_bez_zmian`. Pierwsza wersja B3 dokładała tu
# dwie linie o kwocie i dacie płatności i POMIAR 17.11 pokazał, że to kosztuje
# alerty: mail „Railway security update” przy BAJTOWO IDENTYCZNYM wejściu
# dostawał `hosting_domeny` 2/3 na starym prompcie i `zwykle` 0/3 na nowym.
# Dlatego kwotę wyciągamy DETERMINISTYCZNIE z treści (`kwota_z_tekstu`), a datę
# bierzemy z istniejącego pola `termin` — żadna z tych rzeczy nie rusza
# klasyfikacji kategorii.


def _termin(wartosc):
    """Pole „termin” z JSON modelu → 'YYYY-MM-DD' albo None. Zły format = None + WARNING."""
    if wartosc is None or wartosc == "":
        return None
    tekst = str(wartosc).strip()
    if tekst.lower() == "null":
        return None
    try:
        if not _TERMIN_RE.match(tekst):
            raise ValueError("nie YYYY-MM-DD")
        return date.fromisoformat(tekst).isoformat()
    except ValueError:
        logger.warning("MAIL: klasyfikacja — termin w złym formacie %r, pomijam", wartosc)
        return None


# B4 (decyzja Sebastiana 17.11.2026): płatność automatyczna nie dostaje
# przypomnienia O ZAPŁACIE — pieniądze schodzą same, przypomnienie każe zrobić
# coś, czego robić nie trzeba (incydent M20: przypomnienie #653 o płatności DD).
# Wzorce liczone na CZYSTYM tekście maila (B1) — na surowym HTML nie było czego
# dopasować. Lista jawna, bez modelu: decyzja ma być audytowalna.
_PLATNOSC_AUTO_RE = re.compile(
    r"we will be taking payment|will be taken (?:from|automatically)|"
    r"will be collected|taking payment of|we'?ll collect|"
    r"direct debit|polecenie(?:m)? zap[łl]aty|"
    r"zostanie (?:automatycznie )?pobran[ae]|pobierzemy (?:kwot|z)|"
    r"automatic(?:ally)? (?:payment|charged?|renew)|recurring payment|"
    r"continuous payment authority",
    re.IGNORECASE)
_WALUTA_RE = re.compile(r"£|€|\$|\bGBP\b|\bEUR\b|\bUSD\b|\bPLN\b|z[łl]\b", re.IGNORECASE)

# Kwota w tekście: symbol przed liczbą („£140.24”) albo waluta po niej („140,24 zł”).
_KWOTA_W_TEKSCIE_RE = re.compile(
    r"(?:£|€|\$)\s?\d[\d   ]*(?:[.,]\d{2})?|"
    r"\b(?:GBP|EUR|USD|PLN)\s?\d[\d   ]*(?:[.,]\d{2})?|"
    r"\b\d[\d   ]*(?:[.,]\d{2})?\s?(?:GBP|EUR|USD|PLN|z[łl])\b",
    re.IGNORECASE)
_OKNO_KWOTY = 120          # znaków po frazie płatności


# B3: kwota do zapłaty, nie tylko pobranie automatyczne — alert ma umieć podać
# kwotę także przy zwykłym wezwaniu do zapłaty.
_FRAZA_KWOTY_RE = re.compile(
    _PLATNOSC_AUTO_RE.pattern + r"|amount due|amount payable|total due|"
    r"balance of|payment of|do zap[łl]aty|nale[żz]no[śs][ćc]|kwota faktury",
    re.IGNORECASE)


def kwota_z_tekstu(tresc):
    """Kwota płatności wyciągnięta z treści DETERMINISTYCZNIE albo None.

    Dlaczego nie z modelu (pomiar 17.11): każda linia dołożona do promptu
    klasyfikatora przestawia kategorie, a model i tak bywał niekonsekwentny
    (realny M20: £140.24 w streszczeniu, pole `kwota` null). Zgadywania nie ma:
    bierzemy kwotę z OKNA wokół frazy płatności (także PRZED nią — „kwota X
    zostanie pobrana”), a gdy w oknach są różne wartości — None, bo zły alert
    jest gorszy niż alert bez kwoty."""
    tekst = tresc or ""
    znalezione = []
    for m in _FRAZA_KWOTY_RE.finditer(tekst):
        okno = tekst[max(0, m.start() - _OKNO_KWOTY):m.end() + _OKNO_KWOTY]
        for k in _KWOTA_W_TEKSCIE_RE.findall(okno):
            znalezione.append(_SPACJE_RE.sub(" ", k).strip())
    if not znalezione:
        return None
    unikalne = {k.replace(" ", "").casefold() for k in znalezione}
    if len(unikalne) > 1:
        logger.info("MAIL: kwota niejednoznaczna w treści (%s) — pomijam",
                    ", ".join(sorted(set(znalezione))[:4]))
        return None
    return znalezione[0]


def platnosc_do_zgloszenia(dane):
    """B4: pobranie pieniędzy z konta jest warte alertu, nawet gdy model uzna
    maila za `zwykle`.

    Zmierzone na stagingu 17.11: po oczyszczeniu HTML (B1) model klasyfikuje
    rachunek British Gas jako `zwykle` — na surowym HTML dawał
    `urzad_ksiegowosc`. Bez tego warunku poprawka B1 odebrałaby Sebastianowi
    alert, który dziś dostaje. Warunek jest wąski CELOWO: sama wzmianka
    o Direct Debit (marketing, newslettery banków) nie wystarcza — muszą być
    KWOTA i DATA pobrania."""
    return bool(dane.get("platnosc_auto") and dane.get("kwota")
                and dane.get("termin"))


def platnosc_automatyczna(tresc, temat=""):
    """Czy mail mówi, że pieniądze zostaną pobrane BEZ działania właściciela."""
    return bool(_PLATNOSC_AUTO_RE.search(f"{temat}\n{tresc or ''}"))


async def klasyfikuj(od, temat, snippet, tresc):
    """→ (dict z kategoria/streszczenie/oczekuje_odpowiedzi/termin/kwota/
    platnosc_auto, tokeny).

    `kwota` i `platnosc_auto` NIE pochodzą z modelu — liczymy je z treści
    (B3/B4 po pomiarze 17.11), bo każda linia dołożona do promptu klasyfikatora
    przestawia kategorie: „Railway security update” przy identycznym wejściu
    tracił `hosting_domeny` 2/3 → 0/3. Datę bierzemy z istniejącego `termin`.

    Wyjątek OpenAI albo zła odpowiedź = wyjątek: mail NIE dostaje mail_seen
    i wraca w następnym cyklu (cykl jest pomijany — punkt 7)."""
    resp = await asyncio.wait_for(
        _gpt_client().chat.completions.create(
            model=config.GPT_MODEL,
            messages=[
                {"role": "system", "content": _PROMPT_KLASYFIKACJI},
                {"role": "user", "content": (
                    f"Od: {od}\nTemat: {temat}\nFragment: {snippet}\n\n"
                    f"Treść:\n{tresc}")},
            ],
            response_format={"type": "json_object"},
        ),
        timeout=config.INVOICE_AI_OPERATION_TIMEOUT_SECONDS,
    )
    dane = json.loads(resp.choices[0].message.content or "")
    kategoria = dane.get("kategoria") if isinstance(dane, dict) else None
    if kategoria not in KATEGORIE:
        raise ValueError(f"klasyfikacja: nieznana kategoria {kategoria!r}")
    usage = getattr(resp, "usage", None)
    tokeny = int(getattr(usage, "total_tokens", 0) or 0)
    return {
        "kategoria": kategoria,
        "streszczenie": str(dane.get("streszczenie") or "").strip()[:STRESZCZENIE_MAX],
        "oczekuje_odpowiedzi": bool(dane.get("oczekuje_odpowiedzi")),
        "termin": _termin(dane.get("termin")),
        # B3/B4: oba liczone z TREŚCI, jawnymi wzorcami — prompt nietknięty.
        "kwota": kwota_z_tekstu(tresc),
        "platnosc_auto": platnosc_automatyczna(tresc, temat),
    }, tokeny


# ----------------------------- termin z maila (25-3 → S1) -----------------------------

async def zapewnij_przypomnienie(w, chat_id, teraz):
    """WYCOFANE 20.11.2026 (S1, decyzja c): sprawa z terminem z maila nie jest
    przypomnieniem. Zostaje zwrot STAREGO przypomnienia, gdy wiersz je ma
    (`task_id` sprzed 20.11) — tylko do treści alertu; nowe nie powstaje."""
    if w.get("task_id"):
        return (w["task_id"], None)
    return None


def ma_termin_do_pilnowania(w):
    """Termin, o którym agent napisze dzień wcześniej (tools/terminy.py)."""
    return (w.get("kategoria") in KATEGORIE_Z_TERMINEM and bool(w.get("termin"))
            and not w.get("platnosc_auto") and not w.get("task_id"))


def _linia_terminu(w):
    termin = date.fromisoformat(w["termin"])
    return (f"📌 Termin {termin:%d.%m} — napiszę dzień wcześniej o 08:00 i wpiszę "
            f"do briefu. „M{w['id']} załatwione”, gdy zrobione.")


# ----------------------------- teksty -----------------------------

def opis_dopisku(streszczenie, watch_id):
    """Treść dopisku dla użytkownika: polskie streszczenie z klasyfikatora albo
    — gdy go nie ma (błąd modelu/Gmaila) — odesłanie do maila. NIGDY surowy
    snippet Gmaila: jest w języku oryginału i urwany w pół zdania."""
    tresc = (streszczenie or "").strip()[:STRESZCZENIE_MAX]
    return tresc or f"(treść: zob. M{watch_id})"


def tekst_dopisal(w, streszczenie, po_odpowiedzi=None):
    """D1: gdy dopisek przyszedł PO odpowiedzi użytkownika, alert to mówi wprost
    — razem z godziną tej odpowiedzi (inaczej wygląda jak zwykłe ponaglenie)."""
    tresc = opis_dopisku(streszczenie, w["id"])
    nadawca = _nadawca(w["from_addr"])
    if po_odpowiedzi:
        return (f"✉️ M{w['id']}: {nadawca} dopisał po Twojej odpowiedzi "
                f"z {po_odpowiedzi}: {tresc}")
    return f"✉️ M{w['id']}: klient dopisał — {tresc}"


def _godzina(iso):
    """„2026-11-18T10:04:11+00:00” → „10:04” w strefie użytkownika albo None."""
    d = _z_iso(iso)
    return f"{d.astimezone(config.TIMEZONE):%H:%M}" if d else None


def tekst_ponaglenia(w, godziny):
    """D1: gdy użytkownik W TYM WĄTKU odpowiedział, ponaglenie NIE MOŻE mówić
    „bez odpowiedzi” — mówi, że klient dopisał po tej odpowiedzi. Incydent
    18.11: „M18 bez odpowiedzi od 59 h”, choć odpowiedź padła o 10:04, a klient
    dopisał o 10:51 (liczone wtedy od pierwszego maila, nie od dopisku)."""
    kiedy = _godzina(w.get("odpowiedz_at"))
    if kiedy:
        return (f"⏳ M{w['id']}: klient dopisał po Twojej odpowiedzi z {kiedy}, "
                f"{godziny} h temu: „{w['subject']}” — {w['streszczenie']}")
    return (f"⏳ M{w['id']} bez odpowiedzi od {godziny} h: „{w['subject']}” — "
            f"{w['streszczenie']}")


def _linia_przypomnienia(przypomnienie):
    """Stare przypomnienie (sprzed 20.11) — tylko dla wierszy, które je mają."""
    task_id, due = przypomnienie
    kiedy = (f" na {datetime.fromisoformat(due).astimezone(config.TIMEZONE):%d.%m %H:%M}"
             if due else "")
    return f"⏰ Przypomnienie #{task_id}{kiedy} — przełóż, jeśli chcesz inaczej."


# 25-4: wersje do historii rozmowy — BEZ treści maila (streszczenie i fragment
# dopisku to treść). Zostaje: numer M, skrzynka, nadawca, temat i to, co agent
# dalej robi. 25-5: pierwsza linia to dalsza część zdania „Wysłałem Ci <kiedy> …”
# (database._opis_proaktywnej).
def do_historii_alertu(w, przypomnienie=None):
    # B3: kwota z maila do historii NIE wchodzi — 25-4 trzyma treść maili poza
    # `conversations`, a kwotę agent ma teraz skąd odczytać na żądanie (B2).
    # Zostaje samo zdanie o tym, co agent zrobił (brak przypomnienia przy DD).
    linie = tekst_alertu(w, przypomnienie, bez_kwoty=True).split("\n")
    return "\n".join([f"alert M{w['id']} o mailu od {_nadawca(w['from_addr'])} "
                      f"(„{w['subject']}”, skrzynka {w['account']}):"] + linie[2:])


def do_historii_dopisku(w):
    return (f"wiadomość, że w wątku M{w['id']} („{w['subject']}”) klient dopisał "
            "nową wiadomość (treść w Gmailu).")


def do_historii_ponaglenia(w, godziny):
    return (f"ponaglenie: M{w['id']} („{w['subject']}”) od {godziny} h "
            "bez odpowiedzi.")


def _linia_kwoty(w, bez_kwoty=False):
    """B3/B4: kwota i data płatności w alercie, gdy mail je podaje.

    Przy płatności automatycznej mówimy WPROST, że przypomnienia nie będzie —
    inaczej cisza po alercie byłaby nie do odróżnienia od przeoczenia."""
    kwota = "" if bez_kwoty else (w.get("kwota") or "").strip()
    data = None if bez_kwoty else w.get("termin")
    kiedy = f" {date.fromisoformat(data):%d.%m}" if data else ""
    if w.get("platnosc_auto"):
        czesci = [kwota] if kwota else []
        if kiedy:
            czesci.append(f"pobranie{kiedy}")
        szczegoly = f": {' — '.join(czesci)}" if czesci else ""
        return (f"ℹ️ Płatność automatyczna{szczegoly}. "
                "Nie zakładam przypomnienia o zapłacie.")
    if kwota:
        return f"💰 {kwota}{(' — termin' + kiedy) if kiedy else ''}"
    return ""


def tekst_alertu(w, przypomnienie=None, bez_kwoty=False):
    """Treść alertu mówi, co agent NAPRAWDĘ dalej robi (25-3):
    (a) oczekuje_odpowiedzi → pilnuje wątku (+ linia przypomnienia, gdy jest);
    (b) bez pilnowania, z przypomnieniem → linia przypomnienia;
    (c) ani jedno, ani drugie → „tylko informacja”.
    „sprawdzę wątek” wyłącznie w (a) — w (b) i (c) wiersz idzie do ignored_auto."""
    linie = [f"✉️ M{w['id']} · {w['account']} · {_nadawca(w['from_addr'])} · "
             f"„{w['subject']}”",
             f"{w['streszczenie']}"]
    linia_kwoty = _linia_kwoty(w, bez_kwoty=bez_kwoty)
    if linia_kwoty:
        linie.append(linia_kwoty)
    termin = ma_termin_do_pilnowania(w)
    if w["oczekuje_odpowiedzi"]:
        linie.append(f"Odpowiedz w Gmailu — sprawdzę wątek. "
                     f"„M{w['id']} załatwione” / „M{w['id']} ignoruj”.")
        if termin:
            linie.append(_linia_terminu(w))
        elif przypomnienie:
            linie.append(_linia_przypomnienia(przypomnienie))
    else:
        if termin:
            linie.append(_linia_terminu(w))
        else:
            linie.append(_linia_przypomnienia(przypomnienie) if przypomnienie
                         else "To tylko informacja — dalej nie pilnuję.")
        linie.append(f"Nie chcesz więcej od tego nadawcy: „M{w['id']} ignoruj nadawcę”.")
    return "\n".join(linie)


# ----------------------------- cykl -----------------------------

async def _nowe_maile(alias, konto, wlasne, licznik):
    """Ocena nowych maili jednej skrzynki: filtr → model → zapis."""
    ids = await asyncio.to_thread(
        _lista_ids_sync, alias, config.MAIL_WATCH_MAX_PER_ACCOUNT)
    if len(ids) >= config.MAIL_WATCH_MAX_PER_ACCOUNT:
        logger.info("MAIL: %s — limit %d maili w cyklu osiągnięty",
                    alias, config.MAIL_WATCH_MAX_PER_ACCOUNT)
    znane = await db.mail_known_ids(konto, ids)
    for mid in ids:
        if mid in znane:
            continue
        licznik["maile"] += 1
        msg = await asyncio.to_thread(_pobierz_sync, alias, mid)
        payload = msg.get("payload", {})
        powod = powod_odsiewu(msg, wlasne)
        if powod is None and await db.mail_sender_ignored(
                adres(gmail_tool._header(payload, "From"))):
            powod = "ignorowany_nadawca"
        if powod is None and await db.mail_is_invoice(konto, mid):
            powod = "faktura_w_bazie"
        if powod is None and await db.mail_thread_watched(konto, msg.get("threadId")):
            powod = "watek_pilnowany"
        if powod:
            await db.mark_mail_seen(konto, mid, powod)
            licznik["odsiane"] += 1
            continue
        od = gmail_tool._header(payload, "From")
        temat = gmail_tool._header(payload, "Subject") or "(bez tematu)"
        # 29b: deterministyczna decyzja PRZED modelem. „Bez alertu” kończy sprawę
        # bez wywołania modelu (ślad w mail_seen.powod); „alert” zostawia modelowi
        # wyłącznie streszczenie i termin — kategoria i sama decyzja są z reguły.
        tresc = _tresc(payload)
        regula = ocena_regulowa(od, temat)
        if regula and regula["decyzja"] == "bez":
            # Klasa h) (pobranie automatyczne z kwotą) jest klasą ALERTOWĄ, więc
            # reguła „bez alertu” nie może jej wyciszyć — wtedy oddajemy mail
            # modelowi i decyduje B4 (potrzebny termin). Na populacji 30 dni taki
            # mail nie wystąpił ani razu; to zabezpieczenie reguły kolejności.
            if platnosc_automatyczna(tresc, temat) and kwota_z_tekstu(tresc):
                logger.info("MAIL: %s — reguła %s ustępuje płatności automatycznej "
                            "z kwotą", alias, regula["regula"])
                regula = None
            else:
                await db.mark_mail_seen(konto, mid, f"regula:{regula['regula']}")
                licznik["reguly_bez"] += 1
                logger.info("MAIL: %s — bez alertu z reguły %s", alias,
                            regula["regula"])
                continue
        try:
            wynik, tokeny = await klasyfikuj(
                od, temat, msg.get("snippet", ""), tresc)
        except Exception as e:
            # Błąd modelu dotyczy TEGO maila: bez mail_seen wraca w następnym
            # cyklu; po MAX_PROB_MODELU próbach zostaje oceniony jako blad_modelu.
            klucz = (konto, mid)
            _proby_modelu[klucz] = _proby_modelu.get(klucz, 0) + 1
            licznik["blad_modelu"] += 1
            logger.warning("MAIL: model nie ocenił maila (%s, próba %d/%d) — %s: %s",
                           alias, _proby_modelu[klucz], MAX_PROB_MODELU,
                           type(e).__name__, e)
            if _proby_modelu[klucz] < MAX_PROB_MODELU:
                continue
            _proby_modelu.pop(klucz, None)
            if not (regula and regula["decyzja"] == "alert"):
                await db.mark_mail_seen(konto, mid, "blad_modelu")
                continue
            # 29b: decyzja należy do REGUŁY, więc awaria modelu nie może zabrać
            # alertu. Streszczenie zastępcze = temat, bez terminu (termin umiał
            # podać tylko model); kwota i znacznik płatności automatycznej są
            # deterministyczne, więc zostają.
            wynik = {"kategoria": regula["kategoria"],
                     "streszczenie": _SPACJE_RE.sub(" ", temat).strip()[:STRESZCZENIE_MAX],
                     "oczekuje_odpowiedzi": False, "termin": None,
                     "kwota": kwota_z_tekstu(tresc),
                     "platnosc_auto": platnosc_automatyczna(tresc, temat)}
            tokeny = 0
            licznik["zastepcze"] += 1
            logger.warning("MAIL: %s — model nie ocenił, ale reguła %s mówi ALERT: "
                           "wysyłam ze streszczeniem zastępczym (temat)",
                           alias, regula["regula"])
        else:
            _proby_modelu.pop((konto, mid), None)
        licznik["tokeny"] += tokeny
        licznik["model"] += 1 if tokeny else 0
        if regula:
            # Kategoria i decyzja z reguły; od modelu zostaje streszczenie
            # i termin. `oczekuje_odpowiedzi` = False, bo to nie wątek klienta —
            # alert idzie raz, bez ponagleń (termin pilnuje przypomnienie 25-3).
            wynik = dict(wynik, kategoria=regula["kategoria"],
                         oczekuje_odpowiedzi=False)
            licznik["reguly_alert"] += 1
        if regula or wynik["kategoria"] in KATEGORIE_WAZNE \
                or platnosc_do_zgloszenia(wynik):
            watch_id = await db.add_mail_watch(
                konto, mid, msg.get("threadId"), od, temat,
                _z_ms(msg.get("internalDate", 0)).isoformat(),
                wynik["kategoria"], wynik["streszczenie"],
                wynik["oczekuje_odpowiedzi"], termin=wynik.get("termin"),
                kwota=wynik.get("kwota"),
                platnosc_auto=wynik.get("platnosc_auto"),
                regula=regula["regula"] if regula else None)
            if watch_id:
                licznik["wazne"] += 1
                logger.info("MAIL: M%s %s (%s, %s)", watch_id, wynik["kategoria"],
                            alias, f"reguła {regula['regula']}" if regula else "model")
        await db.mark_mail_seen(
            konto, mid, f"regula:{regula['regula']}" if regula else wynik["kategoria"])


async def _wyslij_alerty(bot, odbiorca, teraz):
    """Alerty dla wierszy jeszcze nie zgłoszonych. W ciszy — nic (czekają).

    Mail, na który nikt nie czeka z odpowiedzią (oczekuje_odpowiedzi=0, np.
    „domena odnowiona”), dostaje alert i od razu `ignored_auto`: nie ma czego
    pilnować w wątku ani czego wypisywać w briefie. Termin z maila urzędowego/
    hostingowego pilnuje wtedy PRZYPOMNIENIE (25-3) — zakładane przed alertem,
    także w ciszy; błąd zapisu → bez alertu w tym cyklu (ponowienie w następnym)."""
    cisza = w_ciszy(teraz)
    wyslane = 0
    for w in await db.get_open_mail_watch():
        if w["notified_at"] and w["task_id"] is not None:
            continue
        try:
            przypomnienie = await zapewnij_przypomnienie(w, odbiorca, teraz)
        except Exception:
            logger.exception("MAIL: M%s — nie założono przypomnienia, alert czeka", w["id"])
            continue
        if cisza or w["notified_at"]:
            continue
        if not await wyciszenie.wolno(odbiorca, "mail_alert", teraz):
            continue                # wyciszenie albo limit 6/h — następny cykl
        await wyjscie.wyslij(bot, odbiorca, tekst_alertu(w, przypomnienie),
                             "mail_alert", obiekt=f"M{w['id']}")
        await db.zapisz_wyslane(odbiorca, "mail", do_historii_alertu(w, przypomnienie))
        pola = {"notified_at": teraz.isoformat()}
        if not w["oczekuje_odpowiedzi"]:
            pola["status"] = "ignored_auto"
        await db.update_mail_watch(w["id"], **pola)
        wyslane += 1
    return wyslane


def _po(wiadomosci, ms):
    return [m for m in wiadomosci
            if m["internal_ms"] > ms and "DRAFT" not in m["labels"]]


async def _pilnuj_odpowiedzi(bot, odbiorca, teraz, licznik, padle):
    """Dla każdego `open`: (a) odpowiedź w wątku → replied, (b) klient dopisał
    → alert, (c) ponaglenie po MAIL_NAG_HOURS godzin poza ciszą, max MAIL_NAG_MAX.

    (a) sprawdzane także przed pierwszym alertem — odpowiedź z nocy nie potrzebuje
    porannego alertu. (b) i (c) dopiero po alercie i nigdy w ciszy.

    Wiersz `replied` z ostatnich DNI_PO_ODPOWIEDZI dni (25-2): pilnowanie trwa —
    nowa wiadomość klienta → „klient dopisał” i wiersz wraca do `open` (licznik
    ponagleń od zera), więc znów można „odpisz na M<id>”."""
    cisza = w_ciszy(teraz)
    od_kiedy = (teraz - timedelta(days=DNI_PO_ODPOWIEDZI)).isoformat()
    for w in await db.get_watched_mail_rows(od_kiedy):
        alias = _alias_konta(w["account"])
        if alias is None or not w["thread_id"] or alias in padle:
            continue
        try:
            watek = await asyncio.to_thread(
                gmail_tool._watek_sync, alias, w["thread_id"])
        except Exception as e:
            # Błąd Gmaila tej skrzynki: jej pozostałe wiersze też czekają do
            # następnego cyklu, inne skrzynki idą dalej.
            padle[alias] = e
            logger.warning("MAIL: %s — wątek M%s nieczytelny, skrzynka pominięta — %s: %s",
                           alias, w["id"], type(e).__name__, e)
            continue
        wlasny = adres(w["account"])
        odebrany = _z_iso(w["received_at"])
        odebrany_ms = int(odebrany.timestamp() * 1000) if odebrany else 0
        ostatnia = next((m for m in watek if m["id"] == w["last_client_msg_id"]), None)
        klient_ms = max(odebrany_ms, ostatnia["internal_ms"] if ostatnia else 0)

        if w["status"] == "replied":
            await _dopisek_po_odpowiedzi(bot, odbiorca, teraz, w, watek, wlasny,
                                         cisza, licznik, alias)
            continue

        # (a) odpowiedź PO ostatniej wiadomości klienta: etykieta SENT albo From =
        # adres TEJ skrzynki; szkic nie liczy się. Od ostatniej wiadomości klienta,
        # nie od received_at — inaczej ponownie otwarty wiersz (25-2) zamknęłaby
        # odpowiedź, która była PRZED dopiskiem.
        odpowiedz = [m for m in _po(watek, klient_ms)
                     if "SENT" in m["labels"] or adres(m["from"]) == wlasny]
        if odpowiedz:
            kiedy_odp = _z_ms(odpowiedz[0]["internal_ms"]).isoformat()
            await db.update_mail_watch(
                w["id"], status="replied", replied_at=kiedy_odp,
                odpowiedz_at=kiedy_odp)      # D1: ślad odpowiedzi zostaje
            licznik["odpowiedziane"] += 1
            logger.info("MAIL: M%s — odpowiedź w wątku, zamknięte", w["id"])
            continue
        if not w["notified_at"] or cisza:
            continue

        # (b) klient dopisał — po ostatniej znanej wiadomości klienta.
        dopiski = [m for m in _po(watek, klient_ms) if adres(m["from"]) != wlasny]
        if dopiski and not await wyciszenie.wolno(odbiorca, "mail_dopisek", teraz):
            continue                # dopisek poczeka — last_client_msg_id bez zmian
        if dopiski:
            # Streszczenie TĄ SAMĄ ścieżką co alert D1 — do 19.11 szedł tu
            # surowy snippet Gmaila (język oryginału, urwany w pół zdania).
            _, streszczenie, tok = await _czy_wymaga_odpowiedzi(
                alias, dopiski[-1]["id"], None)
            licznik["tokeny"] += tok
            if tok:
                licznik["model"] += 1
            await wyjscie.wyslij(
                bot, odbiorca, tekst_dopisal(w, streszczenie,
                                             _godzina(w.get("odpowiedz_at"))),
                "mail_dopisek", obiekt=f"M{w['id']}")
            await db.zapisz_wyslane(odbiorca, "mail", do_historii_dopisku(w))
            await db.update_mail_watch(
                w["id"], last_client_msg_id=dopiski[-1]["id"],
                last_client_at=_z_ms(dopiski[-1]["internal_ms"]).isoformat())
            licznik["dopiski"] += 1

        # (c) ponaglenie.
        if not w["oczekuje_odpowiedzi"]:
            continue
        od = _z_iso(w["last_nag_at"]) or _z_iso(w["notified_at"])
        if not polityka.ponaglenie_watku_dozwolone(w["nag_count"],
                                                   godziny_aktywne(od, teraz)):
            continue
        if not await wyciszenie.wolno(odbiorca, "mail_ponaglenie", teraz):
            continue
        # D1: licznik godzin od OSTATNIEJ wiadomości klienta, nie od pierwszego
        # maila. Stary wariant dawał „bez odpowiedzi od 59 h” dla wątku, w którym
        # klient dopisał 9 h wcześniej, a użytkownik odpisał jeszcze przed nim.
        punkt = _z_iso(w.get("last_client_at")) or odebrany or od
        godziny = int((teraz - punkt).total_seconds() // 3600)
        await wyjscie.wyslij(bot, odbiorca, tekst_ponaglenia(w, godziny),
                             "mail_ponaglenie", obiekt=f"M{w['id']}")
        await db.zapisz_wyslane(odbiorca, "mail", do_historii_ponaglenia(w, godziny))
        await db.update_mail_watch(w["id"], nag_count=w["nag_count"] + 1,
                                   last_nag_at=teraz.isoformat())
        licznik["ponaglenia"] += 1


async def _czy_wymaga_odpowiedzi(alias, msg_id, snippet):
    """D1: czy dopisek klienta wymaga odpowiedzi — pyta ISTNIEJĄCY klasyfikator
    (prompt bez zmian). → (wymaga, streszczenie, tokeny).

    Błąd Gmaila albo modelu = zakładamy, że wymaga: lepiej jedno ponaglenie za
    dużo niż cisza na pytaniu klienta. **Streszczenie przy błędzie to None**, nie
    snippet Gmaila: snippet jest w języku oryginału i urwany w pół zdania
    (smoke 19.11 — „…As you say, just”), więc teksty dla użytkownika mówią wtedy
    „treść: zob. M<id>” zamiast wklejać surowy cytat."""
    try:
        msg = await asyncio.to_thread(_pobierz_sync, alias, msg_id)
        payload = msg.get("payload", {})
        wynik, tokeny = await klasyfikuj(
            gmail_tool._header(payload, "From"),
            gmail_tool._header(payload, "Subject") or "(bez tematu)",
            msg.get("snippet", ""), _tresc(payload))
        return bool(wynik["oczekuje_odpowiedzi"]), wynik["streszczenie"], tokeny
    except Exception as e:
        logger.warning("MAIL: dopisek %s nieoceniony (%s) — zakładam, że wymaga "
                       "odpowiedzi, bez streszczenia: %s: %s",
                       msg_id, alias, type(e).__name__, e)
        return True, None, 0


async def _dopisek_po_odpowiedzi(bot, odbiorca, teraz, w, watek, wlasny, cisza,
                                 licznik, alias=None):
    """Wiersz `replied`: nowa wiadomość klienta po odpowiedzi użytkownika.

    D1 (18.11.2026): JEDEN alert „<nadawca> dopisał po Twojej odpowiedzi
    z <godzina>: <streszczenie>”; ponaglenia tylko wtedy, gdy dopisek wymaga
    odpowiedzi — podziękowanie albo potwierdzenie zamyka wiersz jako `replied`.
    Czas odpowiedzi użytkownika (`odpowiedz_at`) zostaje w wierszu także po
    ponownym otwarciu: bez niego ponaglenie twierdziło „bez odpowiedzi”."""
    odp = _z_iso(w["replied_at"])
    od_ms = int(odp.timestamp() * 1000) if odp else 0
    dopiski = [m for m in _po(watek, od_ms)
               if adres(m["from"]) != wlasny and "SENT" not in m["labels"]
               and m["id"] != w["last_client_msg_id"]]
    if not dopiski or cisza:
        return
    if not await wyciszenie.wolno(odbiorca, "mail_dopisek", teraz):
        return                      # poczeka do następnego cyklu
    ostatni = dopiski[-1]
    wymaga, streszczenie, tokeny = await _czy_wymaga_odpowiedzi(
        alias or _alias_konta(w["account"]), ostatni["id"], ostatni["snippet"])
    licznik["tokeny"] += tokeny
    if tokeny:
        licznik["model"] += 1
    odpowiedz_at = w["replied_at"] or w.get("odpowiedz_at")
    await wyjscie.wyslij(
        bot, odbiorca, tekst_dopisal(w, streszczenie, _godzina(odpowiedz_at)),
        "mail_dopisek", obiekt=f"M{w['id']}")
    await db.zapisz_wyslane(odbiorca, "mail", do_historii_dopisku(w))
    pola = {"last_client_msg_id": ostatni["id"],
            "last_client_at": _z_ms(ostatni["internal_ms"]).isoformat(),
            "odpowiedz_at": odpowiedz_at, "notified_at": teraz.isoformat(),
            "nag_count": 0, "last_nag_at": None}
    if wymaga:
        pola.update(status="open", replied_at=None)
    licznik["dopiski"] += 1
    await db.update_mail_watch(w["id"], **pola)
    logger.info("MAIL: M%s — klient dopisał po odpowiedzi, %s", w["id"],
                "znów otwarte" if wymaga
                else "nie wymaga odpowiedzi — zostaje zamknięte")


async def cykl(bot, odbiorca, teraz=None):
    """Jeden przebieg monitora. Wyjątek wychodzi do wołającego (bot.py)."""
    async with _WATCH_LOCK:
        teraz = teraz or datetime.now(timezone.utc)
        wlasne = wlasne_adresy()
        licznik = {"maile": 0, "odsiane": 0, "model": 0, "blad_modelu": 0,
                   "wazne": 0, "tokeny": 0, "odpowiedziane": 0, "dopiski": 0,
                   "ponaglenia": 0, "reguly_alert": 0, "reguly_bez": 0,
                   "zastepcze": 0}
        padle = {}                      # alias → wyjątek w tym cyklu
        skrzynki = []
        for alias in config.MAIL_WATCH_ACCOUNTS:
            if alias not in gmail_tool.ACCOUNTS:
                logger.warning("MAIL: nieznana skrzynka %r w MAIL_WATCH_ACCOUNTS", alias)
                continue
            skrzynki.append(alias)
            try:
                await _nowe_maile(alias, gmail_tool.ACCOUNTS[alias], wlasne, licznik)
            except Exception as e:
                # Gmail / token / sieć tej skrzynki — pozostałe idą normalnie.
                padle[alias] = e
                logger.warning("MAIL: %s — skrzynka pominięta w cyklu — %s: %s",
                               alias, type(e).__name__, e)
        # Pilnowanie PRZED alertami: odpowiedź udzielona, zanim alert wyszedł
        # (np. w nocy), zamyka wiersz bez zbędnego powiadomienia.
        await _pilnuj_odpowiedzi(bot, odbiorca, teraz, licznik, padle)
        alerty = await _wyslij_alerty(bot, odbiorca, teraz)
        licznik["alerty"] = alerty
        await _rozlicz_skrzynki(bot, odbiorca, skrzynki, padle)
        licznik["padle"] = sorted(padle)
        logger.info("MAIL: cykl — maile %d, odsiane %d, reguły (alert %d / bez %d), "
                    "model %d (tokeny %d, błędy %d), streszczenia zastępcze %d, "
                    "ważne %d, alerty %d, odpowiedziane %d, dopiski %d, "
                    "ponaglenia %d, skrzynki z błędem: %s",
                    licznik["maile"], licznik["odsiane"], licznik["reguly_alert"],
                    licznik["reguly_bez"], licznik["model"],
                    licznik["tokeny"], licznik["blad_modelu"], licznik["zastepcze"],
                    licznik["wazne"],
                    alerty, licznik["odpowiedziane"], licznik["dopiski"],
                    licznik["ponaglenia"], ", ".join(sorted(padle)) or "brak")
        return licznik


async def _rozlicz_skrzynki(bot, odbiorca, skrzynki, padle):
    """Licznik porażek PER SKRZYNKA: trzeci cykl z rzędu → jedna linia z nazwą
    skrzynki, potem cisza aż do pierwszego udanego cyklu tej skrzynki."""
    for alias in skrzynki:
        if alias not in padle:
            _nieudane_skrzynki[alias] = 0
            continue
        _nieudane_skrzynki[alias] = _nieudane_skrzynki.get(alias, 0) + 1
        if _nieudane_skrzynki[alias] == PROG_OSTRZEZENIA:
            e = padle[alias]
            try:
                await wyjscie.wyslij(
                    bot, odbiorca,
                    f"⚠️ Monitor poczty: skrzynka {alias} — {PROG_OSTRZEZENIA} cykle "
                    f"z rzędu nieudane ({type(e).__name__}). Pozostałe skrzynki "
                    f"działają; kolejne ostrzeżenie dopiero po udanym cyklu.",
                    "mail_ostrzezenie")
            except Exception:
                logger.warning("MAIL: nie wysłano ostrzeżenia o skrzynce %s", alias)


# ----------------------------- błędy (punkt 7) -----------------------------

# Błąd POZA skrzynkami (baza, Telegram przy alertach, nieoczekiwany) — pada cały
# cykl. Ten sam próg: trzeci z rzędu → jedna linia, potem cisza do udanego.
_nieudane_z_rzedu = 0


async def cykl_bezpieczny(bot, odbiorca, teraz=None):
    """`cykl()` dla joba. Błędy skrzynek i modelu `cykl()` obsługuje sam (per
    skrzynka / per mail); tu zostaje wszystko inne: WARNING, cykl pominięty,
    a PROG_OSTRZEZENIA-ty z rzędu → jedna linia na Telegram."""
    global _nieudane_z_rzedu
    try:
        wynik = await cykl(bot, odbiorca, teraz)
    except Exception as e:
        _nieudane_z_rzedu += 1
        logger.warning("MAIL: cykl pominięty (%d z rzędu) — %s: %s",
                       _nieudane_z_rzedu, type(e).__name__, e)
        if _nieudane_z_rzedu == PROG_OSTRZEZENIA:
            try:
                await wyjscie.wyslij(
                    bot, odbiorca,
                    f"⚠️ Monitor poczty: {PROG_OSTRZEZENIA} cykle z rzędu nieudane "
                    f"({type(e).__name__}). Kolejne ostrzeżenie dopiero po "
                    f"udanym cyklu i nowej serii błędów.", "mail_ostrzezenie")
            except Exception:
                logger.warning("MAIL: nie wysłano ostrzeżenia o błędach cyklu")
        return None
    _nieudane_z_rzedu = 0
    return wynik
