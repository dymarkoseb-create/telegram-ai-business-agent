"""Moduł trendów Buzzwind AI.

Czyta feedy RSS (config.TRENDS_FEEDS — domyślnie Google News PL/UK) → każdy temat
MUSI wynikać z jednej świeżej pozycji → reguły z topic_rules.txt filtrują i oceniają
→ lista 6 tematów. Pamięta ograne tematy (covered_topics) ORAZ poprzednią listę
propozycji (pending_topics), żeby się nie powtarzać.

12.09.2026: do tej pory pozycje RSS były „opcjonalną inspiracją", a feedy (dev.to)
były dla programistów — prompt sam je odrzucał i generował w kółko z matrycy bólu.
Teraz źródła są podstawą, matryca/reguły — filtrem.
"""
import asyncio
import json
import logging
import re
import urllib.request
import uuid
from datetime import datetime, timedelta, timezone  # noqa: F401

import feedparser
from openai import AsyncOpenAI

import config
import database as db
from .base import Tool, register

logger = logging.getLogger(__name__)

_client = AsyncOpenAI(
    api_key=config.OPENAI_API_KEY,
    timeout=config.TREND_REQUEST_TIMEOUT_SECONDS,
    max_retries=config.TREND_MAX_RETRIES,
)

_UA = "Mozilla/5.0 (compatible; BuzzwindAgent/1.0)"

# 5 feedów × 6 pozycji = 30; poprzedni limit 25 ucinałby ostatni feed.
_MAX_ITEMS = 40


def _slug(text):
    s = re.sub(r"[^\w\s-]", "", (text or "").lower(), flags=re.UNICODE)
    return re.sub(r"\s+", "-", s).strip("-")[:80] or "temat"


def _fetch_one(url):
    """Pobiera jeden feed (z timeoutem, blokująco — wołane w wątku). Padnięty feed = pusto.
    urlopen śledzi przekierowania samo (Google News odpowiada 302 na stały id tematu)."""
    try:
        req = urllib.request.Request(url, headers={"User-Agent": _UA})
        with urllib.request.urlopen(req, timeout=10) as r:
            data = r.read()
        d = feedparser.parse(data)
        source = (d.feed.get("title") if getattr(d, "feed", None) else None) or url
        out = []
        for e in d.entries[:6]:
            out.append({
                "title": getattr(e, "title", "").strip(),
                "summary": re.sub("<[^>]+>", "", getattr(e, "summary", ""))[:300].strip(),
                "link": getattr(e, "link", ""),
                "source": source,
            })
        return out
    except Exception:
        return []


async def _gather_items():
    results = await asyncio.gather(
        *[asyncio.to_thread(_fetch_one, u) for u in config.TRENDS_FEEDS]
    )
    seen, uniq = set(), []
    for sub in results:
        for it in sub:
            k = it["title"].lower()
            if k and k not in seen:
                seen.add(k)
                uniq.append(it)
    return uniq[:_MAX_ITEMS]


_PAINS = """Obszary BÓLU właściciela małej/średniej firmy — TU szukaj tematów (zacznij od problemu, nie od technologii):
• Sprzedaż i zapytania: klient pyta o cenę bez kompletu danych; zapytania z wielu kanałów (WhatsApp, mail, telefon); oferta robiona ręcznie; brak follow-up po ofercie; „klient miał się odezwać" i temat ginie.
• Produkcja / usługi / montaż: brak jasnego statusu zlecenia; ekipa nie wie, co następne; pomiary, zdjęcia i ustalenia porozrzucane; właściciel musi wszystko pamiętać sam; opóźnienia wychodzą na ostatnią chwilę.
• Płatności i zaliczki: nie wiadomo, kto zapłacił; zapomniane zaliczki; brak przypomnień o płatności; usługa wykonana, ale faktura niedopilnowana.
• Magazyn i zakupy: brak części w dniu montażu; ktoś miał zamówić i zapomniał; nie wiadomo, co na stanie; zakupy „na wszelki wypadek".
• Codzienny chaos właściciela: zadania mieszają się z zakupami; przypomnienia nachalne albo nie w porę; brak jednego źródła prawdy; właściciel ma asystenta, ale dalej musi go pilnować."""

_SOLUTION = """Oferta Buzzwind AI — LISTA DO WYBORU, nie do wyliczenia. W poście użyj TYLKO tego jednego punktu, który rozwiązuje problem z tematu; resztę pomiń całkowicie. Gdy żaden nie pasuje — nie wspominaj oferty wcale. Podczep DOPIERO po pokazaniu problemu, jednym zdaniem, bez nazw technologii:
1. Własny system sprzedaży — zapytanie → oferta → follow-up, bez ręcznego przepisywania.
2. Konfigurator + kalkulator wyceny — klient sam składa produkt i od razu widzi cenę. Słowo „konfigurator" ZAWSZE w parze z „kalkulator wyceny".
3. Agent AI dopasowany do firmy — zadania, przypomnienia, poczta, kalendarz, faktury w jednym miejscu.
4. Platforma B2B dla hurtowni — zamówienia, ceny i stany bez telefonów i Excela.
NIE wymieniaj frameworków, bibliotek ani narzędzi (Next.js, Medusa, Make, n8n, Python, WordPress) — właściciel firmy ich nie zna i nie o nie pyta."""

# Reguła wspólna dla obu trybów: skąd mają się brać tematy. Bez niej model traktował
# pozycje jako ozdobnik i wracał do tej samej matrycy.
_SOURCE_RULE = (
    "ŹRÓDŁO TEMATÓW: pozycje z wiadomości z ostatnich dni podane w wiadomości "
    "użytkownika. KAŻDY temat MUSI wynikać z JEDNEJ konkretnej pozycji — podaj jej "
    "link w polu source_link. Temat ma pokazać, co ta wiadomość ZNACZY dla właściciela "
    "małej/średniej firmy (jego proces, jego chaos), a nie streszczać newsa. Reguły "
    "poniżej to KRYTERIA OCENY i lista odrzuceń — NIE lista tematów do wyboru; nie "
    "proponuj tematów wziętych z reguł, jeśli nie zaczepiają się o żadną pozycję."
)


def _topics_prompt(focus, avoid_titles):
    """Prompt do generowania LISTY TEMATÓW (nie gotowych postów).
    avoid_titles: tytuły już ograne (posty) i z poprzedniej listy propozycji."""
    now = datetime.now(config.TIMEZONE)

    avoid = ""
    lst = "; ".join(t for t in avoid_titles if t)
    if lst:
        avoid = ("\nUWAGA — te tematy były już proponowane lub użyte w ostatnim czasie. "
                 f"NIE proponuj ich ponownie ani bardzo podobnych: {lst}.")

    if config.POST_TOPIC_RULES.strip():
        reguly = ("OBOWIĄZUJĄCE REGUŁY OCENY I ODRZUCANIA (trzymaj się ich):\n\n"
                  + config.POST_TOPIC_RULES.strip())
    else:
        reguly = (f"{_PAINS}\n\nODRZUCAJ tematy czysto techniczne / dla programistów / "
                  "korporacyjne, brzmiące jak slogan.")

    # Tag jako TWARDY filtr: gdy podany, rządzi doborem; pozycje niezwiązane z tagiem
    # ignoruj. Gdy żadna pozycja nie pasuje do tagu — temat wprost, source_link puste.
    if focus:
        topic_source = (
            f"=== TRYB TAGU: \"{focus}\" ===\n"
            f"Użytkownik chce tematów ŚCIŚLE powiązanych z: {focus}.\n"
            f"WSZYSTKIE 6 tematów MUSI dotyczyć \"{focus}\" — to nadrzędny filtr. "
            f"NIE proponuj tematów niezwiązanych z \"{focus}\" (np. ogólnych o WhatsAppie, "
            "fakturach czy zaliczkach), CHYBA że bezpośrednio łączą się z tagiem.\n"
            f"Osadź \"{focus}\" w kontekście Buzzwind AI: właściciel małej/średniej firmy, "
            "AI/automatyzacja w praktyce, różnica między hype'em a działającym procesem. "
            f"Jeśli \"{focus}\" to narzędzie/technologia (np. Claude, ChatGPT, n8n, Make), "
            "pokaż je z perspektywy właściciela firmy — kiedy ma sens, kiedy to tylko "
            "zabawka, czym różni się od prawdziwej automatyzacji procesu.\n"
            "Z pozycji ze źródeł użyj TYLKO tych, które dotyczą tagu (podaj source_link); "
            "pozostałe zignoruj. Gdy żadna nie pasuje — zaproponuj temat wprost, "
            "source_link zostaw puste.\n\n" + reguly
        )
    else:
        topic_source = _SOURCE_RULE + "\n\n" + reguly

    return f"""Jesteś strategiem treści Buzzwind AI (agenci AI i automatyzacja procesów dla małych i średnich firm). Twoje zadanie: zaproponować LISTĘ TEMATÓW na posty — NIE pisać gotowych postów.

ODBIORCA: właściciel małej/średniej firmy usługowej, produkcyjnej, montażowej, handlowej lub e-commerce. NIE developer, NIE korporacja.

{topic_source}

{_SOLUTION}

ZASADY:
- Zwróć DOKŁADNIE 6 tematów, każdy o INNYM kącie/aspekcie (nie 6 wariantów jednego) i z INNEJ pozycji źródłowej.
- Każdy temat to TYLKO: tytuł roboczy (nazywa problem/tezę, bez clickbaitu), filar/obszar, ból lub teza w 1 zdaniu, kąt narracji (edukacja|historia|bol|sprzedaz|kontrast|anty-hype), ocena 1–10, source_link.
- Oceniaj realnie wg: aktualność, dopasowanie do Buzzwind AI, perspektywa właściciela (nie sama technologia), siła hooka, potencjał rozmowy sprzedażowej, czy nie był ostatnio użyty. Zwróć tylko tematy z oceną ≥ 7.
- NIE pisz pełnych postów. Tylko tematy.
{avoid}

Dzisiejsza data: {now.strftime('%d.%m.%Y')}.

Zwróć WYŁĄCZNIE JSON (bez ```), tablicę 6 obiektów:
[{{"topic_key":"krotki-slug","title":"tytuł roboczy","pillar":"filar/obszar w słowach","pain":"ból lub teza w 1 zdaniu","angle":"edukacja|historia|bol|sprzedaz|kontrast|anty-hype","score":8,"source_link":"link pozycji źródłowej albo pusty"}}]"""


def _post_prompt(topic):
    """Prompt do napisania JEDNEGO pełnego posta z wybranego tematu."""
    now = datetime.now(config.TIMEZONE)
    voice = config.BUZZWIND_VOICE.strip() or (
        "Ton: konkretny, rzeczowy, zero korpo-bełkotu. Krótkie, mocne zdania. "
        "Post ZACZYNASZ od bólu/tezy, dajesz realną wartość, kończysz pytaniem angażującym. "
        "Pisz po polsku, poprawną polszczyzną."
    )
    t = (f"Tytuł: {topic.get('title','')}\n"
         f"Filar: {topic.get('pillar','')}\n"
         f"Ból/teza: {topic.get('pain','')}\n"
         f"Kąt: {topic.get('angle','')}")
    return f"""Jesteś copywriterem Buzzwind AI. Napisz JEDEN pełny post na LinkedIn na podany temat, w stylu marki.

TEMAT:
{t}

{_SOLUTION}

ZASADY:
- ZACZNIJ od problemu/tezy właściciela firmy, NIE od technologii.
- Pisz poprawną, naturalną polszczyzną — krótkie zdania, rytm, zero kalek i korpo-frazesów.
- AI/automatyzację pokaż dopiero jako sposób uporządkowania problemu, bez obiecywania magii.
- Z oferty wybierz JEDEN punkt pasujący do tematu (albo żaden). NIGDY nie wymieniaj kilku punktów oferty w jednym poście — to nie jest reklama całej firmy, tylko post o jednym problemie.
- Zakończ pytaniem/CTA i 2–4 trafnymi hashtagami.
- Trzymaj kąt narracji wskazany w temacie.

Dzisiejsza data: {now.strftime('%d.%m.%Y')}.

{voice}

Zwróć WYŁĄCZNIE treść posta (bez JSON, bez nagłówków, bez ```)."""


def _score_ok(p):
    try:
        return float(p.get("score", 7)) >= 7
    except (TypeError, ValueError):
        return True   # brak/niepoprawna ocena → nie odrzucaj


async def _avoid_titles(chat_id, pending_topics=None):
    """Tytuły do pominięcia: ograne w postach (30 dni) + poprzednia lista propozycji.
    Poprzednia lista wchodzi, bo bez tego kolejne „daj tematy” zwracało tę samą
    szóstkę — covered_topics zapamiętuje tylko tematy rozwinięte w post."""
    out = []
    try:
        out += [t for _, t in await db.recent_covered_topics(chat_id, days=30) if t]
    except Exception:
        pass
    try:
        pending = (pending_topics if pending_topics is not None
                   else await db.get_pending_topics(chat_id))
        out += [t.get("title") for t in (pending or [])
                if isinstance(t, dict) and t.get("title")]
    except Exception:
        pass
    return out


def _claim_times():
    now = datetime.now(timezone.utc)
    lease_until = now + timedelta(seconds=config.TREND_CLAIM_LEASE_SECONDS)
    return now.isoformat(), lease_until.isoformat()


async def _release_claim(operation, chat_id, scope_key, claim_token):
    try:
        return await db.release_trend_generation_claim(
            operation, chat_id, scope_key, claim_token)
    except Exception:
        logger.exception("Nie udało się zwolnić claimu generowania trendów")
        return False


async def _generate_topics_under_claim(chat_id, focus, items, claim_token):
    pending_state = await db.get_pending_topics_with_version(chat_id)
    old_pending = pending_state["topics"] if pending_state else []
    expected_version = pending_state["version"] if pending_state else 0
    avoid = await _avoid_titles(chat_id, old_pending)

    if items:
        items_txt = "\n".join(
            f"- [{it['source']}] {it['title']} — {it['summary']} ({it['link']})" for it in items
        )
    else:
        items_txt = ("(źródła nie odpowiedziały — zaproponuj tematy wprost z reguł, "
                     "source_link zostaw puste)")

    resp = await _client.chat.completions.create(
        model=config.GPT_MODEL,
        messages=[
            {"role": "system", "content": _topics_prompt(focus, avoid)},
            {"role": "user", "content": f"Pozycje z ostatnich dni:\n{items_txt}"},
        ],
    )
    raw = (resp.choices[0].message.content or "[]").strip()
    raw = raw.removeprefix("```json").removeprefix("```").removesuffix("```").strip()
    topics = json.loads(raw)
    if not isinstance(topics, list) or not topics:
        return "empty", None

    topics = [t for t in topics if isinstance(t, dict) and _score_ok(t)]
    if not topics:
        return "weak", None
    for i, topic in enumerate(topics, 1):
        topic["n"] = i
        if not topic.get("topic_key"):
            topic["topic_key"] = _slug(topic.get("title"))

    status = await db.complete_propose_generation(
        chat_id, claim_token, topics, expected_version,
        datetime.now(timezone.utc).isoformat(),
    )
    return status, topics


async def propose_topics(ctx, focus=None):
    """KROK 1: zwraca listę 6 tematów (bez pełnych postów). Zapisuje je do
    pending_topics, by 'napisz post N' mogło je rozwinąć. NIE dotyka covered_topics."""
    chat_id = ctx["chat_id"]
    items = await _gather_items()
    claim_token = uuid.uuid4().hex
    now, lease_until = _claim_times()
    try:
        claim_status = await db.acquire_trend_generation_claim(
            "propose", chat_id, "", claim_token, now, lease_until,
        )
    except Exception:
        logger.exception("propose_topics: nie udało się zdobyć claimu")
        return "Nie udało się złożyć tematów — spróbuj jeszcze raz."
    if claim_status == "busy":
        return ("Propozycje tematów są już generowane dla tego czatu. "
                "Poczekaj na zakończenie bieżącego generowania.")

    try:
        status, topics = await asyncio.wait_for(
            _generate_topics_under_claim(chat_id, focus, items, claim_token),
            timeout=config.TREND_OPERATION_TIMEOUT_SECONDS,
        )
    except asyncio.TimeoutError:
        await _release_claim("propose", chat_id, "", claim_token)
        return ("Generowanie tematów przekroczyło limit czasu. Lista nie została "
                "aktywowana — spróbuj ponownie.")
    except Exception:
        logger.exception("propose_topics: błąd generowania lub zapisu")
        await _release_claim("propose", chat_id, "", claim_token)
        return "Nie udało się złożyć tematów — spróbuj jeszcze raz."

    if status == "empty":
        await _release_claim("propose", chat_id, "", claim_token)
        return "Nic mocnego nie wyszło. Spróbuj z konkretnym tagiem, np. „tematy o automatyzacji”."

    if status == "weak":
        await _release_claim("propose", chat_id, "", claim_token)
        return "Tematy wyszły za słabe (poniżej 7/10). Spróbuj ponownie albo podaj tag."

    if status == "conflict":
        return ("Lista tematów została w międzyczasie zmieniona przez inne wywołanie. "
                "Nie zapisałem tej wygenerowanej wersji — poproś ponownie o propozycje "
                "tematów.")
    if status == "lost_claim":
        return ("Generowanie utraciło rezerwację przed zapisaniem wyniku. Lista nie "
                "została aktywowana — uruchom generowanie ponownie.")

    head = f"🔍 Tematy pod tag „{focus}” (6):" if focus else "🔍 Propozycje tematów (6):"
    out = [head]
    for t in topics:
        line = (f"\n{t['n']}. {t.get('title','')}\n"
                f"   Filar: {t.get('pillar','?')} · kąt: {t.get('angle','')} · "
                f"ocena: {t.get('score','?')}/10")
        src = (t.get("source_link") or "").strip()
        if src:
            line += f"\n   Źródło: {src}"
        out.append(line)
    out.append("\n\nNapisz „napisz post N” (np. „napisz post 1”), żeby rozwinąć wybrany temat.")
    return "\n".join(out)


async def _generate_post_under_claim(chat_id, topic, topic_key, claim_token):
    resp = await _client.chat.completions.create(
        model=config.POST_MODEL,
        messages=[{"role": "system", "content": _post_prompt(topic)}],
    )
    post = (resp.choices[0].message.content or "").strip()
    if not post:
        return "empty", None
    status = await db.complete_write_generation(
        chat_id, topic_key, topic.get("title"), claim_token,
        datetime.now(timezone.utc).isoformat(),
    )
    return status, post


async def write_post(ctx, number):
    """KROK 2: pisze pełny post z tematu nr N z ostatniej listy (pending_topics).
    Temat ZOSTAJE w pending (można robić warianty). Dopiero teraz → covered_topics."""
    chat_id = ctx["chat_id"]
    pending = await db.get_pending_topics(chat_id)
    if not pending:
        return ("Najpierw poproś o tematy (np. „daj tematy o automatyzacji”), "
                "a potem wybierz numer.")
    try:
        n = int(number)
    except (TypeError, ValueError):
        return "Podaj numer tematu, np. „napisz post 2”."
    topic = next((t for t in pending if t.get("n") == n), None)
    if topic is None:
        return f"Nie ma tematu nr {n}. Lista ma {len(pending)} tematów — wybierz z nich."

    topic_key = topic.get("topic_key") or _slug(topic.get("title"))
    claim_token = uuid.uuid4().hex
    now, lease_until = _claim_times()
    try:
        claim_status = await db.acquire_trend_generation_claim(
            "write", chat_id, topic_key, claim_token, now, lease_until,
        )
    except Exception:
        logger.exception("write_post: nie udało się zdobyć claimu")
        return "Nie udało się napisać posta — spróbuj jeszcze raz."
    if claim_status == "busy":
        return ("Ten post jest już generowany. Poczekaj na zakończenie bieżącego "
                "generowania.")

    try:
        status, post = await asyncio.wait_for(
            _generate_post_under_claim(chat_id, topic, topic_key, claim_token),
            timeout=config.TREND_OPERATION_TIMEOUT_SECONDS,
        )
    except asyncio.TimeoutError:
        await _release_claim("write", chat_id, topic_key, claim_token)
        return ("Generowanie posta przekroczyło limit czasu. Post nie został "
                "zaakceptowany — spróbuj ponownie.")
    except Exception:
        logger.exception("write_post: błąd modelu lub zapisu %s", config.POST_MODEL)
        await _release_claim("write", chat_id, topic_key, claim_token)
        return "Nie udało się napisać posta — spróbuj jeszcze raz."

    if status == "empty":
        await _release_claim("write", chat_id, topic_key, claim_token)
        return "Post wyszedł pusty — spróbuj ponownie."
    if status == "lost_claim":
        return ("Generowanie utraciło rezerwację przed zapisaniem wyniku. Post nie "
                "został zaakceptowany — uruchom generowanie ponownie.")

    return f"📝 Post — {topic.get('title','')}\n\n{post}"


register(Tool(
    "propose_topics",
    "KROK 1 selekcji treści: zwróć LISTĘ tematów na posty (NIE pełne posty). Użyj, gdy "
    "użytkownik prosi o tematy, pomysły, propozycje tematów, 'co napisać', 'podsuń temat', "
    "albo podaje TAG/obszar ('posty o claude', 'tematy o automatyzacji', 'z tagiem oferty'). "
    "Tag/obszar przekaż jako 'focus' — wtedy WSZYSTKIE tematy mają być o nim. "
    "NIE pisz przy tym żadnego pełnego posta.",
    {"type": "object", "properties": {
        "focus": {"type": "string", "description": "Tag/obszar zawężający, np. 'claude', 'automatyzacja', 'oferty', 'zaliczki'. Pomiń, gdy użytkownik nie wskazał tematu."}},
        "required": []},
    propose_topics,
))

register(Tool(
    "write_post",
    "KROK 2 selekcji treści: napisz JEDEN pełny post z wcześniej zaproponowanego tematu. "
    "Użyj, gdy użytkownik wybiera temat numerem ('napisz post 2', 'rozwiń temat 3', "
    "'zrób post nr 1'). Przekaż 'number' = numer tematu z ostatniej listy. "
    "Działa tylko po wcześniejszym propose_topics.",
    {"type": "object", "properties": {
        "number": {"type": "integer", "description": "Numer tematu z ostatniej listy (1–6)"}},
        "required": ["number"]},
    write_post,
))
