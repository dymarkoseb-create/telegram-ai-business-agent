"""Read-only, cross-source recall of the current user's local context."""

import json
import hashlib
import re
import unicodedata
from difflib import SequenceMatcher

import aiosqlite
import config
import database as db
from .base import Tool, register
from .notes import _fts_query, _keywords, _stem


MAX_LISTS = 5
MAX_ITEMS_PER_LIST = 10
MAX_LIST_ITEM_CHARS = 200
MAX_NOTES = 5
MAX_NOTE_SNIPPET_CHARS = 800
MAX_TASKS = 10
MAX_TASK_CONTENT_CHARS = 500
MAX_RESULT_CHARS = 24_000
MAX_QUERY_CHARS = 500
MAX_KNOWN_NAME_CANDIDATES = 500
MAX_MODEL_CANDIDATES = 8
STRONG_FUZZY_SCORE = 0.84
STRONG_FUZZY_MARGIN = 0.12
AMBIGUOUS_FUZZY_SCORE = 0.60
MODEL_PREFILTER_MIN_SCORE = 0.35

_QUERY_STOPWORDS = {
    "czy", "cos", "co", "mam", "moje", "moja", "moj", "temat", "temacie",
    "pokaz", "jakie", "jakies", "zapisalem", "sobie",
}


def _clip(value, limit):
    text = " ".join(str(value or "").split())
    if len(text) <= limit:
        return text
    return text[: max(0, limit - 1)].rstrip() + "…"


def normalize_text(value):
    """Stable, accent-insensitive representation for scoped known names."""
    text = unicodedata.normalize("NFKD", str(value or "").strip().casefold())
    text = "".join(char for char in text if not unicodedata.combining(char))
    text = text.translate(str.maketrans({
        "ł": "l", "đ": "d", "ø": "o", "æ": "ae", "œ": "oe", "ß": "ss",
    }))
    text = re.sub(r"[^a-z0-9]+", " ", text)
    return " ".join(text.split())


def normalize_tokens(value):
    return tuple(token for token in normalize_text(value).split() if token)


def compact_alphanumeric(value):
    normalized = normalize_text(value)
    compact = "".join(normalized.split())
    return compact if len(compact) >= 4 else normalized


def _query_tokens(query):
    return {
        token for token in normalize_tokens(query)
        if len(token) >= 3 and token not in _QUERY_STOPWORDS
    }


def _matches(query, *values):
    """Exact/substring/token matching only; PATCH A deliberately has no fuzzy."""
    normalized_query = normalize_text(query)
    query_tokens = _query_tokens(query)
    if not normalized_query or not query_tokens:
        return False
    for value in values:
        normalized_value = normalize_text(value)
        if not normalized_value:
            continue
        if normalized_query == normalized_value:
            return True
        if (min(len(normalized_query), len(normalized_value)) >= 3
                and (normalized_query in normalized_value
                     or normalized_value in normalized_query)):
            return True
        if query_tokens.intersection(normalized_value.split()):
            return True
    return False


def _candidate_id(source_type, entity_key, canonical_name):
    raw = f"{source_type}\0{entity_key}\0{normalize_text(canonical_name)}"
    return "kn_" + hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


def _candidate(source_type, entity_key, canonical_name, match_terms=None):
    canonical_name = " ".join(str(canonical_name or "").split())
    terms = []
    for term in [canonical_name, *(match_terms or [])]:
        cleaned = " ".join(str(term or "").split())
        if cleaned and normalize_text(cleaned) not in {
                normalize_text(existing) for existing in terms}:
            terms.append(cleaned)
    return {
        "candidate_id": _candidate_id(source_type, entity_key, canonical_name),
        "canonical_name": canonical_name,
        "source_type": source_type,
        "entity_key": str(entity_key),
        "match_terms": terms,
        "provenance": {"source_type": source_type, "entity_key": str(entity_key)},
    }


async def get_known_name_candidates(chat_id, raw_query=None):
    """Build a bounded catalogue exclusively from entities owned by ``chat_id``."""
    candidates = []
    async with aiosqlite.connect(config.DB_PATH) as conn:
        cur = await conn.execute(
            """SELECT DISTINCT category FROM tasks
               WHERE chat_id = ? AND status = 'todo' AND type = 'list'
                 AND category IS NOT NULL AND TRIM(category) <> ''
               ORDER BY category""",
            (chat_id,),
        )
        for (name,) in await cur.fetchall():
            candidates.append(_candidate("list", normalize_text(name), name))

        cur = await conn.execute(
            """SELECT DISTINCT category FROM tasks
               WHERE chat_id = ? AND status = 'todo'
                 AND type IN ('task', 'reminder')
                 AND category IS NOT NULL AND TRIM(category) <> ''
               ORDER BY category""",
            (chat_id,),
        )
        for (name,) in await cur.fetchall():
            candidates.append(_candidate("task_category", normalize_text(name), name))

        cur = await conn.execute(
            """SELECT id, title, tags FROM notes
               WHERE chat_id = ? ORDER BY id""",
            (chat_id,),
        )
        for note_id, title, tags in await cur.fetchall():
            if title and title.strip():
                candidates.append(_candidate("note_title", note_id, title))
            for index, tag in enumerate(re.split(r"[,;\n]", tags or "")):
                if tag.strip():
                    candidates.append(_candidate(
                        "note_tag", f"{note_id}:{index}", tag.strip()))

        # suppliers has an explicit chat_id, so it is safe to include.
        cur = await conn.execute(
            """SELECT id, nazwa FROM suppliers
               WHERE chat_id = ? AND TRIM(nazwa) <> '' ORDER BY id""",
            (chat_id,),
        )
        for supplier_id, name in await cur.fetchall():
            candidates.append(_candidate("supplier", supplier_id, name))

        # Invoice names require proven ownership through their linked reminder task.
        cur = await conn.execute(
            """SELECT i.id, i.supplier_name FROM invoices i
               JOIN tasks t ON t.id = i.reminder_task_id
               WHERE t.chat_id = ? AND i.supplier_name IS NOT NULL
                 AND TRIM(i.supplier_name) <> ''
               ORDER BY i.id""",
            (chat_id,),
        )
        for invoice_id, name in await cur.fetchall():
            candidates.append(_candidate("invoice_supplier", invoice_id, name))

    unique = {}
    for candidate in candidates:
        unique[candidate["candidate_id"]] = candidate
    ordered = _rank_candidates(raw_query, unique.values())
    return {
        "candidates": ordered[:MAX_KNOWN_NAME_CANDIDATES],
        "truncated": len(ordered) > MAX_KNOWN_NAME_CANDIDATES,
    }


def _name_groups(candidates):
    groups = {}
    for candidate in candidates:
        key = normalize_text(candidate["canonical_name"])
        if not key:
            continue
        group = groups.setdefault(key, {
            "canonical_name": candidate["canonical_name"],
            "candidate_id": candidate["candidate_id"],
            "members": [],
            "match_terms": [],
        })
        group["members"].append(candidate)
        for term in candidate["match_terms"]:
            if normalize_text(term) not in {
                    normalize_text(existing) for existing in group["match_terms"]}:
                group["match_terms"].append(term)
    return list(groups.values())


def _lexical_score(query, group):
    normalized_query = normalize_text(query)
    compact_query = compact_alphanumeric(query)
    scores = []
    for term in group["match_terms"]:
        normalized_term = normalize_text(term)
        scores.append(SequenceMatcher(None, normalized_query, normalized_term).ratio())
        compact_term = compact_alphanumeric(term)
        if len(compact_query) >= 4 and len(compact_term) >= 4:
            scores.append(SequenceMatcher(None, compact_query, compact_term).ratio())
        for token in normalize_tokens(term):
            if len(token) >= 4:
                scores.append(SequenceMatcher(None, normalized_query, token).ratio())
    return max(scores or [0.0])


def _compact_length(value):
    return len(re.sub(r"[^a-z0-9]", "", normalize_text(value)))


def _rank_candidates(query, candidates):
    """Rank the complete scoped catalogue before applying its working-set limit."""
    candidates = list(candidates)
    if not query:
        return sorted(
            candidates,
            key=lambda item: (normalize_text(item["canonical_name"]),
                              item["source_type"], item["entity_key"]),
        )

    literal_query = " ".join(str(query or "").split())
    normalized_query = normalize_text(query)
    compact_query = compact_alphanumeric(query)

    def rank(item):
        terms = item["match_terms"]
        literal = any(" ".join(str(term).split()) == literal_query for term in terms)
        normalized = any(normalize_text(term) == normalized_query for term in terms)
        spacing = any(
            compact_alphanumeric(term) == compact_query
            and normalize_text(term) != normalized_query
            for term in terms
        )
        group = {"match_terms": terms}
        score = _lexical_score(query, group)
        stage = 3 if literal else 2 if normalized else 1 if spacing else 0
        return (-stage, -score, normalize_text(item["canonical_name"]),
                item["source_type"], item["entity_key"])

    return sorted(candidates, key=rank)


def resolve_known_name(query, candidates):
    """Deterministic stages and a bounded shortlist for constrained Stage 5."""
    groups = _name_groups(candidates)
    literal_query = " ".join(str(query or "").split())
    normalized_query = normalize_text(query)
    compact_query = compact_alphanumeric(query)

    exact = [group for group in groups if any(
        " ".join(str(term).split()) == literal_query
        for term in group["match_terms"])]
    if len(exact) == 1:
        return _resolved(query, exact[0], "exact", 1.0, 0.0)
    if len(exact) > 1:
        return _ambiguous(query, exact, "exact")

    normalized = [group for group in groups if any(
        normalize_text(term) == normalized_query for term in group["match_terms"])]
    if len(normalized) == 1:
        return _resolved(query, normalized[0], "normalized", 1.0, 0.0)
    if len(normalized) > 1:
        return _ambiguous(query, normalized, "normalized")

    spacing = [group for group in groups if compact_query and any(
        compact_alphanumeric(term) == compact_query
        and normalize_text(term) != normalized_query
        for term in group["match_terms"])]
    if len(spacing) == 1:
        return _resolved(query, spacing[0], "spacing", 1.0, 0.0)
    if len(spacing) > 1:
        return _ambiguous(query, spacing, "spacing")

    # Short names are collision-prone. Only deterministic equality stages above
    # are permitted; fuzzy and candidate-model guessing are deliberately disabled.
    if (_compact_length(query) <= 4
            or not any(_compact_length(group["canonical_name"]) > 4
                       for group in groups)):
        return {"status": "none", "raw_query": query, "matched_via": None}

    groups = [group for group in groups
              if _compact_length(group["canonical_name"]) > 4]

    ranked = sorted(
        ((group, _lexical_score(query, group)) for group in groups),
        key=lambda pair: (-pair[1], normalize_text(pair[0]["canonical_name"])),
    )
    if not ranked or ranked[0][1] < MODEL_PREFILTER_MIN_SCORE:
        return {"status": "none", "raw_query": query, "matched_via": None}

    top_score = ranked[0][1]
    second_score = ranked[1][1] if len(ranked) > 1 else 0.0
    margin = top_score - second_score
    competing = [pair for pair in ranked
                 if pair[1] >= AMBIGUOUS_FUZZY_SCORE
                 and top_score - pair[1] < STRONG_FUZZY_MARGIN]
    if len(competing) > 1:
        return _ambiguous(
            query, [pair[0] for pair in competing], "lexical_fuzzy",
            scores=[pair[1] for pair in competing],
        )
    if top_score >= STRONG_FUZZY_SCORE and margin >= STRONG_FUZZY_MARGIN:
        return _resolved(
            query, ranked[0][0], "lexical_fuzzy", top_score, second_score,
            provisional=True,
        )

    shortlist = []
    for group, score in ranked[:MAX_MODEL_CANDIDATES]:
        if score < MODEL_PREFILTER_MIN_SCORE:
            continue
        shortlist.append({
            "candidate_id": group["candidate_id"],
            "canonical_name": group["canonical_name"],
            "score": round(score, 6),
            "source_types": sorted({member["source_type"] for member in group["members"]}),
            "entity_keys": [member["entity_key"] for member in group["members"]],
            "provenance": [member["provenance"] for member in group["members"]],
        })
    return {
        "status": "needs_model" if shortlist else "none",
        "raw_query": query,
        "matched_via": "phonetic_candidate" if shortlist else None,
        "shortlist": shortlist,
        "shortlist_truncated": len(ranked) > len(shortlist),
        "score": round(top_score, 6),
        "second_best_score": round(second_score, 6),
        "margin": round(margin, 6),
    }


def _resolved(query, group, matched_via, score, second_score, provisional=False):
    return {
        "status": "resolved",
        "raw_query": query,
        "candidate_id": group["candidate_id"],
        "canonical_name": group["canonical_name"],
        "source_type": group["members"][0]["source_type"],
        "entity_key": group["members"][0]["entity_key"],
        "matched_term": group["canonical_name"],
        "matched_via": matched_via,
        "score": round(score, 6),
        "second_best_score": round(second_score, 6),
        "margin": round(score - second_score, 6),
        "provisional": bool(provisional),
        "provenance": [member["provenance"] for member in group["members"]],
    }


def _ambiguous(query, groups, matched_via, scores=None):
    return {
        "status": "ambiguous",
        "raw_query": query,
        "matched_via": matched_via,
        "candidates": [
            {
                "candidate_id": group["candidate_id"],
                "canonical_name": group["canonical_name"],
                "score": round(scores[index], 6) if scores else 1.0,
            }
            for index, group in enumerate(groups[:MAX_MODEL_CANDIDATES])
        ],
    }


def accept_model_candidate(decision, candidate_id):
    """Convert only an ID from the supplied shortlist into provisional resolution."""
    selected = next(
        (item for item in decision.get("shortlist", [])
         if item["candidate_id"] == candidate_id),
        None,
    )
    if selected is None:
        return {
            "status": "none",
            "raw_query": decision.get("raw_query", ""),
            "matched_via": None,
        }
    score = float(selected["score"])
    second = float(decision.get("second_best_score", 0.0))
    return {
        "status": "resolved",
        "raw_query": decision["raw_query"],
        "candidate_id": selected["candidate_id"],
        "canonical_name": selected["canonical_name"],
        "source_type": selected["provenance"][0]["source_type"],
        "entity_key": selected["provenance"][0]["entity_key"],
        "matched_term": selected["canonical_name"],
        "matched_via": "phonetic_candidate",
        "score": round(score, 6),
        "second_best_score": round(second, 6),
        "margin": round(score - second, 6),
        "provisional": True,
        "provenance": selected["provenance"],
    }


def attach_resolution(raw_payload, resolution, retry_payload=None):
    """Attach safe provenance while retaining the normal PATCH A result contract."""
    payload = dict(retry_payload if retry_payload is not None else raw_payload)
    payload["resolution"] = resolution
    payload["query"] = _clip(raw_payload.get("query", ""), MAX_QUERY_CHARS)
    return _serialized(_fit_result(payload))


# ZADANIE 27h — dopasowanie NAZWY listy, jedna reguła dla search_user_context
# i show_list. Powód (01.11.2026 16:21 London, tura #72): pytanie o pełną nazwę
# jednej listy dało cztery listy, bo `_matches` łapie JEDNO wspólne słowo — „brama”
# wciągnęło drugą listę z „brama” w nazwie i pozycje dwóch innych. A „co mam na
# temat bramy” dawało pusto, bo „bramy” ≠ „brama”. Słowo pasuje jak w kalendarzu
# (rdzeń bez końcówki, podobieństwo, prefiks — tools.calendar._slowo_pasuje).
# Wynik: ("listy", [nazwy]) — odpowiedź tylko o tych listach (pełna nazwa
# w zapytaniu, dodatkowe słowa nie poszerzają; albo dokładnie JEDNA lista
# trafiona częściowo — decyzja Sebastiana 01.11), ("kilka", [nazwy]) — ≥2 listy
# trafione częściowo: same nazwy i pytanie, ("brak", []) — szukanie jak dotąd.
# 27d (decyzja 22.10): zapytanie złożone wyłącznie ze słów „zakupowych” („zakupy”,
# „lista zakupów”, „zakupowe”) = WSZYSTKIE listy z „zakup” w nazwie.
_SLOWA_ZAKUPOWE = {"lista", "listy", "liste", "liscie", "list", "zakupy", "zakup",
                   "zakupow", "zakupowa", "zakupowe", "zakupowych", "wszystkie"}


def dopasuj_listy(zapytanie, nazwy):
    from tools.calendar import _plain_kal, _slowo_pasuje
    slowa_q = [w for w in _plain_kal(zapytanie).split() if len(w) >= 3]
    if not slowa_q:
        return "brak", []
    if set(slowa_q) <= _SLOWA_ZAKUPOWE and {"zakupy", "zakup", "zakupow", "zakupowa",
                                            "zakupowe", "zakupowych"} & set(slowa_q):
        zakupowe = [n for n in nazwy if "zakup" in _plain_kal(n)]
        if zakupowe:
            return "listy", zakupowe
    pelne, czesciowe = [], []
    for nazwa in nazwy:
        slowa_n = [w for w in _plain_kal(nazwa).split() if len(w) >= 3] \
            or _plain_kal(nazwa).split()
        if not slowa_n:
            continue
        trafione = [n for n in slowa_n if any(_slowo_pasuje(q, n) for q in slowa_q)]
        if len(trafione) == len(slowa_n):
            pelne.append(nazwa)
        elif trafione:
            czesciowe.append(nazwa)
    if pelne:
        return "listy", pelne
    if len(czesciowe) == 1:
        return "listy", czesciowe
    if czesciowe:
        return "kilka", czesciowe
    return "brak", []


def _dopasowanie_doslowne(zapytanie, nazwa):
    """Każde trafione słowo nazwy ma w zapytaniu odpowiednik o TYM SAMYM rdzeniu
    (odmiana: „bramy” = „brama”). Literówka trafiona samym podobieństwem
    („Screfix”) nie jest dosłowna — wtedy odpowiedź mówi, co przyjęto (jak
    _known_name_final_text: uczciwe ujawnienie niedosłownej interpretacji)."""
    from tools.calendar import _plain_kal, _rdzen, _slowo_pasuje
    slowa_q = [w for w in _plain_kal(zapytanie).split() if len(w) >= 3]
    rdzenie_q = {_rdzen(w) for w in slowa_q}
    for n in _plain_kal(nazwa).split():
        if any(_slowo_pasuje(q, n) for q in slowa_q) and _rdzen(n) not in rdzenie_q \
                and not any(len(q) >= 4 and n.startswith(q) for q in slowa_q):
            return False
    return True


def wynik_listy(payload):
    """Odpowiedź bez modelu dla dopasowania nazwy listy (27h): pozycje w formacie
    show_list albo same nazwy i pytanie. None, gdy payload nie jest takim wynikiem."""
    if payload.get("dopasowanie") == "kilka_list":
        nazwy = ", ".join(f"„{g['canonical_name']}”" for g in payload.get("LISTS") or [])
        return f"Pasuje kilka list: {nazwy}. Którą rozwinąć? Podaj jej nazwę."
    if payload.get("dopasowanie") == "nazwa_listy":
        out = []
        if payload.get("najblizsza"):
            nazwy = ", ".join(f"„{g['canonical_name']}”" for g in payload.get("LISTS") or [])
            out.append(f"Nie znalazłem „{payload.get('query')}” dosłownie. "
                       f"Najbliższa lista: {nazwy}.")
        for g in payload.get("LISTS") or []:
            out.append(f"🛒 {g['canonical_name']}:")
            out += [f"  #{p['id']} {p['content']}" for p in g.get("items") or []]
            if g.get("truncated"):
                out.append("  (…lista ucięta)")
        return "\n".join(out) if out else None
    return None


def _grupy_list(rows):
    groups = {}
    for item_id, content, category in rows:
        groups.setdefault(category or "zakupy", []).append((item_id, content))
    return groups


async def _search_lists(chat_id, query):
    rows = await db.get_list_items(chat_id, None)
    groups = _grupy_list(rows)

    matches = []
    truncated = False
    for category, items in groups.items():
        category_hit = _matches(query, category)
        selected = items if category_hit else [
            item for item in items if _matches(query, item[1])
        ]
        if not selected:
            continue
        if len(matches) >= MAX_LISTS:
            truncated = True
            continue
        item_truncated = len(selected) > MAX_ITEMS_PER_LIST
        matches.append({
            "canonical_name": _clip(category, 200),
            "items": [
                {"id": item_id, "content": _clip(content, MAX_LIST_ITEM_CHARS)}
                for item_id, content in selected[:MAX_ITEMS_PER_LIST]
            ],
            "truncated": item_truncated,
        })
        truncated = truncated or item_truncated
    return matches, truncated


async def _search_notes(chat_id, query):
    keywords = _keywords(query)
    if not keywords:
        return [], False
    rows = await db.search_notes(
        chat_id,
        _fts_query(keywords),
        [_stem(word) for word in keywords],
        MAX_NOTES + 1,
    )
    truncated = len(rows) > MAX_NOTES
    notes = []
    for note_id, title, text, created_at in rows[:MAX_NOTES]:
        notes.append({
            "id": note_id,
            "title": _clip(title or "bez tytułu", 300),
            "snippet": _clip(text, MAX_NOTE_SNIPPET_CHARS),
            "created_at": str(created_at or ""),
        })
    return notes, truncated


async def _search_tasks(chat_id, query):
    rows = await db.get_open_tasks(chat_id)
    selected = [row for row in rows if _matches(query, row[2], row[4])]
    truncated = len(selected) > MAX_TASKS
    tasks = []
    for task_id, type_, content, due_at, category, _priority in selected[:MAX_TASKS]:
        item = {
            "id": task_id,
            "type": type_,
            "content": _clip(content, MAX_TASK_CONTENT_CHARS),
        }
        if category:
            item["category"] = _clip(category, 200)
        if due_at:
            item["due_at"] = str(due_at)
        tasks.append(item)
    return tasks, truncated


def _serialized(payload):
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":"))


def _fit_result(payload):
    """Keep a valid bounded JSON payload even for unusually long stored values."""
    while len(_serialized(payload)) > MAX_RESULT_CHARS:
        removed = False
        for section in ("TASKS_REMINDERS", "NOTES"):
            if payload[section]:
                payload[section].pop()
                removed = True
                break
        if not removed:
            for group in reversed(payload["LISTS"]):
                if group["items"]:
                    group["items"].pop()
                    group["truncated"] = True
                    removed = True
                    break
        if not removed:
            break
        payload["truncated"] = True
        payload["truncation"]["overall"] = True
    payload["has_any_results"] = any(
        (payload["LISTS"], payload["NOTES"], payload["TASKS_REMINDERS"])
    )
    return payload


async def search_user_context_data(ctx, query):
    """Internal structured search used by the public tool and canonical retry."""
    query = " ".join(str(query or "").split())
    # 27h: nazwa listy w zapytaniu zawęża wynik do tej listy (albo do samych nazw).
    groups = _grupy_list(await db.get_list_items(ctx["chat_id"], None))
    rodzaj, nazwy = dopasuj_listy(query, list(groups))
    nazwy_uciete = len(nazwy) > MAX_LISTS
    nazwy = nazwy[:MAX_LISTS]
    if rodzaj != "brak":
        lists = [{
            "canonical_name": _clip(n, 200),
            "items": [] if rodzaj == "kilka" else [
                {"id": i, "content": _clip(c, MAX_LIST_ITEM_CHARS)}
                for i, c in groups[n][:MAX_ITEMS_PER_LIST]],
            "truncated": rodzaj != "kilka" and len(groups[n]) > MAX_ITEMS_PER_LIST,
        } for n in nazwy]
        payload = {
            "query": _clip(query, MAX_QUERY_CHARS),
            "has_any_results": True,
            "dopasowanie": "kilka_list" if rodzaj == "kilka" else "nazwa_listy",
            "truncated": nazwy_uciete or any(g["truncated"] for g in lists),
            "truncation": {"LISTS": nazwy_uciete or any(g["truncated"] for g in lists),
                           "NOTES": False,
                           "TASKS_REMINDERS": False, "overall": False},
            "LISTS": lists, "NOTES": [], "TASKS_REMINDERS": [],
        }
        if rodzaj == "kilka":
            payload["pytanie"] = "Którą listę rozwinąć? Podaj jej nazwę."
        elif not all(_dopasowanie_doslowne(query, n) for n in nazwy):
            payload["najblizsza"] = True
        return _fit_result(payload)
    lists, lists_truncated = await _search_lists(ctx["chat_id"], query)
    notes, notes_truncated = await _search_notes(ctx["chat_id"], query)
    tasks, tasks_truncated = await _search_tasks(ctx["chat_id"], query)
    payload = {
        "query": _clip(query, MAX_QUERY_CHARS),
        "has_any_results": bool(lists or notes or tasks),
        "truncated": bool(lists_truncated or notes_truncated or tasks_truncated),
        "truncation": {
            "LISTS": lists_truncated,
            "NOTES": notes_truncated,
            "TASKS_REMINDERS": tasks_truncated,
            "overall": False,
        },
        "LISTS": lists,
        "NOTES": notes,
        "TASKS_REMINDERS": tasks,
    }
    return _fit_result(payload)


def wynik_tekstem(payload):
    """Wynik wyszukiwania jako tekst, bez komentarza modelu (zadanie 27f).

    Fallback guarda fałszywego „nie mam nic” w llm.py: gdy model dwa razy z rzędu
    przeczy niepustemu wynikowi, użytkownik dostaje same dane."""
    linie = [f"🔎 Wynik wyszukiwania „{payload.get('query') or ''}”:"]
    for grupa in payload.get("LISTS") or []:
        linie.append(f"🛒 Lista „{grupa.get('canonical_name')}”:")
        linie += [f"  #{p.get('id')} {p.get('content')}" for p in grupa.get("items") or []]
    for n in payload.get("NOTES") or []:
        linie.append(f"📝 #{n.get('id')} {n.get('title')}: {n.get('snippet')}")
    for t in payload.get("TASKS_REMINDERS") or []:
        termin = f" 🕒 {t['due_at']}" if t.get("due_at") else ""
        linie.append(f"⏰ #{t.get('id')} {t.get('content')}{termin}")
    if payload.get("truncated"):
        linie.append("(wynik ucięty)")
    return "\n".join(linie)


async def search_user_context(ctx, query):
    """Search lists, long-form notes and open tasks/reminders for one chat."""
    return _serialized(await search_user_context_data(ctx, query))


register(Tool(
    "search_user_context",
    "Przeszukaj jednocześnie osobiste listy, zapisane notatki oraz otwarte zadania i "
    "przypomnienia bieżącego użytkownika. Użyj dla szerokich pytań typu „co mam na "
    "temat X?”, „czy mam coś o X?” lub „co zapisałem o X?”. Nie używaj, gdy "
    "użytkownik jawnie wskazał jedno źródło, np. listę, notatki albo zadania.",
    {"type": "object", "properties": {
        "query": {"type": "string", "minLength": 1},
    }, "required": ["query"], "additionalProperties": False},
    search_user_context,
    final=False,
))
