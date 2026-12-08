"""Cantix / MS Gates — od zrzutu Order Summary do dokumentów w mailu.

Przepływ (wyzwalany ZDJĘCIEM na Telegramie + podpisem):
  1. vision (gpt-4o) czyta zrzut + podpis → quote_input.json (dokładne wartości słownikowe)
  2. wg komendy odpala skrypty z folderu cantix/ (subprocess — izoluje fail-fast/exit 2):
       - oferta:      msgates_quote.py        (z wartownikiem MISMATCH)
       - mostek:      quote_to_gate.py        (styl→gate_type, profile wg szerokości)
       - silnik:      gate_engine_v2_nowy.py  (result.json + raport + DXF)
       - PDF rysunku: pdf_export.py           (DXF→PDF A3, matplotlib Agg, headless)
  3. gotowe pliki idą mailem na CANTIX_RECIPIENT (zawsze do Ciebie — Ty zatwierdzasz)
  4. na Telegram wraca potwierdzenie + ceny + ostrzeżenia (zero plików)

To NIE jest narzędzie rejestru (function-calling) — jest wyzwalane fotką, więc bot
woła handle_photo() bezpośrednio z handlera zdjęć.

Dodatkowo: zlecenia ze strony WWW (wiadomość tekstowa „CANTIX_ORDER …”) obsługuje
handle_web_order() — pomija vision (strona zna dane wprost) i woła to samo _finalize().
"""
import asyncio
import base64
import copy
import io
import ipaddress
import json
import logging
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import date
from pathlib import Path

from openai import (APIConnectionError, APIStatusError, APITimeoutError,
                    AsyncOpenAI, RateLimitError)
from PIL import Image as _PILImage

import config
import mailer
import database as db
from tools.base import Tool, register

# Ten moduł nie miał dotąd loggera — dokładany razem z odmowami pobrania zdjęcia
# (P0-04), bo bez niego każda odmowa kończyłaby się NameError i wywaliła zlecenie.
logger = logging.getLogger(__name__)

_client = AsyncOpenAI(
    api_key=config.OPENAI_API_KEY,
    timeout=config.MSGATES_AI_REQUEST_TIMEOUT_SECONDS,
    max_retries=config.MSGATES_AI_MAX_RETRIES,
)

CANTIX = Path(config.CANTIX_DIR).resolve()
ENGINE = CANTIX / "gate_engine_v2_nowy.py"
OFFER = CANTIX / "msgates_quote.py"
BRIDGE = CANTIX / "quote_to_gate.py"
RULES = CANTIX / "rules4.json"
LANG = CANTIX / "lang.json"
LOGO = CANTIX / "logo.png"

_VISION_PROMPT = """Jesteś parserem zamówienia bramy MS Gates. Dostajesz 1–2 obrazki:
- jeden to zrzut „Order Summary" z kalkulatora msgates.co.uk → CZYTAJ z niego konfigurację,
- drugi (opcjonalnie) to zdjęcie gotowej bramy → użyj go do oceny orientacji
  kompozytu (deski poziome czy pionowe) ORAZ wskaż jego indeks (gate_photo_index).
Obrazki są ponumerowane od 0 w kolejności otrzymania (pierwszy = 0, drugi = 1).
Dodatkowo masz PODPIS (dane ręczne + komenda). Zwróć WYŁĄCZNIE JSON, bez ```.

Używaj DOKŁADNIE poniższych napisów (inaczej skrypt się wywali):
- gate_system: napis z pola System (np. "Cantilever Sliding Gate")
- gate_style: jeden z "Vertical Bars","Palisade","Vertical Composite","Horizontal Composite",
  "Composite Infill","Horizontal Panels","Bars & Composite".
  Jeśli zrzut pokazuje "Composite Infill", popatrz na ZDJĘCIE bramy: deski poziome →
  "Horizontal Composite"; pionowe → "Vertical Composite"; brak zdjęcia/nie widać →
  zostaw "Composite Infill" i napisz to w notes.
- width_m, height_m: liczby w metrach (bez stóp/cali)
- top_finish: "Plain Top" | "Spikes" | "Spear Tops"
- operation: "Manual" | "Electric"
- opener_type (gdy Electric): "Standard Opener" | "Premium Opener"
- entry_access: lista z "Keypad","Audio Intercom","Video Intercom"
- exit_access: lista z "Keypad","Induction Loop"
- extra_remotes: liczba ("3x" → 3)
- safety_features: lista z "Additional Photocell Line","Additional Safe Edge"
- colours: napis jak na zrzucie
- installation: true/false ("Installation: Yes" → true)
- fulfilment: "Delivery" | "Collection"; postcode: kod z Delivery Method (gdy Delivery)
- expected_total: liczba z Estimated Total (bez £ i przecinków); jeśli niewidoczna — pomiń
- quote_no: numer oferty z PODPISU (sama liczba)
- customer: nazwa klienta z PODPISU
- delivery_price: cena dostawy £ — odczytaj ze zrzutu jeśli widać, inaczej z PODPISU;
  jeśli nigdzie nie podano — POMIŃ (NIE wpisuj do missing)
- extras: lista obiektów {"name":..,"price":..} z PODPISU (np. furtka), albo []

Zwróć obiekt:
{"quote_input": { ...pola powyżej... },
 "summary_index": 0,        // indeks obrazka ze zrzutem Order Summary (0,1,...)
 "gate_photo_index": null,  // indeks obrazka ze ZDJĘCIEM gotowej bramy; null gdy
                            //   żaden obrazek nie jest zdjęciem bramy (tylko zrzut)
 "want": [...],     // co wygenerować, z PODPISU: "offer" (oferta), "material" (materiałówka),
                    //   "dxf" (rysunek DXF+PDF). Gdy podpis nie precyzuje → ["offer","material","dxf"].
 "notes": "...",    // krótkie uwagi, np. orientacja kompozytu / Typ
 "missing": [...]}  // WYŁĄCZNIE wymagane, których brak: "order_summary" (gdy żaden obrazek
                    //   nie zawiera Order Summary), "quote_no", "customer". delivery_price i
                    //   reszta NIE są wymagane.
Liczby konfiguracji WYŁĄCZNIE ze zrzutu — nic nie zgaduj. Czego nie widać i nie jest
wymagane — po prostu pomiń."""


class _VisionAnalysisError(Exception):
    """Bezpieczny techniczny wynik vision, bez danych użytkownika."""

    def __init__(self, result_class):
        super().__init__(result_class)
        self.result_class = result_class


def _log_vision_result(result, started):
    elapsed = time.monotonic() - started
    log = logger.info if result == "success" else logger.warning
    log("MS Gates vision: result=%s elapsed_seconds=%.3f", result, elapsed)


def _qno(quote_input):
    return f"MSG-{date.today().year}-{quote_input.get('quote_no', '000')}"


@dataclass(frozen=True)
class FinalizeResult:
    status: str
    message: str
    generated_files: tuple[str, ...]
    requested_files_complete: bool
    offer_made: bool
    mail_sent: bool
    warnings: tuple[str, ...]


def _requested_files_complete(want, files):
    names = {f.name for f in files}
    checks = {
        "offer": any(name.endswith("_oferta.pdf") for name in names),
        "material": any(name.endswith("_zestawienie.pdf") or
                        name.endswith("_materialy.txt") for name in names),
        "dxf": any(name.endswith("_rysunek.dxf") for name in names),
    }
    return all(checks[item] for item in want if item in checks)


def _detect_lang(caption):
    """Język dokumentów z podpisu: 'pl' lub 'en'. Brak słowa → domyślny z .env."""
    c = (caption or "").lower()
    if re.search(r"(po\s+polsku|polski|polsku|polska|\bpl\b)", c):
        return "pl"
    if re.search(r"(po\s+angielsku|angielsk|english|\beng\b|\ben\b)", c):
        return "en"
    return config.CANTIX_DEFAULT_LANG if config.CANTIX_DEFAULT_LANG in ("pl", "en") else "en"


def _run(args, cwd):
    return subprocess.run(
        [sys.executable, *[str(a) for a in args]],
        cwd=str(cwd), capture_output=True, text=True, timeout=180,
    )


def _log_subprocess_failure(stage, result):
    """Pełna diagnostyka procesu zostaje w chronionym logu, nigdy w warnings."""
    logger.error(
        "Cantix: błąd subprocessu na etapie %s (returncode=%s)\nstdout:\n%s\nstderr:\n%s",
        stage, result.returncode, result.stdout, result.stderr,
    )


async def build_quote_input(images_b64, caption):
    content = [{"type": "text",
                "text": f"PODPIS (dane ręczne + komenda): {caption or '(brak)'}"}]
    for b64 in images_b64:
        content.append({"type": "image_url",
                        "image_url": {"url": f"data:image/png;base64,{b64}"}})
    started = time.monotonic()
    try:
        resp = await asyncio.wait_for(
            _client.chat.completions.create(
                model=config.VISION_MODEL,
                messages=[
                    {"role": "system", "content": _VISION_PROMPT},
                    {"role": "user", "content": content},
                ],
            ),
            timeout=config.MSGATES_AI_OPERATION_TIMEOUT_SECONDS,
        )
    except asyncio.TimeoutError:
        _log_vision_result("operation_timeout", started)
        raise _VisionAnalysisError("operation_timeout") from None
    except APITimeoutError:
        _log_vision_result("api_timeout", started)
        raise _VisionAnalysisError("api_timeout") from None
    except APIConnectionError:
        _log_vision_result("connection_error", started)
        raise _VisionAnalysisError("connection_error") from None
    except RateLimitError:
        _log_vision_result("rate_limit", started)
        raise _VisionAnalysisError("rate_limit") from None
    except APIStatusError:
        _log_vision_result("api_error", started)
        raise _VisionAnalysisError("api_error") from None
    except Exception:
        _log_vision_result("unexpected_error", started)
        logger.exception("MS Gates vision: nieoczekiwany błąd analizy")
        raise _VisionAnalysisError("unexpected_error") from None

    try:
        raw = (resp.choices[0].message.content or "").strip()
    except Exception:
        _log_vision_result("unexpected_error", started)
        logger.exception("MS Gates vision: nieoczekiwany format odpowiedzi")
        raise _VisionAnalysisError("unexpected_error") from None
    raw = raw.removeprefix("```json").removeprefix("```").removesuffix("```").strip()
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        i, j = raw.find("{"), raw.rfind("}")        # wyłuskaj JSON z ewentualnej prozy
        if i != -1 and j > i:
            try:
                parsed = json.loads(raw[i:j + 1])
            except json.JSONDecodeError:
                _log_vision_result("malformed_output", started)
                raise _VisionAnalysisError("malformed_output") from None
        else:
            _log_vision_result("malformed_output", started)
            raise _VisionAnalysisError("malformed_output") from None
    _log_vision_result("success", started)
    return parsed


def run_pipeline(quote_input, want, jobdir):
    """Synchronicznie (wołane w wątku). Zwraca (pliki, ostrzeżenia, koszty, total_klienta)."""
    jobdir = Path(jobdir)
    quote_input["logo"] = str(LOGO)               # oferta szuka logo po ścieżce
    qpath = jobdir / "quote_input.json"
    qpath.write_text(json.dumps(quote_input, ensure_ascii=False, indent=2), encoding="utf-8")

    files, warnings, costs = [], [], {}
    qno = _qno(quote_input)
    client_total = quote_input.get("expected_total")

    # --- OFERTA ---
    if "offer" in want:
        out = jobdir / f"{qno}_oferta.pdf"
        r = _run([OFFER, "--input", qpath, "--out", out], jobdir)
        text = r.stdout + r.stderr
        mismatch = "MISMATCH" in text or r.returncode == 2
        if mismatch:
            for line in text.splitlines():
                if "MISMATCH" in line:
                    warnings.append(f"OFERTA: {line.strip()}")
                    nums = re.findall(r"£([\d,]+\.\d{2})", line)
                    if (len(nums) == 2 and not quote_input.get("delivery_price")
                            and quote_input.get("fulfilment") == "Delivery"):
                        diff = float(nums[1].replace(",", "")) - float(nums[0].replace(",", ""))
                        if diff > 0:
                            warnings.append(f"Najpewniej brakuje dostawy (~£{diff:,.0f}) — "
                                            f"dopisz w podpisie np. „dostawa {diff:.0f}\".")
            warnings.append("Oferty NIE załączam — rozjazd ceny; popraw odczyt lub dopisz dostawę.")
        elif out.exists():
            files.append(out)
        else:
            _log_subprocess_failure("oferta PDF", r)
            warnings.append("Nie udało się wygenerować oferty PDF.")

    # --- MOSTEK + SILNIK (materiałówka / DXF) ---
    if "material" in want or "dxf" in want:
        mode = "dxf" if "dxf" in want else "material"
        rb = _run([BRIDGE, "--quote", qpath, "--rules", RULES, "--mode", mode,
                   "--lang", quote_input.get("language", "en")], jobdir)
        for line in rb.stdout.splitlines():
            if line.startswith("UWAGA:"):
                warnings.append(f"MOSTEK: {line[6:].strip()}")
        if rb.returncode != 0:
            _log_subprocess_failure("mostek", rb)
            warnings.append("Nie udało się wygenerować mostka.")
            return files, warnings, costs, client_total

        dane = next(iter(sorted(jobdir.glob("Dane_bramy_*.json"))), None)
        if dane:
            args = [ENGINE, "--rules", RULES, "--lang-file", LANG, "--input", dane,
                    "--out", jobdir / "result.json"]
            if "dxf" in want:
                args += ["--dxf", jobdir / f"{qno}_rysunek.dxf"]
            if "material" in want:
                args += ["--report", jobdir / f"{qno}_materialy.txt"]
            re_ = _run(args, jobdir)
            res_path = jobdir / "result.json"
            if res_path.exists():
                res = json.loads(res_path.read_text(encoding="utf-8"))
                costs = res.get("costs", {})
                for w in res.get("warnings", []):
                    warnings.append(f"SILNIK: {w}")
            elif re_.returncode != 0:
                _log_subprocess_failure("silnik", re_)
                warnings.append("Nie udało się wygenerować plików silnika.")

            if "material" in want:
                bom_pdf = jobdir / f"{qno}_zestawienie.pdf"
                made = False
                if res_path.exists():
                    try:                          # result.json → BOM PDF (wg PROMPT_1)
                        sys.path.insert(0, str(CANTIX))
                        from bom_pdf import export_bom_pdf
                        export_bom_pdf(str(res_path), str(bom_pdf))
                        if bom_pdf.exists():
                            files.append(bom_pdf)
                            made = True
                    except Exception:
                        logger.exception("Cantix: błąd generowania BOM PDF")
                        warnings.append(
                            "Nie udało się wygenerować zestawienia materiałów PDF — "
                            "załączam wersję .txt.")
                if not made:                      # fallback: surowy raport tekstowy
                    rep = jobdir / f"{qno}_materialy.txt"
                    if rep.exists():
                        files.append(rep)
            if "dxf" in want:
                dxf = jobdir / f"{qno}_rysunek.dxf"
                if dxf.exists():
                    files.append(dxf)
                    try:                          # DXF → PDF (import leniwy: matplotlib/ezdxf)
                        sys.path.insert(0, str(CANTIX))
                        from pdf_export import export_pdf_from_file
                        pdf = jobdir / f"{qno}_rysunek.pdf"
                        export_pdf_from_file(str(dxf), str(pdf), paper="A3")
                        files.append(pdf)
                    except Exception:
                        logger.exception("Cantix: błąd generowania PDF rysunku")
                        warnings.append("Nie udało się wygenerować PDF rysunku.")
    return files, warnings, costs, client_total


def _gbp(x):
    try:
        return f"£{float(x):,.2f}"
    except (TypeError, ValueError):
        return str(x)


def _email_body(quote_input, costs, warnings, filenames):
    lines = [
        f"Cantix — {_qno(quote_input)}",
        f"Klient: {quote_input.get('customer', '')}",
        f"Brama: {quote_input.get('gate_style', '')} "
        f"{quote_input.get('width_m', '?')}×{quote_input.get('height_m', '?')} m",
        "",
        f"Cena klienta (oferta): {_gbp(quote_input.get('expected_total'))}",
    ]
    if costs:
        lines.append(f"Koszt produkcji (silnik): netto {_gbp(costs.get('final_net'))} "
                     f"/ brutto {_gbp(costs.get('final_gross'))}")
    lines += ["", "Załączniki: " + (", ".join(filenames) or "brak")]
    if warnings:
        lines += ["", "Ostrzeżenia:"] + [f"- {w}" for w in warnings]
    lines += ["", "— wysłane automatycznie z agenta"]
    return "\n".join(lines)


def _summary(quote_input, costs, warnings, files):
    qno = _qno(quote_input)
    out = [f"✅ {qno} — {quote_input.get('customer', '')}",
           f"Brama: {quote_input.get('gate_style', '')} "
           f"{quote_input.get('width_m', '?')}×{quote_input.get('height_m', '?')} m",
           f"Cena klienta: {_gbp(quote_input.get('expected_total'))}"]
    if costs:
        out.append(f"Koszt produkcji: netto {_gbp(costs.get('final_net'))} / "
                   f"brutto {_gbp(costs.get('final_gross'))}")
    out.append("📧 Wysłane na " + config.CANTIX_RECIPIENT + ": " +
               (", ".join(f.name for f in files) or "—"))
    if warnings:
        out.append("\n⚠️ Uwagi:")
        out += [f"• {w}" for w in warnings]
    return "\n".join(out)


async def handle_photo(chat_id, images, caption):
    """Wejście wołane z handlera zdjęć w bot.py. images = lista bajtów (1–2 obrazki)."""
    images_b64 = [base64.b64encode(im).decode() for im in images]
    try:
        parsed = await build_quote_input(images_b64, caption)
    except _VisionAnalysisError:
        return ("Nie udało mi się odczytać Order Summary ze zrzutu. Spróbuj ponownie "
                "albo wyślij wyraźniejszy zrzut, a w podpisie nr oferty i nazwę klienta.")
    except Exception:
        logger.exception("MS Gates vision: nieoczekiwany błąd obsługi wyniku")
        return ("Nie odczytałem Order Summary ze zrzutu "
                "z powodu błędu technicznego. Wyślij wyraźny zrzut Order Summary, "
                "a w podpisie nr oferty i nazwę klienta.")

    quote_input = parsed.get("quote_input") or {}
    quote_input["language"] = _detect_lang(caption)   # PL/EN dla oferty + materiałówki + DXF
    want = parsed.get("want") or ["offer", "material", "dxf"]
    missing = parsed.get("missing") or []
    notes = (parsed.get("notes") or "").strip()
    if "order_summary" in missing:
        return ("Na obrazku nie widzę Order Summary — wyślij zrzut podsumowania z kalkulatora "
                "(może być razem ze zdjęciem bramy), a w podpisie nr oferty i klienta.")
    blocking = [m for m in missing if m in ("quote_no", "customer")]
    if blocking:
        need = {"quote_no": "nr oferty", "customer": "klient"}
        return ("Brakuje danych do oferty: " + ", ".join(need[m] for m in blocking) +
                ". Dopisz je w podpisie i wyślij ponownie.")

    # --- ZDJĘCIE BRAMY NA OFERCIE (wymagane, chyba że podpis mówi „bez zdjęcia") ---
    gate_idx = parsed.get("gate_photo_index")
    if gate_idx is None and len(images) == 2:        # fallback: 2 obrazki → ten nie-summary
        si = parsed.get("summary_index")
        if si in (0, 1):
            gate_idx = 1 - si
    has_photo = isinstance(gate_idx, int) and 0 <= gate_idx < len(images)
    skip_photo = bool(re.search(r"bez\s+zdj|bez\s+foto|no\s+photo", (caption or "").lower()))
    if "offer" in want and not has_photo and not skip_photo:
        return ("Do oferty potrzebne jest zdjęcie bramy. Wyślij je razem ze zrzutem "
                "Order Summary — oba w jednej wiadomości (jako album/dwa zdjęcia naraz). "
                "Jeśli oferta ma wyjść BEZ zdjęcia, dopisz w podpisie „bez zdjęcia\".")

    photo_bytes = images[gate_idx] if has_photo else None
    force = bool(re.search(r"mimo to|wyślij tak|wyslij tak|force", (caption or "").lower()))
    # Zapamiętaj odczyt (+ zdjęcie), by tekstowa poprawka „dostawa 280" nie wymagała zrzutu od nowa.
    try:
        photo_b64 = base64.b64encode(photo_bytes).decode() if photo_bytes else None
        await db.save_last_quote(chat_id, quote_input, want, photo_b64)
    except Exception:
        logger.exception("Nie udało się zapisać bieżącej wyceny ze zdjęcia")
        return ("Nie udało się zapisać bieżącej wyceny. Operacja została przerwana "
                "przed generowaniem dokumentów i wysyłką maila.")
    result = await _finalize(chat_id, quote_input, want, notes=notes,
                             force=force, photo_bytes=photo_bytes)
    return result.message


async def _finalize(chat_id, quote_input, want, notes="", force=False, photo_bytes=None):
    """Generuje dokumenty i albo wysyła mailem, albo (gdy oferta zamówiona, lecz nie powstała)
    WSTRZYMUJE wszystko i prosi o poprawkę. Wspólne dla zdjęcia i tekstowej korekty."""
    working_quote = copy.deepcopy(quote_input)
    jobdir = tempfile.mkdtemp(prefix="cantix_")
    try:
        if photo_bytes:
            ext = ".png" if photo_bytes[:4] == b"\x89PNG" else ".jpg"
            ppath = Path(jobdir) / f"gate_photo{ext}"
            ppath.write_bytes(photo_bytes)
            working_quote["photo"] = str(ppath)
        files, warnings, costs, _ = await asyncio.to_thread(
            run_pipeline, working_quote, want, jobdir)
        if notes:
            warnings.insert(0, f"vision: {notes}")
        generated_files = tuple(f.name for f in files)
        requested_files_complete = _requested_files_complete(want, files)
        offer_made = any(f.name.endswith("_oferta.pdf") for f in files)
        if not files:
            msg = "Nie udało się wygenerować dokumentów."
            if warnings:
                msg += "\n" + "\n".join(f"• {w}" for w in warnings)
            return FinalizeResult(
                status="failed",
                message=msg,
                generated_files=generated_files,
                requested_files_complete=requested_files_complete,
                offer_made=offer_made,
                mail_sent=False,
                warnings=tuple(warnings),
            )

        # ZASADA: oferta zamówiona, a NIE powstała (rozjazd ceny / błąd) → nic nie wysyłaj, zapytaj.
        offer_requested = "offer" in want
        if offer_requested and not offer_made and not force:
            price_mismatch = any("MISMATCH" in w for w in warnings)
            head = "⛔ Wstrzymałem wysyłkę — NIC nie poszło na maila.\n"
            head += ("Powód: cena ze zrzutu nie zgadza się z konfiguratorem.\n"
                     if price_mismatch else "Powód: oferta się nie wygenerowała.\n")
            body = "\n".join(f"• {w}" for w in warnings)
            if price_mismatch:
                tip = ("\n\nCo zrobić: napisz samo „dostawa <kwota>” (np. „dostawa 280”) — "
                       "dołożę ją do TEGO odczytu i wyślę KOMPLET, bez wysyłania zrzutu od nowa. "
                       "Same materiały i rysunki BEZ oferty: napisz „mimo to”.")
            else:
                # Przyczyna nie jest już w treści wiadomości: _log_subprocess_failure
                # trzyma returncode, stdout i stderr wyłącznie w logu usługi.
                tip = ("\n\nCo zrobić: to błąd skryptu oferty, nie cena. Przyczyna "
                       "jest w logu usługi — „journalctl -u agent -n 50”. "
                       "Same materiały i rysunki BEZ oferty: napisz „mimo to”.")
            return FinalizeResult(
                status="held",
                message=head + body + tip,
                generated_files=generated_files,
                requested_files_complete=requested_files_complete,
                offer_made=offer_made,
                mail_sent=False,
                warnings=tuple(warnings),
            )

        subject = f"Cantix {_qno(working_quote)} — {working_quote.get('customer', '')}"
        body = _email_body(working_quote, costs, warnings, [f.name for f in files])
        try:
            await asyncio.to_thread(mailer.send_email, config.CANTIX_RECIPIENT,
                                    subject, body, files)
        except Exception:
            logger.exception("Cantix: błąd wysyłki wygenerowanych dokumentów e-mail")
            message = ("Dokumenty zostały wygenerowane, ale nie udało się wysłać "
                       "wiadomości e-mail.")
            return FinalizeResult(
                status="mail_failed",
                message=message,
                generated_files=generated_files,
                requested_files_complete=requested_files_complete,
                offer_made=offer_made,
                mail_sent=False,
                warnings=tuple(warnings),
            )
        return FinalizeResult(
            status="sent",
            message=_summary(working_quote, costs, warnings, files),
            generated_files=generated_files,
            requested_files_complete=requested_files_complete,
            offer_made=offer_made,
            mail_sent=True,
            warnings=tuple(warnings),
        )
    finally:
        shutil.rmtree(jobdir, ignore_errors=True)


async def fix_quote(ctx, delivery_price=None, arrival_post=None, top_finish=None,
                    operation=None, language=None, metal_infill_profile=None,
                    force=False):
    """Poprawia OSTATNIĄ wycenę (z pamięci) i generuje ponownie — bez wysyłania zrzutu od nowa.
    Wywoływane tekstem, np. „dostawa 280", „najazdowy double", „mimo to"."""
    chat_id = ctx["chat_id"]
    last = await db.get_last_quote(chat_id)
    if not last:
        return ("Nie mam zapisanej poprzedniej wyceny do poprawienia. Wyślij zrzut Order "
                "Summary (i zdjęcie bramy) — wtedy zapamiętam odczyt i kolejne poprawki "
                "zrobisz już samym tekstem, np. „dostawa 280”.")
    if arrival_post is not None and arrival_post not in ("single", "double", "none"):
        return (f"Nieprawidłowa wartość arrival_post='{arrival_post}'. Dozwolone wartości: "
                "single, double, none (bez słupów / sama brama). Dokumenty nie zostały "
                "wygenerowane ani wysłane.")
    qi = last["quote_input"]
    want = last["want"]
    expected_version = last["version"]
    changed = []
    if delivery_price is not None:
        new_delivery = float(delivery_price)
        try:
            old_delivery = float(qi.get("delivery_price"))
        except (TypeError, ValueError):
            old_delivery = None
        if old_delivery != new_delivery or qi.get("fulfilment") != "Delivery":
            qi["delivery_price"] = new_delivery
            qi["fulfilment"] = "Delivery"
            changed.append(f"dostawa £{new_delivery:,.0f}")
    if arrival_post is not None and qi.get("arrival_post") != arrival_post:
        qi["arrival_post"] = arrival_post
        changed.append("słupy: brak — sama brama" if arrival_post == "none"
                       else f"słup najazdowy {arrival_post}")
    if metal_infill_profile is not None:
        new_profile = str(metal_infill_profile).strip()
        if new_profile and qi.get("metal_infill_profile") != new_profile:
            qi["metal_infill_profile"] = new_profile
            changed.append(f"profil wypełnienia: {new_profile}")
    if top_finish and qi.get("top_finish") != top_finish:
        qi["top_finish"] = top_finish
        changed.append(f"góra: {top_finish}")
    if operation and qi.get("operation") != operation:
        qi["operation"] = operation
        changed.append(f"napęd: {operation}")
    if language in ("pl", "en") and qi.get("language") != language:
        qi["language"] = language
        changed.append(f"język: {language}")
    if not changed and not force:
        return ("Podane wartości są już ustawione. Dokumenty nie zostały ponownie "
                "wygenerowane i mail nie został wysłany.")
    photo_bytes = base64.b64decode(last["photo"]) if last.get("photo") else None
    # Zapis CAS chroni przed nadpisaniem nowszego pełnego snapshotu lub korekty.
    try:
        saved = await db.save_last_quote_cas(
            chat_id, qi, want, last.get("photo"), expected_version)
    except Exception:
        logger.exception("Nie udało się zapisać bieżącej korekty wyceny")
        return ("Nie udało się zapisać bieżącej wyceny. Operacja została przerwana "
                "przed generowaniem dokumentów i wysyłką maila.")
    if not saved:
        return ("Wycena została w międzyczasie zmieniona. Nie zastosowałem tej korekty — "
                "ponów polecenie na aktualnej wycenie. Dokumenty nie zostały wygenerowane "
                "i mail nie został wysłany.")
    prefix = ("Poprawiam ostatnią wycenę (" + ", ".join(changed) + ").\n"
              if changed else "Generuję ponownie ostatnią wycenę.\n")
    result = await _finalize(chat_id, qi, want, force=bool(force), photo_bytes=photo_bytes)
    return prefix + result.message


register(Tool(
    "fix_quote",
    "Popraw OSTATNIĄ wycenę bramy (Cantix) z pamięci i wygeneruj ponownie — BEZ proszenia o "
    "ponowny zrzut. Używaj, gdy użytkownik pisze TEKSTEM poprawkę po wcześniejszej wycenie: "
    "„dostawa 280” (delivery_price=280), „najazdowy double” (arrival_post='double'), "
    "„bez słupów”, „sama brama” lub „no posts” (arrival_post='none'), "
    "„profil wypełnienia SHS 40x40x2.5” "
    "(metal_infill_profile='SHS 40x40x2.5'), "
    "„góra spikes” (top_finish='Spikes'), „na elektryczną” (operation='Electric'), "
    "albo „mimo to” / „wyślij tak” (force=true — wyślij materiały/rysunki bez oferty). "
    "language przekazuj WYŁĄCZNIE na wyraźną prośbę o zmianę języka dokumentu; język "
    "wiadomości użytkownika nie jest taką prośbą. "
    "Jeśli nie ma zapisanej wyceny, narzędzie samo poprosi o zrzut.",
    {"type": "object", "properties": {
        "delivery_price": {"type": "number", "description": "Kwota dostawy, np. 280"},
        "arrival_post": {"type": "string", "enum": ["single", "double", "none"],
                         "description": "none = bez słupów / sama brama"},
        "metal_infill_profile": {
            "type": "string", "minLength": 1,
            "description": "Profil metalowego wypełnienia Typu 1, np. SHS 40x40x2.5"},
        "top_finish": {"type": "string", "description": "np. 'Plain Top', 'Spikes', 'Spear Tops'"},
        "operation": {"type": "string", "enum": ["Manual", "Electric"]},
        "language": {"type": "string", "enum": ["pl", "en"],
                     "description": "Tylko przy wyraźnej prośbie o zmianę języka dokumentu; nie wyprowadzaj z języka wiadomości"},
        "force": {"type": "boolean", "description": "true = wyślij mimo braku oferty"}},
        "required": []},
    fix_quote,
))


# ============================================================================
#  Zlecenia ze strony WWW (CANTIX_ORDER) — pomija vision, dane są gotowe.
#  Strona MS Gates wysyła na Telegram wiadomość tekstową:
#      CANTIX_ORDER GT-2026-00215
#      {"quote_no":"00215","gate_style":"...","gate_photo_url":"https://...", ...}
#  handle_web_order() jest wołane z bot.py PRZED routerem GPT.
# ============================================================================

# Co generujemy dla zlecenia ze strony (jak przy zdjęciu: komplet).
_WEB_ORDER_WANT = ["offer", "material", "dxf"]


def _parse_web_order(text):
    """Wyłuskuje quote_input z wiadomości 'CANTIX_ORDER <id>\\n<JSON>'.
    Zwraca (quote_input: dict, order_id: str | None) albo (None, None) gdy zła forma."""
    if not text:
        return None, None
    # Pierwsza linia: nagłówek "CANTIX_ORDER GT-2026-00215"
    lines = text.split("\n", 1)
    header = lines[0].strip()
    order_id = header.replace("CANTIX_ORDER", "").strip() or None
    if order_id == "?":
        order_id = None
    if len(lines) < 2:
        return None, None
    raw = lines[1].strip()
    raw = raw.removeprefix("```json").removeprefix("```").removesuffix("```").strip()
    try:
        qi = json.loads(raw)
    except json.JSONDecodeError:
        i, j = raw.find("{"), raw.rfind("}")
        if i != -1 and j > i:
            try:
                qi = json.loads(raw[i:j + 1])
            except json.JSONDecodeError:
                return None, None
        else:
            return None, None
    return (qi if isinstance(qi, dict) else None), order_id


def _shrink_image(data, max_w=1200, quality=85):
    """Zmniejsza zdjęcie do max_w px szerokości i konwertuje na JPEG (kompresja).
    Zdjęcia ze strony to .webp ~4 MB — bez tego oferta PDF przekracza limit
    maila Gmaila (25 MB). Gdy cokolwiek pójdzie nie tak — zwraca oryginał."""
    try:
        im = _PILImage.open(io.BytesIO(data))
        if im.mode not in ("RGB", "L"):
            im = im.convert("RGB")
        if im.width > max_w:
            new_h = int(im.height * max_w / im.width)
            im = im.resize((max_w, new_h), _PILImage.LANCZOS)
        buf = io.BytesIO()
        im.save(buf, format="JPEG", quality=quality, optimize=True)
        return buf.getvalue()
    except Exception:
        return data


# --- Pobieranie zdjęcia bramy: twarde granice (SSRF, P0-04) -------------------
# gate_photo_url przychodzi z JSON-a przysłanego przez stronę WWW, więc jest
# wejściem NIEZAUFANYM. Do 17.08 było tu gołe urlopen(url): przechodził
# file:///home/user/agent/.env, 127.0.0.1, 169.254.169.254 (metadane VPS),
# a r.read() bez argumentu wciągał do pamięci odpowiedź dowolnego rozmiaru.

# 8 MiB. Zdjęcia ze strony to .webp ~4 MB (patrz docstring _shrink_image), więc
# to dwukrotny zapas na realny materiał. Wyżej i tak nie ma sensu: gotowa oferta
# leci mailem, a Gmail tnie przesyłkę na 25 MB.
_PHOTO_MAX_BYTES = 8 * 1024 * 1024
_PHOTO_SOCKET_TIMEOUT_S = 10    # pojedyncza operacja na gnieździe
_PHOTO_TOTAL_TIMEOUT_S = 30     # CAŁOŚĆ pobierania — sam timeout gniazda nie chroni
                                # przed powolnym strumieniem, który resetuje go co odczyt
_PHOTO_CHUNK = 64 * 1024


class _BezPrzekierowan(urllib.request.HTTPRedirectHandler):
    """Przekierowanie = odmowa.

    Wybrane świadomie zamiast walidowania każdego kolejnego skoku: strona podaje
    URL zdjęcia wprost, więc 3xx nie jest tu normalnym przypadkiem, a odpowiedź
    302 na 169.254.169.254 omija każdą allowlistę sprawdzaną tylko na wejściu.
    Zwrócenie None sprawia, że urllib podnosi HTTPError zamiast iść dalej."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


_PHOTO_OPENER = urllib.request.build_opener(_BezPrzekierowan)


def _host_do_logu(host):
    """Host do logu: wyłącznie znaki nazwy domenowej, skrócone.

    Host bierze się z niezaufanego URL-a, więc nie wpuszczamy go do journalctl
    dosłownie (znaki sterujące, podszywanie się pod inne linie logu). Sam URL
    nie trafia do logu nigdy — zgodnie z redakcją z 4b26eb1."""
    return re.sub(r"[^a-z0-9.\-]", "?", (host or "").lower())[:60] or "(brak)"


def _host_dozwolony(host):
    """Czy host jest na allowliście z config.MSGATES_PHOTO_HOSTS (z subdomenami)."""
    h = (host or "").strip().lower().rstrip(".")
    for dozwolony in config.MSGATES_PHOTO_HOSTS:
        d = (dozwolony or "").strip().lower().rstrip(".")
        if d and (h == d or h.endswith("." + d)):
            return True
    return False


def _adres_publiczny(adres):
    """Czy adres IP należy do internetu publicznego.

    Odrzuca loopback, sieci prywatne, link-local (w tym 169.254.169.254 —
    metadane chmury), multicast, zarezerwowane i nieokreślone, dla IPv4 i IPv6
    (::1, fc00::/7). Adresy IPv4 opakowane w IPv6 (::ffff:127.0.0.1) rozpakowujemy,
    bo inaczej przeszłyby jako 'zwykły IPv6'."""
    try:
        ip = ipaddress.ip_address(adres)
    except ValueError:
        return False
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        ip = ip.ipv4_mapped
    return not (ip.is_loopback or ip.is_private or ip.is_link_local
                or ip.is_multicast or ip.is_reserved or ip.is_unspecified)


def _fetch_photo_from_url(url):
    """Pobiera zdjęcie bramy z URL ze strony. Zwraca bajty albo None.

    None nie blokuje zlecenia — handle_web_order dopisuje ostrzeżenie i generuje
    ofertę bez zdjęcia, tak jak dotąd. Każda odmowa loguje SAM POWÓD: bez URL-a
    i bez treści odpowiedzi."""
    if not url:
        return None

    try:
        czesci = urllib.parse.urlsplit(str(url))
    except Exception:
        logger.warning("Zdjęcie: odmowa — URL nie do sparsowania")
        return None

    schemat = (czesci.scheme or "").lower()
    if schemat != "https":
        logger.warning("Zdjęcie: odmowa — schemat %r (dozwolony wyłącznie https)",
                       schemat[:12])
        return None

    try:
        host, port = czesci.hostname, czesci.port
    except ValueError:
        logger.warning("Zdjęcie: odmowa — niepoprawny host lub port w URL")
        return None
    if not host:
        logger.warning("Zdjęcie: odmowa — URL bez hosta")
        return None
    if port not in (None, 443):
        logger.warning("Zdjęcie: odmowa — port %s (dozwolony wyłącznie 443)", port)
        return None
    if not _host_dozwolony(host):
        logger.warning("Zdjęcie: odmowa — host %s spoza allowlisty %s",
                       _host_do_logu(host), list(config.MSGATES_PHOTO_HOSTS))
        return None

    # Nazwa z allowlisty NIE wystarczy: właściciel domeny (albo ktoś, kto przejął
    # jej DNS) może wskazać nią 127.0.0.1 czy 169.254.169.254. Sprawdzamy KAŻDY
    # adres zwrócony przez getaddrinfo — jeden zły i odmawiamy.
    try:
        adresy = socket.getaddrinfo(host, port or 443, proto=socket.IPPROTO_TCP)
    except OSError:
        logger.warning("Zdjęcie: odmowa — nie rozwiązano nazwy %s", _host_do_logu(host))
        return None
    if not adresy:
        logger.warning("Zdjęcie: odmowa — nazwa %s bez adresów", _host_do_logu(host))
        return None
    for wpis in adresy:
        if not _adres_publiczny(wpis[4][0]):
            logger.warning("Zdjęcie: odmowa — %s wskazuje adres spoza internetu "
                           "publicznego (loopback/prywatny/link-local)",
                           _host_do_logu(host))
            return None

    koniec = time.monotonic() + _PHOTO_TOTAL_TIMEOUT_S
    req = urllib.request.Request(czesci.geturl(),
                                 headers={"User-Agent": "MSGates-Agent/1.0"})
    try:
        with _PHOTO_OPENER.open(req, timeout=_PHOTO_SOCKET_TIMEOUT_S) as r:
            if r.status != 200:
                logger.warning("Zdjęcie: odmowa — odpowiedź HTTP %s", r.status)
                return None
            typ = (r.headers.get("Content-Type") or "").split(";")[0].strip().lower()
            if not typ.startswith("image/"):
                logger.warning("Zdjęcie: odmowa — Content-Type %r to nie obraz", typ[:40])
                return None
            deklarowany = r.headers.get("Content-Length") or ""
            if deklarowany.isdigit() and int(deklarowany) > _PHOTO_MAX_BYTES:
                logger.warning("Zdjęcie: odmowa — deklarowane %s B ponad limit %s B",
                               deklarowany, _PHOTO_MAX_BYTES)
                return None
            # Strumieniowo: Content-Length bywa skłamany albo go nie ma, więc
            # o limicie decyduje to, co faktycznie wpadło.
            kawalki, razem = [], 0
            while True:
                if time.monotonic() > koniec:
                    logger.warning("Zdjęcie: odmowa — przekroczony całkowity czas "
                                   "pobierania (%s s)", _PHOTO_TOTAL_TIMEOUT_S)
                    return None
                kawalek = r.read(_PHOTO_CHUNK)
                if not kawalek:
                    break
                razem += len(kawalek)
                if razem > _PHOTO_MAX_BYTES:
                    logger.warning("Zdjęcie: odmowa — przerwane po przekroczeniu "
                                   "limitu %s B", _PHOTO_MAX_BYTES)
                    return None
                kawalki.append(kawalek)
            data = b"".join(kawalki)
    except urllib.error.HTTPError as e:
        if 300 <= e.code < 400:
            logger.warning("Zdjęcie: odmowa — przekierowanie HTTP %s (nie śledzimy)",
                           e.code)
        else:
            logger.warning("Zdjęcie: odmowa — odpowiedź HTTP %s", e.code)
        return None
    except Exception as e:
        # Sam TYP wyjątku: komunikaty urllib potrafią nieść w sobie pełny URL.
        logger.warning("Zdjęcie: odmowa — błąd pobierania (%s)", type(e).__name__)
        return None

    if not data:
        logger.warning("Zdjęcie: odmowa — pusta odpowiedź")
        return None
    # Druga warstwa: Content-Type deklaruje serwer, więc nie ufamy mu na słowo.
    # Sprawdzamy tutaj, a nie w _shrink_image — tamta funkcja przy błędzie zwraca
    # ORYGINAŁ, więc sama z siebie niczego nie odrzuca.
    try:
        _PILImage.open(io.BytesIO(data)).verify()
    except Exception:
        logger.warning("Zdjęcie: odmowa — treść nie jest obrazem czytelnym dla Pillow")
        return None

    logger.info("Zdjęcie: pobrane z hosta %s, %s B", _host_do_logu(host), razem)
    return _shrink_image(data)


async def handle_web_order(chat_id, text):
    """Wejście dla zlecenia ze strony WWW (wiadomość 'CANTIX_ORDER ...').
    Wołane z bot.py PRZED routerem GPT. Pomija vision — dane są gotowe.

    Zwraca tekst do odesłania na Telegram."""
    quote_input, order_id = _parse_web_order(text)
    if quote_input is None:
        return ("Otrzymałem zlecenie ze strony, ale nie udało się odczytać danych "
                "(zły JSON). Sprawdź, co wysyła send-to-agent.php.")

    # Język domyślny dla zleceń ze strony (jak w reszcie systemu): z .env albo 'en'.
    quote_input.setdefault("language", getattr(config, "CANTIX_DEFAULT_LANG", "en"))

    # Zdjęcie bramy: pobierz z URL, jeśli podany (mesh → brak URL → photo_bytes None).
    photo_url = quote_input.pop("gate_photo_url", None)  # pop: to nie jest pole silnika
    photo_bytes = await asyncio.to_thread(_fetch_photo_from_url, photo_url) if photo_url else None

    # Zapamiętaj odczyt (+ zdjęcie), by tekstowa poprawka „dostawa 280" działała też
    # dla zleceń ze strony — tak samo jak po wysłaniu zrzutu.
    try:
        photo_b64 = base64.b64encode(photo_bytes).decode() if photo_bytes else None
        await db.save_last_quote(chat_id, quote_input, _WEB_ORDER_WANT, photo_b64)
    except Exception:
        logger.exception("Nie udało się zapisać bieżącej wyceny ze strony WWW")
        return ("Nie udało się zapisać bieżącej wyceny. Operacja została przerwana "
                "przed generowaniem dokumentów i wysyłką maila.")

    head = f"📥 Zlecenie ze strony: {order_id or '?'}"
    if photo_url and not photo_bytes:
        head += "\n⚠️ Nie udało się pobrać zdjęcia bramy z URL — generuję, w razie potrzeby dopytam."
    result = await _finalize(chat_id, quote_input, _WEB_ORDER_WANT,
                             force=False, photo_bytes=photo_bytes)
    res = result.message
    # Zapis klienta + zamówienia do bazy — TYLKO gdy oferta w pełni się udała
    # i kompletny zestaw zamówionych dokumentów został wysłany.
    if result.status == "sent" and result.requested_files_complete:
        try:
            zapis = await db.add_or_get_client_and_order(
                imie=quote_input.get("customer"),
                email=quote_input.get("customer_email"),
                quote_no=_qno(quote_input),
                gate_config=json.dumps(quote_input, ensure_ascii=False),
                kwota=quote_input.get("expected_total"),
                waluta="GBP",
                zrodlo="konfigurator",
                source_order_id=order_id,
            )
            if zapis.get("client_id"):
                await db.update_client(
                    zapis["client_id"],
                    telefon=quote_input.get("customer_phone"),
                    postcode=quote_input.get("postcode"),
                )
                nowy = "nowy klient" if zapis.get("nowy_klient") else "znany klient"
                res += ("\n\n📇 Baza klientów: " + str(quote_input.get("customer", "")) + " "
                        "(" + nowy + ") — zamówienie #" + str(zapis.get("order_seq")))
        except Exception:
            logger.exception("Cantix WWW: błąd zapisu klienta i zamówienia")
            res += ("\n\n⚠️ Dokumenty zostały przygotowane i wysłane, ale nie udało się "
                    "zapisać danych zamówienia.")

    return head + "\n" + res
