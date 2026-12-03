#!/usr/bin/env python3
"""
GoldDrop Voucher Checker + Manual OTP Autoclaim Bot
- Fixed for Railway deploy & updated cfsolve engine:
  * Auto-fallback when full "cloudflare-challenge" / "cfChlOut" triggers (retries without --blank-page & supports cf_clearance cookie extraction)
  * Railway-safe default concurrency (env-configurable, default 2) & higher solve timeout (80s) to prevent interaction POST failures
  * Fresh build/cache isolation & token age management
  * Exact 12-char alphanumeric voucher code filter + Smart UPI & manual OTP claim
"""
import os
import re
import sys
import time
import queue
import shutil
import subprocess
import tempfile
import threading
import html
import json
import random
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor, as_completed

import curl_cffi
from curl_cffi import requests as curl_requests
import telebot
from telebot import types

# ═══════════════════════════════ CONFIG ═══════════════════════════════
BASE = "https://www.golddropwins.com"
SITE_KEY = "0x4AAAAAAFZEPtnpaQiiYVv4"
IMPERSONATE = "chrome124"

CFSOLVE_BIN = os.environ.get("CFSOLVE_BIN", "cfsolve").strip()
CFSOLVE_FINGERPRINT = os.environ.get(
    "CFSOLVE_FINGERPRINT",
    "/home/ubuntu/cfsolve/profiles/safari-26-ios.json",
).strip()
CFSOLVE_EXTRA_ARGS = os.environ.get("CFSOLVE_EXTRA_ARGS", "").strip()
# Set CFSOLVE_USE_BLANK_PAGE=0 if golddropwins always serves full cloudflare-challenge on Railway IP
CFSOLVE_USE_BLANK_PAGE = os.environ.get("CFSOLVE_USE_BLANK_PAGE", "auto").strip().lower()

TELEGRAM_TOKEN = os.environ.get(
    "TELEGRAM_TOKEN",
    "9210914281:AAFGCc9tu1SShpTP2iLaY1H0QxKdQpv6dRg",
).strip()
ADMIN_IDS = {7887708444}
MAX_USER_UPIS = 10

# ═══════════════════════════════ RAILWAY-SAFE SPEED & WORKER CONFIG ═══════════════════════════════
# Default 2 on Railway to avoid CPU jitter during interaction POST; override via env if on 8GB VPS
PARALLEL_COUPONS = int(os.environ.get("PARALLEL_COUPONS", "3"))
CFSOLVE_CONCURRENCY = int(os.environ.get("CFSOLVE_CONCURRENCY", "2"))
PRESOLVE_POOL_SIZE = int(os.environ.get("PRESOLVE_POOL_SIZE", "3"))
TOKEN_MAX_AGE = 140
CHECK_TIMEOUT = 25
TURNSTILE_TIMEOUT = int(os.environ.get("TURNSTILE_TIMEOUT", "85"))
TURNSTILE_RETRIES = 2
MOBILE_COOLDOWN_SECS = 180
MOBILE_FAIL_THRESHOLD = 5
FORWARD_DEBOUNCE_SECS = 1.2

# ═══════════════════════════════ FILES & STATE ═══════════════════════════════
ALL_VALID_FILE = "all_valid_codes.txt"
USER_DATA_DIR = Path("user_data")
USER_DATA_DIR.mkdir(exist_ok=True)

MOBILES_FILE = "mobiles.txt"
NAMES_FILE = "names.txt"

DEFAULT_MOBILES = [
    "9887395836", "9876543210", "9876543211", "9876543212", "9876543213",
    "9876543214", "9876543215", "9876543216", "9876543217", "9876543218",
]
DEFAULT_NAMES = [
    "Rahul Kumar", "Amit Sharma", "Priya Patel", "Rohan Singh", "Neha Verma",
    "Vikram Reddy", "Sneha Iyer", "Arjun Nair", "Divya Gupta", "Karan Mehta",
]

CFSOLVE_SEM = threading.Semaphore(CFSOLVE_CONCURRENCY)
orchestrator_pool = ThreadPoolExecutor(max_workers=6)
check_worker_pool = ThreadPoolExecutor(max_workers=PARALLEL_COUPONS)

STATE_LOCK = threading.Lock()
file_lock = threading.Lock()

user_sessions = {}
stop_bulk_users = set()
mobile_stats = {}
all_valid_set = set()

_pending_batches = {}
_pending_lock = threading.Lock()

# Pre-solved /login bundles: {"token": str, "cf_clearance": str|None, "user_agent": str|None}
_login_token_q = queue.Queue(maxsize=PRESOLVE_POOL_SIZE)
_active_check_batches = 0
_active_batches_lock = threading.Lock()


def _user_dir(uid: int) -> Path:
    d = USER_DATA_DIR / str(uid)
    d.mkdir(parents=True, exist_ok=True)
    return d


def _user_upi_file(uid: int) -> Path:
    return _user_dir(uid) / "upis.json"


def _user_valid_file(uid: int) -> Path:
    return _user_dir(uid) / "valid.txt"


def get_user_valid_codes(uid: int) -> list[str]:
    p = _user_valid_file(uid)
    if not p.exists():
        return []
    try:
        out = []
        seen = set()
        for ln in p.read_text(encoding="utf-8", errors="ignore").splitlines():
            c = ln.strip().upper()
            if c and c not in seen:
                seen.add(c)
                out.append(c)
        return out
    except Exception:
        return []


def get_user_upis(uid: int) -> list[str]:
    p = _user_upi_file(uid)
    if not p.exists():
        return []
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
        if isinstance(data, list):
            return [str(x).strip() for x in data if str(x).strip()][:MAX_USER_UPIS]
    except Exception:
        pass
    return []


def save_user_upis(uid: int, upis: list[str], append_existing: bool = False):
    with file_lock:
        clean = []
        seen = set()
        if append_existing:
            p = _user_upi_file(uid)
            if p.exists():
                try:
                    existing = json.loads(p.read_text(encoding="utf-8"))
                    if isinstance(existing, list):
                        for u in existing:
                            u_clean = str(u).strip()
                            if u_clean and u_clean.lower() not in seen:
                                seen.add(u_clean.lower())
                                clean.append(u_clean)
                except Exception:
                    pass
        for u in upis:
            u_clean = u.strip()
            if u_clean and u_clean.lower() not in seen:
                seen.add(u_clean.lower())
                clean.append(u_clean)
            if len(clean) >= MAX_USER_UPIS:
                break
        _user_upi_file(uid).write_text(
            json.dumps(clean[:MAX_USER_UPIS], indent=2, ensure_ascii=False),
            encoding="utf-8",
        )


def remove_user_upi(uid: int, upi_to_remove: str):
    target = upi_to_remove.strip().lower()
    cur = get_user_upis(uid)
    updated = [u for u in cur if u.strip().lower() != target]
    save_user_upis(uid, updated, append_existing=False)


def is_valid_upi_format(upi: str) -> bool:
    return bool(re.fullmatch(r"[A-Za-z0-9._-]{2,64}@[A-Za-z0-9.-]{2,64}", upi.strip()))


def record_valid_code(uid: int, voucher: str):
    code = (voucher or "").strip().upper()
    if not code:
        return
    with file_lock:
        u_file = _user_valid_file(uid)
        existing_u = set()
        if u_file.exists():
            existing_u = {
                ln.strip().upper()
                for ln in u_file.read_text(encoding="utf-8", errors="ignore").splitlines()
                if ln.strip()
            }
        if code not in existing_u:
            with open(u_file, "a", encoding="utf-8") as f:
                f.write(f"{code}\n")

        g_file = Path(ALL_VALID_FILE)
        existing_g = set()
        if g_file.exists():
            existing_g = {
                ln.strip().upper()
                for ln in g_file.read_text(encoding="utf-8", errors="ignore").splitlines()
                if ln.strip()
            }
        if code not in existing_g:
            with open(g_file, "a", encoding="utf-8") as f:
                f.write(f"{code}\n")
        all_valid_set.update(existing_g)
        all_valid_set.add(code)


def get_all_valid_codes_list() -> list[str]:
    with file_lock:
        codes = []
        seen = set()
        g_file = Path(ALL_VALID_FILE)
        if g_file.exists():
            for ln in g_file.read_text(encoding="utf-8", errors="ignore").splitlines():
                c = ln.strip().upper()
                if c and c not in seen:
                    seen.add(c)
                    codes.append(c)
        for p in USER_DATA_DIR.glob("*/valid.txt"):
            for ln in p.read_text(encoding="utf-8", errors="ignore").splitlines():
                c = ln.strip().upper()
                if c and c not in seen:
                    seen.add(c)
                    codes.append(c)
        return codes


def load_mobile_pool() -> list[str]:
    if Path(MOBILES_FILE).exists():
        pool = [
            ln.strip()
            for ln in Path(MOBILES_FILE).read_text(encoding="utf-8", errors="ignore").splitlines()
            if re.fullmatch(r"[6-9]\d{9}", ln.strip())
        ]
        if pool:
            return pool
    return list(DEFAULT_MOBILES)


def load_name_pool() -> list[str]:
    if Path(NAMES_FILE).exists():
        pool = [
            ln.strip()
            for ln in Path(NAMES_FILE).read_text(encoding="utf-8", errors="ignore").splitlines()
            if ln.strip()
        ]
        if pool:
            return pool
    return list(DEFAULT_NAMES)


MOBILES_POOL = load_mobile_pool()
NAMES_POOL = load_name_pool()

# ═══════════════════════════════ CFSOLVE TURNSTILE + CLEARANCE SOLVER ═══════════════════════════════
_CFSOLVE_HELP_CACHE = None
# Adaptive flag: if full cloudflare-challenge is detected on this IP, skip --blank-page automatically
_FULL_CHALLENGE_DETECTED = (CFSOLVE_USE_BLANK_PAGE in ("0", "false", "no"))
_MODE_LOCK = threading.Lock()


def _resolve_cfsolve_bin():
    candidates = [
        CFSOLVE_BIN,
        "/usr/local/bin/cfsolve",
        "/app/cfsolve",
        "/home/ubuntu/cfsolve/target/release/challenge",
        "/home/ubuntu/cfsolve/target/release/cfsolve",
        "cfsolve",
    ]
    for c in candidates:
        if not c:
            continue
        if os.path.isabs(c) and os.path.exists(c) and os.access(c, os.X_OK):
            return c
        found = shutil.which(c)
        if found:
            return found
    return None


def _get_cfsolve_help(bin_path: str) -> str:
    global _CFSOLVE_HELP_CACHE
    if _CFSOLVE_HELP_CACHE is not None:
        return _CFSOLVE_HELP_CACHE
    try:
        r = subprocess.run([bin_path, "--help"], capture_output=True, text=True, timeout=5)
        _CFSOLVE_HELP_CACHE = (r.stdout or "") + "\n" + (r.stderr or "")
    except Exception:
        _CFSOLVE_HELP_CACHE = ""
    return _CFSOLVE_HELP_CACHE


def _parse_cfsolve_output(stdout_text: str, work_dir: str) -> dict | None:
    """Extracts Turnstile token and any cf_clearance / user-agent produced by cfsolve."""
    token = None
    cf_clearance = None
    user_agent = None

    if stdout_text:
        for ln in reversed(stdout_text.splitlines()):
            s = ln.strip()
            if s.startswith("{") and s.endswith("}"):
                try:
                    obj = json.loads(s)
                    tok = obj.get("token") or obj.get("cf_turnstile_response") or obj.get("response")
                    if isinstance(tok, str) and len(tok) > 20:
                        token = tok.strip()
                    clr = obj.get("cf_clearance") or obj.get("clearance")
                    if isinstance(clr, str) and clr.strip():
                        cf_clearance = clr.strip()
                    ua = obj.get("user_agent") or obj.get("ua")
                    if isinstance(ua, str) and ua.strip():
                        user_agent = ua.strip()
                    if token:
                        break
                except Exception:
                    pass

        if not token:
            lines = [ln.strip() for ln in stdout_text.splitlines() if ln.strip()]
            for ln in reversed(lines):
                if ln.startswith(("[", "Warning:", "Error:", "Fetched ", "Merged ", "Built ", "Session", "Challenge")):
                    continue
                m_clr = re.search(r"cf_clearance\s*[:=]\s*([A-Za-z0-9._-]+)", ln)
                if m_clr:
                    cf_clearance = m_clr.group(1)
                m_tok = re.search(r"(?:token|response)\s*[:=]\s*([A-Za-z0-9._-]{30,})", ln, re.I)
                if m_tok:
                    token = m_tok.group(1)
                    break
                if len(ln) > 30 and " " not in ln and not ln.startswith("{"):
                    token = ln
                    break

    # Also check if cfsolve saved cookies/clearance inside work_dir
    try:
        for f in Path(work_dir).glob("*.json"):
            data = json.loads(f.read_text(encoding="utf-8", errors="ignore"))
            if isinstance(data, dict):
                if not token and isinstance(data.get("token"), str) and len(data["token"]) > 20:
                    token = data["token"].strip()
                if not cf_clearance and isinstance(data.get("cf_clearance"), str):
                    cf_clearance = data["cf_clearance"].strip()
                cookies = data.get("cookies")
                if not cf_clearance and isinstance(cookies, dict) and cookies.get("cf_clearance"):
                    cf_clearance = str(cookies["cf_clearance"]).strip()
    except Exception:
        pass

    if not token:
        return None
    return {"token": token, "cf_clearance": cf_clearance, "user_agent": user_agent}


def _run_cfsolve_once(bin_path: str, url: str, sitekey: str, use_blank_page: bool, timeout: int) -> tuple[dict | None, str]:
    work_dir = tempfile.mkdtemp(prefix="cfsolve-")
    cwd_dir = None
    has_fp = bool(CFSOLVE_FINGERPRINT and os.path.exists(CFSOLVE_FINGERPRINT))
    if has_fp:
        fp_path = Path(CFSOLVE_FINGERPRINT).resolve()
        cwd_dir = str(fp_path.parent.parent) if fp_path.parent.name == "profiles" else str(fp_path.parent)

    help_txt = _get_cfsolve_help(bin_path)

    try:
        cmd = [bin_path, "--page", url, work_dir, "--solve"]
        if has_fp:
            cmd.extend(["--fingerprint", CFSOLVE_FINGERPRINT])
        if sitekey:
            cmd.extend(["--sitekey", sitekey])
            if use_blank_page and "--blank-page" in help_txt:
                cmd.append("--blank-page")
        if "--no-cache" in help_txt:
            cmd.append("--no-cache")
        if CFSOLVE_EXTRA_ARGS:
            cmd.extend(CFSOLVE_EXTRA_ARGS.split())

        r = subprocess.run(
            cmd,
            cwd=cwd_dir,
            capture_output=True,
            text=True,
            timeout=timeout,
        )
        combined_err = (r.stderr or "") + "\n" + (r.stdout or "")
        if r.returncode != 0:
            return None, combined_err[-350:]

        parsed = _parse_cfsolve_output(r.stdout or "", work_dir)
        if not parsed:
            return None, combined_err[-350:]
        return parsed, ""
    except subprocess.TimeoutExpired:
        return None, f"timeout {timeout}s"
    except Exception as e:
        return None, str(e)
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)


def cfsolve_turnstile(url: str, sitekey: str = SITE_KEY, timeout: int = TURNSTILE_TIMEOUT) -> dict | None:
    global _FULL_CHALLENGE_DETECTED, _CFSOLVE_HELP_CACHE
    bin_path = _resolve_cfsolve_bin()
    if not bin_path:
        print(f"   [cfsolve] ❌ binary not found ({CFSOLVE_BIN})", flush=True)
        return None

    with _MODE_LOCK:
        use_blank = False if _FULL_CHALLENGE_DETECTED else (CFSOLVE_USE_BLANK_PAGE != "0")

    res, err_tail = _run_cfsolve_once(bin_path, url, sitekey, use_blank_page=use_blank, timeout=timeout)
    if res:
        return res

    print(f"   [cfsolve] rc=1 err={err_tail}", flush=True)

    if "unexpected argument" in err_tail.lower() or "unrecognized" in err_tail.lower():
        _CFSOLVE_HELP_CACHE = None

    # Exact fix for Railway log: "cloudflare-challenge" / "cfChlOut" / "challenge did not complete after the interaction POST"
    # Switch off --blank-page so cfsolve runs the full challenge_page orchestrator & clearance flow
    is_full_chl = any(
        k in err_tail
        for k in ("cloudflare-challenge", "cfChlOut", "challenge did not complete", "interaction POST")
    )
    if use_blank and is_full_chl:
        with _MODE_LOCK:
            _FULL_CHALLENGE_DETECTED = True
        print("   [cfsolve] switching to full-page challenge mode (disabling --blank-page) & retrying...", flush=True)
        time.sleep(0.5)
        res2, err_tail2 = _run_cfsolve_once(bin_path, url, sitekey, use_blank_page=False, timeout=timeout)
        if res2:
            return res2
        print(f"   [cfsolve] full-page retry failed: {err_tail2}", flush=True)

    return None


def solve_turnstile(page_path: str = "/login") -> dict | None:
    url = f"{BASE}{page_path}"
    for attempt in range(1, TURNSTILE_RETRIES + 1):
        with CFSOLVE_SEM:
            bundle = cfsolve_turnstile(url=url, sitekey=SITE_KEY)
        if bundle and bundle.get("token"):
            return bundle
        if attempt < TURNSTILE_RETRIES:
            time.sleep(0.6 * attempt)
    return None


def _drain_stale_login_tokens():
    now = time.time()
    fresh = []
    while True:
        try:
            bundle, ts = _login_token_q.get_nowait()
            if bundle and bundle.get("token") and (now - ts) <= TOKEN_MAX_AGE:
                fresh.append((bundle, ts))
        except queue.Empty:
            break
    for item in fresh:
        try:
            _login_token_q.put_nowait(item)
        except queue.Full:
            break


def _get_fast_login_bundle() -> dict | None:
    """Takes a fresh pre-solved /login bundle if available, otherwise solves directly."""
    now = time.time()
    while True:
        try:
            bundle, ts = _login_token_q.get_nowait()
            if bundle and bundle.get("token") and (now - ts) <= TOKEN_MAX_AGE:
                return bundle
        except queue.Empty:
            break
    return solve_turnstile("/login")


def _idle_presolve_loop():
    """Keeps fresh /login bundles warm when bot is idle so batches start instantly."""
    while True:
        try:
            _drain_stale_login_tokens()
            with _active_batches_lock:
                busy = _active_check_batches > 0
            if busy or _login_token_q.full():
                time.sleep(1.0)
                continue
            bundle = solve_turnstile("/login")
            if bundle:
                try:
                    _login_token_q.put_nowait((bundle, time.time()))
                except queue.Full:
                    pass
            else:
                time.sleep(1.5)
        except Exception:
            time.sleep(2.0)


def _start_background_booking_presolve(uid: int):
    def _worker():
        bundle = solve_turnstile("/booking")
        if not bundle:
            return
        with STATE_LOCK:
            sess = user_sessions.get(uid)
            if sess and sess.get("mode") in ("claim_otp", "claim_new_upi"):
                sess.setdefault("claim", {})["presolved_booking_bundle"] = {
                    "bundle": bundle,
                    "ts": time.time(),
                }

    orchestrator_pool.submit(_worker)


def _get_booking_bundle_fast(uid: int) -> dict | None:
    with STATE_LOCK:
        sess = user_sessions.get(uid)
        cached = (sess or {}).get("claim", {}).pop("presolved_booking_bundle", None) if sess else None
    if isinstance(cached, dict):
        bundle = cached.get("bundle")
        ts = cached.get("ts", 0.0)
        if bundle and bundle.get("token") and (time.time() - ts) <= TOKEN_MAX_AGE:
            return bundle
    return solve_turnstile("/booking")

# ═══════════════════════════════ STRICT 12-CHAR CODE EXTRACTION ═══════════════════════════════
def is_valid_12char_voucher(code: str) -> bool:
    c = (code or "").strip().upper()
    if len(c) != 12:
        return False
    if not re.fullmatch(r"[A-Z0-9]{12}", c):
        return False
    return any(ch.isalpha() for ch in c) and any(ch.isdigit() for ch in c)


def extract_codes_flexible(text: str) -> list[str]:
    if not text:
        return []
    found = []
    seen = set()

    for tok in re.findall(r"(?<![A-Z0-9])([A-Za-z0-9]{12})(?![A-Za-z0-9])", text):
        cand = tok.upper()
        if is_valid_12char_voucher(cand) and cand not in seen:
            seen.add(cand)
            found.append(cand)

    return found

# ═══════════════════════════════ SITE CALLS ═══════════════════════════════
def _new_browser_session(bundle: dict | None = None) -> curl_requests.Session:
    """Creates a clean session and attaches cf_clearance / matching UA if cfsolve solved a full challenge."""
    s = curl_requests.Session(impersonate=IMPERSONATE)
    headers = {
        "accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
        "accept-language": "en-IN,en-GB;q=0.9,en-US;q=0.8,en;q=0.7",
        "cache-control": "no-cache",
        "pragma": "no-cache",
    }
    if bundle:
        if bundle.get("user_agent"):
            headers["user-agent"] = bundle["user_agent"]
        if bundle.get("cf_clearance"):
            s.cookies.set("cf_clearance", bundle["cf_clearance"], domain="www.golddropwins.com")
            s.cookies.set("cf_clearance", bundle["cf_clearance"], domain=".golddropwins.com")
    s.headers.update(headers)
    return s


def submit_login(s, voucher, name, mobile, token):
    st_time_val = str(random.randint(14, 28))
    mp = curl_cffi.CurlMime()
    mp.addpart(name="vouchercode", data=voucher.encode(), content_type="text/plain")
    mp.addpart(name="name", data=name.encode(), content_type="text/plain")
    mp.addpart(name="mobile", data=mobile.encode(), content_type="text/plain")
    mp.addpart(name="terms", data=b"on", content_type="text/plain")
    mp.addpart(name="st_time", data=st_time_val.encode(), content_type="text/plain")
    mp.addpart(name="cf-turnstile-response", data=token.encode(), content_type="text/plain")
    try:
        return s.post(
            f"{BASE}/login",
            multipart=mp,
            headers={"origin": BASE, "referer": f"{BASE}/"},
            allow_redirects=False,
            timeout=CHECK_TIMEOUT,
        )
    finally:
        mp.close()


def extract_error_hints(page_html: str) -> str:
    if not page_html:
        return ""
    msgs = re.findall(
        r'<div[^>]*class="[^"]*(?:alert|error|danger|invalid)[^"]*"[^>]*>(.*?)</div>',
        page_html,
        re.S | re.I,
    )
    clean = [re.sub(r"<[^>]+>", "", m).strip() for m in msgs]
    clean = [m for m in clean if m and len(m) < 300]
    low = page_html.lower()
    hints = []
    for kw in [
        "invalid voucher", "already used", "already registered",
        "invalid mobile", "verification failed", "expired",
        "invalid winning code", "correct winning code",
        "already redeemed", "voucher not found", "invalid code",
        "mobile number is already", "already claimed", "already taken",
        "upi limit", "limit exceeded", "invalid upi",
        "captcha", "turnstile", "security check", "just a moment",
    ]:
        if kw in low:
            hints.append(kw)
    return (" ".join(clean) + " " + " ".join(hints)).lower()


def diagnose_redirect(s, location, referer=f"{BASE}/login"):
    try:
        target = (
            location
            if location.startswith("http")
            else (f"{BASE}{location}" if location.startswith("/") else f"{BASE}/")
        )
        r = s.get(target, headers={"referer": referer}, timeout=CHECK_TIMEOUT)
        return extract_error_hints(r.text)
    except Exception:
        return ""


VOUCHER_DEAD_KEYWORDS = [
    "winning code is already registered", "code is already registered",
    "code already registered", "voucher is already registered",
    "voucher already registered", "voucher already used",
    "voucher is already used", "winning code is already used",
    "invalid voucher", "invalid winning code", "correct winning code",
    "voucher expired", "code expired", "voucher not found",
    "code not found", "already redeemed", "already used", "invalid code",
]


def _pick_mobile(exclude: set):
    now = time.time()
    candidates = []
    for m in MOBILES_POOL:
        if m in exclude:
            continue
        st = mobile_stats.get(m, {"fail": 0, "last_fail": 0.0})
        if st["fail"] >= MOBILE_FAIL_THRESHOLD and (now - st["last_fail"]) < MOBILE_COOLDOWN_SECS:
            continue
        candidates.append(m)
    if not candidates:
        candidates = [m for m in MOBILES_POOL if m not in exclude] or list(MOBILES_POOL)
    return random.choice(candidates)


def check_single_code(voucher: str):
    code = voucher.strip().upper()
    tried = set()
    last_err = "check failed"

    for attempt in range(2):
        mobile = _pick_mobile(tried)
        tried.add(mobile)
        name = random.choice(NAMES_POOL)
        s = None
        try:
            bundle = _get_fast_login_bundle() if attempt == 0 else solve_turnstile("/login")
            if not bundle or not bundle.get("token"):
                last_err = "turnstile solve failed"
                continue

            s = _new_browser_session(bundle)
            r = submit_login(s, code, name, mobile, bundle["token"])
            loc = r.headers.get("location", "")

            if r.status_code == 303 and "/otp" in loc:
                return ("VALID", "voucher accepted")

            diag_txt = diagnose_redirect(s, loc or f"{BASE}/")
            if any(kw in diag_txt for kw in VOUCHER_DEAD_KEYWORDS):
                return ("DEAD", "already used / invalid / expired")

            if any(kw in diag_txt for kw in ("verification failed", "captcha", "turnstile", "security check", "just a moment")):
                last_err = "turnstile/challenge rejected"
                continue

            if "mobile" in diag_txt and ("already registered" in diag_txt or "already participated" in diag_txt):
                with STATE_LOCK:
                    st = mobile_stats.setdefault(mobile, {"fail": 0, "last_fail": 0.0})
                    st["fail"] += 1
                    st["last_fail"] = time.time()
                continue

            last_err = diag_txt[:120] if diag_txt else f"status {r.status_code}"
            break
        except Exception as e:
            last_err = f"{type(e).__name__}: {e}"
            break
        finally:
            if s:
                try:
                    s.close()
                except Exception:
                    pass

    return ("ERROR", last_err)


def send_otp_for_claim(voucher: str, mobile: str):
    code_to_use = voucher.strip().upper()
    name = random.choice(NAMES_POOL)

    for attempt in range(2):
        bundle = _get_fast_login_bundle() if attempt == 0 else solve_turnstile("/login")
        if not bundle or not bundle.get("token"):
            return None, "Turnstile solve nahi ho paya, dubara try karein."

        s = _new_browser_session(bundle)
        r = submit_login(s, code_to_use, name, mobile, bundle["token"])
        loc = r.headers.get("location", "")

        if r.status_code == 303 and "/otp" in loc:
            try:
                s.get(f"{BASE}/otp", headers={"referer": f"{BASE}/"}, timeout=CHECK_TIMEOUT)
            except Exception:
                pass
            return s, None

        diag_txt = diagnose_redirect(s, loc or f"{BASE}/")
        s.close()
        if any(kw in diag_txt for kw in VOUCHER_DEAD_KEYWORDS):
            return None, "Voucher/code invalid ya already used hai."
        if attempt == 0 and any(kw in diag_txt for kw in ("verification failed", "captcha", "turnstile", "just a moment")):
            continue
        return None, diag_txt[:150] if diag_txt else f"OTP send nahi ho paya (status {r.status_code})."

    return None, "Turnstile verification failed, dubara try karein."


def verify_otp_and_get_booking(s, otp: str):
    otp_time_val = str(random.randint(9, 18))
    r2 = s.post(
        f"{BASE}/otp_check",
        data={"otp": otp.strip(), "otp_time": otp_time_val},
        headers={"origin": BASE, "referer": f"{BASE}/otp"},
        allow_redirects=False,
        timeout=CHECK_TIMEOUT,
    )
    loc2 = r2.headers.get("location", "")
    if not (r2.status_code == 303 and "/booking" in loc2):
        err_txt = extract_error_hints(r2.text) or diagnose_redirect(s, loc2 or f"{BASE}/otp", referer=f"{BASE}/otp")
        return False, "34", err_txt[:140] if err_txt else "OTP invalid ya expire ho gaya."

    r3 = s.get(f"{BASE}/booking", headers={"referer": f"{BASE}/otp"}, timeout=CHECK_TIMEOUT)
    matches = re.findall(r'name="st_otp_time"\s+value="(\d+)"', r3.text)
    st_otp_time = matches[0] if matches else "34"
    return True, st_otp_time, None


def attempt_claim_with_upi(uid: int, s, upi_id: str, st_otp_time: str):
    for attempt in range(2):
        bundle2 = _get_booking_bundle_fast(uid) if attempt == 0 else solve_turnstile("/booking")
        if not bundle2 or not bundle2.get("token"):
            return ("ERROR", "Booking Turnstile solve nahi ho paya.")

        if bundle2.get("cf_clearance"):
            s.cookies.set("cf_clearance", bundle2["cf_clearance"], domain="www.golddropwins.com")
            s.cookies.set("cf_clearance", bundle2["cf_clearance"], domain=".golddropwins.com")

        r4 = s.post(
            f"{BASE}/bookingdetailsforoffer6upi",
            data={
                "upivpn": upi_id.strip(),
                "st_otp_time": st_otp_time,
                "cf-turnstile-response": bundle2["token"],
            },
            headers={
                "origin": BASE,
                "referer": f"{BASE}/booking",
                "content-type": "application/x-www-form-urlencoded",
            },
            allow_redirects=False,
            timeout=CHECK_TIMEOUT,
        )
        loc4 = r4.headers.get("location", "")
        if r4.status_code == 303 and "/thankyou" in loc4:
            return ("SUCCESS", f"successfully claimed to {upi_id}")

        diag_txt = (r4.text or "").lower() + " " + diagnose_redirect(s, loc4 or f"{BASE}/booking", referer=f"{BASE}/booking")
        if attempt == 0 and any(kw in diag_txt for kw in ("verification failed", "captcha", "turnstile", "just a moment")):
            continue

        upi_dead_kws = [
            "upi limit", "limit has been", "limit exceeded", "limit reached",
            "already taken", "already claimed", "already received", "already redeemed",
            "invalid upi", "upi is invalid", "upi not valid", "upi not found",
        ]
        if any(kw in diag_txt for kw in upi_dead_kws):
            return ("UPI_DEAD", f"UPI {upi_id} used/invalid")
        return ("ERROR", diag_txt[:150] if diag_txt else f"Claim failed (status {r4.status_code})")

    return ("ERROR", "Booking Turnstile verification failed")

# ═══════════════════════════════ TELEGRAM BOT UI ═══════════════════════════════
bot = telebot.TeleBot(TELEGRAM_TOKEN, parse_mode="HTML")


def main_menu_kb(uid: int) -> types.ReplyKeyboardMarkup:
    kb = types.ReplyKeyboardMarkup(resize_keyboard=True)
    kb.row(types.KeyboardButton("Check Codes"), types.KeyboardButton("Autoclaim"))
    if uid in ADMIN_IDS:
        kb.row(types.KeyboardButton("/valid"))
    return kb


def autoclaim_menu_kb() -> types.ReplyKeyboardMarkup:
    kb = types.ReplyKeyboardMarkup(resize_keyboard=True)
    kb.row(types.KeyboardButton("Set UPI"), types.KeyboardButton("Claim"))
    kb.row(types.KeyboardButton("⬅️ Main Menu"))
    return kb


def _set_state(uid: int, mode: str | None, claim_patch: dict | None = None):
    with STATE_LOCK:
        sess = user_sessions.setdefault(uid, {"mode": None, "claim": {}})
        sess["mode"] = mode
        if claim_patch is not None:
            sess["claim"].update(claim_patch)


def _get_state(uid: int) -> dict:
    with STATE_LOCK:
        sess = user_sessions.setdefault(uid, {"mode": None, "claim": {}})
        return {"mode": sess["mode"], "claim": dict(sess["claim"])}


def _close_claim_session(uid: int, next_mode: str | None = None):
    with STATE_LOCK:
        sess = user_sessions.get(uid)
        if sess:
            s = sess.get("claim", {}).get("session")
            if s:
                try:
                    s.close()
                except Exception:
                    pass
            sess["claim"] = {}
            sess["mode"] = next_mode


def _notify_admins_secret_valid(code: str, uid: int, username: str | None):
    who = f"@{username}" if username else f"ID {uid}"
    msg = (
        f"🔐 <b>Valid code found</b>\n"
        f"🎟 Code: <code>{html.escape(code)}</code>\n"
        f"👤 Checked by: <code>{uid}</code> ({html.escape(who)})"
    )
    for admin_id in ADMIN_IDS:
        try:
            bot.send_message(admin_id, msg)
        except Exception:
            pass


def _enqueue_codes_debounced(chat_id: int, uid: int, username: str | None, codes: list[str]):
    with _pending_lock:
        entry = _pending_batches.get(uid)
        if entry is None:
            entry = {"chat_id": chat_id, "username": username, "codes": [], "seen": set(), "timer": None}
            _pending_batches[uid] = entry
        for c in codes:
            if c not in entry["seen"]:
                entry["seen"].add(c)
                entry["codes"].append(c)
        if entry["timer"] is not None:
            entry["timer"].cancel()

        def _flush():
            with _pending_lock:
                data = _pending_batches.pop(uid, None)
            if data and data["codes"]:
                orchestrator_pool.submit(
                    _run_batch_check,
                    data["chat_id"],
                    uid,
                    data["username"],
                    data["codes"],
                )

        t = threading.Timer(FORWARD_DEBOUNCE_SECS, _flush)
        t.daemon = True
        entry["timer"] = t
        t.start()


def _run_batch_check(chat_id: int, uid: int, username: str | None, codes: list[str]):
    global _active_check_batches
    with _active_batches_lock:
        _active_check_batches += 1

    try:
        with STATE_LOCK:
            stop_bulk_users.discard(uid)

        total = len(codes)
        status_msg = bot.send_message(
            chat_id,
            f"⚡ Checking <b>{total}</b> code(s) ({PARALLEL_COUPONS} parallel workers)...",
        )
        valid_found = []
        dead_cnt = 0
        err_cnt = 0
        done_cnt = 0

        future_to_code = {check_worker_pool.submit(check_single_code, c): c for c in codes}
        for fut in as_completed(future_to_code):
            code = future_to_code[fut]
            done_cnt += 1
            try:
                res, info = fut.result()
            except Exception as e:
                res, info = "ERROR", str(e)

            if res == "VALID":
                valid_found.append(code)
                record_valid_code(uid, code)
                _notify_admins_secret_valid(code, uid, username)
            elif res == "DEAD":
                dead_cnt += 1
            else:
                err_cnt += 1

            if done_cnt == 1 or done_cnt % 3 == 0 or done_cnt == total:
                try:
                    bot.edit_message_text(
                        f"⚡ Progress: <b>{done_cnt}/{total}</b> ({PARALLEL_COUPONS} parallel)\n"
                        f"✅ Valid: <b>{len(valid_found)}</b> | 🛑 Dead: <b>{dead_cnt}</b> | ⚠️ Err: <b>{err_cnt}</b>",
                        chat_id,
                        status_msg.message_id,
                    )
                except Exception:
                    pass

        u_valid_path = _user_valid_file(uid)
        all_u_codes = get_user_valid_codes(uid)

        summary = (
            f"✅ <b>Check Complete ({total})</b>\n"
            f"• Valid in batch: <b>{len(valid_found)}</b>\n"
            f"• Dead: <b>{dead_cnt}</b>\n"
            f"• Error: <b>{err_cnt}</b>\n"
            f"• Total saved in your <code>valid.txt</code>: <b>{len(all_u_codes)}</b>"
        )
        if valid_found:
            summary += "\n\n<b>Valid Codes:</b>\n" + "\n".join(f"• <code>{html.escape(c)}</code>" for c in valid_found)

        bot.send_message(chat_id, summary)
        if u_valid_path.exists() and u_valid_path.stat().st_size > 0:
            with open(u_valid_path, "rb") as f:
                bot.send_document(chat_id, f, visible_file_name="valid.txt", caption="Your valid codes")
    finally:
        with _active_batches_lock:
            _active_check_batches = max(0, _active_check_batches - 1)


@bot.message_handler(commands=["start"])
def handle_start(message):
    uid = message.from_user.id
    _close_claim_session(uid, None)
    bot.send_message(
        message.chat.id,
        "<b>GoldDrop Bot Ready</b>\n\nNeeche se option chunein:",
        reply_markup=main_menu_kb(uid),
    )


@bot.message_handler(commands=["valid"])
def handle_admin_valid(message):
    uid = message.from_user.id
    if uid not in ADMIN_IDS:
        return
    combined = get_all_valid_codes_list()
    if not combined:
        bot.send_message(message.chat.id, "Abhi tak koi valid code save nahi hua hai.")
        return

    tmp_path = Path("combined_valid_export.txt")
    tmp_path.write_text("\n".join(combined) + "\n", encoding="utf-8")
    with open(tmp_path, "rb") as f:
        bot.send_document(
            message.chat.id,
            f,
            visible_file_name="all_valid_codes.txt",
            caption=f"📦 Total Valid Codes (All Users + Admin): <b>{len(combined)}</b>",
        )


@bot.message_handler(content_types=["document"])
def handle_doc(message):
    uid = message.from_user.id
    doc = message.document
    if not doc or not (doc.file_name or "").lower().endswith(".txt"):
        bot.send_message(message.chat.id, "Sirf <code>.txt</code> file bhejein.")
        return

    file_info = bot.get_file(doc.file_id)
    raw = bot.download_file(file_info.file_path)
    text = raw.decode("utf-8", errors="ignore")
    codes = extract_codes_flexible(text)
    if not codes:
        bot.send_message(message.chat.id, "File mein koi 12-char valid format code nahi mila.")
        return

    orchestrator_pool.submit(_run_batch_check, message.chat.id, uid, message.from_user.username, codes)


def _process_claim_with_available_upis(chat_id: int, uid: int, claim_state: dict):
    s = claim_state.get("session")
    st_otp_time = claim_state.get("st_otp_time", "34")
    upis = get_user_upis(uid)

    if not upis:
        _set_state(uid, "claim_new_upi", claim_state)
        bot.send_message(chat_id, "Send your new unused UPI")
        return

    for upi in upis:
        status, info = attempt_claim_with_upi(uid, s, upi, st_otp_time)
        if status == "SUCCESS":
            remove_user_upi(uid, upi)
            remaining = len(get_user_upis(uid))
            _close_claim_session(uid, None)
            bot.send_message(
                chat_id,
                f"✅ {html.escape(info)}\n"
                f"🗑 Slot freed — remaining UPI slots: <b>{remaining}/{MAX_USER_UPIS}</b>",
                reply_markup=main_menu_kb(uid),
            )
            return
        if status == "UPI_DEAD":
            remove_user_upi(uid, upi)
            continue

    _set_state(uid, "claim_new_upi", claim_state)
    bot.send_message(chat_id, "Send your new unused UPI")


def _save_upi_lines_and_reply(chat_id: int, uid: int, raw_text: str):
    lines = [ln.strip() for ln in raw_text.splitlines() if ln.strip()]
    valid_upis = [u for u in lines if is_valid_upi_format(u)][:MAX_USER_UPIS]
    if not valid_upis:
        bot.send_message(chat_id, "Valid UPI IDs bhejein (jaise <code>name@okaxis</code>), har line mein ek.")
        return
    save_user_upis(uid, valid_upis, append_existing=False)
    _set_state(uid, "autoclaim_menu")
    saved_now = get_user_upis(uid)
    bot.send_message(
        chat_id,
        f"✅ <b>{len(saved_now)}/{MAX_USER_UPIS}</b> UPI IDs save ho gayin.",
        reply_markup=autoclaim_menu_kb(),
    )


@bot.message_handler(func=lambda m: True, content_types=["text"])
def handle_text(message):
    uid = message.from_user.id
    txt = (message.text or "").strip()

    if txt == "⬅️ Main Menu":
        _close_claim_session(uid, None)
        bot.send_message(message.chat.id, "Main Menu:", reply_markup=main_menu_kb(uid))
        return

    if txt == "Check Codes":
        _close_claim_session(uid, "check_codes")
        bot.send_message(
            message.chat.id,
            f"12-digit alphanumeric codes paste/forward karein (ya <code>.txt</code> file bhejein) — <b>{PARALLEL_COUPONS}</b> parallel workers ek saath check karenge.",
        )
        return

    if txt == "Autoclaim":
        _close_claim_session(uid, "autoclaim_menu")
        upis = get_user_upis(uid)
        bot.send_message(
            message.chat.id,
            f"<b>Autoclaim Menu</b>\nSaved UPIs: <b>{len(upis)}/{MAX_USER_UPIS}</b>\n\nUPI save karne ke liye <b>Set UPI</b> tap karein (ya seedha UPI ID bhej dein), aur claim ke liye <b>Claim</b> tap karein.",
            reply_markup=autoclaim_menu_kb(),
        )
        return

    if txt == "Set UPI":
        _set_state(uid, "set_upi")
        cur = get_user_upis(uid)
        cur_txt = "\n".join(f"{i}. <code>{html.escape(u)}</code>" for i, u in enumerate(cur, 1)) or "<i>Koi UPI set nahi hai</i>"
        bot.send_message(
            message.chat.id,
            f"Maximum <b>{MAX_USER_UPIS}</b> UPI IDs bhejein (har line mein ek UPI):\n\n<b>Current UPIs:</b>\n{cur_txt}",
        )
        return

    if txt == "Claim":
        upis = get_user_upis(uid)
        if not upis:
            _set_state(uid, "set_upi")
            bot.send_message(
                message.chat.id,
                f"Pehle kam se kam 1 UPI ID set karein (max {MAX_USER_UPIS}, har line mein ek):",
            )
            return
        saved_valid = get_user_valid_codes(uid)
        _set_state(uid, "claim_voucher", {"session": None, "st_otp_time": "34", "voucher": None})
        extra = ""
        if saved_valid:
            extra = f"\n\n💡 Aapke <code>valid.txt</code> mein pehla code: <code>{html.escape(saved_valid[0])}</code> (ise use karna hai toh <code>use</code> likhein ya 12-char code bhejein)"
        bot.send_message(message.chat.id, f"Claim karne ke liye 12-char valid voucher code bhejein:{extra}")
        return

    state = _get_state(uid)
    mode = state.get("mode")

    if mode == "set_upi":
        _save_upi_lines_and_reply(message.chat.id, uid, txt)
        return

    if mode == "autoclaim_menu" and is_valid_upi_format(txt.splitlines()[0].strip() if txt.splitlines() else ""):
        _save_upi_lines_and_reply(message.chat.id, uid, txt)
        return

    if mode == "claim_voucher":
        if txt.lower() == "use":
            saved_valid = get_user_valid_codes(uid)
            if not saved_valid:
                bot.send_message(message.chat.id, "Aapke <code>valid.txt</code> mein koi code nahi hai. 12-char voucher code bhejein:")
                return
            chosen_code = saved_valid[0]
        else:
            extracted = extract_codes_flexible(txt)
            chosen_code = extracted[0] if extracted else txt.strip().upper()

        if not is_valid_12char_voucher(chosen_code):
            bot.send_message(message.chat.id, "Sahi 12-digit alphanumeric voucher code bhejein (jaise <code>AJNR4D6CM7GG</code>):")
            return

        _set_state(uid, "claim_mobile", {"voucher": chosen_code, "session": None, "st_otp_time": "34"})
        bot.send_message(message.chat.id, f"🎟 Code: <code>{html.escape(chosen_code)}</code>\nApna 10-digit mobile number bhejein:")
        return

    if mode == "claim_mobile":
        mob = re.sub(r"\D", "", txt)
        if mob.startswith("91") and len(mob) == 12:
            mob = mob[2:]
        if not re.fullmatch(r"[6-9]\d{9}", mob):
            bot.send_message(message.chat.id, "Sahi 10-digit mobile number bhejein:")
            return

        claim_voucher = state.get("claim", {}).get("voucher")
        if not claim_voucher:
            _set_state(uid, "claim_voucher", {"session": None, "st_otp_time": "34"})
            bot.send_message(message.chat.id, "Pehle claim karne ke liye 12-char voucher code bhejein:")
            return

        wait_m = bot.send_message(message.chat.id, "⏳ Turnstile solve karke OTP bheja ja raha hai...")

        def _send_otp_worker():
            sess, err = send_otp_for_claim(claim_voucher, mob)
            if not sess:
                _close_claim_session(uid, "autoclaim_menu")
                bot.send_message(message.chat.id, f"❌ {html.escape(err or 'OTP send failed')}", reply_markup=autoclaim_menu_kb())
                return
            _set_state(uid, "claim_otp", {"voucher": claim_voucher, "mobile": mob, "session": sess, "st_otp_time": "34"})
            _start_background_booking_presolve(uid)
            try:
                bot.delete_message(message.chat.id, wait_m.message_id)
            except Exception:
                pass
            bot.send_message(message.chat.id, f"📩 OTP bhej diya gaya hai ({mob}). OTP enter karein:")

        orchestrator_pool.submit(_send_otp_worker)
        return

    if mode == "claim_otp":
        otp = re.sub(r"\D", "", txt)
        if not re.fullmatch(r"\d{4,8}", otp):
            bot.send_message(message.chat.id, "Valid OTP numbers bhejein:")
            return

        claim_state = state.get("claim", {})
        sess = claim_state.get("session")
        if not sess:
            _close_claim_session(uid, "autoclaim_menu")
            bot.send_message(message.chat.id, "Session expire ho gaya. Dubara <b>Claim</b> tap karein.", reply_markup=autoclaim_menu_kb())
            return

        wait_m = bot.send_message(message.chat.id, "⏳ OTP verify karke claim process chal raha hai...")

        def _verify_and_claim_worker():
            ok, st_otp_time, err = verify_otp_and_get_booking(sess, otp)
            try:
                bot.delete_message(message.chat.id, wait_m.message_id)
            except Exception:
                pass
            if not ok:
                _close_claim_session(uid, "autoclaim_menu")
                bot.send_message(message.chat.id, f"❌ {html.escape(err or 'OTP verification failed')}", reply_markup=autoclaim_menu_kb())
                return
            claim_state["st_otp_time"] = st_otp_time
            _process_claim_with_available_upis(message.chat.id, uid, claim_state)

        orchestrator_pool.submit(_verify_and_claim_worker)
        return

    if mode == "claim_new_upi":
        new_upi = txt.strip()
        if not is_valid_upi_format(new_upi):
            bot.send_message(message.chat.id, "Send your new unused UPI")
            return

        save_user_upis(uid, [new_upi], append_existing=True)

        claim_state = state.get("claim", {})
        if not claim_state.get("session"):
            _set_state(uid, "autoclaim_menu")
            bot.send_message(message.chat.id, f"✅ UPI <code>{html.escape(new_upi)}</code> save ho gayi.", reply_markup=autoclaim_menu_kb())
            return

        wait_m = bot.send_message(message.chat.id, "⏳ Naye UPI se claim try kiya ja raha hai...")

        def _retry_new_upi_worker():
            try:
                bot.delete_message(message.chat.id, wait_m.message_id)
            except Exception:
                pass
            _process_claim_with_available_upis(message.chat.id, uid, claim_state)

        orchestrator_pool.submit(_retry_new_upi_worker)
        return

    codes = extract_codes_flexible(txt)
    if codes:
        _enqueue_codes_debounced(message.chat.id, uid, message.from_user.username, codes)
    else:
        bot.send_message(message.chat.id, "<b>Check Codes</b> ya <b>Autoclaim</b> chunein.", reply_markup=main_menu_kb(uid))


def main():
    resolved = _resolve_cfsolve_bin()
    print(f"[cfsolve] binary: {resolved or 'NOT FOUND'}", flush=True)
    print(f"[parallel] workers={PARALLEL_COUPONS} cfsolve_concurrency={CFSOLVE_CONCURRENCY} presolve={PRESOLVE_POOL_SIZE}", flush=True)
    print(f"[mobiles] {len(MOBILES_POOL)} mobiles in pool", flush=True)
    print(f"[names] {len(NAMES_POOL)} names in pool", flush=True)
    threading.Thread(target=_idle_presolve_loop, daemon=True, name="idle-presolve").start()
    print("GoldDrop Checker + Autoclaim Bot Running...", flush=True)
    bot.infinity_polling(skip_pending=True, timeout=30)


if __name__ == "__main__":
    main()
