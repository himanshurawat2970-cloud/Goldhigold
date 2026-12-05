#!/usr/bin/env python3
"""
GoldDrop Voucher Checker — FAST & RESILIENT EDITION (chris124567/cfsolve)
"""
import os, re, sys, time, io, shutil, subprocess, tempfile, threading, html, json, random, traceback
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor, as_completed, wait, FIRST_COMPLETED
from collections import defaultdict, deque
from datetime import datetime

import curl_cffi
from curl_cffi import requests as curl_requests

# ═══════════════════════════════ CONFIG ═══════════════════════════════
BASE        = "https://www.golddropwins.com"
SITE_KEY    = "0x4AAAAAAFZEPtnpaQiiYVv4"
IMPERSONATE = "chrome124"

CFSOLVE_DIR         = os.environ.get("CFSOLVE_DIR", "/home/ubuntu/cfsolve").strip()
CFSOLVE_BIN         = os.environ.get("CFSOLVE_BIN", "").strip()
CFSOLVE_FINGERPRINT = os.environ.get("CFSOLVE_FINGERPRINT", "").strip()
CFSOLVE_PROXY       = os.environ.get("CFSOLVE_PROXY", "").strip()

TELEGRAM_TOKEN = "8726532076:AAEdwCO1nbwtIiX71T4j0JHJxXlgArtsoPI"
ADMIN_IDS = [7887708444]

# ═══════════════════════════════ SPEED & RELIABILITY SETTINGS ═══════════════════════════════
MAX_WORKERS              = 2
CFSOLVE_CONCURRENCY      = 2
BULK_PARALLEL            = 3
MAX_BULK_SIZE            = 10000

CHECK_TIMEOUT            = 35
TURNSTILE_TIMEOUT        = 110
TURNSTILE_RETRIES        = 3
CHECK_ATTEMPTS_PER_PASS  = 2
ERROR_RETRY_PASSES       = 1
INTER_REQUEST_DELAY      = (0.8, 2.0)
MOBILE_COOLDOWN_SECS     = 180
MOBILE_FAIL_THRESHOLD    = 5

RATE_LIMIT_PER_USER_PER_MIN = 120
RATE_LIMIT_BULK_PER_MIN     = 1200
MAX_PENDING_PER_USER        = 200

# ═══════════════════════════════ FILES ═══════════════════════════════
VALID_FILE     = "valid_vouchers.txt"
ERRORS_FILE    = "unresolved_errors.txt"
RESULTS_FILE   = "results.txt"
PROGRESS_FILE  = "progress.json"
MOBILES_FILE   = "mobiles.txt"
NAMES_FILE     = "names.txt"

DEFAULT_MOBILES = [
    "9887395836", "9876543210", "9876543211", "9876543212", "9876543213",
    "9876543214", "9876543215", "9876543216", "9876543217", "9876543218",
]
DEFAULT_NAMES = [
    "Rahul Kumar", "Amit Sharma", "Priya Patel", "Rohan Singh", "Neha Verma",
    "Vikram Reddy", "Sneha Iyer", "Arjun Nair", "Divya Gupta", "Karan Mehta",
]

# ═══════════════════════════════ GLOBAL STATE ═══════════════════════════════
CFSOLVE_SEM = threading.Semaphore(CFSOLVE_CONCURRENCY)
executor = ThreadPoolExecutor(max_workers=MAX_WORKERS)

STATE_LOCK          = threading.Lock()
valid_file_lock     = threading.Lock()
progress_lock       = threading.Lock()

stats = {"total": 0, "valid": 0, "dead": 0, "error": 0}
users_seen = set()
pending_per_user = defaultdict(int)
user_request_times = defaultdict(deque)
user_bulk_request_times = defaultdict(deque)

confirmed_valid  = set()
confirmed_dead   = {}
admin_alerted    = set()
saved_valid      = set()
progress         = {}
known_admins     = set(ADMIN_IDS)

mobile_stats     = defaultdict(lambda: {"fail": 0, "success": 0, "last_fail": 0.0})
_consecutive_net_errors = 0

# ═══════════════════════════════ POOLS ═══════════════════════════════
def load_mobile_pool():
    pool = []
    if Path(MOBILES_FILE).exists():
        for line in Path(MOBILES_FILE).read_text(encoding="utf-8").splitlines():
            m = line.strip()
            if re.fullmatch(r'[6-9]\d{9}', m):
                pool.append(m)
    if not pool:
        pool = list(DEFAULT_MOBILES)
    print(f"[mobiles] {len(pool)} mobiles in pool", flush=True)
    return pool

def load_name_pool():
    pool = []
    if Path(NAMES_FILE).exists():
        pool = [ln.strip() for ln in Path(NAMES_FILE).read_text().splitlines() if ln.strip()]
    if not pool:
        pool = list(DEFAULT_NAMES)
    print(f"[names] {len(pool)} names in pool", flush=True)
    return pool

MOBILES_POOL = load_mobile_pool()
NAMES_POOL   = load_name_pool()

# ═══════════════════════════════ FILE PERSISTENCE ═══════════════════════════════
def load_saved_valid():
    try:
        if Path(VALID_FILE).exists():
            for line in Path(VALID_FILE).read_text(encoding="utf-8", errors="ignore").splitlines():
                v = line.strip().upper()
                if v and re.fullmatch(r'[A-Z0-9]{6,20}', v):
                    saved_valid.add(v)
            print(f"[valid] loaded {len(saved_valid)} existing VALID", flush=True)
    except Exception as e:
        print(f"[load valid fail] {e}", flush=True)

def save_valid_voucher(voucher):
    voucher = (voucher or "").strip().upper()
    if not voucher:
        return False
    with valid_file_lock:
        if voucher in saved_valid:
            return False
        try:
            with open(VALID_FILE, "a", encoding="utf-8") as f:
                f.write(f"{voucher}\n")
                f.flush()
                try: os.fsync(f.fileno())
                except Exception: pass
            saved_valid.add(voucher)
            print(f"   💾 VALID → {VALID_FILE}: {voucher}", flush=True)
            return True
        except Exception as e:
            print(f"[save valid fail] {e}", flush=True)
            return False

def load_progress():
    global progress
    if Path(PROGRESS_FILE).exists():
        try:
            progress = json.loads(Path(PROGRESS_FILE).read_text(encoding="utf-8"))
            print(f"[progress] loaded {len(progress)} historical records (live re-check enabled)", flush=True)
        except Exception as e:
            print(f"[progress load fail] {e}", flush=True)
            progress = {}

def save_progress(voucher, result, info):
    with progress_lock:
        progress[voucher] = {
            "result": result,
            "info": info,
            "ts": int(time.time()),
        }
        tmp = PROGRESS_FILE + ".tmp"
        try:
            Path(tmp).write_text(
                json.dumps(progress, indent=2, ensure_ascii=False),
                encoding="utf-8")
            os.replace(tmp, PROGRESS_FILE)
        except Exception as e:
            print(f"[progress save fail] {e}", flush=True)

# ═══════════════════════════════ TURNSTILE SOLVER (chris124567/cfsolve) ═══════════════════════════════
def _resolve_cfsolve_bin():
    candidates = [
        CFSOLVE_BIN,
        os.path.join(CFSOLVE_DIR, "target", "release", "challenge") if CFSOLVE_DIR else "",
        os.path.join(CFSOLVE_DIR, "target", "release", "cfsolve") if CFSOLVE_DIR else "",
        os.path.join(CFSOLVE_DIR, "cfsolve") if CFSOLVE_DIR else "",
        "/home/ubuntu/cfsolve/target/release/challenge",
        "/home/ubuntu/cfsolve/target/release/cfsolve",
        "/usr/local/bin/challenge",
        "/usr/local/bin/cfsolve",
        "./target/release/challenge",
        "challenge",
        "cfsolve",
    ]
    for c in candidates:
        if not c:
            continue
        if os.path.isabs(c) and os.path.exists(c) and os.access(c, os.X_OK):
            return c
        if os.path.exists(c) and os.access(c, os.X_OK):
            return os.path.abspath(c)
        found = shutil.which(c)
        if found:
            return found
    return None

def _resolve_profile_path():
    candidates = [
        CFSOLVE_FINGERPRINT,
        os.path.join(CFSOLVE_DIR, "profiles", "safari-26-ios.json") if CFSOLVE_DIR else "",
        "/home/ubuntu/cfsolve/profiles/safari-26-ios.json",
        "./profiles/safari-26-ios.json",
    ]
    for p in candidates:
        if p and os.path.exists(p):
            return str(Path(p).resolve())
    search_dirs = [d for d in [CFSOLVE_DIR, "/home/ubuntu/cfsolve", "."] if d and os.path.isdir(d)]
    for base_d in search_dirs:
        prof_dir = Path(base_d) / "profiles"
        if prof_dir.is_dir():
            for jf in sorted(prof_dir.glob("*.json")):
                return str(jf.resolve())
    return None

def _extract_token_from_stdout(stdout_text):
    if not stdout_text:
        return None
    lines = [ln.strip() for ln in stdout_text.splitlines() if ln.strip()]
    for ln in reversed(lines):
        if ln.startswith(("[", "Warning:", "Error:", "Fetched ", "Merged ", "Built ")):
            continue
        if len(ln) > 20 and " " not in ln:
            return ln
    return lines[-1] if lines and len(lines[-1]) > 20 else None

def cfsolve_turnstile(url, sitekey=None, timeout=TURNSTILE_TIMEOUT):
    bin_path = _resolve_cfsolve_bin()
    if not bin_path:
        print(f"   [cfsolve] ❌ binary not found (dir={CFSOLVE_DIR})", flush=True)
        return None

    profile_path = _resolve_profile_path()
    if not profile_path:
        print(f"   [cfsolve] ❌ profile JSON not found (dir={CFSOLVE_DIR})", flush=True)
        return None

    # cfsolve requires output dir to be empty or not exist yet
    parent_tmp = tempfile.mkdtemp(prefix="cfsolve-run-")
    work_dir = os.path.join(parent_tmp, "out")
    cwd_dir = CFSOLVE_DIR if (CFSOLVE_DIR and os.path.isdir(CFSOLVE_DIR)) else str(Path(profile_path).parent.parent)

    try:
        cmd = [
            bin_path,
            "--page", url,
            work_dir,
            "--solve",
            "--fingerprint", profile_path,
        ]
        if sitekey:
            cmd.extend(["--sitekey", sitekey, "--blank-page"])
        if CFSOLVE_PROXY:
            cmd.extend(["--proxy", CFSOLVE_PROXY])

        r = subprocess.run(
            cmd,
            cwd=cwd_dir,
            capture_output=True,
            text=True,
            timeout=timeout,
        )
        if r.returncode != 0:
            full_out = (r.stdout or "").strip()
            full_err = (r.stderr or "").strip()
            print(
                f"   [cfsolve] rc={r.returncode} cwd={cwd_dir} profile={profile_path}\n"
                f"   [cfsolve] STDOUT:\n{full_out[-2000:]}\n"
                f"   [cfsolve] STDERR:\n{full_err[-2000:]}",
                flush=True,
            )
            return None

        tok = _extract_token_from_stdout(r.stdout or "")
        if tok:
            print(f"   [cfsolve] ✅ token len={len(tok)}", flush=True)
            return tok

        print(f"   [cfsolve] ⚠️ no valid token in stdout: {(r.stdout or '')[-500:]!r}", flush=True)
        return None
    except subprocess.TimeoutExpired:
        print(f"   [cfsolve] ⏱ timeout {timeout}s", flush=True)
        return None
    except Exception as e:
        print(f"   [cfsolve] ❌ {e}", flush=True)
        return None
    finally:
        shutil.rmtree(parent_tmp, ignore_errors=True)

def solve_turnstile_with_retries():
    for attempt in range(1, TURNSTILE_RETRIES + 1):
        with CFSOLVE_SEM:
            token = cfsolve_turnstile(url=f"{BASE}/login", sitekey=SITE_KEY)
        if token:
            return token
        if attempt < TURNSTILE_RETRIES:
            wait = min(1.5 * attempt, 5) + random.uniform(0, 0.8)
            print(f"   [turnstile] attempt {attempt}/{TURNSTILE_RETRIES} failed, "
                  f"retry in {wait:.1f}s", flush=True)
            time.sleep(wait)
    return None

# ═══════════════════════════════ VOUCHER EXTRACTION ═══════════════════════════════
def extract_voucher(text):
    if not text:
        return None
    text = text.strip()
    patterns = [
        r'Success!?\s*Your\s*Reward\s*Code\s*is\s*[:#]?\s*([A-Z0-9]{6,20})',
        r'Tap\s*to\s*copy\s*[:\-]?\s*\n?\s*([A-Z0-9]{6,20})',
        r'Reward\s*Code\s*[:\-]?\s*([A-Z0-9]{6,20})',
        r'Voucher\s*Code\s*[:\-]?\s*([A-Z0-9]{6,20})',
        r'Winning\s*Code\s*[:\-]?\s*([A-Z0-9]{6,20})',
    ]
    for p in patterns:
        m = re.search(p, text, re.I)
        if m:
            return m.group(1).upper()
    if re.fullmatch(r'[A-Z0-9]{6,20}', text, re.I):
        return text.upper()
    for line in text.splitlines():
        line = line.strip()
        if re.fullmatch(r'[A-Z0-9]{8,20}', line, re.I):
            return line.upper()
    for cand in re.findall(r'\b([A-Z0-9]{8,20})\b', text):
        if any(c.isalpha() for c in cand) and any(c.isdigit() for c in cand):
            return cand.upper()
    return None

# ═══════════════════════════════ SITE HELPERS ═══════════════════════════════
def warm_session(s):
    try:
        s.get(f"{BASE}/", headers={"referer": BASE},
              timeout=CHECK_TIMEOUT, allow_redirects=True)
    except Exception:
        pass

def submit_login(s, voucher, name, mobile, token):
    mp = curl_cffi.CurlMime()
    mp.addpart(name="vouchercode",           data=voucher.encode(), content_type="text/plain")
    mp.addpart(name="name",                  data=name.encode(),    content_type="text/plain")
    mp.addpart(name="mobile",                data=mobile.encode(),  content_type="text/plain")
    mp.addpart(name="terms",                 data=b"on",            content_type="text/plain")
    mp.addpart(name="st_time",               data=b"22",            content_type="text/plain")
    mp.addpart(name="cf-turnstile-response", data=token.encode(),   content_type="text/plain")
    try:
        return s.post(f"{BASE}/login", multipart=mp,
                      headers={"origin": BASE, "referer": f"{BASE}/"},
                      allow_redirects=False, timeout=CHECK_TIMEOUT)
    finally:
        mp.close()

def extract_error(page):
    msgs = re.findall(
        r'<div[^>]*class="[^"]*(?:alert|error|danger|invalid)[^"]*"[^>]*>(.*?)</div>',
        page, re.S | re.I)
    clean = [re.sub(r'<[^>]+>', '', m).strip() for m in msgs]
    clean = [m for m in clean if m and len(m) < 300]
    hints = []
    low = page.lower()
    for kw in ["invalid voucher", "already used", "already registered",
               "invalid mobile", "verification failed", "expired",
               "invalid winning code", "correct winning code",
               "already redeemed", "voucher not found", "invalid code",
               "mobile number is already", "mobile already"]:
        if kw in low:
            hints.append(kw)
    return {"messages": list(set(clean))[:5], "hints": hints,
            "raw_len": len(page)}

def diagnose_redirect(s, location):
    try:
        r = s.get(location, headers={"referer": f"{BASE}/login"},
                  timeout=CHECK_TIMEOUT)
        return extract_error(r.text)
    except Exception as e:
        print(f"   [diag] {e}", flush=True)
        return None

# ═══════════════════════════════ CHECK LOGIC ═══════════════════════════════
VOUCHER_DEAD = [
    "winning code is already registered", "code is already registered",
    "code already registered", "voucher is already registered",
    "voucher already registered", "voucher already used",
    "voucher is already used", "winning code is already used",
    "invalid voucher", "invalid winning code", "correct winning code",
    "voucher expired", "code expired", "voucher not found",
    "code not found", "already redeemed", "already used", "invalid code",
    "not a valid", "not valid",
]
MOBILE_CONFLICT_HINTS = [
    "mobile number is already", "mobile already registered",
    "mobile is already", "already registered mobile",
    "this mobile is registered", "mobile already participated",
]

def _mark_mobile_result(mobile, ok):
    with STATE_LOCK:
        st = mobile_stats[mobile]
        if ok:
            st["success"] += 1
            st["fail"] = 0
        else:
            st["fail"] += 1
            st["last_fail"] = time.time()

def _pick_mobile(exclude=None):
    exclude = exclude or set()
    now = time.time()
    candidates = []
    for m in MOBILES_POOL:
        if m in exclude:
            continue
        st = mobile_stats[m]
        if st["fail"] >= MOBILE_FAIL_THRESHOLD and \
           (now - st["last_fail"]) < MOBILE_COOLDOWN_SECS:
            continue
        candidates.append(m)
    if not candidates:
        candidates = sorted(MOBILES_POOL,
                            key=lambda m: mobile_stats[m]["last_fail"])
        candidates = candidates[:1]
    candidates.sort(key=lambda m: mobile_stats[m]["success"], reverse=True)
    top = candidates[:3]
    return random.choice(top)

def _pick_name():
    return random.choice(NAMES_POOL)

def _single_http_attempt(voucher, mobile, name):
    global _consecutive_net_errors
    s = None
    try:
        s = curl_requests.Session(impersonate=IMPERSONATE)
        warm_session(s)

        token = solve_turnstile_with_retries()
        if not token:
            _mark_mobile_result(mobile, False)
            return ("ERROR", "turnstile solve failed after retries")

        r = submit_login(s, voucher, name, mobile, token)
        loc = r.headers.get("location", "")
        _consecutive_net_errors = 0

        if r.status_code == 303 and "/otp" in loc:
            _mark_mobile_result(mobile, True)
            return ("VALID", "voucher accepted → OTP page")

        diag = diagnose_redirect(s, loc or f"{BASE}/")
        combined = ""
        if diag:
            combined = (" ".join(diag["messages"]) + " " +
                        " ".join(diag["hints"])).lower()

        if any(h in combined for h in MOBILE_CONFLICT_HINTS):
            _mark_mobile_result(mobile, False)
            return ("ERROR_MOBILE_CONFLICT",
                    f"mobile '{mobile}' conflict")

        if any(kw in combined for kw in VOUCHER_DEAD):
            matched = [kw for kw in VOUCHER_DEAD if kw in combined]
            _mark_mobile_result(mobile, True)
            return ("DEAD", f"dead: {', '.join(matched[:3])}")

        _mark_mobile_result(mobile, False)
        return ("ERROR",
                f"unclassified status={r.status_code} "
                f"loc={loc} hints='{combined[:100]}'")

    except Exception as e:
        _consecutive_net_errors += 1
        if _consecutive_net_errors == 5:
            print(f"\n[⚠️] 5 consecutive network errors — site may be down\n", flush=True)
        return ("ERROR", f"{type(e).__name__}: {e}")
    finally:
        if s:
            try: s.close()
            except Exception: pass

def check_voucher_robust(voucher, pass_label="", force_recheck=True):
    voucher = voucher.strip().upper()

    if not force_recheck:
        with STATE_LOCK:
            if voucher in confirmed_valid:
                return ("VALID", "confirmed earlier", False)
            if voucher in confirmed_dead:
                return ("DEAD", confirmed_dead[voucher], False)

    tried_mobiles = set()
    last_info = "no attempts"

    for attempt in range(1, CHECK_ATTEMPTS_PER_PASS + 1):
        mobile = _pick_mobile(exclude=tried_mobiles)
        tried_mobiles.add(mobile)
        name = _pick_name()

        prefix = f"  [{pass_label}]" if pass_label else "  "
        print(f"{prefix} {voucher}  📱{mobile}  👤{name}  (try {attempt}/{CHECK_ATTEMPTS_PER_PASS})", flush=True)

        result, info = _single_http_attempt(voucher, mobile, name)
        last_info = info

        if result == "VALID":
            newly_saved = save_valid_voucher(voucher)
            with STATE_LOCK:
                confirmed_valid.add(voucher)
                stats["total"] += 1
                stats["valid"] += 1
            save_progress(voucher, "VALID", info)
            print(f"   ✅ VALID{'(new)' if newly_saved else ''} — {info}", flush=True)
            return ("VALID", info, newly_saved)

        if result == "DEAD":
            with STATE_LOCK:
                confirmed_dead[voucher] = info
                confirmed_valid.discard(voucher)
                stats["total"] += 1
                stats["dead"] += 1
            save_progress(voucher, "DEAD", info)
            print(f"   🛑 DEAD — {info}", flush=True)
            return ("DEAD", info, False)

        if result == "ERROR_MOBILE_CONFLICT":
            print(f"   🔄 mobile conflict — rotating", flush=True)
            continue

        print(f"   ⚠️  ERROR — {info}", flush=True)
        time.sleep(random.uniform(*INTER_REQUEST_DELAY))

    with STATE_LOCK:
        stats["total"] += 1
        stats["error"] += 1
    return ("ERROR", f"exhausted {CHECK_ATTEMPTS_PER_PASS} attempts (last: {last_info})", False)

# ═══════════════════════════════ RATE LIMITING ═══════════════════════════════
def rate_limit_ok(user_id, limit=None):
    if limit is None:
        limit = RATE_LIMIT_PER_USER_PER_MIN
    now = time.time()
    with STATE_LOCK:
        dq = user_request_times[user_id]
        while dq and now - dq[0] > 60:
            dq.popleft()
        if len(dq) >= limit:
            return (False, int(60 - (now - dq[0])) + 1)
        dq.append(now)
    return (True, 0)

def pending_inc(user_id):
    with STATE_LOCK:
        if pending_per_user[user_id] >= MAX_PENDING_PER_USER:
            return False
        pending_per_user[user_id] += 1
        return True

def pending_dec(user_id):
    with STATE_LOCK:
        if pending_per_user[user_id] > 0:
            pending_per_user[user_id] -= 1

def pending_count(user_id):
    with STATE_LOCK:
        return pending_per_user[user_id]

# ═══════════════════════════════ FORMAT (HTML, tap-to-copy) ═══════════════════════════════
def code_block(voucher):
    return f"<code>{html.escape(voucher)}</code>"

def esc(text):
    return html.escape(str(text))

def format_result(result, info, voucher, cached=False):
    emoji = {"VALID": "✅", "DEAD": "🛑", "ERROR": "⚠️"}.get(result, "❓")
    label = {"VALID": "VALID / WORKING",
             "DEAD": "DEAD (used / invalid / expired)",
             "ERROR": "ERROR"}.get(result, result)
    tail = "  <i>(cached)</i>" if cached else ""
    return (f"{emoji} <b>{esc(label)}</b>\n\n"
            f"🎟 {code_block(voucher)}\n"
            f"📝 {esc(info)}{tail}")

def collect_vouchers_from_text(blob):
    seen, out = set(), []
    for line in blob.splitlines():
        v = extract_voucher(line)
        if v and v not in seen:
            seen.add(v)
            out.append(v)
    return out

# ═══════════════════════════════ BOT MODE ═══════════════════════════════
def run_bot():
    import telebot

    if TELEGRAM_TOKEN.startswith("PASTE_"):
        print("❌ TELEGRAM_TOKEN set karo.", flush=True); return

    load_saved_valid()
    load_progress()

    bot = telebot.TeleBot(TELEGRAM_TOKEN, parse_mode="HTML")

    def safe_send(chat_id, text, **kwargs):
        try:
            return bot.send_message(chat_id, text, **kwargs)
        except Exception as e:
            print(f"[send fail→plain] {e}", flush=True)
            try:
                plain = re.sub(r'<[^>]+>', '', text)
                return bot.send_message(chat_id, plain, **kwargs)
            except Exception as e2:
                print(f"[send fail final] {e2}", flush=True); return None

    def safe_reply(m, text, **kwargs):
        try:
            return bot.reply_to(m, text, **kwargs)
        except Exception as e:
            try:
                plain = re.sub(r'<[^>]+>', '', text)
                return bot.reply_to(m, plain, **kwargs)
            except Exception as e2:
                print(f"[reply fail final] {e2}", flush=True); return None

    def notify_admins_valid(voucher, info, source_user):
        with STATE_LOCK:
            admins = set(known_admins)
        text = (f"🎉 <b>VALID VOUCHER FOUND!</b>\n"
                f"━━━━━━━━━━━━━━━━━━━━━━\n"
                f"🎟 Voucher : {code_block(voucher)}\n"
                f"📝 Info    : {esc(info)}\n"
                f"👤 By user : <code>{esc(source_user)}</code>\n"
                f"🕐 Time    : {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n"
                f"💾 Saved to: <code>{VALID_FILE}</code>")
        for a in admins:
            safe_send(a, text)

    def is_admin(uid):
        with STATE_LOCK:
            return uid in known_admins

    @bot.message_handler(commands=["start", "help"])
    def _start(m):
        with STATE_LOCK:
            users_seen.add(m.from_user.id)
        safe_reply(m,
            "🎁 <b>GoldDrop Voucher Checker — FAST & RESILIENT EDITION</b>\n\n"
            "Bhejo:\n"
            "• Voucher code (e.g. <code>7V4FVBX9FKHC</code>)\n"
            "• Ya poora 'Success! Your Reward Code is ...' message\n"
            "• Ya .txt file (bulk, 10000 tak)\n\n"
            "🔁 Same code dubara bhejne par bhi fresh live check hota hai.\n"
            "⚡ Faster worker pipeline + auto-retry on errors.\n"
            f"💾 Har VALID voucher auto-save → <code>{VALID_FILE}</code>\n\n"
            "Commands:\n"
            "/stats — global stats\n"
            "/queue — your pending count\n"
            "/unresolved — download ERROR list (admin)")

    @bot.message_handler(commands=["stats"])
    def _stats(m):
        with STATE_LOCK:
            s = dict(stats)
            users = len(users_seen)
            pend = sum(pending_per_user.values())
            valid_n = len(confirmed_valid)
            dead_n = len(confirmed_dead)
        with valid_file_lock:
            saved_n = len(saved_valid)
        safe_reply(m,
            f"📊 <b>Global Stats</b>\n"
            f"━━━━━━━━━━━━━━━━━\n"
            f"Total    : {s['total']}\n"
            f"✅ VALID  : {s['valid']}  (unique: {valid_n})\n"
            f"🛑 DEAD   : {s['dead']}  (unique: {dead_n})\n"
            f"⚠️ ERROR  : {s['error']}\n"
            f"👥 Users  : {users}\n"
            f"⏳ Pending: {pend}\n"
            f"💾 Saved valid: {saved_n}")

    @bot.message_handler(commands=["queue"])
    def _queue(m):
        with STATE_LOCK:
            pend = dict(pending_per_user)
        safe_reply(m,
            f"⏳ <b>Queue</b>\n"
            f"Global pending: {sum(pend.values())}\n"
            f"Your pending  : {pend.get(m.from_user.id, 0)}")

    @bot.message_handler(commands=["unresolved"])
    def _unresolved(m):
        if not is_admin(m.from_user.id):
            safe_reply(m, "❌ Admin only"); return
        if not Path(ERRORS_FILE).exists():
            safe_reply(m, "🎉 No unresolved errors!"); return
        try:
            with open(ERRORS_FILE, "rb") as f:
                bot.send_document(m.chat.id, f, caption=f"⚠️ Unresolved errors")
        except Exception as e:
            safe_reply(m, f"❌ {esc(e)}")

    @bot.message_handler(commands=["valid"])
    def _valid(m):
        if not is_admin(m.from_user.id):
            safe_reply(m, "❌ Admin only"); return
        with valid_file_lock:
            if not saved_valid:
                safe_reply(m, "📭 Koi VALID voucher saved nahi hai abhi.")
                return
            n = len(saved_valid)
            try:
                with open(VALID_FILE, "rb") as f:
                    bot.send_document(m.chat.id, f,
                                      caption=f"✅ {n} VALID vouchers | {VALID_FILE}")
            except Exception as e:
                safe_reply(m, f"❌ {esc(e)}")

    @bot.message_handler(content_types=["text"])
    def _text(m):
        with STATE_LOCK:
            users_seen.add(m.from_user.id)

        v = extract_voucher(m.text)
        if not v:
            safe_reply(m, "❌ Message me koi voucher nahi mila."); return

        if not pending_inc(m.from_user.id):
            safe_reply(m, f"❌ Bahut zyada pending ({MAX_PENDING_PER_USER}). Thoda ruko."); return

        ok, wait_s = rate_limit_ok(m.from_user.id)
        if not ok:
            pending_dec(m.from_user.id)
            safe_reply(m, f"⏱ Rate limit — {wait_s}s baad try karo."); return

        safe_reply(m, f"🔍 Checking: {code_block(v)}\n(Fast mode active)")

        def worker():
            try:
                result, info, newly_saved = check_voucher_robust(
                    v, pass_label="single", force_recheck=True
                )
                safe_send(m.chat.id, format_result(result, info, v))
                if result == "VALID" and newly_saved:
                    notify_admins_valid(v, info, m.from_user.id)
            except Exception as e:
                safe_send(m.chat.id, f"❌ Error: <code>{esc(e)}</code>")
            finally:
                pending_dec(m.from_user.id)

        executor.submit(worker)

    @bot.message_handler(content_types=["document"])
    def _doc(m):
        with STATE_LOCK:
            users_seen.add(m.from_user.id)

        try:
            fi = bot.get_file(m.document.file_id)
            raw = bot.download_file(fi.file_path)
            text = raw.decode("utf-8", errors="ignore")
        except Exception as e:
            safe_reply(m, f"❌ File read nahi hui: {esc(e)}"); return

        vouchers = collect_vouchers_from_text(text)
        if not vouchers:
            safe_reply(m, "❌ File me koi voucher nahi mila."); return
        if len(vouchers) > MAX_BULK_SIZE:
            safe_reply(m, f"❌ {len(vouchers)} vouchers, max {MAX_BULK_SIZE}."); return

        safe_reply(m,
            f"🔍 <b>{len(vouchers)}</b> vouchers queued\n"
            f"⚡ Fast & resilient mode ({MAX_WORKERS} workers)\n"
            f"💾 VALID auto-save → <code>{VALID_FILE}</code>")

        def bulk_worker():
            try:
                total = len(vouchers)
                results = []
                unresolved = []

                safe_send(m.chat.id, f"▶️ <b>Pass 1/{1+ERROR_RETRY_PASSES}</b> — {total} vouchers")
                queue = deque(vouchers)
                in_flight = {}

                def submit_one():
                    ok, wait_s = rate_limit_ok(m.from_user.id, RATE_LIMIT_BULK_PER_MIN)
                    if not ok:
                        time.sleep(min(wait_s, 3)); return False
                    try:
                        v = queue.popleft()
                    except IndexError:
                        return False
                    if not pending_inc(m.from_user.id):
                        time.sleep(1); return False
                    f = executor.submit(check_voucher_robust, v, "P1", True)
                    in_flight[f] = v
                    return True

                while len(in_flight) < BULK_PARALLEL:
                    if not submit_one(): break

                completed = 0
                while in_flight:
                    done, _ = wait(list(in_flight.keys()), return_when=FIRST_COMPLETED)
                    for f in done:
                        v = in_flight.pop(f)
                        try:
                            r, info, newly_saved = f.result()
                        except Exception as e:
                            r, info, newly_saved = "ERROR", str(e), False
                        pending_dec(m.from_user.id)
                        results.append((v, r, info))
                        completed += 1
                        if r == "ERROR":
                            unresolved.append(v)
                        elif r == "VALID" and newly_saved:
                            notify_admins_valid(v, info, m.from_user.id)
                        if completed % 20 == 0:
                            with valid_file_lock:
                                sv = len(saved_valid)
                            safe_send(m.chat.id,
                                f"⏳ {completed}/{total} | 💾 {sv} VALID | "
                                f"⚠️ {len(unresolved)} need-retry")
                        while len(in_flight) < BULK_PARALLEL:
                            if not submit_one(): break

                for pass_num in range(1, ERROR_RETRY_PASSES + 1):
                    if not unresolved:
                        break
                    to_retry = list(unresolved)
                    unresolved = []
                    safe_send(m.chat.id,
                        f"🔁 <b>Pass {pass_num+1}/{1+ERROR_RETRY_PASSES}</b> — "
                        f"{len(to_retry)} unresolved vouchers")

                    queue = deque(to_retry)
                    in_flight = {}

                    while len(in_flight) < BULK_PARALLEL:
                        if not queue: break
                        v = queue.popleft()
                        f = executor.submit(check_voucher_robust, v, f"P{pass_num+1}", True)
                        in_flight[f] = v

                    retry_done = 0
                    while in_flight:
                        done, _ = wait(list(in_flight.keys()), return_when=FIRST_COMPLETED)
                        for f in done:
                            v = in_flight.pop(f)
                            try:
                                r, info, newly_saved = f.result()
                            except Exception as e:
                                r, info, newly_saved = "ERROR", str(e), False
                            retry_done += 1
                            results = [(rv, (r if rv == v else rr), (info if rv == v else ri))
                                       for rv, rr, ri in results]
                            if r == "ERROR":
                                unresolved.append(v)
                            elif r == "VALID" and newly_saved:
                                notify_admins_valid(v, info, m.from_user.id)
                            if retry_done % 10 == 0:
                                safe_send(m.chat.id,
                                    f"  🔁 Pass {pass_num+1}: {retry_done}/{len(to_retry)} "
                                    f"| still-unresolved: {len(unresolved)}")
                            while len(in_flight) < BULK_PARALLEL and queue:
                                v2 = queue.popleft()
                                f2 = executor.submit(check_voucher_robust, v2, f"P{pass_num+1}", True)
                                in_flight[f2] = v2

                valid = sum(1 for _, r, _ in results if r == "VALID")
                dead  = sum(1 for _, r, _ in results if r == "DEAD")
                err   = sum(1 for _, r, _ in results if r == "ERROR")

                with valid_file_lock:
                    saved_total = len(saved_valid)

                if unresolved:
                    try:
                        Path(ERRORS_FILE).write_text(
                            "\n".join(unresolved) + "\n", encoding="utf-8")
                    except Exception:
                        pass

                summary = (f"✅ <b>Done!</b> {len(results)} checked\n"
                           f"━━━━━━━━━━━━━━━━━━━━━━\n"
                           f"✅ VALID: {valid}\n"
                           f"🛑 DEAD : {dead}\n"
                           f"⚠️ ERROR: {err}\n"
                           f"💾 Total in <code>{VALID_FILE}</code>: {saved_total}")
                if unresolved:
                    summary += f"\n📄 {len(unresolved)} still unresolved → {ERRORS_FILE}"

                valid_list = [v for v, r, _ in results if r == "VALID"]
                if valid_list:
                    summary += "\n\n🎉 <b>VALID vouchers</b>:\n"
                    summary += "\n".join(code_block(x) for x in valid_list[:50])
                    if len(valid_list) > 50:
                        summary += f"\n... +{len(valid_list)-50} more (use /valid)"

                safe_send(m.chat.id, summary)

                body = "\n".join(f"{v} | {r} | {msg}" for v, r, msg in results)
                buf = io.BytesIO(body.encode("utf-8"))
                buf.name = f"golddrop_results_{int(time.time())}.txt"
                try:
                    bot.send_document(m.chat.id, buf,
                                      caption=f"📄 {len(results)} results | ✅ {valid} VALID")
                except Exception as e:
                    safe_send(m.chat.id, f"⚠️ Results file fail: {esc(e)}")

            except Exception as e:
                safe_send(m.chat.id, f"❌ Bulk fail: <code>{esc(e)}</code>")

        threading.Thread(target=bulk_worker, daemon=True).start()

    print("🤖 Bot polling start (FAST & RESILIENT mode)", flush=True)
    print(f"   Workers={MAX_WORKERS}  CFSOLVE_CONCURRENCY={CFSOLVE_CONCURRENCY}", flush=True)
    print(f"   Binary={_resolve_cfsolve_bin()}", flush=True)
    print(f"   Profile={_resolve_profile_path()}", flush=True)
    print(f"   Mobiles in pool: {len(MOBILES_POOL)}", flush=True)
    print(f"   Valid file: {os.path.abspath(VALID_FILE)}", flush=True)
    while True:
        try:
            bot.infinity_polling(timeout=25, long_polling_timeout=15, skip_pending=True)
        except KeyboardInterrupt:
            print("\n👋 Bot stopped.", flush=True)
            break
        except Exception as e:
            print(f"[polling restart] {e}", flush=True)
            traceback.print_exc()
            time.sleep(2)

# ═══════════════════════════════ CLI MODE ═══════════════════════════════
def run_bulk_file(input_path, output_path=RESULTS_FILE):
    load_saved_valid()
    load_progress()

    text = Path(input_path).read_text(encoding="utf-8", errors="ignore")
    vouchers = collect_vouchers_from_text(text)
    if not vouchers:
        print("❌ File me koi voucher nahi mila.", flush=True); return []

    print(f"📄 {len(vouchers)} vouchers — live checking enabled", flush=True)
    all_results = []

    print(f"\n▶️ PASS 1 — {len(vouchers)} vouchers @ {MAX_WORKERS} workers\n", flush=True)
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
        futs = {ex.submit(check_voucher_robust, v, "P1", True): v for v in vouchers}
        done = 0
        for f in as_completed(futs):
            v = futs[f]
            try:
                r, info, _ = f.result()
            except Exception as e:
                r, info = "ERROR", str(e)
            all_results.append((v, r, info))
            done += 1
            if done % 10 == 0:
                with valid_file_lock:
                    sv = len(saved_valid)
                print(f"   progress: {done}/{len(vouchers)} | 💾 {sv} VALID", flush=True)

    unresolved = [v for v, r, _ in all_results if r == "ERROR"]
    for pass_num in range(1, ERROR_RETRY_PASSES + 1):
        if not unresolved: break
        print(f"\n🔁 PASS {pass_num+1} — retrying {len(unresolved)} unresolved\n", flush=True)
        retry_results = {}
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
            futs = {ex.submit(check_voucher_robust, v, f"P{pass_num+1}", True): v
                    for v in unresolved}
            for f in as_completed(futs):
                v = futs[f]
                try:
                    r, info, _ = f.result()
                except Exception as e:
                    r, info = "ERROR", str(e)
                retry_results[v] = (r, info)
        all_results = [(v, *retry_results.get(v, (r, i))) if v in retry_results
                       else (v, r, i) for v, r, i in all_results]
        unresolved = [v for v, r, _ in all_results if r == "ERROR"]

    order = {v: i for i, v in enumerate(vouchers)}
    all_results.sort(key=lambda x: order.get(x[0], 10**9))

    with open(output_path, "w", encoding="utf-8") as f:
        for v, r, m in all_results:
            f.write(f"{v} | {r} | {m}\n")

    unresolved = [v for v, r, _ in all_results if r == "ERROR"]
    if unresolved:
        Path(ERRORS_FILE).write_text("\n".join(unresolved) + "\n", encoding="utf-8")

    valid = sum(1 for _, r, _ in all_results if r == "VALID")
    dead  = sum(1 for _, r, _ in all_results if r == "DEAD")
    err   = sum(1 for _, r, _ in all_results if r == "ERROR")

    with valid_file_lock:
        saved_n = len(saved_valid)

    print(f"\n{'═'*55}", flush=True)
    print(f"  ✅ VALID   : {valid}", flush=True)
    print(f"  🛑 DEAD    : {dead}", flush=True)
    print(f"  ⚠️  ERROR   : {err}", flush=True)
    print(f"  💾 Saved   : {VALID_FILE} (total {saved_n})", flush=True)
    if err:
        print(f"  📄 Unresolved → {ERRORS_FILE}", flush=True)
    print(f"{'═'*55}\n", flush=True)

    if valid:
        print("VALID vouchers:", flush=True)
        for v, r, _ in all_results:
            if r == "VALID":
                print(f"  ✅ {v}", flush=True)

    return all_results

def main():
    try:
        mode = sys.argv[1].lower() if len(sys.argv) > 1 else "bot"
        if mode == "bot":
            if not _resolve_cfsolve_bin():
                print(f"❌ cfsolve/challenge binary nahi mila (CFSOLVE_DIR={CFSOLVE_DIR}).", flush=True); sys.exit(1)
            if not _resolve_profile_path():
                print(f"❌ profile JSON nahi mila (CFSOLVE_DIR={CFSOLVE_DIR}).", flush=True); sys.exit(1)
            run_bot()
        elif mode == "file":
            if len(sys.argv) < 3:
                print("❌ Usage: python checker.py file input.txt [output.txt]", flush=True); sys.exit(1)
            outp = sys.argv[3] if len(sys.argv) > 3 else RESULTS_FILE
            run_bulk_file(sys.argv[2], outp)
        else:
            print("Usage:\n  python checker.py bot\n  python checker.py file input.txt [output.txt]", flush=True)
    except Exception:
        traceback.print_exc(file=sys.stdout)
        sys.stdout.flush()
        sys.exit(1)

if __name__ == "__main__":
    main()
