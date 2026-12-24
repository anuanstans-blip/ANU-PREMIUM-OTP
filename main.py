import asyncio
import html
import json
import logging
import os
import random
import re
import time
import unicodedata
import httpx
import pyotp
from keep_alive import keep_alive
from supabase import create_client, Client
from telegram import (
    CopyTextButton,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    KeyboardButton,
    ReplyKeyboardMarkup,
    Update,
)
from telegram.error import BadRequest, Forbidden, RetryAfter
from telegram.ext import (
    ApplicationBuilder,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

# --- Configuration via Environment Variables ---
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip(' "\'')

_admin_raw = os.getenv("ADMIN_ID", "0").strip(' "\'')
ADMIN_ID = int(_admin_raw) if _admin_raw.isdigit() else 0

_channel_raw = os.getenv("CHANNEL_CHAT_ID", "0").strip(' "\'')
CHANNEL_CHAT_ID = int(_channel_raw) if _channel_raw.lstrip("-").isdigit() else 0

CHANNEL_URL = os.getenv("CHANNEL_URL", "https://t.me/").strip(' "\'')

SLV_API_KEY = os.getenv("SLV_API_KEY", "").strip(' "\'')
SLV_BASE_URL = os.getenv("SLV_BASE_URL", "https://slvirtualnumber.com").strip(' "\'')

SUPPORT_USERNAME = os.getenv("SUPPORT_USERNAME", "@anstans").strip(' "\'')

SUPABASE_URL = os.getenv("SUPABASE_URL", "").strip(' "\'')
SUPABASE_KEY = os.getenv("SUPABASE_KEY", "").strip(' "\'')

_groups_raw = os.getenv("BROADCAST_GROUP_IDS", "").strip(' "\'')
known_group_ids: set[int] = {
    int(gid.strip())
    for gid in _groups_raw.split(",")
    if gid.strip().lstrip("-").isdigit()
}


def _load_force_join_chats() -> list[dict]:
    raw = os.getenv("FORCE_JOIN_CHATS", "").strip(' "\'')
    parsed: list[dict] = []
    if not raw:
        return parsed
    if raw.startswith("["):
        try:
            items = json.loads(raw)
            if isinstance(items, list):
                for idx, item in enumerate(items, start=1):
                    if not isinstance(item, dict):
                        continue
                    cid_raw = str(item.get("chat_id", "")).strip()
                    if not cid_raw:
                        continue
                    cid = int(cid_raw) if cid_raw.lstrip("-").isdigit() else cid_raw
                    url = str(
                        item.get("url")
                        or (f"https://t.me/{cid_raw.lstrip('@')}" if isinstance(cid, str) else "")
                    ).strip()
                    title = str(item.get("title") or f"Channel / Group {idx}").strip()
                    if url:
                        parsed.append({"chat_id": cid, "url": url, "title": title})
        except Exception as e:
            logging.error(f"Failed to parse FORCE_JOIN_CHATS JSON: {e}")
    else:
        for idx, entry in enumerate(raw.split(";"), start=1):
            entry = entry.strip()
            if not entry:
                continue
            parts_e = [p.strip() for p in entry.split("|")]
            cid_raw = parts_e[0]
            if not cid_raw:
                continue
            cid = int(cid_raw) if cid_raw.lstrip("-").isdigit() else cid_raw
            url = parts_e[1] if len(parts_e) > 1 and parts_e[1] else (
                f"https://t.me/{cid_raw.lstrip('@')}" if isinstance(cid, str) else ""
            )
            title = parts_e[2] if len(parts_e) > 2 and parts_e[2] else f"Channel / Group {idx}"
            if url:
                parsed.append({"chat_id": cid, "url": url, "title": title})
    return parsed


FORCE_JOIN_CHATS: list[dict] = _load_force_join_chats()
FORCE_JOIN_ALLOWED_STATUSES = {"creator", "administrator", "member"}

supabase: Client = create_client(SUPABASE_URL, SUPABASE_KEY) if SUPABASE_URL and SUPABASE_KEY else None

logging.basicConfig(
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    level=logging.INFO,
)

# --- Global State & Async Queue ---
active_allocations: dict[str, dict] = {}
_allocations_lock = asyncio.Lock()
seen_messages: set[str] = set()
seen_message_ids: set[str] = set()
MAX_SEEN_SIZE = 5000

COUNTRY_BROADCAST_COOLDOWN_SECONDS = 1800.0
last_country_broadcast_at: dict[str, float] = {}
_country_broadcast_lock = asyncio.Lock()

otp_dispatch_queue: asyncio.Queue = asyncio.Queue()

fake_otp_settings = {
    "enabled": False,
    "interval": 15,
}

DEFAULT_RANGES_SLV = [
    {
        "service": "WhatsApp",
        "country": "Italy",
        "country_code": "IT",
        "flag": "🇮🇹",
        "range": "39324",
        "tag": "SLVN-ITA-1",
        "provider": "slvirtual",
    },
]

# --- Comprehensive World Country & Flag Map ---
COUNTRY_FLAG_MAP = {
    "haiti": ("Haiti", "🇭🇹"), "hait": ("Haiti", "🇭🇹"), "ht": ("Haiti", "🇭🇹"), "509": ("Haiti", "🇭🇹"),
    "italy": ("Italy", "🇮🇹"), "it": ("Italy", "🇮🇹"), "39": ("Italy", "🇮🇹"),
    "ethiopia": ("Ethiopia", "🇪🇹"), "et": ("Ethiopia", "🇪🇹"), "251": ("Ethiopia", "🇪🇹"),
    "usa": ("United States", "🇺🇸"), "united states": ("United States", "🇺🇸"), "us": ("United States", "🇺🇸"), "1": ("United States", "🇺🇸"),
    "uk": ("United Kingdom", "🇬🇧"), "united kingdom": ("United Kingdom", "🇬🇧"), "gb": ("United Kingdom", "🇬🇧"), "44": ("United Kingdom", "🇬🇧"),
    "nigeria": ("Nigeria", "🇳🇬"), "ng": ("Nigeria", "🇳🇬"), "234": ("Nigeria", "🇳🇬"),
    "kenya": ("Kenya", "🇰🇪"), "ke": ("Kenya", "🇰🇪"), "254": ("Kenya", "🇰🇪"),
    "ghana": ("Ghana", "🇬🇭"), "gh": ("Ghana", "🇬🇭"), "233": ("Ghana", "🇬🇭"),
    "egypt": ("Egypt", "🇪🇬"), "eg": ("Egypt", "🇪🇬"), "20": ("Egypt", "🇪🇬"),
    "india": ("India", "🇮🇳"), "in": ("India", "🇮🇳"), "91": ("India", "🇮🇳"),
    "indonesia": ("Indonesia", "🇮🇩"), "id": ("Indonesia", "🇮🇩"), "62": ("Indonesia", "🇮🇩"),
    "philippines": ("Philippines", "🇵🇭"), "ph": ("Philippines", "🇵🇭"), "63": ("Philippines", "🇵🇭"),
    "brazil": ("Brazil", "🇧🇷"), "br": ("Brazil", "🇧🇷"), "55": ("Brazil", "🇧🇷"),
    "germany": ("Germany", "🇩🇪"), "de": ("Germany", "🇩🇪"), "49": ("Germany", "🇩🇪"),
    "france": ("France", "🇫🇷"), "fr": ("France", "🇫🇷"), "33": ("France", "🇫🇷"),
    "spain": ("Spain", "🇪🇸"), "es": ("Spain", "🇪🇸"), "34": ("Spain", "🇪🇸"),
    "canada": ("Canada", "🇨🇦"), "ca": ("Canada", "🇨🇦"),
    "russia": ("Russia", "🇷🇺"), "ru": ("Russia", "🇷🇺"), "7": ("Russia", "🇷🇺"),
    "turkey": ("Turkey", "🇹🇷"), "turkiye": ("Turkey", "🇹🇷"), "tr": ("Turkey", "🇹🇷"), "90": ("Turkey", "🇹🇷"),
    "vietnam": ("Vietnam", "🇻🇳"), "vn": ("Vietnam", "🇻🇳"), "84": ("Vietnam", "🇻🇳"),
    "pakistan": ("Pakistan", "🇵🇰"), "pk": ("Pakistan", "🇵🇰"), "92": ("Pakistan", "🇵🇰"),
    "bangladesh": ("Bangladesh", "🇧🇩"), "bd": ("Bangladesh", "🇧🇩"), "880": ("Bangladesh", "🇧🇩"),
    "south africa": ("South Africa", "🇿🇦"), "za": ("South Africa", "🇿🇦"), "27": ("South Africa", "🇿🇦"),
    "morocco": ("Morocco", "🇲🇦"), "ma": ("Morocco", "🇲🇦"), "212": ("Morocco", "🇲🇦"),
    "uae": ("United Arab Emirates", "🇦🇪"), "united arab emirates": ("United Arab Emirates", "🇦🇪"), "ae": ("United Arab Emirates", "🇦🇪"), "971": ("United Arab Emirates", "🇦🇪"),
    "saudi arabia": ("Saudi Arabia", "🇸🇦"), "sa": ("Saudi Arabia", "🇸🇦"), "966": ("Saudi Arabia", "🇸🇦"),
    "mexico": ("Mexico", "🇲🇽"), "mx": ("Mexico", "🇲🇽"), "52": ("Mexico", "🇲🇽"),
    "colombia": ("Colombia", "🇨🇴"), "co": ("Colombia", "🇨🇴"), "57": ("Colombia", "🇨🇴"),
    "argentina": ("Argentina", "🇦🇷"), "ar": ("Argentina", "🇦🇷"), "54": ("Argentina", "🇦🇷"),
    "peru": ("Peru", "🇵🇪"), "pe": ("Peru", "🇵🇪"), "51": ("Peru", "🇵🇪"),
    "chile": ("Chile", "🇨🇱"), "cl": ("Chile", "🇨🇱"), "56": ("Chile", "🇨🇱"),
    "venezuela": ("Venezuela", "🇻🇪"), "ve": ("Venezuela", "🇻🇪"), "58": ("Venezuela", "🇻🇪"),
    "dominican republic": ("Dominican Republic", "🇩🇴"), "do": ("Dominican Republic", "🇩🇴"), "1809": ("Dominican Republic", "🇩🇴"),
    "jamaica": ("Jamaica", "🇯🇲"), "jm": ("Jamaica", "🇯🇲"), "1876": ("Jamaica", "🇯🇲"),
}

PREFIX_TO_ISO2 = {k: v[1] for k, v in COUNTRY_FLAG_MAP.items() if k.isdigit()}
for _k, (_cname, _flag) in COUNTRY_FLAG_MAP.items():
    if len(_flag) == 2 and all(0x1F1E6 <= ord(ch) <= 0x1F1FF for ch in _flag):
        _iso = chr(ord(_flag[0]) - 0x1F1E6 + ord("A")) + chr(ord(_flag[1]) - 0x1F1E6 + ord("A"))
        if _k.isdigit():
            PREFIX_TO_ISO2[_k] = _iso


def normalize_iso_country_code(raw_cc: str, country_text: str = "", phone_or_range: str = "") -> str:
    cc = re.sub(r"[^A-Za-z]", "", (raw_cc or "").strip()).upper()
    if len(cc) == 2:
        return cc
    low_c = (country_text or "").strip().lower()
    if low_c in COUNTRY_FLAG_MAP:
        _, flag = COUNTRY_FLAG_MAP[low_c]
        if len(flag) == 2:
            return chr(ord(flag[0]) - 0x1F1E6 + ord("A")) + chr(ord(flag[1]) - 0x1F1E6 + ord("A"))
    digits = re.sub(r"\\D", "", raw_cc or phone_or_range or "")
    for p in sorted(PREFIX_TO_ISO2.keys(), key=len, reverse=True):
        if digits.startswith(p):
            return PREFIX_TO_ISO2[p]
    return ""


def normalize_flag(raw_flag: str | None, country_text: str = "", country_code: str = "", phone_or_range: str = "") -> str:
    f = (raw_flag or "").strip()
    if len(f) == 2 and all(0x1F1E6 <= ord(ch) <= 0x1F1FF for ch in f):
        return f
    if f and f != "🌐" and not f.isascii():
        return f
    for candidate in (country_code, country_text):
        key = (candidate or "").strip().lower()
        if key in COUNTRY_FLAG_MAP:
            return COUNTRY_FLAG_MAP[key][1]
    digits_only = re.sub(r"\\D", "", phone_or_range or "")
    for prefix in sorted([k for k in COUNTRY_FLAG_MAP if k.isdigit()], key=len, reverse=True):
        if digits_only.startswith(prefix):
            return COUNTRY_FLAG_MAP[prefix][1]
    return "🌐"


def auto_detect_country_and_flag(
    country_text: str,
    phone_or_range: str,
    country_code: str = "",
    raw_flag: str = "",
) -> tuple[str, str]:
    for candidate in (country_text, country_code):
        text_clean = (candidate or "").strip().lower()
        if text_clean in COUNTRY_FLAG_MAP and not text_clean.isdigit():
            c_name, mapped_flag = COUNTRY_FLAG_MAP[text_clean]
            return c_name, normalize_flag(raw_flag, c_name, country_code, phone_or_range) or mapped_flag
    digits_only = re.sub(r"\\D", "", phone_or_range or "")
    for prefix in sorted([k for k in COUNTRY_FLAG_MAP if k.isdigit()], key=len, reverse=True):
        if digits_only.startswith(prefix):
            c_name, mapped_flag = COUNTRY_FLAG_MAP[prefix]
            return c_name, normalize_flag(raw_flag, c_name, country_code, phone_or_range) or mapped_flag
    c_name = country_text.strip() if country_text else "Unknown"
    return c_name, normalize_flag(raw_flag, c_name, country_code, phone_or_range)


def mask_phone_number(phone: str) -> str:
    digits = re.sub(r"\\D", "", phone or "")
    if len(digits) >= 9:
        return f"{digits[:3]}{digits[3:6]}ⒶⓃⓊ{digits[-2:]}"
    if len(digits) >= 6:
        return f"{digits[:3]}ANU{digits[-2:]}"
    return phone or ""


def decode_garbled_sms(sms_text: str) -> str:
    text = str(sms_text or "")
    if not text or not any(ord(ch) > 127 for ch in text):
        return text
    try:
        decoded = text.encode("utf-16-be").decode("latin-1", errors="ignore").strip()
        if decoded:
            printable_ratio = sum(1 for c in decoded if c.isalnum() or c.isspace() or c in "#:.-+/") / len(decoded)
            if printable_ratio >= 0.7 and any(ch.isalnum() for ch in decoded):
                return decoded
    except Exception:
        pass
    return text


def extract_code(message_text: str) -> str:
    s = decode_garbled_sms(message_text or "").strip()
    if not s:
        return "No code found"
    tagged_match = re.search(
        r"(?:<#>\s*|code(?:\s+is)?[\s:]+|otp(?:\s+is)?[\s:]+)(\d{4,12})(?!\d)",
        s,
        flags=re.IGNORECASE,
    )
    if tagged_match:
        return tagged_match.group(1)
    scrubbed = re.sub(r"https?://\S+|www\.\S+|(?<!\S)[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}(?!\S)", " ", s)
    scrubbed = re.sub(r"(?<![A-Za-z0-9_])[A-Za-z0-9+/=]{8,}(?![A-Za-z0-9_])", " ", scrubbed)
    for m in re.finditer(r"(?<!\d)(\d{2,6})[\s\-–—]+(\d{2,6})(?!\d)", scrubbed):
        joined = f"{m.group(1)}{m.group(2)}"
        if 4 <= len(joined) <= 12:
            return joined
    match = re.search(r"(?<!\d)\d{4,12}(?!\d)", scrubbed)
    return match.group(0) if match else "No code found"


def format_dm_otp_message(phone_number: str, country_name: str = "", flag_icon: str = "", country_code: str = "") -> str:
    _, resolved_flag = auto_detect_country_and_flag(country_name, phone_number, country_code, flag_icon)
    flag_prefix = f"{resolved_flag} " if (resolved_flag and resolved_flag != "🌐") else ""
    return f"📱 {flag_prefix}`{phone_number}`"


def format_otp_detail_line(sender: str, msg_text: str) -> str:
    raw = decode_garbled_sms(msg_text or "").strip()
    lower_msg = raw.lower()
    lower_sender = (sender or "").strip().lower()
    is_facebook = any(k in lower_msg for k in ("facebook", "messenger", "m.facebook.com", "fb-")) or any(
        k in lower_sender for k in ("fb", "facebook", "messenger")
    )
    if is_facebook:
        if "laz+nxcarlw" in lower_msg:
            return "📱 Facebook official"
        if "jmnxnpjfprl" in lower_msg:
            return "📱 Massanger"
        if "h29q+fsn4sr" in lower_msg:
            return "🔹 Fb lite"
        if any(k in lower_msg for k in ("m.facebook.com", "fb-", "browser", "hbx", "fast account", "confirmation code", "code", "<#>")):
            return "🌐 Web app"
    is_instagram = any(k in lower_msg for k in ("instagram", "gddgcwrwhvm", "siyrxkrru1t")) or lower_sender in ("ig", "insta", "instagram")
    if is_instagram:
        if "gddgcwrwhvm" in lower_msg:
            return "🔹 IG Lite apk"
        if "siyrxkrru1t" in lower_msg:
            return "📱 IG Oficial apk"
    cleaned = " ".join(raw.split())
    return cleaned if cleaned else "OTP Received"


def detect_message_language(text: str) -> str:
    s = decode_garbled_sms(text or "").strip()
    if not s:
        return "Unknown"
    if re.search(r"[\u1200-\u137F]", s):
        return "Amharic"
    if re.search(r"[\u0600-\u06FF]", s):
        return "Arabic"
    if re.search(r"[\u0400-\u04FF]", s):
        return "Russian"
    if re.search(r"[\u4E00-\u9FFF]", s):
        return "Chinese"
    lower = unicodedata.normalize("NFKD", s.lower())
    if any(w in lower for w in ("votre", "compte", "code")):
        return "French"
    if any(w in lower for w in ("codigo", "cuenta")):
        return "Spanish"
    return "English"


FIRST_NAMES_1000 = ["Getu", "Noah", "Ethan", "Emma", "Sophia", "Olivia", "Liam", "Ava"]
LAST_NAMES_1000 = ["Geremew", "Williams", "Jones", "Smith", "Brown", "Taylor", "Anderson", "Bekele"]


def generate_random_english_name() -> tuple[str, str]:
    return random.choice(FIRST_NAMES_1000), random.choice(LAST_NAMES_1000)


BUTTON_STYLES = ("success", "primary", "danger")


def random_btn_style() -> str:
    return random.choice(BUTTON_STYLES)


def _sanitize_button_url(raw_url: str | None) -> str | None:
    u = (raw_url or "").strip()
    if not u:
        return None
    if u.startswith(("https://", "http://", "tg://")):
        return u
    if u.startswith("@") and len(u) > 1:
        return f"https://t.me/{u[1:]}"
    return None


class SLVirtualNumberClient:
    def __init__(self, api_key: str, base_url: str = "https://slvirtualnumber.com"):
        self.api_key = api_key
        self.base_url = (base_url or "https://slvirtualnumber.com").rstrip("/")
        self.headers = {
            "X-API-KEY": api_key,
            "Content-Type": "application/json",
            "Accept": "application/json",
        }
        self.client = httpx.AsyncClient(
            follow_redirects=True,
            timeout=httpx.Timeout(12.0, connect=8.0),
            limits=httpx.Limits(max_keepalive_connections=40, max_connections=150),
        )
        self.rate_limit_remaining: int | None = None
        self.rate_limit_reset: float | None = None
        self.rate_limit_until: float = 0.0

    def _update_rate_limits(self, resp: httpx.Response) -> None:
        rem = resp.headers.get("X-RateLimit-Remaining")
        if rem is not None and rem.isdigit():
            self.rate_limit_remaining = int(rem)
        reset = resp.headers.get("X-RateLimit-Reset")
        if reset:
            try:
                val = float(reset)
                self.rate_limit_reset = val if val > 1e9 else (time.time() + val)
            except ValueError:
                pass
        if resp.status_code == 429:
            retry_after = resp.headers.get("Retry-After")
            wait_sec = 10.0
            if retry_after:
                try:
                    wait_sec = max(1.0, float(retry_after))
                except ValueError:
                    pass
            elif self.rate_limit_reset:
                wait_sec = max(1.0, self.rate_limit_reset - time.time())
            self.rate_limit_until = max(self.rate_limit_until, time.monotonic() + wait_sec)

    async def _request(self, method: str, path: str, *, params: dict | None = None, json_body: dict | None = None) -> dict:
        now = time.monotonic()
        if now < self.rate_limit_until:
            return {"status": "error", "code": 429, "message": f"Rate limited ({self.rate_limit_until - now:.1f}s remaining)"}
        url = f"{self.base_url}{path}"
        try:
            resp = await self.client.request(method, url, headers=self.headers, params=params, json=json_body)
            self._update_rate_limits(resp)
            if resp.status_code == 200:
                return resp.json()
            try:
                payload = resp.json()
                msg = payload.get("message") if isinstance(payload, dict) else f"HTTP {resp.status_code}"
            except Exception:
                msg = f"HTTP {resp.status_code}"
            return {"status": "error", "code": resp.status_code, "message": msg}
        except Exception as e:
            return {"status": "error", "message": str(e)}

    async def get_balance(self) -> dict:
        return await self._request("GET", "/api/v1/developer/balance")

    async def rent_number(self, range_val: str = "", service: str = "ANY (All Services)", tag: str | None = None, country_code: str | None = None) -> dict:
        payload: dict = {"service": service or "ANY (All Services)"}
        if range_val:
            payload["rangePrefix"] = range_val
        if tag:
            payload["tag"] = tag
        if country_code:
            iso = normalize_iso_country_code(country_code)
            if iso:
                payload["countryCode"] = iso
        return await self._request("POST", "/api/v1/developer/rent", json_body=payload)

    async def check_otp(self, rental_id: str) -> dict:
        return await self._request("GET", f"/api/v1/developer/check-otp/{rental_id}")

    async def otp_monitor(self, limit: int = 100, service: str | None = None, tag: str | None = None, phone_number: str | None = None, since: str | None = None) -> dict:
        params: dict = {"limit": min(max(int(limit), 10), 100)}
        if service:
            params["service"] = service
        if tag:
            params["tag"] = tag
        if phone_number:
            params["phoneNumber"] = phone_number
        if since:
            params["since"] = since
        return await self._request("GET", "/api/v1/developer/otp-monitor", params=params)

    async def live_console(self, limit: int = 50) -> dict:
        return await self._request("GET", "/api/v1/developer/live-console", params={"limit": min(max(int(limit), 1), 100)})

    async def cancel_rental(self, rental_id: str) -> dict:
        return await self._request("POST", f"/api/v1/developer/cancel/{rental_id}")

    async def available_countries(self, service: str = "any") -> dict:
        return await self._request("GET", "/api/v1/developer/available-countries", params={"service": service})


slv_client = SLVirtualNumberClient(SLV_API_KEY, SLV_BASE_URL) if SLV_API_KEY else None


def db_add_user(user_id: int) -> None:
    if not supabase:
        return
    try:
        supabase.table("users").upsert({"user_id": user_id}, on_conflict="user_id").execute()
    except Exception as e:
        logging.error(f"Error saving user: {e}")


def db_get_all_users() -> list[int]:
    if not supabase:
        return []
    try:
        res = supabase.table("users").select("user_id").execute()
        return [int(r["user_id"]) for r in (res.data or []) if r.get("user_id")]
    except Exception as e:
        logging.error(f"Error fetching users: {e}")
        return []


_groups_table_missing = False


def db_add_group(chat_id: int) -> None:
    global _groups_table_missing
    known_group_ids.add(chat_id)
    if not supabase or _groups_table_missing:
        return
    try:
        supabase.table("groups").upsert({"chat_id": chat_id}, on_conflict="chat_id").execute()
    except Exception as e:
        if "404" in str(e) or "PGRST205" in str(e):
            _groups_table_missing = True


def db_get_all_groups() -> list[int]:
    global _groups_table_missing
    groups = set(known_group_ids)
    if CHANNEL_CHAT_ID and CHANNEL_CHAT_ID < 0:
        groups.discard(CHANNEL_CHAT_ID)
    if supabase and not _groups_table_missing:
        try:
            res = supabase.table("groups").select("chat_id").execute()
            for r in (res.data or []):
                if r.get("chat_id"):
                    groups.add(int(r["chat_id"]))
        except Exception as e:
            if "404" in str(e) or "PGRST205" in str(e):
                _groups_table_missing = True
    return list(groups)


_supports_country_code_col = True
last_db_error: str = ""


def db_get_slv_ranges() -> list[dict]:
    if not supabase:
        return list(DEFAULT_RANGES_SLV)
    try:
        res = supabase.table("managed_ranges").select("*").eq("provider", "slvirtual").execute()
        return res.data or []
    except Exception as e:
        logging.error(f"Error fetching SL Virtual ranges: {e}")
        return []


def db_add_slv_range(
    service: str,
    country: str,
    flag: str,
    range_val: str,
    tag: str = "",
    country_code: str = "",
) -> bool:
    global _supports_country_code_col, last_db_error
    last_db_error = ""
    iso_cc = normalize_iso_country_code(country_code, country, range_val)
    row = {
        "service": service,
        "country": country,
        "flag": flag,
        "range": range_val,
        "tag": tag,
        "provider": "slvirtual",
    }
    if _supports_country_code_col and iso_cc:
        row["country_code"] = iso_cc

    if not supabase:
        row_local = dict(row)
        row_local["country_code"] = iso_cc
        DEFAULT_RANGES_SLV.append(row_local)
        return True

    for conflict_target in ("service,range,tag", "service, range, tag"):
        try:
            supabase.table("managed_ranges").upsert(row, on_conflict=conflict_target).execute()
            return True
        except Exception as e:
            err_str = str(e)
            if "country_code" in err_str and ("PGRST204" in err_str or "column" in err_str.lower()):
                _supports_country_code_col = False
                row.pop("country_code", None)
                try:
                    supabase.table("managed_ranges").upsert(row, on_conflict=conflict_target).execute()
                    return True
                except Exception as e2:
                    err_str = str(e2)
            last_db_error = err_str
            logging.error(f"Error saving SL Virtual range: {err_str}")
    return False


def db_clear_slv_ranges() -> None:
    if not supabase:
        DEFAULT_RANGES_SLV[:] = []
        return
    try:
        supabase.table("managed_ranges").delete().eq("provider", "slvirtual").execute()
    except Exception as e:
        logging.error(f"Error clearing SL Virtual ranges: {e}")


_cached_bot_username: str | None = None


async def get_cached_bot_username(bot) -> str:
    global _cached_bot_username
    if not _cached_bot_username:
        me = await bot.get_me()
        _cached_bot_username = (me.username or "").lstrip("@")
    return _cached_bot_username


async def build_channel_keyboard(bot, otp_code: str, include_bot_button: bool = True) -> InlineKeyboardMarkup:
    bot_username = await get_cached_bot_username(bot)
    first_row = [InlineKeyboardButton(f"📋 Copy {otp_code}", copy_text=CopyTextButton(text=str(otp_code)), style=random_btn_style())]
    if include_bot_button and bot_username:
        first_row.append(InlineKeyboardButton("🤖 Bot", url=f"https://t.me/{bot_username}", style=random_btn_style()))
    return InlineKeyboardMarkup([
        first_row,
        [InlineKeyboardButton("👨‍💻 Developer", url="https://t.me/anstans", style=random_btn_style())],
    ])


def _format_html_table(header_title: str, rows_spec: list[tuple[str, str, str]], detail_line: str, language_line: str = "") -> str:
    col1_w = max((len((label or "").strip()) for _, label, _ in rows_spec), default=7)
    col1_w = max(col1_w, 7)
    lines = [
        f"{html.escape(icon)} {html.escape(label):<{col1_w}} | {html.escape(value)}"
        for icon, label, value in rows_spec
    ]
    parts = [f"<b>{html.escape(header_title)}</b>", "<pre>" + "\n".join(lines) + "</pre>"]
    if detail_line:
        parts.append(f"✅ <code>{html.escape(detail_line)}</code>")
    if language_line:
        parts.append(f"🌐 <b>Language:</b> <code>{html.escape(language_line)}</code>")
    return "\n".join(parts)


async def _safe_send(bot, chat_id: int, text: str, reply_markup=None, parse_mode: str = "HTML") -> bool:
    for attempt in range(2):
        try:
            await bot.send_message(chat_id=chat_id, text=text, parse_mode=parse_mode, reply_markup=reply_markup)
            return True
        except RetryAfter as err:
            await asyncio.sleep(float(err.retry_after) + 0.5)
        except Forbidden:
            return False
        except Exception as e:
            if attempt == 0:
                await asyncio.sleep(0.2)
            else:
                logging.debug(f"Send failed to {chat_id}: {e}")
                return False
    return False


async def forward_otp_to_groups(app, target_number: str, country_name: str, flag_icon: str, sender: str, otp_code: str, msg_text: str) -> None:
    group_chats = list(dict.fromkeys(gid for gid in await asyncio.to_thread(db_get_all_groups) if gid))
    if not group_chats:
        return
    masked_num = mask_phone_number(target_number)
    detail_line = format_otp_detail_line(sender, msg_text)
    detected_lang = detect_message_language(msg_text)
    text_html = _format_html_table(
        f"⚡ {sender or 'OTP'} • OTP • RCV ⚡",
        [("»", "NUMBER", masked_num), ("🌐", "COUNTRY", f"{flag_icon} {country_name}"), ("❤", "CODE", str(otp_code))],
        detail_line,
        detected_lang,
    )
    bot_username = await get_cached_bot_username(app.bot)
    row1 = []
    safe_ch = _sanitize_button_url(CHANNEL_URL)
    if safe_ch and safe_ch != "https://t.me/":
        row1.append(InlineKeyboardButton("↗ CHANNEL", url=safe_ch, style=random_btn_style()))
    if bot_username:
        row1.append(InlineKeyboardButton("↗ NUMBER", url=f"https://t.me/{bot_username}", style=random_btn_style()))
    rows = ([row1] if row1 else []) + [
        [InlineKeyboardButton(f"📋 Copy OTP: {otp_code}", copy_text=CopyTextButton(text=str(otp_code)), style=random_btn_style())]
    ]
    kb = InlineKeyboardMarkup(rows)
    for gid in group_chats:
        await _safe_send(app.bot, gid, text_html, reply_markup=kb, parse_mode="HTML")
        await asyncio.sleep(0.04)


async def maybe_broadcast_db_range_country_alert(app, target_number: str, country_name: str, flag_icon: str, sender: str, otp_code: str, msg_text: str) -> None:
    db_ranges = await asyncio.to_thread(db_get_slv_ranges)
    digits = re.sub(r"\D", "", target_number or "")
    matched = next(
        (r for r in db_ranges if re.sub(r"\D", "", r.get("range") or "") and digits.startswith(re.sub(r"\D", "", r.get("range") or ""))),
        None,
    )
    if not matched:
        return
    resolved_country, resolved_flag = auto_detect_country_and_flag(
        matched.get("country") or country_name,
        target_number,
        matched.get("country_code") or "",
        matched.get("flag") or flag_icon,
    )
    key = resolved_country.strip().lower()
    if not key or key == "unknown":
        return
    now = time.monotonic()
    async with _country_broadcast_lock:
        if now - last_country_broadcast_at.get(key, 0.0) < COUNTRY_BROADCAST_COOLDOWN_SECONDS:
            return
        last_country_broadcast_at[key] = now

    masked_num = mask_phone_number(target_number)
    detail_line = format_otp_detail_line(sender, msg_text)
    text_html = _format_html_table(
        "🌍 NEW COUNTRY 30 min 🌍",
        [
            ("🌐", "COUNTRY", f"{resolved_flag} {resolved_country}"),
            ("🔢", "RANGE", matched.get("range", "")),
            ("»", "NUMBER", masked_num),
            ("👤", "SENDER", sender or "OTP"),
            ("❤", "CODE", str(otp_code)),
        ],
        detail_line,
    )
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton(f"📱 Get Number ({matched.get('range', '')})", callback_data=f"slv_rent_range_{matched.get('range', '')}", style=random_btn_style())]
    ])
    targets = list(dict.fromkeys(
        ([CHANNEL_CHAT_ID] if CHANNEL_CHAT_ID else [])
        + await asyncio.to_thread(db_get_all_groups)
        + await asyncio.to_thread(db_get_all_users)
    ))
    for cid in targets:
        await _safe_send(app.bot, cid, text_html, reply_markup=kb, parse_mode="HTML")
        await asyncio.sleep(0.04)


async def _broadcast_otp_fanout(app, target_number: str, country_name: str, flag_icon: str, otp_code: str, sender: str, msg_text: str) -> None:
    if CHANNEL_CHAT_ID:
        masked_num = mask_phone_number(target_number)
        detail_line = format_otp_detail_line(sender, msg_text)
        detected_lang = detect_message_language(msg_text)
        text_html = _format_html_table(
            f"📢 {sender or 'OTP'} • OTP • RCV",
            [("»", "NUMBER", masked_num), ("🌐", "COUNTRY", f"{flag_icon} {country_name}"), ("❤", "CODE", str(otp_code))],
            detail_line,
            detected_lang,
        )
        kb = await build_channel_keyboard(app.bot, otp_code, include_bot_button=True)
        await _safe_send(app.bot, CHANNEL_CHAT_ID, text_html, reply_markup=kb, parse_mode="HTML")
    await asyncio.gather(
        forward_otp_to_groups(app, target_number, country_name, flag_icon, sender, otp_code, msg_text),
        maybe_broadcast_db_range_country_alert(app, target_number, country_name, flag_icon, sender, otp_code, msg_text),
        return_exceptions=True,
    )


async def dispatch_otp(app, info: dict, target_number: str, otp_code: str, sender: str, msg_text: str, msg_id_override: str = "") -> None:
    await otp_dispatch_queue.put((info, target_number, otp_code, sender, msg_text, msg_id_override))


async def dispatch_consumer_loop(app) -> None:
    while True:
        try:
            info, target_number, otp_code, sender, msg_text, msg_id_override = await otp_dispatch_queue.get()
            if msg_id_override:
                if len(seen_message_ids) > MAX_SEEN_SIZE:
                    seen_message_ids.clear()
                if msg_id_override in seen_message_ids:
                    otp_dispatch_queue.task_done()
                    continue
                seen_message_ids.add(msg_id_override)

            msg_key = f"{target_number}_{otp_code}_{msg_text}"
            if len(seen_messages) > MAX_SEEN_SIZE:
                seen_messages.clear()
            if msg_key in seen_messages:
                otp_dispatch_queue.task_done()
                continue
            seen_messages.add(msg_key)

            dm_text = format_dm_otp_message(
                target_number,
                info.get("country", ""),
                info.get("flag", ""),
                info.get("country_code", ""),
            )
            dm_kb = InlineKeyboardMarkup([[InlineKeyboardButton(f"{otp_code}", copy_text=CopyTextButton(text=str(otp_code)), style=random_btn_style())]])
            try:
                await app.bot.send_message(chat_id=info["chat_id"], text=dm_text, parse_mode="Markdown", reply_markup=dm_kb)
            except Exception as e:
                logging.error(f"DM send error: {e}")

            asyncio.create_task(_broadcast_otp_fanout(app, target_number, info.get("country", "Unknown"), info.get("flag", "🌐"), otp_code, sender, msg_text))
            otp_dispatch_queue.task_done()
        except Exception as e:
            logging.error(f"Consumer loop error: {e}")
            await asyncio.sleep(0.2)


async def global_slv_poller(app) -> None:
    last_monitor_since: str | None = None
    while True:
        try:
            if not slv_client:
                await asyncio.sleep(5.0)
                continue
            async with _allocations_lock:
                snapshot = dict(active_allocations)
            if snapshot:
                mon = await slv_client.otp_monitor(limit=100, since=last_monitor_since)
                if isinstance(mon, dict) and mon.get("status") == "success":
                    rows = mon.get("data") or []
                    by_rental = {str(v.get("rental_id")): (k, v) for k, v in snapshot.items() if v.get("rental_id")}
                    by_phone = {re.sub(r"\D", "", str(v.get("number") or "")): (k, v) for k, v in snapshot.items() if v.get("number")}
                    latest_ts = last_monitor_since
                    for item in rows:
                        if not isinstance(item, dict):
                            continue
                        rec_at = item.get("receivedAt")
                        if rec_at and (not latest_ts or str(rec_at) > latest_ts):
                            latest_ts = str(rec_at)
                        rid = str(item.get("rentalId") or "")
                        digits = re.sub(r"\D", "", str(item.get("phoneNumber") or ""))
                        match = by_rental.get(rid) or by_phone.get(digits)
                        if not match:
                            continue
                        alloc_key, info = match
                        target_num = str(item.get("phoneNumber") or info.get("number") or "")
                        msg_text = str(item.get("fullSms") or "")
                        otp_val = str(item.get("otpCode") or extract_code(msg_text))
                        sender_val = str(item.get("senderCli") or item.get("service") or info.get("service") or "SLVIRTUAL")
                        msg_uid = f"mon_{rid}_{rec_at}_{otp_val}"
                        await dispatch_otp(app, info, target_num, otp_val, sender_val, msg_text, msg_id_override=msg_uid)
                        async with _allocations_lock:
                            active_allocations.pop(alloc_key, None)
                    if latest_ts:
                        last_monitor_since = latest_ts
        except Exception as e:
            logging.error(f"SL Virtual poller error: {e}")
        await asyncio.sleep(4.0)


async def fake_sms_generator_loop(app) -> None:
    while True:
        try:
            await asyncio.sleep(fake_otp_settings["interval"])
            if fake_otp_settings["enabled"] and CHANNEL_CHAT_ID:
                ranges = await asyncio.to_thread(db_get_slv_ranges)
                if ranges:
                    r = random.choice(ranges)
                    prefix = re.sub(r"\D", "", r.get("range") or "39")[:5] or "39"
                    sim_num = f"+{prefix}{''.join(str(random.randint(0, 9)) for _ in range(6))}"
                    otp = str(random.randint(100000, 999999))
                    msg_text = f"<#> {otp} is your {r.get('service', 'OTP')} verification code."
                    c_name, flag = auto_detect_country_and_flag(r.get("country", ""), sim_num, r.get("country_code", ""), r.get("flag", ""))
                    await _broadcast_otp_fanout(app, sim_num, c_name, flag, otp, r.get("service", "OTP"), msg_text)
        except Exception as e:
            logging.error(f"Fake SMS error: {e}")


async def auto_delete_allocation_message(context: ContextTypes.DEFAULT_TYPE, chat_id: int, message_id: int, alloc_keys: list[str]) -> None:
    await asyncio.sleep(900)
    removed = False
    async with _allocations_lock:
        for k in alloc_keys:
            if active_allocations.pop(k, None) is not None:
                removed = True
    if removed:
        try:
            await context.bot.delete_message(chat_id=chat_id, message_id=message_id)
        except Exception:
            pass


async def get_missing_force_join_chats(bot, user_id: int) -> list[dict]:
    if ADMIN_ID != 0 and user_id == ADMIN_ID:
        return []
    targets = list(FORCE_JOIN_CHATS)
    if not targets and CHANNEL_CHAT_ID and CHANNEL_URL and CHANNEL_URL != "https://t.me/":
        targets.append({"chat_id": CHANNEL_CHAT_ID, "url": CHANNEL_URL, "title": "Official OTP Channel"})
    missing = []
    for item in targets:
        try:
            member = await bot.get_chat_member(chat_id=item["chat_id"], user_id=user_id)
            status = getattr(member, "status", "")
            if status not in FORCE_JOIN_ALLOWED_STATUSES and not (status == "restricted" and getattr(member, "is_member", False)):
                missing.append(item)
        except (BadRequest, Forbidden):
            missing.append(item)
    return missing


async def enforce_force_join(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    chat = update.effective_chat
    user = update.effective_user
    if not chat or not user or chat.type != "private":
        return True
    missing = await get_missing_force_join_chats(context.bot, user.id)
    if not missing:
        return True
    rows = [
        [InlineKeyboardButton(f"📢 Join {m['title']}", url=m["url"], style=random_btn_style())]
        for m in missing
        if _sanitize_button_url(m.get("url"))
    ]
    rows.append([InlineKeyboardButton("✅ I Have Joined / Verify", callback_data="verify_force_join", style=random_btn_style())])
    text = "🔒 *Access Locked — Join Required Channels & Groups*"
    if update.callback_query:
        await update.callback_query.answer("⚠️ Join required channels first!", show_alert=True)
        await update.callback_query.message.reply_text(text, parse_mode="Markdown", reply_markup=InlineKeyboardMarkup(rows))
    elif update.message:
        await update.message.reply_text(text, parse_mode="Markdown", reply_markup=InlineKeyboardMarkup(rows))
    return False



def _slv_back_keyboard(callback_data: str = "slv_back_main", extra_rows=None) -> InlineKeyboardMarkup:
    rows = list(extra_rows or [])
    rows.append([InlineKeyboardButton("🔙 Back", callback_data=callback_data, style=random_btn_style())])
    return InlineKeyboardMarkup(rows)

def get_main_keyboard() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(
        [
            [KeyboardButton("📱 Get Number", style=random_btn_style()), KeyboardButton("⚡ Active Engine ⚡", style=random_btn_style())],
            [KeyboardButton("🌐 Live Feed", style=random_btn_style()), KeyboardButton("💰 Balance", style=random_btn_style())],
            [KeyboardButton("🎁 Referrals", style=random_btn_style()), KeyboardButton("🔐 2FA Online", style=random_btn_style())],
            [KeyboardButton("🎧 Support Hub", style=random_btn_style())],
        ],
        resize_keyboard=True,
    )


async def start_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    uid = update.effective_user.id
    asyncio.create_task(asyncio.to_thread(db_add_user, uid))
    if not await enforce_force_join(update, context):
        return
    await update.message.reply_text(
        f"👋 *SL Virtual Number Bot*\n\nWelcome, *{update.effective_user.first_name or 'User'}*!\nSupport: {SUPPORT_USERNAME}",
        parse_mode="Markdown",
        reply_markup=get_main_keyboard(),
    )


async def cmd_admin(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if ADMIN_ID != 0 and update.effective_user.id != ADMIN_ID:
        await update.message.reply_text("⛔ Access denied.")
        return
    ranges = await asyncio.to_thread(db_get_slv_ranges)
    lines = [
        f"• {r.get('flag', '🌐')} [{r['service']}] {r['country']} (`{r['range']}`) tag=`{r.get('tag') or 'N/A'}`"
        for r in ranges
    ]
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("➕ Add SL Range", callback_data="slv_add"), InlineKeyboardButton("🔄 Sync Catalog", callback_data="slv_sync")],
        [InlineKeyboardButton("⚠️ Clear SL Ranges", callback_data="slv_clear"), InlineKeyboardButton("🧪 Toggle Fake SMS", callback_data="slv_toggle_fake")],
        [InlineKeyboardButton("📢 Broadcast Msg", callback_data="slv_broadcast")],
    ])
    await update.message.reply_text(
        "🛠 *SL Virtual Admin Panel*\n\n" + ("\n".join(lines) if lines else "No ranges configured."),
        parse_mode="Markdown",
        reply_markup=kb,
    )


async def verify_force_join_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    q = update.callback_query
    missing = await get_missing_force_join_chats(context.bot, q.from_user.id)
    if missing:
        await q.answer("❌ Still missing required channels!", show_alert=True)
        return
    await q.answer("✅ Verified!", show_alert=False)
    await q.message.reply_text("✅ Verification successful!", reply_markup=get_main_keyboard())


async def admin_callback_handler(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    q = update.callback_query
    if ADMIN_ID != 0 and q.from_user.id != ADMIN_ID:
        await q.answer("Unauthorized", show_alert=True)
        return
    await q.answer()
    ud = context.user_data if isinstance(context.user_data, dict) else {}
    if q.data == "slv_add":
        ud["waiting_slv_range"] = True
        await q.message.reply_text("Send `Service | Country | Range | Tag | CountryCode` (e.g. `FB | Haiti | 509 | SLVN-HIT-1 | HT`)", parse_mode="Markdown")
    elif q.data == "slv_sync":
        if not slv_client:
            await q.edit_message_text("⚠️ `SLV_API_KEY` not set.", parse_mode="Markdown")
            return
        res = await slv_client.available_countries(service="any")
        if not isinstance(res, dict) or res.get("status") != "success":
            await q.edit_message_text(f"❌ Sync failed: `{res.get('message', 'error')}`", parse_mode="Markdown")
            return
        entries = res.get("data") or []
        saved = 0
        for item in entries[:25]:
            if not isinstance(item, dict):
                continue
            c_code = normalize_iso_country_code(str(item.get("countryCode") or ""), str(item.get("country") or ""), str(item.get("prefix") or ""))
            c_name, flag = auto_detect_country_and_flag(item.get("country") or "", item.get("prefix") or "", c_code, item.get("flag") or "")
            rng = re.sub(r"\D", "", str(item.get("prefix") or ""))
            tags = item.get("tags") or ([item.get("tag")] if item.get("tag") else [])
            tag_val = str(tags[0] or "") if tags else ""
            srv_val = str(item.get("service") or "ANY (All Services)")
            if rng and await asyncio.to_thread(db_add_slv_range, srv_val, c_name, flag, rng, tag_val, c_code):
                saved += 1
        await q.edit_message_text(f"✅ Synced `{saved}` SL Virtual ranges from catalog.", parse_mode="Markdown")
    elif q.data == "slv_clear":
        await asyncio.to_thread(db_clear_slv_ranges)
        await q.edit_message_text("🗑 Cleared SL Virtual ranges.")
    elif q.data == "slv_toggle_fake":
        fake_otp_settings["enabled"] = not fake_otp_settings["enabled"]
        await q.edit_message_text(f"🧪 Fake SMS: {'ON' if fake_otp_settings['enabled'] else 'OFF'}")
    elif q.data == "slv_broadcast":
        ud["waiting_broadcast"] = True
        await q.message.reply_text("📢 Send broadcast message:")


async def slv_back_callback_handler(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not await enforce_force_join(update, context):
        return
    q = update.callback_query
    await q.answer()
    ud = context.user_data if isinstance(context.user_data, dict) else {}
    ud["waiting_slv_range"] = False
    ud["waiting_broadcast"] = False
    ud["waiting_2fa"] = False
    name = q.from_user.first_name or "User"
    try:
        await q.message.delete()
    except Exception:
        pass
    await context.bot.send_message(
        chat_id=q.message.chat_id,
        text=f"👋 *SL VIRTUAL OTP BOT*\n\nWelcome, *{name}*! 👋\n\nSupport: {SUPPORT_USERNAME}",
        parse_mode="Markdown",
        reply_markup=get_main_keyboard(),
    )


async def user_callback_handler(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not await enforce_force_join(update, context):
        return
    q = update.callback_query
    await q.answer()
    data = q.data

    if data.startswith("refresh_2fa_"):
        secret = data.replace("refresh_2fa_", "", 1)
        try:
            code = pyotp.TOTP(secret).now()
            rem = 30 - (int(time.time()) % 30)
            kb = InlineKeyboardMarkup([[InlineKeyboardButton("🔄 Refresh Code", callback_data=f"refresh_2fa_{secret}", style=random_btn_style())], [InlineKeyboardButton("🔙 Back", callback_data="slv_back_main", style=random_btn_style())]])
            await q.edit_message_text(f"🔐 *Generated 2FA Code*\n\n🔑 Code: `{code}`\n⏳ Valid for ~{rem}s", parse_mode="Markdown", reply_markup=kb)
        except Exception:
            await q.edit_message_text("❌ Invalid 2FA secret key!", reply_markup=_slv_back_keyboard("slv_back_main"))
        return

    if data.startswith("slv_rent_idx_") or data.startswith("slv_rent_range_"):
        ranges = await asyncio.to_thread(db_get_slv_ranges)
        if data.startswith("slv_rent_idx_"):
            idx = int(data.replace("slv_rent_idx_", "", 1))
            r = ranges[idx] if 0 <= idx < len(ranges) else None
        else:
            rng_val = data.replace("slv_rent_range_", "", 1)
            r = next((row for row in ranges if row.get("range") == rng_val), None)
        if not r or not slv_client:
            await q.edit_message_text("❌ Range unavailable.")
            return

        fname, lname = generate_random_english_name()
        c_code = normalize_iso_country_code(r.get("country_code") or "", r.get("country") or "", r.get("range") or "") or None
        res = await slv_client.rent_number(
            range_val=r.get("range", ""),
            service=r.get("service") or "ANY (All Services)",
            tag=r.get("tag") or None,
            country_code=c_code,
        )
        if isinstance(res, dict) and res.get("status") == "success":
            d = res.get("data") or {}
            phone = str(d.get("phoneNumber") or "")
            rental_id = str(d.get("rentalId") or "")
            resp_cc = normalize_iso_country_code(str(d.get("countryCode") or ""), str(d.get("country") or ""), phone) or (c_code or "")
            c_name, flag = auto_detect_country_and_flag(d.get("country") or r.get("country", ""), phone or r.get("range", ""), resp_cc, d.get("flag") or r.get("flag", ""))
            key = f"slv_{rental_id or phone}"
            async with _allocations_lock:
                active_allocations[key] = {
                    "chat_id": q.message.chat_id,
                    "country": c_name,
                    "country_code": resp_cc,
                    "flag": flag,
                    "number": phone,
                    "provider": "slvirtual",
                    "service": r.get("service", "WhatsApp"),
                    "rental_id": rental_id,
                }
            kb = InlineKeyboardMarkup([
                [InlineKeyboardButton(f"{flag} {phone}", copy_text=CopyTextButton(text=phone), style=random_btn_style())],
                [InlineKeyboardButton("❌ Cancel Rental", callback_data=f"slv_cancel_{rental_id}", style=random_btn_style())],
            ])
            msg_out = await q.edit_message_text(f"✅ *Allocated*\n👤 `{fname} {lname}`\n🏷 `{rental_id}`", parse_mode="Markdown", reply_markup=kb)
            asyncio.create_task(auto_delete_allocation_message(context, q.message.chat_id, msg_out.message_id, [key]))
        else:
            await q.edit_message_text(f"❌ Rent failed: `{res.get('message', 'error')}`", parse_mode="Markdown")
        return

    if data.startswith("slv_cancel_"):
        rental_id = data.replace("slv_cancel_", "", 1)
        if slv_client and rental_id:
            await slv_client.cancel_rental(rental_id)
        async with _allocations_lock:
            for k, v in list(active_allocations.items()):
                if v.get("rental_id") == rental_id:
                    active_allocations.pop(k, None)
        await q.edit_message_text(f"🗑 Cancelled rental `{rental_id}`.", parse_mode="Markdown")


async def handle_group_tracking(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    chat = update.effective_chat
    if chat and chat.type in ("group", "supergroup"):
        asyncio.create_task(asyncio.to_thread(db_add_group, chat.id))


async def handle_text_messages(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    msg = update.message
    if not msg:
        return
    chat = update.effective_chat
    if chat and chat.type in ("group", "supergroup"):
        asyncio.create_task(asyncio.to_thread(db_add_group, chat.id))
    else:
        asyncio.create_task(asyncio.to_thread(db_add_user, chat.id))
        if not await enforce_force_join(update, context):
            return

    ud = context.user_data if isinstance(context.user_data, dict) else {}
    text = (msg.text or "").strip()

    if ud.get("waiting_broadcast"):
        ud["waiting_broadcast"] = False
        users = await asyncio.to_thread(db_get_all_users) or [chat.id]
        ok = 0
        for uid in users:
            if await _safe_send(context.bot, uid, f"📢 ANNOUNCEMENT 📢\n\n{html.escape(text)}", parse_mode="HTML"):
                ok += 1
        await msg.reply_text(f"✅ Broadcast sent to `{ok}` users.", parse_mode="Markdown")
        return

    if ud.get("waiting_2fa"):
        ud["waiting_2fa"] = False
        secret = text.replace(" ", "")
        try:
            code = pyotp.TOTP(secret).now()
            rem = 30 - (int(time.time()) % 30)
            kb = InlineKeyboardMarkup([[InlineKeyboardButton("🔄 Refresh Code", callback_data=f"refresh_2fa_{secret}", style=random_btn_style())], [InlineKeyboardButton("🔙 Back", callback_data="slv_back_main", style=random_btn_style())]])
            await msg.reply_text(f"🔐 *Generated 2FA Code*\n\n🔑 Code: `{code}`\n⏳ Valid for ~{rem}s", parse_mode="Markdown", reply_markup=kb)
        except Exception:
            await msg.reply_text("❌ Invalid 2FA secret key!", reply_markup=get_main_keyboard())
        return

    if ud.get("waiting_slv_range"):
        ud["waiting_slv_range"] = False
        parts_r = [p.strip() for p in text.split("|")]
        if len(parts_r) < 3:
            await msg.reply_text("⚠️ Use `Service | Country | Range | Tag | CountryCode`", parse_mode="Markdown")
            return
        srv, cnt, rng = parts_r[0].upper(), parts_r[1], re.sub(r"\s+", "", parts_r[2])
        tag = parts_r[3] if len(parts_r) >= 4 else ""
        raw_cc = parts_r[4] if len(parts_r) >= 5 else ""
        c_name, flag = auto_detect_country_and_flag(cnt, rng, raw_cc, "")
        iso_cc = normalize_iso_country_code(raw_cc, c_name, rng)
        ok = await asyncio.to_thread(db_add_slv_range, srv, c_name, flag, rng, tag, iso_cc)
        if ok:
            await msg.reply_text(f"✅ Saved `{flag} {c_name}` (`{rng}`, ISO=`{iso_cc or 'N/A'}`).", parse_mode="Markdown", reply_markup=get_main_keyboard())
        else:
            detail = f": `{last_db_error}`" if last_db_error else "."
            await msg.reply_text(f"❌ Failed{detail}", parse_mode="Markdown", reply_markup=get_main_keyboard())
        return

    if "Get Number" in text:
        ranges = await asyncio.to_thread(db_get_slv_ranges)
        if not ranges:
            await msg.reply_text("⚠️ No SL Virtual ranges configured.")
            return
        kb = InlineKeyboardMarkup([
            [InlineKeyboardButton(f"{r.get('flag', '🌐')} {r['service']} — {r['country']} ({r['range']})", callback_data=f"slv_rent_idx_{i}", style=random_btn_style())]
            for i, r in enumerate(ranges)
        ])
        await msg.reply_text("📱 *Select SL Virtual Range:*", parse_mode="Markdown", reply_markup=kb)
    elif "Balance" in text:
        if not slv_client:
            await msg.reply_text("⚠️ `SLV_API_KEY` not set.", parse_mode="Markdown")
            return
        res = await slv_client.get_balance()
        if res.get("status") == "success":
            d = res.get("data") or {}
            await msg.reply_text(f"💰 *Balance:* `{d.get('balanceUsd', '0.00')} {d.get('currency', 'USD')}`", parse_mode="Markdown")
        else:
            await msg.reply_text(f"❌ `{res.get('message', 'error')}`", parse_mode="Markdown")
    elif "Active Engine" in text:
        async with _allocations_lock:
            active_cnt = len(active_allocations)
        rem = slv_client.rate_limit_remaining if slv_client else None
        await msg.reply_text(f"⚡ Active rentals: `{active_cnt}` | Rate limit: `{rem if rem is not None else 'N/A'}`", parse_mode="Markdown")
    elif "Live Feed" in text:
        if not slv_client:
            await msg.reply_text("⚠️ `SLV_API_KEY` not set.", parse_mode="Markdown")
            return
        res = await slv_client.live_console(limit=10)
        rows = res.get("data") or [] if res.get("status") == "success" else []
        if not rows:
            await msg.reply_text("📭 No recent live console events.")
            return
        lines = [f"{normalize_flag(r.get('flag'), r.get('country', ''), '', r.get('rangePrefix', ''))} `{r.get('maskedNumber', '')}` | `{r.get('otpCode', '')}`" for r in rows[:10]]
        await msg.reply_text("🌐 *Live Console Feed*\n\n" + "\n".join(lines), parse_mode="Markdown")
    elif "Referrals" in text:
        uname = await get_cached_bot_username(context.bot)
        await msg.reply_text(f"🎁 `https://t.me/{uname}?start={chat.id}`", parse_mode="Markdown")
    elif "2FA Online" in text:
        ud["waiting_2fa"] = True
        await msg.reply_text("🔐 Send your 2FA secret key:", parse_mode="Markdown")
    elif "Support Hub" in text:
        await msg.reply_text(f"🎧 Support: {SUPPORT_USERNAME}")


async def error_handler(update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
    if isinstance(context.error, Exception) and "Conflict" in str(context.error):
        return
    logging.error("Unhandled error:", exc_info=context.error)


async def post_init(application) -> None:
    await get_cached_bot_username(application.bot)
    application.create_task(dispatch_consumer_loop(application))
    application.create_task(global_slv_poller(application))
    application.create_task(fake_sms_generator_loop(application))


async def post_shutdown(application) -> None:
    if slv_client and slv_client.client:
        await slv_client.client.aclose()


if __name__ == "__main__":
    keep_alive()
    app = (
        ApplicationBuilder()
        .token(TELEGRAM_BOT_TOKEN)
        .post_init(post_init)
        .post_shutdown(post_shutdown)
        .build()
    )
    app.add_error_handler(error_handler)
    app.add_handler(CommandHandler("start", start_command))
    app.add_handler(CommandHandler("admin", cmd_admin))
    app.add_handler(CallbackQueryHandler(verify_force_join_callback, pattern="^verify_force_join$"))
    app.add_handler(CallbackQueryHandler(admin_callback_handler, pattern="^slv_(add|sync|clear|toggle_fake|broadcast)$"))
    app.add_handler(CallbackQueryHandler(slv_back_callback_handler, pattern="^slv_back_main$"))
    app.add_handler(CallbackQueryHandler(user_callback_handler, pattern="^(slv_rent_|slv_cancel_|refresh_2fa_)"))
    app.add_handler(MessageHandler(filters.ChatType.GROUPS & filters.StatusUpdate.ALL, handle_group_tracking))
    app.add_handler(MessageHandler(filters.ALL & ~filters.COMMAND, handle_text_messages))
    app.run_polling(drop_pending_updates=True)
