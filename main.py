import asyncio
import hashlib
import html
import json
import logging
import os
import random
import re
import sqlite3
import threading
import time
import httpx
import pyotp
from keep_alive import keep_alive
from supabase import Client, create_client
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
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip(" '\"")

_admin_raw = os.getenv("ADMIN_ID", "0").strip(" '\"")
ADMIN_ID = int(_admin_raw) if _admin_raw.isdigit() else 0

_channel_raw = os.getenv("CHANNEL_CHAT_ID", "0").strip(" '\"")
CHANNEL_CHAT_ID = int(_channel_raw) if _channel_raw.lstrip("-").isdigit() else 0

CHANNEL_URL = os.getenv("CHANNEL_URL", "https://t.me/").strip(" '\"")

ZEBRASMS_API_KEY = os.getenv("ZEBRASMS_API_KEY", "Q32FDUSCCGF").strip(" '\"")
ZEBRASMS_BASE_URL = os.getenv("ZEBRASMS_BASE_URL", "https://api.zebrasms.com/api/v1").strip(" '\"")

MKNETWORK_API_KEY = os.getenv("MKNETWORK_API_KEY", "").strip(" '\"")
MKNETWORK_BASE_URL = os.getenv("MKNETWORK_BASE_URL", "https://v1mknetwork.com/api/v3/public").strip(" '\"")

ZENEX_API_KEY = os.getenv("ZENEX_API_KEY", "").strip(" '")
ZENEX_CORE_BASE_URL = os.getenv("ZENEX_CORE_BASE_URL", "https://api.zenexnetwork.com").strip(" '")
ZENEX_WEB_BASE_URL = os.getenv("ZENEX_WEB_BASE_URL", "https://www.zenexnetwork.com").strip(" '")

SLV_API_KEY = os.getenv("SLV_API_KEY", "").strip(" '\"")
SLV_BASE_URL = os.getenv("SLV_BASE_URL", "https://slvirtualnumber.com").strip(" '\"")

AXMIR_API_KEY = os.getenv("AXMIR_API_KEY", "").strip(" '\"")
AXMIR_BASE_URL = os.getenv("AXMIR_BASE_URL", "https://axnumberserver.shop/number/api").strip(" '\"")

BASHA_TOKEN = os.getenv("BASHA_TOKEN", os.getenv("BASHA_API_KEY", "")).strip(" '\"")
BASHA_BASE_URL = os.getenv("BASHA_BASE_URL", "https://basha.cc").strip(" '\"")
BASHA_NUMBERS_TABLE = os.getenv("BASHA_NUMBERS_TABLE", "basha_numbers").strip(" '\"")
BASHA_OTPS_TABLE = os.getenv("BASHA_OTPS_TABLE", "basha_processed_otps").strip(" '\"")

SUPPORT_USERNAME = os.getenv("SUPPORT_USERNAME", "@anstans").strip(" '\"")

SUPABASE_URL = os.getenv("SUPABASE_URL", "").strip(" '\"")
SUPABASE_KEY = os.getenv("SUPABASE_KEY", "").strip(" '\"")

_groups_raw = os.getenv("BROADCAST_GROUP_IDS", "").strip(" '\"")
known_group_ids: set[int] = {
    int(gid.strip())
    for gid in _groups_raw.split(",")
    if gid.strip().lstrip("-").isdigit()
}


def _load_force_join_chats() -> list[dict]:
    raw = os.getenv("FORCE_JOIN_CHATS", "").strip(" '\"")
    parsed: list[dict] = []
    if raw:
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
                parts = [p.strip() for p in entry.split("|")]
                cid_raw = parts[0]
                if not cid_raw:
                    continue
                cid = int(cid_raw) if cid_raw.lstrip("-").isdigit() else cid_raw
                url = parts[1] if len(parts) > 1 and parts[1] else (
                    f"https://t.me/{cid_raw.lstrip('@')}" if isinstance(cid, str) else ""
                )
                title = parts[2] if len(parts) > 2 and parts[2] else f"Channel / Group {idx}"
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
active_allocations = {}
seen_messages = set()
seen_mk_sms_ids = set()
MAX_SEEN_SIZE = 5000

COUNTRY_BROADCAST_COOLDOWN_SECONDS = 1800.0
last_country_broadcast_at: dict[str, float] = {}
_country_broadcast_lock = asyncio.Lock()

otp_dispatch_queue = asyncio.Queue()
active_worker_tasks = {}

fake_otp_settings = {
    "enabled": False,
    "interval": 15,
}

# Managed/Pool Range Cache (auto-ranging system removed)
RANGE_CACHE_TTL_SECONDS = 60.0
_range_cache = {
    "ranges": [],
    "updated_at": 0.0,
}
_range_cache_lock = asyncio.Lock()

# Shared HTTP client for fast native table / webhook calls
_shared_http_client: httpx.AsyncClient | None = None


def _get_shared_http_client() -> httpx.AsyncClient:
    global _shared_http_client
    if _shared_http_client is None or _shared_http_client.is_closed:
        _shared_http_client = httpx.AsyncClient(
            follow_redirects=True,
            timeout=httpx.Timeout(6.0, connect=4.0),
            limits=httpx.Limits(max_keepalive_connections=50, max_connections=200),
        )
    return _shared_http_client


DEFAULT_RANGES_ZEBRA = [
    {"service": "WhatsApp", "country": "Ivory Coast", "flag": "🇨🇮", "range": "22501XXX", "provider": "zebrasms"},
]
DEFAULT_RANGES_SLV = [
    {"service": "WhatsApp", "country": "Italy", "flag": "🇮🇹", "range": "39324", "tag": "SLVN-ITA-1", "provider": "slvirtual"},
]

BLOCKED_NON_SOCIAL_SENDERS = {
    "binance", "bybit", "kucoin", "okx", "coinbase", "kraken", "huobi", "htx",
    "mexc", "gate", "bitget", "crypto", "paypal", "wise", "revolut", "cashapp",
}

SOCIAL_MEDIA_KEYWORDS = (
    "facebook", "fb", "whatsapp", "wa", "instagram", "insta", "ig",
    "telegram", "tg", "tiktok", "snapchat", "snap", "twitter", "x.com",
    "linkedin", "viber", "line", "zalo", "wechat", "kakao", "messenger",
    "threads", "discord", "imo",
)


def is_allowed_social_sender(sender_name: str) -> bool:
    name = (sender_name or "").strip()
    if not name:
        return False
    lower = name.lower()
    if any(blocked in lower for blocked in BLOCKED_NON_SOCIAL_SENDERS):
        return False
    return any(kw in lower for kw in SOCIAL_MEDIA_KEYWORDS)


# --- Global Name Generator Helper ---
FIRST_NAMES_1000 = [
    "Getu", "Ashenafi", "Noah", "Darge", "Ethan", "Bereket", "Mason", "Logan",
    "Emma", "Sophia", "Olivia", "Mewuded", "Mia", "Isabella", "Belayneh", "Kalkidan",
    "Mekdes", "Benjamin", "Elijah", "Girma", "Charlotte", "Amelia", "Tagay", "Abebe",
    "Kebede", "Tigist", "Selamawit", "Yohannes", "Dawit", "Tadesse", "Hanna", "Meron",
    "Biniyam", "Samuel", "Kidist", "Solomon", "Rahel", "Eyob", "Abel", "Saron",
    "Nahom", "Eyerusalem", "Mikiyas", "Tsion", "Natnael", "Bethlehem", "Henok", "Hiwot",
    "Yonatan", "Lidya", "Amanuel", "Bezawit", "Fikadu", "Alemitu", "Getachew", "Meseret",
    "Tesfaye", "Zewditu", "Worku", "Almaz", "Habtamu", "Aster", "Mulu", "Genet",
    "Liam", "Oliver", "James", "Henry", "Lucas", "Alexander", "Sebastian", "Jack",
    "Ava", "Evelyn", "Harper", "Camila", "Gianna", "Abigail", "Luna", "Ella",
    "Mohamed", "Ahmed", "Ali", "Omar", "Youssef", "Ibrahim", "Mahmoud", "Mustafa",
    "Fatima", "Aisha", "Mariam", "Zainab", "Layla", "Noor", "Yasmin", "Huda",
]
LAST_NAMES_1000 = [
    "Geremew", "Abriham", "Williams", "Kassa", "Jones", "Kondara", "Dawit",
    "Wilson", "Taylor", "Anderson", "Mulugeta", "Dachasa", "White", "Harris",
    "Martin", "Takele", "Garcia", "Martinez", "Munuro", "Asaminew", "Rodriguez", "Tadesse",
    "Smith", "Johnson", "Brown", "Davis", "Miller", "Moore", "Jackson", "Thompson",
    "Mohamed", "Ahmed", "Ali", "Omar", "Hassan", "Hussein", "Ibrahim", "Mahmoud",
]


def generate_random_english_name() -> tuple[str, str]:
    return random.choice(FIRST_NAMES_1000), random.choice(LAST_NAMES_1000)


# --- Database Helper Functions ---
def db_add_user(user_id: int):
    if not supabase:
        return
    try:
        supabase.table("users").upsert({"user_id": user_id}, on_conflict="user_id").execute()
    except Exception as e:
        logging.error(f"Error saving user to Supabase: {e}")


def db_get_all_users() -> list:
    if not supabase:
        return []
    try:
        response = supabase.table("users").select("user_id").execute()
        return [row["user_id"] for row in response.data] if response.data else []
    except Exception as e:
        logging.error(f"Error fetching users for broadcast: {e}")
        return []


_groups_table_missing = False


def db_add_group(chat_id: int):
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
            response = supabase.table("groups").select("chat_id").execute()
            if response.data:
                for row in response.data:
                    if row.get("chat_id"):
                        groups.add(int(row["chat_id"]))
        except Exception as e:
            if "404" in str(e) or "PGRST205" in str(e):
                _groups_table_missing = True
    return list(groups)


def db_get_managed_ranges(provider: str = None) -> list:
    if provider == "slvirtual":
        if not supabase:
            return list(DEFAULT_RANGES_SLV)
        try:
            response = supabase.table("managed_ranges").select("*").eq("provider", "slvirtual").execute()
            return response.data if response.data else []
        except Exception as e:
            logging.error(f"Error fetching SL Virtual ranges: {e}")
            return []
    if not supabase:
        rows = list(DEFAULT_RANGES_ZEBRA) + list(DEFAULT_RANGES_SLV)
        return [r for r in rows if r.get("provider", "zebrasms") == provider] if provider else rows
    try:
        query = supabase.table("managed_ranges_zebra").select("*")
        if provider:
            query = query.eq("provider", provider)
        response = query.execute()
        return response.data if response.data else []
    except Exception as e:
        logging.error(f"Error fetching ranges: {e}")
        return []


def db_get_all_managed_ranges() -> list:
    if not supabase:
        return list(DEFAULT_RANGES_ZEBRA) + list(DEFAULT_RANGES_SLV)
    combined = []
    try:
        response = supabase.table("managed_ranges_zebra").select("*").execute()
        if response.data:
            combined.extend(response.data)
    except Exception as e:
        logging.error(f"Error fetching managed_ranges_zebra: {e}")
    try:
        slv_resp = supabase.table("managed_ranges").select("*").eq("provider", "slvirtual").execute()
        if slv_resp.data:
            for r in slv_resp.data:
                row_copy = dict(r)
                row_copy["provider"] = "slvirtual"
                combined.append(row_copy)
    except Exception as e:
        logging.error(f"Error fetching SL Virtual managed_ranges: {e}")
    return combined


def db_add_managed_range(service: str, country: str, flag: str, range_val: str, provider: str, tag: str = "") -> bool:
    if provider == "slvirtual":
        if not supabase:
            DEFAULT_RANGES_SLV.append({"service": service, "country": country, "flag": flag, "range": range_val, "tag": tag, "provider": "slvirtual"})
            return True
        try:
            supabase.table("managed_ranges").upsert(
                {"service": service, "country": country, "flag": flag, "range": range_val, "tag": tag, "provider": "slvirtual"},
                on_conflict="service, range, tag",
            ).execute()
            return True
        except Exception as e:
            logging.error(f"Error inserting SL Virtual range: {e}")
            return False
    if not supabase:
        DEFAULT_RANGES_ZEBRA.append({"service": service, "country": country, "flag": flag, "range": range_val, "provider": provider})
        return True
    try:
        supabase.table("managed_ranges_zebra").upsert(
            {"service": service, "country": country, "flag": flag, "range": range_val, "provider": provider},
            on_conflict="service, range",
        ).execute()
        return True
    except Exception as e:
        logging.error(f"Error inserting range: {e}")
        return False


def db_delete_specific_range(range_val: str, service: str = None, provider: str = None):
    if provider == "slvirtual":
        if not supabase:
            DEFAULT_RANGES_SLV[:] = [r for r in DEFAULT_RANGES_SLV if not (r.get("range") == range_val and (not service or r.get("service") == service))]
            return
        try:
            q = supabase.table("managed_ranges").delete().eq("range", range_val).eq("provider", "slvirtual")
            if service:
                q = q.eq("service", service)
            q.execute()
        except Exception as e:
            logging.error(f"Error deleting SL Virtual range: {e}")
        return
    if not supabase:
        DEFAULT_RANGES_ZEBRA[:] = [r for r in DEFAULT_RANGES_ZEBRA if not (r.get("range") == range_val and (not service or r.get("service") == service))]
        return
    try:
        q = supabase.table("managed_ranges_zebra").delete().eq("range", range_val)
        if service:
            q = q.eq("service", service)
        q.execute()
    except Exception as e:
        logging.error(f"Error deleting range: {e}")


def db_clear_managed_ranges(provider: str):
    if provider == "slvirtual":
        if not supabase:
            DEFAULT_RANGES_SLV[:] = []
            return
        try:
            supabase.table("managed_ranges").delete().eq("provider", "slvirtual").execute()
        except Exception as e:
            logging.error(f"Error clearing SL Virtual ranges: {e}")
        return
    if not supabase:
        DEFAULT_RANGES_ZEBRA[:] = [r for r in DEFAULT_RANGES_ZEBRA if r.get("provider", "zebrasms") != provider]
        return
    try:
        supabase.table("managed_ranges_zebra").delete().eq("provider", provider).execute()
    except Exception as e:
        logging.error(f"Error clearing ranges: {e}")


def invalidate_liveaccess_cache():
    _range_cache["updated_at"] = 0.0


def find_matching_db_range(phone_number: str, db_ranges: list[dict]) -> dict | None:
    target_digits = re.sub(r"\D", "", phone_number or "")
    if not target_digits:
        return None
    for row in db_ranges:
        prefix_digits = re.sub(r"\D", "", (row.get("range") or "").strip())
        if prefix_digits and target_digits.startswith(prefix_digits):
            return row
    return None


COUNTRY_FLAG_MAP = {
    "ethiopia": ("Ethiopia", "🇪🇹"), "251": ("Ethiopia", "🇪🇹"),
    "ivory coast": ("Ivory Coast", "🇨🇮"), "225": ("Ivory Coast", "🇨🇮"),
    "italy": ("Italy", "🇮🇹"), "39": ("Italy", "🇮🇹"),
    "nigeria": ("Nigeria", "🇳🇬"), "234": ("Nigeria", "🇳🇬"),
    "kenya": ("Kenya", "🇰🇪"), "254": ("Kenya", "🇰🇪"),
    "usa": ("United States", "🇺🇸"), "1": ("United States", "🇺🇸"),
    "uk": ("United Kingdom", "🇬🇧"), "44": ("United Kingdom", "🇬🇧"),
}


def auto_detect_country_and_flag(country_text: str, phone_or_range: str) -> tuple[str, str]:
    text_clean = (country_text or "").strip().lower()
    digits_only = re.sub(r"\D", "", phone_or_range or "")
    for key, (c_name, flag) in COUNTRY_FLAG_MAP.items():
        if not key.isdigit() and key == text_clean:
            return c_name, flag
    for prefix in sorted([k for k in COUNTRY_FLAG_MAP if k.isdigit()], key=len, reverse=True):
        if digits_only.startswith(prefix):
            return COUNTRY_FLAG_MAP[prefix]
    return country_text if country_text else "Unknown", "🌐"


def mask_phone_number(phone: str) -> str:
    digits = re.sub(r"\D", "", phone)
    if len(digits) >= 9:
        return f"{digits[:3]}{digits[3:6]}ⒶⓃⓊ{digits[-2:]}"
    if len(digits) >= 6:
        return f"{digits[:3]}ANU{digits[-2:]}"
    return phone


def format_dm_otp_message(phone_number: str, country_name: str = "", flag_icon: str = "") -> str:
    _, resolved_flag = auto_detect_country_and_flag(country_name, phone_number)
    flag_to_use = flag_icon if (flag_icon and flag_icon != "🌐") else resolved_flag
    flag_prefix = f"{flag_to_use} " if (flag_to_use and flag_to_use != "🌐") else ""
    return f"📱 {flag_prefix}`{phone_number}`"


def decode_garbled_sms(sms_text: str) -> str:
    text = str(sms_text or "")
    if not text or not any(ord(ch) > 127 for ch in text):
        return text
    try:
        decoded = text.encode("utf-16-be").decode("latin-1", errors="ignore").strip()
        if decoded and any(ch.isalnum() for ch in decoded):
            return decoded
    except Exception:
        pass
    return text


def format_otp_detail_line(sender: str, msg_text: str) -> str:
    raw = decode_garbled_sms(msg_text or "").strip()
    lower_msg = raw.lower()
    lower_sender = (sender or "").strip().lower()
    if any(k in lower_msg for k in ("facebook", "messenger", "m.facebook.com", "fb-")) or any(k in lower_sender for k in ("fb", "facebook", "messenger")):
        if "laz+nxcarlw" in lower_msg:
            return "📱 Facebook official"
        if "jmnxnpjfprl" in lower_msg:
            return "📱 Massanger"
        if "h29q+fsn4sr" in lower_msg:
            return "🔹 Fb lite"
        return "🌐 Web app"
    if "instagram" in lower_msg or "instagram" in lower_sender or lower_sender in ("ig", "insta"):
        if "gddgcwrwhvm" in lower_msg:
            return "🔹 IG Lite apk"
        if "siyrxkrru1t" in lower_msg:
            return "📱 IG Oficial apk"
    return " ".join(raw.split()) or "OTP Received"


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
    return "English"


def extract_code(message_text: str) -> str:
    s = decode_garbled_sms(message_text or "").strip()
    if not s:
        return "No code found"
    tagged = re.search(r"(?:<#>\s*|code(?:\s+is)?[\s:]+|otp(?:\s+is)?[\s:]+)(\d{4,12})(?!\d)", s, re.I)
    if tagged:
        return tagged.group(1)
    match = re.search(r"(?<!\d)\d{4,12}(?!\d)", s)
    return match.group(0) if match else "No code found"


# --- Provider Clients ---
class ZebraSMSClient:
    def __init__(self, api_key: str):
        self.base_url = ZEBRASMS_BASE_URL.rstrip("/")
        self.headers = {"MAuth": api_key, "Content-Type": "application/json", "Accept": "application/json"}
        self.client = httpx.AsyncClient(follow_redirects=True, timeout=httpx.Timeout(10.0, connect=5.0), limits=httpx.Limits(max_keepalive_connections=50, max_connections=200))

    async def get_number(self, range_val: str) -> dict:
        try:
            r = await self.client.post(f"{self.base_url}/publicapi/getnum", headers=self.headers, json={"range": range_val})
            return r.json() if r.status_code == 200 else {"meta": {"code": -500}}
        except Exception as e:
            return {"meta": {"code": -500, "error": str(e)}}

    async def get_updates(self) -> dict:
        try:
            r = await self.client.get(f"{self.base_url}/publicapi/getupdate", headers=self.headers)
            return r.json() if r.status_code == 200 else {"meta": {"code": -500}}
        except Exception as e:
            return {"meta": {"code": -500, "error": str(e)}}


class MKNetworkClient:
    def __init__(self, api_key: str):
        self.base_url = MKNETWORK_BASE_URL.rstrip("/")
        self.headers = {"mknetwork-key": api_key, "Content-Type": "application/json"}
        self.client = httpx.AsyncClient(follow_redirects=True, timeout=6.0, limits=httpx.Limits(max_keepalive_connections=50, max_connections=200))

    async def get_number(self, range_val: str) -> dict:
        try:
            r = await self.client.post(f"{self.base_url}/getnum/number", headers=self.headers, json={"range": (range_val or "").strip()})
            return r.json() if r.status_code == 200 else {"meta": {"code": r.status_code}}
        except Exception as e:
            return {"meta": {"code": -500, "error": str(e)}}

    async def check_status(self, request_ids: list[int]) -> dict:
        if not request_ids:
            return {"meta": {"code": 200}, "data": {"results": []}}
        try:
            r = await self.client.post(f"{self.base_url}/check/status", headers=self.headers, json={"request_ids": [int(x) for x in request_ids[:100]]})
            return r.json() if r.status_code == 200 else {"meta": {"code": r.status_code}}
        except Exception as e:
            return {"meta": {"code": -500, "error": str(e)}}


class ZenexClient:
    def __init__(self, api_key: str):
        self.core_base_url = ZENEX_CORE_BASE_URL.rstrip("/")
        self.web_base_url = ZENEX_WEB_BASE_URL.rstrip("/")
        self.headers = {"mapikey": api_key, "Content-Type": "application/json"}
        self.client = httpx.AsyncClient(follow_redirects=True, timeout=6.0, limits=httpx.Limits(max_keepalive_connections=50, max_connections=200))

    async def get_number(self, range_val: str, is_national: bool = False, remove_plus: bool = False) -> dict:
        try:
            r = await self.client.post(f"{self.core_base_url}/v1/getnum", headers=self.headers, json={"range": range_val, "is_national": is_national, "remove_plus": remove_plus})
            return r.json() if r.status_code == 200 else {"meta": {"code": r.status_code}}
        except Exception as e:
            return {"meta": {"code": -500, "error": str(e)}}

    async def get_numsuccess_info(self) -> dict:
        try:
            r = await self.client.get(f"{self.core_base_url}/v1/numsuccess/info", headers=self.headers)
            return r.json() if r.status_code == 200 else {"meta": {"code": r.status_code}}
        except Exception as e:
            return {"meta": {"code": -500, "error": str(e)}}


class SLVirtualNumberClient:
    def __init__(self, api_key: str):
        self.base_url = SLV_BASE_URL.rstrip("/")
        self.headers = {"X-API-KEY": api_key, "Content-Type": "application/json"}
        self.client = httpx.AsyncClient(follow_redirects=True, timeout=6.0, limits=httpx.Limits(max_keepalive_connections=50, max_connections=200))

    async def get_number(self, range_val: str, service: str = "WhatsApp", tag: str = None, country_code: str = None) -> dict:
        payload = {"rangePrefix": range_val, "service": service}
        if tag:
            payload["tag"] = tag
        if country_code:
            payload["countryCode"] = country_code
        try:
            r = await self.client.post(f"{self.base_url}/api/v1/developer/rent", headers=self.headers, json=payload)
            return r.json() if r.status_code == 200 else {"status": "error"}
        except Exception as e:
            return {"status": "error", "message": str(e)}

    async def check_status(self, rental_id: str) -> dict:
        try:
            r = await self.client.get(f"{self.base_url}/api/v1/developer/check-otp/{rental_id}", headers=self.headers)
            return r.json() if r.status_code == 200 else {"status": "error"}
        except Exception as e:
            return {"status": "error", "message": str(e)}


class AxmirSMSClient:
    def __init__(self, api_key: str):
        self.api_key = api_key
        self.base_url = AXMIR_BASE_URL.rstrip("/")
        self.headers = {"Content-Type": "application/json"}
        self.client = httpx.AsyncClient(follow_redirects=True, timeout=6.0, limits=httpx.Limits(max_keepalive_connections=50, max_connections=200))

    async def get_number(self, rid: str) -> dict:
        try:
            r = await self.client.post(f"{self.base_url}/getnumber", headers=self.headers, json={"api_key": self.api_key, "rid": str(rid).strip()})
            return r.json() if r.status_code == 200 else {"status": "error"}
        except Exception as e:
            return {"status": "error", "message": str(e)}

    async def check_otp(self, number: str) -> dict:
        digits = re.sub(r"\D", "", str(number or ""))
        if not digits:
            return {"status": "error"}
        try:
            r = await self.client.get(f"{self.base_url}/otp", params={"number": digits})
            return r.json() if r.status_code == 200 else {"status": "error"}
        except Exception:
            return {"status": "error"}


class BashaClient:
    def __init__(self, token: str, base_url: str = "https://basha.cc"):
        self.token = (token or "").strip()
        self.base_url = (base_url or "https://basha.cc").rstrip("/")
        self.headers = {"Authorization": f"Bearer {self.token}", "X-Api-Key": self.token, "Accept": "application/json", "Content-Type": "application/json"}
        self.client = httpx.AsyncClient(follow_redirects=True, timeout=httpx.Timeout(10.0, connect=5.0), limits=httpx.Limits(max_keepalive_connections=30, max_connections=100))

    async def get_numbers(self) -> list[str]:
        if not self.token:
            return []
        try:
            r = await self.client.get(f"{self.base_url}/api/legacy/numbers", headers=self.headers)
            data = r.json() if r.status_code == 200 else {}
            return [re.sub(r"\D", "", str(n)) for n in data.get("numbers", []) if re.sub(r"\D", "", str(n))] if isinstance(data, dict) else []
        except Exception:
            return []

    async def get_recent_sms(self, limit: int = 100, hours: int | None = None) -> list[dict]:
        if not self.token:
            return []
        params = {"limit": min(max(int(limit), 1), 200)}
        if hours is not None:
            params["hours"] = min(max(int(hours), 1), 24)
        try:
            r = await self.client.get(f"{self.base_url}/api/legacy/recent-sms", headers=self.headers, params=params)
            if r.status_code == 429:
                await asyncio.sleep(1.0)
                return []
            if r.status_code != 200:
                return []
            data = r.json()
            return [m for m in data.get("messages", []) if isinstance(m, dict)] if isinstance(data, dict) else []
        except Exception:
            return []


zebrasms_client = ZebraSMSClient(ZEBRASMS_API_KEY) if ZEBRASMS_API_KEY else None
mknetwork_client = MKNetworkClient(MKNETWORK_API_KEY) if MKNETWORK_API_KEY else None
zenex_client = ZenexClient(ZENEX_API_KEY) if ZENEX_API_KEY else None
slv_client = SLVirtualNumberClient(SLV_API_KEY) if SLV_API_KEY else None
axmir_client = AxmirSMSClient(AXMIR_API_KEY) if AXMIR_API_KEY else None
basha_client = BashaClient(BASHA_TOKEN, BASHA_BASE_URL) if BASHA_TOKEN else None

# --- CNIPRN Pool ---
CNIPRN_API_URL = os.getenv("CNIPRN_API_URL", os.getenv("API_URL", "https://cniprn.cc/api/messages/cdr")).strip(" '\"")
CNIPRN_API_TOKEN = os.getenv("CNIPRN_API_TOKEN", os.getenv("API_TOKEN", "CN-G1ERUI81")).strip(" '\"")
_cniprn_limit_raw = os.getenv("CNIPRN_POLL_LIMIT", os.getenv("POLL_LIMIT", "50")).strip(" '\"")
CNIPRN_POLL_LIMIT = int(_cniprn_limit_raw) if _cniprn_limit_raw.isdigit() else 50
CNIPRN_DB_NAME = os.getenv("CNIPRN_DB_NAME", os.getenv("DB_NAME", "otp_bot.db")).strip(" '\"")
CNIPRN_NUMBERS_TABLE = os.getenv("CNIPRN_NUMBERS_TABLE", "cniprn_numbers").strip(" '\"")
CNIPRN_OTPS_TABLE = os.getenv("CNIPRN_OTPS_TABLE", "cniprn_processed_otps").strip(" '\"")
_cniprn_alloc_lock = threading.Lock()


def cniprn_init_db() -> None:
    conn = sqlite3.connect(CNIPRN_DB_NAME)
    c = conn.cursor()
    c.execute("CREATE TABLE IF NOT EXISTS numbers (id INTEGER PRIMARY KEY AUTOINCREMENT, phone_number TEXT UNIQUE NOT NULL, service TEXT DEFAULT 'General', country TEXT DEFAULT 'Unknown', status TEXT DEFAULT 'available', allocated_to INTEGER, allocated_at TIMESTAMP)")
    c.execute("CREATE TABLE IF NOT EXISTS processed_otps (msg_id TEXT PRIMARY KEY)")
    conn.commit()
    conn.close()


def cniprn_get_batches() -> list[tuple[str, str, int, int]]:
    cniprn_init_db()
    conn = sqlite3.connect(CNIPRN_DB_NAME)
    c = conn.cursor()
    c.execute("SELECT COALESCE(service, 'General'), COALESCE(country, 'Unknown'), COUNT(*), SUM(CASE WHEN status = 'available' THEN 1 ELSE 0 END) FROM numbers GROUP BY service, country")
    rows = c.fetchall()
    conn.close()
    return [(str(s), str(cn), int(t or 0), int(a or 0)) for s, cn, t, a in rows]


def cniprn_delete_batch(service: str, country: str) -> int:
    cniprn_init_db()
    conn = sqlite3.connect(CNIPRN_DB_NAME)
    c = conn.cursor()
    c.execute("DELETE FROM numbers WHERE service = ? AND country = ?", (service, country))
    deleted = c.rowcount
    conn.commit()
    conn.close()
    return max(0, int(deleted or 0))


def cniprn_clear_all() -> int:
    cniprn_init_db()
    conn = sqlite3.connect(CNIPRN_DB_NAME)
    c = conn.cursor()
    c.execute("DELETE FROM numbers")
    deleted = c.rowcount
    conn.commit()
    conn.close()
    return max(0, int(deleted or 0))


def cniprn_get_available_groups() -> list[tuple[str, str, str, int]]:
    cniprn_init_db()
    conn = sqlite3.connect(CNIPRN_DB_NAME)
    c = conn.cursor()
    c.execute("SELECT service, country, MIN(phone_number), COUNT(*) FROM numbers WHERE status = 'available' GROUP BY service, country")
    rows = c.fetchall()
    conn.close()
    return [(str(s or "General"), str(cn or "Unknown"), re.sub(r"\D", "", str(p or ""))[:5] or "0", int(cnt or 0)) for s, cn, p, cnt in rows]


def cniprn_allocate_number_sync(service: str, country: str, user_id: int | None = None):
    with _cniprn_alloc_lock:
        cniprn_init_db()
        conn = sqlite3.connect(CNIPRN_DB_NAME)
        c = conn.cursor()
        c.execute("SELECT id, phone_number, service, country FROM numbers WHERE status = 'available' AND LOWER(TRIM(service)) = LOWER(?) AND LOWER(TRIM(country)) = LOWER(?) ORDER BY id ASC LIMIT 1", (service, country))
        row = c.fetchone()
        if not row:
            conn.close()
            return None
        num_id, phone_digits, srv_val, cnt_val = row
        clean_digits = re.sub(r"\D", "", str(phone_digits or ""))
        c.execute("UPDATE numbers SET status = 'allocated', allocated_to = ?, allocated_at = CURRENT_TIMESTAMP WHERE id = ?", (user_id, num_id))
        conn.commit()
        conn.close()
        return clean_digits, f"+{clean_digits}", str(cnt_val or country or "Unknown")


def sb_mark_allocated(phone_number: str, user_id: int) -> None:
    if not supabase:
        return
    try:
        supabase.table(CNIPRN_NUMBERS_TABLE).update({"status": "allocated", "allocated_to": int(user_id)}).eq("phone_number", str(phone_number)).execute()
    except Exception:
        pass


# --- Basha Pool ---
_basha_local_pool: dict[str, dict] = {}
_basha_seen_msg_ids: set[str] = set()
_basha_pool_lock = threading.Lock()


def basha_sb_pull_all_numbers(force_remote: bool = False) -> list[dict]:
    if supabase and (force_remote or not _basha_local_pool):
        try:
            res = supabase.table(BASHA_NUMBERS_TABLE).select("phone_number,service,country,status,allocated_to").execute()
            rows = getattr(res, "data", None) or []
            _basha_local_pool.clear()
            for r in rows:
                num_k = re.sub(r"\D", "", str(r.get("phone_number") or ""))
                if num_k:
                    _basha_local_pool[num_k] = {
                        "phone_number": num_k,
                        "service": str(r.get("service") or "General"),
                        "country": str(r.get("country") or "Unknown"),
                        "status": str(r.get("status") or "available"),
                        "allocated_to": r.get("allocated_to"),
                    }
        except Exception as e:
            logging.warning(f"[basha supabase] pull failed: {e}")
    return list(_basha_local_pool.values())


def basha_sb_mark_allocated(phone_number: str, user_id: int | None) -> None:
    clean_num = re.sub(r"\D", "", str(phone_number or ""))
    if clean_num in _basha_local_pool:
        _basha_local_pool[clean_num]["status"] = "allocated"
        _basha_local_pool[clean_num]["allocated_to"] = user_id
    if supabase and clean_num:
        try:
            supabase.table(BASHA_NUMBERS_TABLE).update({"status": "allocated", "allocated_to": user_id}).eq("phone_number", clean_num).execute()
        except Exception:
            pass


def basha_get_batches() -> list[tuple[str, str, int, int]]:
    rows = basha_sb_pull_all_numbers(force_remote=True)
    grouped: dict[tuple[str, str], list[int]] = {}
    for r in rows:
        bucket = grouped.setdefault((r.get("service", "General"), r.get("country", "Unknown")), [0, 0])
        bucket[0] += 1
        if r.get("status") == "available":
            bucket[1] += 1
    return [(k[0], k[1], v[0], v[1]) for k, v in sorted(grouped.items())]


def basha_delete_batch(service: str, country: str) -> int:
    rows = basha_sb_pull_all_numbers(force_remote=True)
    with _basha_pool_lock:
        to_remove = [r["phone_number"] for r in rows if r.get("service", "").lower() == service.lower() and r.get("country", "").lower() == country.lower()]
        for n in to_remove:
            _basha_local_pool.pop(n, None)
        if supabase:
            try:
                supabase.table(BASHA_NUMBERS_TABLE).delete().eq("service", service).eq("country", country).execute()
            except Exception:
                pass
        return len(to_remove)


def basha_clear_all() -> int:
    with _basha_pool_lock:
        cnt = len(_basha_local_pool)
        _basha_local_pool.clear()
        if supabase:
            try:
                supabase.table(BASHA_NUMBERS_TABLE).delete().neq("phone_number", "").execute()
            except Exception:
                pass
        return cnt


def basha_get_available_groups() -> list[tuple[str, str, str, int]]:
    rows = basha_sb_pull_all_numbers()
    grouped: dict[tuple[str, str], list] = {}
    for r in rows:
        if r.get("status") != "available":
            continue
        num_clean = re.sub(r"\D", "", str(r.get("phone_number") or ""))
        if not num_clean:
            continue
        pair = (r.get("service", "General"), r.get("country", "Unknown"))
        if pair not in grouped:
            grouped[pair] = [num_clean[:6] or "0", 0]
        grouped[pair][1] += 1
    return [(k[0], k[1], v[0], v[1]) for k, v in sorted(grouped.items())]


def basha_allocate_number_sync(service: str, country: str, user_id: int | None = None):
    with _basha_pool_lock:
        rows = basha_sb_pull_all_numbers()
        chosen = next((r for r in rows if r.get("status") == "available" and r.get("service", "").lower() == service.lower() and r.get("country", "").lower() == country.lower()), None)
        if not chosen:
            return None
        clean_digits = re.sub(r"\D", "", str(chosen["phone_number"]))
        basha_sb_mark_allocated(clean_digits, user_id)
        return clean_digits, f"+{clean_digits}", chosen.get("country", country)


def _disambiguate_service_labels(raw_items: list[dict]) -> list[dict]:
    provider_label_map = {}
    base_provider_counts = {}
    out = []
    for item in raw_items:
        row = dict(item)
        base_srv = (row.get("service") or "").strip()
        prov = (row.get("provider") or "zebrasms").strip().lower()
        key = (base_srv, prov)
        if key not in provider_label_map:
            seen_count = base_provider_counts.get(base_srv, 0)
            provider_label_map[key] = base_srv if seen_count == 0 else f"{base_srv} [{seen_count}]"
            base_provider_counts[base_srv] = seen_count + 1
        row["display_service"] = provider_label_map[key]
        out.append(row)
    return out


async def _build_live_and_managed_ranges() -> list:
    """Builds ranges strictly from DB-managed ranges and uploaded CNIPRN/Basha pools."""
    managed_rows = await asyncio.to_thread(db_get_all_managed_ranges)
    combined = []
    for r in managed_rows:
        c_name, detected_flag = auto_detect_country_and_flag(r.get("country", ""), r.get("range", ""))
        combined.append({
            "service": r.get("service", ""),
            "country": c_name,
            "flag": r.get("flag") if (r.get("flag") and r.get("flag") != "🌐") else detected_flag,
            "range": r.get("range", ""),
            "tag": r.get("tag", ""),
            "provider": r.get("provider", "zebrasms"),
            "from_db": True,
        })
    for srv_name, cntry_name, sample_prefix, _cnt in await asyncio.to_thread(cniprn_get_available_groups):
        c_name, detected_flag = auto_detect_country_and_flag(cntry_name, sample_prefix)
        combined.append({"service": srv_name, "country": c_name, "flag": detected_flag, "range": sample_prefix, "provider": "cniprn", "from_db": True, "tag": ""})
    for srv_name, cntry_name, sample_prefix, _cnt in await asyncio.to_thread(basha_get_available_groups):
        c_name, detected_flag = auto_detect_country_and_flag(cntry_name, sample_prefix)
        combined.append({"service": srv_name, "country": c_name, "flag": detected_flag, "range": sample_prefix, "provider": "basha", "from_db": True, "tag": ""})
    combined = _disambiguate_service_labels(combined)
    _range_cache["ranges"] = combined
    _range_cache["updated_at"] = time.monotonic()
    return combined


async def get_live_and_managed_ranges(force_refresh: bool = False) -> list:
    now = time.monotonic()
    if not force_refresh and _range_cache["ranges"] and (now - _range_cache["updated_at"]) < RANGE_CACHE_TTL_SECONDS:
        return _range_cache["ranges"]
    async with _range_cache_lock:
        now = time.monotonic()
        if not force_refresh and _range_cache["ranges"] and (now - _range_cache["updated_at"]) < RANGE_CACHE_TTL_SECONDS:
            return _range_cache["ranges"]
        return await _build_live_and_managed_ranges()


BUTTON_STYLES = ("success", "primary", "danger")


def random_btn_style() -> str:
    return random.choice(BUTTON_STYLES)


def get_main_keyboard():
    return ReplyKeyboardMarkup([
        [KeyboardButton("📱 Get Number", style=random_btn_style()), KeyboardButton("⚡ Active Engine ⚡", style=random_btn_style())],
        [KeyboardButton("🌐 Live Feed", style=random_btn_style()), KeyboardButton("🎁 Referrals", style=random_btn_style())],
        [KeyboardButton("🔐 2FA Online", style=random_btn_style()), KeyboardButton("🎧 Support Hub", style=random_btn_style())],
    ], resize_keyboard=True)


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
    return InlineKeyboardMarkup([first_row, [InlineKeyboardButton("👨💻 Developer", url="https://t.me/anstans", style=random_btn_style())]])


async def dispatch_otp(app, allocation_info, target_number, otp_code, sender, msg_text):
    await otp_dispatch_queue.put((allocation_info, target_number, otp_code, sender, msg_text))


async def dispatch_consumer_loop(app):
    while True:
        try:
            allocation_info, target_number, otp_code, sender, msg_text = await otp_dispatch_queue.get()
            msg_id = f"{target_number}_{otp_code}_{msg_text}"
            if len(seen_messages) > MAX_SEEN_SIZE:
                seen_messages.clear()
            if msg_id in seen_messages:
                otp_dispatch_queue.task_done()
                continue
            seen_messages.add(msg_id)
            dm_text = format_dm_otp_message(target_number, allocation_info["country"], allocation_info["flag"])
            dm_keyboard = InlineKeyboardMarkup([[InlineKeyboardButton(f"{otp_code}", copy_text=CopyTextButton(text=str(otp_code)), style=random_btn_style())]])
            try:
                await app.bot.send_message(chat_id=allocation_info["chat_id"], text=dm_text, parse_mode="Markdown", reply_markup=dm_keyboard)
            except Exception as e:
                logging.error(f"Error sending DM: {e}")
            if CHANNEL_CHAT_ID:
                kb = await build_channel_keyboard(app.bot, otp_code, include_bot_button=True)
                try:
                    await app.bot.send_message(chat_id=CHANNEL_CHAT_ID, text=f"📢 *{html.escape(sender)} • OTP • RCV*\n📱 `{mask_phone_number(target_number)}` | 🔑 `{otp_code}`", parse_mode="Markdown", reply_markup=kb)
                except Exception:
                    pass
            otp_dispatch_queue.task_done()
        except Exception as e:
            logging.error(f"Error in consumer loop: {e}")
            await asyncio.sleep(0.05)


async def global_zebrasms_poller(app):
    while True:
        try:
            if zebrasms_client and active_allocations:
                res = await zebrasms_client.get_updates()
                if isinstance(res, dict) and res.get("meta", {}).get("code") == 0:
                    for row in (res.get("data", {}).get("rows") or []):
                        target_digits = re.sub(r"\D", "", str(row.get("number") or ""))
                        if not target_digits:
                            continue
                        msg_text = decode_garbled_sms(row.get("message", ""))
                        otp_code = extract_code(msg_text)
                        for alloc_key, info in list(active_allocations.items()):
                            if info.get("provider", "zebrasms") == "zebrasms" and re.sub(r"\D", "", str(info.get("number") or "")) == target_digits:
                                await dispatch_otp(app, info, str(row.get("number")), otp_code, row.get("sender", "UNKNOWN"), msg_text)
                                active_allocations.pop(alloc_key, None)
        except Exception as e:
            logging.error(f"ZebraSMS poller error: {e}")
        await asyncio.sleep(1.5)


async def global_basha_poller(app):
    await asyncio.to_thread(basha_sb_pull_all_numbers, True)
    while True:
        try:
            if basha_client and BASHA_TOKEN:
                messages = await basha_client.get_recent_sms(limit=100)
                for msg in messages:
                    dest_digits = re.sub(r"\D", "", str(msg.get("destination_number") or ""))
                    msg_text = decode_garbled_sms(str(msg.get("message_text") or "")).strip()
                    if not dest_digits or not msg_text:
                        continue
                    msg_id = hashlib.sha256(f"{dest_digits}|{msg_text}|{msg.get('timeStamp', '')}".encode()).hexdigest()
                    if msg_id in _basha_seen_msg_ids:
                        continue
                    for info in active_allocations.values():
                        if info.get("provider") == "basha" and re.sub(r"\D", "", str(info.get("number") or "")) == dest_digits:
                            _basha_seen_msg_ids.add(msg_id)
                            await dispatch_otp(app, info, f"+{dest_digits}", extract_code(msg_text), str(msg.get("source_number") or "Basha"), msg_text)
                            break
        except Exception as e:
            logging.error(f"Basha poller error: {e}")
        await asyncio.sleep(2.5)


# --- Bot Handlers ---
async def start_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    asyncio.create_task(asyncio.to_thread(db_add_user, user.id))
    await update.message.reply_text(
        f"👋 *ANU PREMIUM OTP BOT*\n\nWelcome, *{user.first_name or 'User'}*! 👋\n\nSupport: {SUPPORT_USERNAME}",
        parse_mode="Markdown",
        reply_markup=get_main_keyboard(),
    )


async def admin_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if ADMIN_ID and update.effective_user.id != ADMIN_ID:
        return
    ranges = await get_live_and_managed_ranges(force_refresh=True)
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("🔄 Refresh Ranges", callback_data="admin_refresh", style=random_btn_style())],
        [InlineKeyboardButton("📊 Stats", callback_data="admin_stats", style=random_btn_style())],
    ])
    await update.message.reply_text(
        f"🛠 *Admin Panel*\n\n"
        f"• Loaded ranges: `{len(ranges)}`\n"
        f"• Active allocations: `{len(active_allocations)}`\n"
        f"• Known groups: `{len(known_group_ids)}`",
        parse_mode="Markdown",
        reply_markup=kb,
    )


async def handle_callback_query(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    data = query.data or ""
    user_id = update.effective_user.id
    chat_id = query.message.chat_id if query.message else user_id

    if data == "admin_refresh":
        if ADMIN_ID and user_id != ADMIN_ID:
            return
        ranges = await get_live_and_managed_ranges(force_refresh=True)
        await query.edit_message_text(f"✅ Ranges refreshed. Total loaded: `{len(ranges)}`", parse_mode="Markdown")
        return

    if data == "admin_stats":
        if ADMIN_ID and user_id != ADMIN_ID:
            return
        await query.edit_message_text(
            f"📊 *Bot Stats*\n\n• Active allocations: `{len(active_allocations)}`\n• Seen OTPs: `{len(seen_messages)}`\n• Known groups: `{len(known_group_ids)}`",
            parse_mode="Markdown",
        )
        return

    if data.startswith("get_srv_"):
        srv = data[len("get_srv_"):]
        ranges = await get_live_and_managed_ranges()
        matches = [r for r in ranges if (r.get("display_service") or r["service"]) == srv]
        if not matches:
            await query.edit_message_text("⚠ No numbers available for this service.")
            return
        btns = [
            InlineKeyboardButton(
                f"{r.get('flag', '🌐')} {r.get('country', 'Unknown')} ({r.get('range', '')})",
                callback_data=f"get_num_{r.get('provider', 'zebrasms')}|{r.get('service')}|{r.get('range')}|{r.get('country')}",
                style=random_btn_style(),
            )
            for r in matches
        ]
        await query.edit_message_text(
            f"🌍 *Select a Country for {srv}:*",
            parse_mode="Markdown",
            reply_markup=InlineKeyboardMarkup([[b] for b in btns]),
        )
        return

    if data.startswith("get_num_"):
        payload = data[len("get_num_"):].split("|")
        if len(payload) < 4:
            await query.edit_message_text("⚠ Invalid selection.")
            return
        provider, service, range_val, country = payload[0], payload[1], payload[2], payload[3]
        c_name, flag = auto_detect_country_and_flag(country, range_val)

        if provider == "cniprn":
            res = await asyncio.to_thread(cniprn_allocate_number_sync, service, country, user_id)
            if not res:
                await query.edit_message_text("⚠ No available numbers in CNIPRN pool for this selection.")
                return
            clean_digits, formatted_num, resolved_country = res
            active_allocations[f"{user_id}_{clean_digits}"] = {
                "user_id": user_id, "chat_id": chat_id, "number": formatted_num,
                "service": service, "country": resolved_country, "flag": flag, "provider": "cniprn",
            }
            await query.edit_message_text(f"✅ *Number Allocated*\n📱 {flag} `{formatted_num}`\n⏳ Waiting for OTP...", parse_mode="Markdown")
            return

        if provider == "basha":
            res = await asyncio.to_thread(basha_allocate_number_sync, service, country, user_id)
            if not res:
                await query.edit_message_text("⚠ No available numbers in Basha pool for this selection.")
                return
            clean_digits, formatted_num, resolved_country = res
            active_allocations[f"{user_id}_{clean_digits}"] = {
                "user_id": user_id, "chat_id": chat_id, "number": formatted_num,
                "service": service, "country": resolved_country, "flag": flag, "provider": "basha",
            }
            await query.edit_message_text(f"✅ *Number Allocated*\n📱 {flag} `{formatted_num}`\n⏳ Waiting for OTP...", parse_mode="Markdown")
            return

        if provider == "zebrasms" and zebrasms_client:
            await query.edit_message_text(f"⏳ Requesting `{service}` number for *{c_name}*...", parse_mode="Markdown")
            resp = await zebrasms_client.get_number(range_val)
            if isinstance(resp, dict) and resp.get("meta", {}).get("code") == 0:
                num = str((resp.get("data") or {}).get("number") or "")
                if num:
                    clean_num = re.sub(r"\D", "", num)
                    active_allocations[f"{user_id}_{clean_num}"] = {
                        "user_id": user_id, "chat_id": chat_id, "number": num,
                        "service": service, "country": c_name, "flag": flag, "provider": "zebrasms",
                    }
                    await query.edit_message_text(f"✅ *Number Allocated*\n📱 {flag} `{num}`\n⏳ Waiting for OTP...", parse_mode="Markdown")
                    return
            await query.edit_message_text("⚠ Failed to allocate number from provider.")
            return

        await query.edit_message_text(f"⚠ Provider `{provider}` is not configured or out of stock.", parse_mode="Markdown")


async def handle_text_messages(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.message
    if not msg or not msg.text:
        return
    text = msg.text.strip()

    if context.user_data.get("waiting_for_2fa"):
        context.user_data["waiting_for_2fa"] = False
        secret = re.sub(r"\s+", "", text).upper()
        try:
            code = pyotp.TOTP(secret).now()
            await msg.reply_text(f"🔐 *2FA Code:* `{code}`", parse_mode="Markdown")
        except Exception:
            await msg.reply_text("⚠ Invalid 2FA secret key. Please try again.")
        return

    if "Get Number" in text:
        ranges = await get_live_and_managed_ranges()
        services = sorted({r.get("display_service") or r["service"] for r in ranges})
        if not services:
            await msg.reply_text("⚠ No active ranges available.", parse_mode="Markdown")
            return
        btns = [InlineKeyboardButton(srv, callback_data=f"get_srv_{srv}", style=random_btn_style()) for srv in services]
        await msg.reply_text(
            "📱 *Select a Service:*",
            parse_mode="Markdown",
            reply_markup=InlineKeyboardMarkup([btns[i:i+2] for i in range(0, len(btns), 2)]),
        )
    elif "Active Engine" in text:
        await msg.reply_text("⚡ Active delivery engines are online and ready.", parse_mode="Markdown")
    elif "Live Feed" in text:
        await msg.reply_text("📭 Live feed monitor active.", parse_mode="Markdown")
    elif "Referrals" in text:
        bot_u = await get_cached_bot_username(context.bot)
        await msg.reply_text(f"🎁 *Referral Link:*\n`https://t.me/{bot_u}?start={msg.chat_id}`", parse_mode="Markdown")
    elif "2FA Online" in text:
        context.user_data["waiting_for_2fa"] = True
        await msg.reply_text("🔐 *Send your 2FA Secret Key:*", parse_mode="Markdown")
    elif "Support Hub" in text:
        await msg.reply_text(f"🎧 *Support Hub:* {SUPPORT_USERNAME}", parse_mode="Markdown")


async def _start_background_workers(application) -> None:
    await get_cached_bot_username(application.bot)
    application.create_task(dispatch_consumer_loop(application))
    application.create_task(global_zebrasms_poller(application))
    application.create_task(global_basha_poller(application))


async def post_init(application):
    asyncio.create_task(_start_background_workers(application))


async def post_shutdown(application) -> None:
    if _shared_http_client and not _shared_http_client.is_closed:
        await _shared_http_client.aclose()
    for w in (zebrasms_client, mknetwork_client, zenex_client, slv_client, axmir_client, basha_client):
        hc = getattr(w, "client", None)
        if hc is not None:
            try:
                await hc.aclose()
            except Exception:
                pass


if __name__ == "__main__":
    keep_alive()
    app = ApplicationBuilder().token(TELEGRAM_BOT_TOKEN).post_init(post_init).post_shutdown(post_shutdown).build()
    app.add_handler(CommandHandler("start", start_command))
    app.add_handler(CommandHandler("admin", admin_command))
    app.add_handler(CallbackQueryHandler(handle_callback_query))
    app.add_handler(MessageHandler(filters.ALL & ~filters.COMMAND, handle_text_messages))
    app.run_polling(drop_pending_updates=True)