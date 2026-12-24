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
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip(" '\"")

_admin_raw = os.getenv("ADMIN_ID", "0").strip(" '\"")
ADMIN_ID = int(_admin_raw) if _admin_raw.isdigit() else 0

_channel_raw = os.getenv("CHANNEL_CHAT_ID", "0").strip(" '\"")
CHANNEL_CHAT_ID = int(_channel_raw) if _channel_raw.lstrip("-").isdigit() else 0

CHANNEL_URL = os.getenv("CHANNEL_URL", "https://t.me/").strip(" '\"")

SLV_API_KEY = os.getenv("SLV_API_KEY", "").strip(" '\"")
SLV_BASE_URL = os.getenv("SLV_BASE_URL", "https://slvirtualnumber.com").strip(" '\"")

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
    # Africa
    "algeria": ("Algeria", "🇩🇿"), "dz": ("Algeria", "🇩🇿"), "213": ("Algeria", "🇩🇿"),
    "angola": ("Angola", "🇦🇴"), "ao": ("Angola", "🇦🇴"), "244": ("Angola", "🇦🇴"),
    "benin": ("Benin", "🇧🇯"), "bj": ("Benin", "🇧🇯"), "229": ("Benin", "🇧🇯"),
    "botswana": ("Botswana", "🇧🇼"), "bw": ("Botswana", "🇧🇼"), "267": ("Botswana", "🇧🇼"),
    "burkina faso": ("Burkina Faso", "🇧🇫"), "bf": ("Burkina Faso", "🇧🇫"), "226": ("Burkina Faso", "🇧🇫"),
    "burundi": ("Burundi", "🇧🇮"), "bi": ("Burundi", "🇧🇮"), "257": ("Burundi", "🇧🇮"),
    "cameroon": ("Cameroon", "🇨🇲"), "cm": ("Cameroon", "🇨🇲"), "237": ("Cameroon", "🇨🇲"),
    "cape verde": ("Cape Verde", "🇨🇻"), "cv": ("Cape Verde", "🇨🇻"), "238": ("Cape Verde", "🇨🇻"),
    "central african republic": ("Central African Republic", "🇨🇫"), "cf": ("Central African Republic", "🇨🇫"), "236": ("Central African Republic", "🇨🇫"),
    "chad": ("Chad", "🇹🇩"), "td": ("Chad", "🇹🇩"), "235": ("Chad", "🇹🇩"),
    "comoros": ("Comoros", "🇰🇲"), "km": ("Comoros", "🇰🇲"), "269": ("Comoros", "🇰🇲"),
    "congo": ("Congo", "🇨🇬"), "cg": ("Congo", "🇨🇬"), "242": ("Congo", "🇨🇬"),
    "dr congo": ("DR Congo", "🇨🇩"), "cd": ("DR Congo", "🇨🇩"), "243": ("DR Congo", "🇨🇩"),
    "djibouti": ("Djibouti", "🇩🇯"), "dj": ("Djibouti", "🇩🇯"), "253": ("Djibouti", "🇩🇯"),
    "egypt": ("Egypt", "🇪🇬"), "eg": ("Egypt", "🇪🇬"), "20": ("Egypt", "🇪🇬"),
    "equatorial guinea": ("Equatorial Guinea", "🇬🇶"), "gq": ("Equatorial Guinea", "🇬🇶"), "240": ("Equatorial Guinea", "🇬🇶"),
    "eritrea": ("Eritrea", "🇪🇷"), "er": ("Eritrea", "🇪🇷"), "291": ("Eritrea", "🇪🇷"),
    "eswatini": ("Eswatini", "🇸🇿"), "swaziland": ("Eswatini", "🇸🇿"), "sz": ("Eswatini", "🇸🇿"), "268": ("Eswatini", "🇸🇿"),
    "ethiopia": ("Ethiopia", "🇪🇹"), "et": ("Ethiopia", "🇪🇹"), "251": ("Ethiopia", "🇪🇹"),
    "gabon": ("Gabon", "🇬🇦"), "ga": ("Gabon", "🇬🇦"), "241": ("Gabon", "🇬🇦"),
    "gambia": ("Gambia", "🇬🇲"), "gm": ("Gambia", "🇬🇲"), "220": ("Gambia", "🇬🇲"),
    "ghana": ("Ghana", "🇬🇭"), "gh": ("Ghana", "🇬🇭"), "233": ("Ghana", "🇬🇭"),
    "guinea": ("Guinea", "🇬🇳"), "gn": ("Guinea", "🇬🇳"), "224": ("Guinea", "🇬🇳"),
    "guinea-bissau": ("Guinea-Bissau", "🇬🇼"), "gw": ("Guinea-Bissau", "🇬🇼"), "245": ("Guinea-Bissau", "🇬🇼"),
    "ivory coast": ("Ivory Coast", "🇨🇮"), "cote d'ivoire": ("Ivory Coast", "🇨🇮"), "ci": ("Ivory Coast", "🇨🇮"), "225": ("Ivory Coast", "🇨🇮"),
    "kenya": ("Kenya", "🇰🇪"), "ke": ("Kenya", "🇰🇪"), "254": ("Kenya", "🇰🇪"),
    "lesotho": ("Lesotho", "🇱🇸"), "ls": ("Lesotho", "🇱🇸"), "266": ("Lesotho", "🇱🇸"),
    "liberia": ("Liberia", "🇱🇷"), "lr": ("Liberia", "🇱🇷"), "231": ("Liberia", "🇱🇷"),
    "libya": ("Libya", "🇱🇾"), "ly": ("Libya", "🇱🇾"), "218": ("Libya", "🇱🇾"),
    "madagascar": ("Madagascar", "🇲🇬"), "mg": ("Madagascar", "🇲🇬"), "261": ("Madagascar", "🇲🇬"),
    "malawi": ("Malawi", "🇲🇼"), "mw": ("Malawi", "🇲🇼"), "265": ("Malawi", "🇲🇼"),
    "mali": ("Mali", "🇲🇱"), "ml": ("Mali", "🇲🇱"), "223": ("Mali", "🇲🇱"),
    "mauritania": ("Mauritania", "🇲🇷"), "mr": ("Mauritania", "🇲🇷"), "222": ("Mauritania", "🇲🇷"),
    "mauritius": ("Mauritius", "🇲🇺"), "mu": ("Mauritius", "🇲🇺"), "230": ("Mauritius", "🇲🇺"),
    "morocco": ("Morocco", "🇲🇦"), "ma": ("Morocco", "🇲🇦"), "212": ("Morocco", "🇲🇦"),
    "mozambique": ("Mozambique", "🇲🇿"), "mz": ("Mozambique", "🇲🇿"), "258": ("Mozambique", "🇲🇿"),
    "namibia": ("Namibia", "🇳🇦"), "na": ("Namibia", "🇳🇦"), "264": ("Namibia", "🇳🇦"),
    "niger": ("Niger", "🇳🇪"), "ne": ("Niger", "🇳🇪"), "227": ("Niger", "🇳🇪"),
    "nigeria": ("Nigeria", "🇳🇬"), "ng": ("Nigeria", "🇳🇬"), "234": ("Nigeria", "🇳🇬"),
    "rwanda": ("Rwanda", "🇷🇼"), "rw": ("Rwanda", "🇷🇼"), "250": ("Rwanda", "🇷🇼"),
    "sao tome": ("Sao Tome and Principe", "🇸🇹"), "st": ("Sao Tome and Principe", "🇸🇹"), "239": ("Sao Tome and Principe", "🇸🇹"),
    "senegal": ("Senegal", "🇸🇳"), "sn": ("Senegal", "🇸🇳"), "221": ("Senegal", "🇸🇳"),
    "seychelles": ("Seychelles", "🇸🇨"), "sc": ("Seychelles", "🇸🇨"), "248": ("Seychelles", "🇸🇨"),
    "sierra leone": ("Sierra Leone", "🇸🇱"), "sl": ("Sierra Leone", "🇸🇱"), "232": ("Sierra Leone", "🇸🇱"),
    "somalia": ("Somalia", "🇸🇴"), "so": ("Somalia", "🇸🇴"), "252": ("Somalia", "🇸🇴"),
    "south africa": ("South Africa", "🇿🇦"), "za": ("South Africa", "🇿🇦"), "27": ("South Africa", "🇿🇦"),
    "south sudan": ("South Sudan", "🇸🇸"), "ss": ("South Sudan", "🇸🇸"), "211": ("South Sudan", "🇸🇸"),
    "sudan": ("Sudan", "🇸🇩"), "sd": ("Sudan", "🇸🇩"), "249": ("Sudan", "🇸🇩"),
    "tanzania": ("Tanzania", "🇹🇿"), "tz": ("Tanzania", "🇹🇿"), "255": ("Tanzania", "🇹🇿"),
    "togo": ("Togo", "🇹🇬"), "tg": ("Togo", "🇹🇬"), "228": ("Togo", "🇹🇬"),
    "tunisia": ("Tunisia", "🇹🇳"), "tn": ("Tunisia", "🇹🇳"), "216": ("Tunisia", "🇹🇳"),
    "uganda": ("Uganda", "🇺🇬"), "ug": ("Uganda", "🇺🇬"), "256": ("Uganda", "🇺🇬"),
    "zambia": ("Zambia", "🇿🇲"), "zm": ("Zambia", "🇿🇲"), "260": ("Zambia", "🇿🇲"),
    "zimbabwe": ("Zimbabwe", "🇿🇼"), "zw": ("Zimbabwe", "🇿🇼"), "263": ("Zimbabwe", "🇿🇼"),
    # Asia & Middle East
    "afghanistan": ("Afghanistan", "🇦🇫"), "af": ("Afghanistan", "🇦🇫"), "93": ("Afghanistan", "🇦🇫"),
    "armenia": ("Armenia", "🇦🇲"), "am": ("Armenia", "🇦🇲"), "374": ("Armenia", "🇦🇲"),
    "azerbaijan": ("Azerbaijan", "🇦🇿"), "az": ("Azerbaijan", "🇦🇿"), "994": ("Azerbaijan", "🇦🇿"),
    "bahrain": ("Bahrain", "🇧🇭"), "bh": ("Bahrain", "🇧🇭"), "973": ("Bahrain", "🇧🇭"),
    "bangladesh": ("Bangladesh", "🇧🇩"), "bd": ("Bangladesh", "🇧🇩"), "880": ("Bangladesh", "🇧🇩"),
    "bhutan": ("Bhutan", "🇧🇹"), "bt": ("Bhutan", "🇧🇹"), "975": ("Bhutan", "🇧🇹"),
    "brunei": ("Brunei", "🇧🇳"), "bn": ("Brunei", "🇧🇳"), "673": ("Brunei", "🇧🇳"),
    "cambodia": ("Cambodia", "🇰🇭"), "kh": ("Cambodia", "🇰🇭"), "855": ("Cambodia", "🇰🇭"),
    "china": ("China", "🇨🇳"), "cn": ("China", "🇨🇳"), "86": ("China", "🇨🇳"),
    "cyprus": ("Cyprus", "🇨🇾"), "cy": ("Cyprus", "🇨🇾"), "357": ("Cyprus", "🇨🇾"),
    "georgia": ("Georgia", "🇬🇪"), "ge": ("Georgia", "🇬🇪"), "995": ("Georgia", "🇬🇪"),
    "hong kong": ("Hong Kong", "🇭🇰"), "hk": ("Hong Kong", "🇭🇰"), "852": ("Hong Kong", "🇭🇰"),
    "india": ("India", "🇮🇳"), "in": ("India", "🇮🇳"), "91": ("India", "🇮🇳"),
    "indonesia": ("Indonesia", "🇮🇩"), "id": ("Indonesia", "🇮🇩"), "62": ("Indonesia", "🇮🇩"),
    "iran": ("Iran", "🇮🇷"), "ir": ("Iran", "🇮🇷"), "98": ("Iran", "🇮🇷"),
    "iraq": ("Iraq", "🇮🇶"), "iq": ("Iraq", "🇮🇶"), "964": ("Iraq", "🇮🇶"),
    "israel": ("Israel", "🇮🇱"), "il": ("Israel", "🇮🇱"), "972": ("Israel", "🇮🇱"),
    "japan": ("Japan", "🇯🇵"), "jp": ("Japan", "🇯🇵"), "81": ("Japan", "🇯🇵"),
    "jordan": ("Jordan", "🇯🇴"), "jo": ("Jordan", "🇯🇴"), "962": ("Jordan", "🇯🇴"),
    "kazakhstan": ("Kazakhstan", "🇰🇿"), "kz": ("Kazakhstan", "🇰🇿"), "77": ("Kazakhstan", "🇰🇿"),
    "kuwait": ("Kuwait", "🇰🇼"), "kw": ("Kuwait", "🇰🇼"), "965": ("Kuwait", "🇰🇼"),
    "kyrgyzstan": ("Kyrgyzstan", "🇰🇬"), "kg": ("Kyrgyzstan", "🇰🇬"), "996": ("Kyrgyzstan", "🇰🇬"),
    "laos": ("Laos", "🇱🇦"), "la": ("Laos", "🇱🇦"), "856": ("Laos", "🇱🇦"),
    "lebanon": ("Lebanon", "🇱🇧"), "lb": ("Lebanon", "🇱🇧"), "961": ("Lebanon", "🇱🇧"),
    "macau": ("Macau", "🇲🇴"), "mo": ("Macau", "🇲🇴"), "853": ("Macau", "🇲🇴"),
    "malaysia": ("Malaysia", "🇲🇾"), "my": ("Malaysia", "🇲🇾"), "60": ("Malaysia", "🇲🇾"),
    "maldives": ("Maldives", "🇲🇻"), "mv": ("Maldives", "🇲🇻"), "960": ("Maldives", "🇲🇻"),
    "mongolia": ("Mongolia", "🇲🇳"), "mn": ("Mongolia", "🇲🇳"), "976": ("Mongolia", "🇲🇳"),
    "myanmar": ("Myanmar", "🇲🇲"), "burma": ("Myanmar", "🇲🇲"), "mm": ("Myanmar", "🇲🇲"), "95": ("Myanmar", "🇲🇲"),
    "nepal": ("Nepal", "🇳🇵"), "np": ("Nepal", "🇳🇵"), "977": ("Nepal", "🇳🇵"),
    "north korea": ("North Korea", "🇰🇵"), "kp": ("North Korea", "🇰🇵"), "850": ("North Korea", "🇰🇵"),
    "oman": ("Oman", "🇴🇲"), "om": ("Oman", "🇴🇲"), "968": ("Oman", "🇴🇲"),
    "pakistan": ("Pakistan", "🇵🇰"), "pk": ("Pakistan", "🇵🇰"), "92": ("Pakistan", "🇵🇰"),
    "palestine": ("Palestine", "🇵🇸"), "ps": ("Palestine", "🇵🇸"), "970": ("Palestine", "🇵🇸"),
    "philippines": ("Philippines", "🇵🇭"), "ph": ("Philippines", "🇵🇭"), "63": ("Philippines", "🇵🇭"),
    "qatar": ("Qatar", "🇶🇦"), "qa": ("Qatar", "🇶🇦"), "974": ("Qatar", "🇶🇦"),
    "saudi arabia": ("Saudi Arabia", "🇸🇦"), "sa": ("Saudi Arabia", "🇸🇦"), "966": ("Saudi Arabia", "🇸🇦"),
    "singapore": ("Singapore", "🇸🇬"), "sg": ("Singapore", "🇸🇬"), "65": ("Singapore", "🇸🇬"),
    "south korea": ("South Korea", "🇰🇷"), "korea": ("South Korea", "🇰🇷"), "kr": ("South Korea", "🇰🇷"), "82": ("South Korea", "🇰🇷"),
    "sri lanka": ("Sri Lanka", "🇱🇰"), "lk": ("Sri Lanka", "🇱🇰"), "94": ("Sri Lanka", "🇱🇰"),
    "syria": ("Syria", "🇸🇾"), "sy": ("Syria", "🇸🇾"), "963": ("Syria", "🇸🇾"),
    "taiwan": ("Taiwan", "🇹🇼"), "tw": ("Taiwan", "🇹🇼"), "886": ("Taiwan", "🇹🇼"),
    "tajikistan": ("Tajikistan", "🇹🇯"), "tj": ("Tajikistan", "🇹🇯"), "992": ("Tajikistan", "🇹🇯"),
    "thailand": ("Thailand", "🇹🇭"), "th": ("Thailand", "🇹🇭"), "66": ("Thailand", "🇹🇭"),
    "timor-leste": ("Timor-Leste", "🇹🇱"), "tl": ("Timor-Leste", "🇹🇱"), "670": ("Timor-Leste", "🇹🇱"),
    "turkey": ("Turkey", "🇹🇷"), "turkiye": ("Turkey", "🇹🇷"), "tr": ("Turkey", "🇹🇷"), "90": ("Turkey", "🇹🇷"),
    "turkmenistan": ("Turkmenistan", "🇹🇲"), "tm": ("Turkmenistan", "🇹🇲"), "993": ("Turkmenistan", "🇹🇲"),
    "uae": ("United Arab Emirates", "🇦🇪"), "united arab emirates": ("United Arab Emirates", "🇦🇪"), "ae": ("United Arab Emirates", "🇦🇪"), "971": ("United Arab Emirates", "🇦🇪"),
    "uzbekistan": ("Uzbekistan", "🇺🇿"), "uz": ("Uzbekistan", "🇺🇿"), "998": ("Uzbekistan", "🇺🇿"),
    "vietnam": ("Vietnam", "🇻🇳"), "vn": ("Vietnam", "🇻🇳"), "84": ("Vietnam", "🇻🇳"),
    "yemen": ("Yemen", "🇾🇪"), "ye": ("Yemen", "🇾🇪"), "967": ("Yemen", "🇾🇪"),
    # Europe
    "albania": ("Albania", "🇦🇱"), "al": ("Albania", "🇦🇱"), "355": ("Albania", "🇦🇱"),
    "andorra": ("Andorra", "🇦🇩"), "ad": ("Andorra", "🇦🇩"), "376": ("Andorra", "🇦🇩"),
    "austria": ("Austria", "🇦🇹"), "at": ("Austria", "🇦🇹"), "43": ("Austria", "🇦🇹"),
    "belarus": ("Belarus", "🇧🇾"), "by": ("Belarus", "🇧🇾"), "375": ("Belarus", "🇧🇾"),
    "belgium": ("Belgium", "🇧🇪"), "be": ("Belgium", "🇧🇪"), "32": ("Belgium", "🇧🇪"),
    "bosnia": ("Bosnia and Herzegovina", "🇧🇦"), "ba": ("Bosnia and Herzegovina", "🇧🇦"), "387": ("Bosnia and Herzegovina", "🇧🇦"),
    "bulgaria": ("Bulgaria", "🇧🇬"), "bg": ("Bulgaria", "🇧🇬"), "359": ("Bulgaria", "🇧🇬"),
    "croatia": ("Croatia", "🇭🇷"), "hr": ("Croatia", "🇭🇷"), "385": ("Croatia", "🇭🇷"),
    "czech republic": ("Czech Republic", "🇨🇿"), "czechia": ("Czech Republic", "🇨🇿"), "cz": ("Czech Republic", "🇨🇿"), "420": ("Czech Republic", "🇨🇿"),
    "denmark": ("Denmark", "🇩🇰"), "dk": ("Denmark", "🇩🇰"), "45": ("Denmark", "🇩🇰"),
    "estonia": ("Estonia", "🇪🇪"), "ee": ("Estonia", "🇪🇪"), "372": ("Estonia", "🇪🇪"),
    "finland": ("Finland", "🇫🇮"), "fi": ("Finland", "🇫🇮"), "358": ("Finland", "🇫🇮"),
    "france": ("France", "🇫🇷"), "fr": ("France", "🇫🇷"), "33": ("France", "🇫🇷"),
    "germany": ("Germany", "🇩🇪"), "de": ("Germany", "🇩🇪"), "49": ("Germany", "🇩🇪"),
    "greece": ("Greece", "🇬🇷"), "gr": ("Greece", "🇬🇷"), "30": ("Greece", "🇬🇷"),
    "hungary": ("Hungary", "🇭🇺"), "hu": ("Hungary", "🇭🇺"), "36": ("Hungary", "🇭🇺"),
    "iceland": ("Iceland", "🇮🇸"), "is": ("Iceland", "🇮🇸"), "354": ("Iceland", "🇮🇸"),
    "ireland": ("Ireland", "🇮🇪"), "ie": ("Ireland", "🇮🇪"), "353": ("Ireland", "🇮🇪"),
    "italy": ("Italy", "🇮🇹"), "it": ("Italy", "🇮🇹"), "39": ("Italy", "🇮🇹"),
    "kosovo": ("Kosovo", "🇽🇰"), "xk": ("Kosovo", "🇽🇰"), "383": ("Kosovo", "🇽🇰"),
    "latvia": ("Latvia", "🇱🇻"), "lv": ("Latvia", "🇱🇻"), "371": ("Latvia", "🇱🇻"),
    "liechtenstein": ("Liechtenstein", "🇱🇮"), "li": ("Liechtenstein", "🇱🇮"), "423": ("Liechtenstein", "🇱🇮"),
    "lithuania": ("Lithuania", "🇱🇹"), "lt": ("Lithuania", "🇱🇹"), "370": ("Lithuania", "🇱🇹"),
    "luxembourg": ("Luxembourg", "🇱🇺"), "lu": ("Luxembourg", "🇱🇺"), "352": ("Luxembourg", "🇱🇺"),
    "malta": ("Malta", "🇲🇹"), "mt": ("Malta", "🇲🇹"), "356": ("Malta", "🇲🇹"),
    "moldova": ("Moldova", "🇲🇩"), "md": ("Moldova", "🇲🇩"), "373": ("Moldova", "🇲🇩"),
    "monaco": ("Monaco", "🇲🇨"), "mc": ("Monaco", "🇲🇨"), "377": ("Monaco", "🇲🇨"),
    "montenegro": ("Montenegro", "🇲🇪"), "me": ("Montenegro", "🇲🇪"), "382": ("Montenegro", "🇲🇪"),
    "netherlands": ("Netherlands", "🇳🇱"), "nl": ("Netherlands", "🇳🇱"), "31": ("Netherlands", "🇳🇱"),
    "north macedonia": ("North Macedonia", "🇲🇰"), "mk": ("North Macedonia", "🇲🇰"), "389": ("North Macedonia", "🇲🇰"),
    "norway": ("Norway", "🇳🇴"), "no": ("Norway", "🇳🇴"), "47": ("Norway", "🇳🇴"),
    "poland": ("Poland", "🇵🇱"), "pl": ("Poland", "🇵🇱"), "48": ("Poland", "🇵🇱"),
    "portugal": ("Portugal", "🇵🇹"), "pt": ("Portugal", "🇵🇹"), "351": ("Portugal", "🇵🇹"),
    "romania": ("Romania", "🇷🇴"), "ro": ("Romania", "🇷🇴"), "40": ("Romania", "🇷🇴"),
    "russia": ("Russia", "🇷🇺"), "ru": ("Russia", "🇷🇺"), "7": ("Russia", "🇷🇺"),
    "san marino": ("San Marino", "🇸🇲"), "sm": ("San Marino", "🇸🇲"), "378": ("San Marino", "🇸🇲"),
    "serbia": ("Serbia", "🇷🇸"), "rs": ("Serbia", "🇷🇸"), "381": ("Serbia", "🇷🇸"),
    "slovakia": ("Slovakia", "🇸🇰"), "sk": ("Slovakia", "🇸🇰"), "421": ("Slovakia", "🇸🇰"),
    "slovenia": ("Slovenia", "🇸🇮"), "si": ("Slovenia", "🇸🇮"), "386": ("Slovenia", "🇸🇮"),
    "spain": ("Spain", "🇪🇸"), "es": ("Spain", "🇪🇸"), "34": ("Spain", "🇪🇸"),
    "sweden": ("Sweden", "🇸🇪"), "se": ("Sweden", "🇸🇪"), "46": ("Sweden", "🇸🇪"),
    "switzerland": ("Switzerland", "🇨🇭"), "ch": ("Switzerland", "🇨🇭"), "41": ("Switzerland", "🇨🇭"),
    "ukraine": ("Ukraine", "🇺🇦"), "ua": ("Ukraine", "🇺🇦"), "380": ("Ukraine", "🇺🇦"),
    "uk": ("United Kingdom", "🇬🇧"), "united kingdom": ("United Kingdom", "🇬🇧"), "gb": ("United Kingdom", "🇬🇧"), "44": ("United Kingdom", "🇬🇧"),
    "vatican": ("Vatican City", "🇻🇦"), "va": ("Vatican City", "🇻🇦"), "379": ("Vatican City", "🇻🇦"),
    # Americas
    "argentina": ("Argentina", "🇦🇷"), "ar": ("Argentina", "🇦🇷"), "54": ("Argentina", "🇦🇷"),
    "bahamas": ("Bahamas", "🇧🇸"), "bs": ("Bahamas", "🇧🇸"), "1242": ("Bahamas", "🇧🇸"),
    "barbados": ("Barbados", "🇧🇧"), "bb": ("Barbados", "🇧🇧"), "1246": ("Barbados", "🇧🇧"),
    "belize": ("Belize", "🇧🇿"), "bz": ("Belize", "🇧🇿"), "501": ("Belize", "🇧🇿"),
    "bolivia": ("Bolivia", "🇧🇴"), "bo": ("Bolivia", "🇧🇴"), "591": ("Bolivia", "🇧🇴"),
    "brazil": ("Brazil", "🇧🇷"), "br": ("Brazil", "🇧🇷"), "55": ("Brazil", "🇧🇷"),
    "canada": ("Canada", "🇨🇦"), "ca": ("Canada", "🇨🇦"),
    "chile": ("Chile", "🇨🇱"), "cl": ("Chile", "🇨🇱"), "56": ("Chile", "🇨🇱"),
    "colombia": ("Colombia", "🇨🇴"), "co": ("Colombia", "🇨🇴"), "57": ("Colombia", "🇨🇴"),
    "costa rica": ("Costa Rica", "🇨🇷"), "cr": ("Costa Rica", "🇨🇷"), "506": ("Costa Rica", "🇨🇷"),
    "cuba": ("Cuba", "🇨🇺"), "cu": ("Cuba", "🇨🇺"), "53": ("Cuba", "🇨🇺"),
    "dominica": ("Dominica", "🇩🇲"), "dm": ("Dominica", "🇩🇲"), "1767": ("Dominica", "🇩🇲"),
    "dominican republic": ("Dominican Republic", "🇩🇴"), "do": ("Dominican Republic", "🇩🇴"), "1809": ("Dominican Republic", "🇩🇴"),
    "ecuador": ("Ecuador", "🇪🇨"), "ec": ("Ecuador", "🇪🇨"), "593": ("Ecuador", "🇪🇨"),
    "el salvador": ("El Salvador", "🇸🇻"), "sv": ("El Salvador", "🇸🇻"), "503": ("El Salvador", "🇸🇻"),
    "grenada": ("Grenada", "🇬🇩"), "gd": ("Grenada", "🇬🇩"), "1473": ("Grenada", "🇬🇩"),
    "guatemala": ("Guatemala", "🇬🇹"), "gt": ("Guatemala", "🇬🇹"), "502": ("Guatemala", "🇬🇹"),
    "guyana": ("Guyana", "🇬🇾"), "gy": ("Guyana", "🇬🇾"), "592": ("Guyana", "🇬🇾"),
    "haiti": ("Haiti", "🇭🇹"), "ht": ("Haiti", "🇭🇹"), "509": ("Haiti", "🇭🇹"),
    "honduras": ("Honduras", "🇭🇳"), "hn": ("Honduras", "🇭🇳"), "504": ("Honduras", "🇭🇳"),
    "jamaica": ("Jamaica", "🇯🇲"), "jm": ("Jamaica", "🇯🇲"), "1876": ("Jamaica", "🇯🇲"),
    "mexico": ("Mexico", "🇲🇽"), "mx": ("Mexico", "🇲🇽"), "52": ("Mexico", "🇲🇽"),
    "nicaragua": ("Nicaragua", "🇳🇮"), "ni": ("Nicaragua", "🇳🇮"), "505": ("Nicaragua", "🇳🇮"),
    "panama": ("Panama", "🇵🇦"), "pa": ("Panama", "🇵🇦"), "507": ("Panama", "🇵🇦"),
    "paraguay": ("Paraguay", "🇵🇾"), "py": ("Paraguay", "🇵🇾"), "595": ("Paraguay", "🇵🇾"),
    "peru": ("Peru", "🇵🇪"), "pe": ("Peru", "🇵🇪"), "51": ("Peru", "🇵🇪"),
    "suriname": ("Suriname", "🇸🇷"), "sr": ("Suriname", "🇸🇷"), "597": ("Suriname", "🇸🇷"),
    "trinidad": ("Trinidad and Tobago", "🇹🇹"), "tt": ("Trinidad and Tobago", "🇹🇹"), "1868": ("Trinidad and Tobago", "🇹🇹"),
    "usa": ("United States", "🇺🇸"), "united states": ("United States", "🇺🇸"), "us": ("United States", "🇺🇸"), "1": ("United States", "🇺🇸"),
    "uruguay": ("Uruguay", "🇺🇾"), "uy": ("Uruguay", "🇺🇾"), "598": ("Uruguay", "🇺🇾"),
    "venezuela": ("Venezuela", "🇻🇪"), "ve": ("Venezuela", "🇻🇪"), "58": ("Venezuela", "🇻🇪"),
    "aruba": ("Aruba", "🇦🇼"), "aw": ("Aruba", "🇦🇼"), "297": ("Aruba", "🇦🇼"),
    "saint pierre and miquelon": ("Saint Pierre and Miquelon", "🇵🇲"), "pm": ("Saint Pierre and Miquelon", "🇵🇲"), "508": ("Saint Pierre and Miquelon", "🇵🇲"),
    # Oceania
    "australia": ("Australia", "🇦🇺"), "au": ("Australia", "🇦🇺"), "61": ("Australia", "🇦🇺"),
    "fiji": ("Fiji", "🇫🇯"), "fj": ("Fiji", "🇫🇯"), "679": ("Fiji", "🇫🇯"),
    "kiribati": ("Kiribati", "🇰🇮"), "ki": ("Kiribati", "🇰🇮"), "686": ("Kiribati", "🇰🇮"),
    "marshall islands": ("Marshall Islands", "🇲🇭"), "mh": ("Marshall Islands", "🇲🇭"), "692": ("Marshall Islands", "🇲🇭"),
    "micronesia": ("Micronesia", "🇫🇲"), "fm": ("Micronesia", "🇫🇲"), "691": ("Micronesia", "🇫🇲"),
    "nauru": ("Nauru", "🇳🇷"), "nr": ("Nauru", "🇳🇷"), "674": ("Nauru", "🇳🇷"),
    "new zealand": ("New Zealand", "🇳🇿"), "nz": ("New Zealand", "🇳🇿"), "64": ("New Zealand", "🇳🇿"),
    "palau": ("Palau", "🇵🇼"), "pw": ("Palau", "🇵🇼"), "680": ("Palau", "🇵🇼"),
    "papua new guinea": ("Papua New Guinea", "🇵🇬"), "pg": ("Papua New Guinea", "🇵🇬"), "675": ("Papua New Guinea", "🇵🇬"),
    "samoa": ("Samoa", "🇼🇸"), "ws": ("Samoa", "🇼🇸"), "685": ("Samoa", "🇼🇸"),
    "solomon islands": ("Solomon Islands", "🇸🇧"), "sb": ("Solomon Islands", "🇸🇧"), "677": ("Solomon Islands", "🇸🇧"),
    "tonga": ("Tonga", "🇹🇴"), "to": ("Tonga", "🇹🇴"), "676": ("Tonga", "🇹🇴"),
    "tuvalu": ("Tuvalu", "🇹🇻"), "tv": ("Tuvalu", "🇹🇻"), "688": ("Tuvalu", "🇹🇻"),
    "vanuatu": ("Vanuatu", "🇻🇺"), "vu": ("Vanuatu", "🇻🇺"), "678": ("Vanuatu", "🇻🇺"),
}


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
    digits_only = re.sub(r"\D", "", phone_or_range or "")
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
    digits_only = re.sub(r"\D", "", phone_or_range or "")
    for prefix in sorted([k for k in COUNTRY_FLAG_MAP if k.isdigit()], key=len, reverse=True):
        if digits_only.startswith(prefix):
            c_name, mapped_flag = COUNTRY_FLAG_MAP[prefix]
            return c_name, normalize_flag(raw_flag, c_name, country_code, phone_or_range) or mapped_flag
    c_name = country_text.strip() if country_text else "Unknown"
    return c_name, normalize_flag(raw_flag, c_name, country_code, phone_or_range)


def mask_phone_number(phone: str) -> str:
    digits = re.sub(r"\D", "", phone or "")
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


# --- Global Name Generator (1,000 First & Last Names) ---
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
    "Chinedu", "Emeka", "Obinna", "Kwame", "Kofi", "Sibusiso", "Sipho", "Kamau",
    "Jean", "Pierre", "Marie", "Claire", "Lukas", "Leon", "Marco", "Luca",
    "Alejandro", "Diego", "Lucia", "Sofia", "Aarav", "Ananya", "Haruto", "Sakura",
]
FIRST_NAMES_1000 = list(dict.fromkeys(n.strip() for n in FIRST_NAMES_1000 if n.strip()))
while len(FIRST_NAMES_1000) < 1000:
    FIRST_NAMES_1000.append(f"Amara{len(FIRST_NAMES_1000) + 1}")
FIRST_NAMES_1000 = FIRST_NAMES_1000[:1000]

LAST_NAMES_1000 = [
    "Geremew", "Abriham", "Williams", "Kassa", "Jones", "Kondara", "Dawit",
    "Wilson", "Taylor", "Anderson", "Mulugeta", "Dachasa", "White", "Harris",
    "Kebede", "Alemu", "Bekele", "Hailu", "Tesfaye", "Girma", "Wolde", "Mekonnen",
    "Smith", "Johnson", "Brown", "Davis", "Miller", "Moore", "Jackson", "Thompson",
    "Mohamed", "Ahmed", "Ali", "Omar", "Okafor", "Mensah", "Ndlovu", "Kamau",
    "Martin", "Bernard", "Muller", "Schmidt", "Rossi", "Russo", "Gonzalez", "Silva",
    "Sharma", "Patel", "Sato", "Suzuki", "Kim", "Lee", "Wang", "Ivanov",
]
LAST_NAMES_1000 = list(dict.fromkeys(n.strip() for n in LAST_NAMES_1000 if n.strip()))
while len(LAST_NAMES_1000) < 1000:
    LAST_NAMES_1000.append(f"Bello{len(LAST_NAMES_1000) + 1}")
LAST_NAMES_1000 = LAST_NAMES_1000[:1000]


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


# --- SL Virtual Number API Client (v1.0.0 Spec + Rate-Limit Guard) ---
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

    async def rent_number(
        self,
        range_val: str = "",
        service: str = "ANY (All Services)",
        tag: str | None = None,
        country_code: str | None = None,
    ) -> dict:
        payload: dict = {"service": service or "ANY (All Services)"}
        if range_val:
            payload["rangePrefix"] = range_val
        if tag:
            payload["tag"] = tag
        if country_code:
            payload["countryCode"] = country_code.upper()
        return await self._request("POST", "/api/v1/developer/rent", json_body=payload)

    async def check_otp(self, rental_id: str) -> dict:
        return await self._request("GET", f"/api/v1/developer/check-otp/{rental_id}")

    async def otp_monitor(
        self,
        limit: int = 100,
        service: str | None = None,
        tag: str | None = None,
        phone_number: str | None = None,
        since: str | None = None,
    ) -> dict:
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
        params = {"limit": min(max(int(limit), 1), 100)}
        return await self._request("GET", "/api/v1/developer/live-console", params=params)

    async def cancel_rental(self, rental_id: str) -> dict:
        return await self._request("POST", f"/api/v1/developer/cancel/{rental_id}")

    async def available_countries(self, service: str = "any") -> dict:
        return await self._request("GET", "/api/v1/developer/available-countries", params={"service": service})

    async def available_tags(self, country_code: str, service: str = "any") -> dict:
        return await self._request("GET", "/api/v1/developer/available-tags", params={"countryCode": country_code, "service": service})

    async def available_services(self, service: str = "any", country_code: str | None = None, flat: bool = False) -> dict:
        params: dict = {"service": service, "flat": str(flat).lower()}
        if country_code:
            params["countryCode"] = country_code
        return await self._request("GET", "/api/v1/developer/available-services", params=params)

    async def postman_json(self) -> dict:
        return await self._request("GET", "/api/v1/developer/postman.json")


slv_client = SLVirtualNumberClient(SLV_API_KEY, SLV_BASE_URL) if SLV_API_KEY else None


# --- Supabase Helpers ---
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
    row = {
        "service": service,
        "country": country,
        "country_code": (country_code or "").upper(),
        "flag": flag,
        "range": range_val,
        "tag": tag,
        "provider": "slvirtual",
    }
    if not supabase:
        DEFAULT_RANGES_SLV.append(row)
        return True
    try:
        supabase.table("managed_ranges").upsert(row, on_conflict="service, range, tag").execute()
        return True
    except Exception as e:
        logging.error(f"Error saving SL Virtual range: {e}")
        return False


def db_clear_slv_ranges() -> None:
    if not supabase:
        DEFAULT_RANGES_SLV[:] = []
        return
    try:
        supabase.table("managed_ranges").delete().eq("provider", "slvirtual").execute()
    except Exception as e:
        logging.error(f"Error clearing SL Virtual ranges: {e}")


# --- Formatting, Broadcast & Fanout ---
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

                rem = slv_client.rate_limit_remaining
                if rem is None or rem > 25:
                    async with _allocations_lock:
                        remaining_items = list(active_allocations.items())[:10]
                    for alloc_key, info in remaining_items:
                        rental_id = info.get("rental_id")
                        if not rental_id:
                            continue
                        res = await slv_client.check_otp(str(rental_id))
                        if isinstance(res, dict) and res.get("status") == "success":
                            data_row = res.get("data") or {}
                            st = str(data_row.get("status") or "").upper()
                            if st in ("CANCELLED", "EXPIRED"):
                                async with _allocations_lock:
                                    active_allocations.pop(alloc_key, None)
                                continue
                            msgs = data_row.get("messages") or []
                            if st == "RECEIVED" or msgs:
                                target_num = str(data_row.get("phoneNumber") or info.get("number") or "")
                                if msgs:
                                    for m in msgs:
                                        m_id = str(m.get("id") or "")
                                        m_txt = str(m.get("fullSms") or "")
                                        m_otp = str(m.get("otpCode") or extract_code(m_txt))
                                        m_snd = str(m.get("senderCli") or data_row.get("service") or info.get("service") or "SLVIRTUAL")
                                        await dispatch_otp(app, info, target_num, m_otp, m_snd, m_txt, msg_id_override=m_id)
                                else:
                                    msg_text = str(data_row.get("fullSms") or "")
                                    otp_val = str(data_row.get("otpCode") or extract_code(msg_text))
                                    sender_val = str(data_row.get("service") or info.get("service") or "SLVIRTUAL")
                                    await dispatch_otp(app, info, target_num, otp_val, sender_val, msg_text)
                                async with _allocations_lock:
                                    active_allocations.pop(alloc_key, None)
                        await asyncio.sleep(0.35)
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


# --- Force-Join System ---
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


# --- Keyboards & Commands ---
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


async def cmd_test_sms(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    dummy_num = "+251922931099"
    c_name, flag = auto_detect_country_and_flag("Ethiopia", dummy_num, "ET", "🇪🇹")
    msg_text = "<#> 849201 is your Facebook verification code"
    info = {
        "chat_id": update.effective_chat.id,
        "country": c_name,
        "country_code": "ET",
        "flag": flag,
        "number": dummy_num,
        "provider": "slvirtual",
        "service": "Facebook",
    }
    await dispatch_otp(context.application, info, dummy_num, "849201", "Facebook", msg_text)
    await update.message.reply_text("✅ Test OTP queued.")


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
        await q.message.reply_text("Send `Service | Country | Range | Tag | CountryCode`", parse_mode="Markdown")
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
            c_code = str(item.get("countryCode") or "").upper()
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
            kb = InlineKeyboardMarkup([[InlineKeyboardButton("🔄 Refresh Code", callback_data=f"refresh_2fa_{secret}", style=random_btn_style())]])
            await q.edit_message_text(f"🔐 *Generated 2FA Code*\n\n🔑 Code: `{code}`\n⏳ Valid for ~{rem}s", parse_mode="Markdown", reply_markup=kb)
        except Exception:
            await q.edit_message_text("❌ Invalid 2FA secret key!")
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
        c_code = (r.get("country_code") or "").strip().upper() or None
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
            exp_rev = str(d.get("expectedRevenueUsd") or "")
            exp_at = str(d.get("expiresAt") or "")
            resp_cc = str(d.get("countryCode") or c_code or "")
            c_name, flag = auto_detect_country_and_flag(
                d.get("country") or r.get("country", ""),
                phone or r.get("range", ""),
                resp_cc,
                d.get("flag") or r.get("flag", ""),
            )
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
            meta_lines = [
                "✅ *Allocated ($0 upfront)*",
                f"👤 First Name: `{fname}`",
                f"👤 Last Name: `{lname}`",
                f"🏷 Rental ID: `{rental_id}`",
            ]
            if exp_rev:
                meta_lines.append(f"💵 Est. Payout: `${exp_rev} USD`")
            if exp_at:
                meta_lines.append(f"⏱ Expires: `{exp_at}`")
            msg_out = await q.edit_message_text("\n".join(meta_lines), parse_mode="Markdown", reply_markup=kb)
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
            kb = InlineKeyboardMarkup([[InlineKeyboardButton("🔄 Refresh Code", callback_data=f"refresh_2fa_{secret}", style=random_btn_style())]])
            await msg.reply_text(f"🔐 *Generated 2FA Code*\n\n🔑 Code: `{code}`\n⏳ Valid for ~{rem}s", parse_mode="Markdown", reply_markup=kb)
        except Exception:
            await msg.reply_text("❌ Invalid 2FA secret key!", reply_markup=get_main_keyboard())
        return

    if ud.get("waiting_slv_range"):
        ud["waiting_slv_range"] = False
        parts = [p.strip() for p in text.split("|")]
        if len(parts) < 3:
            await msg.reply_text("⚠️ Use `Service | Country | Range | Tag | CountryCode`", parse_mode="Markdown")
            return
        srv, cnt, rng = parts[0].upper(), parts[1], re.sub(r"\s+", "", parts[2])
        tag = parts[3] if len(parts) >= 4 else ""
        cc = (parts[4] if len(parts) >= 5 else "").upper()
        c_name, flag = auto_detect_country_and_flag(cnt, rng, cc, "")
        ok = await asyncio.to_thread(db_add_slv_range, srv, c_name, flag, rng, tag, cc)
        await msg.reply_text("✅ Saved." if ok else "❌ Failed.", reply_markup=get_main_keyboard())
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
            await msg.reply_text(
                f"💰 *Balance:* `{d.get('balanceUsd', '0.00')} {d.get('currency', 'USD')}`\n👤 Account: `{d.get('username', '')}`",
                parse_mode="Markdown",
            )
        else:
            await msg.reply_text(f"❌ `{res.get('message', 'error')}`", parse_mode="Markdown")
    elif "Active Engine" in text:
        async with _allocations_lock:
            active_cnt = len(active_allocations)
        rem = slv_client.rate_limit_remaining if slv_client else None
        await msg.reply_text(
            f"⚡ SL Virtual engine online.\n• Active rentals: `{active_cnt}`\n• Rate limit remaining: `{rem if rem is not None else 'N/A'}`",
            parse_mode="Markdown",
        )
    elif "Live Feed" in text:
        if not slv_client:
            await msg.reply_text("⚠️ `SLV_API_KEY` not set.", parse_mode="Markdown")
            return
        res = await slv_client.live_console(limit=10)
        rows = res.get("data") or [] if res.get("status") == "success" else []
        if not rows:
            await msg.reply_text("📭 No recent live console events.")
            return
        lines = []
        for row in rows[:10]:
            flag = normalize_flag(row.get("flag"), row.get("country", ""), "", row.get("rangePrefix", ""))
            lines.append(
                f"{flag} `{row.get('maskedNumber', '')}` | {row.get('service', '')} | `{row.get('otpCode', '')}`"
            )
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
    app.add_handler(CommandHandler("test_sms", cmd_test_sms))
    app.add_handler(CallbackQueryHandler(verify_force_join_callback, pattern="^verify_force_join$"))
    app.add_handler(CallbackQueryHandler(admin_callback_handler, pattern="^slv_(add|sync|clear|toggle_fake|broadcast)$"))
    app.add_handler(CallbackQueryHandler(user_callback_handler, pattern="^(slv_rent_|slv_cancel_|refresh_2fa_)"))
    app.add_handler(MessageHandler(filters.ChatType.GROUPS & filters.StatusUpdate.ALL, handle_group_tracking))
    app.add_handler(MessageHandler(filters.ALL & ~filters.COMMAND, handle_text_messages))
    app.run_polling(drop_pending_updates=True)
