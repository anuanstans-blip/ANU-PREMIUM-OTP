import asyncio
import hashlib
import html
import json
import logging
import os
import random
import re
import time

import httpx
import pyotp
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

from keep_alive import keep_alive

# --- Configuration via Environment Variables ---
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip(" '\"")

_admin_raw = os.getenv("ADMIN_ID", "0").strip(" '\"")
ADMIN_ID = int(_admin_raw) if _admin_raw.isdigit() else 0

_channel_raw = os.getenv("CHANNEL_CHAT_ID", "0").strip(" '\"")
CHANNEL_CHAT_ID = int(_channel_raw) if _channel_raw.lstrip("-").isdigit() else 0

CHANNEL_URL = os.getenv("CHANNEL_URL", "https://t.me/").strip(" '\"")

BASHA_TOKEN = os.getenv("BASHA_TOKEN", os.getenv("BASHA_API_KEY", "")).strip(" '\"")
BASHA_BASE_URL = os.getenv("BASHA_BASE_URL", "https://basha.cc").strip(" '\"")
BASHA_NUMBERS_TABLE = os.getenv("BASHA_NUMBERS_TABLE", "basha_numbers").strip(" '\"")
BASHA_OTPS_TABLE = os.getenv("BASHA_OTPS_TABLE", "basha_processed_otps").strip(" '\"")

CORE_TOKEN = os.getenv("CORE_TOKEN", os.getenv("CORE_API_KEY", "nawab_c55ea73fb4f9ddeafc6e85545ac732347f00becf")).strip(" '\"")
CORE_BASE_URL = os.getenv("CORE_BASE_URL", "http://77.216.254.2").strip(" '\"")
CORE_POLL_INTERVAL_SECONDS = float(os.getenv("CORE_POLL_INTERVAL_SECONDS", "2.0").strip(" '\"") or "2.0")

SLV_API_KEY = os.getenv("SLV_API_KEY", "").strip(" '\"")
SLV_BASE_URL = os.getenv("SLV_BASE_URL", "https://slvirtualnumber.com").strip(" '\"")
SLV_POLL_INTERVAL_SECONDS = float(os.getenv("SLV_POLL_INTERVAL_SECONDS", "4.0").strip(" '\"") or "4.0")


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
MAX_SEEN_SIZE = 5000

COUNTRY_BROADCAST_COOLDOWN_SECONDS = 1800.0
last_country_broadcast_at: dict[str, float] = {}
_country_broadcast_lock = asyncio.Lock()

otp_dispatch_queue = asyncio.Queue()

fake_otp_settings = {
    "enabled": False,
    "interval": 15,
}

LIVEACCESS_CACHE_TTL_SECONDS = 45.0
LIVEACCESS_REFRESH_INTERVAL_SECONDS = 30.0
_liveaccess_cache = {
    "ranges": [],
    "updated_at": 0.0,
}
_liveaccess_lock = asyncio.Lock()

# --- In-Memory Caches for Users & Groups (60s TTL) ---
AUDIENCE_CACHE_TTL_SECONDS = 60.0
_users_cache: dict = {"data": [], "updated_at": 0.0}
_groups_cache: dict = {"data": [], "updated_at": 0.0}

# Concurrency limit for Telegram broadcast fanout
BROADCAST_CONCURRENCY = 15
BASHA_POLL_INTERVAL_SECONDS = 1.8

DEFAULT_RANGES_BASHA: list[dict] = []

# --- Social Media Sender ID Filter ---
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
]

LAST_NAMES_1000 = [
    "Geremew", "Abriham", "Williams", "Kassa", "Jones", "Kondara", "Dawit",
    "Wilson", "Taylor", "Anderson", "Mulugeta", "Dachasa", "White", "Harris",
    "Martin", "Takele", "Garcia", "Martinez", "Munuro", "Asaminew", "Rodriguez", "Tadesse",
    "Kebede", "Alemu", "Bekele", "Hailu", "Tesfaye", "Girma", "Wolde", "Mekonnen",
    "Smith", "Johnson", "Brown", "Davis", "Miller", "Moore", "Jackson", "Thompson",
]

EXTRA_FIRST_NAMES = ['Daniel', 'Michael', 'David', 'Joseph', 'Thomas', 'Charles', 'Christopher', 'Matthew', 'Anthony', 'Mark', 'Steven', 'Paul', 'Andrew', 'Joshua', 'Kenneth', 'Kevin', 'Brian', 'George', 'Timothy', 'Ronald', 'Edward', 'Jason', 'Jeffrey', 'Ryan', 'Jacob', 'Gary', 'Nicholas', 'Eric', 'Jonathan', 'Stephen', 'Larry', 'Justin', 'Scott', 'Brandon', 'Benjamin', 'Samuel', 'Gregory', 'Frank', 'Raymond', 'Patrick', 'Jack', 'Dennis', 'Jerry', 'Tyler', 'Aaron', 'Jose', 'Adam', 'Nathan', 'Douglas', 'Zachary', 'Peter', 'Kyle', 'Walter', 'Ethan', 'Jeremy', 'Harold', 'Keith', 'Christian', 'Roger', 'Noah', 'Gerald', 'Carl', 'Terry', 'Sean', 'Austin', 'Arthur', 'Lawrence', 'Jesse', 'Dylan', 'Bryan', 'Joe', 'Jordan', 'Billy', 'Bruce', 'Albert', 'Willie', 'Gabriel', 'Logan', 'Alan', 'Juan', 'Wayne', 'Roy', 'Ralph', 'Randy', 'Eugene', 'Vincent', 'Russell', 'Elijah', 'Louis', 'Bobby', 'Philip', 'Johnny', 'Sarah', 'Elizabeth', 'Jennifer', 'Maria', 'Susan', 'Margaret', 'Dorothy', 'Lisa', 'Nancy', 'Karen', 'Betty', 'Helen', 'Sandra', 'Donna', 'Carol', 'Ruth', 'Sharon', 'Michelle', 'Laura', 'Kimberly', 'Deborah', 'Jessica', 'Shirley', 'Cynthia', 'Angela', 'Melissa', 'Brenda', 'Amy', 'Anna', 'Rebecca', 'Virginia', 'Kathleen', 'Pamela', 'Martha', 'Debra', 'Amanda', 'Stephanie', 'Carolyn', 'Christine', 'Marie', 'Janet', 'Catherine', 'Frances', 'Ann', 'Joyce', 'Diane', 'Alice', 'Julie', 'Heather', 'Teresa', 'Doris', 'Gloria', 'Evelyn', 'Jean', 'Cheryl', 'Mildred', 'Katherine', 'Joan', 'Ashley', 'Judith', 'Rose', 'Janice', 'Kelly', 'Nicole', 'Judy', 'Christina', 'Kathy', 'Theresa', 'Beverly', 'Denise', 'Tammy', 'Irene', 'Jane', 'Lori', 'Rachel', 'Marilyn', 'Andrea', 'Kathryn', 'Louise', 'Sara', 'Anne', 'Jacqueline', 'Wanda', 'Bonnie', 'Julia', 'Ruby', 'Lois', 'Tina', 'Phyllis', 'Norma', 'Paula', 'Diana', 'Annie', 'Lillian', 'Emily', 'Robin', 'Peggy', 'Crystal', 'Gladys', 'Rita', 'Dawn', 'Connie', 'Florence', 'Tracy', 'Edna', 'Tiffany', 'Carmen', 'Rosa', 'Cindy', 'Grace', 'Wendy', 'Victoria', 'Edith', 'Kim', 'Sherry', 'Sylvia', 'Josephine', 'Thelma', 'Shannon', 'Sheila', 'Ethel', 'Ellen', 'Elaine', 'Marjorie', 'Carrie', 'Charlotte', 'Monica', 'Esther', 'Pauline', 'Emma', 'Juanita', 'Anita', 'Rhonda', 'Hazel', 'Amber', 'Eva', 'Debbie', 'April', 'Leslie', 'Clara', 'Lucille', 'Jamie', 'Joanne', 'Eleanor', 'Valerie', 'Danielle', 'Megan', 'Alicia', 'Suzanne', 'Michele', 'Gail', 'Bertha', 'Darlene', 'Veronica', 'Jill', 'Erin', 'Geraldine', 'Lauren', 'Cathy', 'Joann', 'Lorraine', 'Lynn', 'Sally', 'Regina', 'Erica', 'Beatrice', 'Dolores', 'Bernice', 'Audrey', 'Yvonne', 'Annette', 'June', 'Samantha', 'Marion', 'Dana', 'Stacy', 'Ana', 'Renee', 'Ida', 'Vivian', 'Roberta', 'Holly', 'Britney', 'Melanie', 'Loretta', 'Yolanda', 'Jeanette', 'Laurie', 'Katie', 'Kristen', 'Vanessa', 'Alma', 'Sue', 'Elsie', 'Beth', 'Jeanne', 'Vicki', 'Carla', 'Tara', 'Rosemary', 'Eileen', 'Terri', 'Gertrude', 'Lucy', 'Tonya', 'Ella', 'Stacey', 'Wilma', 'Gina', 'Kristin', 'Jessie', 'Natalie', 'Agnes', 'Vera', 'Charlene', 'Bessie', 'Delores', 'Melinda', 'Pearl', 'Arlene', 'Maureen', 'Colleen', 'Allison', 'Tamara', 'Joy', 'Georgia', 'Constance', 'Lillie', 'Claudia', 'Jackie', 'Marcia', 'Tanya', 'Nellie', 'Minnie', 'Marlene', 'Heidi', 'Glenda', 'Lydia', 'Viola', 'Courtney', 'Marian', 'Stella', 'Caroline', 'Dora', 'Jo', 'Vickie', 'Mattie', 'Terry', 'Maxine', 'Irma', 'Mabel', 'Marsha', 'Myrtle', 'Lena', 'Christy', 'Deanna', 'Patsy', 'Hilda', 'Gwendolyn', 'Jennie', 'Nora', 'Margie', 'Nina', 'Cassandra', 'Leah', 'Penny', 'Kay', 'Priscilla', 'Naomi', 'Carole', 'Brandy', 'Olga', 'Billie', 'Dianne', 'Tracey', 'Leona', 'Jenny', 'Felicia', 'Sonia', 'Miriam', 'Velma', 'Becky', 'Bobbie', 'Violet', 'Kristina', 'Toni', 'Misty', 'Mae', 'Shelly', 'Daisy', 'Ramona', 'Sherri', 'Erika', 'Katrina', 'Claire', 'Lindsey', 'Lindsay', 'Geneva', 'Guadalupe', 'Belinda', 'Margarita', 'Sheryl', 'Cora', 'Faye', 'Ada', 'Natasha', 'Sabrina', 'Isabel', 'Marguerite', 'Hattie', 'Harriet', 'Molly', 'Cecilia', 'Kristi', 'Brandi', 'Blanche', 'Sandy', 'Rosie', 'Joanna', 'Iris', 'Eunice', 'Angie', 'Inez', 'Lynda', 'Madeline', 'Amelia', 'Alberta', 'Genevieve', 'Monique', 'Jodi', 'Maggie', 'Emilie', 'Ophelia', 'Alyssa', 'Millie', 'Kendra', 'Elsa', 'Mable', 'Marva', 'Imogene', 'Addie', 'Ruby', 'Bernadine', 'Aileen', 'Bennie', 'Leola', 'Norma', 'Margret', 'Phyllis', 'Lorena', 'Helga', 'Hester', 'Erin', 'Rechelle', 'Latoya', 'Christie', 'Letitia', 'Kelli', 'Clarice', 'Jessie', 'Polly', 'Layla', 'Kerry', 'Nadia', 'Trina', 'Jeri', 'Mandy', 'Leticia', 'Nita', 'Ottilie', 'Hillary', 'Toni', 'Selena', 'Ebony', 'Kaci', 'Kari', 'Marisol', 'Kira', 'Caitlin', 'Tasha', 'Jillian', 'Sasha', 'Tori', 'Kelsey', 'Krystal', 'Kirsten', 'Brianna', 'Cheyenne', 'Sierra', 'Kayla', 'Alexis', 'Haley', 'Savannah', 'Destiny', 'Makayla', 'Skylar']
EXTRA_LAST_NAMES = ['Moore', 'Jackson', 'Martin', 'Lee', 'Perez', 'Thompson', 'White', 'Harris', 'Sanchez', 'Clark', 'Ramirez', 'Lewis', 'Robinson', 'Walker', 'Young', 'Allen', 'King', 'Wright', 'Scott', 'Torres', 'Nguyen', 'Hill', 'Flores', 'Green', 'Adams', 'Nelson', 'Baker', 'Hall', 'Rivera', 'Campbell', 'Mitchell', 'Carter', 'Roberts', 'Gomez', 'Phillips', 'Evans', 'Turner', 'Diaz', 'Parker', 'Cruz', 'Edwards', 'Collins', 'Reyes', 'Stewart', 'Morris', 'Morales', 'Murphy', 'Cook', 'Rogers', 'Gutierrez', 'Ortiz', 'Morgan', 'Cooper', 'Peterson', 'Bailey', 'Reed', 'Kelly', 'Howard', 'Ramos', 'Kim', 'Cox', 'Ward', 'Richardson', 'Watson', 'Brooks', 'Chavez', 'Wood', 'James', 'Bennett', 'Gray', 'Mendoza', 'Ruiz', 'Hughes', 'Price', 'Alvarez', 'Castillo', 'Sanders', 'Patel', 'Myers', 'Long', 'Ross', 'Foster', 'Jimenez', 'Powell', 'Jenkins', 'Perry', 'Russell', 'Sullivan', 'Bell', 'Coleman', 'Butler', 'Henderson', 'Barnes', 'Gonzales', 'Fisher', 'Vasquez', 'Simmons', 'Romero', 'Jordan', 'Patterson', 'Alexander', 'Hamilton', 'Graham', 'Reynolds', 'Griffin', 'Wallace', 'Moreno', 'West', 'Cole', 'Hayes', 'Bryant', 'Herrera', 'Gibson', 'Ellis', 'Tran', 'Medina', 'Aguilar', 'Stevens', 'Murray', 'Ford', 'Castro', 'Marshall', 'Owens', 'Harrison', 'Fernandez', 'Mcdonald', 'Woods', 'Washington', 'Kennedy', 'Wells', 'Vargas', 'Henry', 'Chen', 'Freeman', 'Webb', 'Tucker', 'Guzman', 'Burns', 'Crawford', 'Olson', 'Simpson', 'Porter', 'Hunter', 'Gordon', 'Shaw', 'Snyder', 'Mason', 'Dixon', 'Munoz', 'Hunt', 'Hicks', 'Holmes', 'Palmer', 'Wagner', 'Black', 'Robertson', 'Boyd', 'Rose', 'Stone', 'Salazar', 'Fox', 'Warren', 'Mills', 'Meyer', 'Rice', 'Schmidt', 'Garza', 'Daniels', 'Ferguson', 'Nichols', 'Stephens', 'Soto', 'Weaver', 'Ryan', 'Gardner', 'Payne', 'Grant', 'Dunn', 'Kelley', 'Spencer', 'Hawkins', 'Arnold', 'Pierce', 'Vazquez', 'Hansen', 'Peters', 'Santos', 'Hart', 'Bradley', 'Knight', 'Elliott', 'Cunningham', 'Duncan', 'Armstrong', 'Hudson', 'Carroll', 'Lane', 'Riley', 'Andrews', 'Alvarado', 'Ray', 'Delgado', 'Berry', 'Perkins', 'Hoffman', 'Johnston', 'Matthews', 'Pena', 'Richards', 'Contreras', 'Willis', 'Carpenter', 'Lawrence', 'Sandoval', 'Guerrero', 'George', 'Chapman', 'Rios', 'Estrada', 'Ortega', 'Watkins', 'Greene', 'Nunez', 'Wheeler', 'Valdez', 'Harper', 'Burke', 'Larson', 'Santiago', 'Maldonado', 'Morrison', 'Franklin', 'Carlson', 'Austin', 'Dominguez', 'Carr', 'Lawson', 'Jacobs', 'Obrien', 'Lynch', 'Singh', 'Vega', 'Bishop', 'Montgomery', 'Oliver', 'Jensen', 'Harvey', 'Williamson', 'Gilbert', 'Dean', 'Sims', 'Espinoza', 'Howell', 'Li', 'Wong', 'Reid', 'Hanson', 'Le', 'Mccoy', 'Garrett', 'Burton', 'Fuller', 'Wang', 'Weber', 'Boniface', 'Karanja', 'Mwangi', 'Ochieng', 'Kamau', 'Njoroge', 'Mutua', 'Otieno', 'Mensah', 'Boateng', 'Owusu', 'Appiah', 'Amoah', 'Osei', 'Adjei', 'Bonsu', 'Adeyemi', 'Okafor', 'Balogun', 'Eze', 'Nwosu', 'Okonkwo', 'Adebayo', 'Ogundipe']

FIRST_NAMES_1000 = list(dict.fromkeys(
    [n.strip() for n in FIRST_NAMES_1000 if n.strip() and "frece" not in n.strip().lower()]
    + [n.strip() for n in EXTRA_FIRST_NAMES if n.strip()]
))

LAST_NAMES_1000 = list(dict.fromkeys(
    [n.strip() for n in LAST_NAMES_1000 if n.strip() and "frece" not in n.strip().lower()]
    + [n.strip() for n in EXTRA_LAST_NAMES if n.strip()]
))


def generate_random_english_name() -> tuple[str, str]:
    return random.choice(FIRST_NAMES_1000), random.choice(LAST_NAMES_1000)


# --- Database Helper Functions (with 60s caching for users/groups) ---

def db_add_user(user_id: int):
    if not supabase:
        return
    try:
        supabase.table("users").upsert({"user_id": user_id}, on_conflict="user_id").execute()
        if user_id not in _users_cache["data"]:
            _users_cache["data"].append(user_id)
    except Exception as e:
        logging.error(f"Error saving user to Supabase: {e}")


def db_get_all_users(force_refresh: bool = False) -> list:
    if not supabase:
        return []
    now = time.monotonic()
    if not force_refresh and _users_cache["data"] and (now - _users_cache["updated_at"]) < AUDIENCE_CACHE_TTL_SECONDS:
        return list(_users_cache["data"])
    try:
        response = supabase.table("users").select("user_id").execute()
        users = [row["user_id"] for row in response.data] if response.data else []
        _users_cache["data"] = users
        _users_cache["updated_at"] = now
        return list(users)
    except Exception as e:
        logging.error(f"Error fetching users for broadcast: {e}")
        return list(_users_cache["data"])


_groups_table_missing = False


def db_add_group(chat_id: int):
    global _groups_table_missing
    known_group_ids.add(chat_id)
    if chat_id not in _groups_cache["data"] and (not CHANNEL_CHAT_ID or chat_id != CHANNEL_CHAT_ID):
        _groups_cache["data"].append(chat_id)
    if not supabase or _groups_table_missing:
        return
    try:
        supabase.table("groups").upsert({"chat_id": chat_id}, on_conflict="chat_id").execute()
    except Exception as e:
        if "404" in str(e) or "PGRST205" in str(e):
            _groups_table_missing = True
        logging.debug(f"Group table upsert skipped/failed: {e}")


def db_get_all_groups(force_refresh: bool = False) -> list[int]:
    global _groups_table_missing
    now = time.monotonic()
    if not force_refresh and _groups_cache["data"] and (now - _groups_cache["updated_at"]) < AUDIENCE_CACHE_TTL_SECONDS:
        return list(_groups_cache["data"])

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
            logging.debug(f"Group table select skipped/failed: {e}")

    result = list(groups)
    _groups_cache["data"] = result
    _groups_cache["updated_at"] = now
    return list(result)


def db_get_managed_ranges(provider: str = "basha") -> list:
    if not supabase:
        return list(DEFAULT_RANGES_BASHA)
    try:
        response = supabase.table("managed_ranges_zebra").select("*").eq("provider", "basha").execute()
        return response.data if response.data else []
    except Exception as e:
        logging.error(f"Error fetching Basha ranges from Supabase: {e}")
        return []


def db_get_all_managed_ranges() -> list:
    return db_get_managed_ranges("basha")


def db_add_managed_range(
    service: str,
    country: str,
    flag: str,
    range_val: str,
    provider: str = "basha",
    tag: str = "",
) -> bool:
    if not supabase:
        DEFAULT_RANGES_BASHA.append({
            "service": service,
            "country": country,
            "flag": flag,
            "range": range_val,
            "provider": "basha",
            "tag": tag,
        })
        return True
    try:
        data = {
            "service": service,
            "country": country,
            "flag": flag,
            "range": range_val,
            "provider": "basha",
        }
        supabase.table("managed_ranges_zebra").upsert(data, on_conflict="service, range").execute()
        return True
    except Exception as e:
        logging.error(f"Error inserting Basha range to Supabase: {e}")
        return False


def db_delete_specific_range(range_val: str, service: str = None, provider: str = "basha"):
    if not supabase:
        DEFAULT_RANGES_BASHA[:] = [
            r for r in DEFAULT_RANGES_BASHA
            if not (r.get("range") == range_val and (not service or r.get("service") == service))
        ]
        return
    try:
        query = supabase.table("managed_ranges_zebra").delete().eq("range", range_val).eq("provider", "basha")
        if service:
            query = query.eq("service", service)
        query.execute()
    except Exception as e:
        logging.error(f"Error deleting Basha range from Supabase: {e}")


def db_clear_managed_ranges(provider: str = "basha"):
    if not supabase:
        DEFAULT_RANGES_BASHA[:] = []
        return
    try:
        supabase.table("managed_ranges_zebra").delete().eq("provider", "basha").execute()
    except Exception as e:
        logging.error(f"Error clearing Basha ranges from Supabase: {e}")


def invalidate_liveaccess_cache():
    _liveaccess_cache["updated_at"] = 0.0


def find_matching_db_range(phone_number: str, db_ranges: list[dict]) -> dict | None:
    target_digits = re.sub(r"\D", "", phone_number or "")
    if not target_digits:
        return None
    for row in db_ranges:
        rng_raw = (row.get("range") or "").strip()
        prefix_digits = re.sub(r"\D", "", rng_raw)
        if prefix_digits and target_digits.startswith(prefix_digits):
            return row
    return None


# --- Country & Flag Map ---
COUNTRY_FLAG_MAP = {
    'afghanistan': ('Afghanistan', '🇦🇫'),
    'af': ('Afghanistan', '🇦🇫'),
    'albania': ('Albania', '🇦🇱'),
    'al': ('Albania', '🇦🇱'),
    'algeria': ('Algeria', '🇩🇿'),
    'dz': ('Algeria', '🇩🇿'),
    'american samoa': ('American Samoa', '🇦🇸'),
    'as': ('American Samoa', '🇦🇸'),
    'andorra': ('Andorra', '🇦🇩'),
    'ad': ('Andorra', '🇦🇩'),
    'angola': ('Angola', '🇦🇴'),
    'ao': ('Angola', '🇦🇴'),
    'anguilla': ('Anguilla', '🇦🇮'),
    'ai': ('Anguilla', '🇦🇮'),
    'antigua and barbuda': ('Antigua and Barbuda', '🇦🇬'),
    'ag': ('Antigua and Barbuda', '🇦🇬'),
    'argentina': ('Argentina', '🇦🇷'),
    'ar': ('Argentina', '🇦🇷'),
    'armenia': ('Armenia', '🇦🇲'),
    'am': ('Armenia', '🇦🇲'),
    'aruba': ('Aruba', '🇦🇼'),
    'aw': ('Aruba', '🇦🇼'),
    'australia': ('Australia', '🇦🇺'),
    'au': ('Australia', '🇦🇺'),
    'austria': ('Austria', '🇦🇹'),
    'at': ('Austria', '🇦🇹'),
    'azerbaijan': ('Azerbaijan', '🇦🇿'),
    'az': ('Azerbaijan', '🇦🇿'),
    'bahamas': ('Bahamas', '🇧🇸'),
    'bs': ('Bahamas', '🇧🇸'),
    'bahrain': ('Bahrain', '🇧🇭'),
    'bh': ('Bahrain', '🇧🇭'),
    'bangladesh': ('Bangladesh', '🇧🇩'),
    'bd': ('Bangladesh', '🇧🇩'),
    'barbados': ('Barbados', '🇧🇧'),
    'bb': ('Barbados', '🇧🇧'),
    'belarus': ('Belarus', '🇧🇾'),
    'by': ('Belarus', '🇧🇾'),
    'belgium': ('Belgium', '🇧🇪'),
    'be': ('Belgium', '🇧🇪'),
    'belize': ('Belize', '🇧🇿'),
    'bz': ('Belize', '🇧🇿'),
    'benin': ('Benin', '🇧🇯'),
    'bj': ('Benin', '🇧🇯'),
    'bermuda': ('Bermuda', '🇧🇲'),
    'bm': ('Bermuda', '🇧🇲'),
    'bhutan': ('Bhutan', '🇧🇹'),
    'bt': ('Bhutan', '🇧🇹'),
    'bolivia': ('Bolivia', '🇧🇴'),
    'bo': ('Bolivia', '🇧🇴'),
    'bosnia and herzegovina': ('Bosnia and Herzegovina', '🇧🇦'),
    'ba': ('Bosnia and Herzegovina', '🇧🇦'),
    'botswana': ('Botswana', '🇧🇼'),
    'bw': ('Botswana', '🇧🇼'),
    'brazil': ('Brazil', '🇧🇷'),
    'br': ('Brazil', '🇧🇷'),
    'british virgin islands': ('British Virgin Islands', '🇻🇬'),
    'vg': ('British Virgin Islands', '🇻🇬'),
    'brunei': ('Brunei', '🇧🇳'),
    'bn': ('Brunei', '🇧🇳'),
    'bulgaria': ('Bulgaria', '🇧🇬'),
    'bg': ('Bulgaria', '🇧🇬'),
    'burkina faso': ('Burkina Faso', '🇧🇫'),
    'bf': ('Burkina Faso', '🇧🇫'),
    'burundi': ('Burundi', '🇧🇮'),
    'bi': ('Burundi', '🇧🇮'),
    'cabo verde': ('Cabo Verde', '🇨🇻'),
    'cv': ('Cabo Verde', '🇨🇻'),
    'cape verde': ('Cabo Verde', '🇨🇻'),
    'cambodia': ('Cambodia', '🇰🇭'),
    'kh': ('Cambodia', '🇰🇭'),
    'cameroon': ('Cameroon', '🇨🇲'),
    'cm': ('Cameroon', '🇨🇲'),
    'canada': ('Canada', '🇨🇦'),
    'ca': ('Canada', '🇨🇦'),
    'cayman islands': ('Cayman Islands', '🇰🇾'),
    'ky': ('Cayman Islands', '🇰🇾'),
    'central african republic': ('Central African Republic', '🇨🇫'),
    'cf': ('Central African Republic', '🇨🇫'),
    'chad': ('Chad', '🇹🇩'),
    'td': ('Chad', '🇹🇩'),
    'chile': ('Chile', '🇨🇱'),
    'cl': ('Chile', '🇨🇱'),
    'china': ('China', '🇨🇳'),
    'cn': ('China', '🇨🇳'),
    'colombia': ('Colombia', '🇨🇴'),
    'co': ('Colombia', '🇨🇴'),
    'comoros': ('Comoros', '🇰🇲'),
    'km': ('Comoros', '🇰🇲'),
    'congo': ('Congo', '🇨🇬'),
    'cg': ('Congo', '🇨🇬'),
    'republic of the congo': ('Congo', '🇨🇬'),
    'dr congo': ('DR Congo', '🇨🇩'),
    'cd': ('DR Congo', '🇨🇩'),
    'democratic republic of the congo': ('DR Congo', '🇨🇩'),
    'congo-kinshasa': ('DR Congo', '🇨🇩'),
    'cook islands': ('Cook Islands', '🇨🇰'),
    'ck': ('Cook Islands', '🇨🇰'),
    'costa rica': ('Costa Rica', '🇨🇷'),
    'cr': ('Costa Rica', '🇨🇷'),
    'croatia': ('Croatia', '🇭🇷'),
    'hr': ('Croatia', '🇭🇷'),
    'cuba': ('Cuba', '🇨🇺'),
    'cu': ('Cuba', '🇨🇺'),
    'curacao': ('Curacao', '🇨🇼'),
    'cw': ('Curacao', '🇨🇼'),
    'curaçao': ('Curacao', '🇨🇼'),
    'cyprus': ('Cyprus', '🇨🇾'),
    'cy': ('Cyprus', '🇨🇾'),
    'czechia': ('Czechia', '🇨🇿'),
    'cz': ('Czechia', '🇨🇿'),
    'czech republic': ('Czechia', '🇨🇿'),
    'denmark': ('Denmark', '🇩🇰'),
    'dk': ('Denmark', '🇩🇰'),
    'djibouti': ('Djibouti', '🇩🇯'),
    'dj': ('Djibouti', '🇩🇯'),
    'dominica': ('Dominica', '🇩🇲'),
    'dm': ('Dominica', '🇩🇲'),
    'dominican republic': ('Dominican Republic', '🇩🇴'),
    'do': ('Dominican Republic', '🇩🇴'),
    'ecuador': ('Ecuador', '🇪🇨'),
    'ec': ('Ecuador', '🇪🇨'),
    'egypt': ('Egypt', '🇪🇬'),
    'eg': ('Egypt', '🇪🇬'),
    'el salvador': ('El Salvador', '🇸🇻'),
    'sv': ('El Salvador', '🇸🇻'),
    'equatorial guinea': ('Equatorial Guinea', '🇬🇶'),
    'gq': ('Equatorial Guinea', '🇬🇶'),
    'eritrea': ('Eritrea', '🇪🇷'),
    'er': ('Eritrea', '🇪🇷'),
    'estonia': ('Estonia', '🇪🇪'),
    'ee': ('Estonia', '🇪🇪'),
    'eswatini': ('Eswatini', '🇸🇿'),
    'sz': ('Eswatini', '🇸🇿'),
    'swaziland': ('Eswatini', '🇸🇿'),
    'ethiopia': ('Ethiopia', '🇪🇹'),
    'et': ('Ethiopia', '🇪🇹'),
    'falkland islands': ('Falkland Islands', '🇫🇰'),
    'fk': ('Falkland Islands', '🇫🇰'),
    'faroe islands': ('Faroe Islands', '🇫🇴'),
    'fo': ('Faroe Islands', '🇫🇴'),
    'fiji': ('Fiji', '🇫🇯'),
    'fj': ('Fiji', '🇫🇯'),
    'finland': ('Finland', '🇫🇮'),
    'fi': ('Finland', '🇫🇮'),
    'france': ('France', '🇫🇷'),
    'fr': ('France', '🇫🇷'),
    'french guiana': ('French Guiana', '🇬🇫'),
    'gf': ('French Guiana', '🇬🇫'),
    'french polynesia': ('French Polynesia', '🇵🇫'),
    'pf': ('French Polynesia', '🇵🇫'),
    'gabon': ('Gabon', '🇬🇦'),
    'ga': ('Gabon', '🇬🇦'),
    'gambia': ('Gambia', '🇬🇲'),
    'gm': ('Gambia', '🇬🇲'),
    'georgia': ('Georgia', '🇬🇪'),
    'ge': ('Georgia', '🇬🇪'),
    'germany': ('Germany', '🇩🇪'),
    'de': ('Germany', '🇩🇪'),
    'ghana': ('Ghana', '🇬🇭'),
    'gh': ('Ghana', '🇬🇭'),
    'gibraltar': ('Gibraltar', '🇬🇮'),
    'gi': ('Gibraltar', '🇬🇮'),
    'greece': ('Greece', '🇬🇷'),
    'gr': ('Greece', '🇬🇷'),
    'greenland': ('Greenland', '🇬🇱'),
    'gl': ('Greenland', '🇬🇱'),
    'grenada': ('Grenada', '🇬🇩'),
    'gd': ('Grenada', '🇬🇩'),
    'guadeloupe': ('Guadeloupe', '🇬🇵'),
    'gp': ('Guadeloupe', '🇬🇵'),
    'guam': ('Guam', '🇬🇺'),
    'gu': ('Guam', '🇬🇺'),
    'guatemala': ('Guatemala', '🇬🇹'),
    'gt': ('Guatemala', '🇬🇹'),
    'guernsey': ('Guernsey', '🇬🇬'),
    'gg': ('Guernsey', '🇬🇬'),
    'guinea': ('Guinea', '🇬🇳'),
    'gn': ('Guinea', '🇬🇳'),
    'guinea-bissau': ('Guinea-Bissau', '🇬🇼'),
    'gw': ('Guinea-Bissau', '🇬🇼'),
    'guyana': ('Guyana', '🇬🇾'),
    'gy': ('Guyana', '🇬🇾'),
    'haiti': ('Haiti', '🇭🇹'),
    'ht': ('Haiti', '🇭🇹'),
    'honduras': ('Honduras', '🇭🇳'),
    'hn': ('Honduras', '🇭🇳'),
    'hong kong': ('Hong Kong', '🇭🇰'),
    'hk': ('Hong Kong', '🇭🇰'),
    'hungary': ('Hungary', '🇭🇺'),
    'hu': ('Hungary', '🇭🇺'),
    'iceland': ('Iceland', '🇮🇸'),
    'is': ('Iceland', '🇮🇸'),
    'india': ('India', '🇮🇳'),
    'in': ('India', '🇮🇳'),
    'indonesia': ('Indonesia', '🇮🇩'),
    'id': ('Indonesia', '🇮🇩'),
    'iran': ('Iran', '🇮🇷'),
    'ir': ('Iran', '🇮🇷'),
    'iraq': ('Iraq', '🇮🇶'),
    'iq': ('Iraq', '🇮🇶'),
    'ireland': ('Ireland', '🇮🇪'),
    'ie': ('Ireland', '🇮🇪'),
    'isle of man': ('Isle of Man', '🇮🇲'),
    'im': ('Isle of Man', '🇮🇲'),
    'israel': ('Israel', '🇮🇱'),
    'il': ('Israel', '🇮🇱'),
    'italy': ('Italy', '🇮🇹'),
    'it': ('Italy', '🇮🇹'),
    'ivory coast': ('Ivory Coast', '🇨🇮'),
    'ci': ('Ivory Coast', '🇨🇮'),
    "cote d'ivoire": ('Ivory Coast', '🇨🇮'),
    'cote divoire': ('Ivory Coast', '🇨🇮'),
    'jamaica': ('Jamaica', '🇯🇲'),
    'jm': ('Jamaica', '🇯🇲'),
    'japan': ('Japan', '🇯🇵'),
    'jp': ('Japan', '🇯🇵'),
    'jersey': ('Jersey', '🇯🇪'),
    'je': ('Jersey', '🇯🇪'),
    'jordan': ('Jordan', '🇯🇴'),
    'jo': ('Jordan', '🇯🇴'),
    'kazakhstan': ('Kazakhstan', '🇰🇿'),
    'kz': ('Kazakhstan', '🇰🇿'),
    'kenya': ('Kenya', '🇰🇪'),
    'ke': ('Kenya', '🇰🇪'),
    'kiribati': ('Kiribati', '🇰🇮'),
    'ki': ('Kiribati', '🇰🇮'),
    'kosovo': ('Kosovo', '🇽🇰'),
    'xk': ('Kosovo', '🇽🇰'),
    'kuwait': ('Kuwait', '🇰🇼'),
    'kw': ('Kuwait', '🇰🇼'),
    'kyrgyzstan': ('Kyrgyzstan', '🇰🇬'),
    'kg': ('Kyrgyzstan', '🇰🇬'),
    'laos': ('Laos', '🇱🇦'),
    'la': ('Laos', '🇱🇦'),
    'latvia': ('Latvia', '🇱🇻'),
    'lv': ('Latvia', '🇱🇻'),
    'lebanon': ('Lebanon', '🇱🇧'),
    'lb': ('Lebanon', '🇱🇧'),
    'lesotho': ('Lesotho', '🇱🇸'),
    'ls': ('Lesotho', '🇱🇸'),
    'liberia': ('Liberia', '🇱🇷'),
    'lr': ('Liberia', '🇱🇷'),
    'libya': ('Libya', '🇱🇾'),
    'ly': ('Libya', '🇱🇾'),
    'liechtenstein': ('Liechtenstein', '🇱🇮'),
    'li': ('Liechtenstein', '🇱🇮'),
    'lithuania': ('Lithuania', '🇱🇹'),
    'lt': ('Lithuania', '🇱🇹'),
    'luxembourg': ('Luxembourg', '🇱🇺'),
    'lu': ('Luxembourg', '🇱🇺'),
    'macao': ('Macao', '🇲🇴'),
    'mo': ('Macao', '🇲🇴'),
    'macau': ('Macao', '🇲🇴'),
    'madagascar': ('Madagascar', '🇲🇬'),
    'mg': ('Madagascar', '🇲🇬'),
    'malawi': ('Malawi', '🇲🇼'),
    'mw': ('Malawi', '🇲🇼'),
    'malaysia': ('Malaysia', '🇲🇾'),
    'my': ('Malaysia', '🇲🇾'),
    'maldives': ('Maldives', '🇲🇻'),
    'mv': ('Maldives', '🇲🇻'),
    'mali': ('Mali', '🇲🇱'),
    'ml': ('Mali', '🇲🇱'),
    'malta': ('Malta', '🇲🇹'),
    'mt': ('Malta', '🇲🇹'),
    'marshall islands': ('Marshall Islands', '🇲🇭'),
    'mh': ('Marshall Islands', '🇲🇭'),
    'martinique': ('Martinique', '🇲🇶'),
    'mq': ('Martinique', '🇲🇶'),
    'mauritania': ('Mauritania', '🇲🇷'),
    'mr': ('Mauritania', '🇲🇷'),
    'mauritius': ('Mauritius', '🇲🇺'),
    'mu': ('Mauritius', '🇲🇺'),
    'mayotte': ('Mayotte', '🇾🇹'),
    'yt': ('Mayotte', '🇾🇹'),
    'mexico': ('Mexico', '🇲🇽'),
    'mx': ('Mexico', '🇲🇽'),
    'micronesia': ('Micronesia', '🇫🇲'),
    'fm': ('Micronesia', '🇫🇲'),
    'moldova': ('Moldova', '🇲🇩'),
    'md': ('Moldova', '🇲🇩'),
    'monaco': ('Monaco', '🇲🇨'),
    'mc': ('Monaco', '🇲🇨'),
    'mongolia': ('Mongolia', '🇲🇳'),
    'mn': ('Mongolia', '🇲🇳'),
    'montenegro': ('Montenegro', '🇲🇪'),
    'me': ('Montenegro', '🇲🇪'),
    'montserrat': ('Montserrat', '🇲🇸'),
    'ms': ('Montserrat', '🇲🇸'),
    'morocco': ('Morocco', '🇲🇦'),
    'ma': ('Morocco', '🇲🇦'),
    'mozambique': ('Mozambique', '🇲🇿'),
    'mz': ('Mozambique', '🇲🇿'),
    'myanmar': ('Myanmar', '🇲🇲'),
    'mm': ('Myanmar', '🇲🇲'),
    'burma': ('Myanmar', '🇲🇲'),
    'namibia': ('Namibia', '🇳🇦'),
    'na': ('Namibia', '🇳🇦'),
    'nauru': ('Nauru', '🇳🇷'),
    'nr': ('Nauru', '🇳🇷'),
    'nepal': ('Nepal', '🇳🇵'),
    'np': ('Nepal', '🇳🇵'),
    'netherlands': ('Netherlands', '🇳🇱'),
    'nl': ('Netherlands', '🇳🇱'),
    'new caledonia': ('New Caledonia', '🇳🇨'),
    'nc': ('New Caledonia', '🇳🇨'),
    'new zealand': ('New Zealand', '🇳🇿'),
    'nz': ('New Zealand', '🇳🇿'),
    'nicaragua': ('Nicaragua', '🇳🇮'),
    'ni': ('Nicaragua', '🇳🇮'),
    'niger': ('Niger', '🇳🇪'),
    'ne': ('Niger', '🇳🇪'),
    'nigeria': ('Nigeria', '🇳🇬'),
    'ng': ('Nigeria', '🇳🇬'),
    'niue': ('Niue', '🇳🇺'),
    'nu': ('Niue', '🇳🇺'),
    'norfolk island': ('Norfolk Island', '🇳🇫'),
    'nf': ('Norfolk Island', '🇳🇫'),
    'north korea': ('North Korea', '🇰🇵'),
    'kp': ('North Korea', '🇰🇵'),
    'north macedonia': ('North Macedonia', '🇲🇰'),
    'mk': ('North Macedonia', '🇲🇰'),
    'macedonia': ('North Macedonia', '🇲🇰'),
    'northern mariana islands': ('Northern Mariana Islands', '🇲🇵'),
    'mp': ('Northern Mariana Islands', '🇲🇵'),
    'norway': ('Norway', '🇳🇴'),
    'no': ('Norway', '🇳🇴'),
    'oman': ('Oman', '🇴🇲'),
    'om': ('Oman', '🇴🇲'),
    'pakistan': ('Pakistan', '🇵🇰'),
    'pk': ('Pakistan', '🇵🇰'),
    'palau': ('Palau', '🇵🇼'),
    'pw': ('Palau', '🇵🇼'),
    'palestine': ('Palestine', '🇵🇸'),
    'ps': ('Palestine', '🇵🇸'),
    'panama': ('Panama', '🇵🇦'),
    'pa': ('Panama', '🇵🇦'),
    'papua new guinea': ('Papua New Guinea', '🇵🇬'),
    'pg': ('Papua New Guinea', '🇵🇬'),
    'paraguay': ('Paraguay', '🇵🇾'),
    'py': ('Paraguay', '🇵🇾'),
    'peru': ('Peru', '🇵🇪'),
    'pe': ('Peru', '🇵🇪'),
    'philippines': ('Philippines', '🇵🇭'),
    'ph': ('Philippines', '🇵🇭'),
    'poland': ('Poland', '🇵🇱'),
    'pl': ('Poland', '🇵🇱'),
    'portugal': ('Portugal', '🇵🇹'),
    'pt': ('Portugal', '🇵🇹'),
    'puerto rico': ('Puerto Rico', '🇵🇷'),
    'pr': ('Puerto Rico', '🇵🇷'),
    'qatar': ('Qatar', '🇶🇦'),
    'qa': ('Qatar', '🇶🇦'),
    'reunion': ('Reunion', '🇷🇪'),
    're': ('Reunion', '🇷🇪'),
    'réunion': ('Reunion', '🇷🇪'),
    'romania': ('Romania', '🇷🇴'),
    'ro': ('Romania', '🇷🇴'),
    'russia': ('Russia', '🇷🇺'),
    'ru': ('Russia', '🇷🇺'),
    'rwanda': ('Rwanda', '🇷🇼'),
    'rw': ('Rwanda', '🇷🇼'),
    'saint barthelemy': ('Saint Barthelemy', '🇧🇱'),
    'bl': ('Saint Barthelemy', '🇧🇱'),
    'saint helena': ('Saint Helena', '🇸🇭'),
    'sh': ('Saint Helena', '🇸🇭'),
    'saint kitts and nevis': ('Saint Kitts and Nevis', '🇰🇳'),
    'kn': ('Saint Kitts and Nevis', '🇰🇳'),
    'saint lucia': ('Saint Lucia', '🇱🇨'),
    'lc': ('Saint Lucia', '🇱🇨'),
    'saint martin': ('Saint Martin', '🇲🇫'),
    'mf': ('Saint Martin', '🇲🇫'),
    'saint pierre and miquelon': ('Saint Pierre and Miquelon', '🇵🇲'),
    'pm': ('Saint Pierre and Miquelon', '🇵🇲'),
    'saint vincent and the grenadines': ('Saint Vincent and the Grenadines', '🇻🇨'),
    'vc': ('Saint Vincent and the Grenadines', '🇻🇨'),
    'samoa': ('Samoa', '🇼🇸'),
    'ws': ('Samoa', '🇼🇸'),
    'san marino': ('San Marino', '🇸🇲'),
    'sm': ('San Marino', '🇸🇲'),
    'sao tome and principe': ('Sao Tome and Principe', '🇸🇹'),
    'st': ('Sao Tome and Principe', '🇸🇹'),
    'saudi arabia': ('Saudi Arabia', '🇸🇦'),
    'sa': ('Saudi Arabia', '🇸🇦'),
    'senegal': ('Senegal', '🇸🇳'),
    'sn': ('Senegal', '🇸🇳'),
    'serbia': ('Serbia', '🇷🇸'),
    'rs': ('Serbia', '🇷🇸'),
    'seychelles': ('Seychelles', '🇸🇨'),
    'sc': ('Seychelles', '🇸🇨'),
    'sierra leone': ('Sierra Leone', '🇸🇱'),
    'sl': ('Sierra Leone', '🇸🇱'),
    'singapore': ('Singapore', '🇸🇬'),
    'sg': ('Singapore', '🇸🇬'),
    'sint maarten': ('Sint Maarten', '🇸🇽'),
    'sx': ('Sint Maarten', '🇸🇽'),
    'slovakia': ('Slovakia', '🇸🇰'),
    'sk': ('Slovakia', '🇸🇰'),
    'slovenia': ('Slovenia', '🇸🇮'),
    'si': ('Slovenia', '🇸🇮'),
    'solomon islands': ('Solomon Islands', '🇸🇧'),
    'sb': ('Solomon Islands', '🇸🇧'),
    'somalia': ('Somalia', '🇸🇴'),
    'so': ('Somalia', '🇸🇴'),
    'south africa': ('South Africa', '🇿🇦'),
    'za': ('South Africa', '🇿🇦'),
    'south korea': ('South Korea', '🇰🇷'),
    'kr': ('South Korea', '🇰🇷'),
    'south sudan': ('South Sudan', '🇸🇸'),
    'ss': ('South Sudan', '🇸🇸'),
    'spain': ('Spain', '🇪🇸'),
    'es': ('Spain', '🇪🇸'),
    'sri lanka': ('Sri Lanka', '🇱🇰'),
    'lk': ('Sri Lanka', '🇱🇰'),
    'sudan': ('Sudan', '🇸🇩'),
    'sd': ('Sudan', '🇸🇩'),
    'suriname': ('Suriname', '🇸🇷'),
    'sr': ('Suriname', '🇸🇷'),
    'sweden': ('Sweden', '🇸🇪'),
    'se': ('Sweden', '🇸🇪'),
    'switzerland': ('Switzerland', '🇨🇭'),
    'ch': ('Switzerland', '🇨🇭'),
    'syria': ('Syria', '🇸🇾'),
    'sy': ('Syria', '🇸🇾'),
    'taiwan': ('Taiwan', '🇹🇼'),
    'tw': ('Taiwan', '🇹🇼'),
    'tajikistan': ('Tajikistan', '🇹🇯'),
    'tj': ('Tajikistan', '🇹🇯'),
    'tanzania': ('Tanzania', '🇹🇿'),
    'tz': ('Tanzania', '🇹🇿'),
    'thailand': ('Thailand', '🇹🇭'),
    'th': ('Thailand', '🇹🇭'),
    'timor-leste': ('Timor-Leste', '🇹🇱'),
    'tl': ('Timor-Leste', '🇹🇱'),
    'east timor': ('Timor-Leste', '🇹🇱'),
    'togo': ('Togo', '🇹🇬'),
    'tg': ('Togo', '🇹🇬'),
    'tokelau': ('Tokelau', '🇹🇰'),
    'tk': ('Tokelau', '🇹🇰'),
    'tonga': ('Tonga', '🇹🇴'),
    'to': ('Tonga', '🇹🇴'),
    'trinidad and tobago': ('Trinidad and Tobago', '🇹🇹'),
    'tt': ('Trinidad and Tobago', '🇹🇹'),
    'tunisia': ('Tunisia', '🇹🇳'),
    'tn': ('Tunisia', '🇹🇳'),
    'turkey': ('Turkey', '🇹🇷'),
    'tr': ('Turkey', '🇹🇷'),
    'turkiye': ('Turkey', '🇹🇷'),
    'türkiye': ('Turkey', '🇹🇷'),
    'turkmenistan': ('Turkmenistan', '🇹🇲'),
    'tm': ('Turkmenistan', '🇹🇲'),
    'turks and caicos islands': ('Turks and Caicos Islands', '🇹🇨'),
    'tc': ('Turks and Caicos Islands', '🇹🇨'),
    'tuvalu': ('Tuvalu', '🇹🇻'),
    'tv': ('Tuvalu', '🇹🇻'),
    'u.s. virgin islands': ('U.S. Virgin Islands', '🇻🇮'),
    'vi': ('U.S. Virgin Islands', '🇻🇮'),
    'uganda': ('Uganda', '🇺🇬'),
    'ug': ('Uganda', '🇺🇬'),
    'ukraine': ('Ukraine', '🇺🇦'),
    'ua': ('Ukraine', '🇺🇦'),
    'united arab emirates': ('United Arab Emirates', '🇦🇪'),
    'ae': ('United Arab Emirates', '🇦🇪'),
    'uae': ('United Arab Emirates', '🇦🇪'),
    'united kingdom': ('United Kingdom', '🇬🇧'),
    'gb': ('United Kingdom', '🇬🇧'),
    'uk': ('United Kingdom', '🇬🇧'),
    'england': ('United Kingdom', '🇬🇧'),
    'scotland': ('United Kingdom', '🇬🇧'),
    'wales': ('United Kingdom', '🇬🇧'),
    'united states': ('United States', '🇺🇸'),
    'us': ('United States', '🇺🇸'),
    'usa': ('United States', '🇺🇸'),
    'uruguay': ('Uruguay', '🇺🇾'),
    'uy': ('Uruguay', '🇺🇾'),
    'uzbekistan': ('Uzbekistan', '🇺🇿'),
    'uz': ('Uzbekistan', '🇺🇿'),
    'vanuatu': ('Vanuatu', '🇻🇺'),
    'vu': ('Vanuatu', '🇻🇺'),
    'vatican city': ('Vatican City', '🇻🇦'),
    'va': ('Vatican City', '🇻🇦'),
    'venezuela': ('Venezuela', '🇻🇪'),
    've': ('Venezuela', '🇻🇪'),
    'vietnam': ('Vietnam', '🇻🇳'),
    'vn': ('Vietnam', '🇻🇳'),
    'viet nam': ('Vietnam', '🇻🇳'),
    'wallis and futuna': ('Wallis and Futuna', '🇼🇫'),
    'wf': ('Wallis and Futuna', '🇼🇫'),
    'western sahara': ('Western Sahara', '🇪🇭'),
    'eh': ('Western Sahara', '🇪🇭'),
    'yemen': ('Yemen', '🇾🇪'),
    'ye': ('Yemen', '🇾🇪'),
    'zambia': ('Zambia', '🇿🇲'),
    'zm': ('Zambia', '🇿🇲'),
    'zimbabwe': ('Zimbabwe', '🇿🇼'),
    'zw': ('Zimbabwe', '🇿🇼'),
    '441481': ('Guernsey', '🇬🇬'),
    '441534': ('Jersey', '🇯🇪'),
    '441624': ('Isle of Man', '🇮🇲'),
    '1242': ('Bahamas', '🇧🇸'),
    '1246': ('Barbados', '🇧🇧'),
    '1264': ('Anguilla', '🇦🇮'),
    '1268': ('Antigua and Barbuda', '🇦🇬'),
    '1284': ('British Virgin Islands', '🇻🇬'),
    '1340': ('U.S. Virgin Islands', '🇻🇮'),
    '1345': ('Cayman Islands', '🇰🇾'),
    '1441': ('Bermuda', '🇧🇲'),
    '1473': ('Grenada', '🇬🇩'),
    '1649': ('Turks and Caicos Islands', '🇹🇨'),
    '1664': ('Montserrat', '🇲🇸'),
    '1670': ('Northern Mariana Islands', '🇲🇵'),
    '1671': ('Guam', '🇬🇺'),
    '1684': ('American Samoa', '🇦🇸'),
    '1721': ('Sint Maarten', '🇸🇽'),
    '1758': ('Saint Lucia', '🇱🇨'),
    '1767': ('Dominica', '🇩🇲'),
    '1784': ('Saint Vincent and the Grenadines', '🇻🇨'),
    '1787': ('Puerto Rico', '🇵🇷'),
    '1809': ('Dominican Republic', '🇩🇴'),
    '1829': ('Dominican Republic', '🇩🇴'),
    '1849': ('Dominican Republic', '🇩🇴'),
    '1868': ('Trinidad and Tobago', '🇹🇹'),
    '1869': ('Saint Kitts and Nevis', '🇰🇳'),
    '1876': ('Jamaica', '🇯🇲'),
    '1939': ('Puerto Rico', '🇵🇷'),
    '5999': ('Curacao', '🇨🇼'),
    '211': ('South Sudan', '🇸🇸'),
    '212': ('Morocco', '🇲🇦'),
    '213': ('Algeria', '🇩🇿'),
    '216': ('Tunisia', '🇹🇳'),
    '218': ('Libya', '🇱🇾'),
    '220': ('Gambia', '🇬🇲'),
    '221': ('Senegal', '🇸🇳'),
    '222': ('Mauritania', '🇲🇷'),
    '223': ('Mali', '🇲🇱'),
    '224': ('Guinea', '🇬🇳'),
    '225': ('Ivory Coast', '🇨🇮'),
    '226': ('Burkina Faso', '🇧🇫'),
    '227': ('Niger', '🇳🇪'),
    '228': ('Togo', '🇹🇬'),
    '229': ('Benin', '🇧🇯'),
    '230': ('Mauritius', '🇲🇺'),
    '231': ('Liberia', '🇱🇷'),
    '232': ('Sierra Leone', '🇸🇱'),
    '233': ('Ghana', '🇬🇭'),
    '234': ('Nigeria', '🇳🇬'),
    '235': ('Chad', '🇹🇩'),
    '236': ('Central African Republic', '🇨🇫'),
    '237': ('Cameroon', '🇨🇲'),
    '238': ('Cabo Verde', '🇨🇻'),
    '239': ('Sao Tome and Principe', '🇸🇹'),
    '240': ('Equatorial Guinea', '🇬🇶'),
    '241': ('Gabon', '🇬🇦'),
    '242': ('Congo', '🇨🇬'),
    '243': ('DR Congo', '🇨🇩'),
    '244': ('Angola', '🇦🇴'),
    '245': ('Guinea-Bissau', '🇬🇼'),
    '248': ('Seychelles', '🇸🇨'),
    '249': ('Sudan', '🇸🇩'),
    '250': ('Rwanda', '🇷🇼'),
    '251': ('Ethiopia', '🇪🇹'),
    '252': ('Somalia', '🇸🇴'),
    '253': ('Djibouti', '🇩🇯'),
    '254': ('Kenya', '🇰🇪'),
    '255': ('Tanzania', '🇹🇿'),
    '256': ('Uganda', '🇺🇬'),
    '257': ('Burundi', '🇧🇮'),
    '258': ('Mozambique', '🇲🇿'),
    '260': ('Zambia', '🇿🇲'),
    '261': ('Madagascar', '🇲🇬'),
    '262': ('Mayotte', '🇾🇹'),
    '263': ('Zimbabwe', '🇿🇼'),
    '264': ('Namibia', '🇳🇦'),
    '265': ('Malawi', '🇲🇼'),
    '266': ('Lesotho', '🇱🇸'),
    '267': ('Botswana', '🇧🇼'),
    '268': ('Eswatini', '🇸🇿'),
    '269': ('Comoros', '🇰🇲'),
    '290': ('Saint Helena', '🇸🇭'),
    '291': ('Eritrea', '🇪🇷'),
    '297': ('Aruba', '🇦🇼'),
    '298': ('Faroe Islands', '🇫🇴'),
    '299': ('Greenland', '🇬🇱'),
    '350': ('Gibraltar', '🇬🇮'),
    '351': ('Portugal', '🇵🇹'),
    '352': ('Luxembourg', '🇱🇺'),
    '353': ('Ireland', '🇮🇪'),
    '354': ('Iceland', '🇮🇸'),
    '355': ('Albania', '🇦🇱'),
    '356': ('Malta', '🇲🇹'),
    '357': ('Cyprus', '🇨🇾'),
    '358': ('Finland', '🇫🇮'),
    '359': ('Bulgaria', '🇧🇬'),
    '370': ('Lithuania', '🇱🇹'),
    '371': ('Latvia', '🇱🇻'),
    '372': ('Estonia', '🇪🇪'),
    '373': ('Moldova', '🇲🇩'),
    '374': ('Armenia', '🇦🇲'),
    '375': ('Belarus', '🇧🇾'),
    '376': ('Andorra', '🇦🇩'),
    '377': ('Monaco', '🇲🇨'),
    '378': ('San Marino', '🇸🇲'),
    '379': ('Vatican City', '🇻🇦'),
    '380': ('Ukraine', '🇺🇦'),
    '381': ('Serbia', '🇷🇸'),
    '382': ('Montenegro', '🇲🇪'),
    '383': ('Kosovo', '🇽🇰'),
    '385': ('Croatia', '🇭🇷'),
    '386': ('Slovenia', '🇸🇮'),
    '387': ('Bosnia and Herzegovina', '🇧🇦'),
    '389': ('North Macedonia', '🇲🇰'),
    '420': ('Czechia', '🇨🇿'),
    '421': ('Slovakia', '🇸🇰'),
    '423': ('Liechtenstein', '🇱🇮'),
    '500': ('Falkland Islands', '🇫🇰'),
    '501': ('Belize', '🇧🇿'),
    '502': ('Guatemala', '🇬🇹'),
    '503': ('El Salvador', '🇸🇻'),
    '504': ('Honduras', '🇭🇳'),
    '505': ('Nicaragua', '🇳🇮'),
    '506': ('Costa Rica', '🇨🇷'),
    '507': ('Panama', '🇵🇦'),
    '508': ('Saint Pierre and Miquelon', '🇵🇲'),
    '509': ('Haiti', '🇭🇹'),
    '590': ('Guadeloupe', '🇬🇵'),
    '591': ('Bolivia', '🇧🇴'),
    '592': ('Guyana', '🇬🇾'),
    '593': ('Ecuador', '🇪🇨'),
    '594': ('French Guiana', '🇬🇫'),
    '595': ('Paraguay', '🇵🇾'),
    '596': ('Martinique', '🇲🇶'),
    '597': ('Suriname', '🇸🇷'),
    '598': ('Uruguay', '🇺🇾'),
    '670': ('Timor-Leste', '🇹🇱'),
    '672': ('Norfolk Island', '🇳🇫'),
    '673': ('Brunei', '🇧🇳'),
    '674': ('Nauru', '🇳🇷'),
    '675': ('Papua New Guinea', '🇵🇬'),
    '676': ('Tonga', '🇹🇴'),
    '677': ('Solomon Islands', '🇸🇧'),
    '678': ('Vanuatu', '🇻🇺'),
    '679': ('Fiji', '🇫🇯'),
    '680': ('Palau', '🇵🇼'),
    '681': ('Wallis and Futuna', '🇼🇫'),
    '682': ('Cook Islands', '🇨🇰'),
    '683': ('Niue', '🇳🇺'),
    '685': ('Samoa', '🇼🇸'),
    '686': ('Kiribati', '🇰🇮'),
    '687': ('New Caledonia', '🇳🇨'),
    '688': ('Tuvalu', '🇹🇻'),
    '689': ('French Polynesia', '🇵🇫'),
    '690': ('Tokelau', '🇹🇰'),
    '691': ('Micronesia', '🇫🇲'),
    '692': ('Marshall Islands', '🇲🇭'),
    '850': ('North Korea', '🇰🇵'),
    '852': ('Hong Kong', '🇭🇰'),
    '853': ('Macao', '🇲🇴'),
    '855': ('Cambodia', '🇰🇭'),
    '856': ('Laos', '🇱🇦'),
    '880': ('Bangladesh', '🇧🇩'),
    '886': ('Taiwan', '🇹🇼'),
    '960': ('Maldives', '🇲🇻'),
    '961': ('Lebanon', '🇱🇧'),
    '962': ('Jordan', '🇯🇴'),
    '963': ('Syria', '🇸🇾'),
    '964': ('Iraq', '🇮🇶'),
    '965': ('Kuwait', '🇰🇼'),
    '966': ('Saudi Arabia', '🇸🇦'),
    '967': ('Yemen', '🇾🇪'),
    '968': ('Oman', '🇴🇲'),
    '970': ('Palestine', '🇵🇸'),
    '971': ('United Arab Emirates', '🇦🇪'),
    '972': ('Israel', '🇮🇱'),
    '973': ('Bahrain', '🇧🇭'),
    '974': ('Qatar', '🇶🇦'),
    '975': ('Bhutan', '🇧🇹'),
    '976': ('Mongolia', '🇲🇳'),
    '977': ('Nepal', '🇳🇵'),
    '992': ('Tajikistan', '🇹🇯'),
    '993': ('Turkmenistan', '🇹🇲'),
    '994': ('Azerbaijan', '🇦🇿'),
    '995': ('Georgia', '🇬🇪'),
    '996': ('Kyrgyzstan', '🇰🇬'),
    '998': ('Uzbekistan', '🇺🇿'),
    '20': ('Egypt', '🇪🇬'),
    '27': ('South Africa', '🇿🇦'),
    '30': ('Greece', '🇬🇷'),
    '31': ('Netherlands', '🇳🇱'),
    '32': ('Belgium', '🇧🇪'),
    '33': ('France', '🇫🇷'),
    '34': ('Spain', '🇪🇸'),
    '36': ('Hungary', '🇭🇺'),
    '39': ('Italy', '🇮🇹'),
    '40': ('Romania', '🇷🇴'),
    '41': ('Switzerland', '🇨🇭'),
    '43': ('Austria', '🇦🇹'),
    '44': ('United Kingdom', '🇬🇧'),
    '45': ('Denmark', '🇩🇰'),
    '46': ('Sweden', '🇸🇪'),
    '47': ('Norway', '🇳🇴'),
    '48': ('Poland', '🇵🇱'),
    '49': ('Germany', '🇩🇪'),
    '51': ('Peru', '🇵🇪'),
    '52': ('Mexico', '🇲🇽'),
    '53': ('Cuba', '🇨🇺'),
    '54': ('Argentina', '🇦🇷'),
    '55': ('Brazil', '🇧🇷'),
    '56': ('Chile', '🇨🇱'),
    '57': ('Colombia', '🇨🇴'),
    '58': ('Venezuela', '🇻🇪'),
    '60': ('Malaysia', '🇲🇾'),
    '61': ('Australia', '🇦🇺'),
    '62': ('Indonesia', '🇮🇩'),
    '63': ('Philippines', '🇵🇭'),
    '64': ('New Zealand', '🇳🇿'),
    '65': ('Singapore', '🇸🇬'),
    '66': ('Thailand', '🇹🇭'),
    '81': ('Japan', '🇯🇵'),
    '82': ('South Korea', '🇰🇷'),
    '84': ('Vietnam', '🇻🇳'),
    '86': ('China', '🇨🇳'),
    '90': ('Turkey', '🇹🇷'),
    '91': ('India', '🇮🇳'),
    '92': ('Pakistan', '🇵🇰'),
    '93': ('Afghanistan', '🇦🇫'),
    '94': ('Sri Lanka', '🇱🇰'),
    '95': ('Myanmar', '🇲🇲'),
    '98': ('Iran', '🇮🇷'),
    '1': ('United States', '🇺🇸'),
    '7': ('Russia', '🇷🇺'),
}


def auto_detect_country_and_flag(country_text: str, phone_or_range: str) -> tuple[str, str]:
    text_clean = (country_text or "").strip().lower()
    digits_only = re.sub(r"\D", "", phone_or_range or "")

    if text_clean in COUNTRY_FLAG_MAP and not text_clean.isdigit():
        return COUNTRY_FLAG_MAP[text_clean]

    for key, (c_name, flag) in COUNTRY_FLAG_MAP.items():
        if not key.isdigit() and len(key) > 2 and key == text_clean:
            return c_name, flag

    numeric_keys = sorted(
        [k for k in COUNTRY_FLAG_MAP.keys() if k.isdigit()],
        key=len,
        reverse=True,
    )
    for prefix in numeric_keys:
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
    if not text:
        return ""
    if not any(ord(ch) > 127 for ch in text):
        return text
    try:
        raw_bytes = text.encode("utf-16-be")
        decoded = raw_bytes.decode("latin-1", errors="ignore").strip()
        if decoded:
            printable_ratio = sum(1 for c in decoded if c.isalnum() or c.isspace() or c in "#:.-+/") / len(decoded)
            if printable_ratio >= 0.7 and any(ch.isalnum() for ch in decoded):
                return decoded
    except Exception:
        pass
    return text


def format_otp_detail_line(sender: str, msg_text: str) -> str:
    raw = decode_garbled_sms(msg_text or "").strip()
    lower_msg = raw.lower()
    lower_sender = (sender or "").strip().lower()

    is_facebook = (
        ("facebook" in lower_msg)
        or ("messenger" in lower_msg)
        or ("m.facebook.com" in lower_msg)
        or ("fb-" in lower_msg)
        or ("fb" in lower_sender)
        or ("facebook" in lower_sender)
        or ("messenger" in lower_sender)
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

    is_instagram = (
        ("instagram" in lower_msg)
        or ("instagram" in lower_sender)
        or (lower_sender in ("ig", "insta"))
        or ("gddgcwrwhvm" in lower_msg)
        or ("siyrxkrru1t" in lower_msg)
    )
    if is_instagram:
        if "gddgcwrwhvm" in lower_msg:
            return "🔹 IG Lite apk"
        if "siyrxkrru1t" in lower_msg:
            return "📱 IG Oficial apk"

    cleaned = " ".join(raw.split())
    return cleaned if cleaned else "OTP Received"


def detect_message_language(text: str) -> str:
    import unicodedata

    s = decode_garbled_sms(text or "").strip()
    if not s:
        return "Unknown"
    if re.search(r"[\u1200-\u137F]", s):
        return "Amharic"
    if re.search(r"[\u0600-\u06FF]", s):
        return "Arabic"
    if re.search(r"[\u0400-\u04FF]", s):
        return "Russian"
    ascii_s = unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode("ascii").lower()
    if any(w in ascii_s for w in ("votre", "confirmation", "compte", "code")):
        if "votre" in ascii_s or "compte" in ascii_s:
            return "French"
        if "codigo" in ascii_s or "tu " in ascii_s:
            return "Spanish"
    return "English"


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


# --- BASHA PROVIDER ---

class BashaClient:
    """Async client for Basha API (https://basha.cc)."""

    def __init__(self, token: str, base_url: str = "https://basha.cc"):
        self.token = (token or "").strip()
        self.base_url = (base_url or "https://basha.cc").rstrip("/")
        self.headers = {
            "Authorization": f"Bearer {self.token}",
            "X-Api-Key": self.token,
            "Accept": "application/json",
            "Content-Type": "application/json",
        }
        # Faster connect timeout (4.0s) so stalled connections don't hang the poller
        self.client = httpx.AsyncClient(
            follow_redirects=True,
            timeout=httpx.Timeout(10.0, connect=4.0),
            limits=httpx.Limits(max_keepalive_connections=25, max_connections=60),
        )

    async def get_numbers(self) -> list[str]:
        if not self.token:
            return []
        try:
            resp = await self.client.get(f"{self.base_url}/api/legacy/numbers", headers=self.headers)
            if resp.status_code != 200:
                logging.warning(f"[basha numbers] HTTP {resp.status_code}: {resp.text[:200]}")
                return []
            data = resp.json()
            if isinstance(data, dict) and isinstance(data.get("numbers"), list):
                return [re.sub(r"\D", "", str(n)) for n in data["numbers"] if re.sub(r"\D", "", str(n))]
            return []
        except Exception as e:
            logging.error(f"[basha numbers] Request error: {e}")
            return []

    async def get_recent_sms(self, limit: int = 100, hours: int | None = None) -> list[dict]:
        if not self.token:
            return []
        params: dict = {"limit": min(max(int(limit), 1), 200)}
        if hours is not None:
            params["hours"] = min(max(int(hours), 1), 24)
        try:
            resp = await self.client.get(
                f"{self.base_url}/api/legacy/recent-sms",
                headers=self.headers,
                params=params,
            )
            if resp.status_code == 429:
                retry_after = 1.0
                try:
                    retry_after = float(resp.headers.get("Retry-After") or resp.json().get("retry_after") or 1.0)
                except Exception:
                    retry_after = 1.0
                logging.warning(f"[basha recent-sms] 429 rate limited; backing off {retry_after}s")
                await asyncio.sleep(min(retry_after, 10.0))
                return []
            if resp.status_code == 404:
                return []
            if resp.status_code != 200:
                logging.warning(f"[basha recent-sms] HTTP {resp.status_code}: {resp.text[:200]}")
                return []
            data = resp.json()
            if isinstance(data, dict) and isinstance(data.get("messages"), list):
                return [m for m in data["messages"] if isinstance(m, dict)]
            return []
        except Exception as e:
            logging.error(f"[basha recent-sms] Request error: {e}")
            return []


basha_client = BashaClient(BASHA_TOKEN, BASHA_BASE_URL) if BASHA_TOKEN else None

_basha_local_pool: dict[str, dict] = {}
_basha_seen_msg_ids: set[str] = set()
_basha_pool_lock = asyncio.Lock()


def basha_build_msg_id(dest_number: str, message_text: str, timestamp: str) -> str:
    raw = f"{dest_number}|{message_text}|{timestamp}".encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def _normalize_basha_service_and_country(service_name: str, country_name: str, sample_num: str = "") -> tuple[str, str]:
    srv = (service_name or "General").strip() or "General"
    raw_cnt = (country_name or "").strip()
    canon_cnt, _ = auto_detect_country_and_flag(raw_cnt, sample_num)
    cnt = canon_cnt if (canon_cnt and canon_cnt != "Unknown") else (raw_cnt or "Unknown")
    return srv, cnt


def basha_sb_sync_numbers(rows: list[dict], provider: str = "basha") -> None:
    if not rows:
        return
    prov_default = (provider or "basha").strip().lower() or "basha"
    db_rows: list[dict] = []
    for r in rows:
        num_k = re.sub(r"\D", "", str(r.get("phone_number") or ""))
        if num_k:
            srv_norm, cnt_norm = _normalize_basha_service_and_country(
                str(r.get("service") or "General"),
                str(r.get("country") or "Unknown"),
                num_k,
            )
            prov_val = str(r.get("provider") or prov_default).strip().lower() or prov_default
            _basha_local_pool[num_k] = {
                "phone_number": num_k,
                "service": srv_norm,
                "country": cnt_norm,
                "provider": prov_val,
                "status": str(r.get("status") or "available"),
                "allocated_to": r.get("allocated_to"),
            }
            db_rows.append({
                "phone_number": num_k,
                "service": srv_norm,
                "country": cnt_norm,
                "status": str(r.get("status") or "available"),
                "allocated_to": r.get("allocated_to"),
            })
    if not supabase or not db_rows:
        return
    try:
        for i in range(0, len(db_rows), 500):
            chunk = db_rows[i:i + 500]
            supabase.table(BASHA_NUMBERS_TABLE).upsert(chunk, on_conflict="phone_number").execute()
    except Exception as e:
        logging.warning(f"[basha supabase] sync_numbers failed: {e}")


def basha_sb_pull_all_numbers(force_remote: bool = False) -> list[dict]:
    if supabase and (force_remote or not _basha_local_pool):
        try:
            all_rows: list[dict] = []
            page_size = 1000
            offset = 0
            while True:
                res = (
                    supabase.table(BASHA_NUMBERS_TABLE)
                    .select("phone_number,service,country,status,allocated_to")
                    .range(offset, offset + page_size - 1)
                    .execute()
                )
                batch = getattr(res, "data", None) or []
                if not batch:
                    break
                all_rows.extend(r for r in batch if isinstance(r, dict) and r.get("phone_number"))
                if len(batch) < page_size:
                    break
                offset += page_size

            prev_pool = dict(_basha_local_pool)
            _basha_local_pool.clear()
            for r in all_rows:
                num_k = re.sub(r"\D", "", str(r.get("phone_number") or ""))
                if num_k:
                    srv_norm, cnt_norm = _normalize_basha_service_and_country(
                        str(r.get("service") or "General"),
                        str(r.get("country") or "Unknown"),
                        num_k,
                    )
                    existing_prov = (prev_pool.get(num_k) or {}).get("provider") or "basha"
                    _basha_local_pool[num_k] = {
                        "phone_number": num_k,
                        "service": srv_norm,
                        "country": cnt_norm,
                        "provider": str(r.get("provider") or existing_prov).strip().lower() or "basha",
                        "status": str(r.get("status") or "available"),
                        "allocated_to": r.get("allocated_to"),
                    }
            return list(_basha_local_pool.values())
        except Exception as e:
            logging.warning(f"[basha supabase] pull_all_numbers failed: {e}")
    return list(_basha_local_pool.values())


def basha_sb_mark_allocated(phone_number: str, user_id: int | None) -> None:
    clean_num = re.sub(r"\D", "", str(phone_number or ""))
    if not clean_num:
        return
    if clean_num in _basha_local_pool:
        _basha_local_pool[clean_num]["status"] = "allocated"
        _basha_local_pool[clean_num]["allocated_to"] = int(user_id) if user_id is not None else None
    if not supabase:
        return
    try:
        supabase.table(BASHA_NUMBERS_TABLE).update(
            {"status": "allocated", "allocated_to": int(user_id) if user_id is not None else None}
        ).eq("phone_number", clean_num).execute()
    except Exception as e:
        logging.warning(f"[basha supabase] mark_allocated failed: {e}")


def basha_sb_filter_processed_otps_batch(msg_ids: list[str]) -> set[str]:
    """Batch check which msg_ids are already processed in Supabase."""
    if not msg_ids or not supabase:
        return set()
    already_processed: set[str] = set()
    try:
        for i in range(0, len(msg_ids), 200):
            chunk = msg_ids[i:i + 200]
            res = supabase.table(BASHA_OTPS_TABLE).select("msg_id").in_("msg_id", chunk).execute()
            for row in (getattr(res, "data", None) or []):
                mid = row.get("msg_id")
                if mid:
                    already_processed.add(mid)
                    _basha_seen_msg_ids.add(mid)
    except Exception as e:
        logging.warning(f"[basha supabase] batch OTP dedup failed: {e}")
    return already_processed


def basha_sb_mark_otp_processed(msg_id: str) -> None:
    if not msg_id:
        return
    if len(_basha_seen_msg_ids) > MAX_SEEN_SIZE:
        _basha_seen_msg_ids.clear()
    _basha_seen_msg_ids.add(msg_id)
    if not supabase:
        return
    try:
        supabase.table(BASHA_OTPS_TABLE).upsert({"msg_id": msg_id}).execute()
    except Exception as e:
        logging.warning(f"[basha supabase] mark_otp_processed failed: {e}")


def basha_import_lines(lines: list[str], service_name: str, country_name: str, provider: str = "basha") -> tuple[int, int]:
    # Use hot cache; only pull remotely if cache is empty
    existing_rows = basha_sb_pull_all_numbers(force_remote=not bool(_basha_local_pool))
    existing_nums = {re.sub(r"\D", "", str(r.get("phone_number") or "")) for r in existing_rows}

    srv_clean = (service_name or "General").strip() or "General"
    raw_country_input = (country_name or "").strip()
    auto_detect_mode = raw_country_input.upper() in ("AUTO", "DETECT", "MIXED", "MULTI")

    added = 0
    skipped = 0
    to_sync: list[dict] = []
    seen_in_batch: set[str] = set()

    for raw_line in lines:
        line_s = str(raw_line or "").strip()
        if not line_s:
            continue

        line_country = ""
        num_part = line_s
        for sep in ("|", ",", "\t", ";"):
            if sep in line_s:
                parts = [p.strip() for p in line_s.split(sep) if p.strip()]
                if len(parts) >= 2:
                    d0 = re.sub(r"\D", "", parts[0])
                    d1 = re.sub(r"\D", "", parts[1])
                    if len(d0) >= 6 and len(d1) < 6:
                        num_part, line_country = parts[0], parts[1]
                    elif len(d1) >= 6 and len(d0) < 6:
                        line_country, num_part = parts[0], parts[1]
                break

        clean_num = re.sub(r"\D", "", num_part)
        if not clean_num or len(clean_num) < 6:
            continue
        if clean_num in existing_nums or clean_num in seen_in_batch:
            skipped += 1
            continue

        if line_country:
            _, resolved_cnt = _normalize_basha_service_and_country(srv_clean, line_country, clean_num)
        elif auto_detect_mode:
            _, resolved_cnt = _normalize_basha_service_and_country(srv_clean, "", clean_num)
        else:
            _, resolved_cnt = _normalize_basha_service_and_country(srv_clean, raw_country_input, clean_num)

        seen_in_batch.add(clean_num)
        added += 1
        prov_clean = (provider or "basha").strip().lower() or "basha"
        to_sync.append({
            "phone_number": clean_num,
            "service": srv_clean,
            "country": resolved_cnt,
            "provider": prov_clean,
            "status": "available",
            "allocated_to": None,
        })

    if to_sync:
        basha_sb_sync_numbers(to_sync, provider=(provider or "basha").strip().lower() or "basha")
    return added, skipped


def basha_get_batches() -> list[tuple[str, str, int, int]]:
    rows = basha_sb_pull_all_numbers(force_remote=False)
    grouped: dict[tuple[str, str], list[int]] = {}
    for r in rows:
        srv = str(r.get("service") or "General").strip() or "General"
        cntry = str(r.get("country") or "Unknown").strip() or "Unknown"
        bucket = grouped.setdefault((srv, cntry), [0, 0])
        bucket[0] += 1
        if str(r.get("status") or "").lower() == "available":
            bucket[1] += 1
    return [(k[0], k[1], v[0], v[1]) for k, v in sorted(grouped.items())]


def basha_delete_batch(service: str, country: str) -> int:
    rows = basha_sb_pull_all_numbers(force_remote=False)
    srv_target = (service or "").strip().lower()
    cnt_target = (country or "").strip().lower()
    to_remove = [
        r["phone_number"]
        for r in rows
        if str(r.get("service") or "").strip().lower() == srv_target
        and str(r.get("country") or "").strip().lower() == cnt_target
    ]
    for num in to_remove:
        _basha_local_pool.pop(num, None)
    if supabase:
        try:
            supabase.table(BASHA_NUMBERS_TABLE).delete().eq("service", service).eq("country", country).execute()
        except Exception as e:
            logging.warning(f"[basha supabase] delete_batch failed: {e}")
    return len(to_remove)


def basha_clear_all() -> int:
    rows = basha_sb_pull_all_numbers(force_remote=False)
    count = len(rows)
    _basha_local_pool.clear()
    if supabase:
        try:
            supabase.table(BASHA_NUMBERS_TABLE).delete().neq("phone_number", "").execute()
        except Exception as e:
            logging.warning(f"[basha supabase] clear_all failed: {e}")
    return count


def basha_get_available_groups() -> list[tuple[str, str, str, int]]:
    rows = basha_sb_pull_all_numbers(force_remote=False)
    grouped: dict[tuple[str, str], list] = {}
    for r in rows:
        if str(r.get("status") or "").lower() != "available":
            continue
        num_clean = re.sub(r"\D", "", str(r.get("phone_number") or ""))
        if not num_clean:
            continue
        srv, cntry = _normalize_basha_service_and_country(
            str(r.get("service") or "General"),
            str(r.get("country") or "Unknown"),
            num_clean,
        )
        pair = (srv, cntry)
        if pair not in grouped:
            grouped[pair] = [num_clean[:6] or "0", 0]
        grouped[pair][1] += 1
    return [(k[0], k[1], v[0], v[1]) for k, v in sorted(grouped.items())]


def _basha_targeted_query_available(service: str, country: str) -> dict | None:
    """Fast targeted Supabase query returning 1 available number without full-table scan."""
    if not supabase:
        return None
    try:
        res = (
            supabase.table(BASHA_NUMBERS_TABLE)
            .select("phone_number,service,country")
            .eq("status", "available")
            .eq("service", service)
            .eq("country", country)
            .limit(1)
            .execute()
        )
        data = getattr(res, "data", None) or []
        return data[0] if data else None
    except Exception as e:
        logging.debug(f"[basha supabase] targeted alloc query failed: {e}")
        return None


async def basha_allocate_number_async(service: str, country: str, user_id: int | None = None) -> tuple[str, str, str] | None:
    async with _basha_pool_lock:
        srv_clean = (service or "General").strip().lower()
        cnt_clean = (country or "Unknown").strip().lower()
        canon_cnt, _ = auto_detect_country_and_flag(country, "")
        canon_cnt_lower = (canon_cnt or "").strip().lower()

        # 1. Fast in-memory cache lookup
        chosen = next(
            (
                r for r in _basha_local_pool.values()
                if str(r.get("status") or "").lower() == "available"
                and str(r.get("service") or "").strip().lower() == srv_clean
                and str(r.get("country") or "").strip().lower() in (cnt_clean, canon_cnt_lower)
            ),
            None,
        )

        # 2. Fallback to targeted Supabase query (limit 1)
        if not chosen:
            chosen = await asyncio.to_thread(_basha_targeted_query_available, service, canon_cnt or country)

        if not chosen:
            return None

        clean_digits = re.sub(r"\D", "", str(chosen.get("phone_number") or ""))
        cnt_val = str(chosen.get("country") or canon_cnt or country or "Unknown")
        prov_val = str(chosen.get("provider") or "basha").strip().lower() or "basha"
        await asyncio.to_thread(basha_sb_mark_allocated, clean_digits, user_id)
        formatted_num = f"+{clean_digits}" if clean_digits else str(chosen.get("phone_number"))
        return clean_digits, formatted_num, cnt_val, prov_val


def basha_lookup_allocated_user(recipient_digits: str) -> tuple[int, str, dict | None] | None:
    clean_target = re.sub(r"\D", "", str(recipient_digits or ""))
    if not clean_target:
        return None

    for info in active_allocations.values():
        if info.get("provider") in ("basha", "core"):
            alloc_digits = re.sub(r"\D", "", str(info.get("number") or ""))
            if alloc_digits and alloc_digits == clean_target and info.get("chat_id"):
                return int(info["chat_id"]), str(info.get("service") or "General"), info

    r = _basha_local_pool.get(clean_target)
    if r and str(r.get("status") or "").lower() == "allocated" and r.get("allocated_to"):
        return int(r["allocated_to"]), str(r.get("service") or "General"), None
    return None


async def global_basha_poller(app):
    # Initial full sync once on startup
    await asyncio.to_thread(basha_sb_pull_all_numbers, True)
    first_run = True

    while True:
        try:
            if basha_client and BASHA_TOKEN:
                messages = await basha_client.get_recent_sms(limit=100, hours=2 if first_run else None)
                first_run = False

                # Parse & pre-filter in memory before hitting Supabase
                candidates: list[tuple[str, str, str, str, str, str]] = []
                unseen_ids: list[str] = []
                for msg in messages:
                    dest_digits = re.sub(r"\D", "", str(msg.get("destination_number") or ""))
                    msg_text = decode_garbled_sms(str(msg.get("message_text") or "")).strip()
                    sender = str(msg.get("source_number") or "Basha").strip() or "Basha"
                    ts = str(msg.get("timeStamp") or "").strip()
                    iso_country = str(msg.get("country_iso_name") or "").strip()
                    if not dest_digits or not msg_text:
                        continue
                    msg_id = basha_build_msg_id(dest_digits, msg_text, ts)
                    if msg_id in _basha_seen_msg_ids:
                        continue
                    candidates.append((msg_id, dest_digits, msg_text, sender, ts, iso_country))
                    unseen_ids.append(msg_id)

                if unseen_ids:
                    already_in_db = await asyncio.to_thread(basha_sb_filter_processed_otps_batch, unseen_ids)
                else:
                    already_in_db = set()

                for msg_id, dest_digits, msg_text, sender, ts, iso_country in candidates:
                    if msg_id in already_in_db:
                        continue

                    match = basha_lookup_allocated_user(dest_digits)
                    if not match:
                        continue

                    target_user_id, service_label, existing_alloc = match
                    target_num = f"+{dest_digits}"
                    otp_code = extract_code(msg_text)

                    if existing_alloc:
                        alloc_info = existing_alloc
                    else:
                        c_name, flag_icon = auto_detect_country_and_flag(iso_country, target_num)
                        alloc_info = {
                            "chat_id": target_user_id,
                            "country": c_name,
                            "flag": flag_icon,
                            "number": target_num,
                            "provider": "basha",
                            "service": service_label,
                            "request_id": None,
                            "rental_id": None,
                            "first_name": "",
                            "tag": "BASHA",
                        }

                    try:
                        await dispatch_otp(app, alloc_info, target_num, otp_code, sender, msg_text)
                        # Mark processed asynchronously so the next SMS isn't blocked on DB write
                        asyncio.create_task(asyncio.to_thread(basha_sb_mark_otp_processed, msg_id))
                    except Exception as send_err:
                        logging.error(f"[basha recent-sms] Failed dispatch to {target_user_id}: {send_err}")
        except Exception as e:
            logging.error(f"[basha recent-sms] Poller error: {e}")

        await asyncio.sleep(BASHA_POLL_INTERVAL_SECONDS)


# --- CORE SMS PROVIDER ---

class CoreClient:
    """Async client for CORE SMS API (http://77.216.254.2/api/rest/messages)."""

    def __init__(self, token: str, base_url: str = "http://77.216.254.2"):
        self.token = (token or "").strip()
        self.base_url = (base_url or "http://77.216.254.2").rstrip("/")
        self.headers = {
            "Authorization": f"Bearer {self.token}",
            "Accept": "application/json",
        }
        self.client = httpx.AsyncClient(
            follow_redirects=True,
            timeout=httpx.Timeout(10.0, connect=4.0),
            limits=httpx.Limits(max_keepalive_connections=15, max_connections=30),
        )

    async def get_messages(
        self,
        limit: int = 25,
        after_id: int | None = None,
        date_from: str | None = None,
        date_to: str | None = None,
    ) -> tuple[list[dict], int | None]:
        if not self.token:
            return [], None
        params: dict = {"limit": min(max(int(limit), 1), 100), "token": self.token}
        if after_id is not None:
            params["after_id"] = int(after_id)
        if date_from:
            params["date_from"] = date_from
        if date_to:
            params["date_to"] = date_to
        try:
            resp = await self.client.get(
                f"{self.base_url}/api/rest/messages",
                headers=self.headers,
                params=params,
            )
            if resp.status_code == 429:
                logging.warning("[core messages] 429 rate limited; backing off 2s")
                await asyncio.sleep(2.0)
                return [], None
            if resp.status_code != 200:
                logging.warning(f"[core messages] HTTP {resp.status_code}: {resp.text[:200]}")
                return [], None
            payload = resp.json()
            if not isinstance(payload, dict) or not payload.get("ok"):
                return [], None
            data = payload.get("data") or {}
            msgs = data.get("messages") if isinstance(data.get("messages"), list) else []
            last_id = data.get("last_id")
            try:
                last_id_int = int(last_id) if last_id is not None else None
            except Exception:
                last_id_int = None
            return [m for m in msgs if isinstance(m, dict)], last_id_int
        except Exception as e:
            logging.error(f"[core messages] Request error: {e}")
            return [], None


core_client = CoreClient(CORE_TOKEN, CORE_BASE_URL) if CORE_TOKEN else None
_core_last_id: int | None = None
_core_seen_ids: set[str] = set()


async def global_core_poller(app):
    global _core_last_id
    while True:
        try:
            if core_client and CORE_TOKEN:
                messages, last_id = await core_client.get_messages(limit=25, after_id=_core_last_id)
                if last_id is not None:
                    _core_last_id = last_id

                for msg in reversed(messages):
                    msg_id = str(msg.get("id") or "").strip()
                    dest_digits = re.sub(r"\D", "", str(msg.get("number") or ""))
                    msg_text = decode_garbled_sms(str(msg.get("message") or "")).strip()
                    sender = str(msg.get("cli") or "CORE").strip() or "CORE"
                    range_name = str(msg.get("range_name") or "").strip()
                    if not dest_digits or not msg_text:
                        continue

                    dedup_key = f"core_{msg_id}" if msg_id else basha_build_msg_id(dest_digits, msg_text, str(msg.get("received_at") or ""))
                    if dedup_key in _core_seen_ids:
                        continue
                    if len(_core_seen_ids) > MAX_SEEN_SIZE:
                        _core_seen_ids.clear()
                    _core_seen_ids.add(dedup_key)

                    target_num = f"+{dest_digits}"
                    otp_code = extract_code(msg_text)
                    c_name, flag_icon = auto_detect_country_and_flag(range_name, target_num)

                    match = basha_lookup_allocated_user(dest_digits)
                    if match:
                        target_user_id, service_label, existing_alloc = match
                        alloc_info = existing_alloc or {
                            "chat_id": target_user_id,
                            "country": c_name,
                            "flag": flag_icon,
                            "number": target_num,
                            "provider": "core",
                            "service": service_label,
                            "request_id": None,
                            "rental_id": None,
                            "first_name": "",
                            "tag": "CORE",
                        }
                        await dispatch_otp(app, alloc_info, target_num, otp_code, sender, msg_text)
                    elif is_allowed_social_sender(sender):
                        await _broadcast_otp_fanout(app, target_num, c_name, flag_icon, otp_code, sender, msg_text)
        except Exception as e:
            logging.error(f"[core poller] Error: {e}")

        await asyncio.sleep(CORE_POLL_INTERVAL_SECONDS)


async def handle_basha_upload_flow(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    msg = update.message
    if not msg:
        return False

    ud = context.user_data if isinstance(context.user_data, dict) else {}
    step = ud.get("basha_upload_step")
    if not step:
        return False

    user_id = msg.from_user.id if msg.from_user else None
    if ADMIN_ID != 0 and user_id != ADMIN_ID:
        ud.pop("basha_upload_step", None)
        await msg.reply_text("⛔ Access denied.")
        return True

    if step == "provider":
        prov_choice = (msg.text or "").strip().lower()
        if prov_choice not in ("basha", "core"):
            await msg.reply_text("⚠️ Reply `BASHA` or `CORE` to choose the provider.", parse_mode="Markdown")
            return True
        ud["basha_upload_provider"] = prov_choice
        ud["basha_upload_step"] = "service"
        await msg.reply_text(
            f"✅ Provider: **{prov_choice.upper()}**\n\nStep 2 of 4: Send the **service** name (e.g., `WhatsApp` or `Facebook`).",
            parse_mode="Markdown",
        )
        return True

    if step == "service":
        service_name = (msg.text or "").strip()
        if not service_name:
            await msg.reply_text("⚠️ Send a valid service name (e.g., `WhatsApp` or `Facebook`).", parse_mode="Markdown")
            return True
        ud["basha_upload_service"] = service_name
        ud["basha_upload_step"] = "country"
        await msg.reply_text(
            f"✅ Service: **{service_name}**\n\nStep 3 of 4: Send the **country** name (e.g., `Ethiopia` or `AUTO`).",
            parse_mode="Markdown",
        )
        return True

    if step == "country":
        country_name = (msg.text or "").strip()
        if not country_name:
            await msg.reply_text("⚠️ Send a valid country name or `AUTO`.", parse_mode="Markdown")
            return True
        ud["basha_upload_country"] = country_name
        ud["basha_upload_step"] = "file_or_sync"
        prov_name = (ud.get("basha_upload_provider") or "basha").upper()
        await msg.reply_text(
            f"✅ Country: **{country_name}** ({prov_name})\n\n"
            "Step 4 of 4: Send one or more **.txt files**, paste numbers, or reply `SYNC_API`.\n"
            "Send `DONE` when finished.",
            parse_mode="Markdown",
        )
        return True

    if step == "file_or_sync":
        srv_name = ud.get("basha_upload_service", "General")
        cnt_name = ud.get("basha_upload_country", "Unknown")
        txt_upper = (msg.text or "").strip().upper()

        if txt_upper in ("DONE", "FINISH", "CANCEL"):
            ud.pop("basha_upload_step", None)
            ud.pop("basha_upload_service", None)
            ud.pop("basha_upload_country", None)
            await msg.reply_text("✅ Basha upload session closed.", reply_markup=get_main_keyboard())
            return True

        lines: list[str] = []
        if msg.document and (msg.document.file_name or "").lower().endswith(".txt"):
            tg_file = await msg.document.get_file()
            raw_bytes = await tg_file.download_as_bytearray()
            lines = raw_bytes.decode("utf-8-sig", errors="ignore").splitlines()
        elif txt_upper == "SYNC_API":
            if not basha_client:
                await msg.reply_text("⚠️ `BASHA_TOKEN` is not configured.", parse_mode="Markdown")
                return True
            lines = await basha_client.get_numbers()
            if not lines:
                await msg.reply_text("⚠️ No numbers returned from Basha API.", parse_mode="Markdown")
                return True
        elif msg.text and any(ch.isdigit() for ch in msg.text):
            lines = msg.text.splitlines()
        else:
            await msg.reply_text("⚠️ Send a `.txt` file, paste numbers, reply `SYNC_API`, or send `DONE`.", parse_mode="Markdown")
            return True

        prov_name = (ud.get("basha_upload_provider") or "basha").strip().lower()
        added, skipped = await asyncio.to_thread(basha_import_lines, lines, srv_name, cnt_name, prov_name)
        invalidate_liveaccess_cache()
        await get_live_and_managed_ranges(force_refresh=True)

        await msg.reply_text(
            "✅ **Basha Pool Import Complete!**\n"
            f"🔌 **Provider:** `{prov_name.upper()}`\n"
            f"📌 **Service:** `{srv_name}`\n"
            f"🌍 **Country:** `{cnt_name}`\n"
            f"➕ **Added:** `{added}`\n"
            f"⏭ **Duplicates/Skipped:** `{skipped}`",
            parse_mode="Markdown",
            reply_markup=get_main_keyboard(),
        )
        return True

    return False


# --- Range Builder & Cache ---

# --- SL VIRTUAL PROVIDER (3rd Provider) ---

DEFAULT_RANGES_SLV: list[dict] = [
    {
        "service": "WhatsApp",
        "country": "Italy",
        "flag": "🇮🇹",
        "range": "39324",
        "tag": "SLVN-ITA-1",
        "provider": "slvirtual",
    }
]

_slv_last_db_error: str = ""
_slv_seen_ids: set[str] = set()


def _normalize_slv_iso(raw_cc: str, country_text: str = "", phone_or_range: str = "") -> str:
    cc = re.sub(r"[^A-Za-z]", "", (raw_cc or "").strip()).upper()
    if len(cc) == 2:
        return cc
    low_c = (country_text or "").strip().lower()
    if low_c in COUNTRY_FLAG_MAP:
        _, flag = COUNTRY_FLAG_MAP[low_c]
        if len(flag) == 2:
            return chr(ord(flag[0]) - 0x1F1E6 + ord("A")) + chr(ord(flag[1]) - 0x1F1E6 + ord("A"))
    return ""


def db_get_slv_ranges() -> list[dict]:
    if not supabase:
        return list(DEFAULT_RANGES_SLV)
    try:
        res = supabase.table("managed_ranges").select("*").eq("provider", "slvirtual").execute()
        return res.data if res.data else []
    except Exception as e:
        logging.error(f"[slv supabase] fetch failed: {e}")
        return []


def db_add_slv_range(service: str, country: str, flag: str, range_val: str, tag: str = "", country_code: str = "") -> bool:
    global _slv_last_db_error
    _slv_last_db_error = ""
    iso_cc = _normalize_slv_iso(country_code, country, range_val)
    row = {
        "service": service,
        "country": country,
        "flag": flag,
        "range": range_val,
        "tag": tag,
        "provider": "slvirtual",
    }
    if iso_cc:
        row["country_code"] = iso_cc
    if not supabase:
        DEFAULT_RANGES_SLV.append(row)
        return True
    try:
        supabase.table("managed_ranges").upsert(row, on_conflict="service,range,tag").execute()
        return True
    except Exception as e:
        err_s = str(e)
        if "country_code" in err_s:
            row.pop("country_code", None)
            try:
                supabase.table("managed_ranges").upsert(row, on_conflict="service,range,tag").execute()
                return True
            except Exception as e2:
                err_s = str(e2)
        _slv_last_db_error = err_s
        logging.error(f"[slv supabase] upsert failed: {err_s}")
        return False


def db_clear_slv_ranges() -> None:
    if not supabase:
        DEFAULT_RANGES_SLV[:] = []
        return
    try:
        supabase.table("managed_ranges").delete().eq("provider", "slvirtual").execute()
    except Exception as e:
        logging.error(f"[slv supabase] clear failed: {e}")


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
            iso = _normalize_slv_iso(country_code, "", range_val)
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

    async def available_tags(self, country_code: str, service: str = "any") -> dict:
        iso = _normalize_slv_iso(country_code)
        if not iso:
            return {"status": "error", "message": "Missing ISO countryCode"}
        return await self._request("GET", "/api/v1/developer/available-tags", params={"countryCode": iso, "service": service})


slv_client = SLVirtualNumberClient(SLV_API_KEY, SLV_BASE_URL) if SLV_API_KEY else None


async def global_slv_poller(app):
    last_since: str | None = None
    while True:
        try:
            if slv_client and SLV_API_KEY and active_allocations:
                slv_allocs = {
                    k: v for k, v in dict(active_allocations).items()
                    if v.get("provider") == "slvirtual"
                }
                if slv_allocs:
                    mon = await slv_client.otp_monitor(limit=100, since=last_since)
                    if isinstance(mon, dict) and mon.get("status") == "success":
                        rows = mon.get("data") or []
                        by_rental = {str(v.get("rental_id")): (k, v) for k, v in slv_allocs.items() if v.get("rental_id")}
                        by_phone = {re.sub(r"\D", "", str(v.get("number") or "")): (k, v) for k, v in slv_allocs.items() if v.get("number")}
                        latest_ts = last_since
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
                            msg_text = decode_garbled_sms(str(item.get("fullSms") or "")).strip()
                            otp_code = str(item.get("otpCode") or extract_code(msg_text))
                            sender = str(item.get("senderCli") or item.get("service") or info.get("service") or "SLVIRTUAL")
                            uid = f"slv_{rid}_{rec_at}_{otp_code}"
                            if uid in _slv_seen_ids:
                                continue
                            if len(_slv_seen_ids) > MAX_SEEN_SIZE:
                                _slv_seen_ids.clear()
                            _slv_seen_ids.add(uid)
                            await dispatch_otp(app, info, target_num, otp_code, sender, msg_text)
                            active_allocations.pop(alloc_key, None)
                        if latest_ts:
                            last_since = latest_ts
        except Exception as e:
            logging.error(f"[slv poller] Error: {e}")
        await asyncio.sleep(SLV_POLL_INTERVAL_SECONDS)


async def _build_live_and_managed_ranges() -> list:
    combined: list[dict] = []
    seen: set[tuple[str, str, str]] = set()

    managed_rows = await asyncio.to_thread(db_get_all_managed_ranges)
    for r in managed_rows:
        srv = (r.get("service") or "").strip()
        rng = (r.get("range") or "").strip()
        if not srv or not rng:
            continue
        key = (srv, rng, "basha")
        if key in seen:
            continue
        seen.add(key)
        c_name, detected_flag = auto_detect_country_and_flag(r.get("country", ""), rng)
        combined.append({
            "service": srv,
            "display_service": srv,
            "country": c_name,
            "flag": r.get("flag") if (r.get("flag") and r.get("flag") != "🌐") else detected_flag,
            "range": rng,
            "tag": "",
            "provider": "basha",
            "from_db": True,
        })

    for srv_name, cntry_name, sample_prefix, _cnt in await asyncio.to_thread(basha_get_available_groups):
        c_name, detected_flag = auto_detect_country_and_flag(cntry_name, sample_prefix)
        combined.append({
            "service": srv_name,
            "display_service": srv_name,
            "country": c_name,
            "flag": detected_flag,
            "range": sample_prefix,
            "tag": "",
            "provider": "basha",
            "from_db": True,
        })


    for r in await asyncio.to_thread(db_get_slv_ranges):
        srv = (r.get("service") or "").strip()
        rng = (r.get("range") or "").strip()
        if not srv or not rng:
            continue
        key = (srv, rng, "slvirtual")
        if key in seen:
            continue
        seen.add(key)
        c_name, detected_flag = auto_detect_country_and_flag(r.get("country", ""), rng)
        combined.append({
            "service": srv,
            "display_service": srv,
            "country": c_name,
            "flag": r.get("flag") if (r.get("flag") and r.get("flag") != "🌐") else detected_flag,
            "range": rng,
            "tag": r.get("tag") or "SLVIRTUAL",
            "country_code": r.get("country_code") or "",
            "provider": "slvirtual",
            "from_db": True,
        })

    if combined:
        _liveaccess_cache["ranges"] = combined
        _liveaccess_cache["updated_at"] = time.monotonic()

    return combined


async def get_live_and_managed_ranges(force_refresh: bool = False) -> list:
    now = time.monotonic()
    if (
        not force_refresh
        and _liveaccess_cache["ranges"]
        and (now - _liveaccess_cache["updated_at"]) < LIVEACCESS_CACHE_TTL_SECONDS
    ):
        return _liveaccess_cache["ranges"]

    async with _liveaccess_lock:
        now = time.monotonic()
        if (
            not force_refresh
            and _liveaccess_cache["ranges"]
            and (now - _liveaccess_cache["updated_at"]) < LIVEACCESS_CACHE_TTL_SECONDS
        ):
            return _liveaccess_cache["ranges"]

        fresh = await _build_live_and_managed_ranges()
        if fresh:
            return fresh
        return _liveaccess_cache["ranges"] or fresh


async def liveaccess_auto_refresh_loop():
    while True:
        try:
            await get_live_and_managed_ranges(force_refresh=True)
        except Exception as e:
            logging.error(f"Error in Basha range refresh loop: {e}")
        await asyncio.sleep(LIVEACCESS_REFRESH_INTERVAL_SECONDS)


# --- UI & Broadcast Helpers ---

BUTTON_STYLES = ("success", "primary", "danger")


def random_btn_style() -> str:
    return random.choice(BUTTON_STYLES)


def get_main_keyboard():
    keyboard = [
        [
            KeyboardButton("📱 Get Number", style=random_btn_style()),
            KeyboardButton("⚡ Active Engine ⚡", style=random_btn_style()),
        ],
        [
            KeyboardButton("🌐 Live Feed", style=random_btn_style()),
            KeyboardButton("🎁 Referrals", style=random_btn_style()),
        ],
        [
            KeyboardButton("🔐 2FA Online", style=random_btn_style()),
            KeyboardButton("🎧 Support Hub", style=random_btn_style()),
        ],
    ]
    return ReplyKeyboardMarkup(keyboard, resize_keyboard=True)


def _build_admin_main_keyboard() -> InlineKeyboardMarkup:
    keyboard = [
        [
            InlineKeyboardButton("📥 Pool Upload (Basha/Core)", callback_data="admin_basha_upload", style=random_btn_style()),
            InlineKeyboardButton("📋 Basha Ranges", callback_data="admin_prov_basha", style=random_btn_style()),
        ],
        [
            InlineKeyboardButton("📡 CORE SMS Status", callback_data="admin_core_status", style=random_btn_style()),
            InlineKeyboardButton("📨 CORE Recent SMS", callback_data="admin_core_recent", style=random_btn_style()),
        ],
        [
            InlineKeyboardButton("🗑 Clear Basha Batch", callback_data="admin_basha_del_menu", style=random_btn_style()),
            InlineKeyboardButton("⚠️ Clear All Basha", callback_data="admin_basha_clear_all", style=random_btn_style()),
        ],
        [
            InlineKeyboardButton("🧪 Toggle Fake SMS", callback_data="admin_toggle_fake", style=random_btn_style()),
            InlineKeyboardButton("📢 Broadcast Msg", callback_data="admin_broadcast", style=random_btn_style()),
        ],
        [
            InlineKeyboardButton("🌐 SL Virtual Panel", callback_data="admin_slv_panel", style=random_btn_style()),
            InlineKeyboardButton("💰 SLV Balance", callback_data="admin_slv_balance", style=random_btn_style()),
        ],
    ]
    return InlineKeyboardMarkup(keyboard)


def _sanitize_button_url(raw_url: str | None) -> str | None:
    u = (raw_url or "").strip()
    if not u:
        return None
    if u.startswith(("https://", "http://", "tg://")):
        return u
    if u.startswith("@") and len(u) > 1:
        return f"https://t.me/{u[1:]}"
    return None


async def build_channel_keyboard(bot, otp_code: str, include_bot_button: bool = True) -> InlineKeyboardMarkup:
    # Reuse cached bot username instead of calling bot.get_me() on every OTP
    bot_username = await get_cached_bot_username(bot)

    first_row = [
        InlineKeyboardButton(f"📋 Copy {otp_code}", copy_text=CopyTextButton(text=str(otp_code)), style=random_btn_style())
    ]
    if include_bot_button and bot_username:
        first_row.append(InlineKeyboardButton("🤖 Bot", url=f"https://t.me/{bot_username}", style=random_btn_style()))

    return InlineKeyboardMarkup([
        first_row,
        [InlineKeyboardButton("👨‍💻 Developer", url="https://t.me/anstans", style=random_btn_style())],
    ])


async def auto_delete_allocation_message(context: ContextTypes.DEFAULT_TYPE, chat_id: int, message_id: int, alloc_keys: list[str] | str):
    await asyncio.sleep(900)
    keys_list = [alloc_keys] if isinstance(alloc_keys, str) else list(alloc_keys or [])
    removed_any = False
    for k in keys_list:
        if k in active_allocations:
            active_allocations.pop(k, None)
            removed_any = True
    if removed_any:
        try:
            await context.bot.delete_message(chat_id=chat_id, message_id=message_id)
        except Exception as e:
            logging.error(f"Error auto-deleting message after 15 min: {e}")


def _format_html_table_fallback(
    header_title: str,
    rows_spec: list[tuple[str, str, str]],
    detail_line: str,
    language_line: str = "",
) -> str:
    safe_header = html.escape(header_title or "")
    safe_detail = html.escape(detail_line or "")
    col1_w = max((len((label or "").strip()) for _, label, _ in rows_spec), default=7)
    col1_w = max(col1_w, 7)

    lines = []
    for icon, label, value in rows_spec:
        icon_s = html.escape((icon or "").strip())
        label_s = html.escape((label or "").strip())
        val_s = html.escape((value or "").strip())
        prefix = f"{icon_s} " if icon_s else ""
        lines.append(f"{prefix}{label_s:<{col1_w}} | {val_s}")

    parts = []
    if safe_header:
        parts.append(f"<b>{safe_header}</b>")
    parts.append("<pre>" + "\n".join(lines) + "</pre>")
    if safe_detail:
        parts.append(f"✅ <code>{safe_detail}</code>")
    if language_line:
        parts.append(f"🌐 <b>Language:</b> <code>{html.escape(language_line)}</code>")
    return "\n".join(parts)


async def _safe_send_broadcast_message(bot, chat_id: int, text: str, reply_markup=None, parse_mode: str = "Markdown") -> bool:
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
                logging.debug(f"Broadcast send error to {chat_id}: {e}")
                return False
    return False


async def _send_native_table_or_fallback(
    bot,
    chat_id: int,
    header_title: str,
    rows_spec: list[tuple[str, str, str]],
    detail_line: str,
    fallback_text: str,
    reply_markup=None,
    language_line: str = "",
) -> bool:
    html_fallback = _format_html_table_fallback(header_title, rows_spec, detail_line, language_line)
    return await _safe_send_broadcast_message(bot, chat_id, html_fallback, reply_markup=reply_markup, parse_mode="HTML")


async def _concurrent_send_to_targets(bot, targets: list[int], header_title: str, rows_spec, detail_line: str, reply_markup, language_line: str = ""):
    sem = asyncio.Semaphore(BROADCAST_CONCURRENCY)

    async def _send_one(cid: int):
        async with sem:
            await _send_native_table_or_fallback(
                bot=bot,
                chat_id=cid,
                header_title=header_title,
                rows_spec=rows_spec,
                detail_line=detail_line,
                fallback_text=detail_line,
                reply_markup=reply_markup,
                language_line=language_line,
            )

    await asyncio.gather(*(_send_one(cid) for cid in targets), return_exceptions=True)


async def maybe_broadcast_db_range_country_alert(app, target_number: str, country_name: str, flag_icon: str, sender: str, otp_code: str, msg_text: str):
    db_ranges = await asyncio.to_thread(db_get_all_managed_ranges)
    matched_db_range = find_matching_db_range(target_number, db_ranges)
    if not matched_db_range:
        return

    resolved_country, resolved_flag = auto_detect_country_and_flag(
        matched_db_range.get("country") or country_name,
        target_number,
    )
    country_key = resolved_country.strip().lower()
    if not country_key or country_key == "unknown":
        return

    now = time.monotonic()
    async with _country_broadcast_lock:
        last_sent = last_country_broadcast_at.get(country_key, 0.0)
        if last_sent and (now - last_sent) < COUNTRY_BROADCAST_COOLDOWN_SECONDS:
            return
        last_country_broadcast_at[country_key] = now

    masked_num = mask_phone_number(target_number)
    db_range_val = (matched_db_range.get("range") or "").strip()
    sender_label = (sender or "OTP").strip()
    flag_label = (flag_icon if (flag_icon and flag_icon != "🌐") else resolved_flag) or "🌐"
    code_label = str(otp_code or "").strip()
    detail_line = format_otp_detail_line(sender_label, msg_text)

    alert_keyboard = InlineKeyboardMarkup([
        [InlineKeyboardButton(f"📱 Get Number ({db_range_val})", callback_data=f"prov_basha_{db_range_val}", style=random_btn_style())]
    ])
    alert_rows_spec = [
        ("🌐", "COUNTRY", f"{flag_label} {resolved_country}"),
        ("🔢", "RANGE", db_range_val),
        ("»", "NUMBER", masked_num),
        ("👤", "SENDER", sender_label),
        ("❤", "CODE", code_label),
    ]

    targets: list[int] = []
    seen: set[int] = set()
    for cid in ([CHANNEL_CHAT_ID] if CHANNEL_CHAT_ID else []) + await asyncio.to_thread(db_get_all_groups) + await asyncio.to_thread(db_get_all_users):
        if cid and cid not in seen:
            seen.add(cid)
            targets.append(cid)

    await _concurrent_send_to_targets(
        app.bot,
        targets,
        "🌍 NEW COUNTRY 30 min 🌍",
        alert_rows_spec,
        detail_line,
        alert_keyboard,
    )


async def forward_otp_to_groups(app, target_number: str, country_name: str, flag_icon: str, sender: str, otp_code: str, msg_text: str):
    group_chats = list(dict.fromkeys(gid for gid in await asyncio.to_thread(db_get_all_groups) if gid))
    if not group_chats:
        return

    masked_num = mask_phone_number(target_number)
    sender_label = (sender or "OTP").strip()
    flag_label = (flag_icon or "🌐").strip()
    code_label = str(otp_code or "").strip()
    detail_line = format_otp_detail_line(sender_label, msg_text)
    detected_lang = detect_message_language(msg_text)

    bot_username = await get_cached_bot_username(app.bot)
    row1 = []
    safe_ch_url = _sanitize_button_url(CHANNEL_URL)
    if safe_ch_url and safe_ch_url != "https://t.me/":
        row1.append(InlineKeyboardButton("↗ CHANNEL", url=safe_ch_url, style=random_btn_style()))
    if bot_username:
        row1.append(InlineKeyboardButton("↗ NUMBER", url=f"https://t.me/{bot_username}", style=random_btn_style()))

    rows_kb = []
    if row1:
        rows_kb.append(row1)
    rows_kb.append([InlineKeyboardButton(f"📋 Copy OTP: {code_label}", copy_text=CopyTextButton(text=code_label), style=random_btn_style())])
    group_keyboard = InlineKeyboardMarkup(rows_kb)

    group_rows_spec = [
        ("»", "NUMBER", masked_num),
        ("🌐", "COUNTRY", f"{flag_label} {country_name}"),
        ("❤", "CODE", code_label),
    ]
    await _concurrent_send_to_targets(
        app.bot,
        group_chats,
        f"⚡ {sender_label} • OTP • RCV ⚡",
        group_rows_spec,
        detail_line,
        group_keyboard,
        language_line=detected_lang,
    )


async def _broadcast_otp_fanout(app, target_number: str, country_name: str, flag_icon: str, otp_code: str, sender: str, msg_text: str):
    tasks = []
    if CHANNEL_CHAT_ID:
        masked_num = mask_phone_number(target_number)
        sender_label = (sender or "OTP").strip()
        flag_label = (flag_icon or "🌐").strip()
        code_label = str(otp_code or "").strip()
        detail_line = format_otp_detail_line(sender_label, msg_text)
        detected_lang = detect_message_language(msg_text)
        channel_keyboard = await build_channel_keyboard(app.bot, otp_code, include_bot_button=True)
        tasks.append(_send_native_table_or_fallback(
            bot=app.bot,
            chat_id=CHANNEL_CHAT_ID,
            header_title=f"📢 {sender_label} • OTP • RCV",
            rows_spec=[
                ("»", "NUMBER", masked_num),
                ("🌐", "COUNTRY", f"{flag_label} {country_name}"),
                ("❤", "CODE", code_label),
            ],
            detail_line=detail_line,
            fallback_text=detail_line,
            reply_markup=channel_keyboard,
            language_line=detected_lang,
        ))

    tasks.append(forward_otp_to_groups(app, target_number, country_name, flag_icon, sender, otp_code, msg_text))
    tasks.append(maybe_broadcast_db_range_country_alert(app, target_number, country_name, flag_icon, sender, otp_code, msg_text))
    await asyncio.gather(*tasks, return_exceptions=True)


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
            dm_keyboard = InlineKeyboardMarkup([
                [InlineKeyboardButton(f"{otp_code}", copy_text=CopyTextButton(text=str(otp_code)), style=random_btn_style())]
            ])
            try:
                await app.bot.send_message(chat_id=allocation_info["chat_id"], text=dm_text, parse_mode="Markdown", reply_markup=dm_keyboard)
            except Exception as e:
                logging.error(f"Error sending DM: {e}")

            asyncio.create_task(
                _broadcast_otp_fanout(app, target_number, allocation_info["country"], allocation_info["flag"], otp_code, sender, msg_text)
            )
            otp_dispatch_queue.task_done()
        except Exception as e:
            logging.error(f"Error in consumer loop: {e}")
            await asyncio.sleep(0.1)


async def dispatch_otp(app, allocation_info, target_number, otp_code, sender, msg_text):
    await otp_dispatch_queue.put((allocation_info, target_number, otp_code, sender, msg_text))


async def fake_sms_generator_loop(app):
    while True:
        try:
            await asyncio.sleep(fake_otp_settings["interval"])
            if fake_otp_settings["enabled"] and CHANNEL_CHAT_ID:
                all_ranges = await get_live_and_managed_ranges()
                if all_ranges:
                    chosen = random.choice(all_ranges)
                    prefix = re.sub(r"\D", "", chosen["range"])[:5] or "251"
                    simulated_num = f"+{prefix}{''.join(str(random.randint(0, 9)) for _ in range(6))}"
                    otp = str(random.randint(100000, 999999))
                    msg_text = f"<#> {otp} is your {chosen['service']} verification code."
                    await _broadcast_otp_fanout(app, simulated_num, chosen["country"], chosen["flag"], otp, chosen["service"], msg_text)
        except Exception as e:
            logging.error(f"Error in fake SMS loop: {e}")


# --- Commands & Callbacks ---

async def cmd_test_sms(update: Update, context: ContextTypes.DEFAULT_TYPE):
    dummy_number = "+251911234567"
    dummy_sender = "FB NEW"
    dummy_message = "<#> 07520 is your Facebook code\nLaz+nxCarLW"
    country_name, flag_icon = auto_detect_country_and_flag("Ethiopia", dummy_number)
    code = extract_code(dummy_message)
    dm_text = format_dm_otp_message(dummy_number, country_name, flag_icon)
    await update.message.reply_text(
        dm_text,
        parse_mode="Markdown",
        reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton(code, copy_text=CopyTextButton(text=code), style=random_btn_style())]]),
    )
    if CHANNEL_CHAT_ID:
        await _broadcast_otp_fanout(context.application, dummy_number, country_name, flag_icon, code, dummy_sender, dummy_message)


async def cmd_admin(update: Update, context: ContextTypes.DEFAULT_TYPE):
    ud = context.user_data if isinstance(context.user_data, dict) else {}
    ud["waiting_for_range"] = None
    ud["waiting_for_broadcast"] = False
    if ADMIN_ID != 0 and update.effective_user.id != ADMIN_ID:
        await update.message.reply_text(f"⛔ **Access Denied:** `{update.effective_user.id}`", parse_mode="Markdown")
        return
    fake_status = "🟢 ON" if fake_otp_settings["enabled"] else "🔴 OFF"
    pool_count = len(_basha_local_pool)
    await update.message.reply_text(
        f"🛠 **Admin Panel**\n"
        f"📦 Pool Cache: `{pool_count}` numbers\n"
        f"🧪 Fake SMS: {fake_status} ({fake_otp_settings['interval']}s)",
        parse_mode="Markdown",
        reply_markup=_build_admin_main_keyboard(),
    )


async def admin_callback_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if ADMIN_ID != 0 and query.from_user.id != ADMIN_ID:
        await query.answer("Unauthorized action.", show_alert=True)
        return
    data = query.data
    ud = context.user_data if isinstance(context.user_data, dict) else {}

    if data == "admin_prov_basha":
        managed_ranges = await asyncio.to_thread(db_get_managed_ranges, "basha")
        ranges_text = "\n".join(
            f"• {r.get('flag', '🌐')} 🔹 **[{r['service']}]** {r['country']} (`{r['range']}`)"
            for r in managed_ranges
        ) or "No active Basha ranges configured."
        await query.edit_message_text(
            f"🛠 **Basha Ranges**\n\n{ranges_text}",
            parse_mode="Markdown",
            reply_markup=InlineKeyboardMarkup([
                [
                    InlineKeyboardButton("➕ Add Range", callback_data="admin_add_basha", style=random_btn_style()),
                    InlineKeyboardButton("🗑 Delete Range", callback_data="admin_del_select_basha", style=random_btn_style()),
                ],
                [InlineKeyboardButton("🔙 Back", callback_data="admin_back_main", style=random_btn_style())],
            ]),
        )
    elif data == "admin_back_main":
        await query.answer()
        ud["waiting_for_range"] = None
        await query.edit_message_text(
            f"🛠 **Admin Panel**\n📦 Pool Cache: `{len(_basha_local_pool)}` numbers",
            parse_mode="Markdown",
            reply_markup=_build_admin_main_keyboard(),
        )
    elif data == "admin_add_basha":
        await query.answer()
        ud["waiting_for_range"] = "basha"
        ud["waiting_for_broadcast"] = False
        await query.message.reply_text("✍️ Send: `Service | Country | Range`", parse_mode="Markdown")
    elif data == "admin_del_select_basha":
        await query.answer()
        managed_ranges = await asyncio.to_thread(db_get_managed_ranges, "basha")
        if not managed_ranges:
            await query.edit_message_text("❌ No active Basha ranges to delete.")
            return
        del_map = ud.setdefault("admin_del_ranges", {})
        rows = []
        for idx_r, r in enumerate(managed_ranges):
            tok = f"basha_{idx_r}"
            del_map[tok] = ("basha", r["service"], r["range"])
            rows.append([InlineKeyboardButton(f"❌ {r['service']} ({r['range']})", callback_data=f"admin_del_{tok}", style=random_btn_style())])
        rows.append([InlineKeyboardButton("🔙 Back", callback_data="admin_prov_basha", style=random_btn_style())])
        await query.edit_message_text("🗑 **Select Basha range to delete:**", parse_mode="Markdown", reply_markup=InlineKeyboardMarkup(rows))
    elif data.startswith("admin_del_"):
        rest = data.replace("admin_del_", "", 1)
        target = (ud.get("admin_del_ranges") or {}).get(rest)
        if not target:
            await query.answer("Selection expired.", show_alert=True)
            return
        prov_to_del, srv_to_del, range_to_del = target
        await asyncio.to_thread(db_delete_specific_range, range_to_del, srv_to_del, prov_to_del)
        invalidate_liveaccess_cache()
        await query.answer("Deleted", show_alert=True)
        await query.edit_message_text(f"✅ Deleted `{srv_to_del}` (`{range_to_del}`).", parse_mode="Markdown")
    elif data == "admin_toggle_fake":
        fake_otp_settings["enabled"] = not fake_otp_settings["enabled"]
        status_text = "Enabled 🟢" if fake_otp_settings["enabled"] else "Disabled 🔴"
        await query.answer(status_text, show_alert=True)
        await query.edit_message_text(f"🧪 Fake SMS: {status_text}", reply_markup=_build_admin_main_keyboard())
    elif data == "admin_basha_upload":
        await query.answer()
        ud["basha_upload_provider"] = "basha"
        ud["basha_upload_step"] = "provider"
        ud["waiting_for_range"] = None
        ud["waiting_for_broadcast"] = False
        await query.message.reply_text("📥 **Pool Import — Step 1 of 4**\n\nReply `BASHA` or `CORE`.", parse_mode="Markdown")
    elif data == "admin_basha_del_menu":
        await query.answer()
        batches = await asyncio.to_thread(basha_get_batches)
        if not batches:
            await query.edit_message_text("📥 **Basha Pool is Empty**", parse_mode="Markdown")
            return
        batch_map = ud.setdefault("basha_del_batches", {})
        rows = []
        for idx_b, (srv_b, cntry_b, tot_b, avail_b) in enumerate(batches):
            batch_map[str(idx_b)] = (srv_b, cntry_b)
            rows.append([InlineKeyboardButton(f"❌ {srv_b} | {cntry_b} ({avail_b}/{tot_b})", callback_data=f"admin_basha_del_batch_{idx_b}", style=random_btn_style())])
        rows.append([InlineKeyboardButton("🔙 Back", callback_data="admin_back_main", style=random_btn_style())])
        await query.edit_message_text("🗑 **Delete Basha Batch:**", parse_mode="Markdown", reply_markup=InlineKeyboardMarkup(rows))
    elif data.startswith("admin_basha_del_batch_"):
        idx = data.replace("admin_basha_del_batch_", "", 1)
        target = (ud.get("basha_del_batches") or {}).get(idx)
        if not target:
            await query.answer("Expired.", show_alert=True)
            return
        deleted_cnt = await asyncio.to_thread(basha_delete_batch, target[0], target[1])
        invalidate_liveaccess_cache()
        await get_live_and_managed_ranges(force_refresh=True)
        await query.edit_message_text(f"✅ Deleted `{deleted_cnt}` numbers from `{target[0]} | {target[1]}`.", parse_mode="Markdown")
    elif data == "admin_basha_clear_all":
        deleted_cnt = await asyncio.to_thread(basha_clear_all)
        invalidate_liveaccess_cache()
        await get_live_and_managed_ranges(force_refresh=True)
        await query.edit_message_text(f"⚠️ Cleared `{deleted_cnt}` Basha numbers.", parse_mode="Markdown")
    elif data == "admin_core_status":
        await query.answer()
        core_ok = bool(core_client and CORE_TOKEN)
        masked_tok = f"{CORE_TOKEN[:8]}...{CORE_TOKEN[-4:]}" if len(CORE_TOKEN) > 12 else ("set" if CORE_TOKEN else "none")
        core_pool_cnt = sum(1 for r in _basha_local_pool.values() if r.get("provider") == "core")
        await query.edit_message_text(
            "📡 **CORE SMS Status**\n\n"
            f"• **Status:** `{'ONLINE' if core_ok else 'DISABLED'}`\n"
            f"• **Base URL:** `{CORE_BASE_URL}`\n"
            f"• **Poll Interval:** `{CORE_POLL_INTERVAL_SECONDS}s`\n"
            f"• **Last ID:** `{_core_last_id}`\n"
            f"• **Token:** `{masked_tok}`\n"
            f"• **CORE Pool Numbers:** `{core_pool_cnt}`",
            parse_mode="Markdown",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data="admin_back_main", style=random_btn_style())]]),
        )
    elif data == "admin_core_recent":
        await query.answer("Fetching CORE SMS...")
        if not core_client or not CORE_TOKEN:
            await query.edit_message_text("⚠️ `CORE_TOKEN` is not set.", parse_mode="Markdown")
            return
        msgs, last_id = await core_client.get_messages(limit=5)
        if not msgs:
            await query.edit_message_text(
                f"📭 No recent CORE SMS messages returned (`last_id={last_id}`).",
                parse_mode="Markdown",
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data="admin_back_main", style=random_btn_style())]]),
            )
            return
        lines = []
        for m in msgs[:5]:
            num = m.get("number") or "?"
            cli = m.get("cli") or "?"
            txt = decode_garbled_sms(str(m.get("message") or "")).strip().replace("`", "")[:80]
            lines.append(f"• `{num}` (`{cli}`): {txt}")
        await query.edit_message_text(
            f"📨 **CORE Recent SMS (last_id={last_id})**\n\n" + "\n".join(lines),
            parse_mode="Markdown",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data="admin_back_main", style=random_btn_style())]]),
        )
    elif data == "admin_slv_panel":
        await query.answer()
        slv_ranges = await asyncio.to_thread(db_get_slv_ranges)
        lines = [
            f"• {r.get('flag', '🌐')} **[{r['service']}]** {r['country']} (`{r['range']}`) tag=`{r.get('tag') or 'N/A'}`"
            for r in slv_ranges
        ]
        await query.edit_message_text(
            "🌐 **SL Virtual Admin Settings (3rd Provider)**\n\n"
            + ("\n".join(lines) if lines else "No SL Virtual ranges configured."),
            parse_mode="Markdown",
            reply_markup=InlineKeyboardMarkup([
                [
                    InlineKeyboardButton("➕ Add SL Range", callback_data="admin_slv_add", style=random_btn_style()),
                    InlineKeyboardButton("🔄 Sync Catalog", callback_data="admin_slv_sync", style=random_btn_style()),
                ],
                [
                    InlineKeyboardButton("💰 SLV Balance", callback_data="admin_slv_balance", style=random_btn_style()),
                    InlineKeyboardButton("🗑 Clear SL Ranges", callback_data="admin_slv_clear", style=random_btn_style()),
                ],
                [InlineKeyboardButton("🔙 Back", callback_data="admin_back_main", style=random_btn_style())],
            ]),
        )
    elif data == "admin_slv_add":
        await query.answer()
        ud["waiting_for_range"] = "slvirtual"
        ud["waiting_for_broadcast"] = False
        await query.message.reply_text(
            "✍️ Send: `Service | Country | Range | Tag | CountryCode`",
            parse_mode="Markdown",
        )
    elif data == "admin_slv_sync":
        await query.answer("Syncing SL Virtual catalog...")
        if not slv_client:
            await query.edit_message_text("⚠️ `SLV_API_KEY` is not set.", parse_mode="Markdown")
            return
        res = await slv_client.available_countries(service="any")
        if not isinstance(res, dict) or res.get("status") != "success":
            await query.edit_message_text(f"❌ Sync failed: `{res.get('message', 'error')}`", parse_mode="Markdown")
            return
        saved = 0
        for item in (res.get("data") or [])[:25]:
            if not isinstance(item, dict):
                continue
            c_code = _normalize_slv_iso(str(item.get("countryCode") or ""), str(item.get("country") or ""), str(item.get("prefix") or ""))
            c_name, flag = auto_detect_country_and_flag(item.get("country") or "", item.get("prefix") or "")
            rng = re.sub(r"\D", "", str(item.get("prefix") or ""))
            tags = item.get("tags") or ([item.get("tag")] if item.get("tag") else [])
            tag_val = str(tags[0] or "") if tags else ""
            srv_val = str(item.get("service") or "ANY (All Services)")
            if rng and await asyncio.to_thread(db_add_slv_range, srv_val, c_name, flag, rng, tag_val, c_code):
                saved += 1
        invalidate_liveaccess_cache()
        await query.edit_message_text(
            f"✅ Synced `{saved}` SL Virtual ranges.",
            parse_mode="Markdown",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data="admin_slv_panel", style=random_btn_style())]]),
        )
    elif data == "admin_slv_balance":
        await query.answer("Checking SL Virtual balance...")
        if not slv_client:
            await query.edit_message_text("⚠️ `SLV_API_KEY` is not set.", parse_mode="Markdown")
            return
        res = await slv_client.get_balance()
        if res.get("status") == "success":
            d = res.get("data") or {}
            txt = f"💰 **SL Virtual Balance:** `{d.get('balanceUsd', '0.00')} {d.get('currency', 'USD')}`"
        else:
            txt = f"❌ SLV balance error: `{(res or {}).get('message', 'error')}`"
        await query.edit_message_text(
            txt,
            parse_mode="Markdown",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data="admin_slv_panel", style=random_btn_style())]]),
        )
    elif data == "admin_slv_clear":
        await query.answer("Clearing SL Virtual ranges...")
        await asyncio.to_thread(db_clear_slv_ranges)
        invalidate_liveaccess_cache()
        await query.edit_message_text(
            "🗑 Cleared SL Virtual ranges.",
            parse_mode="Markdown",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data="admin_slv_panel", style=random_btn_style())]]),
        )
    elif data == "admin_broadcast":
        await query.answer()
        ud["waiting_for_broadcast"] = True
        ud["waiting_for_range"] = None
        await query.message.reply_text("📢 Send the broadcast message:", parse_mode="Markdown")


async def user_provision_callback_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await enforce_force_join(update, context):
        return
    query = update.callback_query
    data = query.data
    chat_id = query.message.chat_id
    ud = context.user_data if isinstance(context.user_data, dict) else {}

    if data.startswith("get_srv_"):
        await query.answer()
        selected_service = data.replace("get_srv_", "", 1)
        all_ranges = await get_live_and_managed_ranges()
        matching = [r for r in all_ranges if (r.get("display_service") or r["service"]) == selected_service]
        if not matching:
            await query.edit_message_text(f"⚠️ No Basha ranges for `{selected_service}`.", parse_mode="Markdown")
            return

        seen_c = set()
        unique_ranges = []
        for r in matching:
            ck = (r.get("country") or "").strip().lower()
            if ck and ck not in seen_c:
                seen_c.add(ck)
                unique_ranges.append(r)

        prov_map = ud.setdefault("prov_range_map", {})
        btns = []
        for idx_r, r in enumerate(unique_ranges):
            tok = f"bash_{idx_r}_{abs(hash((r['service'], r['country'], r['range']))) % 100000}"
            prov_map[tok] = r
            btns.append(InlineKeyboardButton(f"{r['flag']} {r['country']}", callback_data=f"prov_map_{tok}", style=random_btn_style()))

        kb = [btns[i:i + 2] for i in range(0, len(btns), 2)]
        kb.append([InlineKeyboardButton("🔙 Back to Services", callback_data="back_to_services", style=random_btn_style())])
        await query.edit_message_text(f"🛠 *Service:* `{selected_service}`\n\n👇 *Select Country:*", parse_mode="Markdown", reply_markup=InlineKeyboardMarkup(kb))

    elif data == "back_to_services":
        await query.answer()
        all_ranges = await get_live_and_managed_ranges()
        services = sorted({r.get("display_service") or r["service"] for r in all_ranges})
        if not services:
            await query.edit_message_text("⚠️ No active Basha ranges right now.", parse_mode="Markdown")
            return
        btns = [InlineKeyboardButton(srv, callback_data=f"get_srv_{srv}", style=random_btn_style()) for srv in services]
        kb = [btns[i:i + 2] for i in range(0, len(btns), 2)]
        await query.edit_message_text("📱 *Select a Service:*", parse_mode="Markdown", reply_markup=InlineKeyboardMarkup(kb))

    elif data.startswith("prov_") or data.startswith("change_"):
        await query.answer()
        is_change = data.startswith("change_")
        clean_data = data.replace("change_", "", 1) if is_change else data.replace("prov_", "", 1)
        prov_map = ud.get("prov_range_map") or {}

        if clean_data.startswith("map_"):
            matched = prov_map.get(clean_data.replace("map_", "", 1)) or {}
            selected_range = matched.get("range", "")
            srv_name = matched.get("service", "General")
            country_hint = matched.get("country", "")
        else:
            selected_range = clean_data.replace("basha_", "", 1)
            all_ranges = await get_live_and_managed_ranges()
            matched = next((r for r in all_ranges if r["range"] == selected_range), {})
            srv_name = matched.get("service", "General")
            country_hint = matched.get("country", "")

        if is_change:
            if slv_client:
                stale_keys = [
                    k for k, v in list(active_allocations.items())
                    if v.get("chat_id") == chat_id and v.get("provider") == "slvirtual" and v.get("rental_id")
                ]
                for k in stale_keys:
                    info = active_allocations.pop(k, None) or {}
                    rid = info.get("rental_id")
                    if rid:
                        asyncio.create_task(slv_client.cancel_rental(str(rid)))
            try:
                await query.message.delete()
            except Exception:
                pass

        if matched.get("provider") == "slvirtual":
            if not slv_client:
                await query.message.reply_text("⚠️ `SLV_API_KEY` is not configured.", parse_mode="Markdown")
                return
            loading_slv = await context.bot.send_message(
                chat_id=chat_id,
                text=f"⏳ Requesting SL Virtual number for `{country_hint or selected_range}`...",
                parse_mode="Markdown",
            )
            c_code = _normalize_slv_iso(matched.get("country_code") or "", country_hint, selected_range) or None
            tag_hint = (matched.get("tag") or "").strip() or None
            srv_hint = (srv_name or "").strip()
            srv_api = "ANY (All Services)" if (not srv_hint or srv_hint.lower() == "any") else srv_hint

            # Attempt 1: exact rangePrefix + tag + countryCode
            res = await slv_client.rent_number(
                range_val=selected_range,
                service=srv_api,
                tag=tag_hint,
                country_code=c_code,
            )

            # Attempt 2: if no stock / tag mismatch, try available-tags for countryCode
            if not (isinstance(res, dict) and res.get("status") == "success") and c_code:
                tags_resp = await slv_client.available_tags(country_code=c_code, service="any")
                tag_candidates = [
                    str(t.get("tag") or "").strip()
                    for t in (tags_resp.get("data") or [])
                    if isinstance(t, dict) and t.get("tag")
                ] if isinstance(tags_resp, dict) and tags_resp.get("status") == "success" else []
                for t_cand in tag_candidates[:4]:
                    res = await slv_client.rent_number(
                        range_val=selected_range,
                        service=srv_api,
                        tag=t_cand,
                        country_code=c_code,
                    )
                    if isinstance(res, dict) and res.get("status") == "success":
                        break

            # Attempt 3: countryCode + ANY (All Services) without strict rangePrefix
            if not (isinstance(res, dict) and res.get("status") == "success") and c_code:
                res = await slv_client.rent_number(
                    range_val="",
                    service="ANY (All Services)",
                    tag=None,
                    country_code=c_code,
                )

            if isinstance(res, dict) and res.get("status") == "success":
                d = res.get("data") or {}
                phone = str(d.get("phoneNumber") or "")
                rental_id = str(d.get("rentalId") or "")
                clean_digits = re.sub(r"\D", "", phone)
                c_name, flag_icon = auto_detect_country_and_flag(d.get("country") or country_hint, phone or selected_range)
                fname, lname = generate_random_english_name()
                alloc_key = f"slv_{rental_id or clean_digits}"
                active_allocations[alloc_key] = {
                    "chat_id": chat_id,
                    "country": c_name,
                    "flag": flag_icon,
                    "number": phone,
                    "provider": "slvirtual",
                    "service": srv_name,
                    "request_id": None,
                    "rental_id": rental_id,
                    "first_name": fname,
                    "tag": d.get("tag") or matched.get("tag") or "SLVIRTUAL",
                }
                change_cb = f"change_{clean_data}" if clean_data.startswith("map_") else f"change_basha_{selected_range}"
                action_row = [InlineKeyboardButton("🔄 Change", callback_data=change_cb, style=random_btn_style())]
                safe_ch_url = _sanitize_button_url(CHANNEL_URL)
                if safe_ch_url:
                    action_row.append(InlineKeyboardButton("OTP 📢", url=safe_ch_url, style=random_btn_style()))

                kb = InlineKeyboardMarkup([
                    [InlineKeyboardButton(f"{flag_icon} {phone}", copy_text=CopyTextButton(text=phone), style=random_btn_style())],
                    action_row,
                    [InlineKeyboardButton("🔙", callback_data="back_to_services", style=random_btn_style())],
                ])
                allocated_msg = await loading_slv.edit_text(
                    f"✅ **Allocated (1x) via SLVIRTUAL!**\n\n👤 **First Name:** `{fname}`\n👤 **Last Name:** `{lname}`\n🏷 `{rental_id}`",
                    parse_mode="Markdown",
                    reply_markup=kb,
                )
                asyncio.create_task(auto_delete_allocation_message(context, chat_id, allocated_msg.message_id, [alloc_key]))
            else:
                err_msg = (res or {}).get("message", "No numbers available")
                await loading_slv.edit_text(
                    f"❌ SL Virtual rent failed (`{c_code or selected_range}`): `{err_msg}`",
                    parse_mode="Markdown",
                    reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙", callback_data="back_to_services", style=random_btn_style())]]),
                )
            return
        loading_msg = await context.bot.send_message(chat_id=chat_id, text=f"⏳ Requesting Basha number for `{selected_range}`...", parse_mode="Markdown")
        alloc_res = await basha_allocate_number_async(srv_name, country_hint, user_id=chat_id)
        if not alloc_res:
            await loading_msg.edit_text("❌ Out of stock in Basha pool.", parse_mode="Markdown")
            return

        clean_digits, formatted_num, cnt_val, prov_val = alloc_res
        alloc_key = f"{prov_val}_{clean_digits}"
        c_name, flag_icon = auto_detect_country_and_flag(cnt_val, formatted_num)
        fname, lname = generate_random_english_name()

        active_allocations[alloc_key] = {
            "chat_id": chat_id,
            "country": c_name,
            "flag": flag_icon,
            "number": formatted_num,
            "provider": prov_val,
            "service": srv_name,
            "request_id": None,
            "rental_id": None,
            "first_name": fname,
            "tag": prov_val.upper(),
        }

        change_cb = f"change_{clean_data}" if clean_data.startswith("map_") else f"change_basha_{selected_range}"
        action_row = [InlineKeyboardButton("🔄 Change", callback_data=change_cb, style=random_btn_style())]
        safe_ch_url = _sanitize_button_url(CHANNEL_URL)
        if safe_ch_url:
            action_row.append(InlineKeyboardButton("OTP 📢", url=safe_ch_url, style=random_btn_style()))

        kb = InlineKeyboardMarkup([
            [InlineKeyboardButton(f"{flag_icon} {formatted_num}", copy_text=CopyTextButton(text=formatted_num), style=random_btn_style())],
            action_row,
            [InlineKeyboardButton("🔙", callback_data="back_to_services", style=random_btn_style())],
        ])
        allocated_msg = await loading_msg.edit_text(
            f"✅ **Allocated (1x) via {prov_val.upper()}!**\n\n👤 **First Name:** `{fname}`\n👤 **Last Name:** `{lname}`",
            parse_mode="Markdown",
            reply_markup=kb,
        )
        asyncio.create_task(auto_delete_allocation_message(context, chat_id, allocated_msg.message_id, [alloc_key]))

    elif data.startswith("refresh_2fa_"):
        secret = data.replace("refresh_2fa_", "")
        await query.answer("Refreshing 2FA code...")
        try:
            code = pyotp.TOTP(secret).now()
            remaining = 30 - (int(time.time()) % 30)
            await query.edit_message_text(
                f"🔐 *Generated 2FA Code*\n\n🔑 Code: `{code}`\n⏳ Valid for ~{remaining}s",
                parse_mode="Markdown",
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔄 Refresh Code", callback_data=f"refresh_2fa_{secret}", style=random_btn_style())]]),
            )
        except Exception:
            await query.edit_message_text("❌ Invalid 2FA secret key!")

    elif data.startswith("copy_otp_"):
        await query.answer(f"OTP Copied: {data.replace('copy_otp_', '')}", show_alert=True)


# --- Force-Join System ---

async def _resolve_active_force_join_targets(bot) -> list[dict]:
    if FORCE_JOIN_CHATS:
        return list(FORCE_JOIN_CHATS)
    targets: list[dict] = []
    if CHANNEL_CHAT_ID:
        url = CHANNEL_URL if (CHANNEL_URL and CHANNEL_URL != "https://t.me/") else ""
        if url:
            targets.append({"chat_id": CHANNEL_CHAT_ID, "url": url, "title": "Official OTP Channel"})
    return targets


async def get_missing_force_join_chats(bot, user_id: int) -> list[dict]:
    if ADMIN_ID != 0 and user_id == ADMIN_ID:
        return []
    missing = []
    for item in await _resolve_active_force_join_targets(bot):
        try:
            member = await bot.get_chat_member(chat_id=item["chat_id"], user_id=user_id)
            status = getattr(member, "status", "")
            if status not in FORCE_JOIN_ALLOWED_STATUSES and not (status == "restricted" and getattr(member, "is_member", False)):
                missing.append(item)
        except (BadRequest, Forbidden):
            missing.append(item)
    return missing


def build_force_join_keyboard(missing_chats: list[dict]) -> InlineKeyboardMarkup:
    rows = []
    for item in missing_chats:
        safe_u = _sanitize_button_url(item.get("url"))
        if safe_u:
            rows.append([InlineKeyboardButton(f"📢 Join {item['title']}", url=safe_u, style=random_btn_style())])
    rows.append([InlineKeyboardButton("✅ I Have Joined / Verify", callback_data="verify_force_join", style=random_btn_style())])
    return InlineKeyboardMarkup(rows)


async def enforce_force_join(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    chat = update.effective_chat
    user = update.effective_user
    if not chat or not user or chat.type != "private":
        return True
    missing = await get_missing_force_join_chats(context.bot, user.id)
    if not missing:
        return True
    prompt_text = "🔒 **Join Required Channels & Groups**\n\nTap below to join, then tap **✅ I Have Joined / Verify**."
    kb = build_force_join_keyboard(missing)
    if update.callback_query:
        await update.callback_query.answer("⚠️ Join required channels first!", show_alert=True)
        try:
            await update.callback_query.message.edit_text(prompt_text, parse_mode="Markdown", reply_markup=kb)
        except Exception:
            await context.bot.send_message(chat_id=chat.id, text=prompt_text, parse_mode="Markdown", reply_markup=kb)
    elif update.message:
        await update.message.reply_text(prompt_text, parse_mode="Markdown", reply_markup=kb)
    return False


async def verify_force_join_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    missing = await get_missing_force_join_chats(context.bot, query.from_user.id)
    if missing:
        await query.answer("❌ Still missing required channels!", show_alert=True)
        return
    await query.answer("✅ Verified!", show_alert=False)
    asyncio.create_task(asyncio.to_thread(db_add_user, query.from_user.id))
    try:
        await query.message.delete()
    except Exception:
        pass
    await context.bot.send_message(
        chat_id=query.message.chat_id,
        text=f"✅ **Verified!** Welcome, *{query.from_user.first_name or 'User'}*! Support: {SUPPORT_USERNAME}",
        parse_mode="Markdown",
        reply_markup=get_main_keyboard(),
    )


async def start_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    ud = context.user_data if isinstance(context.user_data, dict) else {}
    ud["waiting_for_range"] = None
    ud["waiting_for_broadcast"] = False
    ud["waiting_for_2fa"] = False
    asyncio.create_task(asyncio.to_thread(db_add_user, update.effective_user.id))
    if not await enforce_force_join(update, context):
        return
    await update.message.reply_text(
        f"👋 *ANU PREMIUM OTP BOT*\n\nWelcome, *{update.effective_user.first_name or 'User'}*! 👋\nSupport: {SUPPORT_USERNAME}",
        parse_mode="Markdown",
        reply_markup=get_main_keyboard(),
    )


async def handle_group_chat_tracking(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat = update.effective_chat
    if chat and chat.type in ("group", "supergroup"):
        asyncio.create_task(asyncio.to_thread(db_add_group, chat.id))


async def handle_text_messages(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.message
    if not msg or await handle_basha_upload_flow(update, context):
        return

    chat = update.effective_chat
    user_chat_id = chat.id
    ud = context.user_data if isinstance(context.user_data, dict) else {}

    if chat and chat.type in ("group", "supergroup"):
        asyncio.create_task(asyncio.to_thread(db_add_group, chat.id))
    else:
        asyncio.create_task(asyncio.to_thread(db_add_user, user_chat_id))
        if not await enforce_force_join(update, context):
            return

    if ud.get("waiting_for_broadcast"):
        ud["waiting_for_broadcast"] = False
        all_users = await asyncio.to_thread(db_get_all_users) or [user_chat_id]
        status_msg = await msg.reply_text(f"⏳ Broadcasting to {len(all_users)} users...")
        sem = asyncio.Semaphore(BROADCAST_CONCURRENCY)
        success = 0
        failed = 0

        async def _bcast_one(uid: int):
            nonlocal success, failed
            async with sem:
                ok = await _safe_send_broadcast_message(context.bot, uid, f"📢 ANNOUNCEMENT 📢\n\n{msg.text or ''}", parse_mode=None)
                if ok:
                    success += 1
                else:
                    failed += 1

        await asyncio.gather(*(_bcast_one(uid) for uid in all_users), return_exceptions=True)
        await status_msg.edit_text(f"✅ Done! Sent: `{success}`, Failed: `{failed}`", parse_mode="Markdown")
        return

    text = (msg.text or "").strip()

    if ud.get("waiting_for_2fa"):
        ud["waiting_for_2fa"] = False
        secret_key = text.replace(" ", "")
        try:
            code = pyotp.TOTP(secret_key).now()
            remaining = 30 - (int(time.time()) % 30)
            await msg.reply_text(
                f"🔐 *2FA Code:* `{code}` (⏳ ~{remaining}s)",
                parse_mode="Markdown",
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔄 Refresh Code", callback_data=f"refresh_2fa_{secret_key}", style=random_btn_style())]]),
            )
        except Exception:
            await msg.reply_text("❌ Invalid 2FA secret key!", reply_markup=get_main_keyboard())
        return

    if ud.get("waiting_for_range") == "slvirtual":
        ud["waiting_for_range"] = None
        parts_r = [p.strip() for p in text.split("|")]
        if len(parts_r) < 3:
            await msg.reply_text("⚠️ Use: `Service | Country | Range | Tag | CountryCode`", parse_mode="Markdown")
            return
        srv, cnt, rng = parts_r[0].upper(), parts_r[1], re.sub(r"\s+", "", parts_r[2])
        tag = parts_r[3] if len(parts_r) >= 4 else ""
        raw_cc = parts_r[4] if len(parts_r) >= 5 else ""
        c_name, flag = auto_detect_country_and_flag(cnt, rng)
        iso_cc = _normalize_slv_iso(raw_cc, c_name, rng)
        ok = await asyncio.to_thread(db_add_slv_range, srv, c_name, flag, rng, tag, iso_cc)
        invalidate_liveaccess_cache()
        if ok:
            await msg.reply_text(f"✅ Saved SL Virtual range `{flag} {c_name}` (`{rng}`).", parse_mode="Markdown", reply_markup=get_main_keyboard())
        else:
            detail = f": `{_slv_last_db_error}`" if _slv_last_db_error else "."
            await msg.reply_text(f"❌ Failed to save SL Virtual range{detail}", parse_mode="Markdown", reply_markup=get_main_keyboard())
        return

    if ud.get("waiting_for_range") == "basha":
        ud["waiting_for_range"] = None
        if text.count("|") != 2:
            await msg.reply_text("⚠️ Use: `Service | Country | Range`", parse_mode="Markdown")
            return
        service, country, range_val = [p.strip() for p in text.split("|")]
        c_name, flag = auto_detect_country_and_flag(country, range_val)
        ok = await asyncio.to_thread(db_add_managed_range, service, c_name, flag, range_val, "basha", "")
        invalidate_liveaccess_cache()
        await get_live_and_managed_ranges(force_refresh=True)
        await msg.reply_text(
            f"✅ Saved Basha range `{service} | {c_name} | {range_val}`" if ok else "❌ Failed to save range.",
            parse_mode="Markdown",
            reply_markup=get_main_keyboard(),
        )
        return

    if "Get Number" in text:
        all_ranges = await get_live_and_managed_ranges()
        if not all_ranges and supabase:
            await asyncio.to_thread(basha_sb_pull_all_numbers, True)
            all_ranges = await get_live_and_managed_ranges(force_refresh=True)
        services = sorted({r.get("display_service") or r["service"] for r in all_ranges})
        if not services:
            await msg.reply_text("⚠️ No active ranges available right now. Upload numbers in `/admin` → **Pool Upload (Basha/Core)**.", parse_mode="Markdown")
            return
        btns = [InlineKeyboardButton(srv, callback_data=f"get_srv_{srv}", style=random_btn_style()) for srv in services]
        kb = [btns[i:i + 2] for i in range(0, len(btns), 2)]
        await msg.reply_text("📱 *Select a Service:*", parse_mode="Markdown", reply_markup=InlineKeyboardMarkup(kb))
    elif "Active Engine" in text:
        await msg.reply_text("⚡ Basha delivery engine is online.", parse_mode="Markdown")
    elif "Live Feed" in text:
        await msg.reply_text("🌐 Live Basha feed monitor active.", parse_mode="Markdown")
    elif "Referrals" in text:
        bot_username = await get_cached_bot_username(context.bot)
        await msg.reply_text(f"🎁 **Referral Link:**\n`https://t.me/{bot_username}?start={user_chat_id}`", parse_mode="Markdown")
    elif "2FA Online" in text:
        ud["waiting_for_2fa"] = True
        await msg.reply_text("🔐 Send your 2FA Secret Key:", parse_mode="Markdown")
    elif "Support Hub" in text:
        await msg.reply_text(f"🎧 Support: {SUPPORT_USERNAME}", parse_mode="Markdown")


async def error_handler(update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
    if isinstance(context.error, Exception) and "Conflict" in str(context.error):
        logging.warning("Telegram getUpdates conflict detected.")
        return
    if isinstance(context.error, BadRequest) and "url" in str(context.error).lower():
        logging.warning(f"Invalid inline button URL skipped: {context.error}")
        return
    logging.error("Unhandled exception:", exc_info=context.error)


_cached_bot_username: str | None = None


async def get_cached_bot_username(bot) -> str:
    global _cached_bot_username
    if not _cached_bot_username:
        me = await bot.get_me()
        _cached_bot_username = (me.username or "").lstrip("@")
    return _cached_bot_username


async def _start_background_workers(application) -> None:
    await asyncio.sleep(1.0)
    await get_cached_bot_username(application.bot)
    application.create_task(dispatch_consumer_loop(application))
    application.create_task(global_basha_poller(application))
    application.create_task(global_core_poller(application))
    application.create_task(global_slv_poller(application))
    application.create_task(fake_sms_generator_loop(application))
    application.create_task(liveaccess_auto_refresh_loop())


async def post_init(application):
    asyncio.create_task(_start_background_workers(application))


async def post_shutdown(application) -> None:
    http_client = getattr(basha_client, "client", None)
    if http_client is not None:
        try:
            await http_client.aclose()
        except Exception as e:
            logging.warning(f"Error closing Basha HTTP client: {e}")
    slv_http = getattr(slv_client, "client", None)
    if slv_http is not None:
        try:
            await slv_http.aclose()
        except Exception as e:
            logging.warning(f"Error closing SLV HTTP client: {e}")
    core_http = getattr(core_client, "client", None)
    if core_http is not None:
        try:
            await core_http.aclose()
        except Exception as e:
            logging.warning(f"Error closing CORE HTTP client: {e}")


if __name__ == "__main__":
    keep_alive()
    app = (
        ApplicationBuilder()
        .token(TELEGRAM_BOT_TOKEN)
        .concurrent_updates(True)
        .post_init(post_init)
        .post_shutdown(post_shutdown)
        .build()
    )
    app.add_error_handler(error_handler)
    app.add_handler(CommandHandler("start", start_command))
    app.add_handler(CommandHandler("admin", cmd_admin))
    app.add_handler(CommandHandler("test_sms", cmd_test_sms))
    app.add_handler(CallbackQueryHandler(verify_force_join_callback, pattern="^verify_force_join$"))
    app.add_handler(CallbackQueryHandler(admin_callback_handler, pattern="^admin_"))
    app.add_handler(CallbackQueryHandler(user_provision_callback_handler, pattern="^(get_srv_|back_to_services|prov_|change_|refresh_2fa_|copy_otp_)"))
    app.add_handler(MessageHandler(filters.ChatType.GROUPS & filters.StatusUpdate.ALL, handle_group_chat_tracking))
    app.add_handler(MessageHandler(filters.ALL & ~filters.COMMAND, handle_text_messages))
    print("🤖 Bot running with optimized Basha-only integration...")
    app.run_polling(drop_pending_updates=True)
