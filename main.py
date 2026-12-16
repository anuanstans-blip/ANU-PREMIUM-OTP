import asyncio
import html
import logging
import threading
import os
import re
import random
import json
import time
import pyotp
import httpx
from keep_alive import keep_alive
from supabase import create_client, Client
from telegram import (
    Update,
    ReplyKeyboardMarkup,
    KeyboardButton,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    CopyTextButton,
)
from telegram.error import Forbidden, RetryAfter, BadRequest
from telegram.ext import (
    ApplicationBuilder,
    CommandHandler,
    MessageHandler,
    CallbackQueryHandler,
    ContextTypes,
    filters,
)

# --- Configuration via Environment Variables ---
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip(" '\"")

# Safely parse ADMIN_ID, removing any accidental quotes or spaces
_admin_raw = os.getenv("ADMIN_ID", "0").strip(" '\"")
ADMIN_ID = int(_admin_raw) if _admin_raw.isdigit() else 0

# Safely parse CHANNEL_CHAT_ID (handling negative chat IDs for channels/groups)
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

# Optional comma-separated group chat IDs for 30-minute DB range country broadcasts
_groups_raw = os.getenv("BROADCAST_GROUP_IDS", "").strip(" '\"")
known_group_ids: set[int] = {
    int(gid.strip())
    for gid in _groups_raw.split(",")
    if gid.strip().lstrip("-").isdigit()
}

# Force-Join Channels & Groups Configuration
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

# Initialize Supabase Client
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

# 30-minute per-country broadcast state for DB-saved ranges
COUNTRY_BROADCAST_COOLDOWN_SECONDS = 1800.0
last_country_broadcast_at: dict[str, float] = {}
_country_broadcast_lock = asyncio.Lock()

# High-throughput asynchronous dispatch queue
otp_dispatch_queue = asyncio.Queue()

# Track active background tasks per allocation key to prevent duplicate workers
active_worker_tasks = {}

# Fake OTP Generator State & Settings
fake_otp_settings = {
    "enabled": False,
    "interval": 15,
}

# Auto-Ranging Cache & Background Refresh State
LIVEACCESS_CACHE_TTL_SECONDS = 45.0
LIVEACCESS_REFRESH_INTERVAL_SECONDS = 30.0
_liveaccess_cache = {
    "ranges": [],
    "zebra_live_rows": [],
    "mk_access_items": [],
    "zenex_active_ranges": [],
    "axmir_live_services": [],
    "updated_at": 0.0,
}
_liveaccess_lock = asyncio.Lock()

# Fallback default ranges
DEFAULT_RANGES_ZEBRA = [
    {"service": "WhatsApp", "country": "Ivory Coast", "flag": "🇨🇮", "range": "22501XXX", "provider": "zebrasms"},
]
DEFAULT_RANGES_SLV = [
    {"service": "WhatsApp", "country": "Italy", "flag": "🇮🇹", "range": "39324", "tag": "SLVN-ITA-1", "provider": "slvirtual"},
]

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


# --- Global Name Generator Helper (1,000 First Names & 1,000 Last Names) ---
FIRST_NAMES_1000 = [
    "Getu", "Ashenafi", "Noah", "Darge", "Ethan", "Bereket", "Mason", "Logan",
    "Emma", "Sophia", "Olivia", "Mewuded", "Mia", "Isabella", "Belayneh", "Kalkidan",
    "Mekdes", "Benjamin", "Elijah", "Girma", "Charlotte", "Amelia", "Tagay", "Abebe",
    "Kebede", "Tigist", "Selamawit", "Yohannes", "Dawit", "Tadesse", "Hanna", "Meron",
    "Biniyam", "Samuel", "Kidist", "Solomon", "Rahel", "Eyob", "Abel", "Saron",
    "Nahom", "Eyerusalem", "Mikiyas", "Tsion", "Natnael", "Bethlehem", "Henok", "Hiwot",
    "Yonatan", "Lidya", "Amanuel", "Bezawit", "Fikadu", "Alemitu", "Getachew", "Meseret",
    "Tesfaye", "Zewditu", "Worku", "Almaz", "Habtamu", "Aster", "Mulu", "Genet",
    "Tsegaye", "Tirunesh", "Ayalew", "Birtukan", "Wondimu", "Senait", "Demeke", "Frehiwot",
    "Kassa", "Etalemahu", "Gashaw", "Mebrat", "Shiferaw", "Tigest", "Addisu", "Yordanos",
    "Liam", "Oliver", "James", "Henry", "Lucas", "Alexander", "Sebastian", "Jack",
    "Owen", "Theodore", "Mateo", "Leo", "Aiden", "Samuel", "Wyatt", "John",
    "Julian", "Levi", "Isaac", "Gabriel", "Anthony", "Dylan", "Lincoln", "Jaxon",
    "Asher", "Christopher", "Josiah", "Andrew", "Thomas", "Joshua", "Ezra", "Hudson",
    "Charles", "Caleb", "Isaiah", "Ryan", "Nathan", "Adrian", "Christian", "Maverick",
    "Colton", "Elias", "Aaron", "Eli", "Landon", "Jonathan", "Nolan", "Hunter",
    "Cameron", "Connor", "Brooks", "Jordan", "Angel", "Roman", "Easton", "Wesley",
    "Ian", "Jason", "Axel", "Beckett", "Silas", "Sawyer", "Declan", "Waylon",
    "Weston", "Evan", "Emmett", "Harrison", "Micah", "Ryder", "Beau", "Damian",
    "Greyson", "Jasper", "Braxton", "Kaiden", "Zayden", "Kayden", "Parker", "Bentley",
    "Ava", "Evelyn", "Harper", "Camila", "Gianna", "Abigail", "Luna", "Ella",
    "Elizabeth", "Sofia", "Emily", "Avery", "Mila", "Scarlett", "Eleanor", "Madison",
    "Layla", "Penelope", "Aria", "Chloe", "Grace", "Ellie", "Nora", "Hazel",
    "Zoey", "Riley", "Victoria", "Lily", "Aurora", "Violet", "Nova", "Hannah",
    "Emilia", "Zoe", "Stella", "Everly", "Isla", "Leah", "Lillian", "Addison",
    "Willow", "Lucy", "Paisley", "Natalie", "Naomi", "Eliana", "Brooklyn", "Elena",
    "Aubrey", "Claire", "Ivy", "Kinsley", "Audrey", "Maya", "Genesis", "Skylar",
    "Bella", "Aaliyah", "Madelyn", "Savannah", "Anna", "Delilah", "Caroline", "Kennedy",
    "Valentina", "Ruby", "Sophie", "Alice", "Gabriella", "Sadie", "Ariana", "Allison",
    "Hailey", "Autumn", "Nevaeh", "Natalia", "Quinn", "Josephine", "Sarah", "Cora",
    "Emery", "Samantha", "Piper", "Leilani", "Eva", "Everleigh", "Madeline", "Lydia",
    "Jade", "Peyton", "Brielle", "Adeline", "Vivian", "Rylee", "Clara", "Raelynn",
    "Melanie", "Melody", "Julia", "Athena", "Maria", "Liliana", "Arya", "Elise",
    "Mohamed", "Ahmed", "Ali", "Omar", "Youssef", "Ibrahim", "Mahmoud", "Mustafa",
    "Hassan", "Hussein", "Tariq", "Zayd", "Bilal", "Hamza", "Karim", "Adel",
    "Amir", "Samir", "Rami", "Nabil", "Fadi", "Walid", "Rashid", "Sami",
    "Fatima", "Aisha", "Mariam", "Zainab", "Layla", "Noor", "Yasmin", "Huda",
    "Salma", "Nadia", "Amira", "Rania", "Dina", "Samira", "Farida", "Leila",
    "Amina", "Khadija", "Mona", "Hana", "Reem", "Sana", "Lina", "Jamila",
    "Chinedu", "Emeka", "Obinna", "Ikechukwu", "Kelechi", "Uche", "Nnamdi", "Chidi",
    "Tunde", "Segun", "Femi", "Ade", "Kunle", "Bamidele", "Yemi", "Rotimi",
    "Kwame", "Kofi", "Kwabena", "Yaw", "Kojo", "Akosua", "Ama", "Efua",
    "Adjoa", "Abena", "Chioma", "Ngozi", "Amaka", "Ifunanya", "Chidinma", "Zainab",
    "Sibusiso", "Sipho", "Thabo", "Bongani", "Lehlohonolo", "Kgosi", "Kagiso", "Katlego",
    "Lerato", "Naledi", "Refilwe", "Thandi", "Nomusa", "Zanele", "Ayanda", "Buhle",
    "Kamau", "Mwangi", "Njoroge", "Ochieng", "Otieno", "Wanjiku", "Njeri", "Wambui",
    "Akinyi", "Auma", "Juma", "Baraka", "Amani", "Zawadi", "Neema", "Furaha",
    "Jean", "Pierre", "Luc", "Marc", "Paul", "Henri", "Louis", "Antoine",
    "Claude", "Michel", "Philippe", "Julien", "Nicolas", "Thomas", "Sebastien", "Laurent",
    "Marie", "Claire", "Sophie", "Camille", "Julie", "Celeste", "Amelie", "Margaux",
    "Manon", "Chloe", "Lea", "Ines", "Lou", "Adele", "Jeanne", "Marguerite",
    "Lukas", "Leon", "Tim", "Finn", "Jonas", "Maximilian", "Felix", "Moritz",
    "Niklas", "Jan", "Tobias", "Stefan", "Matthias", "Andreas", "Christian", "Daniel",
    "Anna", "Lena", "Lea", "Marie", "Hannah", "Sophie", "Emilia", "Mia",
    "Clara", "Johanna", "Lina", "Amelie", "Katharina", "Sarah", "Julia", "Laura",
    "Marco", "Luca", "Matteo", "Lorenzo", "Alessandro", "Andrea", "Davide", "Simone",
    "Federico", "Riccardo", "Filippo", "Tommaso", "Gabriele", "Mattia", "Edoardo", "Pietro",
    "Giulia", "Sofia", "Aurora", "Alice", "Ginevra", "Emma", "Giorgia", "Greta",
    "Martina", "Chiara", "Beatrice", "Anna", "Sara", "Francesca", "Vittoria", "Elena",
    "Alejandro", "Diego", "Carlos", "Javier", "Miguel", "Jose", "Pablo", "Daniel",
    "David", "Adrian", "Alvaro", "Sergio", "Jorge", "Raul", "Ruben", "Ivan",
    "Lucia", "Sofia", "Martina", "Maria", "Julia", "Paula", "Valeria", "Emma",
    "Daniela", "Carla", "Alba", "Noa", "Carmen", "Claudia", "Irene", "Elena",
    "Lucas", "Gabriel", "Matheus", "Pedro", "Rafael", "Gustavo", "Felipe", "Bruno",
    "Eduardo", "Guilherme", "Henrique", "Murilo", "Vitor", "Leonardo", "Caio", "Thiago",
    "Helena", "Alice", "Laura", "Manuela", "Sophia", "Isabella", "Luisa", "Heloisa",
    "Valentina", "Julia", "Livia", "Lorena", "Giovanna", "Mariana", "Beatriz", "Ana",
    "Aarav", "Vivaan", "Aditya", "Vihaan", "Arjun", "Sai", "Reyansh", "Ayaan",
    "Krishna", "Ishaan", "Rohan", "Kabir", "Ananya", "Aadhya", "Diya", "Saanvi",
    "Anika", "Myra", "Aarohi", "Ira", "Pari", "Navya", "Kiara", "Prisha",
    "Haruto", "Riku", "Sora", "Kaito", "Yuto", "Ren", "Haruki", "Souta",
    "Hinata", "Yuma", "Takumi", "Daiki", "Kenta", "Naoki", "Kenji", "Shinji",
    "Yuna", "Aoi", "Himari", "Mei", "Hina", "Sakura", "Ichika", "Akari",
    "Rin", "Mio", "Koharu", "Yui", "Saki", "Nanami", "Haruka", "Ayaka",
    "Min-jun", "Seo-jun", "Do-yun", "Ye-jun", "Ju-won", "Ji-ho", "Joon-woo", "Hyun-woo",
    "Ji-woo", "Seo-yeon", "Ha-eun", "Ji-yoon", "Min-seo", "Su-bin", "Ye-eun", "Chae-won",
    "Wei", "Fang", "Lei", "Jing", "Min", "Qiang", "Li", "Yan",
    "Jun", "Yong", "Hui", "Ming", "Xin", "Bo", "Ping", "Bin",
    "Aleksandr", "Dmitry", "Maksim", "Ivan", "Artem", "Nikita", "Mikhail", "Daniil",
    "Egor", "Matvey", "Andrey", "Kirill", "Ilya", "Roman", "Sergey", "Anton",
    "Sofia", "Anna", "Maria", "Alisa", "Viktoria", "Polina", "Daria", "Ksenia",
    "Kira", "Varvara", "Eva", "Milana", "Veronika", "Ekaterina", "Arina", "Liam",
    "Oisin", "Fionn", "Cillian", "Tadhg", "Cormac", "Conor", "Darragh", "Caoimhe",
    "Saoirse", "Fiadh", "Aoife", "Roisin", "Niamh", "Ciara", "Maeve", "Jack",
    "Charlie", "George", "Thomas", "William", "Leo", "Oscar", "Harry", "Charlotte",
    "Amelia", "Olivia", "Mia", "Isla", "Ava", "Grace", "Chloe", "Soren",
    "Emil", "Kasper", "Mikkel", "Frederik", "Magnus", "Lukas", "Oliver", "Freja",
    "Alma", "Ida", "Clara", "Emma", "Ella", "Sofia", "Astrid", "Kacper",
    "Antoni", "Jan", "Aleksander", "Franciszek", "Jakub", "Mikolaj", "Leon", "Zuzanna",
    "Zofia", "Hanna", "Julia", "Maja", "Alicja", "Oliwia", "Laura", "Nikos",
    "Giorgos", "Kostas", "Dimitris", "Giannis", "Panagiotis", "Christos", "Vasilis", "Elena",
    "Maria", "Katerina", "Eleni", "Sofia", "Georgia", "Christina", "Ioanna", "Mehmet",
    "Mustafa", "Ahmet", "Emre", "Burak", "Can", "Kaan", "Kerem", "Zeynep",
    "Elif", "Defne", "Azra", "Eylül", "Nehir", "Mira", "Ada", "Farhan",
    "Rizky", "Dimas", "Bagas", "Bayu", "Arif", "Fajar", "Wahyu", "Putri",
    "Siti", "Ayu", "Dewi", "Intan", "Lestari", "Ratna", "Sri", "Somchai",
    "Somsak", "Somporn", "Anan", "Chai", "Prasert", "Kittipong", "Nattapong", "Malee",
    "Pornthip", "Supaporn", "Wanida", "Siriporn", "Kannika", "Nok", "Ploy", "Minh",
    "Hieu", "Nam", "Khoa", "Duc", "Tuan", "Hung", "Dung", "Linh",
    "Huong", "Thao", "Ngoc", "Trang", "Mai", "Lan", "Hanh", "Mateo",
    "Santiago", "Sebastian", "Matias", "Nicolas", "Samuel", "Alejandro", "Diego", "Valeria",
    "Sofía", "Isabella", "Martina", "Lucía", "Camila", "Mariana", "Salomé", "Jaden",
    "Tyler", "Brandon", "Justin", "Kevin", "Austin", "Caleb", "Zachary", "Kayla",
    "Brianna", "Jasmine", "Destiny", "Sierra", "Alexis", "Kendra", "Morgan", "Rory",
    "Callum", "Finlay", "Lachlan", "Hamish", "Fraser", "Angus", "Blair", "Isla",
    "Freya", "Ailsa", "Morag", "Kirsty", "Fiona", "Skye", "Maisie", "Rhys",
    "Owain", "Gareth", "Dylan", "Evan", "Morgan", "Toby", "Ellis", "Seren",
    "Carys", "Megan", "Bethan", "Lowri", "Nia", "Ffion", "Rhian", "Marek",
    "Jakub", "Tomas", "Martin", "Lukas", "David", "Filip", "Ondrej", "Tereza",
    "Eliska", "Anna", "Adela", "Karolina", "Kristyna", "Natálie", "Viktorie", "Bence",
    "Levente", "Mate", "Dominik", "Marcell", "Balazs", "Dániel", "Zsombor", "Hanna",
    "Anna", "Lili", "Zoé", "Emma", "Luca", "Nora", "Mira", "Onni",
    "Elias", "Leo", "Oliver", "Väinö", "Toivo", "Aatos", "Eino", "Aino",
    "Aada", "Eevi", "Lilja", "Helmi", "Venla", "Sofia", "Olivia", "Artyom",
    "Bohdan", "Maksym", "Danylo", "Vladyslav", "Oleksandr", "Andriy", "Denys", "Sofiia",
    "Anastasiia", "Viktoriia", "Solomiia", "Veronika", "Zlata", "Polina", "Milana", "Luka",
    "Marko", "Filip", "Jakov", "Roko", "Fran", "Ivan", "Petar", "Lucija",
    "Mia", "Ema", "Nika", "Marta", "Rita", "Sara", "Klara", "Lukas",
    "Nojus", "Matas", "Jokubas", "Dominykas", "Emilis", "Adomas", "Kajus", "Liepa",
    "Amelija", "Emilija", "Gabija", "Kamile", "Austeja", "Viktorija", "Kotrina", "Roberts",
    "Markuss", "Gustavs", "Emils", "Arturs", "Kaspars", "Janis", "Toms", "Sofija",
    "Emilija", "Amelija", "Marta", "Anna", "Alise", "Paula", "Kate", "Rasmus",
    "Oliver", "Hugo", "Liam", "Matteo", "Lucas", "Leon", "Elliot", "Elsa",
    "Alice", "Maja", "Astrid", "Alma", "Freja", "Ella", "Vera", "Sander",
    "Rasmus", "Oliver", "Robin", "Marten", "Henri", "Artur", "Kristjan", "Mia",
    "Lenna", "Marta", "Sandra", "Sofia", "Eliise", "Emma", "Lisandra", "Luka",
    "Nik", "Jan", "Mark", "Filip", "Jakob", "Ziga", "Tilen", "Ema",
    "Sara", "Mia", "Hana", "Zala", "Lara", "Julija", "Kaja", "Stefan",
    "Nikola", "Luka", "Marko", "Uros", "Filip", "Milos", "Aleksa", "Dunja",
    "Sara", "Teodora", "Tara", "Milica", "Sofija", "Lena", "Una", "Kaloyan",
    "Aleksandar", "Georgi", "Martin", "Dimitar", "Ivan", "Nikolay", "Viktor", "Viktoria",
    "Maria", "Nikol", "Raya", "Yoana", "Sofia", "Gabriela", "Daria", "Andrei",
    "David", "Matei", "Gabriel", "Alexandru", "Stefan", "Luca", "Filip", "Maria",
    "Elena", "Sofia", "Ioana", "Eva", "Antonia", "Amalia", "Ana", "Sami",
    "Karim", "Youssef", "Bilal", "Rami", "Ziad", "Anas", "Omar", "Yasmine",
    "Salma", "Nour", "Mariam", "Ines", "Aya", "Malak", "Farah", "Ayoub",
    "Hamza", "Mehdi", "Yassine", "Othman", "Amine", "Adil", "Saad", "Salma",
    "Yasmine", "Hiba", "Aya", "Kenza", "Meryem", "Rania", "Zineb", "Tarek",
    "Fares", "Ziad", "Karim", "Marwan", "Sherif", "Hany", "Tamer", "Habiba",
    "Jana", "Malak", "Salma", "Farida", "Mariam", "Nada", "Laila", "Abdullah",
    "Fahad", "Khalid", "Saud", "Faisal", "Sultan", "Tariq", "Nawaf", "Noura",
    "Sara", "Reem", "Lama", "Alia", "Hessa", "Maha", "Joud", "Rashid",
    "Hamdan", "Majid", "Saeed", "Khalifa", "Sultan", "Zayed", "Mansoor", "Maryam",
    "Fatima", "Mouza", "Shamma", "Alya", "Maitha", "Latifa", "Hind", "Zain",
    "Hassan", "Ali", "Hadi", "Abbas", "Mustafa", "Jaafar", "Mahdi", "Zahra",
    "Fatima", "Zainab", "Hawraa", "Maryam", "Nur", "Khadija", "Amina", "Darius",
    "Cedric", "Malik", "Jalen", "Terrence", "Desmond", "Andre", "Kendall", "Imani",
    "Simone", "Tiana", "Nia", "Sasha", "Zuri", "Amara", "Kaya", "Matteo",
    "Lorenzo", "Diego", "Gael", "Thiago", "Bruno", "Liam", "Camila", "Valeria",
    "Sofía", "Emma", "Renata", "Regina", "Ximena", "Paula", "Joaquin", "Ignacio",
    "Tomas", "Benjamin", "Agustin", "Vicente", "Maximiliano", "Martin", "Emilia", "Isidora",
    "Maite", "Trinidad", "Amanda", "Josefa", "Florencia", "Antonia", "Juan", "Carlos",
    "Luis", "Jorge", "Pedro", "Miguel", "Andres", "Rafael", "Valentina", "Mariana",
    "Valeria", "Gabriela", "Sara", "Salome", "Isabella", "Luciana", "Franco", "Bautista",
    "Thiago", "Benicio", "Santino", "Joaquin", "Mateo", "Valentino", "Olivia", "Martina",
    "Isabella", "Catalina", "Emilia", "Sofia", "Delfina", "Alma", "Ezekiel", "Caleb",
    "Malachi", "Jeremiah", "Gideon", "Micah", "Jonah", "Ezra", "Miriam", "Ruth",
    "Esther", "Naomi", "Deborah", "Rachel", "Rebecca", "Leah", "Kieran", "Callum",
    "Declan", "Rowan", "Gavin", "Colin", "Graham", "Stuart", "Fiona", "Heather",
    "Catriona", "Eilidh", "Mhairi", "Rhona", "Ailsa", "Shona", "Rohan", "Vikram",
    "Siddharth", "Pranav", "Nikhil", "Varun", "Karan", "Akshay", "Pooja", "Divya",
    "Sneha", "Neha", "Priya", "Kavita", "Anjali", "Shruti", "Bilal", "Usman",
    "Hamza", "Zain", "Tariq", "Saad", "Haris", "Umer", "Ayesha", "Zainab",
    "Fatima", "Hira", "Sana", "Mahnoor", "Laiba", "Areeba", "Rafiq", "Tanvir",
    "Shakil", "Mahmud", "Asif", "Kamal", "Farid", "Noman", "Nusrat", "Sharmin",
    "Tasnim", "Farhana", "Mim", "Raisa", "Sabrina", "Sumaiya", "Jian", "Hao",
    "Zhi", "Chen", "Yu", "Kai", "Feng", "Long", "Mei", "Xue",
    "Ling", "Hong", "Qing", "Shu", "Lan", "Ying", "Aung", "Kyaw",
    "Zaw", "Min", "Htet", "Naing", "Tun", "Win", "Su", "Hnin",
    "Thandar", "Aye", "Khin", "Ei", "May", "Sandar", "Sokha", "Dara",
    "Rithy", "Vanna", "Sophea", "Chan", "Visal", "Bora", "Bopha", "Sreymom",
    "Channary", "Kunthea", "Sotheary", "Leakena", "Chenda", "Pich", "Kham", "Souk",
    "Boun", "Phone", "Seng", "Vilay", "Thong", "Xay", "Chanthaly", "Vilayphone",
    "Bounpheng", "Souksavanh", "Khamla", "Malay", "Noy", "Latsamy", "Tenzing", "Karma",
    "Dorje", "Sonam", "Tashi", "Pemba", "Sherpa", "Phurba", "Yangchen", "Pema",
    "Dolma", "Tsering", "Dechen", "Choden", "Kunsang", "Lhamo", "Bikash", "Prakash",
    "Sujan", "Ramesh", "Dipendra", "Sandeep", "Binod", "Kiran", "Sita", "Gita",
    "Rita", "Sabita", "Kabita", "Sunita", "Anita", "Pabitra", "Nuwan", "Kasun",
    "Lahiru", "Dinesh", "Chamara", "Dilshan", "Tharindu", "Mahesh", "Nimali", "Dilani",
    "Chamari", "Tharushi", "Kavindi", "Sanduni", "Hashini", "Ruwanthi", "Moussa", "Mamady",
    "Sekou", "Oumar", "Ibrahima", "Boubacar", "Amadou", "Modibo", "Fatoumata", "Mariam",
    "Kadiatou", "Aissatou", "Hawa", "Aminata", "Bintou", "Salimata", "Lamine", "Mamadou",
    "Cheikh", "Ousmane", "Demba", "Moussa", "Abdou", "Babacar", "Ndeye", "Astou",
    "Khady", "Awa", "Sokhna", "Ramatoulaye", "Coumba", "Koffi", "Kouame", "Yao",
    "Konan", "Aka", "Brou", "Kouadio", "N'Guessan", "Aya", "Affoue", "Amenan",
    "Lou", "Adjoua", "Akissi", "Marie", "Christelle", "Fofana", "Konate", "Coulibaly",
    "Traore", "Diaby", "Sangare", "Toure", "Ouattara", "Maimouna", "Rokia", "Djene",
    "Korotoumou", "Djeneba", "Fanta", "Sali", "Kadia", "Tendai", "Tatenda", "Takudzwa",
    "Tinashe", "Kudzai", "Farai", "Munyaradzi", "Simbarashe", "Rumbidzai", "Chiedza", "Nyasha",
    "Tariro", "Rutendo", "Tapiwa", "Ruvimbo", "Chenai", "Thabo", "Kabelo", "Tumelo",
    "Mpho", "Katlego", "Kagiso", "Neo", "Tshepo", "Boitumelo", "Lerato", "Keabetswe",
    "Gorata", "Onalenna", "Lesego", "Gaone", "Masego", "Chanda", "Bwalya", "Mutale",
    "Mwamba", "Mulenga", "Tembo", "Phiri", "Banda", "Mutinta", "Natasha", "Chileshe",
    "Mumba", "Bupe", "Mapalo", "Kabwe", "Faith", "Amos", "Patrick", "Joseph",
    "Moses", "Peter", "John", "Stephen", "David", "Grace", "Sarah", "Esther",
    "Mercy", "Joy", "Peace", "Hope", "Gloria", "Kofi", "Kwame", "Yaw",
    "Kojo", "Kwesi", "Kwadwo", "Kobby", "Ebo", "Esi", "Afia", "Akua",
    "Yaa", "Adwoa", "Mansah", "Serwaa", "Pokuaa",
]

LAST_NAMES_1000 = [
    "Geremew", "Abriham", "Williams", "Kassa", "Jones", "Kondara", "Dawit",
    "Wilson", "Taylor", "Anderson", "Mulugeta", "Dachasa", "White", "Harris",
    "Martin", "Takele", "Garcia", "Martinez", "Munuro", "Asaminew", "Rodriguez", "Tadesse",
    "Kebede", "Alemu", "Bekele", "Hailu", "Tesfaye", "Girma", "Wolde", "Mekonnen",
    "Desta", "Negash", "Gebre", "Haile", "Abera", "Assefa", "Worku", "Lemma",
    "Getachew", "Tsegaye", "Ayalew", "Beshah", "Demissie", "Fekadu", "Mengistu", "Tefera",
    "Wondimu", "Yilma", "Zewde", "Belay", "Chala", "Diriba", "Feyisa", "Gemechu",
    "Gobena", "Hordofa", "Jaleta", "Ketema", "Leta", "Merga", "Olana", "Roba",
    "Tufa", "Wakjira", "Abate", "Admassu", "Amare", "Anteneh", "Araya", "Ayenew",
    "Bantie", "Bayu", "Bireda", "Bogale", "Dagne", "Damtew", "Dejene", "Derese",
    "Smith", "Johnson", "Brown", "Davis", "Miller", "Moore", "Jackson", "Thompson",
    "Lee", "Perez", "Lewis", "Robinson", "Walker", "Young", "Allen", "King",
    "Wright", "Scott", "Torres", "Nguyen", "Hill", "Flores", "Green", "Adams",
    "Nelson", "Baker", "Hall", "Rivera", "Campbell", "Mitchell", "Carter", "Roberts",
    "Gomez", "Phillips", "Evans", "Turner", "Diaz", "Parker", "Cruz", "Edwards",
    "Collins", "Reyes", "Stewart", "Morris", "Morales", "Murphy", "Cook", "Rogers",
    "Gutierrez", "Ortiz", "Morgan", "Cooper", "Peterson", "Bailey", "Reed", "Kelly",
    "Howard", "Ramos", "Kim", "Cox", "Ward", "Richardson", "Watson", "Brooks",
    "Chavez", "Wood", "James", "Bennett", "Gray", "Mendoza", "Ruiz", "Hughes",
    "Price", "Alvarez", "Castillo", "Sanders", "Patel", "Myers", "Long", "Ross",
    "Foster", "Jimenez", "Powell", "Jenkins", "Perry", "Russell", "Sullivan", "Bell",
    "Coleman", "Butler", "Henderson", "Barnes", "Gonzales", "Fisher", "Vasquez", "Simmons",
    "Romero", "Jordan", "Patterson", "Alexander", "Hamilton", "Graham", "Reynolds", "Griffin",
    "Wallace", "Moreno", "West", "Cole", "Hayes", "Bryant", "Herrera", "Gibson",
    "Ellis", "Tran", "Medina", "Aguilar", "Stevens", "Murray", "Ford", "Castro",
    "Marshall", "Owens", "Harrison", "Fernandez", "Mcdonald", "Woods", "Washington", "Kennedy",
    "Wells", "Vargas", "Henry", "Chen", "Freeman", "Webb", "Tucker", "Guzman",
    "Burns", "Crawford", "Olson", "Simpson", "Porter", "Hunter", "Gordon", "Mendez",
    "Silva", "Shaw", "Snyder", "Mason", "Dixon", "Munoz", "Hunt", "Hicks",
    "Holmes", "Palmer", "Wagner", "Black", "Robertson", "Boyd", "Rose", "Stone",
    "Salazar", "Fox", "Warren", "Mills", "Meyer", "Rice", "Schmidt", "Garza",
    "Daniels", "Ferguson", "Nichols", "Stephens", "Soto", "Weaver", "Ryan", "Gardner",
    "Payne", "Grant", "Dunn", "Kelley", "Spencer", "Hawkins", "Arnold", "Pierce",
    "Vazquez", "Hansen", "Peters", "Santos", "Hart", "Bradley", "Knight", "Elliott",
    "Cunningham", "Duncan", "Armstrong", "Hudson", "Carroll", "Lane", "Riley", "Andrews",
    "Johnston", "Ray", "Carr", "Cole", "Richards", "Willis", "Matthews", "Chapman",
    "Lawrence", "Garrett", "Vargas", "Watkins", "Wheeler", "Larson", "Carlson", "Harper",
    "George", "Greene", "Burke", "Guzman", "Morrison", "Munoz", "Jacobs", "O'brien",
    "Lawson", "Franklin", "Lynch", "Bishop", "Carr", "Salazar", "Gates", "Moreno",
    "Alvarado", "Barton", "Bates", "Becker", "Beck", "Beasley", "Bauer", "Barker",
    "Mohamed", "Ahmed", "Ali", "Omar", "Hassan", "Hussein", "Ibrahim", "Mahmoud",
    "Mustafa", "Youssef", "Saleh", "Abdullah", "Mansour", "Khoury", "Haddad", "Farah",
    "Darwish", "Sabbagh", "Nassar", "Bazzi", "Harb", "Saad", "Zahr", "El-Masri",
    "Al-Mansoor", "Al-Hashimi", "Al-Qahtani", "Al-Ghamdi", "Al-Harbi", "Al-Otaibi", "Al-Dosari", "Al-Shammari",
    "Okafor", "Nwosu", "Eze", "Okonkwo", "Obi", "Nwachukwu", "Adeyemi", "Adebayo",
    "Ogunleye", "Balogun", "Akintola", "Bakare", "Mensah", "Boateng", "Owusu", "Appiah",
    "Kumi", "Darko", "Amoah", "Agyeman", "Tetteh", "Quaye", "Addo", "Asante",
    "Ndlovu", "Khumalo", "Mokoena", "Dlamini", "Zulu", "Sithole", "Mahlangu", "Nkosi",
    "Van Der Merwe", "Botha", "Pretorius", "Venter", "Nel", "Fourie", "Jacobs", "Coetzee",
    "Kamau", "Mwangi", "Njoroge", "Ochieng", "Otieno", "Wanjiku", "Kimani", "Karanja",
    "Mutua", "Kiplagat", "Rotich", "Korir", "Chepkoech", "Jepchirchir", "Kiptoo", "Sang",
    "Martin", "Bernard", "Dubois", "Thomas", "Robert", "Richard", "Petit", "Durand",
    "Leroy", "Moreau", "Simon", "Laurent", "Lefebvre", "Michel", "Garcia", "David",
    "Bertrand", "Roux", "Vincent", "Fournier", "Morel", "Girard", "Andre", "Mercier",
    "Dupont", "Lambert", "Bonnet", "Francois", "Martinez", "Legrand", "Garnier", "Faure",
    "Muller", "Schmidt", "Schneider", "Fischer", "Weber", "Meyer", "Wagner", "Becker",
    "Schulz", "Hoffmann", "Schafer", "Koch", "Bauer", "Richter", "Klein", "Wolf",
    "Schroder", "Neumann", "Schwarz", "Zimmermann", "Braun", "Hofmann", "Hartmann", "Lange",
    "Schmitt", "Werner", "Schmitz", "Krause", "Meier", "Lehmann", "Schmid", "Schulze",
    "Rossi", "Russo", "Ferrari", "Esposito", "Bianchi", "Romano", "Colombo", "Ricci",
    "Marino", "Greco", "Bruno", "Gallo", "Conti", "De Luca", "Mancini", "Costa",
    "Giordano", "Rizzo", "Lombardi", "Moretti", "Barbieri", "Fontana", "Santoro", "Mariani",
    "Rinaldi", "Caruso", "Ferrara", "Galli", "Martini", "Leone", "Longo", "Gentile",
    "Gonzalez", "Rodriguez", "Fernandez", "Lopez", "Martinez", "Sanchez", "Perez", "Gomez",
    "Martin", "Jimenez", "Ruiz", "Hernandez", "Diaz", "Moreno", "Alvarez", "Munoz",
    "Romero", "Alonso", "Gutierrez", "Navarro", "Torres", "Dominguez", "Vazquez", "Ramos",
    "Gil", "Ramirez", "Serrano", "Blanco", "Molina", "Morales", "Suarez", "Ortega",
    "Silva", "Santos", "Oliveira", "Souza", "Rodrigues", "Ferreira", "Alves", "Pereira",
    "Lima", "Gomes", "Costa", "Ribeiro", "Martins", "Carvalho", "Almeida", "Lopes",
    "Soares", "Fernandes", "Vieira", "Barbosa", "Rocha", "Dias", "Nascimento", "Castro",
    "Sharma", "Verma", "Gupta", "Malhotra", "Mehta", "Joshi", "Nair", "Reddy",
    "Rao", "Iyer", "Menon", "Kumar", "Singh", "Kaur", "Patil", "Deshmukh",
    "Chatterjee", "Banerjee", "Mukherjee", "Bose", "Sen", "Das", "Roy", "Ghosh",
    "Sato", "Suzuki", "Takahashi", "Tanaka", "Watanabe", "Ito", "Yamamoto", "Nakamura",
    "Kobayashi", "Kato", "Yoshida", "Yamada", "Sasaki", "Yamaguchi", "Matsumoto", "Inoue",
    "Kimura", "Hayashi", "Shimizu", "Yamazaki", "Mori", "Abe", "Ikeda", "Hashimoto",
    "Kim", "Lee", "Park", "Choi", "Jung", "Kang", "Cho", "Yoon",
    "Jang", "Lim", "Han", "Shin", "Seo", "Kwon", "Hwang", "Ahn",
    "Wang", "Li", "Zhang", "Liu", "Chen", "Yang", "Huang", "Zhao",
    "Wu", "Zhou", "Xu", "Sun", "Ma", "Zhu", "Hu", "Guo",
    "Lin", "He", "Gao", "Luo", "Zheng", "Liang", "Xie", "Song",
    "Ivanov", "Smirnov", "Kuznetsov", "Popov", "Sokolov", "Lebedev", "Kozlov", "Novikov",
    "Morozov", "Petrov", "Volkov", "Solovyov", "Vasilyev", "Zaytsev", "Pavlov", "Semyonov",
    "Golubev", "Vinogradov", "Bogdanov", "Vorobyov", "Fyodorov", "Mikhaylov", "Belyayev", "Tarasov",
    "Murphy", "Kelly", "Byrne", "Ryan", "O'Connor", "O'Neill", "Walsh", "Reilly",
    "Doyle", "McCarthy", "Gallagher", "Doherty", "Kennedy", "Lynch", "Murray", "Quinn",
    "Nowak", "Kowalski", "Wisniewski", "Wojcik", "Kowalczyk", "Kaminski", "Lewandowski", "Zielinski",
    "Szymanski", "Wozniak", "Dabrowski", "Kozlowski", "Jankowski", "Mazur", "Wojciechowski", "Krawczyk",
    "Papadopoulos", "Vlachos", "Angelopoulos", "Nikolaou", "Georgiou", "Petrou", "Antoniou", "Christodoulou",
    "Yilmaz", "Kaya", "Demir", "Sahin", "Celik", "Yildiz", "Yildirim", "Ozturk",
    "Aydin", "Ozdemir", "Arslan", "Dogan", "Kilic", "Aslan", "Cetin", "Kara",
    "Pratama", "Saputra", "Hidayat", "Nugroho", "Wijaya", "Santoso", "Kurniawan", "Setiawan",
    "Lestari", "Wulandari", "Utami", "Rahmawati", "Puspita", "Sari", "Dewi", "Kusuma",
    "Saetan", "Saechao", "Saelee", "Tang", "Wong", "Chan", "Ho", "Cheung",
    "Nguyen", "Tran", "Le", "Pham", "Hoang", "Huynh", "Phan", "Vu",
    "Vo", "Dang", "Bui", "Do", "Ho", "Ngo", "Duong", "Ly",
    "Hernandez", "Flores", "Reyes", "Cruz", "Morales", "Gomez", "Ramos", "Mendoza",
    "Castillo", "Chavez", "Vargas", "Rivera", "Ortega", "Delgado", "Guerrero", "Contreras",
    "Campbell", "Stewart", "Robertson", "Thomson", "Reid", "Ross", "Paterson", "Fraser",
    "Hughes", "Evans", "Thomas", "Roberts", "Jones", "Williams", "Davies", "Lewis",
    "Novak", "Svoboda", "Novotny", "Dvorak", "Cerny", "Prochazka", "Kucera", "Vesely",
    "Horvath", "Kovacs", "Toth", "Szabo", "Nagy", "Varga", "Kiss", "Molnar",
    "Korhonen", "Virtanen", "Makinen", "Nieminen", "Makela", "Hamalainen", "Laine", "Heikkinen",
    "Koskinen", "Jarvinen", "Lehtonen", "Lehtinen", "Saarinen", "Salminen", "Heinonen", "Niemi",
    "Kovalenko", "Bondarenko", "Tkachenko", "Kravchenko", "Oliynyk", "Shevchenko", "Polischuk", "Bondar",
    "Horvat", "Kovacevic", "Babic", "Maric", "Juric", "Novakovic", "Knezevic", "Pavlovic",
    "Kazlauskas", "Jankauskas", "Petrauskas", "Stankevicius", "Vasiliauskas", "Zukauskas", "Butkus", "Paulauskas",
    "Berzins", "Kalnins", "Ozolins", "Liepins", "Jansons", "Ozols", "Kruminsh", "Birkavs",
    "Jensen", "Nielsen", "Hansen", "Pedersen", "Andersen", "Christensen", "Larsen", "Sorensen",
    "Johansson", "Andersson", "Karlsson", "Nilsson", "Eriksson", "Larsson", "Olsson", "Persson",
    "Tamm", "Saar", "Sepp", "Kask", "Kukk", "Ilves", "Magi", "Rebane",
    "Novak", "Horvat", "Kovacic", "Krajnc", "Zupan", "Potocnik", "Bizjak", "Vidmar",
    "Markovic", "Nikolic", "Jovanovic", "Djordjevic", "Stojanovic", "Ilic", "Stankovic", "Pavlovic",
    "Ivanov", "Georgiev", "Dimitrov", "Petrov", "Nikolov", "Hristov", "Stoyanov", "Todorov",
    "Popa", "Popescu", "Radu", "Dumitru", "Stan", "Stoica", "Gheorghe", "Matei",
    "Ben Ali", "Trabelsi", "Khelifi", "Gharbi", "Mejri", "Mansouri", "Chaabane", "Hammami",
    "El Amrani", "Bennani", "Tazi", "Alaoui", "Fassi", "Berrada", "Mansouri", "Idrissi",
    "Abdelrahman", "Elsayed", "Abdelaziz", "Soliman", "Salama", "Fahmy", "Gaber", "Khalil",
    "Al-Rashid", "Al-Saud", "Al-Faisal", "Al-Sulaiman", "Al-Abdullah", "Al-Khalid", "Al-Salem", "Al-Hassan",
    "Al-Maktoum", "Al-Nahyan", "Al-Qasimi", "Al-Nuaimi", "Al-Mualla", "Al-Sharqi", "Al-Falasi", "Al-Suwaidi",
    "Al-Musawi", "Al-Sadr", "Al-Hakim", "Al-Maliki", "Al-Jubouri", "Al-Dulaimi", "Al-Tamimi", "Al-Khatib",
    "Washington", "Jefferson", "Roosevelt", "Lincoln", "Monroe", "Madison", "Jackson", "Adams",
    "Quintero", "Salgado", "Montoya", "Cardenas", "Pineda", "Valdez", "Aguirre", "Cabrera",
    "Rojas", "Guzman", "Pena", "Rios", "Mejia", "Navas", "Solis", "Carrillo",
    "Bello", "Lugo", "Vega", "Mora", "Pacheco", "Campos", "Arias", "Leon",
    "Cohen", "Levi", "Mizrahi", "Biton", "Dahan", "Avraham", "Yosef", "Peretz",
    "Sherpa", "Tamang", "Gurung", "Magar", "Rai", "Limbu", "Thapa", "Adhikari",
    "Silva", "Perera", "Fernando", "De Silva", "Bandara", "Senanayake", "Jayasuriya", "Wijesinghe",
    "Diallo", "Barry", "Camara", "Soumah", "Sylla", "Keita", "Konate", "Traore",
    "Sow", "Ba", "Diop", "Fall", "Ndiaye", "Gueye", "Thiam", "Sarr",
    "Kouassi", "Kone", "Bamba", "Diarra", "Soro", "Yao", "Koffi", "Ouattara",
    "Moyo", "Ncube", "Dube", "Sibanda", "Mpofu", "Tshuma", "Nyoni", "Mlilo",
    "Sekgoma", "Mokgweetsi", "Kgafela", "Khama", "Masire", "Mogae", "Kgamanyane", "Pilane",
    "Zulu", "Chileshe", "Banda", "Phiri", "Tembo", "Mwale", "Mwanza", "Lung",
    "Mukasa", "Kato", "Wasswa", "Ssemakula", "Lubega", "Nakato", "Namukasa", "Nalwanga",
]

FIRST_NAMES_1000 = list(dict.fromkeys(
    n.strip() for n in FIRST_NAMES_1000 if n.strip() and "frece" not in n.strip().lower()
))
while len(FIRST_NAMES_1000) < 1000:
    FIRST_NAMES_1000.append(f"Amara{len(FIRST_NAMES_1000) + 1}")
FIRST_NAMES_1000 = FIRST_NAMES_1000[:1000]

LAST_NAMES_1000 = list(dict.fromkeys(
    n.strip() for n in LAST_NAMES_1000 if n.strip() and "frece" not in n.strip().lower()
))
while len(LAST_NAMES_1000) < 1000:
    LAST_NAMES_1000.append(f"Bello{len(LAST_NAMES_1000) + 1}")
LAST_NAMES_1000 = LAST_NAMES_1000[:1000]


def generate_random_english_name() -> tuple[str, str]:
    return random.choice(FIRST_NAMES_1000), random.choice(LAST_NAMES_1000)


# --- Database Helper Functions ---

def db_add_user(user_id: int):
    """Save active users for admin broadcasting."""
    if not supabase:
        return
    try:
        supabase.table("users").upsert({"user_id": user_id}, on_conflict="user_id").execute()
    except Exception as e:
        logging.error(f"Error saving user to Supabase: {e}")


def db_get_all_users() -> list:
    """Retrieve all user IDs for broadcasting."""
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
    """Track group chat IDs in memory and Supabase if available."""
    global _groups_table_missing
    known_group_ids.add(chat_id)
    if not supabase or _groups_table_missing:
        return
    try:
        supabase.table("groups").upsert({"chat_id": chat_id}, on_conflict="chat_id").execute()
    except Exception as e:
        if "404" in str(e) or "PGRST205" in str(e):
            _groups_table_missing = True
        logging.debug(f"Group table upsert skipped/failed: {e}")


def db_get_all_groups() -> list[int]:
    """Retrieve all known group chat IDs."""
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
            logging.debug(f"Group table select skipped/failed: {e}")
    return list(groups)


def db_get_managed_ranges(provider: str = None) -> list:
    if provider == "slvirtual":
        if not supabase:
            return list(DEFAULT_RANGES_SLV)
        try:
            response = supabase.table("managed_ranges").select("*").eq("provider", "slvirtual").execute()
            return response.data if response.data else []
        except Exception as e:
            logging.error(f"Error fetching SL Virtual ranges from Supabase: {e}")
            return []

    if not supabase:
        rows = list(DEFAULT_RANGES_ZEBRA) + list(DEFAULT_RANGES_SLV)
        if provider:
            return [r for r in rows if r.get("provider", "zebrasms") == provider]
        return rows
    try:
        query = supabase.table("managed_ranges_zebra").select("*")
        if provider:
            query = query.eq("provider", provider)
        response = query.execute()
        return response.data if response.data else []
    except Exception as e:
        logging.error(f"Error fetching ranges from Supabase: {e}")
        return []


def db_get_all_managed_ranges() -> list:
    """Retrieve all managed ranges across providers (managed_ranges_zebra + SL Virtual managed_ranges)."""
    if not supabase:
        return list(DEFAULT_RANGES_ZEBRA) + list(DEFAULT_RANGES_SLV)

    combined: list[dict] = []
    try:
        response = supabase.table("managed_ranges_zebra").select("*").execute()
        if response.data:
            combined.extend(response.data)
    except Exception as e:
        logging.error(f"Error fetching managed_ranges_zebra from Supabase: {e}")

    try:
        slv_resp = supabase.table("managed_ranges").select("*").eq("provider", "slvirtual").execute()
        if slv_resp.data:
            for r in slv_resp.data:
                row_copy = dict(r)
                row_copy["provider"] = "slvirtual"
                combined.append(row_copy)
    except Exception as e:
        logging.error(f"Error fetching SL Virtual managed_ranges from Supabase: {e}")

    return combined


def db_add_managed_range(
    service: str,
    country: str,
    flag: str,
    range_val: str,
    provider: str,
    tag: str = "",
) -> bool:
    if provider == "slvirtual":
        if not supabase:
            DEFAULT_RANGES_SLV.append({
                "service": service,
                "country": country,
                "flag": flag,
                "range": range_val,
                "tag": tag,
                "provider": "slvirtual",
            })
            return True
        try:
            data = {
                "service": service,
                "country": country,
                "flag": flag,
                "range": range_val,
                "tag": tag,
                "provider": "slvirtual",
            }
            supabase.table("managed_ranges").upsert(data, on_conflict="service, range, tag").execute()
            return True
        except Exception as e:
            logging.error(f"Error inserting SL Virtual range to Supabase: {e}")
            return False

    if not supabase:
        DEFAULT_RANGES_ZEBRA.append({
            "service": service,
            "country": country,
            "flag": flag,
            "range": range_val,
            "provider": provider,
        })
        return True
    try:
        data = {
            "service": service,
            "country": country,
            "flag": flag,
            "range": range_val,
            "provider": provider,
        }
        supabase.table("managed_ranges_zebra").upsert(data, on_conflict="service, range").execute()
        return True
    except Exception as e:
        logging.error(f"Error inserting range to Supabase: {e}")
        return False


def db_delete_specific_range(range_val: str, service: str = None, provider: str = None):
    if provider == "slvirtual":
        if not supabase:
            DEFAULT_RANGES_SLV[:] = [
                r for r in DEFAULT_RANGES_SLV
                if not (r.get("range") == range_val and (not service or r.get("service") == service))
            ]
            return
        try:
            query = supabase.table("managed_ranges").delete().eq("range", range_val).eq("provider", "slvirtual")
            if service:
                query = query.eq("service", service)
            query.execute()
        except Exception as e:
            logging.error(f"Error deleting SL Virtual range from Supabase: {e}")
        return

    if not supabase:
        DEFAULT_RANGES_ZEBRA[:] = [
            r for r in DEFAULT_RANGES_ZEBRA
            if not (r.get("range") == range_val and (not service or r.get("service") == service))
        ]
        return
    try:
        query = supabase.table("managed_ranges_zebra").delete().eq("range", range_val)
        if service:
            query = query.eq("service", service)
        query.execute()
    except Exception as e:
        logging.error(f"Error deleting range from Supabase: {e}")


def db_clear_managed_ranges(provider: str):
    if provider == "slvirtual":
        if not supabase:
            DEFAULT_RANGES_SLV[:] = []
            return
        try:
            supabase.table("managed_ranges").delete().eq("provider", "slvirtual").execute()
        except Exception as e:
            logging.error(f"Error clearing SL Virtual ranges from Supabase: {e}")
        return

    if not supabase:
        DEFAULT_RANGES_ZEBRA[:] = [
            r for r in DEFAULT_RANGES_ZEBRA if r.get("provider", "zebrasms") != provider
        ]
        return
    try:
        supabase.table("managed_ranges_zebra").delete().eq("provider", provider).execute()
    except Exception as e:
        logging.error(f"Error clearing ranges from Supabase: {e}")


def invalidate_liveaccess_cache():
    """Force immediate re-merge on the next range lookup without discarding last good live rows."""
    _liveaccess_cache["updated_at"] = 0.0


def find_matching_db_range(phone_number: str, db_ranges: list[dict]) -> dict | None:
    """Checks whether an incoming phone number matches a range saved in the database."""
    target_digits = re.sub(r"\D", "", phone_number or "")
    if not target_digits:
        return None
    for row in db_ranges:
        rng_raw = (row.get("range") or "").strip()
        prefix_digits = re.sub(r"\D", "", rng_raw)
        if prefix_digits and target_digits.startswith(prefix_digits):
            return row
    return None


# --- Comprehensive World Country & Flag Map ---
COUNTRY_FLAG_MAP = {
    # Africa
    "algeria": ("Algeria", "🇩🇿"), "213": ("Algeria", "🇩🇿"),
    "angola": ("Angola", "🇦🇴"), "244": ("Angola", "🇦🇴"),
    "benin": ("Benin", "🇧🇯"), "229": ("Benin", "🇧🇯"),
    "botswana": ("Botswana", "🇧🇼"), "267": ("Botswana", "🇧🇼"),
    "burkina faso": ("Burkina Faso", "🇧🇫"), "226": ("Burkina Faso", "🇧🇫"),
    "burundi": ("Burundi", "🇧🇮"), "257": ("Burundi", "🇧🇮"),
    "cameroon": ("Cameroon", "🇨🇲"), "237": ("Cameroon", "🇨🇲"),
    "cape verde": ("Cape Verde", "🇨🇻"), "238": ("Cape Verde", "🇨🇻"),
    "central african republic": ("Central African Republic", "🇨🇫"), "236": ("Central African Republic", "🇨🇫"),
    "chad": ("Chad", "🇹🇩"), "235": ("Chad", "🇹🇩"),
    "comoros": ("Comoros", "🇰🇲"), "269": ("Comoros", "🇰🇲"),
    "congo": ("Congo", "🇨🇬"), "242": ("Congo", "🇨🇬"),
    "dr congo": ("DR Congo", "🇨🇩"), "243": ("DR Congo", "🇨🇩"),
    "djibouti": ("Djibouti", "🇩🇯"), "253": ("Djibouti", "🇩🇯"),
    "egypt": ("Egypt", "🇪🇬"), "20": ("Egypt", "🇪🇬"),
    "equatorial guinea": ("Equatorial Guinea", "🇬🇶"), "240": ("Equatorial Guinea", "🇬🇶"),
    "eritrea": ("Eritrea", "🇪🇷"), "291": ("Eritrea", "🇪🇷"),
    "eswatini": ("Eswatini", "🇸🇿"), "swaziland": ("Eswatini", "🇸🇿"), "268": ("Eswatini", "🇸🇿"),
    "ethiopia": ("Ethiopia", "🇪🇹"), "251": ("Ethiopia", "🇪🇹"),
    "gabon": ("Gabon", "🇬🇦"), "241": ("Gabon", "🇬🇦"),
    "gambia": ("Gambia", "🇬🇲"), "220": ("Gambia", "🇬🇲"),
    "ghana": ("Ghana", "🇬🇭"), "233": ("Ghana", "🇬🇭"),
    "guinea": ("Guinea", "🇬🇳"), "224": ("Guinea", "🇬🇳"),
    "guinea-bissau": ("Guinea-Bissau", "🇬🇼"), "245": ("Guinea-Bissau", "🇬🇼"),
    "ivory coast": ("Ivory Coast", "🇨🇮"), "cote d'ivoire": ("Ivory Coast", "🇨🇮"), "225": ("Ivory Coast", "🇨🇮"),
    "kenya": ("Kenya", "🇰🇪"), "254": ("Kenya", "🇰🇪"),
    "lesotho": ("Lesotho", "🇱🇸"), "266": ("Lesotho", "🇱🇸"),
    "liberia": ("Liberia", "🇱🇷"), "231": ("Liberia", "🇱🇷"),
    "libya": ("Libya", "🇱🇾"), "218": ("Libya", "🇱🇾"),
    "madagascar": ("Madagascar", "🇲🇬"), "261": ("Madagascar", "🇲🇬"),
    "malawi": ("Malawi", "🇲🇼"), "265": ("Malawi", "🇲🇼"),
    "mali": ("Mali", "🇲🇱"), "223": ("Mali", "🇲🇱"),
    "mauritania": ("Mauritania", "🇲🇷"), "222": ("Mauritania", "🇲🇷"),
    "mauritius": ("Mauritius", "🇲🇺"), "230": ("Mauritius", "🇲🇺"),
    "morocco": ("Morocco", "🇲🇦"), "212": ("Morocco", "🇲🇦"),
    "mozambique": ("Mozambique", "🇲🇿"), "258": ("Mozambique", "🇲🇿"),
    "namibia": ("Namibia", "🇳🇦"), "264": ("Namibia", "🇳🇦"),
    "niger": ("Niger", "🇳🇪"), "227": ("Niger", "🇳🇪"),
    "nigeria": ("Nigeria", "🇳🇬"), "234": ("Nigeria", "🇳🇬"),
    "rwanda": ("Rwanda", "🇷🇼"), "250": ("Rwanda", "🇷🇼"),
    "sao tome": ("Sao Tome and Principe", "🇸🇹"), "239": ("Sao Tome and Principe", "🇸🇹"),
    "senegal": ("Senegal", "🇸🇳"), "221": ("Senegal", "🇸🇳"),
    "seychelles": ("Seychelles", "🇸🇨"), "248": ("Seychelles", "🇸🇨"),
    "sierra leone": ("Sierra Leone", "🇸🇱"), "232": ("Sierra Leone", "🇸🇱"),
    "somalia": ("Somalia", "🇸🇴"), "252": ("Somalia", "🇸🇴"),
    "south africa": ("South Africa", "🇿🇦"), "27": ("South Africa", "🇿🇦"),
    "south sudan": ("South Sudan", "🇸🇸"), "211": ("South Sudan", "🇸🇸"),
    "sudan": ("Sudan", "🇸🇩"), "249": ("Sudan", "🇸🇩"),
    "tanzania": ("Tanzania", "🇹🇿"), "255": ("Tanzania", "🇹🇿"),
    "togo": ("Togo", "🇹🇬"), "228": ("Togo", "🇹🇬"),
    "tunisia": ("Tunisia", "🇹🇳"), "216": ("Tunisia", "🇹🇳"),
    "uganda": ("Uganda", "🇺🇬"), "256": ("Uganda", "🇺🇬"),
    "zambia": ("Zambia", "🇿🇲"), "260": ("Zambia", "🇿🇲"),
    "zimbabwe": ("Zimbabwe", "🇿🇼"), "263": ("Zimbabwe", "🇿🇼"),

    # Asia & Middle East
    "afghanistan": ("Afghanistan", "🇦🇫"), "93": ("Afghanistan", "🇦🇫"),
    "armenia": ("Armenia", "🇦🇲"), "374": ("Armenia", "🇦🇲"),
    "azerbaijan": ("Azerbaijan", "🇦🇿"), "994": ("Azerbaijan", "🇦🇿"),
    "bahrain": ("Bahrain", "🇧🇭"), "973": ("Bahrain", "🇧🇭"),
    "bangladesh": ("Bangladesh", "🇧🇩"), "880": ("Bangladesh", "🇧🇩"),
    "bhutan": ("Bhutan", "🇧🇹"), "975": ("Bhutan", "🇧🇹"),
    "brunei": ("Brunei", "🇧🇳"), "673": ("Brunei", "🇧🇳"),
    "cambodia": ("Cambodia", "🇰🇭"), "855": ("Cambodia", "🇰🇭"),
    "china": ("China", "🇨🇳"), "86": ("China", "🇨🇳"),
    "cyprus": ("Cyprus", "🇨🇾"), "357": ("Cyprus", "🇨🇾"),
    "georgia": ("Georgia", "🇬🇪"), "995": ("Georgia", "🇬🇪"),
    "hong kong": ("Hong Kong", "🇭🇰"), "852": ("Hong Kong", "🇭🇰"),
    "india": ("India", "🇮🇳"), "91": ("India", "🇮🇳"),
    "indonesia": ("Indonesia", "🇮🇩"), "62": ("Indonesia", "🇮🇩"),
    "iran": ("Iran", "🇮🇷"), "98": ("Iran", "🇮🇷"),
    "iraq": ("Iraq", "🇮🇶"), "964": ("Iraq", "🇮🇶"),
    "israel": ("Israel", "🇮🇱"), "972": ("Israel", "🇮🇱"),
    "japan": ("Japan", "🇯🇵"), "81": ("Japan", "🇯🇵"),
    "jordan": ("Jordan", "🇯🇴"), "962": ("Jordan", "🇯🇴"),
    "kazakhstan": ("Kazakhstan", "🇰🇿"), "77": ("Kazakhstan", "🇰🇿"),
    "kuwait": ("Kuwait", "🇰🇼"), "965": ("Kuwait", "🇰🇼"),
    "kyrgyzstan": ("Kyrgyzstan", "🇰🇬"), "996": ("Kyrgyzstan", "🇰🇬"),
    "laos": ("Laos", "🇱🇦"), "856": ("Laos", "🇱🇦"),
    "lebanon": ("Lebanon", "🇱🇧"), "961": ("Lebanon", "🇱🇧"),
    "macau": ("Macau", "🇲🇴"), "853": ("Macau", "🇲🇴"),
    "malaysia": ("Malaysia", "🇲🇾"), "60": ("Malaysia", "🇲🇾"),
    "maldives": ("Maldives", "🇲🇻"), "960": ("Maldives", "🇲🇻"),
    "mongolia": ("Mongolia", "🇲🇳"), "976": ("Mongolia", "🇲🇳"),
    "myanmar": ("Myanmar", "🇲🇲"), "burma": ("Myanmar", "🇲🇲"), "95": ("Myanmar", "🇲🇲"),
    "nepal": ("Nepal", "🇳🇵"), "977": ("Nepal", "🇳🇵"),
    "north korea": ("North Korea", "🇰🇵"), "850": ("North Korea", "🇰🇵"),
    "oman": ("Oman", "🇴🇲"), "968": ("Oman", "🇴🇲"),
    "pakistan": ("Pakistan", "🇵🇰"), "92": ("Pakistan", "🇵🇰"),
    "palestine": ("Palestine", "🇵🇸"), "970": ("Palestine", "🇵🇸"),
    "philippines": ("Philippines", "🇵🇭"), "63": ("Philippines", "🇵🇭"),
    "qatar": ("Qatar", "🇶🇦"), "974": ("Qatar", "🇶🇦"),
    "saudi arabia": ("Saudi Arabia", "🇸🇦"), "966": ("Saudi Arabia", "🇸🇦"),
    "singapore": ("Singapore", "🇸🇬"), "65": ("Singapore", "🇸🇬"),
    "south korea": ("South Korea", "🇰🇷"), "korea": ("South Korea", "🇰🇷"), "82": ("South Korea", "🇰🇷"),
    "sri lanka": ("Sri Lanka", "🇱🇰"), "94": ("Sri Lanka", "🇱🇰"),
    "syria": ("Syria", "🇸🇾"), "963": ("Syria", "🇸🇾"),
    "taiwan": ("Taiwan", "🇹🇼"), "886": ("Taiwan", "🇹🇼"),
    "tajikistan": ("Tajikistan", "🇹🇯"), "992": ("Tajikistan", "🇹🇯"),
    "thailand": ("Thailand", "🇹🇭"), "66": ("Thailand", "🇹🇭"),
    "timor-leste": ("Timor-Leste", "🇹🇱"), "670": ("Timor-Leste", "🇹🇱"),
    "turkey": ("Turkey", "🇹🇷"), "turkiye": ("Turkey", "🇹🇷"), "90": ("Turkey", "🇹🇷"),
    "turkmenistan": ("Turkmenistan", "🇹🇲"), "993": ("Turkmenistan", "🇹🇲"),
    "uae": ("United Arab Emirates", "🇦🇪"), "united arab emirates": ("United Arab Emirates", "🇦🇪"), "971": ("United Arab Emirates", "🇦🇪"),
    "uzbekistan": ("Uzbekistan", "🇺🇿"), "998": ("Uzbekistan", "🇺🇿"),
    "vietnam": ("Vietnam", "🇻🇳"), "84": ("Vietnam", "🇻🇳"),
    "yemen": ("Yemen", "🇾🇪"), "967": ("Yemen", "🇾🇪"),

    # Europe
    "albania": ("Albania", "🇦🇱"), "355": ("Albania", "🇦🇱"),
    "andorra": ("Andorra", "🇦🇩"), "376": ("Andorra", "🇦🇩"),
    "austria": ("Austria", "🇦🇹"), "43": ("Austria", "🇦🇹"),
    "belarus": ("Belarus", "🇧🇾"), "375": ("Belarus", "🇧🇾"),
    "belgium": ("Belgium", "🇧🇪"), "32": ("Belgium", "🇧🇪"),
    "bosnia": ("Bosnia and Herzegovina", "🇧🇦"), "387": ("Bosnia and Herzegovina", "🇧🇦"),
    "bulgaria": ("Bulgaria", "🇧🇬"), "359": ("Bulgaria", "🇧🇬"),
    "croatia": ("Croatia", "🇭🇷"), "385": ("Croatia", "🇭🇷"),
    "czech republic": ("Czech Republic", "🇨🇿"), "czechia": ("Czech Republic", "🇨🇿"), "420": ("Czech Republic", "🇨🇿"),
    "denmark": ("Denmark", "🇩🇰"), "45": ("Denmark", "🇩🇰"),
    "estonia": ("Estonia", "🇪🇪"), "372": ("Estonia", "🇪🇪"),
    "finland": ("Finland", "🇫🇮"), "358": ("Finland", "🇫🇮"),
    "france": ("France", "🇫🇷"), "33": ("France", "🇫🇷"),
    "germany": ("Germany", "🇩🇪"), "49": ("Germany", "🇩🇪"),
    "greece": ("Greece", "🇬🇷"), "30": ("Greece", "🇬🇷"),
    "hungary": ("Hungary", "🇭🇺"), "36": ("Hungary", "🇭🇺"),
    "iceland": ("Iceland", "🇮🇸"), "354": ("Iceland", "🇮🇸"),
    "ireland": ("Ireland", "🇮🇪"), "353": ("Ireland", "🇮🇪"),
    "italy": ("Italy", "🇮🇹"), "39": ("Italy", "🇮🇹"),
    "kosovo": ("Kosovo", "🇽🇰"), "383": ("Kosovo", "🇽🇰"),
    "latvia": ("Latvia", "🇱🇻"), "371": ("Latvia", "🇱🇻"),
    "liechtenstein": ("Liechtenstein", "🇱🇮"), "423": ("Liechtenstein", "🇱🇮"),
    "lithuania": ("Lithuania", "🇱🇹"), "370": ("Lithuania", "🇱🇹"),
    "luxembourg": ("Luxembourg", "🇱🇺"), "352": ("Luxembourg", "🇱🇺"),
    "malta": ("Malta", "🇲🇹"), "356": ("Malta", "🇲🇹"),
    "moldova": ("Moldova", "🇲🇩"), "373": ("Moldova", "🇲🇩"),
    "monaco": ("Monaco", "🇲🇨"), "377": ("Monaco", "🇲🇨"),
    "montenegro": ("Montenegro", "🇲🇪"), "382": ("Montenegro", "🇲🇪"),
    "netherlands": ("Netherlands", "🇳🇱"), "31": ("Netherlands", "🇳🇱"),
    "north macedonia": ("North Macedonia", "🇲🇰"), "389": ("North Macedonia", "🇲🇰"),
    "norway": ("Norway", "🇳🇴"), "47": ("Norway", "🇳🇴"),
    "poland": ("Poland", "🇵🇱"), "48": ("Poland", "🇵🇱"),
    "portugal": ("Portugal", "🇵🇹"), "351": ("Portugal", "🇵🇹"),
    "romania": ("Romania", "🇷🇴"), "40": ("Romania", "🇷🇴"),
    "russia": ("Russia", "🇷🇺"), "7": ("Russia", "🇷🇺"),
    "san marino": ("San Marino", "🇸🇲"), "378": ("San Marino", "🇸🇲"),
    "serbia": ("Serbia", "🇷🇸"), "381": ("Serbia", "🇷🇸"),
    "slovakia": ("Slovakia", "🇸🇰"), "421": ("Slovakia", "🇸🇰"),
    "slovenia": ("Slovenia", "🇸🇮"), "386": ("Slovenia", "🇸🇮"),
    "spain": ("Spain", "🇪🇸"), "34": ("Spain", "🇪🇸"),
    "sweden": ("Sweden", "🇸🇪"), "46": ("Sweden", "🇸🇪"),
    "switzerland": ("Switzerland", "🇨🇭"), "41": ("Switzerland", "🇨🇭"),
    "ukraine": ("Ukraine", "🇺🇦"), "380": ("Ukraine", "🇺🇦"),
    "uk": ("United Kingdom", "🇬🇧"), "united kingdom": ("United Kingdom", "🇬🇧"), "44": ("United Kingdom", "🇬🇧"),
    "vatican": ("Vatican City", "🇻🇦"), "379": ("Vatican City", "🇻🇦"),

    # Americas
    "argentina": ("Argentina", "🇦🇷"), "54": ("Argentina", "🇦🇷"),
    "bahamas": ("Bahamas", "🇧🇸"), "1242": ("Bahamas", "🇧🇸"),
    "barbados": ("Barbados", "🇧🇧"), "1246": ("Barbados", "🇧🇧"),
    "belize": ("Belize", "🇧🇿"), "501": ("Belize", "🇧🇿"),
    "bolivia": ("Bolivia", "🇧🇴"), "591": ("Bolivia", "🇧🇴"),
    "brazil": ("Brazil", "🇧🇷"), "55": ("Brazil", "🇧🇷"),
    "canada": ("Canada", "🇨🇦"), "1": ("Canada", "🇨🇦"),
    "chile": ("Chile", "🇨🇱"), "56": ("Chile", "🇨🇱"),
    "colombia": ("Colombia", "🇨🇴"), "57": ("Colombia", "🇨🇴"),
    "costa rica": ("Costa Rica", "🇨🇷"), "506": ("Costa Rica", "🇨🇷"),
    "cuba": ("Cuba", "🇨🇺"), "53": ("Cuba", "🇨🇺"),
    "dominica": ("Dominica", "🇩🇲"), "1767": ("Dominica", "🇩🇲"),
    "dominican republic": ("Dominican Republic", "🇩🇴"), "1809": ("Dominican Republic", "🇩🇴"),
    "ecuador": ("Ecuador", "🇪🇨"), "593": ("Ecuador", "🇪🇨"),
    "el salvador": ("El Salvador", "🇸🇻"), "503": ("El Salvador", "🇸🇻"),
    "grenada": ("Grenada", "🇬🇩"), "1473": ("Grenada", "🇬🇩"),
    "guatemala": ("Guatemala", "🇬🇹"), "502": ("Guatemala", "🇬🇹"),
    "guyana": ("Guyana", "🇬🇾"), "592": ("Guyana", "🇬🇾"),
    "haiti": ("Haiti", "🇭🇹"), "509": ("Haiti", "🇭🇹"),
    "honduras": ("Honduras", "🇭🇳"), "504": ("Honduras", "🇭🇳"),
    "jamaica": ("Jamaica", "🇯🇲"), "1876": ("Jamaica", "🇯🇲"),
    "mexico": ("Mexico", "🇲🇽"), "52": ("Mexico", "🇲🇽"),
    "nicaragua": ("Nicaragua", "🇳🇮"), "505": ("Nicaragua", "🇳🇮"),
    "panama": ("Panama", "🇵🇦"), "507": ("Panama", "🇵🇦"),
    "paraguay": ("Paraguay", "🇵🇾"), "595": ("Paraguay", "🇵🇾"),
    "peru": ("Peru", "🇵🇪"), "51": ("Peru", "🇵🇪"),
    "suriname": ("Suriname", "🇸🇷"), "597": ("Suriname", "🇸🇷"),
    "trinidad": ("Trinidad and Tobago", "🇹🇹"), "1868": ("Trinidad and Tobago", "🇹🇹"),
    "usa": ("United States", "🇺🇸"), "united states": ("United States", "🇺🇸"), "us": ("United States", "🇺🇸"),
    "uruguay": ("Uruguay", "🇺🇾"), "598": ("Uruguay", "🇺🇾"),
    "venezuela": ("Venezuela", "🇻🇪"), "58": ("Venezuela", "🇻🇪"),
     "aruba": ("Aruba", "🇦🇼"),
    "aw": ("Aruba", "🇦🇼"),
    "297": ("Aruba", "🇦🇼"),
    "saint pierre and miquelon": ("Saint Pierre and Miquelon", "🇵🇲"),
    "st pierre and miquelon": ("Saint Pierre and Miquelon", "🇵🇲"),
    "st. pierre and miquelon": ("Saint Pierre and Miquelon", "🇵🇲"),
    "pm": ("Saint Pierre and Miquelon", "🇵🇲"),
    "508": ("Saint Pierre and Miquelon", "🇵🇲"),

    # Oceania
    "australia": ("Australia", "🇦🇺"), "61": ("Australia", "🇦🇺"),
    "fiji": ("Fiji", "🇫🇯"), "679": ("Fiji", "🇫🇯"),
    "kiribati": ("Kiribati", "🇰🇮"), "686": ("Kiribati", "🇰🇮"),
    "marshall islands": ("Marshall Islands", "🇲🇭"), "692": ("Marshall Islands", "🇲🇭"),
    "micronesia": ("Micronesia", "🇫🇲"), "691": ("Micronesia", "🇫🇲"),
    "nauru": ("Nauru", "🇳🇷"), "674": ("Nauru", "🇳🇷"),
    "new zealand": ("New Zealand", "🇳🇿"), "64": ("New Zealand", "🇳🇿"),
    "palau": ("Palau", "🇵🇼"), "680": ("Palau", "🇵🇼"),
    "papua new guinea": ("Papua New Guinea", "🇵🇬"), "675": ("Papua New Guinea", "🇵🇬"),
    "samoa": ("Samoa", "🇼🇸"), "685": ("Samoa", "🇼🇸"),
    "solomon islands": ("Solomon Islands", "🇸🇧"), "677": ("Solomon Islands", "🇸🇧"),
    "tonga": ("Tonga", "🇹🇴"), "676": ("Tonga", "🇹🇴"),
    "tuvalu": ("Tuvalu", "🇹🇻"), "688": ("Tuvalu", "🇹🇻"),
    "vanuatu": ("Vanuatu", "🇻🇺"), "678": ("Vanuatu", "🇻🇺"),
}


def auto_detect_country_and_flag(country_text: str, phone_or_range: str) -> tuple[str, str]:
    text_clean = (country_text or "").strip().lower()
    digits_only = re.sub(r"\D", "", phone_or_range or "")

    for key, (c_name, flag) in COUNTRY_FLAG_MAP.items():
        if not key.isdigit() and key == text_clean:
            return c_name, flag

    numeric_keys = sorted(
        [k for k in COUNTRY_FLAG_MAP.keys() if k.isdigit()],
        key=len,
        reverse=True
    )

    for prefix in numeric_keys:
        if digits_only.startswith(prefix):
            return COUNTRY_FLAG_MAP[prefix]

    return country_text if country_text else "Unknown", "🌐"


def mask_phone_number(phone: str) -> str:
    digits = re.sub(r"\D", "", phone)
    if len(digits) >= 9:
        return f"{digits[:3]}{digits[3:6]}ⒶⓃⓊ{digits[-2:]}"
    elif len(digits) >= 6:
        return f"{digits[:3]}ANU{digits[-2:]}"
    return phone


def format_dm_otp_message(phone_number: str, country_name: str = "", flag_icon: str = "") -> str:
    _, resolved_flag = auto_detect_country_and_flag(country_name, phone_number)
    flag_to_use = flag_icon if (flag_icon and flag_icon != "🌐") else resolved_flag
    flag_prefix = f"{flag_to_use} " if (flag_to_use and flag_to_use != "🌐") else ""
    return f"📱 {flag_prefix}`{phone_number}`"


def format_otp_detail_line(sender: str, msg_text: str) -> str:
    raw = (msg_text or "").strip()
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
        if (
            "m.facebook.com" in lower_msg
            or "fb-" in lower_msg
            or "browser" in lower_msg
            or "hbx" in lower_msg
            or "fast account" in lower_msg
            or "confirmation code" in lower_msg
            or "code" in lower_msg
            or "<#>" in lower_msg
        ):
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

    s = (text or "").strip()
    if not s:
        return "Unknown"

    cleaned_for_script = re.sub(r"<#>", " ", s)
    cleaned_for_script = re.sub(r"https?://\S+|www\.\S+|\b[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}\b", " ", cleaned_for_script)
    cleaned_for_script = re.sub(r"\b[A-Za-z0-9+/=]{10,}\b", " ", cleaned_for_script)

    script_counts = {
        "Ethiopic": len(re.findall(r"[\u1200-\u137F\u1380-\u139F\u2D80-\u2DDF\uAB00-\uAB2F]", cleaned_for_script)),
        "Arabic": len(re.findall(r"[\u0600-\u06FF\u0750-\u077F\u08A0-\u08FF\uFB50-\uFDFF\uFE70-\uFEFF]", cleaned_for_script)),
        "Cyrillic": len(re.findall(r"[\u0400-\u04FF\u0500-\u052F]", cleaned_for_script)),
        "Devanagari": len(re.findall(r"[\u0900-\u097F]", cleaned_for_script)),
        "Bengali": len(re.findall(r"[\u0980-\u09FF]", cleaned_for_script)),
        "Tamil": len(re.findall(r"[\u0B80-\u0BFF]", cleaned_for_script)),
        "Telugu": len(re.findall(r"[\u0C00-\u0C7F]", cleaned_for_script)),
        "Kannada": len(re.findall(r"[\u0C80-\u0CFF]", cleaned_for_script)),
        "Malayalam": len(re.findall(r"[\u0D00-\u0D7F]", cleaned_for_script)),
        "Gujarati": len(re.findall(r"[\u0A80-\u0AFF]", cleaned_for_script)),
        "Punjabi": len(re.findall(r"[\u0A00-\u0A7F]", cleaned_for_script)),
        "Odia": len(re.findall(r"[\u0B00-\u0B7F]", cleaned_for_script)),
        "Sinhala": len(re.findall(r"[\u0D80-\u0DFF]", cleaned_for_script)),
        "Thai": len(re.findall(r"[\u0E00-\u0E7F]", cleaned_for_script)),
        "Lao": len(re.findall(r"[\u0E80-\u0EFF]", cleaned_for_script)),
        "Khmer": len(re.findall(r"[\u1780-\u17FF\u19E0-\u19FF]", cleaned_for_script)),
        "Myanmar": len(re.findall(r"[\u1000-\u109F]", cleaned_for_script)),
        "Tibetan": len(re.findall(r"[\u0F00-\u0FFF]", cleaned_for_script)),
        "Georgian": len(re.findall(r"[\u10A0-\u10FF\u2D00-\u2D2F]", cleaned_for_script)),
        "Armenian": len(re.findall(r"[\u0530-\u058F]", cleaned_for_script)),
        "Hebrew": len(re.findall(r"[\u0590-\u05FF]", cleaned_for_script)),
        "Greek": len(re.findall(r"[\u0370-\u03FF]", cleaned_for_script)),
        "Hangul": len(re.findall(r"[\uAC00-\uD7AF\u1100-\u11FF]", cleaned_for_script)),
        "Hiragana/Katakana": len(re.findall(r"[\u3040-\u30FF]", cleaned_for_script)),
        "CJK": len(re.findall(r"[\u4E00-\u9FFF]", cleaned_for_script)),
        "Cherokee": len(re.findall(r"[\u13A0-\u13FF\uAB70-\uABBF]", cleaned_for_script)),
        "Canadian Aboriginal": len(re.findall(r"[\u1400-\u167F]", cleaned_for_script)),
        "Mongolian": len(re.findall(r"[\u1800-\u18AF]", cleaned_for_script)),
        "N'Ko": len(re.findall(r"[\u07C0-\u07FF]", cleaned_for_script)),
        "Tifinagh": len(re.findall(r"[\u2D30-\u2D7F]", cleaned_for_script)),
        "Vai": len(re.findall(r"[\uA500-\uA63F]", cleaned_for_script)),
        "Syriac": len(re.findall(r"[\u0700-\u074F]", cleaned_for_script)),
        "Thaana": len(re.findall(r"[\u0780-\u07BF]", cleaned_for_script)),
    }

    top_script, top_cnt = max(script_counts.items(), key=lambda kv: kv[1])
    if top_cnt >= 1:
        if top_script == "CJK" and script_counts["Hiragana/Katakana"] >= 1:
            return "Japanese"

        if top_script == "Ethiopic":
            if re.search(r"\b(ትግርኛ|ኮድ|መልእክት|ናይ|እዩ)\b", cleaned_for_script):
                return "Tigrinya"
            return "Amharic"

        if top_script == "Arabic":
            arabic_words = re.search(
                r"(رمز|التحقق|تأكيد|خاصتك|الخاص|بك|حسابك|فيسبوك|واتساب|تيليجرام|تسجيل|الدخول|لا تشارك|كود)",
                cleaned_for_script,
            )
            has_arabic_only_letters = bool(re.search(r"[\u0629\u062B\u0630\u0636\u0638]", cleaned_for_script))

            if re.search(r"[\u067C\u0689\u0693\u0696\u069A\u06AB\u06BC\u06D0\u06CD]", cleaned_for_script):
                return "Pashto"
            if re.search(r"[\u06B5\u06C6\u06CE\u0695\u06A4]", cleaned_for_script):
                return "Kurdish"
            if re.search(r"[\u067B\u067D\u067F\u0680\u0683\u0684\u0687\u068A\u068D\u068F\u0699\u06A6\u06AA\u06B1\u06B3]", cleaned_for_script):
                return "Sindhi"
            if re.search(r"[\u0679\u0688\u0691\u06BA\u06BE\u06C1\u06D2]", cleaned_for_script) or re.search(
                r"(کوڈ|تصدیق|آپ کا|اکاؤنٹ|ہے)", cleaned_for_script
            ):
                return "Urdu"
            if (
                re.search(r"[\u067E\u0686\u0698\u06AF]", cleaned_for_script)
                or re.search(r"(کد|تایید|تأیید|شما|حساب|است|ورود)", cleaned_for_script)
            ) and not arabic_words and not has_arabic_only_letters:
                return "Persian"
            return "Arabic"

        if top_script == "Cyrillic":
            if re.search(r"[іїєґІЇЄҐ]", cleaned_for_script):
                return "Ukrainian"
            if re.search(r"[ўЎ]", cleaned_for_script):
                return "Belarusian"
            if re.search(r"[ђћЂЋ]", cleaned_for_script):
                return "Serbian"
            if re.search(r"[ќѓЌЃ]", cleaned_for_script):
                return "Macedonian"
            if re.search(r"[әғқңөұүһӘҒҚҢӨҰҮҺ]", cleaned_for_script):
                return "Kazakh"
            if re.search(r"[ъЪ]", cleaned_for_script) and re.search(
                r"\b(код|акаунт|потвърждение|вашият|е|за)\b", cleaned_for_script.lower()
            ):
                return "Bulgarian"
            return "Russian"

        if top_script == "Devanagari":
            if re.search(r"\b(कोड|सत्यापन|तपाईंको|खाता|हो)\b", cleaned_for_script):
                return "Nepali"
            if re.search(r"\b(तुमचा|पडताळणी|खाते|आहे)\b", cleaned_for_script):
                return "Marathi"
            return "Hindi"

        script_map = {
            "Bengali": "Bengali",
            "Tamil": "Tamil",
            "Telugu": "Telugu",
            "Kannada": "Kannada",
            "Malayalam": "Malayalam",
            "Gujarati": "Gujarati",
            "Punjabi": "Punjabi",
            "Odia": "Odia",
            "Sinhala": "Sinhala",
            "Thai": "Thai",
            "Lao": "Lao",
            "Khmer": "Khmer",
            "Myanmar": "Burmese",
            "Tibetan": "Tibetan",
            "Georgian": "Georgian",
            "Armenian": "Armenian",
            "Hebrew": "Hebrew",
            "Greek": "Greek",
            "Hangul": "Korean",
            "Hiragana/Katakana": "Japanese",
            "CJK": "Chinese",
            "Cherokee": "Cherokee",
            "Mongolian": "Mongolian",
            "N'Ko": "N'Ko",
            "Tifinagh": "Tamazight",
            "Vai": "Vai",
            "Syriac": "Syriac",
            "Thaana": "Dhivehi",
        }
        return script_map.get(top_script, top_script)

    def _strip_accents(val: str) -> str:
        val = val.replace("đ", "d").replace("Đ", "D").replace("ı", "i").replace("İ", "I")
        val = val.replace("ø", "o").replace("Ø", "O").replace("ł", "l").replace("Ł", "L")
        nfd = unicodedata.normalize("NFD", val)
        return "".join(ch for ch in nfd if unicodedata.category(ch) != "Mn")

    cleaned = re.sub(r"<#>", " ", s)
    cleaned = re.sub(r"https?://\S+|www\.\S+|\b[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}\b", " ", cleaned)
    cleaned = re.sub(r"\b[A-Za-z0-9+/=]{10,}\b", " ", cleaned)
    cleaned = re.sub(r"\b\d{3,8}\b", " ", cleaned)

    raw_lower = cleaned.lower()
    ascii_lower = _strip_accents(raw_lower)

    raw_tokens = set(re.findall(r"[a-zà-öø-ÿā-žḁ-ỹ]+", raw_lower))
    ascii_tokens = set(re.findall(r"[a-z]+", ascii_lower))
    all_tokens = raw_tokens | ascii_tokens

    if re.search(r"[ăâđêôơưạảấầẩẫậắằẳẵặẹẻẽếềểễệỉịọỏốồổỗộớờởỡợụủứừửữựỳỵỷỹ]", raw_lower):
        return "Vietnamese"
    if re.search(r"[ğışçöü]", raw_lower) and (ascii_tokens & {"dogrulama", "kodu", "hesap", "guvenlik", "icin", "onay", "sifreniz", "kodunuz"}):
        return "Turkish"
    if "ß" in raw_lower or re.search(r"\b(bestätigungscode|sicherheitscode|dein|für|konto)\b", raw_lower):
        return "German"
    if re.search(r"[ąćęłńóśźż]", raw_lower) and (ascii_tokens & {"twoj", "kod", "potwierdzenia", "weryfikacyjny", "konto", "bezpieczenstwo"}):
        return "Polish"
    if re.search(r"[ășț]", raw_lower) and (ascii_tokens & {"codul", "tau", "confirmare", "verificare", "cont", "securitate"}):
        return "Romanian"
    if re.search(r"[čďěňřšťůž]", raw_lower) and (ascii_tokens & {"vas", "overovaci", "potvrzovaci", "kod", "ucet"}):
        return "Czech"
    if re.search(r"[őű]", raw_lower) and (ascii_tokens & {"ellenorzo", "megerosito", "kod", "fiok", "az"}):
        return "Hungarian"

    lang_profiles = {
        "English": (
            {"your", "verification", "confirmation", "security", "login", "account", "otp", "pin", "share", "anyone", "expires"},
            {"is", "code", "the", "for", "to", "do", "not"},
        ),
        "French": (
            {"votre", "confirmation", "verification", "compte", "connexion", "securite", "utilisez", "partagez", "personne"},
            {"code", "est", "de", "mot", "passe", "pour", "le", "la", "ne"},
        ),
        "Spanish": (
            {"tu", "codigo", "confirmacion", "verificacion", "cuenta", "seguridad", "acceso", "compartas", "nadie"},
            {"de", "es", "para", "el", "la", "no", "con"},
        ),
        "Portuguese": (
            {"seu", "codigo", "confirmacao", "verificacao", "conta", "seguranca", "acesso", "compartilhe", "ninguem"},
            {"de", "e", "para", "o", "a", "nao", "com"},
        ),
        "Indonesian": (
            {"kode", "verifikasi", "konfirmasi", "akun", "anda", "keamanan", "masuk", "adalah", "jangan", "bagikan"},
            {"untuk", "ini", "ke", "dengan"},
        ),
        "Malay": (
            {"kod", "pengesahan", "verifikasi", "akaun", "anda", "keselamatan", "log", "jangan", "kongsi"},
            {"untuk", "ini", "ke", "adalah"},
        ),
        "Vietnamese": (
            {"ma", "xac", "minh", "thuc", "tai", "khoan", "cua", "ban", "bao", "mat", "khong", "chia", "se"},
            {"la", "cho", "de", "dang", "nhap"},
        ),
        "Turkish": (
            {"dogrulama", "kodu", "kodunuz", "hesap", "hesabiniz", "guvenlik", "onay", "sifreniz", "kimseyle", "paylasmayin"},
            {"icin", "bu", "giris"},
        ),
        "German": (
            {"dein", "ihr", "bestatigungscode", "verifizierungscode", "sicherheitscode", "konto", "sicherheit", "anmeldung", "teilen"},
            {"code", "fur", "ist", "und", "nicht"},
        ),
        "Italian": (
            {"tuo", "codice", "conferma", "verifica", "sicurezza", "accesso", "condividere", "nessuno"},
            {"il", "di", "account", "per", "e", "non"},
        ),
        "Dutch": (
            {"jouw", "uw", "bevestigingscode", "verificatiecode", "beveiligingscode", "veiligheid", "inloggen", "deel"},
            {"je", "code", "account", "voor", "is", "niet"},
        ),
        "Polish": (
            {"twoj", "potwierdzenia", "weryfikacyjny", "bezpieczenstwo", "logowania", "udostepniaj", "nikomu"},
            {"kod", "konto", "do", "jest", "nie"},
        ),
        "Romanian": (
            {"codul", "tau", "confirmare", "verificare", "cont", "securitate", "autentificare", "distribui"},
            {"de", "este", "pentru", "nu"},
        ),
        "Czech": (
            {"vas", "overovaci", "potvrzovaci", "ucet", "zabezpeceni", "prihlaseni", "nesdilejte"},
            {"kod", "pro", "je"},
        ),
        "Slovak": (
            {"vas", "overovaci", "potvrdzovaci", "ucet", "zabezpecenie", "prihlasenie", "nezdielajte"},
            {"kod", "pre", "je"},
        ),
        "Hungarian": (
            {"ellenorzo", "megerosito", "biztonsagi", "fiok", "bejelentkezes", "ossza"},
            {"kod", "kodja", "az", "a", "ne"},
        ),
        "Swedish": (
            {"din", "ditt", "verifieringskod", "bekraftelsekod", "sakerhetskod", "konto", "inloggning", "dela"},
            {"kod", "ar", "for", "inte"},
        ),
        "Norwegian": (
            {"din", "ditt", "bekreftelseskode", "verifiseringskode", "sikkerhetskode", "konto", "innlogging", "del"},
            {"kode", "er", "for", "ikke"},
        ),
        "Danish": (
            {"din", "dit", "bekraeftelseskode", "verifikationskode", "sikkerhedskode", "konto", "log", "del"},
            {"kode", "er", "til", "ikke"},
        ),
        "Finnish": (
            {"vahvistuskoodisi", "vahvistuskoodi", "turvakoodi", "tilisi", "kirjautuminen", "jaa"},
            {"on", "koodi", "ja", "ala"},
        ),
        "Croatian": (
            {"vas", "potvrdni", "verifikacijski", "sigurnosni", "racun", "prijavu", "dijelite"},
            {"kod", "za", "je", "ne"},
        ),
        "Albanian": (
            {"kodi", "juaj", "konfirmimit", "verifikimit", "sigurise", "llogarine", "ndani"},
            {"eshte", "per", "mos"},
        ),
        "Swahili": (
            {"msimbo", "uthibitisho", "akaunti", "yako", "usalama", "kuingia", "usishiriki"},
            {"ni", "wa", "kwa", "na"},
        ),
        "Somali": (
            {"koodhka", "xaqiijinta", "akoontaada", "amniga", "galitaanka", "la", "wadaagin"},
            {"waa", "ka", "ee", "ha"},
        ),
        "Hausa": (
            {"lambar", "tabbatarwa", "asusun", "tsaro", "shiga", "raba"},
            {"ka", "na", "ta", "kada"},
        ),
        "Yoruba": (
            {"koodu", "ifidii", "akanti", "aabo", "iwowole", "pin"},
            {"re", "fun", "ni", "ma"},
        ),
        "Igbo": (
            {"koodu", "nkwenye", "akaunti", "nchedo", "nbanye", "ekekorita"},
            {"gi", "maka", "bu", "na"},
        ),
        "Zulu": (
            {"ikhodi", "yokuqinisekisa", "eyokuvikela", "yakho", "ungabelani"},
            {"yi", "nge", "kwe"},
        ),
        "Tagalog": (
            {"iyong", "beripikasyon", "kumpirmasyon", "seguridad", "ibahagi", "kaninuman"},
            {"ang", "code", "account", "para", "sa", "huwag"},
        ),
        "Uzbek": (
            {"tasdiqlash", "kodi", "kodingiz", "hisob", "xavfsizlik", "kirish", "ulashmang"},
            {"uchun", "bu"},
        ),
        "Azerbaijani": (
            {"tesdiqleme", "kodu", "kodunuz", "hesab", "tehlukesizlik", "giris", "paylasmayin"},
            {"ucun", "bu"},
        ),
    }

    best_lang = "English"
    best_score = 0
    for lang, (distinct_set, common_set) in lang_profiles.items():
        score = (len(all_tokens & distinct_set) * 3) + len(all_tokens & common_set)
        if score > best_score:
            best_score = score
            best_lang = lang

    return best_lang


def decode_garbled_sms(sms_text: str) -> str:
    """Decode SMS text misread as UTF-16BE where original text was Latin-1/ASCII bytes."""
    text = str(sms_text or "")
    if not text:
        return ""
    # Only attempt if there are non-ASCII characters that look like UTF-16BE mojibake
    if not any(ord(ch) > 127 for ch in text):
        return text
    try:
        raw_bytes = text.encode("utf-16-be")
        # If the upper byte of each UTF-16BE code unit is 0x00, it is classic Latin-1 mojibake
        if len(raw_bytes) >= 2 and all(raw_bytes[i] == 0x00 for i in range(0, len(raw_bytes) - 1, 2)):
            decoded = raw_bytes.decode("latin-1", errors="ignore").strip()
            if decoded and any(ch.isalnum() for ch in decoded):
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
        part1, part2 = m.group(1), m.group(2)
        joined = f"{part1}{part2}"
        start_i = m.start()
        end_i = m.end()
        if start_i > 0 and scrubbed[start_i - 1] in "-:/":
            continue
        if end_i < len(scrubbed) and scrubbed[end_i] in "-:/":
            continue
        if 4 <= len(joined) <= 12:
            return joined

    match = re.search(r"(?<!\d)\d{4,12}(?!\d)", scrubbed)
    if match:
        return match.group(0)

    return "No code found"

# --- ZebraSMS API Client ---

class ZebraSMSClient:
    def __init__(self, api_key: str):
        self.base_url = ZEBRASMS_BASE_URL.rstrip("/")
        self.headers = {
            "MAuth": api_key,
            "Content-Type": "application/json",
            "Accept": "application/json",
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
        }
        self.client = httpx.AsyncClient(
            follow_redirects=True,
            timeout=httpx.Timeout(12.0, connect=8.0),
            limits=httpx.Limits(max_keepalive_connections=50, max_connections=200)
        )

    async def get_live_access(self, sender: str = None) -> dict:
        params = {"sender": sender} if sender else {}
        last_err = ""
        for attempt in range(2):
            try:
                response = await self.client.get(
                    f"{self.base_url}/publicapi/liveaccess",
                    headers=self.headers,
                    params=params,
                )
                if response.status_code != 200:
                    logging.warning(f"[zebrasms liveaccess] HTTP {response.status_code}: {response.text[:200]}")
                    return {"meta": {"code": -500, "error": f"HTTP {response.status_code}"}}
                data = response.json()
                if not isinstance(data, dict) or data.get("meta", {}).get("code") != 0:
                    logging.warning(f"[zebrasms liveaccess] Non-zero meta: {data}")
                return data
            except Exception as e:
                last_err = f"{type(e).__name__}: {e!r}"
                if attempt == 0:
                    await asyncio.sleep(0.5)
                    continue
        logging.error(f"[zebrasms liveaccess] Request error: {last_err}")
        return {"meta": {"code": -500, "error": last_err}}

    async def get_number(self, range_val: str) -> dict:
        try:
            payload = {"range": range_val}
            response = await self.client.post(
                f"{self.base_url}/publicapi/getnum",
                headers=self.headers,
                json=payload,
            )
            print(f"ZebraSMS getnum Response [{response.status_code}]: {response.text}")
            if response.status_code != 200:
                return {"meta": {"code": -500, "error": f"HTTP {response.status_code}"}}
            return response.json()
        except Exception as e:
            print(f"ZebraSMS getnum Exception: {e}")
            return {"meta": {"code": -500, "error": str(e)}}

    async def get_updates(self) -> dict:
        try:
            response = await self.client.get(
                f"{self.base_url}/publicapi/getupdate",
                headers=self.headers,
            )
            if response.status_code != 200:
                return {"meta": {"code": -500, "error": f"HTTP {response.status_code}"}}
            return response.json()
        except Exception as e:
            return {"meta": {"code": -500, "error": str(e)}}


# --- MK Network API v3 Client ---

class MKNetworkClient:
    """Client for MK Network API v3 (https://v1mknetwork.com/api/v3/public)."""

    def __init__(self, api_key: str):
        self.base_url = MKNETWORK_BASE_URL.rstrip("/")
        self.headers = {
            "mknetwork-key": api_key,
            "Content-Type": "application/json",
        }
        self.client = httpx.AsyncClient(
            follow_redirects=True,
            timeout=6.0,
            limits=httpx.Limits(max_keepalive_connections=50, max_connections=200),
        )

    async def whoami(self) -> dict:
        """GET /whoami — Check key, account details, rate limit, and activity."""
        try:
            response = await self.client.get(
                f"{self.base_url}/whoami",
                headers=self.headers,
            )
            if response.status_code != 200:
                logging.warning(f"[mknetwork v3 whoami] HTTP {response.status_code}: {response.text[:200]}")
                return {"meta": {"code": response.status_code, "status": "error"}}
            return response.json()
        except Exception as e:
            logging.error(f"[mknetwork v3 whoami] Request error: {e}")
            return {"meta": {"code": -500, "status": "error", "error": str(e)}}

    async def get_access_list(
        self,
        limit: int = 500,
        offset: int = 0,
        country: str = None,
        operator: str = None,
        q: str = None,
        health: str = None,
    ) -> dict:
        """GET /access_list — Available countries / operators / ranges (limit <= 500)."""
        params: dict = {"limit": min(limit, 500), "offset": offset}
        if country:
            params["country"] = country
        if operator:
            params["operator"] = operator
        if q:
            params["q"] = q
        if health:
            params["health"] = health

        try:
            response = await self.client.get(
                f"{self.base_url}/access_list",
                headers=self.headers,
                params=params,
            )
            if response.status_code != 200:
                logging.warning(f"[mknetwork v3 access_list] HTTP {response.status_code}: {response.text[:200]}")
                return {"meta": {"code": response.status_code, "status": "error"}}
            data = response.json()
            if isinstance(data, dict):
                meta = data.get("meta") if isinstance(data.get("meta"), dict) else {}
                raw_code = meta.get("code", data.get("code"))
                status_str = str(meta.get("status") or data.get("status") or "").lower()
                if raw_code is None and status_str in ("success", "ok", "") and (
                    "data" in data or "rows" in data or "items" in data or "ranges" in data
                ):
                    meta["code"] = 200
                data["meta"] = meta
                return data
            if isinstance(data, list):
                return {"meta": {"code": 200, "status": "success"}, "data": data}
            return {"meta": {"code": -500, "status": "error"}}
        except Exception as e:
            logging.error(f"[mknetwork v3 access_list] Request error: {e}")
            return {"meta": {"code": -500, "status": "error", "error": str(e)}}

    async def get_number(self, range_val: str) -> dict:
        """POST /getnum/number — Reserve a number for 15 min with body {"range": "23276345XXX"}."""
        clean_range = (range_val or "").strip()
        payload = {"range": clean_range}
        try:
            response = await self.client.post(
                f"{self.base_url}/getnum/number",
                headers=self.headers,
                json=payload,
            )
            print(f"MKNetwork v3 /getnum/number Response [{response.status_code}]: {response.text}")
            if response.status_code != 200:
                return {
                    "meta": {"code": response.status_code, "status": "error"},
                    "message": response.text[:200],
                }
            data = response.json()
            if isinstance(data, dict):
                meta = data.get("meta") if isinstance(data.get("meta"), dict) else {}
                raw_code = meta.get("code", data.get("code"))
                status_str = str(meta.get("status") or data.get("status") or "").lower()
                if raw_code is None and (status_str in ("success", "ok", "") or data.get("success") is True):
                    if "data" in data or "number" in data or "full_number" in data:
                        meta["code"] = 200
                data["meta"] = meta
            return data
        except Exception as e:
            print(f"MKNetwork v3 /getnum/number Exception: {e}")
            return {"meta": {"code": -500, "status": "error", "error": str(e)}}

    async def check_status(self, request_ids: list[int]) -> dict:
        """POST /check/status — Poll status + SMS of pending numbers (batch 1-100 IDs)."""
        if not request_ids:
            return {"meta": {"code": 200, "status": "success"}, "data": {"results": []}}
        try:
            payload = {"request_ids": [int(rid) for rid in request_ids[:100]]}
            response = await self.client.post(
                f"{self.base_url}/check/status",
                headers=self.headers,
                json=payload,
            )
            if response.status_code != 200:
                logging.warning(f"[mknetwork v3 check/status] HTTP {response.status_code}: {response.text[:200]}")
                return {"meta": {"code": response.status_code, "status": "error"}}
            return response.json()
        except Exception as e:
            logging.error(f"[mknetwork v3 check/status] Request error: {e}")
            return {"meta": {"code": -500, "status": "error", "error": str(e)}}


# --- Zenex API Client ---

class ZenexClient:
    def __init__(self, api_key: str):
        self.core_base_url = ZENEX_CORE_BASE_URL.rstrip("/")
        self.web_base_url = ZENEX_WEB_BASE_URL.rstrip("/")
        self.headers = {
            "mapikey": api_key,
            "Content-Type": "application/json",
        }
        self.client = httpx.AsyncClient(
            follow_redirects=True,
            timeout=6.0,
            limits=httpx.Limits(max_keepalive_connections=50, max_connections=200),
        )

    async def get_active_ranges(self) -> dict:
        try:
            response = await self.client.get(
                f"{self.core_base_url}/v1/active-ranges",
                headers=self.headers,
            )
            if response.status_code != 200:
                logging.warning(f"[zenex active-ranges] HTTP {response.status_code}: {response.text[:200]}")
                return {"success": False, "meta": {"code": response.status_code}}
            return response.json()
        except Exception as e:
            logging.error(f"[zenex active-ranges] Request error: {e}")
            return {"success": False, "meta": {"code": -500, "error": str(e)}}

    async def get_number(self, range_val: str, is_national: bool = False, remove_plus: bool = False) -> dict:
        try:
            payload = {
                "range": range_val,
                "is_national": is_national,
                "remove_plus": remove_plus,
            }
            response = await self.client.post(
                f"{self.core_base_url}/v1/getnum",
                headers=self.headers,
                json=payload,
            )
            print(f"Zenex getnum Response [{response.status_code}]: {response.text}")
            if response.status_code != 200:
                return {"meta": {"code": response.status_code, "status": "error"}}
            return response.json()
        except Exception as e:
            print(f"Zenex getnum Exception: {e}")
            return {"meta": {"code": -500, "status": "error", "error": str(e)}}

    async def get_numsuccess_info(self) -> dict:
        try:
            response = await self.client.get(
                f"{self.core_base_url}/v1/numsuccess/info",
                headers=self.headers,
            )
            if response.status_code != 200:
                logging.warning(f"[zenex numsuccess/info] HTTP {response.status_code}: {response.text[:200]}")
                return {"meta": {"code": response.status_code, "status": "error"}}
            return response.json()
        except Exception as e:
            logging.error(f"[zenex numsuccess/info] Request error: {e}")
            return {"meta": {"code": -500, "status": "error", "error": str(e)}}


# --- SL Virtual Number API Client ---

class SLVirtualNumberClient:
    def __init__(self, api_key: str):
        self.base_url = SLV_BASE_URL.rstrip("/")
        self.headers = {
            "X-API-KEY": api_key,
            "Content-Type": "application/json",
        }
        self.client = httpx.AsyncClient(
            follow_redirects=True,
            timeout=6.0,
            limits=httpx.Limits(max_keepalive_connections=50, max_connections=200),
        )

    async def get_number(
        self,
        range_val: str,
        service: str = "WhatsApp",
        tag: str = None,
        country_code: str = None,
    ) -> dict:
        try:
            payload: dict = {"rangePrefix": range_val, "service": service}
            if tag:
                payload["tag"] = tag
            if country_code:
                payload["countryCode"] = country_code

            response = await self.client.post(
                f"{self.base_url}/api/v1/developer/rent",
                headers=self.headers,
                json=payload,
            )
            print(f"SLVirtual rent Response [{response.status_code}]: {response.text}")
            if response.status_code != 200:
                return {"status": "error", "message": f"HTTP {response.status_code}"}
            return response.json()
        except Exception as e:
            print(f"SLVirtual rent Exception: {e}")
            return {"status": "error", "message": str(e)}

    async def check_status(self, rental_id: str) -> dict:
        try:
            response = await self.client.get(
                f"{self.base_url}/api/v1/developer/check-otp/{rental_id}",
                headers=self.headers,
            )
            if response.status_code != 200:
                return {"status": "error", "message": f"HTTP {response.status_code}"}
            return response.json()
        except Exception as e:
            return {"status": "error", "message": str(e)}

    async def get_balance(self) -> dict:
        try:
            response = await self.client.get(
                f"{self.base_url}/api/v1/developer/balance",
                headers=self.headers,
            )
            if response.status_code != 200:
                return {"status": "error", "message": f"HTTP {response.status_code}"}
            return response.json()
        except Exception as e:
            return {"status": "error", "message": str(e)}


zebrasms_client = ZebraSMSClient(ZEBRASMS_API_KEY) if ZEBRASMS_API_KEY else None
mknetwork_client = MKNetworkClient(MKNETWORK_API_KEY) if MKNETWORK_API_KEY else None
zenex_client = ZenexClient(ZENEX_API_KEY) if ZENEX_API_KEY else None
slv_client = SLVirtualNumberClient(SLV_API_KEY) if SLV_API_KEY else None


# --- AXMIR SMS API Client ---

class AxmirSMSClient:
    """Client for AXMIR SMS API (https://axnumberserver.shop/number/api)."""

    def __init__(self, api_key: str):
        self.api_key = api_key
        self.base_url = AXMIR_BASE_URL.rstrip("/")
        self.headers = {"Content-Type": "application/json"}
        self.client = httpx.AsyncClient(
            follow_redirects=True,
            timeout=6.0,
            limits=httpx.Limits(max_keepalive_connections=50, max_connections=200),
        )

    async def get_live_access(self) -> dict:
        """GET /liveaccess?api_key=..."""
        try:
            response = await self.client.get(
                f"{self.base_url}/liveaccess",
                params={"api_key": self.api_key},
            )
            if response.status_code != 200:
                logging.warning(f"[axmir liveaccess] HTTP {response.status_code}: {response.text[:200]}")
                return {"status": "error", "data": {"services": []}}
            return response.json()
        except Exception as e:
            logging.error(f"[axmir liveaccess] Request error: {e}")
            return {"status": "error", "data": {"services": []}}

    async def get_number(self, rid: str) -> dict:
        """POST /getnumber with {"api_key": ..., "rid": ...}."""
        try:
            payload = {"api_key": self.api_key, "rid": str(rid).strip()}
            response = await self.client.post(
                f"{self.base_url}/getnumber",
                headers=self.headers,
                json=payload,
            )
            print(f"AxmirSMS getnumber Response [{response.status_code}]: {response.text}")
            if response.status_code != 200:
                return {"status": "error", "message": f"HTTP {response.status_code}"}
            return response.json()
        except Exception as e:
            print(f"AxmirSMS getnumber Exception: {e}")
            return {"status": "error", "message": str(e)}

    async def check_otp(self, number: str) -> dict:
        """GET /otp?number={phone}."""
        digits = re.sub(r"\D", "", str(number or ""))
        if not digits:
            return {"status": "error"}
        try:
            response = await self.client.get(
                f"{self.base_url}/otp",
                params={"number": digits},
            )
            if response.status_code != 200:
                return {"status": "error"}
            return response.json()
        except Exception as e:
            logging.error(f"[axmir otp] Request error for {digits}: {e}")
            return {"status": "error"}

    async def get_success_otp(self) -> dict:
        """GET /success_otp?api_key=..."""
        try:
            response = await self.client.get(
                f"{self.base_url}/success_otp",
                params={"api_key": self.api_key},
            )
            if response.status_code != 200:
                return {"status": "error", "otps": []}
            return response.json()
        except Exception as e:
            logging.error(f"[axmir success_otp] Request error: {e}")
            return {"status": "error", "otps": []}


axmir_client = AxmirSMSClient(AXMIR_API_KEY) if AXMIR_API_KEY else None

# --- 6TH PROVIDER: CNIPRN (.txt Pool + CDR Poller + Supabase Sync) ---
import hashlib
import sqlite3

CNIPRN_API_URL = os.getenv("CNIPRN_API_URL", os.getenv("API_URL", "https://cniprn.cc/api/messages/cdr")).strip(" '\"")
CNIPRN_API_TOKEN = os.getenv("CNIPRN_API_TOKEN", os.getenv("API_TOKEN", "CN-G1ERUI81")).strip(" '\"")
_cniprn_limit_raw = os.getenv("CNIPRN_POLL_LIMIT", os.getenv("POLL_LIMIT", "50")).strip(" '\"")
CNIPRN_POLL_LIMIT = int(_cniprn_limit_raw) if _cniprn_limit_raw.isdigit() else 50
CNIPRN_DB_NAME = os.getenv("CNIPRN_DB_NAME", os.getenv("DB_NAME", "otp_bot.db")).strip(" '\"")
CNIPRN_NUMBERS_TABLE = os.getenv("CNIPRN_NUMBERS_TABLE", "cniprn_numbers").strip(" '\"")
CNIPRN_OTPS_TABLE = os.getenv("CNIPRN_OTPS_TABLE", "cniprn_processed_otps").strip(" '\"")


def cniprn_init_db() -> None:
    conn = sqlite3.connect(CNIPRN_DB_NAME)
    c = conn.cursor()
    c.execute(
        """
        CREATE TABLE IF NOT EXISTS numbers (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            phone_number TEXT UNIQUE NOT NULL,
            service TEXT DEFAULT 'General',
            country TEXT DEFAULT 'Unknown',
            status TEXT DEFAULT 'available',
            allocated_to INTEGER,
            allocated_at TIMESTAMP
        )
        """
    )
    c.execute(
        """
        CREATE TABLE IF NOT EXISTS processed_otps (
            msg_id TEXT PRIMARY KEY
        )
        """
    )
    c.execute("PRAGMA table_info(numbers)")
    cols = {row[1] for row in c.fetchall()}
    if "service" not in cols:
        c.execute("ALTER TABLE numbers ADD COLUMN service TEXT DEFAULT 'General'")
    if "country" not in cols:
        c.execute("ALTER TABLE numbers ADD COLUMN country TEXT DEFAULT 'Unknown'")
    conn.commit()
    conn.close()


def cniprn_build_msg_id(recipient_number: str, sender: str, otp_text: str, state: str) -> str:
    raw = f"{recipient_number}|{sender}|{otp_text}|{state}".encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def sb_sync_numbers(rows: list[dict]) -> None:
    if not supabase or not rows:
        return
    try:
        supabase.table(CNIPRN_NUMBERS_TABLE).upsert(rows, on_conflict="phone_number").execute()
    except Exception as e:
        logging.debug(f"[cniprn supabase] sync_numbers skipped/error: {e}")


def sb_pull_available_numbers() -> list[dict]:
    if not supabase:
        return []
    try:
        res = (
            supabase.table(CNIPRN_NUMBERS_TABLE)
            .select("phone_number,service,country,status,allocated_to")
            .eq("status", "available")
            .execute()
        )
        data = getattr(res, "data", None) or []
        return [r for r in data if isinstance(r, dict)]
    except Exception as e:
        logging.debug(f"[cniprn supabase] pull_available skipped/error: {e}")
        return []


def sb_mark_allocated(phone_number: str, user_id: int) -> None:
    if not supabase:
        return
    try:
        supabase.table(CNIPRN_NUMBERS_TABLE).update(
            {"status": "allocated", "allocated_to": int(user_id)}
        ).eq("phone_number", str(phone_number)).execute()
    except Exception as e:
        logging.debug(f"[cniprn supabase] mark_allocated skipped/error: {e}")


def sb_mark_used(phone_number: str) -> None:
    if not supabase:
        return
    try:
        supabase.table(CNIPRN_NUMBERS_TABLE).update(
            {"status": "used", "allocated_to": None}
        ).eq("phone_number", str(phone_number)).execute()
    except Exception as e:
        logging.debug(f"[cniprn supabase] mark_used skipped/error: {e}")


def sb_is_otp_processed(msg_id: str) -> bool:
    if not supabase or not msg_id:
        return False
    try:
        res = supabase.table(CNIPRN_OTPS_TABLE).select("msg_id").eq("msg_id", msg_id).limit(1).execute()
        return bool(getattr(res, "data", None))
    except Exception as e:
        logging.debug(f"[cniprn supabase] is_otp_processed skipped/error: {e}")
        return False


def sb_mark_otp_processed(msg_id: str) -> None:
    if not supabase or not msg_id:
        return
    try:
        supabase.table(CNIPRN_OTPS_TABLE).upsert({"msg_id": msg_id}).execute()
    except Exception as e:
        logging.debug(f"[cniprn supabase] mark_otp_processed skipped/error: {e}")


def cniprn_import_txt_lines(lines: list[str], service_name: str, country_name: str) -> tuple[int, int]:
    cniprn_init_db()
    added = 0
    skipped = 0
    to_sync: list[dict] = []

    conn = sqlite3.connect(CNIPRN_DB_NAME)
    c = conn.cursor()
    for raw_line in lines:
        clean_num = re.sub(r"\D", "", str(raw_line or ""))
        if not clean_num:
            continue
        try:
            c.execute(
                "INSERT INTO numbers (phone_number, service, country, status) VALUES (?, ?, ?, 'available')",
                (clean_num, service_name, country_name),
            )
            added += 1
            to_sync.append({
                "phone_number": clean_num,
                "service": service_name,
                "country": country_name,
                "status": "available",
                "allocated_to": None,
            })
        except sqlite3.IntegrityError:
            skipped += 1
    conn.commit()
    conn.close()

    if to_sync:
        sb_sync_numbers(to_sync)
    return added, skipped


def sb_delete_cniprn_batch(service: str, country: str) -> None:
    if not supabase:
        return
    try:
        supabase.table(CNIPRN_NUMBERS_TABLE).delete().eq("service", service).eq("country", country).execute()
    except Exception as e:
        logging.debug(f"[cniprn supabase] delete_batch skipped/error: {e}")


def sb_clear_all_cniprn() -> None:
    if not supabase:
        return
    try:
        supabase.table(CNIPRN_NUMBERS_TABLE).delete().neq("phone_number", "").execute()
    except Exception as e:
        logging.debug(f"[cniprn supabase] clear_all skipped/error: {e}")


def cniprn_get_batches() -> list[tuple[str, str, int, int]]:
    cniprn_init_db()
    conn = sqlite3.connect(CNIPRN_DB_NAME)
    c = conn.cursor()
    c.execute(
        "SELECT COALESCE(service, 'General'), COALESCE(country, 'Unknown'), "
        "COUNT(*), SUM(CASE WHEN status = 'available' THEN 1 ELSE 0 END) "
        "FROM numbers GROUP BY service, country ORDER BY service, country"
    )
    rows = c.fetchall()
    conn.close()

    merged: dict[tuple[str, str], list[int]] = {}
    for srv, cntry, tot, avail in rows:
        merged[(str(srv or "General"), str(cntry or "Unknown"))] = [int(tot or 0), int(avail or 0)]

    if supabase:
        try:
            res = supabase.table(CNIPRN_NUMBERS_TABLE).select("service,country,status").execute()
            sb_rows = getattr(res, "data", None) or []
            seen_sqlite = set(merged.keys())
            for r in sb_rows:
                if not isinstance(r, dict):
                    continue
                srv = str(r.get("service") or "General").strip() or "General"
                cntry = str(r.get("country") or "Unknown").strip() or "Unknown"
                key = (srv, cntry)
                if key not in seen_sqlite:
                    bucket = merged.setdefault(key, [0, 0])
                    bucket[0] += 1
                    if str(r.get("status") or "").lower() == "available":
                        bucket[1] += 1
        except Exception as e:
            logging.debug(f"[cniprn supabase] get_batches skipped/error: {e}")

    return [(k[0], k[1], v[0], v[1]) for k, v in merged.items()]


def cniprn_delete_batch(service: str, country: str) -> int:
    cniprn_init_db()
    conn = sqlite3.connect(CNIPRN_DB_NAME)
    c = conn.cursor()
    c.execute("DELETE FROM numbers WHERE service = ? AND country = ?", (service, country))
    deleted = c.rowcount
    conn.commit()
    conn.close()
    sb_delete_cniprn_batch(service, country)
    return max(0, int(deleted or 0))


def cniprn_clear_all() -> int:
    cniprn_init_db()
    conn = sqlite3.connect(CNIPRN_DB_NAME)
    c = conn.cursor()
    c.execute("DELETE FROM numbers")
    deleted = c.rowcount
    conn.commit()
    conn.close()
    sb_clear_all_cniprn()
    return max(0, int(deleted or 0))


def cniprn_get_available_groups() -> list[tuple[str, str, str, int]]:
    cniprn_init_db()
    conn = sqlite3.connect(CNIPRN_DB_NAME)
    c = conn.cursor()
    c.execute(
        "SELECT service, country, MIN(phone_number), COUNT(*) "
        "FROM numbers WHERE status = 'available' "
        "GROUP BY service, country"
    )
    rows = c.fetchall()
    conn.close()

    seen_pairs = {(str(r[0] or "General"), str(r[1] or "Unknown")) for r in rows}
    extra_counts: dict[tuple[str, str], list] = {}
    for sb_row in sb_pull_available_numbers():
        srv = str(sb_row.get("service") or "General").strip() or "General"
        cntry = str(sb_row.get("country") or "Unknown").strip() or "Unknown"
        num_clean = re.sub(r"\D", "", str(sb_row.get("phone_number") or ""))
        if not num_clean:
            continue
        pair = (srv, cntry)
        if pair not in seen_pairs:
            bucket = extra_counts.setdefault(pair, [num_clean[:5], 0])
            bucket[1] += 1

    merged: list[tuple[str, str, str, int]] = []
    for srv, cntry, sample_num, cnt in rows:
        prefix = re.sub(r"\D", "", str(sample_num or ""))[:5] or "0"
        merged.append((str(srv or "General"), str(cntry or "Unknown"), prefix, int(cnt or 0)))
    for (srv, cntry), (prefix, cnt) in extra_counts.items():
        merged.append((srv, cntry, prefix, int(cnt)))
    return merged


_cniprn_alloc_lock = threading.Lock()


def cniprn_allocate_number_sync(service: str, country: str, user_id: int | None = None) -> tuple[str, str, str] | None:
    with _cniprn_alloc_lock:
        cniprn_init_db()
        conn = sqlite3.connect(CNIPRN_DB_NAME)
        c = conn.cursor()

        if user_id is not None:
            c.execute(
                "SELECT id, phone_number FROM numbers WHERE allocated_to = ? AND status = 'allocated'",
                (user_id,),
            )
            for prev_id, prev_phone in c.fetchall():
                c.execute("UPDATE numbers SET status = 'used', allocated_to = NULL WHERE id = ?", (prev_id,))
                sb_mark_used(str(prev_phone))

        srv_clean = (service or "General").strip()
        cnt_clean = (country or "Unknown").strip()
        canon_cnt, _ = auto_detect_country_and_flag(cnt_clean, "")

        c.execute(
            "SELECT id, phone_number, service, country FROM numbers "
            "WHERE status = 'available' AND LOWER(TRIM(service)) = LOWER(?) "
            "AND (LOWER(TRIM(country)) = LOWER(?) OR LOWER(TRIM(country)) = LOWER(?)) "
            "ORDER BY id ASC LIMIT 1",
            (srv_clean, cnt_clean, canon_cnt),
        )
        row = c.fetchone()

        if not row:
            conn.commit()
            conn.close()
            return None

        num_id, phone_digits, srv_val, cnt_val = row
        clean_digits = re.sub(r"\D", "", str(phone_digits or ""))
        c.execute(
            "UPDATE numbers SET status = 'allocated', allocated_to = ?, allocated_at = CURRENT_TIMESTAMP WHERE id = ?",
            (user_id, num_id),
        )
        conn.commit()
        conn.close()

        if user_id is not None:
            sb_mark_allocated(clean_digits, user_id)
        formatted_num = f"+{clean_digits}" if clean_digits else str(phone_digits)
        return clean_digits, formatted_num, str(cnt_val or canon_cnt or cnt_clean or "Unknown")


def cniprn_lookup_allocated_user(recipient_digits: str) -> tuple[int, str] | None:
    clean_target = re.sub(r"\D", "", str(recipient_digits or ""))
    if not clean_target:
        return None
    for info in active_allocations.values():
        if info.get("provider") == "cniprn":
            alloc_digits = re.sub(r"\D", "", str(info.get("number") or ""))
            if alloc_digits and alloc_digits == clean_target and info.get("chat_id"):
                return int(info["chat_id"]), str(info.get("service") or "General")

    cniprn_init_db()
    conn = sqlite3.connect(CNIPRN_DB_NAME)
    c = conn.cursor()
    c.execute(
        "SELECT allocated_to, service FROM numbers WHERE phone_number = ? AND status = 'allocated' LIMIT 1",
        (clean_target,),
    )
    row = c.fetchone()
    conn.close()
    if row and row[0]:
        return int(row[0]), str(row[1] or "General")
    return None


async def global_cniprn_poller(app):
    cniprn_init_db()
    headers = {
        "X-API-Token": CNIPRN_API_TOKEN,
        "Accept": "application/json",
    }
    params = {
        "limit": CNIPRN_POLL_LIMIT,
    }

    while True:
        try:
            if CNIPRN_API_URL and CNIPRN_API_TOKEN:
                async with httpx.AsyncClient(timeout=15.0) as client:
                    resp = await client.get(CNIPRN_API_URL, headers=headers, params=params)
                if resp.status_code != 200:
                    logging.warning(f"[cniprn cdr] HTTP {resp.status_code}: {resp.text[:200]}")
                else:
                    try:
                        payload = resp.json()
                    except Exception as parse_err:
                        logging.error(f"[cniprn cdr] JSON parse error ({parse_err}): {resp.text[:200]}")
                        payload = []

                    messages = (
                        payload
                        if isinstance(payload, list)
                        else payload.get("data", payload.get("messages", []))
                        if isinstance(payload, dict)
                        else []
                    )

                    if isinstance(messages, list):
                        conn = sqlite3.connect(CNIPRN_DB_NAME)
                        c = conn.cursor()

                        for msg in messages:
                            if not isinstance(msg, dict):
                                continue

                            state = str(msg.get("state") or "").strip().lower()
                            recipient_digits = re.sub(r"\D", "", str(msg.get("number") or ""))
                            otp_text = decode_garbled_sms(str(msg.get("content") or "")).strip()
                            sender = str(msg.get("cli") or msg.get("cllr") or "Unknown").strip() or "Unknown"

                            if not recipient_digits or not otp_text:
                                continue
                            if state and state not in ("success", "delivered"):
                                continue

                            msg_id = cniprn_build_msg_id(recipient_digits, sender, otp_text, state)
                            c.execute("SELECT 1 FROM processed_otps WHERE msg_id = ?", (msg_id,))
                            if c.fetchone() or sb_is_otp_processed(msg_id):
                                continue

                            match = cniprn_lookup_allocated_user(recipient_digits)
                            if not match:
                                continue

                            target_user_id, service_label = match
                            target_num = f"+{recipient_digits}"
                            otp_code = extract_code(otp_text)

                            alloc_info = None
                            for info in active_allocations.values():
                                if info.get("provider") == "cniprn":
                                    if re.sub(r"\D", "", str(info.get("number") or "")) == recipient_digits:
                                        alloc_info = info
                                        break

                            if not alloc_info:
                                c_name, flag_icon = auto_detect_country_and_flag("", target_num)
                                alloc_info = {
                                    "chat_id": target_user_id,
                                    "country": c_name,
                                    "flag": flag_icon,
                                    "number": target_num,
                                    "provider": "cniprn",
                                    "service": service_label,
                                    "request_id": None,
                                    "rental_id": None,
                                    "first_name": "",
                                    "tag": "CNIPRN",
                                }

                            try:
                                await dispatch_otp(
                                    app,
                                    alloc_info,
                                    target_num,
                                    otp_code,
                                    sender,
                                    otp_text,
                                )
                                c.execute(
                                    "INSERT OR IGNORE INTO processed_otps (msg_id) VALUES (?)",
                                    (msg_id,),
                                )
                                conn.commit()
                                sb_mark_otp_processed(msg_id)
                            except Exception as send_err:
                                logging.error(f"[cniprn cdr] Failed dispatch to {target_user_id}: {send_err}")

                        conn.close()
        except Exception as e:
            logging.error(f"[cniprn cdr] Poller error: {e}")

        await asyncio.sleep(10.0)


async def handle_cniprn_upload_flow(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    msg = update.message
    if not msg:
        return False

    ud = context.user_data if isinstance(context.user_data, dict) else {}
    step = ud.get("cniprn_upload_step")
    if not step:
        return False

    user_id = msg.from_user.id if msg.from_user else None
    if ADMIN_ID != 0 and user_id != ADMIN_ID:
        ud.pop("cniprn_upload_step", None)
        await msg.reply_text("⛔ Access denied.")
        return True

    if step == "service":
        service_name = (msg.text or "").strip()
        if not service_name:
            await msg.reply_text("⚠️ Send a valid service name (e.g., `Facebook` or `WhatsApp`).", parse_mode="Markdown")
            return True
        ud["cniprn_upload_service"] = service_name
        ud["cniprn_upload_step"] = "country"
        await msg.reply_text(
            f"✅ Service: **{service_name}**\n\nStep 2 of 3: Send the **country** name (e.g., `Italy`).",
            parse_mode="Markdown",
        )
        return True

    if step == "country":
        country_name = (msg.text or "").strip()
        if not country_name:
            await msg.reply_text("⚠️ Send a valid country name (e.g., `Italy`).", parse_mode="Markdown")
            return True
        ud["cniprn_upload_country"] = country_name
        ud["cniprn_upload_step"] = "file"
        await msg.reply_text(
            f"✅ Country: **{country_name}**\n\nStep 3 of 3: Send the **.txt file** (one number per line).",
            parse_mode="Markdown",
        )
        return True

    if step == "file":
        doc = msg.document
        if not doc or not (doc.file_name or "").lower().endswith(".txt"):
            await msg.reply_text("⚠️ Please send a valid `.txt` document.", parse_mode="Markdown")
            return True

        tg_file = await doc.get_file()
        raw_bytes = await tg_file.download_as_bytearray()
        lines = raw_bytes.decode("utf-8-sig", errors="ignore").splitlines()

        srv_name = ud.get("cniprn_upload_service", "General")
        cnt_name = ud.get("cniprn_upload_country", "Unknown")

        added, skipped = await asyncio.to_thread(cniprn_import_txt_lines, lines, srv_name, cnt_name)
        ud.pop("cniprn_upload_step", None)
        ud.pop("cniprn_upload_service", None)
        ud.pop("cniprn_upload_country", None)
        invalidate_liveaccess_cache()
        await get_live_and_managed_ranges(force_refresh=True)

        await msg.reply_text(
            "✅ **CNIPRN `.txt` Upload Complete!**\n"
            f"📌 **Service:** `{srv_name}`\n"
            f"🌍 **Country:** `{cnt_name}`\n"
            f"➕ **Added:** `{added}`\n"
            f"⏭ **Duplicates/Skipped:** `{skipped}`",
            parse_mode="Markdown",
            reply_markup=get_main_keyboard(),
        )
        return True

    return False



# --- BASHA PROVIDER (Supabase-Backed Number Pool + /api/legacy/recent-sms Poller) ---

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
        self.client = httpx.AsyncClient(
            follow_redirects=True,
            timeout=httpx.Timeout(12.0, connect=8.0),
            limits=httpx.Limits(max_keepalive_connections=20, max_connections=50),
        )

    async def get_numbers(self) -> list[str]:
        """GET /api/legacy/numbers — Numbers currently held on the Basha account."""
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
        """GET /api/legacy/recent-sms — Newest messages across all held numbers."""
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

# In-memory mirror synced with Supabase so Render restarts reload persisted pool immediately
_basha_local_pool: dict[str, dict] = {}
_basha_seen_msg_ids: set[str] = set()


def basha_build_msg_id(dest_number: str, message_text: str, timestamp: str) -> str:
    raw = f"{dest_number}|{message_text}|{timestamp}".encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


_basha_pool_lock = threading.Lock()


def _normalize_basha_service_and_country(service_name: str, country_name: str, sample_num: str = "") -> tuple[str, str]:
    srv = (service_name or "General").strip() or "General"
    raw_cnt = (country_name or "").strip()
    canon_cnt, _ = auto_detect_country_and_flag(raw_cnt, sample_num)
    cnt = canon_cnt if (canon_cnt and canon_cnt != "Unknown") else (raw_cnt or "Unknown")
    return srv, cnt


def basha_sb_sync_numbers(rows: list[dict]) -> None:
    if not rows:
        return
    for r in rows:
        num_k = re.sub(r"\D", "", str(r.get("phone_number") or ""))
        if num_k:
            srv_norm, cnt_norm = _normalize_basha_service_and_country(
                str(r.get("service") or "General"),
                str(r.get("country") or "Unknown"),
                num_k,
            )
            _basha_local_pool[num_k] = {
                "phone_number": num_k,
                "service": srv_norm,
                "country": cnt_norm,
                "status": str(r.get("status") or "available"),
                "allocated_to": r.get("allocated_to"),
            }
    if not supabase:
        return
    try:
        # Chunk upserts in batches of 500 to avoid PostgREST payload limits on large uploads
        for i in range(0, len(rows), 500):
            chunk = rows[i:i + 500]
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

            _basha_local_pool.clear()
            for r in all_rows:
                num_k = re.sub(r"\D", "", str(r.get("phone_number") or ""))
                if num_k:
                    srv_norm, cnt_norm = _normalize_basha_service_and_country(
                        str(r.get("service") or "General"),
                        str(r.get("country") or "Unknown"),
                        num_k,
                    )
                    _basha_local_pool[num_k] = {
                        "phone_number": num_k,
                        "service": srv_norm,
                        "country": cnt_norm,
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


def basha_sb_mark_used(phone_number: str) -> None:
    clean_num = re.sub(r"\D", "", str(phone_number or ""))
    if not clean_num:
        return
    if clean_num in _basha_local_pool:
        _basha_local_pool[clean_num]["status"] = "used"
        _basha_local_pool[clean_num]["allocated_to"] = None
    if not supabase:
        return
    try:
        supabase.table(BASHA_NUMBERS_TABLE).update(
            {"status": "used", "allocated_to": None}
        ).eq("phone_number", clean_num).execute()
    except Exception as e:
        logging.warning(f"[basha supabase] mark_used failed: {e}")


def basha_sb_is_otp_processed(msg_id: str) -> bool:
    if not msg_id:
        return False
    if msg_id in _basha_seen_msg_ids:
        return True
    if not supabase:
        return False
    try:
        res = supabase.table(BASHA_OTPS_TABLE).select("msg_id").eq("msg_id", msg_id).limit(1).execute()
        if bool(getattr(res, "data", None)):
            _basha_seen_msg_ids.add(msg_id)
            return True
        return False
    except Exception as e:
        logging.warning(f"[basha supabase] is_otp_processed failed: {e}")
        return False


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


def basha_import_lines(lines: list[str], service_name: str, country_name: str) -> tuple[int, int]:
    existing_rows = basha_sb_pull_all_numbers(force_remote=True)
    with _basha_pool_lock:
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

            # Support optional "number | country" or "country | number" or plain number per line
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
            to_sync.append({
                "phone_number": clean_num,
                "service": srv_clean,
                "country": resolved_cnt,
                "status": "available",
                "allocated_to": None,
            })

        if to_sync:
            basha_sb_sync_numbers(to_sync)
        return added, skipped


def basha_get_batches() -> list[tuple[str, str, int, int]]:
    rows = basha_sb_pull_all_numbers(force_remote=True)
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
    rows = basha_sb_pull_all_numbers(force_remote=True)
    with _basha_pool_lock:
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
    rows = basha_sb_pull_all_numbers(force_remote=True)
    with _basha_pool_lock:
        count = len(rows)
        _basha_local_pool.clear()
        if supabase:
            try:
                supabase.table(BASHA_NUMBERS_TABLE).delete().neq("phone_number", "").execute()
            except Exception as e:
                logging.warning(f"[basha supabase] clear_all failed: {e}")
        return count


def basha_get_available_groups() -> list[tuple[str, str, str, int]]:
    rows = basha_sb_pull_all_numbers()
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
            # Use full country-prefix digits (up to 6 digits) so distinct countries never collide on range
            grouped[pair] = [num_clean[:6] or "0", 0]
        grouped[pair][1] += 1
    return [(k[0], k[1], v[0], v[1]) for k, v in sorted(grouped.items())]


def basha_allocate_number_sync(service: str, country: str, user_id: int | None = None) -> tuple[str, str, str] | None:
    with _basha_pool_lock:
        rows = basha_sb_pull_all_numbers()
        available = [r for r in rows if str(r.get("status") or "").lower() == "available"]

        srv_clean = (service or "General").strip().lower()
        cnt_clean = (country or "Unknown").strip().lower()
        canon_cnt, _ = auto_detect_country_and_flag(country, "")
        canon_cnt_lower = (canon_cnt or "").strip().lower()

        chosen = next(
            (
                r for r in available
                if str(r.get("service") or "").strip().lower() == srv_clean
                and str(r.get("country") or "").strip().lower() in (cnt_clean, canon_cnt_lower)
            ),
            None,
        )
        if not chosen:
            return None

        clean_digits = re.sub(r"\D", "", str(chosen.get("phone_number") or ""))
        cnt_val = str(chosen.get("country") or canon_cnt or country or "Unknown")
        basha_sb_mark_allocated(clean_digits, user_id)
        formatted_num = f"+{clean_digits}" if clean_digits else str(chosen.get("phone_number"))
        return clean_digits, formatted_num, cnt_val


def basha_lookup_allocated_user(recipient_digits: str) -> tuple[int, str, dict | None] | None:
    clean_target = re.sub(r"\D", "", str(recipient_digits or ""))
    if not clean_target:
        return None

    for info in active_allocations.values():
        if info.get("provider") == "basha":
            alloc_digits = re.sub(r"\D", "", str(info.get("number") or ""))
            if alloc_digits and alloc_digits == clean_target and info.get("chat_id"):
                return int(info["chat_id"]), str(info.get("service") or "General"), info

    # Fallback lookup in Supabase-persisted pool (survives Render restarts!)
    for r in basha_sb_pull_all_numbers():
        if str(r.get("status") or "").lower() == "allocated":
            num_d = re.sub(r"\D", "", str(r.get("phone_number") or ""))
            if num_d == clean_target and r.get("allocated_to"):
                return int(r["allocated_to"]), str(r.get("service") or "General"), None
    return None


async def global_basha_poller(app):
    """Polls Basha GET /api/legacy/recent-sms and routes OTPs to active user allocations."""
    await asyncio.to_thread(basha_sb_pull_all_numbers, True)
    first_run = True

    while True:
        try:
            if basha_client and BASHA_TOKEN:
                # On first startup after Render restart, look back 2 hours; afterward default 1 hour
                messages = await basha_client.get_recent_sms(limit=100, hours=2 if first_run else None)
                first_run = False

                for msg in messages:
                    dest_digits = re.sub(r"\D", "", str(msg.get("destination_number") or ""))
                    msg_text = decode_garbled_sms(str(msg.get("message_text") or "")).strip()
                    sender = str(msg.get("source_number") or "Basha").strip() or "Basha"
                    ts = str(msg.get("timeStamp") or "").strip()
                    iso_country = str(msg.get("country_iso_name") or "").strip()

                    if not dest_digits or not msg_text:
                        continue

                    msg_id = basha_build_msg_id(dest_digits, msg_text, ts)
                    if await asyncio.to_thread(basha_sb_is_otp_processed, msg_id):
                        continue

                    match = await asyncio.to_thread(basha_lookup_allocated_user, dest_digits)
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
                        await dispatch_otp(
                            app,
                            alloc_info,
                            target_num,
                            otp_code,
                            sender,
                            msg_text,
                        )
                        await asyncio.to_thread(basha_sb_mark_otp_processed, msg_id)
                    except Exception as send_err:
                        logging.error(f"[basha recent-sms] Failed dispatch to {target_user_id}: {send_err}")
        except Exception as e:
            logging.error(f"[basha recent-sms] Poller error: {e}")

        await asyncio.sleep(3.5)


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

    if step == "service":
        service_name = (msg.text or "").strip()
        if not service_name:
            await msg.reply_text("⚠️ Send a valid service name (e.g., `WhatsApp` or `Facebook`).", parse_mode="Markdown")
            return True
        ud["basha_upload_service"] = service_name
        ud["basha_upload_step"] = "country"
        await msg.reply_text(
            f"✅ Service: **{service_name}**\n\nStep 2 of 3: Send the **country** name (e.g., `Netherlands`).",
            parse_mode="Markdown",
        )
        return True

    if step == "country":
        country_name = (msg.text or "").strip()
        if not country_name:
            await msg.reply_text(
                "⚠️ Send a valid country name (e.g., `Netherlands`) or reply `AUTO` to auto-detect each number's country by phone prefix.",
                parse_mode="Markdown",
            )
            return True
        ud["basha_upload_country"] = country_name
        ud["basha_upload_step"] = "file_or_sync"
        await msg.reply_text(
            f"✅ Country: **{country_name}**\n\n"
            "Step 3 of 3: Send one or more **.txt files** (one number per line, or `number | Country`), paste numbers directly, or reply `SYNC_API` to import from Basha (`GET /api/legacy/numbers`).\n"
            "Send `DONE` when finished uploading.",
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
                await msg.reply_text("⚠️ `BASHA_TOKEN` is not configured in environment variables.", parse_mode="Markdown")
                return True
            lines = await basha_client.get_numbers()
            if not lines:
                await msg.reply_text("⚠️ No numbers returned from `GET /api/legacy/numbers` (or check `BASHA_TOKEN`).", parse_mode="Markdown")
                return True
        elif msg.text and any(ch.isdigit() for ch in msg.text):
            lines = msg.text.splitlines()
        else:
            await msg.reply_text(
                "⚠️ Please send a `.txt` file, paste phone numbers, reply `SYNC_API`, or send `DONE` to finish.",
                parse_mode="Markdown",
            )
            return True

        added, skipped = await asyncio.to_thread(basha_import_lines, lines, srv_name, cnt_name)
        invalidate_liveaccess_cache()
        await get_live_and_managed_ranges(force_refresh=True)

        await msg.reply_text(
            "✅ **Basha Pool Import Complete (Persisted to Supabase)!**\n"
            f"📌 **Service:** `{srv_name}`\n"
            f"🌍 **Country:** `{cnt_name}`\n"
            f"➕ **Added:** `{added}`\n"
            f"⏭ **Duplicates/Skipped:** `{skipped}`\n\n"
            "📤 *You can send another `.txt` file for this service, or send `DONE` to exit upload mode.*",
            parse_mode="Markdown",
            reply_markup=get_main_keyboard(),
        )
        return True

    return False


def _disambiguate_service_labels(raw_items: list[dict]) -> list[dict]:
    provider_label_map: dict[tuple[str, str], str] = {}
    base_provider_counts: dict[str, int] = {}

    out = []
    for item in raw_items:
        row = dict(item)
        base_srv = (row.get("service") or "").strip()
        prov = (row.get("provider") or "zebrasms").strip().lower()
        key = (base_srv, prov)

        if key not in provider_label_map:
            seen_count = base_provider_counts.get(base_srv, 0)
            if seen_count == 0:
                assigned_label = base_srv
            else:
                assigned_label = f"{base_srv} [{seen_count}]"
            provider_label_map[key] = assigned_label
            base_provider_counts[base_srv] = seen_count + 1

        row["display_service"] = provider_label_map[key]
        out.append(row)
    return out


async def _build_live_and_managed_ranges() -> list:
    per_sender_ranges = {}
    per_sender_seen = {}

    def add_range_entry(
        srv: str,
        rng: str,
        country: str,
        flag: str,
        provider: str,
        from_db: bool,
        enforce_cap: bool = True,
        tag: str = "",
    ) -> bool:
        srv_clean = (srv or "").strip()
        rng_clean = (rng or "").strip()
        tag_clean = (tag or "").strip()
        if not srv_clean or not rng_clean:
            return False
        if not from_db and not is_allowed_social_sender(srv_clean):
            return False

        per_sender_ranges.setdefault(srv_clean, [])
        per_sender_seen.setdefault(srv_clean, set())

        dedupe_tuple = (rng_clean, tag_clean, provider or "zebrasms")
        if dedupe_tuple in per_sender_seen[srv_clean]:
            return False

        if enforce_cap:
            live_count = sum(1 for item in per_sender_ranges[srv_clean] if not item.get("from_db"))
            if live_count >= 10:
                return False

        c_name, detected_flag = auto_detect_country_and_flag(country, rng_clean)
        per_sender_seen[srv_clean].add(dedupe_tuple)
        per_sender_ranges[srv_clean].append({
            "service": srv_clean,
            "country": c_name,
            "flag": flag if flag and flag != "🌐" else detected_flag,
            "range": rng_clean,
            "tag": tag_clean,
            "provider": provider or "zebrasms",
            "from_db": from_db,
        })
        return True

    # 1. Saved DB / fallback ranges (includes managed_ranges_zebra + SL Virtual managed_ranges)
    managed_rows = await asyncio.to_thread(db_get_all_managed_ranges)
    for r in managed_rows:
        add_range_entry(
            srv=r.get("service", ""),
            rng=r.get("range", ""),
            country=r.get("country", ""),
            flag=r.get("flag", ""),
            provider=r.get("provider", "zebrasms"),
            from_db=True,
            enforce_cap=False,
            tag=r.get("tag", ""),
        )

    # 2. Fetch live ranges from ZebraSMS
    zebra_live_rows = list(_liveaccess_cache.get("zebra_live_rows") or [])
    if zebrasms_client:
        res = await zebrasms_client.get_live_access()
        if isinstance(res, dict) and res.get("meta", {}).get("code") == 0:
            fetched_rows = res.get("data", {}).get("rows", []) or []
            if fetched_rows:
                zebra_live_rows = fetched_rows
                _liveaccess_cache["zebra_live_rows"] = fetched_rows
            elif zebra_live_rows:
                logging.warning("[zebrasms liveaccess] Empty rows returned; preserving previous live ranges.")
        elif zebra_live_rows:
            logging.warning("[zebrasms liveaccess] API error/rate-limit; preserving previous live ranges.")

    live_added = 0
    for row in zebra_live_rows:
        srv = (row.get("sender") or "").strip()
        if not srv or not is_allowed_social_sender(srv):
            continue
        for rng in (row.get("ranges") or []):
            if add_range_entry(
                srv=srv,
                rng=str(rng),
                country="",
                flag="",
                provider="zebrasms",
                from_db=False,
                enforce_cap=True,
            ):
                live_added += 1

    # 3. Fetch live ranges from MK Network v3 (GET /access_list)
    mk_items = list(_liveaccess_cache.get("mk_access_items") or [])
    if mknetwork_client:
        mk_res = await mknetwork_client.get_access_list(limit=500, offset=0)
        mk_code = mk_res.get("meta", {}).get("code") if isinstance(mk_res, dict) else None
        if isinstance(mk_res, dict) and mk_code in (200, 0):
            raw_data = mk_res.get("data") if "data" in mk_res else mk_res
            if isinstance(raw_data, list):
                fetched_mk = raw_data
            elif isinstance(raw_data, dict):
                fetched_mk = (
                    raw_data.get("rows")
                    or raw_data.get("items")
                    or raw_data.get("ranges")
                    or raw_data.get("list")
                    or raw_data.get("data")
                    or []
                )
                if isinstance(fetched_mk, dict):
                    expanded_from_dict = []
                    for k, v in fetched_mk.items():
                        if isinstance(v, list):
                            expanded_from_dict.append({"sender": k, "ranges": v})
                        elif isinstance(v, dict):
                            entry = dict(v)
                            entry.setdefault("sender", k)
                            expanded_from_dict.append(entry)
                        elif isinstance(v, str):
                            expanded_from_dict.append({"sender": k, "range": v})
                    fetched_mk = expanded_from_dict
            else:
                fetched_mk = []
            if fetched_mk:
                mk_items = fetched_mk
                _liveaccess_cache["mk_access_items"] = fetched_mk
        elif mk_items:
            logging.warning("[mknetwork v3 access_list] API error/rate-limit; preserving previous MK live ranges.")

    def _extract_mk_range_and_country(rng_obj, fallback_country: str) -> tuple[str, str]:
        if isinstance(rng_obj, dict):
            r_val = str(
                rng_obj.get("range")
                or rng_obj.get("prefix")
                or rng_obj.get("code")
                or rng_obj.get("name")
                or ""
            ).strip()
            c_val = str(rng_obj.get("country") or rng_obj.get("country_name") or fallback_country or "").strip()
            return r_val, c_val
        return str(rng_obj or "").strip(), fallback_country

    for item in mk_items:
        if not isinstance(item, dict):
            continue
        srv = (
            item.get("sender")
            or item.get("service")
            or item.get("operator")
            or item.get("app")
            or ""
        ).strip()
        base_country = (item.get("country") or item.get("country_name") or "").strip()
        rng_list = item.get("ranges") or item.get("prefixes")
        if isinstance(rng_list, list) and rng_list:
            for rng in rng_list:
                r_str, c_str = _extract_mk_range_and_country(rng, base_country)
                if srv and r_str and is_allowed_social_sender(srv):
                    if add_range_entry(
                        srv=srv,
                        rng=r_str,
                        country=c_str,
                        flag="",
                        provider="mknetwork",
                        from_db=False,
                        enforce_cap=True,
                    ):
                        live_added += 1
        else:
            rng_single_raw = item.get("range") or item.get("prefix")
            r_str, c_str = _extract_mk_range_and_country(rng_single_raw, base_country)
            if srv and r_str and is_allowed_social_sender(srv):
                if add_range_entry(
                    srv=srv,
                    rng=r_str,
                    country=c_str,
                    flag="",
                    provider="mknetwork",
                    from_db=False,
                    enforce_cap=True,
                ):
                    live_added += 1

    # 4. Fetch live active ranges from Zenex
    zenex_items = list(_liveaccess_cache.get("zenex_active_ranges") or [])
    if zenex_client:
        zx_res = await zenex_client.get_active_ranges()
        if isinstance(zx_res, dict) and (zx_res.get("success") is True or zx_res.get("meta", {}).get("code") == 200):
            zx_data = zx_res.get("data", {})
            if isinstance(zx_data, dict):
                fetched_zx = zx_data.get("active_ranges") or zx_data.get("ranges") or zx_data.get("rows") or []
            elif isinstance(zx_data, list):
                fetched_zx = zx_data
            else:
                fetched_zx = []
            if fetched_zx:
                zenex_items = fetched_zx
                _liveaccess_cache["zenex_active_ranges"] = fetched_zx
        elif zenex_items:
            logging.warning("[zenex active-ranges] API error/rate-limit; preserving previous Zenex live ranges.")

    for item in zenex_items:
        if not isinstance(item, dict):
            continue
        srv = (item.get("service") or item.get("sender") or "").strip()
        rng = str(item.get("range") or item.get("prefix") or "").strip()
        country = (item.get("country") or "").strip()
        if srv and rng and is_allowed_social_sender(srv):
            if add_range_entry(
                srv=srv,
                rng=rng,
                country=country,
                flag="",
                provider="zenex",
                from_db=False,
                enforce_cap=True,
            ):
                live_added += 1

    # 5. Fetch live ranges from AXMIR SMS (GET /liveaccess)
    axmir_services = list(_liveaccess_cache.get("axmir_live_services") or [])
    if axmir_client:
        ax_res = await axmir_client.get_live_access()
        if isinstance(ax_res, dict) and str(ax_res.get("status") or "").lower() == "success":
            ax_data = ax_res.get("data") if isinstance(ax_res.get("data"), dict) else {}
            fetched_ax = ax_data.get("services") or ax_data.get("rows") or []
            if fetched_ax:
                axmir_services = fetched_ax
                _liveaccess_cache["axmir_live_services"] = fetched_ax
        elif axmir_services:
            logging.warning("[axmir liveaccess] API error/rate-limit; preserving previous Axmir live ranges.")

    for svc_item in axmir_services:
        if not isinstance(svc_item, dict):
            continue
        srv = str(svc_item.get("sid") or svc_item.get("service") or svc_item.get("sender") or "").strip()
        country = str(svc_item.get("country") or "").strip()
        for rng in (svc_item.get("ranges") or []):
            r_str = str(rng or "").strip()
            if srv and r_str and is_allowed_social_sender(srv):
                if add_range_entry(
                    srv=srv,
                    rng=r_str,
                    country=country,
                    flag="",
                    provider="axmir",
                    from_db=False,
                    enforce_cap=True,
                ):
                    live_added += 1

    logging.info(
        f"[ranges] zebra_rows={len(zebra_live_rows)}, mk_items={len(mk_items)}, "
        f"zenex_items={len(zenex_items)}, axmir_items={len(axmir_services)}, "
        f"db_rows={len(managed_rows)}, live_added={live_added}"
    )

    combined = []
    for ranges_list in per_sender_ranges.values():
        combined.extend(ranges_list)

    for srv_name, cntry_name, sample_prefix, _cnt in await asyncio.to_thread(cniprn_get_available_groups):
        c_name, detected_flag = auto_detect_country_and_flag(cntry_name, sample_prefix)
        combined.append({
            "service": srv_name,
            "country": c_name,
            "flag": detected_flag,
            "range": sample_prefix,
            "provider": "cniprn",
            "from_db": True,
            "tag": "",
        })

    for srv_name, cntry_name, sample_prefix, _cnt in await asyncio.to_thread(basha_get_available_groups):
        c_name, detected_flag = auto_detect_country_and_flag(cntry_name, sample_prefix)
        combined.append({
            "service": srv_name,
            "country": c_name,
            "flag": detected_flag,
            "range": sample_prefix,
            "provider": "basha",
            "from_db": True,
            "tag": "",
        })

    combined = _disambiguate_service_labels(combined)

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
        if _liveaccess_cache["ranges"]:
            logging.warning("[liveaccess] Falling back to cached ranges after empty/error response.")
            return _liveaccess_cache["ranges"]
        return fresh


async def liveaccess_auto_refresh_loop():
    while True:
        try:
            await get_live_and_managed_ranges(force_refresh=True)
        except Exception as e:
            logging.error(f"Error in liveaccess auto-refresh loop: {e}")
        await asyncio.sleep(LIVEACCESS_REFRESH_INTERVAL_SECONDS)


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
    bot_info = await bot.get_me()
    bot_username = (bot_info.username or "").lstrip("@")

    first_row = [
        InlineKeyboardButton(f"📋 Copy {otp_code}", copy_text=CopyTextButton(text=str(otp_code)), style=random_btn_style())
    ]
    if include_bot_button and bot_username:
        first_row.append(InlineKeyboardButton("🤖 Bot", url=f"https://t.me/{bot_username}", style=random_btn_style()))

    return InlineKeyboardMarkup([
        first_row,
        [InlineKeyboardButton("👨💻 Developer", url="https://t.me/anstans", style=random_btn_style())],
    ])


async def auto_delete_allocation_message(context: ContextTypes.DEFAULT_TYPE, chat_id: int, message_id: int, alloc_keys: list[str] | str):
    """Waits 15 minutes (900 seconds) and deletes the message if no OTP arrived."""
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

    table_html = "<pre>" + chr(10).join(lines) + "</pre>"
    parts = []
    if safe_header:
        parts.append(f"<b>{safe_header}</b>")
    parts.append(table_html)
    if safe_detail:
        parts.append(f"✅ <code>{safe_detail}</code>")
    if language_line:
        parts.append(f"🌐 <b>Language:</b> <code>{html.escape(language_line)}</code>")
    return chr(10).join(parts)


def _build_send_rich_message_payload(
    chat_id: int,
    header_title: str,
    rows_spec: list[tuple[str, str, str]],
    detail_line: str,
    reply_markup: InlineKeyboardMarkup | None = None,
    language_line: str = "",
) -> dict:
    custom_map_raw = os.getenv("CUSTOM_EMOJI_MAP", "").strip()
    custom_emoji_map: dict[str, str] = {}
    if custom_map_raw:
        try:
            parsed_map = json.loads(custom_map_raw)
            if isinstance(parsed_map, dict):
                custom_emoji_map = {str(k): str(v) for k, v in parsed_map.items() if k and v}
        except Exception:
            pass

    def md_cell(text_val: str) -> str:
        return (text_val or "").replace("|", chr(92) + "|").replace(chr(10), " ").strip()

    md_lines = []
    if header_title:
        md_lines.append(f"**{md_cell(header_title)}**")
        md_lines.append("")

    md_lines.append("| Field | Details |")
    md_lines.append("| --- | --- |")
    for icon, label, value in rows_spec:
        icon_s = (icon or "").strip()
        label_s = (label or "").strip()
        val_s = (value or "").strip()
        left_txt = f"{icon_s} **{md_cell(label_s)}**" if icon_s else f"**{md_cell(label_s)}**"
        right_txt = f"**{md_cell(val_s)}**" if label_s.upper() == "CODE" else md_cell(val_s)
        md_lines.append(f"| {left_txt} | {right_txt} |")

    if detail_line:
        md_lines.append("")
        md_lines.append(f"✅ `{md_cell(detail_line)}`")
    if language_line:
        md_lines.append(f"🌐 **Language:** `{md_cell(language_line)}`")

    markdown_body = chr(10).join(md_lines)
    entities = []
    if custom_emoji_map:
        search_start = 0
        for emoji_char, emoji_id in custom_emoji_map.items():
            if not emoji_char or not emoji_id:
                continue
            idx = markdown_body.find(emoji_char, search_start)
            if idx == -1:
                idx = markdown_body.find(emoji_char)
            if idx != -1:
                utf16_offset = len(markdown_body[:idx].encode("utf-16-le")) // 2
                utf16_length = len(emoji_char.encode("utf-16-le")) // 2
                entities.append({
                    "type": "custom_emoji",
                    "offset": utf16_offset,
                    "length": utf16_length,
                    "custom_emoji_id": str(emoji_id),
                })

    payload: dict = {
        "chat_id": chat_id,
        "content": {
            "type": "markdown",
            "text": markdown_body,
        },
    }
    if entities:
        payload["content"]["entities"] = entities
    if reply_markup:
        payload["reply_markup"] = reply_markup.to_dict()
    return payload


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
    html_fallback = _format_html_table_fallback(
        header_title=header_title,
        rows_spec=rows_spec,
        detail_line=detail_line,
        language_line=language_line,
    )
    use_native = os.getenv("ENABLE_NATIVE_TABLES", "false").strip().lower() in ("1", "true", "yes", "on")
    if use_native and getattr(bot, "token", None):
        raw_base = str(getattr(bot, "base_url", "https://api.telegram.org/bot") or "https://api.telegram.org/bot").strip()
        if f"/bot{bot.token}" in raw_base:
            api_url = raw_base.split(f"/bot{bot.token}", 1)[0].rstrip("/") + f"/bot{bot.token}/sendRichMessage"
        elif raw_base.rstrip("/").endswith("/bot"):
            api_url = raw_base.rstrip("/") + f"{bot.token}/sendRichMessage"
        else:
            api_url = f"https://api.telegram.org/bot{bot.token}/sendRichMessage"
        payload = _build_send_rich_message_payload(
            chat_id=chat_id,
            header_title=header_title,
            rows_spec=rows_spec,
            detail_line=detail_line,
            reply_markup=reply_markup,
            language_line=language_line,
        )
        try:
            async with httpx.AsyncClient(timeout=6.0) as client:
                resp = await client.post(api_url, json=payload)
                if resp.status_code == 200:
                    data = resp.json()
                    if isinstance(data, dict) and data.get("ok"):
                        return True
                else:
                    logging.warning(f"[rich_message] /sendRichMessage HTTP {resp.status_code} (falling back to HTML): {resp.text[:200]}")
        except Exception as e:
            logging.warning(f"[rich_message] /sendRichMessage error for {chat_id} (falling back to HTML): {e}")

    return await _safe_send_broadcast_message(
        bot=bot,
        chat_id=chat_id,
        text=html_fallback,
        reply_markup=reply_markup,
        parse_mode="HTML",
    )


async def _safe_send_broadcast_message(
    bot,
    chat_id: int,
    text: str,
    reply_markup=None,
    parse_mode: str = "Markdown",
) -> bool:
    for attempt in range(2):
        try:
            await bot.send_message(
                chat_id=chat_id,
                text=text,
                parse_mode=parse_mode,
                reply_markup=reply_markup,
            )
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


async def maybe_broadcast_db_range_country_alert(
    app,
    target_number: str,
    country_name: str,
    flag_icon: str,
    sender: str,
    otp_code: str,
    msg_text: str,
):
    db_ranges = await asyncio.to_thread(db_get_all_managed_ranges)
    matched_db_range = find_matching_db_range(target_number, db_ranges)
    if not matched_db_range:
        return

    resolved_country, resolved_flag = auto_detect_country_and_flag(
        matched_db_range.get("country") or country_name,
        target_number,
    )
    if matched_db_range.get("flag") and matched_db_range.get("flag") != "🌐":
        resolved_flag = matched_db_range["flag"]
    elif flag_icon and flag_icon != "🌐":
        resolved_flag = flag_icon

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
    db_provider = (matched_db_range.get("provider") or "zebrasms").strip()
    db_tag_val = (matched_db_range.get("tag") or "").strip()
    sender_label = (sender or "OTP").strip()
    country_label = (resolved_country or "Unknown").strip()
    flag_label = (resolved_flag or "🌐").strip()
    code_label = str(otp_code or "").strip()

    col1_w = 8
    alert_table_block = "\n".join([
        f"🌐 {'COUNTRY':<{col1_w}} | {flag_label} {country_label}",
        f"🔢 {'RANGE':<{col1_w}} | {db_range_val}",
        f"» {'NUMBER':<{col1_w}} | {masked_num}",
        f"👤 {'SENDER':<{col1_w}} | {sender_label}",
        f"❤ {'CODE':<{col1_w}} | {code_label}",
    ])
    alert_detail_line = format_otp_detail_line(sender_label, msg_text)

    alert_text = (
        "🌍 *NEW COUNTRY 30 min* 🌍\n"
        f"```text\n{alert_table_block}\n```\n"
        f"✅ `{alert_detail_line}`"
    )
    cb_data = f"prov_{db_provider}_{db_range_val}_{db_tag_val}" if db_provider == "slvirtual" else f"prov_{db_provider}_{db_range_val}"
    alert_keyboard = InlineKeyboardMarkup([
        [
            InlineKeyboardButton(
                f"📱 Get Number ({db_range_val})",
                callback_data=cb_data, style=random_btn_style())
        ]
    ])

    target_chats: list[int] = []
    seen_targets: set[int] = set()

    if CHANNEL_CHAT_ID:
        target_chats.append(CHANNEL_CHAT_ID)
        seen_targets.add(CHANNEL_CHAT_ID)

    for gid in await asyncio.to_thread(db_get_all_groups):
        if gid not in seen_targets:
            target_chats.append(gid)
            seen_targets.add(gid)

    for uid in await asyncio.to_thread(db_get_all_users):
        if uid not in seen_targets:
            target_chats.append(uid)
            seen_targets.add(uid)

    alert_rows_spec = [
        ("🌐", "COUNTRY", f"{flag_label} {country_label}"),
        ("🔢", "RANGE", db_range_val),
        ("»", "NUMBER", masked_num),
        ("👤", "SENDER", sender_label),
        ("❤", "CODE", code_label),
    ]
    for chat_target in target_chats:
        await _send_native_table_or_fallback(
            bot=app.bot,
            chat_id=chat_target,
            header_title="🌍 NEW COUNTRY 30 min 🌍",
            rows_spec=alert_rows_spec,
            detail_line=alert_detail_line,
            fallback_text=alert_text,
            reply_markup=alert_keyboard,
        )
        await asyncio.sleep(0.04)


async def cmd_test_sms(update: Update, context: ContextTypes.DEFAULT_TYPE):
    dummy_number = "+225011234567"
    dummy_sender = "FB NEW"
    dummy_message = "<#> 07520 is your Facebook code\nLaz+nxCarLW"
    country_name, flag_icon = auto_detect_country_and_flag("Ivory Coast", dummy_number)

    code = extract_code(dummy_message)
    masked_num = mask_phone_number(dummy_number)

    dm_text = format_dm_otp_message(dummy_number, country_name, flag_icon)
    copy_keyboard = InlineKeyboardMarkup([
        [InlineKeyboardButton(f"{code}", copy_text=CopyTextButton(text=str(code)), style=random_btn_style())]
    ])
    await update.message.reply_text(dm_text, parse_mode="Markdown", reply_markup=copy_keyboard)

    if CHANNEL_CHAT_ID:
        sender_label = (dummy_sender or "OTP").strip()
        country_label = (country_name or "Unknown").strip()
        flag_label = (flag_icon or "🌐").strip()
        code_label = str(code or "").strip()
        col1_w = 8
        channel_table_block = "\n".join([
            f"» {'NUMBER':<{col1_w}} | {masked_num}",
            f"🌐 {'COUNTRY':<{col1_w}} | {flag_label} {country_label}",
            f"❤ {'CODE':<{col1_w}} | {code_label}",
        ])
        channel_detail_line = format_otp_detail_line(sender_label, dummy_message)
        detected_lang = detect_message_language(dummy_message)
        channel_text = (
            f"📢 *{sender_label} • OTP • RCV*\n"
            f"```text\n{channel_table_block}\n```\n"
            f"✅ `{channel_detail_line}`\n"
            f"🌐 *Language:* `{detected_lang}`"
        )
        channel_keyboard = await build_channel_keyboard(context.bot, code, include_bot_button=True)
        try:
            test_rows_spec = [
                ("»", "NUMBER", masked_num),
                ("🌐", "COUNTRY", f"{flag_label} {country_label}"),
                ("❤", "CODE", code_label),
            ]
            sent_ok = await _send_native_table_or_fallback(
                bot=context.bot,
                chat_id=CHANNEL_CHAT_ID,
                header_title=f"📢 {sender_label} • OTP • RCV",
                rows_spec=test_rows_spec,
                detail_line=channel_detail_line,
                fallback_text=channel_text,
                reply_markup=channel_keyboard,
                language_line=detected_lang,
            )
            if not sent_ok:
                raise RuntimeError("Telegram rejected channel message")
            await update.message.reply_text("✅ Test message successfully sent to Channel!")
        except Exception as err:
            await update.message.reply_text(f"❌ Failed to send to Channel: `{err}`", parse_mode="Markdown")

    asyncio.create_task(
        forward_otp_to_groups(
            app=context.application,
            target_number=dummy_number,
            country_name=country_name,
            flag_icon=flag_icon,
            sender=dummy_sender,
            otp_code=code,
            msg_text=dummy_message,
        )
    )


async def forward_otp_to_groups(
    app,
    target_number: str,
    country_name: str,
    flag_icon: str,
    sender: str,
    otp_code: str,
    msg_text: str,
):
    group_chats: list[int] = []
    seen_groups: set[int] = set()

    for gid in await asyncio.to_thread(db_get_all_groups):
        if gid and gid not in seen_groups:
            group_chats.append(gid)
            seen_groups.add(gid)

    if not group_chats:
        return

    masked_num = mask_phone_number(target_number)
    sender_label = (sender or "OTP").strip()
    country_label = (country_name or "Unknown").strip()
    flag_label = (flag_icon or "🌐").strip()
    code_label = str(otp_code or "").strip()
    sms_body = (msg_text or "").strip()

    col1_w = 8
    table_lines = [
        f"» {'NUMBER':<{col1_w}} | {masked_num}",
        f"🌐 {'COUNTRY':<{col1_w}} | {flag_label} {country_label}",
        f"❤ {'CODE':<{col1_w}} | {code_label}",
    ]
    table_block = "\n".join(table_lines)

    detail_line = format_otp_detail_line(sender_label, sms_body)
    detected_lang = detect_message_language(sms_body)

    group_text = (
        f"⚡ *{sender_label} • OTP • RCV* ⚡\n"
        f"```text\n{table_block}\n```\n"
        f"✅ `{detail_line}`\n"
        f"🌐 *Language:* `{detected_lang}`"
    )

    bot_username = await get_cached_bot_username(app.bot)
    buttons_row_1 = []
    safe_fwd_ch_url = _sanitize_button_url(CHANNEL_URL)
    if safe_fwd_ch_url and safe_fwd_ch_url != "https://t.me/":
        buttons_row_1.append(InlineKeyboardButton("↗ CHANNEL", url=safe_fwd_ch_url, style=random_btn_style()))
    if bot_username:
        buttons_row_1.append(InlineKeyboardButton("↗ NUMBER", url=f"https://t.me/{bot_username}", style=random_btn_style()))

    keyboard_rows = []
    if buttons_row_1:
        keyboard_rows.append(buttons_row_1)
    keyboard_rows.append([
        InlineKeyboardButton(f"📋 Copy OTP: {code_label}", copy_text=CopyTextButton(text=code_label), style=random_btn_style())
    ])
    group_keyboard = InlineKeyboardMarkup(keyboard_rows)

    group_rows_spec = [
        ("»", "NUMBER", masked_num),
        ("🌐", "COUNTRY", f"{flag_label} {country_label}"),
        ("❤", "CODE", code_label),
    ]
    for gid in group_chats:
        await _send_native_table_or_fallback(
            bot=app.bot,
            chat_id=gid,
            header_title=f"⚡ {sender_label} • OTP • RCV ⚡",
            rows_spec=group_rows_spec,
            detail_line=detail_line,
            fallback_text=group_text,
            reply_markup=group_keyboard,
            language_line=detected_lang,
        )
        await asyncio.sleep(0.04)


async def _broadcast_otp_fanout(
    app,
    target_number: str,
    country_name: str,
    flag_icon: str,
    otp_code: str,
    sender: str,
    msg_text: str,
):
    if CHANNEL_CHAT_ID:
        masked_num = mask_phone_number(target_number)
        sender_label = (sender or "OTP").strip()
        country_label = (country_name or "Unknown").strip()
        flag_label = (flag_icon or "🌐").strip()
        code_label = str(otp_code or "").strip()
        sms_body = (msg_text or "").strip()

        col1_w = 8
        channel_table_block = "\n".join([
            f"» {'NUMBER':<{col1_w}} | {masked_num}",
            f"🌐 {'COUNTRY':<{col1_w}} | {flag_label} {country_label}",
            f"❤ {'CODE':<{col1_w}} | {code_label}",
        ])
        channel_detail_line = format_otp_detail_line(sender_label, sms_body)
        detected_lang = detect_message_language(sms_body)
        channel_text = (
            f"📢 *{sender_label} • OTP • RCV*\n"
            f"```text\n{channel_table_block}\n```\n"
            f"✅ `{channel_detail_line}`\n"
            f"🌐 *Language:* `{detected_lang}`"
        )
        channel_keyboard = await build_channel_keyboard(app.bot, otp_code, include_bot_button=True)
        try:
            consumer_rows_spec = [
                ("»", "NUMBER", masked_num),
                ("🌐", "COUNTRY", f"{flag_label} {country_label}"),
                ("❤", "CODE", code_label),
            ]
            await _send_native_table_or_fallback(
                bot=app.bot,
                chat_id=CHANNEL_CHAT_ID,
                header_title=f"📢 {sender_label} • OTP • RCV",
                rows_spec=consumer_rows_spec,
                detail_line=channel_detail_line,
                fallback_text=channel_text,
                reply_markup=channel_keyboard,
                language_line=detected_lang,
            )
        except Exception as err:
            logging.error(f"Failed to post to channel: {err}")

    await asyncio.gather(
        forward_otp_to_groups(
            app=app,
            target_number=target_number,
            country_name=country_name,
            flag_icon=flag_icon,
            sender=sender,
            otp_code=otp_code,
            msg_text=msg_text,
        ),
        maybe_broadcast_db_range_country_alert(
            app=app,
            target_number=target_number,
            country_name=country_name,
            flag_icon=flag_icon,
            sender=sender,
            otp_code=otp_code,
            msg_text=msg_text,
        ),
        return_exceptions=True,
    )


# --- Non-Blocking Dispatch Consumer Queue ---
async def dispatch_consumer_loop(app):
    while True:
        try:
            item = await otp_dispatch_queue.get()
            allocation_info, target_number, otp_code, sender, msg_text = item

            msg_id = f"{target_number}_{otp_code}_{msg_text}"
            if len(seen_messages) > MAX_SEEN_SIZE:
                seen_messages.clear()
            if msg_id in seen_messages:
                otp_dispatch_queue.task_done()
                continue
            seen_messages.add(msg_id)

            user_chat_id = allocation_info["chat_id"]
            country_name = allocation_info["country"]
            flag_icon = allocation_info["flag"]

            dm_text = format_dm_otp_message(target_number, country_name, flag_icon)
            dm_keyboard = InlineKeyboardMarkup([
                [InlineKeyboardButton(f"{otp_code}", copy_text=CopyTextButton(text=str(otp_code)), style=random_btn_style())]
            ])

            try:
                await app.bot.send_message(
                    chat_id=user_chat_id,
                    text=dm_text,
                    parse_mode="Markdown",
                    reply_markup=dm_keyboard,
                )
            except Exception as e:
                logging.error(f"Error sending DM: {e}")

            asyncio.create_task(
                _broadcast_otp_fanout(
                    app=app,
                    target_number=target_number,
                    country_name=country_name,
                    flag_icon=flag_icon,
                    otp_code=otp_code,
                    sender=sender,
                    msg_text=msg_text,
                )
            )

            otp_dispatch_queue.task_done()
        except Exception as e:
            logging.error(f"Error in consumer loop: {e}")
            await asyncio.sleep(0.1)


async def dispatch_otp(app, allocation_info, target_number, otp_code, sender, msg_text):
    await otp_dispatch_queue.put((allocation_info, target_number, otp_code, sender, msg_text))


# --- Global Checker Loops polling ZebraSMS, MK Network v3, Zenex & SL Virtual ---
async def global_zebrasms_poller(app):
    while True:
        try:
            if zebrasms_client and active_allocations:
                res = await zebrasms_client.get_updates()
                if isinstance(res, dict) and res.get("meta", {}).get("code") == 0:
                    rows = res.get("data", {}).get("rows", []) or []
                    for row in rows:
                        target_num = str(row.get("number") or "").strip()
                        target_digits = re.sub(r"\D", "", target_num)
                        if not target_digits:
                            continue
                        msg_text = decode_garbled_sms(row.get("message", ""))
                        sender = row.get("sender", "UNKNOWN")
                        otp_code = extract_code(msg_text)

                        for alloc_key, info in list(active_allocations.items()):
                            if info.get("provider", "zebrasms") != "zebrasms":
                                continue
                            alloc_num = str(info.get("number") or "").strip()
                            alloc_digits = re.sub(r"\D", "", alloc_num)
                            if alloc_digits and alloc_digits == target_digits:
                                await dispatch_otp(app, info, target_num, otp_code, sender, msg_text)
                                active_allocations.pop(alloc_key, None)
        except Exception as e:
            logging.error(f"Error in ZebraSMS global poller: {e}")

        await asyncio.sleep(2.0)


async def global_mknetwork_poller(app):
    """Polls MK Network v3 POST /check/status every 3.5s until expiry to catch single & multiple SMS."""
    while True:
        try:
            if mknetwork_client and active_allocations:
                mk_entries = [
                    (alloc_key, info)
                    for alloc_key, info in list(active_allocations.items())
                    if info.get("provider") == "mknetwork" and info.get("request_id") is not None
                ]
                if mk_entries:
                    id_to_alloc = {int(info["request_id"]): (alloc_key, info) for alloc_key, info in mk_entries}
                    request_ids = list(id_to_alloc.keys())

                    for idx in range(0, len(request_ids), 100):
                        batch_ids = request_ids[idx:idx + 100]
                        res = await mknetwork_client.check_status(batch_ids)
                        if isinstance(res, dict) and res.get("meta", {}).get("code") == 200:
                            results = res.get("data", {}).get("results", []) or []
                            for item in results:
                                req_id = item.get("request_id")
                                status = (item.get("status") or "").lower()
                                target_num = item.get("number") or f"+{item.get('full_number', '')}"
                                match = id_to_alloc.get(int(req_id)) if req_id is not None else None
                                if not match:
                                    continue
                                alloc_key, info = match

                                if status in ("expired", "not_found"):
                                    active_allocations.pop(alloc_key, None)
                                    continue

                                messages = item.get("messages") or []
                                if messages:
                                    for m in messages:
                                        sms_id = str(m.get("sms_id") or "")
                                        if sms_id:
                                            if len(seen_mk_sms_ids) > MAX_SEEN_SIZE:
                                                seen_mk_sms_ids.clear()
                                            if sms_id in seen_mk_sms_ids:
                                                continue
                                            seen_mk_sms_ids.add(sms_id)
                                        m_text = m.get("full_sms") or m.get("message") or ""
                                        m_otp = str(m.get("otp_code") or extract_code(m_text))
                                        m_sender = str(m.get("sender") or item.get("operator") or info.get("service") or "MKNETWORK")
                                        await dispatch_otp(app, info, target_num, m_otp, m_sender, m_text)
                                elif status in ("success", "multiple"):
                                    full_sms = item.get("full_sms") or ""
                                    otp_val = str(item.get("otp_code") or extract_code(full_sms))
                                    sender_val = str(item.get("sender") or item.get("operator") or info.get("service") or "MKNETWORK")
                                    dedupe_key = f"{req_id}_{otp_val}_{full_sms}"
                                    if dedupe_key not in seen_mk_sms_ids:
                                        if len(seen_mk_sms_ids) > MAX_SEEN_SIZE:
                                            seen_mk_sms_ids.clear()
                                        seen_mk_sms_ids.add(dedupe_key)
                                        await dispatch_otp(app, info, target_num, otp_val, sender_val, full_sms)
        except Exception as e:
            logging.error(f"Error in MKNetwork v3 global poller: {e}")

        await asyncio.sleep(3.5)


async def global_zenex_poller(app):
    while True:
        try:
            if zenex_client and active_allocations:
                zenex_entries = [
                    (alloc_key, info)
                    for alloc_key, info in list(active_allocations.items())
                    if info.get("provider") == "zenex"
                ]
                if zenex_entries:
                    res = await zenex_client.get_numsuccess_info()
                    if isinstance(res, dict) and (res.get("meta", {}).get("code") == 200 or res.get("success") is True):
                        otp_rows = (res.get("data") or {}).get("otps") or []
                        for otp_item in otp_rows:
                            if not isinstance(otp_item, dict):
                                continue
                            raw_num = str(otp_item.get("number") or "")
                            num_digits = re.sub(r"\D", "", raw_num)
                            if not num_digits:
                                continue
                            msg_text = str(otp_item.get("otp") or "")
                            otp_code = extract_code(msg_text)
                            nid = str(otp_item.get("nid") or "")
                            dedupe_key = nid if nid else f"zenex_{num_digits}_{otp_code}_{msg_text}"

                            if dedupe_key in seen_mk_sms_ids:
                                continue

                            matched_any = False
                            for alloc_key, info in list(active_allocations.items()):
                                if info.get("provider") != "zenex":
                                    continue
                                alloc_digits = re.sub(r"\D", "", str(info.get("number") or ""))
                                if alloc_digits and alloc_digits == num_digits:
                                    matched_any = True
                                    sender_val = str(info.get("service") or otp_item.get("operator") or "ZENEX")
                                    target_num = info.get("number") or f"+{num_digits}"
                                    await dispatch_otp(app, info, target_num, otp_code, sender_val, msg_text)

                            if matched_any:
                                if len(seen_mk_sms_ids) > MAX_SEEN_SIZE:
                                    seen_mk_sms_ids.clear()
                                seen_mk_sms_ids.add(dedupe_key)
        except Exception as e:
            logging.error(f"Error in Zenex global poller: {e}")

        await asyncio.sleep(3.5)


async def global_slv_poller(app):
    """Polls SL Virtual Number /api/v1/developer/check-otp/:rentalId for active slvirtual allocations."""
    while True:
        try:
            if slv_client and active_allocations:
                slv_entries = [
                    (alloc_key, info)
                    for alloc_key, info in list(active_allocations.items())
                    if info.get("provider") == "slvirtual" and info.get("rental_id")
                ]
                for alloc_key, info in slv_entries:
                    rental_id = str(info["rental_id"])
                    try:
                        res = await slv_client.check_status(rental_id)
                        if isinstance(res, dict) and res.get("status") == "success":
                            data_row = res.get("data") or {}
                            st = str(data_row.get("status") or "").upper()
                            if st in ("CANCELLED", "EXPIRED"):
                                active_allocations.pop(alloc_key, None)
                                continue
                            if st == "RECEIVED":
                                target_num = data_row.get("phoneNumber") or info.get("number") or ""
                                msg_text = data_row.get("fullSms") or ""
                                otp_val = str(data_row.get("otpCode") or extract_code(msg_text))
                                sender_val = str(data_row.get("service") or info.get("service") or "SLVIRTUAL")
                                await dispatch_otp(app, info, target_num, otp_val, sender_val, msg_text)
                                active_allocations.pop(alloc_key, None)
                    except Exception as e:
                        logging.error(f"Error polling SL Virtual rental {rental_id}: {e}")
                    await asyncio.sleep(0.4)
        except Exception as e:
            logging.error(f"Error in SL Virtual global poller: {e}")

        await asyncio.sleep(3.0)


async def global_axmir_poller(app):
    """Polls AXMIR SMS GET /otp?number=... for active axmir allocations."""
    while True:
        try:
            if axmir_client and active_allocations:
                ax_entries = [
                    (alloc_key, info)
                    for alloc_key, info in list(active_allocations.items())
                    if info.get("provider") == "axmir" and info.get("number")
                ]
                for alloc_key, info in ax_entries:
                    num_str = str(info.get("number") or "")
                    digits = re.sub(r"\D", "", num_str)
                    if not digits:
                        continue
                    res = await axmir_client.check_otp(digits)
                    if isinstance(res, dict) and str(res.get("status") or "").lower() == "success":
                        msg_text = str(res.get("full_msg") or res.get("message") or "")
                        otp_val = str(res.get("otp") or res.get("code") or extract_code(msg_text))
                        sender_val = str(info.get("service") or "AXMIR")
                        target_num = str(res.get("number") or num_str)
                        clean_target = re.sub(r"\D", "", target_num)
                        if not target_num.startswith("+") and clean_target.isdigit():
                            target_num = f"+{clean_target}"
                        await dispatch_otp(app, info, target_num, otp_val, sender_val, msg_text)
                        active_allocations.pop(alloc_key, None)
                    await asyncio.sleep(0.35)
        except Exception as e:
            logging.error(f"Error in AxmirSMS global poller: {e}")

        await asyncio.sleep(3.5)


async def fake_sms_generator_loop(app):
    while True:
        try:
            await asyncio.sleep(fake_otp_settings["interval"])
            if fake_otp_settings["enabled"] and CHANNEL_CHAT_ID:
                all_ranges = await get_live_and_managed_ranges()
                if all_ranges:
                    chosen_range = random.choice(all_ranges)
                    app_name = chosen_range["service"]
                    country_name = chosen_range["country"]
                    flag_icon = chosen_range["flag"]
                    range_prefix = re.sub(r"\D", "", chosen_range["range"])[:5]

                    simulated_num = f"+{range_prefix}{''.join([str(random.randint(0, 9)) for _ in range(6)])}"
                    otp = str(random.randint(100000, 999999))
                    msg_text = f"<#> {otp} is your {app_name} verification code."
                    masked_num = mask_phone_number(simulated_num)

                    sender_label = (app_name or "OTP").strip()
                    country_label = (country_name or "Unknown").strip()
                    flag_label = (flag_icon or "🌐").strip()
                    code_label = str(otp or "").strip()
                    col1_w = 8
                    fake_table_block = "\n".join([
                        f"» {'NUMBER':<{col1_w}} | {masked_num}",
                        f"🌐 {'COUNTRY':<{col1_w}} | {flag_label} {country_label}",
                        f"❤ {'CODE':<{col1_w}} | {code_label}",
                    ])
                    fake_detail_line = format_otp_detail_line(sender_label, msg_text)
                    detected_lang = detect_message_language(msg_text)
                    channel_text = (
                        f"📢 *{sender_label} • OTP • RCV*\n"
                        f"```text\n{fake_table_block}\n```\n"
                        f"✅ `{fake_detail_line}`\n"
                        f"🌐 *Language:* `{detected_lang}`"
                    )
                    channel_keyboard = await build_channel_keyboard(app.bot, otp, include_bot_button=True)
                    try:
                        fake_rows_spec = [
                            ("»", "NUMBER", masked_num),
                            ("🌐", "COUNTRY", f"{flag_label} {country_label}"),
                            ("❤", "CODE", code_label),
                        ]
                        await _send_native_table_or_fallback(
                            bot=app.bot,
                            chat_id=CHANNEL_CHAT_ID,
                            header_title=f"📢 {sender_label} • OTP • RCV",
                            rows_spec=fake_rows_spec,
                            detail_line=fake_detail_line,
                            fallback_text=channel_text,
                            reply_markup=channel_keyboard,
                            language_line=detected_lang,
                        )
                    except Exception as err:
                        logging.error(f"Failed to post simulated SMS: {err}")

                    fake_dm_targets = []
                    if ADMIN_ID:
                        fake_dm_targets.append(ADMIN_ID)
                    for alloc_item in active_allocations.values():
                        if alloc_item.get("chat_id") and alloc_item["chat_id"] not in fake_dm_targets:
                            fake_dm_targets.append(alloc_item["chat_id"])
                    fake_dm_text = format_dm_otp_message(simulated_num, country_name, flag_icon)
                    fake_dm_keyboard = InlineKeyboardMarkup([
                        [InlineKeyboardButton(f"{code_label}", copy_text=CopyTextButton(text=str(code_label)), style=random_btn_style())]
                    ])
                    for dm_uid in fake_dm_targets:
                        try:
                            await app.bot.send_message(
                                chat_id=dm_uid,
                                text=fake_dm_text,
                                parse_mode="Markdown",
                                reply_markup=fake_dm_keyboard,
                            )
                        except Exception as dm_err:
                            logging.debug(f"Fake SMS DM skipped/failed for {dm_uid}: {dm_err}")

                    asyncio.create_task(
                        forward_otp_to_groups(
                            app=app,
                            target_number=simulated_num,
                            country_name=country_name,
                            flag_icon=flag_icon,
                            sender=sender_label,
                            otp_code=code_label,
                            msg_text=msg_text,
                        )
                    )
        except Exception as e:
            logging.error(f"Error in fake SMS loop: {e}")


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
            InlineKeyboardButton("🦓 ZebraSMS", callback_data="admin_prov_zebrasms", style=random_btn_style()),
            InlineKeyboardButton("🌐 MK Network", callback_data="admin_prov_mknetwork", style=random_btn_style()),
        ],
        [
            InlineKeyboardButton("⚡ Zenex", callback_data="admin_prov_zenex", style=random_btn_style()),
            InlineKeyboardButton("🇱🇰 SL Virtual", callback_data="admin_prov_slvirtual", style=random_btn_style()),
        ],
        [
            InlineKeyboardButton("⚡ Axmir SMS", callback_data="admin_prov_axmir", style=random_btn_style()),
            InlineKeyboardButton("📄 CNIPRN .txt Upload", callback_data="admin_cniprn_upload", style=random_btn_style()),
        ],
        [
            InlineKeyboardButton("🗑 Clear CNIPRN Batch", callback_data="admin_cniprn_del_menu", style=random_btn_style()),
            InlineKeyboardButton("⚠️ Clear All CNIPRN", callback_data="admin_cniprn_clear_all", style=random_btn_style()),
        ],
        [
            InlineKeyboardButton("📥 Basha Pool Upload", callback_data="admin_basha_upload", style=random_btn_style()),
            InlineKeyboardButton("🗑 Clear Basha Batch", callback_data="admin_basha_del_menu", style=random_btn_style()),
        ],
        [
            InlineKeyboardButton("⚠️ Clear All Basha", callback_data="admin_basha_clear_all", style=random_btn_style()),
        ],
        [
            InlineKeyboardButton("🧪 Toggle Fake SMS", callback_data="admin_toggle_fake", style=random_btn_style()),
            InlineKeyboardButton("📢 Broadcast Msg", callback_data="admin_broadcast", style=random_btn_style()),
        ]
    ]
    return InlineKeyboardMarkup(keyboard)


async def cmd_admin(update: Update, context: ContextTypes.DEFAULT_TYPE):
    (context.user_data if isinstance(context.user_data, dict) else {})["waiting_for_range"] = None
    (context.user_data if isinstance(context.user_data, dict) else {})["waiting_for_broadcast"] = False
    user_id = update.effective_user.id
    if ADMIN_ID != 0 and user_id != ADMIN_ID:
        await update.message.reply_text(f"⛔ **Access Denied:** Your Telegram ID `{user_id}` is not configured as admin.", parse_mode="Markdown")
        return

    fake_status = "🟢 ON" if fake_otp_settings["enabled"] else "🔴 OFF"
    admin_msg = (
        f"🛠 **Admin Configuration Panel** 🛠\n\n"
        f"🧪 **Fake SMS Simulation:** {fake_status} (Interval: {fake_otp_settings['interval']}s)\n\n"
        f"👇 *Select a provider to manage ranges or toggle settings:*"
    )
    await update.message.reply_text(admin_msg, parse_mode="Markdown", reply_markup=_build_admin_main_keyboard())


def _format_provider_label(prov: str) -> str:
    if prov == "basha":
        return "Basha"
    if prov == "axmir":
        return "Axmir SMS"
    if prov == "slvirtual":
        return "SL Virtual"
    if prov == "zenex":
        return "Zenex"
    if prov == "mknetwork":
        return "MK Network"
    return "ZebraSMS"


async def admin_callback_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    user_id = query.from_user.id
    if ADMIN_ID != 0 and user_id != ADMIN_ID:
        await query.answer("Unauthorized action.", show_alert=True)
        return

    data = query.data

    if data.startswith("admin_prov_"):
        prov = data.replace("admin_prov_", "")
        prov_label = _format_provider_label(prov)
        (context.user_data if isinstance(context.user_data, dict) else {})["admin_provider"] = prov
        managed_ranges = await asyncio.to_thread(db_get_managed_ranges, prov)

        if prov == "slvirtual":
            ranges_text = "\n".join(
                [
                    f"• {r.get('flag', '🌐')} 🔹 **[{r['service']}]** {r['country']} (`{r['range']}`) 🏷 Tag: `{r.get('tag') or 'N/A'}`"
                    for r in managed_ranges
                ]
            ) or "No active ranges configured."
        else:
            ranges_text = "\n".join(
                [f"• {r.get('flag', '🌐')} 🔹 **[{r['service']}]** {r['country']} (`{r['range']}`)" for r in managed_ranges]
            ) or "No active ranges configured."

        msg = (
            f"🛠 **Admin Panel: {prov_label}** 🛠\n\n"
            f"📋 **Current Active Ranges:**\n{ranges_text}\n\n"
            f"👇 *Manage ranges below:*"
        )
        keyboard = [
            [
                InlineKeyboardButton("➕ Add Range", callback_data=f"admin_add_{prov}", style=random_btn_style()),
                InlineKeyboardButton("🗑 Delete Range", callback_data=f"admin_del_select_{prov}", style=random_btn_style()),
            ],
            [
                InlineKeyboardButton("⚠️ Clear All", callback_data=f"admin_clear_{prov}", style=random_btn_style()),
                InlineKeyboardButton("🔙 Back", callback_data="admin_back_main", style=random_btn_style())
            ]
        ]
        await query.edit_message_text(msg, parse_mode="Markdown", reply_markup=InlineKeyboardMarkup(keyboard))
        return

    elif data == "admin_back_main":
        await query.answer()
        (context.user_data if isinstance(context.user_data, dict) else {})["waiting_for_range"] = None
        fake_status = "🟢 ON" if fake_otp_settings["enabled"] else "🔴 OFF"
        admin_msg = (
            f"🛠 **Admin Configuration Panel** 🛠\n\n"
            f"🧪 **Fake SMS Simulation:** {fake_status} (Interval: {fake_otp_settings['interval']}s)\n\n"
            f"👇 *Select a provider to manage ranges or toggle settings:*"
        )
        await query.edit_message_text(admin_msg, parse_mode="Markdown", reply_markup=_build_admin_main_keyboard())
        return

    elif data.startswith("admin_add_"):
        prov = data.replace("admin_add_", "")
        prov_label = _format_provider_label(prov)
        (context.user_data if isinstance(context.user_data, dict) else {})["waiting_for_range"] = prov
        (context.user_data if isinstance(context.user_data, dict) else {})["waiting_for_broadcast"] = False
        if prov == "slvirtual":
            prompt_fmt = "`Service | Country | Range | Tag`\n👉 *Example:* `FB | Ethiopia | 251 | SLVN-ETH-4`"
        else:
            prompt_fmt = "`Service | Country | Range`\n👉 *Example:* `WhatsApp | Ivory Coast | 22501XXX`"
        await query.message.reply_text(
            f"✍ **Send configuration for {prov_label}:**\n\n{prompt_fmt}",
            parse_mode="Markdown",
        )
        await query.answer()

    elif data.startswith("admin_del_select_"):
        prov = data.replace("admin_del_select_", "")
        await query.answer()
        managed_ranges = await asyncio.to_thread(db_get_managed_ranges, prov)
        if not managed_ranges:
            await query.edit_message_text("❌ No active ranges found to delete.")
            return

        keyboard = []
        del_map = (context.user_data if isinstance(context.user_data, dict) else {}).setdefault("admin_del_ranges", {})
        for idx_r, r in enumerate(managed_ranges):
            tag_suffix = f" [{r['tag']}]" if r.get("tag") else ""
            token_d = f"{prov}_{idx_r}"
            del_map[token_d] = (prov, r["service"], r["range"])
            keyboard.append([
                InlineKeyboardButton(
                    f"❌ Delete {r.get('flag', '🌐')} {r['service']} ({r['range']}){tag_suffix}",
                    callback_data=f"admin_del_{token_d}",
                    style=random_btn_style(),
                )
            ])
        keyboard.append([InlineKeyboardButton("🔙 Back", callback_data=f"admin_prov_{prov}", style=random_btn_style())])
        await query.edit_message_text("🗑 **Select range to delete:**", parse_mode="Markdown", reply_markup=InlineKeyboardMarkup(keyboard))

    elif data.startswith("admin_del_"):
        rest = data.replace("admin_del_", "", 1)
        del_map = (context.user_data if isinstance(context.user_data, dict) else {}).get("admin_del_ranges") or {}
        target = del_map.get(rest)
        if target:
            prov_to_del, srv_to_del, range_to_del = target
        else:
            parts = rest.split("_", 2)
            if len(parts) != 3:
                await query.answer("Delete selection expired. Re-open the menu.", show_alert=True)
                return
            prov_to_del, srv_to_del, range_to_del = parts[0], parts[1], parts[2]
        await asyncio.to_thread(db_delete_specific_range, range_to_del, srv_to_del, prov_to_del)
        invalidate_liveaccess_cache()
        await query.answer(f"Deleted {srv_to_del} range {range_to_del}", show_alert=True)
        await query.edit_message_text(f"✅ **Range `{range_to_del}` for service `{srv_to_del}` deleted.**", parse_mode="Markdown")

    elif data == "admin_toggle_fake":
        fake_otp_settings["enabled"] = not fake_otp_settings["enabled"]
        status_text = "Enabled 🟢" if fake_otp_settings["enabled"] else "Disabled 🔴"
        await query.answer(f"Fake SMS Simulator is now {status_text}", show_alert=True)
        await query.edit_message_text(f"🧪 **Fake SMS Simulation Status:** {status_text}")

    elif data == "admin_cniprn_del_menu":
        await query.answer()
        batches = await asyncio.to_thread(cniprn_get_batches)
        if not batches:
            await query.edit_message_text(
                "📄 **CNIPRN Pool is Empty**\n\nNo uploaded `.txt` batches found.",
                parse_mode="Markdown",
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton("🔙 Back", callback_data="admin_back_main", style=random_btn_style())]
                ]),
            )
            return

        keyboard = []
        batch_map = (context.user_data if isinstance(context.user_data, dict) else {}).setdefault("cniprn_del_batches", {})
        for idx_b, (srv_b, cntry_b, tot_b, avail_b) in enumerate(batches):
            batch_map[str(idx_b)] = (srv_b, cntry_b)
            _, flg_b = auto_detect_country_and_flag(cntry_b, "")
            keyboard.append([
                InlineKeyboardButton(
                    f"❌ {flg_b} {srv_b} | {cntry_b} ({avail_b}/{tot_b} avail)",
                    callback_data=f"admin_cniprn_del_batch_{idx_b}",
                    style=random_btn_style(),
                )
            ])
        keyboard.append([InlineKeyboardButton("⚠️ Clear All CNIPRN", callback_data="admin_cniprn_clear_all", style=random_btn_style())])
        keyboard.append([InlineKeyboardButton("🔙 Back", callback_data="admin_back_main", style=random_btn_style())])

        await query.edit_message_text(
            "🗑 **Select a CNIPRN `.txt` Batch (Service | Country) to Delete:**",
            parse_mode="Markdown",
            reply_markup=InlineKeyboardMarkup(keyboard),
        )
        return

    elif data.startswith("admin_cniprn_del_batch_"):
        batch_idx = data.replace("admin_cniprn_del_batch_", "", 1)
        batch_map = (context.user_data if isinstance(context.user_data, dict) else {}).get("cniprn_del_batches") or {}
        target = batch_map.get(batch_idx)
        if not target:
            await query.answer("Batch selection expired. Re-open the menu.", show_alert=True)
            return
        srv_b, cntry_b = target
        deleted_cnt = await asyncio.to_thread(cniprn_delete_batch, srv_b, cntry_b)
        invalidate_liveaccess_cache()
        await get_live_and_managed_ranges(force_refresh=True)
        await query.answer(f"Removed {deleted_cnt} CNIPRN numbers", show_alert=True)
        await query.edit_message_text(
            f"✅ **Deleted CNIPRN Batch**\n📌 **Service:** `{srv_b}`\n🌍 **Country:** `{cntry_b}`\n🗑 **Removed Numbers:** `{deleted_cnt}`",
            parse_mode="Markdown",
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton("🗑 Delete Another Batch", callback_data="admin_cniprn_del_menu", style=random_btn_style())],
                [InlineKeyboardButton("🔙 Back", callback_data="admin_back_main", style=random_btn_style())],
            ]),
        )
        return

    elif data == "admin_cniprn_clear_all":
        deleted_cnt = await asyncio.to_thread(cniprn_clear_all)
        invalidate_liveaccess_cache()
        await get_live_and_managed_ranges(force_refresh=True)
        await query.answer(f"Cleared {deleted_cnt} CNIPRN numbers", show_alert=True)
        await query.edit_message_text(
            f"⚠️ **All CNIPRN Numbers Cleared!**\n🗑 **Removed Numbers:** `{deleted_cnt}`",
            parse_mode="Markdown",
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton("🔙 Back", callback_data="admin_back_main", style=random_btn_style())],
            ]),
        )
        return

    elif data == "admin_basha_upload":
        await query.answer()
        ud = context.user_data if isinstance(context.user_data, dict) else {}
        ud["basha_upload_step"] = "service"
        ud["cniprn_upload_step"] = None
        ud["waiting_for_range"] = None
        ud["waiting_for_broadcast"] = False
        await query.message.reply_text(
            "📥 **Basha Pool Import — Step 1 of 3**\n\nSend the **service** name (e.g., `WhatsApp` or `Facebook`).",
            parse_mode="Markdown",
        )
        return

    elif data == "admin_basha_del_menu":
        await query.answer()
        batches = await asyncio.to_thread(basha_get_batches)
        if not batches:
            await query.edit_message_text(
                "📥 **Basha Pool is Empty**\n\nNo saved Basha batches found in Supabase.",
                parse_mode="Markdown",
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton("🔙 Back", callback_data="admin_back_main", style=random_btn_style())]
                ]),
            )
            return

        keyboard = []
        batch_map = (context.user_data if isinstance(context.user_data, dict) else {}).setdefault("basha_del_batches", {})
        for idx_b, (srv_b, cntry_b, tot_b, avail_b) in enumerate(batches):
            batch_map[str(idx_b)] = (srv_b, cntry_b)
            _, flg_b = auto_detect_country_and_flag(cntry_b, "")
            keyboard.append([
                InlineKeyboardButton(
                    f"❌ {flg_b} {srv_b} | {cntry_b} ({avail_b}/{tot_b} avail)",
                    callback_data=f"admin_basha_del_batch_{idx_b}",
                    style=random_btn_style(),
                )
            ])
        keyboard.append([InlineKeyboardButton("⚠️ Clear All Basha", callback_data="admin_basha_clear_all", style=random_btn_style())])
        keyboard.append([InlineKeyboardButton("🔙 Back", callback_data="admin_back_main", style=random_btn_style())])

        await query.edit_message_text(
            "🗑 **Select a Basha Batch (Service | Country) to Delete:**",
            parse_mode="Markdown",
            reply_markup=InlineKeyboardMarkup(keyboard),
        )
        return

    elif data.startswith("admin_basha_del_batch_"):
        batch_idx = data.replace("admin_basha_del_batch_", "", 1)
        batch_map = (context.user_data if isinstance(context.user_data, dict) else {}).get("basha_del_batches") or {}
        target = batch_map.get(batch_idx)
        if not target:
            await query.answer("Batch selection expired. Re-open the menu.", show_alert=True)
            return
        srv_b, cntry_b = target
        deleted_cnt = await asyncio.to_thread(basha_delete_batch, srv_b, cntry_b)
        invalidate_liveaccess_cache()
        await get_live_and_managed_ranges(force_refresh=True)
        await query.answer(f"Removed {deleted_cnt} Basha numbers", show_alert=True)
        await query.edit_message_text(
            f"✅ **Deleted Basha Batch**\n📌 **Service:** `{srv_b}`\n🌍 **Country:** `{cntry_b}`\n🗑 **Removed Numbers:** `{deleted_cnt}`",
            parse_mode="Markdown",
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton("🗑 Delete Another Batch", callback_data="admin_basha_del_menu", style=random_btn_style())],
                [InlineKeyboardButton("🔙 Back", callback_data="admin_back_main", style=random_btn_style())],
            ]),
        )
        return

    elif data == "admin_basha_clear_all":
        deleted_cnt = await asyncio.to_thread(basha_clear_all)
        invalidate_liveaccess_cache()
        await get_live_and_managed_ranges(force_refresh=True)
        await query.answer(f"Cleared {deleted_cnt} Basha numbers", show_alert=True)
        await query.edit_message_text(
            f"⚠️ **All Basha Numbers Cleared!**\n🗑 **Removed Numbers:** `{deleted_cnt}`",
            parse_mode="Markdown",
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton("🔙 Back", callback_data="admin_back_main", style=random_btn_style())],
            ]),
        )
        return

    elif data == "admin_cniprn_upload":
        await query.answer()
        ud = context.user_data if isinstance(context.user_data, dict) else {}
        ud["cniprn_upload_step"] = "service"
        ud["waiting_for_range"] = None
        ud["waiting_for_broadcast"] = False
        await query.message.reply_text(
            "📄 **CNIPRN `.txt` Pool Upload — Step 1 of 3**\n\nSend the **service** name (e.g., `Facebook` or `WhatsApp`).",
            parse_mode="Markdown",
        )
        return

    elif data == "admin_broadcast":
        await query.answer()
        (context.user_data if isinstance(context.user_data, dict) else {})["waiting_for_broadcast"] = True
        (context.user_data if isinstance(context.user_data, dict) else {})["waiting_for_range"] = None
        await query.message.reply_text("📢 **Send the message you wish to broadcast:**", parse_mode="Markdown")

    elif data.startswith("admin_clear_"):
        prov = data.replace("admin_clear_", "")
        await asyncio.to_thread(db_clear_managed_ranges, prov)
        invalidate_liveaccess_cache()
        await query.answer("Ranges cleared!", show_alert=True)
        await query.edit_message_text("🗑 **All configured ranges cleared.**")


async def _allocate_single_provider_number(
    provider: str,
    range_val: str,
    service: str = "WhatsApp",
    tag: str = "",
    country: str = "",
) -> tuple[str, str, str | None, int | str | None] | None:
    """Requests one number from ZebraSMS, MK Network v3, Zenex, or SL Virtual and normalizes the result."""
    if provider == "slvirtual" and slv_client:
        c_code = "ET" if "Ethiopia" in (country or "") else None
        res = await slv_client.get_number(
            range_val=range_val,
            service=service or "WhatsApp",
            tag=tag or None,
            country_code=c_code,
        )
        if isinstance(res, dict) and res.get("status") == "success":
            d = res.get("data") or {}
            num_val = d.get("phoneNumber")
            rental_id = d.get("rentalId")
            country_val = d.get("country")
            if num_val:
                num_str = str(num_val).strip()
                slv_digits = re.sub(r"\D", "", num_str)
                alloc_key = f"slv_{rental_id}" if rental_id else f"slv_{slv_digits}"
                return alloc_key, num_str, country_val, rental_id
        return None

    if provider == "mknetwork" and mknetwork_client:
        res = await mknetwork_client.get_number(range_val=range_val)
        if isinstance(res, dict):
            meta_code = res.get("meta", {}).get("code")
            if meta_code in (200, 0) or res.get("success") is True:
                row = res.get("data")
                if isinstance(row, dict) and isinstance(row.get("rows"), list) and row["rows"]:
                    row = row["rows"][0]
                elif isinstance(row, list) and row:
                    row = row[0]
                elif not isinstance(row, dict):
                    row = res
                if isinstance(row, dict):
                    num_val = (
                        row.get("number")
                        or (f"+{row['full_number']}" if row.get("full_number") else None)
                        or row.get("phone")
                    )
                    req_id = row.get("request_id") or row.get("id") or res.get("request_id")
                    country_val = row.get("country") or res.get("country")
                    if num_val:
                        num_str = str(num_val).strip()
                        if not num_str.startswith("+") and num_str.isdigit():
                            num_str = f"+{num_str}"
                        req_int = int(req_id) if req_id is not None and str(req_id).isdigit() else None
                        digits_clean = re.sub(r"\D", "", num_str)
                        alloc_key = f"mk_{req_int}" if req_int is not None else f"mk_{digits_clean or num_str}"
                        return alloc_key, num_str, country_val, req_int
        return None

    if provider == "zenex" and zenex_client:
        res = await zenex_client.get_number(range_val=range_val)
        if isinstance(res, dict) and (res.get("meta", {}).get("code") == 200 or res.get("success") is True):
            row = res.get("data")
            if isinstance(row, list) and row:
                row = row[0]
            if isinstance(row, dict):
                num_val = row.get("number") or row.get("copy") or (f"+{row['full_number']}" if row.get("full_number") else None)
                country_val = row.get("country")
                if num_val:
                    digits_only = re.sub(r"\D", "", str(num_val))
                    alloc_key = f"zenex_{digits_only}" if digits_only else str(num_val)
                    return alloc_key, str(num_val), country_val, None
        return None

    if provider == "axmir" and axmir_client:
        res = await axmir_client.get_number(rid=range_val)
        if isinstance(res, dict) and str(res.get("status") or "").lower() == "success":
            row = res.get("data") if isinstance(res.get("data"), dict) else res
            num_val = row.get("number") or row.get("phone")
            country_val = row.get("country")
            if num_val:
                num_str = str(num_val).strip()
                if not num_str.startswith("+") and num_str.isdigit():
                    num_str = f"+{num_str}"
                digits_clean = re.sub(r"\D", "", num_str)
                alloc_key = f"axmir_{digits_clean}" if digits_clean else num_str
                return alloc_key, num_str, country_val, None
        return None

    if provider == "cniprn":
        alloc_res = await asyncio.to_thread(
            cniprn_allocate_number_sync,
            service or "General",
            country or "Unknown",
        )
        if alloc_res:
            clean_digits, formatted_num, cnt_val = alloc_res
            return f"cniprn_{clean_digits}", formatted_num, cnt_val or country, None
        return None

    if provider == "basha":
        alloc_res = await asyncio.to_thread(
            basha_allocate_number_sync,
            service or "General",
            country or "Unknown",
        )
        if alloc_res:
            clean_digits, formatted_num, cnt_val = alloc_res
            return f"basha_{clean_digits}", formatted_num, cnt_val or country, None
        return None

    if zebrasms_client:
        res = await zebrasms_client.get_number(range_val=range_val)
        if isinstance(res, dict) and res.get("meta", {}).get("code") == 0:
            rows = res.get("data", {}).get("rows", []) or []
            if rows:
                row = rows[0]
                num_val = row.get("number")
                country_val = row.get("country")
                if num_val:
                    return num_val, num_val, country_val, None
    return None


async def user_provision_callback_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await enforce_force_join(update, context):
        return

    query = update.callback_query
    data = query.data
    chat_id = query.message.chat_id

    if data.startswith("get_srv_"):
        await query.answer()
        selected_service = data.replace("get_srv_", "", 1)
        all_ranges = await get_live_and_managed_ranges()

        matching_ranges = [r for r in all_ranges if (r.get("display_service") or r["service"]) == selected_service]

        if not matching_ranges:
            await query.edit_message_text(f"⚠ No ranges found for service `{selected_service}`.", parse_mode="Markdown")
            return

        seen_keys = set()
        unique_country_ranges = []
        for r in matching_ranges:
            prov = r.get("provider", "zebrasms")
            c_key = (r.get("country") or "").strip().lower()
            t_key = (r.get("tag") or "").strip().lower()
            dedupe_k = (c_key, t_key) if prov == "slvirtual" else c_key
            if c_key and dedupe_k not in seen_keys:
                seen_keys.add(dedupe_k)
                unique_country_ranges.append(r)

        country_buttons = []
        prov_map = (context.user_data if isinstance(context.user_data, dict) else {}).setdefault("prov_range_map", {})
        for idx_r, r in enumerate(unique_country_ranges):
            prov = r.get("provider", "zebrasms")
            tag_val = (r.get("tag") or "").strip()
            raw_cb = f"prov_{prov}_{r['range']}_{tag_val}" if prov == "slvirtual" else f"prov_{prov}_{r['range']}"
            if prov in ("basha", "cniprn") or len(raw_cb.encode("utf-8")) > 60:
                token_k = f"{prov[:4]}_{idx_r}_{abs(hash((r['service'], r['country'], r['range'], tag_val))) % 100000}"
                prov_map[token_k] = {
                    "provider": prov,
                    "range": r["range"],
                    "service": r["service"],
                    "display_service": r.get("display_service") or r["service"],
                    "country": r["country"],
                    "flag": r["flag"],
                    "tag": tag_val,
                }
                cb = f"prov_map_{token_k}"
            else:
                cb = raw_cb
            btn_label = f"{r['flag']} {r['country']} ({tag_val})" if (prov == "slvirtual" and tag_val) else f"{r['flag']} {r['country']}"
            country_buttons.append(InlineKeyboardButton(btn_label, callback_data=cb, style=random_btn_style()))

        keyboard = [country_buttons[i:i + 2] for i in range(0, len(country_buttons), 2)]
        keyboard.append([InlineKeyboardButton("🔙 Back to Services", callback_data="back_to_services", style=random_btn_style())])

        await query.edit_message_text(
            f"🛠 *Selected Service:* `{selected_service}`\n\n👇 *Select Country / Active Range to allocate number:*",
            parse_mode="Markdown",
            reply_markup=InlineKeyboardMarkup(keyboard),
        )
        return

    elif data == "back_to_services":
        await query.answer()
        all_ranges = await get_live_and_managed_ranges()
        services = sorted(list(set(
            r.get("display_service") or r["service"] for r in all_ranges if r.get("from_db") or is_allowed_social_sender(r.get("display_service") or r["service"])
        )))
        if not services:
            await query.edit_message_text("⚠ No active social media ranges available right now.", parse_mode="Markdown")
            return

        service_buttons = [
            InlineKeyboardButton(f"{srv}", callback_data=f"get_srv_{srv}", style=random_btn_style())
            for srv in services
        ]
        keyboard = [service_buttons[i:i + 2] for i in range(0, len(service_buttons), 2)]
        await query.edit_message_text("📱 *Select a Service:*", parse_mode="Markdown", reply_markup=InlineKeyboardMarkup(keyboard))
        return

    elif data.startswith("prov_") or data.startswith("change_"):
        await query.answer()
        is_change = data.startswith("change_")
        clean_data = data.replace("change_", "", 1) if is_change else data.replace("prov_", "", 1)

        prov_map = (context.user_data if isinstance(context.user_data, dict) else {}).get("prov_range_map") or {}
        mapped_entry = None
        if clean_data.startswith("map_"):
            map_token = clean_data.replace("map_", "", 1)
            mapped_entry = prov_map.get(map_token)

        if mapped_entry:
            chosen_provider = mapped_entry["provider"]
            selected_range = mapped_entry["range"]
            target_tag = mapped_entry.get("tag", "")
            matched_item = dict(mapped_entry)
        else:
            parts = clean_data.split("_", 2)
            chosen_provider = parts[0]
            if chosen_provider == "slvirtual" and len(parts) == 3:
                selected_range = parts[1]
                target_tag = parts[2]
            elif len(parts) == 3:
                selected_range = f"{parts[1]}_{parts[2]}"
                target_tag = ""
            elif len(parts) == 2:
                selected_range = parts[1]
                target_tag = ""
            else:
                selected_range = parts[0]
                target_tag = ""

            all_ranges = await get_live_and_managed_ranges()
            matched_item = next(
                (
                    r for r in all_ranges
                    if r["range"] == selected_range
                    and r.get("provider", "zebrasms") == chosen_provider
                    and (chosen_provider != "slvirtual" or r.get("tag", "") == target_tag)
                ),
                next(
                    (r for r in all_ranges if r["range"] == selected_range and r.get("provider", "zebrasms") == chosen_provider),
                    next((r for r in all_ranges if r["range"] == selected_range), {}),
                ),
            )

        if is_change:
            try:
                await query.message.delete()
            except Exception as e:
                logging.error(f"Error deleting old number message: {e}")

        c_name, flag_icon = auto_detect_country_and_flag(matched_item.get("country", ""), selected_range)
        stored_tag = (matched_item.get("tag") or target_tag or "").strip()
        srv_name = matched_item.get("service", "WhatsApp")

        loading_msg = await context.bot.send_message(
            chat_id=chat_id,
            text=f"⏳ Requesting fresh number for {flag_icon} range `{selected_range}`...",
            parse_mode="Markdown"
        )

        allocated_results = []
        await asyncio.sleep(0.2)

        if chosen_provider in ("basha", "cniprn"):
            single_res = await _allocate_single_provider_number(
                provider=chosen_provider,
                range_val=selected_range,
                service=srv_name,
                tag=stored_tag,
                country=matched_item.get("country", c_name),
            )
            raw_allocs = [single_res] if single_res else []
        else:
            raw_allocs = list(await asyncio.gather(
                _allocate_single_provider_number(
                    provider=chosen_provider,
                    range_val=selected_range,
                    service=srv_name,
                    tag=stored_tag,
                    country=matched_item.get("country", c_name),
                ),
                _allocate_single_provider_number(
                    provider=chosen_provider,
                    range_val=selected_range,
                    service=srv_name,
                    tag=stored_tag,
                    country=matched_item.get("country", c_name),
                ),
            ))
            if not any(raw_allocs):
                await asyncio.sleep(0.3)
                raw_allocs.append(await _allocate_single_provider_number(
                    provider=chosen_provider,
                    range_val=selected_range,
                    service=srv_name,
                    tag=stored_tag,
                    country=matched_item.get("country", c_name),
                ))
        seen_nums = set()
        for entry in raw_allocs:
            if entry:
                alloc_key, num_val, row_country, req_id = entry
                if num_val and num_val not in seen_nums:
                    seen_nums.add(num_val)
                    allocated_results.append((alloc_key, num_val, row_country, req_id))

        if allocated_results:
            first_entry = allocated_results[0]
            target_country = first_entry[2] if first_entry[2] else matched_item.get("country", c_name)
            final_country_name, final_flag = auto_detect_country_and_flag(target_country, first_entry[1])

            rand_fname, rand_lname = generate_random_english_name()
            number_copy_buttons = []

            for alloc_key, allocated_num, row_country, req_id in allocated_results:
                if alloc_key and allocated_num:
                    num_c_name, num_flag = auto_detect_country_and_flag(
                        row_country if row_country else final_country_name,
                        allocated_num,
                    )
                    active_allocations[alloc_key] = {
                        "chat_id": chat_id,
                        "country": num_c_name,
                        "flag": num_flag,
                        "number": allocated_num,
                        "provider": chosen_provider,
                        "service": matched_item.get("display_service") or matched_item.get("service", "OTP"),
                        "request_id": req_id if chosen_provider == "mknetwork" else None,
                        "rental_id": req_id if chosen_provider == "slvirtual" else None,
                        "first_name": rand_fname,
                        "tag": stored_tag or "Default",
                    }
                    if chosen_provider == "cniprn":
                        asyncio.create_task(
                            asyncio.to_thread(sb_mark_allocated, re.sub(r"\D", "", str(allocated_num)), chat_id)
                        )
                    elif chosen_provider == "basha":
                        asyncio.create_task(
                            asyncio.to_thread(basha_sb_mark_allocated, re.sub(r"\D", "", str(allocated_num)), chat_id)
                        )
                    btn_flag = num_flag if (num_flag and num_flag != "🌐") else final_flag
                    flag_prefix = f"{btn_flag} " if (btn_flag and btn_flag != "🌐") else ""
                    number_copy_buttons.append(
                        [InlineKeyboardButton(f"{flag_prefix}{allocated_num}", copy_text=CopyTextButton(text=str(allocated_num)), style=random_btn_style())]
                    )

            tag_line = f"\n🏷 **Batch Tag:** `{stored_tag}`" if (chosen_provider == "slvirtual" and stored_tag) else ""
            msg = (
                f"✅ **Allocated ({len(allocated_results)}x)!**\n\n"
                f"👤 **First Name:** `{rand_fname}`\n"
                f"👤 **Last Name:** `{rand_lname}`{tag_line}"
            )

            if clean_data.startswith("map_"):
                change_cb = f"change_{clean_data}"
            else:
                raw_change_cb = f"change_{chosen_provider}_{selected_range}_{stored_tag}" if chosen_provider == "slvirtual" else f"change_{chosen_provider}_{selected_range}"
                if len(raw_change_cb.encode("utf-8")) > 60:
                    prov_map_u = (context.user_data if isinstance(context.user_data, dict) else {}).setdefault("prov_range_map", {})
                    c_tok = f"{chosen_provider[:4]}_c_{abs(hash((chosen_provider, selected_range, stored_tag, srv_name))) % 100000}"
                    prov_map_u[c_tok] = {
                        "provider": chosen_provider,
                        "range": selected_range,
                        "service": srv_name,
                        "display_service": matched_item.get("display_service") or srv_name,
                        "country": target_country,
                        "flag": final_flag,
                        "tag": stored_tag,
                    }
                    change_cb = f"change_map_{c_tok}"
                else:
                    change_cb = raw_change_cb
            action_row = [InlineKeyboardButton("🔄 Change", callback_data=change_cb, style=random_btn_style())]
            safe_ch_url = _sanitize_button_url(CHANNEL_URL)
            if safe_ch_url:
                action_row.append(InlineKeyboardButton("OTP 📢", url=safe_ch_url, style=random_btn_style()))

            keyboard_layout = number_copy_buttons + [
                action_row,
                [InlineKeyboardButton("🔙", callback_data="back_to_services", style=random_btn_style())],
            ]
            keyboard = InlineKeyboardMarkup(keyboard_layout)

            allocated_msg = await loading_msg.edit_text(msg, parse_mode="Markdown", reply_markup=keyboard)

            asyncio.create_task(
                auto_delete_allocation_message(
                    context=context,
                    chat_id=chat_id,
                    message_id=allocated_msg.message_id,
                    alloc_keys=[entry[0] for entry in allocated_results],
                )
            )
        else:
            fallback_keyboard = InlineKeyboardMarkup([
                [InlineKeyboardButton("🔄 Try Again", callback_data=data, style=random_btn_style())],
                [InlineKeyboardButton("🔙 Back to Services", callback_data="back_to_services", style=random_btn_style())]
            ])
            await loading_msg.edit_text(
                "❌ **Out of stock or API error hit.** Tap below to try again or choose another service.",
                parse_mode="Markdown",
                reply_markup=fallback_keyboard
            )

    elif data.startswith("refresh_2fa_"):
        secret = data.replace("refresh_2fa_", "")
        await query.answer("Refreshing 2FA code...")
        try:
            totp = pyotp.TOTP(secret)
            code = totp.now()
            remaining = 30 - (int(time.time()) % 30)
            refresh_keyboard = InlineKeyboardMarkup([[InlineKeyboardButton("🔄 Refresh Code", callback_data=f"refresh_2fa_{secret}", style=random_btn_style())]])
            await query.edit_message_text(f"🔐 *Generated 2FA Code*\n\n🔑 Code: `{code}`\n⏳ Valid for ~{remaining}s", parse_mode="Markdown", reply_markup=refresh_keyboard)
        except Exception:
            await query.edit_message_text("❌ Invalid 2FA secret key!")

    elif data.startswith("copy_otp_"):
        otp_val = data.replace("copy_otp_", "")
        await query.answer(f"OTP Copied: {otp_val}", show_alert=True)


# --- Force-Join System Helpers ---

async def _resolve_active_force_join_targets(bot) -> list[dict]:
    if FORCE_JOIN_CHATS:
        return list(FORCE_JOIN_CHATS)

    targets: list[dict] = []
    seen_cids: set = set()

    if CHANNEL_CHAT_ID:
        url = CHANNEL_URL if (CHANNEL_URL and CHANNEL_URL != "https://t.me/") else ""
        title = "Official OTP Channel"
        if not url:
            try:
                chat_obj = await bot.get_chat(CHANNEL_CHAT_ID)
                title = chat_obj.title or title
                if getattr(chat_obj, "username", None):
                    url = f"https://t.me/{chat_obj.username}"
                elif getattr(chat_obj, "invite_link", None):
                    url = chat_obj.invite_link
            except Exception as e:
                logging.debug(f"Could not resolve CHANNEL_CHAT_ID invite link: {e}")
        if url:
            targets.append({"chat_id": CHANNEL_CHAT_ID, "url": url, "title": title})
            seen_cids.add(CHANNEL_CHAT_ID)

    for gid in await asyncio.to_thread(db_get_all_groups):
        if not gid or gid in seen_cids:
            continue
        try:
            chat_obj = await bot.get_chat(gid)
            title = chat_obj.title or "Official Group"
            url = ""
            if getattr(chat_obj, "username", None):
                url = f"https://t.me/{chat_obj.username}"
            elif getattr(chat_obj, "invite_link", None):
                url = chat_obj.invite_link
            else:
                try:
                    url = await bot.export_chat_invite_link(gid)
                except Exception:
                    url = ""
            if url:
                targets.append({"chat_id": gid, "url": url, "title": title})
                seen_cids.add(gid)
        except Exception as e:
            logging.debug(f"Skipping group {gid} in force-join resolution: {e}")

    return targets


async def get_missing_force_join_chats(bot, user_id: int) -> list[dict]:
    if ADMIN_ID != 0 and user_id == ADMIN_ID:
        return []

    targets = await _resolve_active_force_join_targets(bot)
    if not targets:
        return []

    missing: list[dict] = []
    for item in targets:
        chat_id = item["chat_id"]
        try:
            member = await bot.get_chat_member(chat_id=chat_id, user_id=user_id)
            status = getattr(member, "status", "")
            is_restricted_member = status == "restricted" and bool(getattr(member, "is_member", False))
            if status not in FORCE_JOIN_ALLOWED_STATUSES and not is_restricted_member:
                missing.append(item)
        except (BadRequest, Forbidden) as e:
            logging.warning(f"[force-join] Membership check failed for chat={chat_id}, user={user_id}: {e}")
            missing.append(item)
        except Exception as e:
            logging.error(f"[force-join] Unexpected error checking chat={chat_id}, user={user_id}: {e}")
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

    prompt_text = (
        "🔒 **Access Locked — Join Required Channels & Groups**\n\n"
        "You must join all available channels and groups below before using this bot.\n\n"
        "👇 *Tap each button to join, then tap* **✅ I Have Joined / Verify**:"
    )
    kb = build_force_join_keyboard(missing)

    if update.callback_query:
        await update.callback_query.answer("⚠️ Please join all required channels & groups first!", show_alert=True)
        try:
            await update.callback_query.message.edit_text(
                prompt_text,
                parse_mode="Markdown",
                reply_markup=kb,
            )
        except Exception:
            await context.bot.send_message(
                chat_id=chat.id,
                text=prompt_text,
                parse_mode="Markdown",
                reply_markup=kb,
            )
    elif update.message:
        await update.message.reply_text(
            prompt_text,
            parse_mode="Markdown",
            reply_markup=kb,
        )
    return False


async def verify_force_join_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    user = query.from_user
    missing = await get_missing_force_join_chats(context.bot, user.id)
    if missing:
        await query.answer("❌ You still haven't joined all required channels & groups!", show_alert=True)
        prompt_text = (
            "🔒 **Access Locked — Join Required Channels & Groups**\n\n"
            "You still need to join the remaining channels/groups below:\n\n"
            "👇 *Join them all, then tap* **✅ I Have Joined / Verify**:"
        )
        try:
            await query.message.edit_text(
                prompt_text,
                parse_mode="Markdown",
                reply_markup=build_force_join_keyboard(missing),
            )
        except Exception:
            pass
        return

    await query.answer("✅ Verified! Welcome!", show_alert=False)
    user_name = user.first_name or "User"
    asyncio.create_task(asyncio.to_thread(db_add_user, user.id))
    try:
        await query.message.delete()
    except Exception:
        pass
    welcome_msg = (
        f"✅ **Verification Successful!**\n\n"
        f"👋 *ANU PREMIUM OTP BOT*\n\n"
        f"Welcome, *{user_name}*! 👋\n\n"
        f"Need help or want to add a working number? Contact support: {SUPPORT_USERNAME}"
    )
    await context.bot.send_message(
        chat_id=query.message.chat_id,
        text=welcome_msg,
        parse_mode="Markdown",
        reply_markup=get_main_keyboard(),
    )


async def start_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    (context.user_data if isinstance(context.user_data, dict) else {})["waiting_for_range"] = None
    (context.user_data if isinstance(context.user_data, dict) else {})["waiting_for_broadcast"] = False
    (context.user_data if isinstance(context.user_data, dict) else {})["waiting_for_2fa"] = False
    user_id = update.effective_user.id
    user_name = update.effective_user.first_name or "User"
    asyncio.create_task(asyncio.to_thread(db_add_user, user_id))

    if not await enforce_force_join(update, context):
        return

    welcome_msg = (
        f"👋 *ANU PREMIUM OTP BOT*\n\n"
        f"Welcome, *{user_name}*! 👋\n\n"
        f"Need help or want to add a working number? Contact support: {SUPPORT_USERNAME}"
    )
    await update.message.reply_text(welcome_msg, parse_mode="Markdown", reply_markup=get_main_keyboard())


async def handle_group_chat_tracking(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat = update.effective_chat
    if chat and chat.type in ("group", "supergroup"):
        asyncio.create_task(asyncio.to_thread(db_add_group, chat.id))


async def handle_text_messages(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.message
    if not msg:
        return

    if await handle_cniprn_upload_flow(update, context):
        return

    if await handle_basha_upload_flow(update, context):
        return

    chat = update.effective_chat
    user_chat_id = chat.id
    if chat and chat.type in ("group", "supergroup"):
        asyncio.create_task(asyncio.to_thread(db_add_group, chat.id))
    else:
        asyncio.create_task(asyncio.to_thread(db_add_user, user_chat_id))
        if not await enforce_force_join(update, context):
            return

    if (context.user_data if isinstance(context.user_data, dict) else {}).get("waiting_for_broadcast"):
        (context.user_data if isinstance(context.user_data, dict) else {})["waiting_for_broadcast"] = False
        all_users = await asyncio.to_thread(db_get_all_users) or [user_chat_id]
        status_msg = await msg.reply_text(f"⏳ Sending broadcast to {len(all_users)} users...")

        success, failed = 0, 0
        header = "📢 ANNOUNCEMENT 📢\n\n"

        for uid in all_users:
            try:
                if msg.text:
                    orig_entities = list(msg.entities or ())
                    shifted_entities = [
                        e for e in (
                            type(ent)(
                                offset=ent.offset + len(header),
                                length=ent.length,
                                type=ent.type,
                                url=ent.url,
                                user=ent.user,
                                language=ent.language,
                                custom_emoji_id=ent.custom_emoji_id,
                            )
                            for ent in orig_entities
                        )
                    ]
                    await context.bot.send_message(
                        chat_id=uid,
                        text=f"{header}{msg.text}",
                        entities=shifted_entities,
                        reply_markup=msg.reply_markup,
                    )
                else:
                    await msg.copy(
                        chat_id=uid,
                        caption=f"{header}{msg.caption}" if msg.caption else None,
                        caption_entities=(
                            [
                                type(ent)(
                                    offset=ent.offset + len(header),
                                    length=ent.length,
                                    type=ent.type,
                                    url=ent.url,
                                    user=ent.user,
                                    language=ent.language,
                                    custom_emoji_id=ent.custom_emoji_id,
                                )
                                for ent in (msg.caption_entities or ())
                            ]
                            if msg.caption
                            else None
                        ),
                        reply_markup=msg.reply_markup,
                    )
                success += 1
            except Exception as e:
                logging.error(f"Broadcast failed for user {uid}: {e}")
                failed += 1

        await status_msg.edit_text(
            f"✅ **Broadcast Completed!**\nSuccessful: `{success}`\n❌ Failed: `{failed}`",
            parse_mode="Markdown",
        )
        return

    text = msg.text.strip() if msg.text else ""

    menu_buttons = ("Get Number", "Active Engine", "Live Feed", "Referrals", "My Profile", "2FA Online", "Support Hub")
    if any(btn in text for btn in menu_buttons):
        (context.user_data if isinstance(context.user_data, dict) else {})["waiting_for_range"] = None
        (context.user_data if isinstance(context.user_data, dict) else {})["waiting_for_2fa"] = False

    if (context.user_data if isinstance(context.user_data, dict) else {}).get("waiting_for_2fa"):
        (context.user_data if isinstance(context.user_data, dict) else {})["waiting_for_2fa"] = False
        secret_key = text.strip().replace(" ", "")
        try:
            totp = pyotp.TOTP(secret_key)
            code = totp.now()
            remaining = 30 - (int(time.time()) % 30)
            refresh_keyboard = InlineKeyboardMarkup([[InlineKeyboardButton("🔄 Refresh Code", callback_data=f"refresh_2fa_{secret_key}", style=random_btn_style())]])
            await msg.reply_text(f"🔐 *Generated 2FA Code*\n\n🔑 Code: `{code}`\n⏳ Valid for ~{remaining}s", parse_mode="Markdown", reply_markup=refresh_keyboard)
        except Exception:
            await msg.reply_text("❌ Invalid 2FA secret key!", reply_markup=get_main_keyboard())
        return

    if (context.user_data if isinstance(context.user_data, dict) else {}).get("waiting_for_range"):
        prov = (context.user_data if isinstance(context.user_data, dict) else {}).get("waiting_for_range")

        if prov == "slvirtual":
            if text.count("|") not in (2, 3):
                await msg.reply_text("⚠️ **Format Error!** Use: `Service | Country | Range | Tag`", parse_mode="Markdown")
                return
            parts = [p.strip() for p in text.split("|")]
            service = parts[0].upper()
            country = parts[1]
            range_val = re.sub(r"\s+", "", parts[2])
            tag_val = parts[3] if len(parts) == 4 else ""
        else:
            if text.count("|") != 2:
                await msg.reply_text("⚠️ **Format Error!** Use: `Service | Country | Range`", parse_mode="Markdown")
                return
            parts = [p.strip() for p in text.split("|")]
            service = parts[0]
            country = parts[1]
            range_val = re.sub(r"\s+", "", parts[2])
            tag_val = ""

        c_name, detected_flag = auto_detect_country_and_flag(country, range_val)

        saved_ok = await asyncio.to_thread(
            db_add_managed_range,
            service,
            c_name,
            detected_flag,
            range_val,
            prov,
            tag_val,
        )
        (context.user_data if isinstance(context.user_data, dict) else {})["waiting_for_range"] = None
        invalidate_liveaccess_cache()
        await get_live_and_managed_ranges(force_refresh=True)

        if saved_ok:
            tag_info = f"\n🏷 Tag: `{tag_val or 'None'}`" if prov == "slvirtual" else ""
            await msg.reply_text(
                f"✅ **Successfully saved range!**\n📌 Service: `{service}`\n{detected_flag} Country: `{c_name}`\n🔢 Range: `{range_val}`{tag_info}",
                parse_mode="Markdown",
                reply_markup=get_main_keyboard(),
            )
        else:
            await msg.reply_text(
                "❌ **Failed to save range to database.** Check Supabase configuration or logs.",
                parse_mode="Markdown",
                reply_markup=get_main_keyboard(),
            )
        return

    if "Get Number" in text:
        all_ranges = await get_live_and_managed_ranges()
        services = sorted(list(set(
            r.get("display_service") or r["service"] for r in all_ranges if r.get("from_db") or is_allowed_social_sender(r.get("display_service") or r["service"])
        )))
        if not services:
            await msg.reply_text("⚠ No active social media ranges available right now.", parse_mode="Markdown")
            return

        service_buttons = [
            InlineKeyboardButton(f"{srv}", callback_data=f"get_srv_{srv}", style=random_btn_style())
            for srv in services
        ]
        keyboard = [service_buttons[i:i + 2] for i in range(0, len(service_buttons), 2)]
        await msg.reply_text("📱 *Select a Service:*", parse_mode="Markdown", reply_markup=InlineKeyboardMarkup(keyboard))

    elif "Active Engine" in text:
        await msg.reply_text("⚡ Active delivery engines are online and ready.", parse_mode="Markdown")

    elif "Live Feed" in text:
        await msg.reply_text("📭 Live feed monitor active.", parse_mode="Markdown")

    elif "Referrals" in text:
        bot_username = (await context.bot.get_me()).username
        await msg.reply_text(f"🎁 **Referral Link:**\n🔗 `https://t.me/{bot_username}?start={user_chat_id}`", parse_mode="Markdown")

    elif "My Profile" in text:
        user_nums = [info.get("number") for n, info in active_allocations.items() if info["chat_id"] == user_chat_id]
        nums_text = "\n".join([f"• `{num}`" for num in user_nums]) if user_nums else "None"
        await msg.reply_text(f"👤 **User Profile**\n\n🆔 ID: `{user_chat_id}`\n📱 Active Numbers:\n{nums_text}", parse_mode="Markdown")

    elif "2FA Online" in text:
        (context.user_data if isinstance(context.user_data, dict) else {})["waiting_for_2fa"] = True
        await msg.reply_text("🔐 **Send your 2FA Secret Key below:**", parse_mode="Markdown")

    elif "Support Hub" in text:
        await msg.reply_text(f"🎧 **Support Hub**\n\nContact support agent directly {SUPPORT_USERNAME}", parse_mode="Markdown")


async def error_handler(update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
    if isinstance(context.error, Exception) and "Conflict" in str(context.error):
        logging.warning("Telegram getUpdates conflict detected. Ensure only one bot instance is running.")
        return
    if isinstance(context.error, BadRequest) and "url" in str(context.error).lower():
        logging.warning(f"Invalid inline button URL skipped: {context.error}")
        return
    logging.error("Unhandled exception while handling update:", exc_info=context.error)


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
    application.create_task(global_zebrasms_poller(application))
    application.create_task(global_mknetwork_poller(application))
    application.create_task(global_zenex_poller(application))
    application.create_task(global_slv_poller(application))
    application.create_task(global_axmir_poller(application))
    application.create_task(global_cniprn_poller(application))
    application.create_task(global_basha_poller(application))
    application.create_task(fake_sms_generator_loop(application))
    application.create_task(liveaccess_auto_refresh_loop())


async def post_init(application):
    asyncio.create_task(_start_background_workers(application))


async def post_shutdown(application) -> None:
    for client_wrapper in (
        zebrasms_client,
        mknetwork_client,
        zenex_client,
        slv_client,
        axmir_client,
        basha_client,
    ):
        http_client = getattr(client_wrapper, "client", None)
        if http_client is not None:
            try:
                await http_client.aclose()
            except Exception as e:
                logging.warning(f"Error closing HTTP client during shutdown: {e}")


# --- Main Execution ---

if __name__ == "__main__":
    keep_alive()
    print("Keep-alive HTTP server started.")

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
    app.add_handler(CallbackQueryHandler(admin_callback_handler, pattern="^admin_"))
    app.add_handler(CallbackQueryHandler(user_provision_callback_handler, pattern="^(get_srv_|back_to_services|prov_|change_|refresh_2fa_|copy_otp_)"))

    app.add_handler(MessageHandler(filters.ChatType.GROUPS & filters.StatusUpdate.ALL, handle_group_chat_tracking))
    app.add_handler(MessageHandler(filters.ALL & ~filters.COMMAND, handle_text_messages))

    print("🤖 Bot running with high-concurrency ZebraSMS + MK Network v3 + Zenex + SL Virtual + Axmir SMS integration...")
    app.run_polling(drop_pending_updates=True)
