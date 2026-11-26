"""
Телеграм-бот для трейдера фьючерсов:
  1) Экономический календарь (Forex Factory) + оценка влияния новости на рынок (вверх/вниз).
  2) Напоминания перед важными новостями и отчёт о реакции BTC после выхода.
  3) Алерты о резких движениях цены (BTC, ETH, SOL, мемкоины) по данным Binance Futures.

Запуск:  BOT_TOKEN=xxx python bot.py
"""
from __future__ import annotations

import asyncio
import html
import json
import logging
import os
import re
import time
import xml.etree.ElementTree as ET
from collections import deque
from email.utils import parsedate_to_datetime
from datetime import datetime, timedelta, timezone, time as dtime
from pathlib import Path
from zoneinfo import ZoneInfo

import httpx
from telegram import InlineKeyboardButton, InlineKeyboardMarkup, ReplyKeyboardMarkup, Update
from telegram.constants import ParseMode
from telegram.error import Forbidden
from telegram.ext import (Application, CallbackQueryHandler, CommandHandler, ContextTypes,
                          MessageHandler, filters)


# ─────────────────────────── настройки ───────────────────────────

def _load_dotenv(path: str = ".env") -> None:
    """Простейшая загрузка .env (KEY=VALUE), чтобы не ставить лишних библиотек."""
    p = Path(path)
    if not p.exists():
        return
    for line in p.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


_load_dotenv()

BOT_TOKEN = os.getenv("BOT_TOKEN", "")
TZ = ZoneInfo(os.getenv("BOT_TZ", "Europe/Moscow"))
DATA_FILE = Path(os.getenv("DATA_FILE", "bot_data.json"))
FAPI = os.getenv("BINANCE_FAPI", "https://fapi.binance.com")
CALENDAR_URL = "https://nfs.faireconomy.media/ff_calendar_thisweek.json"
CALENDAR_NEXT_URL = "https://nfs.faireconomy.media/ff_calendar_nextweek.json"

POLL_SECONDS = 30            # как часто опрашивать цены
HISTORY_MINUTES = 60         # сколько истории цен хранить
ALERT_COOLDOWN = 15 * 60     # не спамить алертами по одной монете чаще, чем раз в 15 мин
REMIND_BEFORE_MIN = 30       # напоминание за N минут до новости
REACTION_AFTER_MIN = 15      # через N минут после новости — отчёт о реакции BTC
DIGEST_TIME = dtime(9, 0, tzinfo=TZ)  # утренний дайджест
ALERT_MAX_AGE_MIN = 60     # алерты только по новостям не старше часа

# монета -> порог в % за окно (по умолчанию 5 минут)
DEFAULT_WATCH = {
    "BTCUSDT": 1.5,
    "ETHUSDT": 2.0,
    "SOLUSDT": 3.0,
    "DOGEUSDT": 4.0,
    "1000PEPEUSDT": 5.0,
    "WIFUSDT": 5.0,
    "1000SHIBUSDT": 4.0,
    "1000BONKUSDT": 5.0,
}
DEFAULT_WINDOW = 5  # минут

logging.basicConfig(format="%(asctime)s %(levelname)s %(name)s: %(message)s", level=logging.INFO)
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("apscheduler").setLevel(logging.WARNING)
log = logging.getLogger("market_bot")


# ─────────────────────────── хранилище ───────────────────────────

def load_store() -> dict:
    if DATA_FILE.exists():
        try:
            return json.loads(DATA_FILE.read_text(encoding="utf-8"))
        except Exception as e:  # noqa: BLE001
            log.warning("Не удалось прочитать %s: %s", DATA_FILE, e)
    return {"chats": {}}


def save_store(store: dict) -> None:
    DATA_FILE.parent.mkdir(parents=True, exist_ok=True)
    tmp = DATA_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(store, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(DATA_FILE)


def get_chat(store: dict, chat_id: int, create: bool = False) -> dict | None:
    key = str(chat_id)
    if key not in store["chats"] and create:
        store["chats"][key] = {
            "watch": dict(DEFAULT_WATCH),
            "window": DEFAULT_WINDOW,
            "news": True,
            "prices": True,
        }
        save_store(store)
    return store["chats"].get(key)


# ─────────────────────────── утилиты ───────────────────────────

FLAGS = {"USD": "🇺🇸", "EUR": "🇪🇺", "GBP": "🇬🇧", "JPY": "🇯🇵", "CNY": "🇨🇳",
         "CAD": "🇨🇦", "AUD": "🇦🇺", "NZD": "🇳🇿", "CHF": "🇨🇭", "All": "🌍"}
IMPACT_ICON = {"High": "🔴", "Medium": "🟠", "Low": "🟡", "Holiday": "⚪"}


def fmt_price(p: float) -> str:
    if p >= 100:
        return f"{p:,.2f}".replace(",", " ")
    if p >= 1:
        return f"{p:.4f}"
    return f"{p:.6g}"


def chunks(text: str, limit: int = 3800):
    buf = ""
    for line in text.split("\n"):
        if len(buf) + len(line) + 1 > limit:
            yield buf
            buf = ""
        buf += line + "\n"
    if buf.strip():
        yield buf


async def send(bot, chat_id, text: str) -> None:
    for part in chunks(text):
        await bot.send_message(chat_id, part, parse_mode=ParseMode.HTML, disable_web_page_preview=True)


async def broadcast(app: Application, text: str, flag: str) -> None:
    store = app.bot_data["store"]
    for chat_id, cfg in list(store["chats"].items()):
        if not cfg.get(flag, True):
            continue
        try:
            await send(app.bot, int(chat_id), text)
        except Forbidden:
            log.info("Чат %s заблокировал бота — удаляю", chat_id)
            store["chats"].pop(chat_id, None)
            save_store(store)
        except Exception as e:  # noqa: BLE001
            log.warning("Не отправилось в %s: %s", chat_id, e)


# ─────────────────────────── календарь и анализ ───────────────────────────

# (ключевые слова, знак, пояснение)
# знак +1: значение выше → хорошо для риска (крипта, индексы) → 📈
# знак -1: значение выше → плохо для риска → 📉
# знак  0: направление зависит от деталей, ждём волатильность
RULES = [
    (("federal funds rate", "interest rate", "rate decision", "cash rate", "main refinancing rate",
      "official bank rate", "policy rate"), -1,
     "Ставка: повышение/сохранение высокой ставки давит на рисковые активы, снижение их поддерживает."),
    (("fomc", "fed chair", "powell", "press conference", "monetary policy", "minutes"), 0,
     "ФРС/ЦБ: всё решает тон. Ястребиный (жёсткий) → 📉, голубиный (мягкий) → 📈."),
    (("cpi", "ppi", "pce", "inflation", "price index", "average hourly earnings", "employment cost"), -1,
     "Инфляция выше → ФРС дольше держит ставку высокой → давление на крипту и индексы."),
    (("unemployment claims", "jobless claims", "initial claims", "continuing claims", "unemployment rate"), +1,
     "Рост безработицы → больше шансов на снижение ставки → обычно 📈 (если нет паники о рецессии)."),
    (("non-farm", "nonfarm", "non farm", "payrolls", "adp", "jolts", "job openings"), -1,
     "Сильный рынок труда → ФРС не спешит снижать ставку → скорее 📉. Слабый → 📈."),
    (("gdp", "retail sales", "pmi", "ism", "consumer confidence", "sentiment", "durable goods",
      "industrial production", "home sales", "building permits", "housing starts"), +1,
     "Сильная экономика → аппетит к риску. Но слишком сильные данные могут напугать ставками."),
    (("crude oil",), 0, "Нефть: на крипту влияет слабо, сильнее — на нефтяные фьючерсы."),
    (("speaks", "speech", "testifies"), 0, "Выступление: ждём волатильность, смотрим на риторику."),
]
RULES_RE = [([re.compile(rf"\b{re.escape(k)}\b") for k in keys], s, why) for keys, s, why in RULES]


def parse_num(s: str | None) -> float | None:
    if not s:
        return None
    s = s.strip()
    m = re.search(r"-?\d+(?:\.\d+)?", s.replace(",", ""))
    if not m:
        return None
    mult = {"K": 1e3, "M": 1e6, "B": 1e9, "T": 1e12}.get(s[-1:].upper(), 1)
    return float(m.group()) * mult


def _rule_for(title: str) -> tuple[int, str]:
    t = title.lower()
    for patterns, sgn, why in RULES_RE:
        if any(p.search(t) for p in patterns):
            return sgn, why
    return 0, "По этой новости у меня нет понятной модели влияния на рынок."


def event_view(ev: dict) -> dict:
    """Моё мнение по событию: lean (-1/0/+1), уверенность (0 не знаю, 1 слабая догадка, 2 скорее), текст."""
    sense, why = _rule_for(ev["title"])
    weak = why.startswith("Сильная экономика") or why.startswith("Рост безработицы")
    f, p = parse_num(ev.get("forecast")), parse_num(ev.get("previous"))
    lean, conf = 0, 0
    if sense and f is not None and p is not None and f != p:
        lean = sense * (1 if f > p else -1)
        conf = 1 if weak else 2
    if ev.get("country") != "USD" and conf:
        conf = 1  # не США — влияние на крипту косвенное
    if lean > 0:
        verdict = "📈 скорее вверх" if conf == 2 else "📈 слабая догадка: чуть вверх"
    elif lean < 0:
        verdict = "📉 скорее вниз" if conf == 2 else "📉 слабая догадка: чуть вниз"
    elif sense:
        verdict = "🤷 не знаю заранее — решит, выйдет ли факт выше или ниже прогноза"
    else:
        verdict = "🤷 не знаю, куда пойдёт рынок — жду волатильность"
    return {"sense": sense, "why": why, "lean": lean, "conf": conf, "verdict": verdict}


def event_coins(ev: dict) -> str:
    c = ev.get("country")
    if c == "USD":
        if ev.get("impact") == "High":
            return "BTC, ETH и весь рынок; мемкоины (DOGE, PEPE, WIF, BONK) двигаются в 2–3 раза сильнее"
        return "BTC и ETH, слабо"
    if c == "CNY":
        return "BTC и альткоины через азиатскую сессию, косвенно"
    return "BTC косвенно, через курс доллара"


def analyze(ev: dict) -> tuple[int, list[str]]:
    """Возвращает (уклон -1/0/+1, строки пояснения)."""
    v = event_view(ev)
    lines = []
    if v["sense"]:
        up, down = ("📈 вверх", "📉 вниз") if v["sense"] > 0 else ("📉 вниз", "📈 вверх")
        lines.append(f"Факт выше прогноза → {up}, ниже → {down}")
    lines.append(f"Моё мнение: <b>{v['verdict']}</b>")
    if ev.get("country") != "USD":
        lines.append("Это не США: на крипту влияет косвенно, через доллар.")
    lines.append(f"🪙 Повлияет на: {event_coins(ev)}")
    lines.append(f"<i>{v['why']}</i>")
    return v["lean"], lines


def is_relevant(ev: dict) -> bool:
    if ev["impact"] == "Holiday":
        return False
    if ev["country"] == "USD":
        return ev["impact"] in ("High", "Medium")
    return ev["impact"] == "High"


def format_event(ev: dict, with_date: bool = False) -> str:
    _, lines = analyze(ev)
    when = ev["dt"].strftime("%d.%m %H:%M" if with_date else "%H:%M")
    head = (f"{IMPACT_ICON.get(ev['impact'], '•')} <b>{when}</b> "
            f"{FLAGS.get(ev['country'], ev['country'])} <b>{html.escape(ev.get('ru') or ev['title'])}</b>")
    nums = []
    if ev["forecast"]:
        nums.append(f"прогноз: {html.escape(ev['forecast'])}")
    if ev["previous"]:
        nums.append(f"пред.: {html.escape(ev['previous'])}")
    out = [head]
    if nums:
        out.append("   " + " | ".join(nums))
    out += ["   " + ln for ln in lines]
    return "\n".join(out)


TV_IMPORTANCE = {1: "High", 0: "Medium", -1: "Low"}


def _tv_value(v, unit: str, scale: str) -> str:
    if v is None or v == "":
        return ""
    try:
        num = float(v)
        txt = f"{num:g}"
    except (TypeError, ValueError):
        txt = str(v)
    return f"{txt}{scale or ''}{unit or ''}"


async def _load_tradingview(client: httpx.AsyncClient) -> list[dict]:
    """Календарь TradingView: прошлая неделя + 2 недели вперёд, с фактическими значениями."""
    now = datetime.now(timezone.utc)
    r = await client.get(
        "https://economic-calendar.tradingview.com/events", timeout=20,
        params={"from": (now - timedelta(days=7)).strftime("%Y-%m-%dT%H:%M:%S.000Z"),
                "to": (now + timedelta(days=15)).strftime("%Y-%m-%dT%H:%M:%S.000Z"),
                "countries": "US,EU,GB,JP,CN,DE,CA,AU,CH"},
        headers={"Origin": "https://www.tradingview.com", "Referer": "https://www.tradingview.com/"},
    )
    r.raise_for_status()
    data = r.json()
    rows = data.get("result", data) if isinstance(data, dict) else data
    events = []
    for e in rows or []:
        try:
            dt = datetime.fromisoformat(str(e["date"]).replace("Z", "+00:00")).astimezone(TZ)
        except (KeyError, ValueError):
            continue
        unit, scale = e.get("unit") or "", e.get("scale") or ""
        events.append({
            "title": e.get("title") or e.get("indicator") or "",
            "country": e.get("currency") or e.get("country") or "",
            "dt": dt,
            "impact": TV_IMPORTANCE.get(e.get("importance"), "Low"),
            "forecast": _tv_value(e.get("forecast"), unit, scale),
            "previous": _tv_value(e.get("previous"), unit, scale),
            "actual": _tv_value(e.get("actual"), unit, scale),
        })
    return events


async def _load_forexfactory(client: httpx.AsyncClient) -> list[dict]:
    events = []
    for url in (CALENDAR_URL, CALENDAR_NEXT_URL):
        try:
            r = await client.get(url, timeout=20)
            r.raise_for_status()
            raw = r.json()
        except Exception as e:  # noqa: BLE001
            if url == CALENDAR_URL:
                log.warning("Forex Factory не загрузился: %s", e)
            continue
        for e in raw:
            try:
                dt = datetime.fromisoformat(e["date"]).astimezone(TZ)
            except (KeyError, ValueError):
                continue
            events.append({
                "title": e.get("title", ""), "country": e.get("country", ""), "dt": dt,
                "impact": e.get("impact", ""), "forecast": e.get("forecast") or "",
                "previous": e.get("previous") or "", "actual": e.get("actual") or "",
            })
    return events


async def get_events(app: Application, force: bool = False) -> list[dict]:
    cache = app.bot_data.setdefault("cal", {"ts": 0.0, "events": []})
    # источники банят за частые запросы — кэшируем на час
    if not force and cache["events"] and time.time() - cache["ts"] < 3600:
        return cache["events"]
    client = app.bot_data["http"]
    events, source = [], ""
    try:
        events, source = await _load_tradingview(client), "TradingView"
    except Exception as e:  # noqa: BLE001
        log.warning("TradingView календарь не загрузился: %s", e)
    if not events:
        events, source = await _load_forexfactory(client), "Forex Factory"
    if events:
        uniq = {}
        for ev in events:
            uniq.setdefault((ev["title"], ev["country"], ev["dt"]), ev)
        events = sorted(uniq.values(), key=lambda x: x["dt"])
        cache.update(ts=time.time(), events=events)
        last = events[-1]["dt"].strftime("%d.%m")
        log.info("Календарь (%s): %d событий, до %s", source, len(events), last)
    return cache["events"]


# ─────────────────────────── крипто-новости ───────────────────────────

NEWS_FEEDS = [
    ("CoinDesk", "https://www.coindesk.com/arc/outboundfeeds/rss/"),
    ("Cointelegraph", "https://cointelegraph.com/rss"),
    ("Decrypt", "https://decrypt.co/feed"),
]
BULL_WORDS = [
    "approve", "approves", "approved", "approval", "inflow", "inflows", "rally", "rallies", "surge", "surges",
    "soar", "soars", "jump", "jumps", "record high", "all-time high", "ath", "adopt", "adopts", "adoption",
    "buys", "bought", "buying", "accumulate", "accumulates", "rate cut", "rate cuts", "cuts rates", "bullish",
    "partnership", "reserve", "breakout", "gains", "gain", "climbs", "rebound", "rebounds", "recovers",
    "greenlight", "legalize", "pro-crypto", "wins", "win", "boost", "boosts", "backs", "endorses", "praises",
    "supports", "optimism", "upbeat", "beats", "strong", "growth", "raises", "expands", "milestone",
    "listing", "lists", "listed", "launches", "upgrade", "upgrades", "deal", "pardon", "pardons", "pardoned",
    "rises", "rise", "higher", "outperforms", "invests", "investment", "stimulus", "eases", "easing",
]
BEAR_WORDS = [
    "hack", "hacked", "exploit", "exploited", "outflow", "outflows", "crash", "crashes", "plunge", "plunges",
    "slump", "slumps", "drop", "drops", "falls", "fell", "tumble", "tumbles", "sell-off", "selloff",
    "liquidation", "liquidations", "liquidated", "ban", "bans", "lawsuit", "sues", "sued", "charges",
    "charged", "fraud", "bankrupt", "bankruptcy", "delist", "delists", "rate hike", "bearish", "dump",
    "dumps", "dumped", "investigation", "probe", "arrest", "arrested", "halt", "halts", "crackdown", "sinks",
    "slides", "slide", "losses", "loss", "stolen", "drained", "scandal", "divorce", "affair", "cheating", "cheated",
    "resign", "resigns", "resigned", "steps down", "ousted", "fired", "fires", "indicted", "dies", "died",
    "death", "warns", "warning", "fears", "fear", "concern", "concerns", "misses", "weak", "layoffs",
    "decline", "declines", "downturn", "recession", "collapse", "collapses", "panic", "sells", "sold",
    "selling", "short", "lower", "tariff", "tariffs", "sanctions", "war", "attack", "hospitalized", "jail",
    "prison", "convicted", "guilty", "bubble", "slashes",
]
HOT_WORDS = [
    "etf", "sec", "fed", "fomc", "powell", "hack", "exploit", "bankrupt", "blackrock", "ban", "reserve",
    "liquidation", "liquidations", "trump", "binance", "tether", "stolen", "drained", "all-time high",
    "record high", "crash", "rate cut", "tariff", "tariffs", "scandal", "divorce", "affair", "resigns",
    "steps down", "ousted", "fired", "indicted", "arrested", "dies", "died", "hospitalized", "convicted",
    "pardon", "pardons", "pardoned", "sanctions", "war", "collapse",
]
COIN_TAGS = {
    "BTC": ("bitcoin", "btc"), "ETH": ("ethereum", "ether", "eth"), "SOL": ("solana", "sol"),
    "DOGE": ("dogecoin", "doge"), "PEPE": ("pepe",), "WIF": ("dogwifhat", "wif"), "SHIB": ("shiba", "shib"),
    "BONK": ("bonk",), "XRP": ("xrp", "ripple"), "MEME": ("memecoin", "memecoins", "meme coin", "meme coins"),
    "NVDA": ("nvidia", "nvda"), "TSLA": ("tesla", "tsla"),
}

# Люди, чьи новости двигают рынок: поисковый запрос → (имя по-русски, на что влияет)
DEFAULT_PEOPLE = {
    "Elon Musk": ("Илон Маск", "DOGE, Tesla, настроение мемкоинов"),
    "Donald Trump": ("Дональд Трамп", "весь рынок: пошлины, крипто-политика, доллар"),
    "Jensen Huang": ("Дженсен Хуанг (Nvidia)", "Nvidia → AI-акции → аппетит к риску → BTC"),
    "Jerome Powell": ("Джером Пауэлл (ФРС)", "ставки → весь рынок"),
    "Michael Saylor": ("Майкл Сэйлор (Strategy)", "BTC: крупнейший корпоративный покупатель"),
    "Changpeng Zhao": ("CZ (Binance)", "BNB, Binance, весь крипторынок"),
    "Vitalik Buterin": ("Виталик Бутерин", "ETH"),
    "Larry Fink": ("Ларри Финк (BlackRock)", "ETF на BTC/ETH"),
    "Gary Gensler OR Paul Atkins SEC": ("Глава SEC", "регулирование крипты, ETF"),
    "Sam Altman": ("Сэм Альтман (OpenAI)", "AI-сектор, аппетит к риску"),
}


def _words_re(words):
    return re.compile(r"\b(" + "|".join(re.escape(w) for w in words) + r")\b", re.IGNORECASE)


BULL_RE, BEAR_RE, HOT_RE = _words_re(BULL_WORDS), _words_re(BEAR_WORDS), _words_re(HOT_WORDS)
COIN_RES = {tag: _words_re(ws) for tag, ws in COIN_TAGS.items()}


def score_headline(title: str) -> dict:
    """Оценка заголовка: score>0 позитив, <0 негатив; hot — важная; coins; why — найденные слова."""
    bull = [m.lower() for m in BULL_RE.findall(title)]
    bear = [m.lower() for m in BEAR_RE.findall(title)]
    return {
        "score": len(bull) - len(bear),
        "hot": bool(HOT_RE.search(title)),
        "coins": [t for t, rx in COIN_RES.items() if rx.search(title)],
        "bull": bull, "bear": bear,
    }


def format_headline(item: dict) -> str:
    s = score_headline(item["title"])
    score = item.get("ai_sentiment")
    if score is None:
        score = s["score"]
    if score > 0:
        verdict = "🟢 <b>ПОЗИТИВ</b> → скорее 📈"
    elif score < 0:
        verdict = "🔴 <b>НЕГАТИВ</b> → скорее 📉"
    else:
        verdict = "⚪ <b>НЕЙТРАЛЬНО</b> → явного влияния нет"
    if s["hot"]:
        verdict += "  🔥 важное"
    lines = [verdict]
    if item.get("person"):
        lines.append(f"👤 {html.escape(item['person'])}")
    title = item.get("ru") or item["title"]
    lines.append(f"<b><a href=\"{html.escape(item['link'], quote=True)}\">{html.escape(title)}</a></b>")
    when = item["dt"].strftime("%d.%m %H:%M") if item.get("dt") else ""
    tags = " ".join(f"#{c}" for c in s["coins"])
    lines.append(f"<i>{html.escape(item['source'])} {when}</i> {tags}".rstrip())
    if item.get("explain"):
        lines.append(f"💡 <b>Что это значит:</b> {html.escape(item['explain'])}")
    if item.get("ai_sentiment") is None:
        why = [f"+{w}" for w in dict.fromkeys(s["bull"])] + [f"−{w}" for w in dict.fromkeys(s["bear"])]
        if why:
            lines.append("Почему такая оценка: " + ", ".join(why))
    lines.append(f"🪙 Повлияет на: {headline_coins(item, s)}")
    return "\n".join(lines)


PEOPLE_COINS = {
    "Илон Маск": "DOGE сильнее всего, мемкоины, немного BTC",
    "Дональд Трамп": "BTC и весь рынок; мемкоин TRUMP",
    "Дженсен Хуанг (Nvidia)": "акции Nvidia → BTC и AI-токены (FET, RENDER) через аппетит к риску",
    "Джером Пауэлл (ФРС)": "BTC, ETH и весь рынок; мемкоины сильнее всего",
    "Майкл Сэйлор (Strategy)": "BTC",
    "CZ (Binance)": "BNB, затем весь рынок",
    "Виталик Бутерин": "ETH и токены экосистемы Ethereum",
    "Ларри Финк (BlackRock)": "BTC и ETH (через ETF)",
    "Глава SEC": "весь рынок, особенно альткоины (XRP, SOL)",
    "Сэм Альтман (OpenAI)": "AI-токены (WLD, FET), слабо BTC",
}
CRYPTO_COIN_NAMES = {"BTC", "ETH", "SOL", "DOGE", "PEPE", "WIF", "SHIB", "BONK", "XRP"}


def headline_coins(item: dict, s: dict) -> str:
    if item.get("person") in PEOPLE_COINS:
        return PEOPLE_COINS[item["person"]]
    coins = [c for c in s["coins"] if c in CRYPTO_COIN_NAMES]
    if "MEME" in s["coins"]:
        coins += [c for c in ("DOGE", "PEPE", "WIF", "BONK") if c not in coins]
    if "NVDA" in s["coins"] or "TSLA" in s["coins"]:
        coins.append("BTC (через настроение фондового рынка)")
    if coins:
        extra = " и весь рынок" if s["hot"] and ("BTC" in coins) else ""
        return ", ".join(dict.fromkeys(coins)) + extra
    return "BTC и рынок в целом, слабо" if s["hot"] else "явно ни на какую — скорее фон"


def _parse_rss(content: bytes, source: str) -> list[dict]:
    root = ET.fromstring(content)
    out = []
    for it in root.iter("item"):
        title = (it.findtext("title") or "").strip()
        link = (it.findtext("link") or "").strip()
        if not title or not link:
            continue
        src = source or (it.findtext("source") or "Google News").strip()
        if not source and " - " in title:  # Google News: "Заголовок - Издание"
            title = title.rsplit(" - ", 1)[0]
        dt = None
        try:
            dt = parsedate_to_datetime(it.findtext("pubDate") or "").astimezone(TZ)
        except (TypeError, ValueError):
            pass
        out.append({"title": title, "link": link, "source": src, "dt": dt})
    return out


def _by_date(items: list[dict]) -> list[dict]:
    return sorted(items, key=lambda x: x["dt"] or datetime.min.replace(tzinfo=TZ), reverse=True)


# ─────────────────────────── перевод и объяснение новостей ───────────────────────────

ANTHROPIC_API_KEY = os.getenv("ANTHROPIC_API_KEY", "").strip()
CLAUDE_MODEL = os.getenv("CLAUDE_MODEL", "claude-haiku-5-5")
_ENRICH_CACHE: dict[str, dict] = {}
_ENRICH_SEM = asyncio.Semaphore(5)

# (ключевые слова, объяснение) — первое совпадение побеждает
EXPLAIN_RULES = [
    (("hack", "hacked", "exploit", "exploited", "stolen", "drained"),
     "Взлом или кража средств. Подрывает доверие — обычно давит на рынок, сильнее всего на пострадавший токен."),
    (("liquidation", "liquidations", "liquidated"),
     "Массовые принудительные закрытия позиций с плечом. Они усиливают движение цены в ту же сторону."),
    (("etf",), "Новость про биржевые фонды (ETF) — через них в крипту заходят крупные деньги. "
               "Одобрение или приток денег — позитив, отказ или отток — негатив."),
    (("fed", "fomc", "powell", "rate cut", "rate cuts", "rate hike", "interest rate"),
     "Новость про ставку ФРС. Снижение ставки = больше дешёвых денег → позитив для крипты; повышение — негатив."),
    (("tariff", "tariffs", "sanctions", "war", "attack"),
     "Геополитика или торговые войны. Инвесторы уходят от риска — крипта и акции обычно проседают."),
    (("sec", "lawsuit", "sues", "sued", "charges", "charged", "crackdown", "investigation", "probe", "ban", "bans"),
     "Давление регулятора или суд. Создаёт неопределённость — обычно негатив для затронутого проекта и рынка."),
    (("arrest", "arrested", "indicted", "convicted", "jail", "prison", "guilty"),
     "Уголовное дело против известного человека. Может ударить по его компании/токену и по настроению рынка."),
    (("scandal", "divorce", "affair", "cheating", "cheated"),
     "Личный скандал известного человека. Может ненадолго ударить по его компании и общему настроению."),
    (("resign", "resigns", "resigned", "steps down", "ousted", "fired"),
     "Смена руководства. Неопределённость по компании — давление на её акции или токен."),
    (("dies", "died", "death", "hospitalized"),
     "Проблемы со здоровьем или смерть ключевой фигуры. Резкая неопределённость — возможна волатильность."),
    (("pardon", "pardons", "pardoned"), "Помилование. Обычно воспринимается рынком как сигнал смягчения к крипте."),
    (("buys", "bought", "buying", "accumulate", "accumulates", "reserve", "invests"),
     "Крупный игрок покупает — спрос растёт, это поддерживает цену."),
    (("sells", "sold", "selling", "dump", "dumps", "dumped"),
     "Крупный игрок продаёт — давление на цену."),
    (("record high", "all-time high", "ath"),
     "Цена обновила рекорд — рынок на подъёме, но рядом с рекордами часто фиксируют прибыль."),
    (("crash", "crashes", "plunge", "plunges", "tumble", "tumbles", "collapse", "collapses", "sell-off", "selloff"),
     "Резкое падение. Может потянуть за собой остальной рынок."),
    (("listing", "lists", "listed", "delist", "delists"),
     "Листинг/делистинг на бирже. Листинг обычно поднимает токен, делистинг — роняет."),
    (("nvidia", "openai", " ai "), "Новость из мира AI. Сильный AI-сектор повышает аппетит к риску, что помогает и крипте."),
]
_EXPLAIN_RES = [(_words_re(k), t) for k, t in EXPLAIN_RULES]


def explain_rule(title: str) -> str:
    for rx, text in _EXPLAIN_RES:
        if rx.search(title):
            return text
    return ""


async def translate_ru(client: httpx.AsyncClient, text: str) -> str | None:
    try:
        r = await client.get("https://translate.googleapis.com/translate_a/single", timeout=10,
                             params={"client": "gtx", "sl": "auto", "tl": "ru", "dt": "t", "q": text})
        r.raise_for_status()
        return "".join(part[0] for part in r.json()[0] if part and part[0]).strip() or None
    except Exception as e:  # noqa: BLE001
        log.debug("Перевод не удался: %s", e)
        return None


async def claude_enrich(client: httpx.AsyncClient, item: dict) -> dict | None:
    prompt = (
        "Ты помогаешь трейдеру криптофьючерсов. Вот заголовок новости"
        + (f" (про человека: {item['person']})" if item.get("person") else "") + ":\n"
        f"{item['title']}\n\n"
        "Ответь ТОЛЬКО JSON без пояснений вокруг: "
        '{"ru": "точный перевод заголовка на русский", '
        '"explain": "1–2 коротких предложения простыми словами: что произошло и как это может повлиять на крипторынок", '
        '"sentiment": "positive" | "negative" | "neutral"}'
    )
    try:
        r = await client.post(
            "https://api.anthropic.com/v1/messages", timeout=30,
            headers={"x-api-key": ANTHROPIC_API_KEY, "anthropic-version": "2023-06-01"},
            json={"model": CLAUDE_MODEL, "max_tokens": 300, "messages": [{"role": "user", "content": prompt}]},
        )
        r.raise_for_status()
        text = "".join(b.get("text", "") for b in r.json().get("content", []))
        data = json.loads(text[text.find("{"): text.rfind("}") + 1])
        sent = {"positive": 1, "negative": -1, "neutral": 0}.get(str(data.get("sentiment")).lower())
        return {"ru": str(data.get("ru") or "").strip() or None,
                "explain": str(data.get("explain") or "").strip(), "ai_sentiment": sent}
    except Exception as e:  # noqa: BLE001
        log.warning("Claude API не ответил, использую бесплатный перевод: %s", e)
        return None


async def _enrich_one(client: httpx.AsyncClient, item: dict) -> None:
    cached = _ENRICH_CACHE.get(item["link"])
    if cached is None:
        async with _ENRICH_SEM:
            cached = await claude_enrich(client, item) if ANTHROPIC_API_KEY else None
            if cached is None:
                cached = {"ru": await translate_ru(client, item["title"]),
                          "explain": explain_rule(item["title"]), "ai_sentiment": None}
        if cached.get("ru"):  # не кэшируем неудачи — попробуем ещё раз позже
            _ENRICH_CACHE[item["link"]] = cached
    item.update(cached)


async def enrich(app: Application, items: list[dict]) -> list[dict]:
    """Добавляет к новостям перевод (item['ru']) и объяснение (item['explain'])."""
    client = app.bot_data["http"]
    await asyncio.gather(*(_enrich_one(client, it) for it in items))
    if len(_ENRICH_CACHE) > 3000:
        _ENRICH_CACHE.clear()
    return items


async def fetch_crypto_news(app: Application) -> list[dict]:
    client = app.bot_data["http"]
    items = []
    for source, url in NEWS_FEEDS:
        try:
            r = await client.get(url, timeout=15, follow_redirects=True)
            r.raise_for_status()
            items += _parse_rss(r.content, source)
        except Exception as e:  # noqa: BLE001
            log.warning("Лента %s не загрузилась: %s", source, e)
    return _by_date(items)


def all_people(store: dict) -> dict:
    people = dict(DEFAULT_PEOPLE)
    for cfg in store["chats"].values():
        for q in cfg.get("people_extra", []):
            people.setdefault(q, (q, ""))
    return people


async def fetch_people_news(app: Application) -> list[dict]:
    client = app.bot_data["http"]
    items = []
    for query, (name, impact) in all_people(app.bot_data["store"]).items():
        q = query if " OR " in query else f'"{query}"'
        try:
            r = await client.get("https://news.google.com/rss/search", timeout=15, follow_redirects=True,
                                 params={"q": f"{q} when:2d", "hl": "en-US", "gl": "US", "ceid": "US:en"})
            r.raise_for_status()
            got = _parse_rss(r.content, "")[:8]
        except Exception as e:  # noqa: BLE001
            log.warning("Новости о %s не загрузились: %s", name, e)
            continue
        for it in got:
            it.update(person=name, impact=impact, query=query)
        items += got
    # одна статья могла найтись по нескольким людям — оставляем того, чьё имя есть в заголовке
    def mentions(it):
        last = it["query"].split(" OR ")[0].split()[-1].lower()
        return last in it["title"].lower()
    uniq = {}
    for it in items:
        cur = uniq.get(it["link"])
        if cur is None or (mentions(it) and not mentions(cur)):
            uniq[it["link"]] = it
    return _by_date(list(uniq.values()))


async def _push_fresh(app: Application, items: list[dict], seen_key: str, flag: str, header: str) -> None:
    seen: set = app.bot_data[seen_key]
    first_run = not seen
    fresh = [it for it in items if it["link"] not in seen]
    seen.update(it["link"] for it in items)
    if first_run:
        return  # при запуске не заваливаем старыми новостями
    now = datetime.now(TZ)
    for it in reversed(fresh):
        # алерт только по действительно свежим новостям: поисковики часто
        # добавляют в выдачу статьи с опозданием на несколько часов
        if not it.get("dt"):
            continue
        age_min = (now - it["dt"]).total_seconds() / 60
        if age_min > ALERT_MAX_AGE_MIN or age_min < -10:
            continue
        s = score_headline(it["title"])
        if s["hot"] or abs(s["score"]) >= 2:
            await enrich(app, [it])
            ago = "только что" if age_min < 2 else f"{int(age_min)} мин назад"
            await broadcast(app, f"{header} · <i>{ago}</i>\n" + format_headline(it), flag)


async def job_crypto_news(ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Каждые 5 минут: новые важные крипто-заголовки → алерт."""
    app = ctx.application
    items = await fetch_crypto_news(app)
    if items:
        app.bot_data["news_cache"] = items
        await _push_fresh(app, items, "seen_news", "crypto", "🗞 <b>Крипто-новость</b>")


async def job_people_news(ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Каждые 10 минут: новости о ключевых людях → алерт о важных."""
    app = ctx.application
    items = await fetch_people_news(app)
    if items:
        app.bot_data["people_cache"] = items
        await _push_fresh(app, items, "seen_people", "people", "👤 <b>Новость о человеке, двигающем рынок</b>")


# ─────────────────────────── цены ───────────────────────────

async def poll_prices(ctx: ContextTypes.DEFAULT_TYPE) -> None:
    app = ctx.application
    try:
        r = await app.bot_data["http"].get(f"{FAPI}/fapi/v1/ticker/price", timeout=10)
        r.raise_for_status()
        data = r.json()
    except Exception as e:  # noqa: BLE001
        log.warning("Цены не получены: %s", e)
        return
    now = time.time()
    hist = app.bot_data["hist"]
    maxlen = HISTORY_MINUTES * 60 // POLL_SECONDS + 5
    for item in data:
        dq = hist.get(item["symbol"])
        if dq is None:
            dq = hist[item["symbol"]] = deque(maxlen=maxlen)
        dq.append((now, float(item["price"])))
    await check_spikes(app, now)


def price_move(dq: deque, now: float, window_sec: int) -> tuple[float, float, float]:
    """Максимальное движение за окно: (изменение %, текущая цена, цена-база)."""
    pts = [p for ts, p in dq if ts >= now - window_sec]
    cur = dq[-1][1]
    lo, hi = min(pts), max(pts)
    up = (cur - lo) / lo * 100
    down = (cur - hi) / hi * 100
    return (up, cur, lo) if up >= -down else (down, cur, hi)


async def check_spikes(app: Application, now: float) -> None:
    store, hist = app.bot_data["store"], app.bot_data["hist"]
    cooldown = app.bot_data["cooldown"]
    for chat_id, cfg in list(store["chats"].items()):
        if not cfg.get("prices", True):
            continue
        window = int(cfg.get("window", DEFAULT_WINDOW))
        for sym, thr in cfg["watch"].items():
            dq = hist.get(sym)
            if not dq or len(dq) < 2:
                continue
            move, cur, base = price_move(dq, now, window * 60)
            if abs(move) < float(thr):
                continue
            key = f"{chat_id}:{sym}"
            if now - cooldown.get(key, 0) < ALERT_COOLDOWN:
                continue
            cooldown[key] = now
            icon = "🚀 Резкий рост" if move > 0 else "🔻 Резкое падение"
            text = (f"{icon}: <b>{sym}</b> {move:+.2f}% за {window} мин\n"
                    f"Цена: {fmt_price(cur)} (было {fmt_price(base)})")
            try:
                await send(app.bot, int(chat_id), text)
            except Exception as e:  # noqa: BLE001
                log.warning("Алерт не отправлен %s: %s", chat_id, e)


def normalize_symbol(raw: str, known: dict) -> str | None:
    s = raw.upper().replace("/", "").replace("-", "")
    candidates = [s, s + "USDT", "1000" + s, "1000" + s + "USDT"]
    for c in candidates:
        if c in known:
            return c
    return None


# ─────────────────────────── задачи по расписанию ───────────────────────────

async def refresh_calendar(ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Раз в 30 минут: обновить календарь и поставить напоминания на важные новости."""
    app = ctx.application
    events = await get_events(app)
    scheduled: set = app.bot_data["scheduled"]
    now = datetime.now(TZ)

    groups: dict[datetime, list[dict]] = {}
    for ev in events:
        if ev["impact"] == "High" and is_relevant(ev) and ev["dt"] > now:
            groups.setdefault(ev["dt"], []).append(ev)

    for dt, evs in groups.items():
        key = dt.isoformat()
        if key in scheduled:
            continue
        scheduled.add(key)
        remind_at = dt - timedelta(minutes=REMIND_BEFORE_MIN)
        if remind_at > now:
            app.job_queue.run_once(job_remind, when=remind_at, data=evs, name=f"remind:{key}")
        app.job_queue.run_once(job_snapshot, when=dt, data=key, name=f"snap:{key}")
        app.job_queue.run_once(job_reaction, when=dt + timedelta(minutes=REACTION_AFTER_MIN),
                               data={"key": key, "events": evs}, name=f"react:{key}")
        log.info("Запланированы напоминания на %s (%d событий)", key, len(evs))


async def job_remind(ctx: ContextTypes.DEFAULT_TYPE) -> None:
    evs = ctx.job.data
    await translate_events(ctx.application, evs)
    text = f"⏰ <b>Через {REMIND_BEFORE_MIN} минут важная новость:</b>\n\n" + \
           "\n\n".join(format_event(e) for e in evs)
    await broadcast(ctx.application, text, "news")


def _btc_price(app: Application) -> float | None:
    dq = app.bot_data["hist"].get("BTCUSDT")
    return dq[-1][1] if dq else None


async def job_snapshot(ctx: ContextTypes.DEFAULT_TYPE) -> None:
    price = _btc_price(ctx.application)
    if price:
        ctx.application.bot_data["snaps"][ctx.job.data] = price


async def job_reaction(ctx: ContextTypes.DEFAULT_TYPE) -> None:
    app = ctx.application
    key, evs = ctx.job.data["key"], ctx.job.data["events"]
    before = app.bot_data["snaps"].pop(key, None)
    after = _btc_price(app)
    if not before or not after:
        return
    ch = (after - before) / before * 100
    arrow = "📈" if ch > 0.15 else "📉" if ch < -0.15 else "➖"
    names = ", ".join(html.escape(e["title"]) for e in evs)
    text = (f"📊 <b>Реакция рынка</b> на: {names}\n"
            f"BTC за {REACTION_AFTER_MIN} мин: {arrow} {ch:+.2f}% "
            f"({fmt_price(before)} → {fmt_price(after)})")
    await broadcast(app, text, "news")


async def job_digest(ctx: ContextTypes.DEFAULT_TYPE) -> None:
    text = await today_text(ctx.application)
    await broadcast(ctx.application, "☀️ <b>Доброе утро! План на сегодня</b>\n\n" + text, "news")


async def today_text(app: Application) -> str:
    events = await get_events(app)
    if not events:
        return "Не удалось загрузить календарь, попробуйте позже."
    now = datetime.now(TZ)
    todays = [e for e in events if e["dt"].date() == now.date() and is_relevant(e)]
    await translate_events(app, todays + [e for e in events if is_relevant(e) and e["dt"] >= now][:3])
    if todays:
        return "\n\n".join(format_event(e) for e in todays)
    upcoming = [e for e in events if is_relevant(e) and e["dt"] >= now][:3]
    text = "Сегодня важных макро-новостей нет 😴"
    if upcoming:
        text += "\n\n<b>Ближайшие:</b>\n\n" + "\n\n".join(format_event(e, with_date=True) for e in upcoming)
    else:
        text += "\nДо конца недели тоже тихо. Смотри /crypto — крипто-новости идут постоянно."
    return text


# ─────────────────────────── команды ───────────────────────────

HELP = (
    "<b>📊 Бот новостей и алертов для фьючерсов</b>\n"
    "Пользуйся кнопками меню снизу 👇 или командами:\n\n"
    "/outlook — 🔮 мой прогноз на неделю: куда скорее пойдёт рынок\n"
    "/test — 🧪 проверить, что уведомления приходят\n"
    "/today — новости на сегодня и моё мнение по направлению\n"
    "/week — важные новости на 10 дней вперёд + итоги вышедших\n"
    "/next — 8 ближайших новостей с прогнозом\n"
    "/crypto — свежие крипто-новости: 🟢 позитив / 🔴 негатив / ⚪ нейтрально\n"
    "/people — новости о Маске, Трампе, главе Nvidia, Пауэлле и др.\n"
    "/peoplelist — за кем слежу · /addperson Имя · /delperson Имя\n"
    "/prices — цены и изменение за 24ч по вашим монетам\n"
    "/list — что отслеживается и пороги алертов\n"
    "/watch PEPE 5 — следить за монетой (порог 5% за окно)\n"
    "/unwatch PEPE — убрать монету\n"
    "/window 5 — окно для алертов в минутах (1–60)\n"
    "/news on|off — напоминания о новостях\n"
    "/alerts — 🔔 меню алертов (вкл/выкл + тест)\n"
    "/cryptoalerts on|off — алерты о важных крипто-новостях\n"
    "/peoplealerts on|off — алерты о скандалах/заявлениях людей\n"
    "/stop — отписаться от всего\n\n"
    "🔴 высокая важность, 🟠 средняя. Время — МСК.\n"
    "<i>Оценки направления — эвристика, не финансовый совет.</i>"
)


async def cmd_start(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    get_chat(ctx.bot_data["store"], update.effective_chat.id, create=True)
    await update.message.reply_html("✅ Вы подписаны на новости и алерты. Меню — кнопки снизу 👇\n\n" + HELP,
                                    reply_markup=MENU)


async def cmd_help(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    await update.message.reply_html(HELP, reply_markup=MENU)


async def cmd_today(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    text = await today_text(ctx.application)
    await send(ctx.bot, update.effective_chat.id, "📅 <b>Сегодня</b>\n\n" + text)


def actual_verdict(ev: dict) -> str:
    """Для вышедшей новости: факт vs прогноз → куда это толкало рынок."""
    act, fc = parse_num(ev.get("actual")), parse_num(ev.get("forecast"))
    if act is None:
        return ""
    title = ev["title"].lower()
    sense = 0
    for patterns, sgn, _ in RULES_RE:
        if any(p.search(title) for p in patterns):
            sense = sgn
            break
    txt = f"факт {html.escape(ev['actual'])}"
    if fc is None:
        return txt
    txt += f" vs прогноз {html.escape(ev['forecast'])}"
    if act == fc or not sense:
        return txt + " → ⚖️"
    return txt + (" → 📈" if (act > fc) == (sense > 0) else " → 📉")


async def cmd_week(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    events = await get_events(ctx.application)
    if not events:
        await update.message.reply_text("Не удалось загрузить календарь, попробуйте позже.")
        return
    now = datetime.now(TZ)
    high = [e for e in events if e["impact"] == "High" and is_relevant(e)]
    past = [e for e in high if now - timedelta(days=3) <= e["dt"] < now]
    future = [e for e in high if e["dt"] >= now and e["dt"] <= now + timedelta(days=10)]
    await translate_events(ctx.application, past + future)
    days = ["Пн", "Вт", "Ср", "Чт", "Пт", "Сб", "Вс"]
    out = ["🗓 <b>Важные новости (🔴)</b>\nОбщий вывод по неделе — кнопка 🔮 Прогноз"]
    if future:
        out.append("\n<b>⏭ ВПЕРЕДИ</b>")
        cur_day = None
        for e in future:
            d = e["dt"].date()
            if d != cur_day:
                cur_day = d
                out.append(f"\n<b>━━ {days[d.weekday()]} {d.strftime('%d.%m')} ━━</b>")
            out.append(format_event(e) + "\n")
    else:
        out.append("\nВ ближайшие 10 дней важных новостей в календаре нет.")
    if past:
        out.append("\n<b>✅ УЖЕ ВЫШЛИ (3 дня)</b>")
        for e in past:
            v = actual_verdict(e)
            out.append(f"• {e['dt'].strftime('%d.%m %H:%M')} {FLAGS.get(e['country'], e['country'])} "
                       f"{html.escape(e.get('ru') or e['title'])}" + (f" — {v}" if v else ""))
    await send(ctx.bot, update.effective_chat.id, "\n".join(out))


async def cmd_crypto(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    items = ctx.bot_data.get("news_cache") or await fetch_crypto_news(ctx.application)
    if not items:
        await update.message.reply_text("Не удалось загрузить крипто-новости, попробуйте позже.")
        return
    ctx.bot_data["news_cache"] = items
    top = await enrich(ctx.application, items[:10])
    text = "🗞 <b>Свежие крипто-новости</b>\n\n" + "\n\n".join(format_headline(it) for it in top)
    await send(ctx.bot, update.effective_chat.id, text)


async def cmd_people(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    items = ctx.bot_data.get("people_cache")
    if not items:
        await update.message.reply_text("Собираю новости о людях, это ~20 секунд…")
        items = await fetch_people_news(ctx.application)
        ctx.bot_data["people_cache"] = items
    if not items:
        await update.message.reply_text("Не удалось загрузить новости о людях, попробуйте позже.")
        return
    # сначала важные и с явной оценкой, максимум 2 на человека
    ranked = sorted(items, key=lambda it: (score_headline(it["title"])["hot"],
                                           abs(score_headline(it["title"])["score"])), reverse=True)
    per, picked = {}, []
    for it in ranked:
        if per.get(it["person"], 0) < 2:
            per[it["person"]] = per.get(it["person"], 0) + 1
            picked.append(it)
        if len(picked) >= 12:
            break
    picked = await enrich(ctx.application, _by_date(picked))
    text = ("👤 <b>Новости о людях, которые двигают рынок</b>\n\n" + await scheduled_people_text(ctx.application)
            + "\n\n<b>🗞 Последние новости (2 дня):</b>\n\n" + "\n\n".join(format_headline(i) for i in picked))
    await send(ctx.bot, update.effective_chat.id, text)


async def cmd_addperson(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    store = ctx.bot_data["store"]
    cfg = get_chat(store, update.effective_chat.id, create=True)
    name = " ".join(ctx.args).strip()
    if not name:
        await update.message.reply_text("Пример: /addperson Cathie Wood  (имя лучше писать по-английски)")
        return
    extra = cfg.setdefault("people_extra", [])
    if name not in extra:
        extra.append(name)
        save_store(store)
    ctx.bot_data["people_cache"] = []
    await update.message.reply_text(f"✅ Слежу за новостями о: {name}")


async def cmd_delperson(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    store = ctx.bot_data["store"]
    cfg = get_chat(store, update.effective_chat.id, create=True)
    name = " ".join(ctx.args).strip().lower()
    extra = cfg.get("people_extra", [])
    match = next((p for p in extra if p.lower() == name), None)
    if not match:
        await update.message.reply_text("Такого человека нет в вашем списке. /peoplelist — список")
        return
    extra.remove(match)
    save_store(store)
    await update.message.reply_text(f"Убрал: {match}")


async def cmd_peoplelist(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    cfg = get_chat(ctx.bot_data["store"], update.effective_chat.id, create=True)
    lines = ["👤 <b>За кем слежу:</b>"]
    lines += [f"• {n} — {html.escape(i)}" for n, i in DEFAULT_PEOPLE.values()]
    lines += [f"• {html.escape(p)} (добавлен вами)" for p in cfg.get("people_extra", [])]
    lines.append("\nДобавить: /addperson Имя  ·  убрать своего: /delperson Имя")
    await update.message.reply_html("\n".join(lines))


async def cmd_next(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    events = await get_events(ctx.application)
    now = datetime.now(TZ)
    nxt = [e for e in events if is_relevant(e) and e["dt"] >= now][:8]
    await translate_events(ctx.application, nxt)
    if not nxt:
        await update.message.reply_text("Ближайших важных новостей на этой неделе нет.")
        return
    await send(ctx.bot, update.effective_chat.id,
               "⏭ <b>Ближайшие новости</b>\n\n" + "\n\n".join(format_event(e, with_date=True) for e in nxt))


async def cmd_prices(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    cfg = get_chat(ctx.bot_data["store"], update.effective_chat.id, create=True)
    try:
        r = await ctx.bot_data["http"].get(f"{FAPI}/fapi/v1/ticker/24hr", timeout=15)
        r.raise_for_status()
        data = {x["symbol"]: x for x in r.json()}
    except Exception as e:  # noqa: BLE001
        await update.message.reply_text(f"Не удалось получить цены с Binance: {e}")
        return
    lines = ["💰 <b>Цены (Binance Futures, 24ч)</b>\n"]
    for sym in cfg["watch"]:
        x = data.get(sym)
        if not x:
            continue
        ch = float(x["priceChangePercent"])
        icon = "🟢" if ch >= 0 else "🔴"
        lines.append(f"{icon} <b>{sym}</b>  {fmt_price(float(x['lastPrice']))}  {ch:+.2f}%")
    await send(ctx.bot, update.effective_chat.id, "\n".join(lines))


async def cmd_list(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    cfg = get_chat(ctx.bot_data["store"], update.effective_chat.id, create=True)
    lines = [f"👀 <b>Отслеживаю</b> (окно {cfg['window']} мин):"]
    lines += [f"• {s} — порог {t}%" for s, t in cfg["watch"].items()]
    lines.append(f"\nНовости: {'вкл' if cfg['news'] else 'выкл'} | Алерты: {'вкл' if cfg['prices'] else 'выкл'}")
    await update.message.reply_html("\n".join(lines))


async def cmd_watch(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    store = ctx.bot_data["store"]
    cfg = get_chat(store, update.effective_chat.id, create=True)
    if not ctx.args:
        await update.message.reply_text("Пример: /watch PEPE 5")
        return
    sym = normalize_symbol(ctx.args[0], ctx.bot_data["hist"])
    if not sym:
        await update.message.reply_text("Не нашёл такую монету на Binance Futures. Пример: /watch WIF или /watch 1000PEPEUSDT")
        return
    try:
        thr = float(ctx.args[1].replace(",", ".")) if len(ctx.args) > 1 else 3.0
    except ValueError:
        await update.message.reply_text("Порог должен быть числом, например /watch PEPE 5")
        return
    cfg["watch"][sym] = max(0.1, thr)
    save_store(store)
    await update.message.reply_text(f"✅ Слежу за {sym}, порог {cfg['watch'][sym]}% за {cfg['window']} мин")


async def cmd_unwatch(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    store = ctx.bot_data["store"]
    cfg = get_chat(store, update.effective_chat.id, create=True)
    if not ctx.args:
        await update.message.reply_text("Пример: /unwatch PEPE")
        return
    raw = ctx.args[0].upper()
    sym = next((s for s in cfg["watch"] if s in (raw, raw + "USDT", "1000" + raw + "USDT", "1000" + raw)), None)
    if not sym:
        await update.message.reply_text("Эта монета не отслеживается. /list — список")
        return
    cfg["watch"].pop(sym)
    save_store(store)
    await update.message.reply_text(f"Убрал {sym}")


async def cmd_window(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    store = ctx.bot_data["store"]
    cfg = get_chat(store, update.effective_chat.id, create=True)
    try:
        w = int(ctx.args[0])
        assert 1 <= w <= HISTORY_MINUTES
    except (IndexError, ValueError, AssertionError):
        await update.message.reply_text(f"Пример: /window 5 (от 1 до {HISTORY_MINUTES} минут)")
        return
    cfg["window"] = w
    save_store(store)
    await update.message.reply_text(f"Окно алертов: {w} мин")


def _toggle(flag: str, label: str):
    async def handler(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
        store = ctx.bot_data["store"]
        cfg = get_chat(store, update.effective_chat.id, create=True)
        arg = (ctx.args[0].lower() if ctx.args else "")
        if arg not in ("on", "off"):
            await update.message.reply_text(f"Пример: /{'news' if flag == 'news' else 'alerts'} on или off")
            return
        cfg[flag] = arg == "on"
        save_store(store)
        await update.message.reply_text(f"{label}: {'включены ✅' if cfg[flag] else 'выключены ❌'}")
    return handler


async def cmd_stop(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    store = ctx.bot_data["store"]
    store["chats"].pop(str(update.effective_chat.id), None)
    save_store(store)
    await update.message.reply_text("Отписал. /start — подписаться снова.")


# ─────────────────────────── перевод календаря ───────────────────────────

TITLE_RU = [  # (кусок английского названия, русское) — первое совпадение
    ("non farm payrolls", "Занятость вне с/х (NFP)"), ("nonfarm payrolls", "Занятость вне с/х (NFP)"),
    ("non-farm employment change", "Занятость вне с/х (NFP)"), ("adp", "Занятость от ADP"),
    ("unemployment rate", "Уровень безработицы"), ("initial jobless claims", "Первичные заявки на пособие по безработице"),
    ("unemployment claims", "Заявки на пособие по безработице"), ("continuing jobless claims", "Повторные заявки на пособие"),
    ("jolts", "Вакансии JOLTS"), ("job openings", "Вакансии JOLTS"),
    ("average hourly earnings", "Средняя почасовая зарплата"),
    ("core inflation rate", "Базовая инфляция"), ("core cpi", "Базовая инфляция (Core CPI)"),
    ("inflation rate", "Инфляция (CPI)"), ("cpi", "Инфляция (CPI)"),
    ("core pce", "Базовый индекс PCE (любимая инфляция ФРС)"), ("pce", "Индекс расходов PCE (инфляция)"),
    ("ppi", "Цены производителей (PPI)"), ("producer price", "Цены производителей (PPI)"),
    ("fed interest rate decision", "Решение ФРС по ставке"), ("federal funds rate", "Решение ФРС по ставке"),
    ("fomc minutes", "Протокол заседания ФРС"), ("fomc press conference", "Пресс-конференция ФРС"),
    ("fomc economic projections", "Экономические прогнозы ФРС"),
    ("fed chair powell", "Выступление главы ФРС Пауэлла"), ("powell", "Выступление главы ФРС Пауэлла"),
    ("ecb interest rate decision", "Решение ЕЦБ по ставке"), ("main refinancing rate", "Решение ЕЦБ по ставке"),
    ("ecb president lagarde", "Выступление главы ЕЦБ Лагард"), ("lagarde", "Выступление главы ЕЦБ Лагард"),
    ("boe interest rate decision", "Решение Банка Англии по ставке"), ("official bank rate", "Решение Банка Англии по ставке"),
    ("boj interest rate decision", "Решение Банка Японии по ставке"),
    ("gdp growth rate", "Рост ВВП"), ("gdp", "ВВП"),
    ("retail sales", "Розничные продажи"), ("ism manufacturing pmi", "Деловая активность в промышленности (ISM)"),
    ("ism services pmi", "Деловая активность в услугах (ISM)"), ("ism non-manufacturing", "Деловая активность в услугах (ISM)"),
    ("manufacturing pmi", "Индекс PMI в промышленности"), ("services pmi", "Индекс PMI в услугах"),
    ("michigan consumer sentiment", "Настроения потребителей (Мичиган)"), ("consumer confidence", "Доверие потребителей"),
    ("durable goods", "Заказы товаров длительного пользования"), ("industrial production", "Промышленное производство"),
    ("crude oil inventories", "Запасы нефти"), ("existing home sales", "Продажи жилья на вторичном рынке"),
    ("new home sales", "Продажи новых домов"), ("building permits", "Разрешения на строительство"),
    ("housing starts", "Новое жилищное строительство"), ("trade balance", "Торговый баланс"),
]
_TITLE_RU_RES = [(re.compile(rf"\b{re.escape(k)}\b", re.IGNORECASE), v) for k, v in TITLE_RU]
_TITLE_CACHE: dict[str, str] = {}


async def translate_events(app: Application, events: list[dict]) -> list[dict]:
    client = app.bot_data["http"]

    async def one(ev):
        t = ev["title"]
        if t in _TITLE_CACHE:
            ev["ru"] = _TITLE_CACHE[t]
            return
        ru = next((v for rx, v in _TITLE_RU_RES if rx.search(t)), None)
        if ru and " mom" in t.lower():
            ru += " м/м"
        elif ru and " yoy" in t.lower():
            ru += " г/г"
        if not ru:
            async with _ENRICH_SEM:
                ru = await translate_ru(client, t)
        if ru:
            _TITLE_CACHE[t] = ru
            ev["ru"] = ru

    await asyncio.gather(*(one(e) for e in events))
    return events


# ─────────────────────────── прогноз на неделю ───────────────────────────

async def outlook_text(app: Application) -> str:
    events = await get_events(app)
    now = datetime.now(TZ)
    end = now + timedelta(days=7)
    upcoming = [e for e in events if e["impact"] == "High" and is_relevant(e) and now <= e["dt"] <= end]
    await translate_events(app, upcoming)

    total, lines = 0, []
    for e in upcoming:
        v = event_view(e)
        weight = {2: 2, 1: 1, 0: 0}[v["conf"]] * v["lean"]
        total += weight
        name = html.escape(e.get("ru") or e["title"])
        wd = ["Пн", "Вт", "Ср", "Чт", "Пт", "Сб", "Вс"][e["dt"].weekday()]
        lines.append(f"• {wd} {e['dt'].strftime('%d.%m %H:%M')} {FLAGS.get(e['country'], '')} {name}: {v['verdict']}")

    # фон крипто-новостей за сутки
    news = app.bot_data.get("news_cache") or []
    day_ago = now - timedelta(days=1)
    pos = neg = 0
    for it in news:
        if it.get("dt") and it["dt"] >= day_ago:
            sc = score_headline(it["title"])["score"]
            pos += sc > 0
            neg += sc < 0
    mood = ""
    if pos + neg >= 4:
        if pos >= neg * 1.5:
            mood, total = f"🟢 больше позитива ({pos} 🟢 против {neg} 🔴)", total + 1
        elif neg >= pos * 1.5:
            mood, total = f"🔴 больше негатива ({neg} 🔴 против {pos} 🟢)", total - 1
        else:
            mood = f"⚪ примерно поровну ({pos} 🟢 / {neg} 🔴)"

    if total >= 3:
        verdict = "📈 <b>Скорее вверх</b>"
    elif total >= 1:
        verdict = "📈 <b>Слабая догадка: чуть вверх</b> (уверенности мало)"
    elif total <= -3:
        verdict = "📉 <b>Скорее вниз</b>"
    elif total <= -1:
        verdict = "📉 <b>Слабая догадка: чуть вниз</b> (уверенности мало)"
    else:
        verdict = "🤷 <b>Не знаю.</b> Сигналы не складываются в одну сторону"

    out = [f"🔮 <b>Мой прогноз на неделю</b> ({now:%d.%m}–{end:%d.%m})", "", f"Итог: {verdict}", ""]
    if lines:
        out.append("<b>Важные новости и моё мнение по каждой:</b>")
        out += lines
    else:
        out.append("Важных макро-новостей на неделе в календаре нет — по календарю сказать нечего.")
    if mood:
        out += ["", f"<b>Фон крипто-новостей за сутки:</b> {mood}"]
    out += ["", "🪙 <b>На какие монеты:</b> макро-новости США двигают весь рынок — BTC и ETH первыми, "
                "мемкоины (DOGE, PEPE, WIF, BONK) обычно в 2–3 раза сильнее.",
            "", "<i>Это эвристика по прогнозам и заголовкам, а не гарантия. Рынок часто реагирует иначе.</i>"]
    return "\n".join(out)


async def cmd_outlook(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    await send(ctx.bot, update.effective_chat.id, await outlook_text(ctx.application))


# ─────────────────────────── запланированные выступления людей ───────────────────────────

SPEECH_RE = re.compile(r"\b(speaks|speech|testimony|testifies|press conference|remarks|hearing)\b", re.I)


async def scheduled_people_text(app: Application) -> str:
    events = await get_events(app)
    now = datetime.now(TZ)
    sp = [e for e in events if SPEECH_RE.search(e["title"]) and now <= e["dt"] <= now + timedelta(days=10)
          and e["country"] in ("USD", "EUR", "GBP", "JPY", "CNY")]
    if not sp:
        return ("📅 <b>Запланированные выступления:</b> на ближайшие 10 дней в календаре их нет.\n"
                "Скандалы и заявления заранее не известны — бот пришлёт их сразу, как появятся.")
    await translate_events(app, sp)
    lines = ["📅 <b>Запланированные выступления (10 дней):</b>"]
    for e in sp[:12]:
        lines.append(f"• {e['dt'].strftime('%d.%m %H:%M')} {FLAGS.get(e['country'], '')} "
                     f"{html.escape(e.get('ru') or e['title'])} — 🤷 направление зависит от тона")
    return "\n".join(lines)


# ─────────────────────────── меню, алерты, тест ───────────────────────────

BTN = {
    "today": "📅 Сегодня", "week": "🗓 Неделя", "outlook": "🔮 Прогноз",
    "crypto": "🗞 Крипто-новости", "people": "👤 Люди", "prices": "💰 Цены",
    "alerts": "🔔 Алерты", "help": "❓ Помощь",
}
MENU = ReplyKeyboardMarkup(
    [[BTN["today"], BTN["week"], BTN["outlook"]],
     [BTN["crypto"], BTN["people"], BTN["prices"]],
     [BTN["alerts"], BTN["help"]]],
    resize_keyboard=True, is_persistent=True,
)
ALERT_FLAGS = [
    ("news", "⏰ Напоминания о новостях"), ("prices", "📊 Резкие движения цен"),
    ("crypto", "🗞 Важные крипто-новости"), ("people", "👤 Новости о людях"),
]


def alerts_keyboard(cfg: dict) -> InlineKeyboardMarkup:
    rows = [[InlineKeyboardButton(f"{'✅' if cfg.get(f, True) else '❌'} {label}", callback_data=f"tog:{f}")]
            for f, label in ALERT_FLAGS]
    rows.append([InlineKeyboardButton("🧪 Проверить уведомления", callback_data="test")])
    return InlineKeyboardMarkup(rows)


ALERTS_TEXT = ("🔔 <b>Алерты</b>\nНажми, чтобы включить ✅ или выключить ❌.\n"
               "Уведомления приходят сами, пока бот запущен (окно Терминала открыто, Mac не спит).")


async def cmd_alerts_menu(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    cfg = get_chat(ctx.bot_data["store"], update.effective_chat.id, create=True)
    await update.effective_message.reply_html(ALERTS_TEXT, reply_markup=alerts_keyboard(cfg))


async def send_test(app: Application, chat_id: int) -> None:
    bot_ = app.bot
    await bot_.send_message(chat_id, "🧪 <b>Тест уведомлений</b> — сейчас придут 4 примера. "
                                     "Если они пришли, настоящие алерты тоже будут приходить.",
                            parse_mode=ParseMode.HTML)
    # 1) цена
    dq = app.bot_data["hist"].get("BTCUSDT")
    price = dq[-1][1] if dq else None
    await send(bot_, chat_id, "🧪 ПРИМЕР · 🚀 Резкий рост: <b>BTCUSDT</b> +1.80% за 5 мин\n"
                              f"Цена: {fmt_price(price) if price else '—'} "
                              + ("(живые цены с Binance получаю ✅)" if price else "(⚠️ цены с Binance пока не получены)"))
    # 2) напоминание о новости
    events = await get_events(app)
    now = datetime.now(TZ)
    nxt = next((e for e in events if e["impact"] == "High" and is_relevant(e) and e["dt"] >= now), None)
    if nxt:
        await translate_events(app, [nxt])
        await send(bot_, chat_id, "🧪 ПРИМЕР · ⏰ <b>Через 30 минут важная новость:</b>\n\n" + format_event(nxt, True))
    else:
        await send(bot_, chat_id, "🧪 ПРИМЕР · ⏰ напоминание — ⚠️ календарь пуст или не загрузился")
    # 3) крипто-новость
    news = app.bot_data.get("news_cache") or await fetch_crypto_news(app)
    if news:
        it = max(news[:30], key=lambda x: (score_headline(x["title"])["hot"], abs(score_headline(x["title"])["score"])))
        await enrich(app, [it])
        await send(bot_, chat_id, "🧪 ПРИМЕР · 🗞 <b>Крипто-новость</b>\n" + format_headline(it))
    else:
        await send(bot_, chat_id, "🧪 ПРИМЕР · 🗞 крипто-новость — ⚠️ ленты новостей не загрузились")
    # 4) люди
    ppl = app.bot_data.get("people_cache") or []
    if ppl:
        it = ppl[0]
        await enrich(app, [it])
        await send(bot_, chat_id, "🧪 ПРИМЕР · 👤 <b>Новость о человеке</b>\n" + format_headline(it))
    else:
        await send(bot_, chat_id, "🧪 ПРИМЕР · 👤 новости о людях ещё собираются (до 10 минут после запуска)")


async def cmd_test(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    get_chat(ctx.bot_data["store"], update.effective_chat.id, create=True)
    await send_test(ctx.application, update.effective_chat.id)


async def on_callback(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    q = update.callback_query
    store = ctx.bot_data["store"]
    cfg = get_chat(store, q.message.chat.id, create=True)
    if q.data.startswith("tog:"):
        flag = q.data.split(":", 1)[1]
        cfg[flag] = not cfg.get(flag, True)
        save_store(store)
        await q.answer("Включено ✅" if cfg[flag] else "Выключено ❌")
        await q.edit_message_reply_markup(reply_markup=alerts_keyboard(cfg))
    elif q.data == "test":
        await q.answer("Отправляю тест…")
        await send_test(ctx.application, q.message.chat.id)


async def on_text(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    text = (update.message.text or "").strip()
    routes = {
        BTN["today"]: cmd_today, BTN["week"]: cmd_week, BTN["outlook"]: cmd_outlook,
        BTN["crypto"]: cmd_crypto, BTN["people"]: cmd_people, BTN["prices"]: cmd_prices,
        BTN["alerts"]: cmd_alerts_menu, BTN["help"]: cmd_help,
    }
    low = text.lower()
    handler = routes.get(text)
    if handler is None:
        if low in ("алертс", "алерты", "alerts", "алерт"):
            handler = cmd_alerts_menu
        elif low in ("тест", "test"):
            handler = cmd_test
        elif low in ("прогноз", "неделя", "сегодня", "люди", "цены"):
            handler = {"прогноз": cmd_outlook, "неделя": cmd_week, "сегодня": cmd_today,
                       "люди": cmd_people, "цены": cmd_prices}[low]
    if handler:
        ctx.args = []
        await handler(update, ctx)
    else:
        await update.message.reply_text("Выбери кнопку в меню снизу 👇", reply_markup=MENU)


# ─────────────────────────── запуск ───────────────────────────

async def post_init(app: Application) -> None:
    app.bot_data["http"] = httpx.AsyncClient(headers={"User-Agent": "Mozilla/5.0 market-bot"})
    await app.bot.set_my_commands([
        ("today", "Новости на сегодня"), ("week", "Важное на неделю"), ("next", "Ближайшие новости"),
        ("outlook", "Прогноз на неделю"), ("test", "Проверить уведомления"), ("crypto", "Крипто-новости"), ("people", "Новости о людях"), ("peoplelist", "За кем слежу"),
        ("prices", "Цены монет"), ("list", "Что отслеживается"), ("watch", "Добавить монету"),
        ("unwatch", "Убрать монету"), ("alerts", "Меню алертов"), ("window", "Окно алертов"), ("help", "Помощь"),
    ])


async def post_shutdown(app: Application) -> None:
    await app.bot_data["http"].aclose()


def main() -> None:
    if not BOT_TOKEN:
        raise SystemExit("Укажите BOT_TOKEN (в .env или переменной окружения)")

    app = (Application.builder().token(BOT_TOKEN)
           .post_init(post_init).post_shutdown(post_shutdown).build())
    app.bot_data.update(store=load_store(), hist={}, cooldown={}, scheduled=set(), snaps={},
                        seen_news=set(), news_cache=[], seen_people=set(), people_cache=[])

    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("help", cmd_help))
    app.add_handler(CommandHandler("today", cmd_today))
    app.add_handler(CommandHandler("week", cmd_week))
    app.add_handler(CommandHandler("next", cmd_next))
    app.add_handler(CommandHandler("prices", cmd_prices))
    app.add_handler(CommandHandler("list", cmd_list))
    app.add_handler(CommandHandler("watch", cmd_watch))
    app.add_handler(CommandHandler("unwatch", cmd_unwatch))
    app.add_handler(CommandHandler("window", cmd_window))
    app.add_handler(CommandHandler("news", _toggle("news", "Напоминания о новостях")))
    _prices_toggle = _toggle("prices", "Алерты по ценам")

    async def cmd_alerts(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
        if ctx.args:
            await _prices_toggle(update, ctx)
        else:
            await cmd_alerts_menu(update, ctx)
    app.add_handler(CommandHandler("alerts", cmd_alerts))
    app.add_handler(CommandHandler("stop", cmd_stop))
    app.add_handler(CommandHandler("crypto", cmd_crypto))
    app.add_handler(CommandHandler("cryptoalerts", _toggle("crypto", "Алерты о крипто-новостях")))
    app.add_handler(CommandHandler("people", cmd_people))
    app.add_handler(CommandHandler("addperson", cmd_addperson))
    app.add_handler(CommandHandler("delperson", cmd_delperson))
    app.add_handler(CommandHandler("peoplelist", cmd_peoplelist))
    app.add_handler(CommandHandler("peoplealerts", _toggle("people", "Алерты о людях")))
    app.add_handler(CommandHandler("outlook", cmd_outlook))
    app.add_handler(CommandHandler("test", cmd_test))
    app.add_handler(CommandHandler("menu", cmd_help))
    app.add_handler(CallbackQueryHandler(on_callback))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, on_text))

    jq = app.job_queue
    jq.run_repeating(poll_prices, interval=POLL_SECONDS, first=1)
    jq.run_repeating(refresh_calendar, interval=1800, first=5)
    jq.run_daily(job_digest, time=DIGEST_TIME)
    jq.run_repeating(job_crypto_news, interval=300, first=10)
    jq.run_repeating(job_people_news, interval=600, first=20)

    log.info("Бот запущен")
    app.run_polling(allowed_updates=Update.ALL_TYPES)


if __name__ == "__main__":
    main()
