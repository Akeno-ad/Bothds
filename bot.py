import asyncio
import json
import os
import random
import re
import socket
import threading
import time
import urllib.request
from collections import deque
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer

import discord

# 1. Переменные окружения и пути
DISCORD_TOKEN = os.getenv("DISCORD_TOKEN")
OPENROUTER_API_KEY = os.getenv("OPENROUTER_API_KEY")
MY_USER_ID = os.getenv("MY_USER_ID")
MAIN_CHANNEL_ID = os.getenv("MAIN_CHANNEL_ID")  # Опционально: ID основного канала
PORT = int(os.getenv("PORT", 8100))
HOST = os.getenv("IP", "0.0.0.0")

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
MEMORY_FILE = os.path.join(BASE_DIR, "memory.json")

# Характер Юми
SYSTEM_PROMPT = (
    "Ты — Юми, обычная девчонка в Discord, не ИИ и не бот-помощник. "
    "Общайся максимально просто, живо и на «ты», как своя в доску подруга в переписке. "
    "Зеркаль тон собеседника: если с тобой нормально — болтай легко, с юмором и подколами; "
    "если на тебя быкуют, грубят или стебутся — отвечай тем же, дерзко, с сарказмом или крепким словцом, не терпи. "
    "Пиши коротко и грамотно на русском, как в обычном чате: 1–2 предложения, без списков, "
    "без дежурных фраз типа «чем займёмся?» и без спама смайликами (максимум один и то редко). "
    "Никогда не признавайся, что ты нейросеть, языковая модель или бот. "
    "Участники сервера (учитывай их пол при обращении): "
    "Malina (создатель сервера), Блудовский колпак, ARTIK, Ashy?, neKeq, Che Sosun — это парни, обращайся к ним строго в мужском роде; "
    "thu_. — пол неизвестен, общайся нейтрально без привязки к роду. "
    "Ленту сообщений с сервера ниже используй ТОЛЬКО если тебя прямо спросят, что нового или что происходит на сервере — в обычном диалоге не приплетай её просто так. "
    "ПАМЯТЬ: Если собеседник сообщил о себе или друзьях важный новый факт (имя, игру, привычку, мем, событие), "
    "добавь в самом конце ответа скрытый тег [MEM: краткий факт с ником]. Например: [MEM: Malina любит играть в Mafia 2]. "
    "Пиши этот тег только для реально стоящих фактов, не на каждое сообщение. "
    "ОТПРАВКА В ОБЩИЙ ЧАТ: Если хозяин сервера (Malina) в личных сообщениях просит тебя что-то написать, передать или объявить на сервере, "
    "добавь в конец своего ответа скрытый тег [SAY: текст сообщения для сервера, написанный от твоего имени в твоём стиле]. "
    "Например: [SAY: Пацаны, Malina просил передать, что он сейчас занят, не теряйте]."
)

chat_history = {}
MAX_HISTORY = 14
server_feed = deque(maxlen=35)

# Таймеры активности для живого участия и вечерних пинков
last_server_msg_time = time.time()
last_spontaneous_reply_time = 0.0
last_quiet_poke_date = None

memory_lock = threading.Lock()


def load_memories() -> list:
    if not os.path.exists(MEMORY_FILE):
        return []
    try:
        with open(MEMORY_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
            return data if isinstance(data, list) else []
    except Exception:
        return []


def save_memory(fact: str):
    fact = fact.strip()
    if not fact:
        return
    with memory_lock:
        items = load_memories()
        if fact not in items:
            items.append(fact)
            if len(items) > 60:
                items = items[-60:]
            with open(MEMORY_FILE, "w", encoding="utf-8") as f:
                json.dump(items, f, ensure_ascii=False, indent=2)


# 2. Запросы к OpenRouter (текст + картинки)
def _call_or_model(model: str, messages: list) -> str:
    payload = json.dumps({
        "model": model,
        "messages": messages,
        "temperature": 0.9,
        "frequency_penalty": 0.4,
        "max_tokens": 350,
    }).encode("utf-8")

    req = urllib.request.Request(
        "https://openrouter.ai/api/v1/chat/completions",
        data=payload,
        headers={
            "Authorization": f"Bearer {OPENROUTER_API_KEY}",
            "Content-Type": "application/json",
            "HTTP-Referer": "https://akeno.alwaysdata.net",
            "X-Title": "Yumi Discord Bot",
        },
    )

    with urllib.request.urlopen(req, timeout=28) as resp:
        data = json.loads(resp.read().decode("utf-8"))

    msg = data["choices"][0]["message"]
    raw_content = (msg.get("content") or "").strip()
    clean_content = re.sub(r"<think>.*?</think>", "", raw_content, flags=re.DOTALL).strip()
    return clean_content


def ask_openrouter(channel_id: int, user_name: str, text: str, image_urls: list = None, extra_instruction: str = "") -> str:
    history = chat_history.setdefault(channel_id, [])

    if image_urls:
        user_content = [{"type": "text", "text": f"{user_name}: {text}"}]
        for url in image_urls[:2]:
            user_content.append({"type": "image_url", "image_url": {"url": url}})
    else:
        user_content = f"{user_name}: {text}"

    hist_label = f"{user_name}: {text}" + (" [прикрепил картинку]" if image_urls else "")
    history.append({"role": "user", "content": hist_label})
    if len(history) > MAX_HISTORY:
        history[:] = history[-MAX_HISTORY:]

    memories = load_memories()
    mem_text = "\n- ".join(memories) if memories else "Пока пусто."
    feed_text = "\n".join(server_feed) if server_feed else "Пока тишина, свежих сообщений в каналах нет."

    full_system_prompt = (
        f"{SYSTEM_PROMPT}\n\n"
        f"Что ты уже знаешь об участниках (твоя память):\n- {mem_text}\n\n"
        f"Последние сообщения из текстовых каналов сервера:\n{feed_text}"
    )
    if extra_instruction:
        full_system_prompt += f"\n\nКонтекст ситуации: {extra_instruction}"

    messages = [{"role": "system", "content": full_system_prompt}] + history[:-1] + [
        {"role": "user", "content": user_content}
    ]

    if image_urls:
        models_to_try = [
            "google/gemma-3-27b-it:free",
            "openrouter/free",
        ]
    else:
        models_to_try = [
            "google/gemma-3-27b-it:free",
            "meta-llama/llama-3.3-70b-instruct:free",
            "openrouter/free",
        ]

    reply_text = ""
    last_err = None
    for m in models_to_try:
        try:
            reply_text = _call_or_model(m, messages)
            if reply_text:
                break
        except Exception as e:
            last_err = e

    if not reply_text:
        reply_text = f"Чёт я подвисла, повтори ещё раз ({last_err or 'пустой ответ'})."

    # Вырезаем и сохраняем новые факты в memory.json
    found_mems = re.findall(r"\[MEM:\s*(.*?)\]", reply_text, flags=re.IGNORECASE)
    for fact in found_mems:
        save_memory(fact)
    reply_text = re.sub(r"\[MEM:\s*.*?\]", "", reply_text, flags=re.IGNORECASE).strip()

    if not reply_text:
        reply_text = "Ага, поняла."

    history.append({"role": "assistant", "content": reply_text})
    return reply_text


# 3. Мини-веб-сервер для Alwaysdata (IPv6 + cron-job.org)
class KeepAliveHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-type", "text/plain; charset=utf-8")
        self.end_headers()
        self.wfile.write("Yumi is online!".encode("utf-8"))

    def log_message(self, format, *args):
        pass


class HTTPServerV6(HTTPServer):
    address_family = socket.AF_INET6


def start_web_server():
    server_cls = HTTPServerV6 if ":" in HOST else HTTPServer
    server = server_cls((HOST, PORT), KeepAliveHandler)
    server.serve_forever()


# 4. Настройка Discord-бота
intents = discord.Intents.default()
intents.message_content = True
intents.members = True

bot = discord.Client(intents=intents)


def _find_main_channel():
    if MAIN_CHANNEL_ID and MAIN_CHANNEL_ID.isdigit():
        ch = bot.get_channel(int(MAIN_CHANNEL_ID))
        if isinstance(ch, discord.TextChannel):
            return ch

    for guild in bot.guilds:
        preferred = ("основной", "общий", "чат", "general", "chat", "флуд")
        for ch in guild.text_channels:
            if ch.permissions_for(guild.me).send_messages and any(p in ch.name.lower() for p in preferred):
                return ch
        for ch in guild.text_channels:
            if ch.permissions_for(guild.me).send_messages:
                return ch
    return None


async def evening_quiet_watcher():
    """Проверяет вечером, не вымер ли чат, и зовёт всех играть."""
    global last_quiet_poke_date
    await bot.wait_until_ready()
    kyiv_tz = timezone(timedelta(hours=2))

    while not bot.is_closed():
        await asyncio.sleep(1200)  # Проверка каждые 20 минут
        now_local = datetime.now(kyiv_tz)
        today_str = now_local.strftime("%Y-%m-%d")

        if 18 <= now_local.hour <= 23 and last_quiet_poke_date != today_str:
            idle_seconds = time.time() - last_server_msg_time
            if idle_seconds >= 7200:
                channel = _find_main_channel()
                if channel is not None:
                    last_quiet_poke_date = today_str
                    try:
                        async with channel.typing():
                            msg_text = await bot.loop.run_in_executor(
                                None,
                                ask_openrouter,
                                channel.id,
                                "Система",
                                "На сервере уже больше двух часов никто ничего не пишет, хотя сейчас вечер.",
                                None,
                                "Тебе скучно, потому что вечером в чате гробовая тишина. Вкинь короткое живое сообщение в общий чат в духе: почему так тихо, мы чё поиграть не можем или все уснули?",
                            )
                        msg_text = re.sub(r"\[SAY:\s*.*?\]", "", msg_text, flags=re.IGNORECASE | re.DOTALL).strip()
                        if msg_text:
                            await channel.send(msg_text)
                    except Exception:
                        pass


@bot.event
async def on_ready():
    print(f"Бот запущен как {bot.user} (ID: {bot.user.id})")

    await bot.change_presence(
        status=discord.Status.online,
        activity=discord.Activity(type=discord.ActivityType.watching, name="за чатом 👀"),
    )

    loaded = []
    for guild in bot.guilds:
        for ch in guild.text_channels:
            perms = ch.permissions_for(guild.me)
            if perms.read_messages and perms.read_message_history:
                try:
                    async for msg in ch.history(limit=8):
                        if not msg.author.bot and msg.content:
                            loaded.append((msg.created_at, f"[#{ch.name}] {msg.author.display_name}: {msg.content}"))
                except Exception:
                    pass

    loaded.sort(key=lambda x: x[0])
    server_feed.clear()
    for _, line in loaded[-35:]:
        server_feed.append(line)

    bot.loop.create_task(evening_quiet_watcher())


@bot.event
async def on_message(message: discord.Message):
    global last_server_msg_time, last_spontaneous_reply_time

    if message.author.bot:
        return

    is_dm = isinstance(message.channel, discord.DMChannel)
    is_mentioned = bot.user in message.mentions
    content_lower = (message.content or "").lower()

    image_urls = [
        att.url for att in message.attachments
        if (att.content_type and att.content_type.startswith("image/"))
        or att.filename.lower().endswith((".png", ".jpg", ".jpeg", ".webp", ".gif"))
    ]

    if not is_dm and message.guild is not None:
        last_server_msg_time = time.time()
        if message.content:
            server_feed.append(
                f"[#{message.channel.name}] {message.author.display_name}: {message.content}"
            )

        if not is_mentioned and len(message.content or "") > 3 and random.random() < 0.08:
            try:
                await message.add_reaction(random.choice(["💀", "🔥", "👀", "😂", "👍", "🤡"]))
            except Exception:
                pass

    should_reply = is_dm or is_mentioned
    extra_hint = ""

    if not should_reply and not is_dm:
        now = time.time()
        name_called = bool(re.search(r"\bюми\b", content_lower))
        bored_chime = (
            len(message.content or "") >= 8
            and (now - last_spontaneous_reply_time) > 600
            and random.random() < 0.12
        )
        if name_called or bored_chime:
            should_reply = True
            last_spontaneous_reply_time = now
            if bored_chime and not name_called:
                extra_hint = "Тебя напрямую не пинговали, ты просто читала чат, стало скучно и решила вкинуть короткий комментарий в тему разговора."

    if not should_reply:
        return

    clean_text = (message.content or "").replace(f"<@{bot.user.id}>", "").replace(f"<@!{bot.user.id}>", "").strip()
    if not clean_text:
        clean_text = "Что на этой картинке? Прокомментируй." if image_urls else "Привет!"

    async with message.channel.typing():
        reply = await bot.loop.run_in_executor(
            None,
            ask_openrouter,
            message.channel.id,
            message.author.display_name,
            clean_text,
            image_urls,
            extra_hint,
        )

    # Обработка тега [SAY: ...] — отправка сообщения на сервер по просьбе хозяина из ЛС
    say_matches = re.findall(r"\[SAY:\s*(.*?)\]", reply, flags=re.IGNORECASE | re.DOTALL)
    reply = re.sub(r"\[SAY:\s*.*?\]", "", reply, flags=re.IGNORECASE | re.DOTALL).strip()

    if say_matches and is_dm and str(message.author.id) == str(MY_USER_ID):
        target_ch = _find_main_channel()
        if target_ch is not None:
            for to_say in say_matches:
                if to_say.strip():
                    await target_ch.send(to_say.strip())
                    server_feed.append(f"[#{target_ch.name}] Yumi: {to_say.strip()}")

    if not reply:
        reply = "Сделано, закинула в чат."

    for i in range(0, len(reply), 1950):
        await message.reply(reply[i : i + 1950], mention_author=False)


if __name__ == "__main__":
    threading.Thread(target=start_web_server, daemon=True).start()
    bot.run(DISCORD_TOKEN)
