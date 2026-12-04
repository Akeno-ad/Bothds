import asyncio
import io
import json
import os
import random
import re
import socket
import struct
import subprocess
import tempfile
import threading
import time
import urllib.request
import uuid
import wave
from collections import deque
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer

import discord
import edge_tts

try:
    from discord.ext import voice_recv
    HAS_VOICE_RECV = True
except Exception:
    voice_recv = None
    HAS_VOICE_RECV = False

# 1. Переменные окружения и пути
DISCORD_TOKEN = os.getenv("DISCORD_TOKEN")
OPENROUTER_API_KEY = os.getenv("OPENROUTER_API_KEY")
GROQ_API_KEY = os.getenv("GROQ_API_KEY")
MY_USER_ID = os.getenv("MY_USER_ID")
MAIN_CHANNEL_ID = os.getenv("MAIN_CHANNEL_ID")
PORT = int(os.getenv("PORT", 8100))
HOST = os.getenv("IP", "0.0.0.0")

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
MEMORY_FILE = os.path.join(BASE_DIR, "memory.json")

FFMPEG_BIN = os.path.expanduser("~/.local/bin/ffmpeg")
if not os.path.exists(FFMPEG_BIN):
    FFMPEG_BIN = "ffmpeg"

TTS_VOICE = "ru-RU-DariyaNeural"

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

    found_mems = re.findall(r"\[MEM:\s*(.*?)\]", reply_text, flags=re.IGNORECASE)
    for fact in found_mems:
        save_memory(fact)
    reply_text = re.sub(r"\[MEM:\s*.*?\]", "", reply_text, flags=re.IGNORECASE).strip()

    if not reply_text:
        reply_text = "Ага, поняла."

    history.append({"role": "assistant", "content": reply_text})
    return reply_text


# 3. Распознавание речи (Groq Whisper) и озвучка (Edge-TTS)
def transcribe_pcm_groq(pcm_bytes: bytes) -> str:
    """Конвертирует сырой 48kHz stereo PCM из Discord в WAV и отправляет в Groq Whisper."""
    if not GROQ_API_KEY or len(pcm_bytes) < 38400:  # меньше ~0.2 сек — игнорируем шум
        return ""

    # Проверка громкости (RMS), чтобы не слать в API пустое дыхание/щелчки
    sample_count = len(pcm_bytes) // 2
    if sample_count == 0:
        return ""
    shorts = struct.unpack(f"<{sample_count}h", pcm_bytes[: sample_count * 2])
    rms = (sum(s * s for s in shorts[::8]) / max(1, len(shorts[::8]))) ** 0.5
    if rms < 220:
        return ""

    wav_buf = io.BytesIO()
    with wave.open(wav_buf, "wb") as wf:
        wf.setnchannels(2)
        wf.setsampwidth(2)
        wf.setframerate(48000)
        wf.writeframes(pcm_bytes)
    wav_data = wav_buf.getvalue()

    boundary = f"----YumiBoundary{uuid.uuid4().hex}"
    body = bytearray()

    def add_field(name: str, value: str):
        body.extend(f"--{boundary}\r\n".encode())
        body.extend(f'Content-Disposition: form-data; name="{name}"\r\n\r\n{value}\r\n'.encode())

    add_field("model", "whisper-large-v3-turbo")
    add_field("language", "ru")
    add_field("response_format", "json")

    body.extend(f"--{boundary}\r\n".encode())
    body.extend(b'Content-Disposition: form-data; name="file"; filename="speech.wav"\r\n')
    body.extend(b"Content-Type: audio/wav\r\n\r\n")
    body.extend(wav_data)
    body.extend(f"\r\n--{boundary}--\r\n".encode())

    req = urllib.request.Request(
        "https://api.groq.com/openai/v1/audio/transcriptions",
        data=bytes(body),
        headers={
            "Authorization": f"Bearer {GROQ_API_KEY}",
            "Content-Type": f"multipart/form-data; boundary={boundary}",
        },
    )

    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            res = json.loads(resp.read().decode("utf-8"))
        text = (res.get("text") or "").strip()
        # Отсеиваем частые галлюцинации Whisper на тишине
        junk = ("субтитры", "продолжение следует", "редактор субтитров", "спасибо за просмотр")
        if any(j in text.lower() for j in junk):
            return ""
        return text
    except Exception as e:
        print(f"[Whisper error] {e}")
        return ""


def _clean_text_for_tts(text: str) -> str:
    # Убираем теги, ссылки и лишние эмодзи, чтобы голос читал естественно
    text = re.sub(r"\[.*?\]", "", text)
    text = re.sub(r"https?://\S+", "", text)
    text = re.sub(r"[^\w\s.,!?—–\-:;()\"'«»ёЁа-яА-Яa-zA-Z0-9]", "", text)
    return re.sub(r"\s+", " ", text).strip()


async def speak_in_vc(vc: discord.VoiceClient, text: str, voice_lock: asyncio.Lock):
    clean = _clean_text_for_tts(text)
    if not clean or vc is None or not vc.is_connected():
        return

    async with voice_lock:
        if not vc.is_connected():
            return
        tmp_mp3 = os.path.join(tempfile.gettempdir(), f"yumi_{uuid.uuid4().hex}.mp3")
        try:
            communicate = edge_tts.Communicate(clean, TTS_VOICE, rate="+5%")
            await communicate.save(tmp_mp3)

            done_event = asyncio.Event()

            def _after(err):
                if err:
                    print(f"[FFmpeg play error] {err}")
                bot.loop.call_soon_threadsafe(done_event.set)

            if vc.is_playing():
                vc.stop()

            source = discord.FFmpegPCMAudio(tmp_mp3, executable=FFMPEG_BIN)
            vc.play(source, after=_after)
            await asyncio.wait_for(done_event.wait(), timeout=35)
        except Exception as e:
            print(f"[TTS error] {e}")
        finally:
            if os.path.exists(tmp_mp3):
                try:
                    os.remove(tmp_mp3)
                except Exception:
                    pass


# 4. Мини-веб-сервер для Alwaysdata (IPv6 + cron-job.org)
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


# 5. Настройка Discord-бота и голосового приёмника
intents = discord.Intents.default()
intents.message_content = True
intents.members = True
intents.voice_states = True

bot = discord.Client(intents=intents)
voice_sessions = {}  # guild_id -> dict с состоянием войса


if HAS_VOICE_RECV:
    class YumiAudioSink(voice_recv.AudioSink):
        def __init__(self, session: dict):
            super().__init__()
            self.session = session

        def wants_opus(self) -> bool:
            return False  # Получаем готовый декодированный PCM

        def write(self, user, data):
            if user is None or user.bot:
                return
            # Не слушаем микрофоны, пока сама Юми говорит, чтобы не ловить эхо
            vc = self.session.get("vc")
            if vc and vc.is_playing():
                return

            uid = user.id
            buffers = self.session["buffers"]
            last_spoke = self.session["last_spoke"]
            names = self.session["names"]

            names[uid] = user.display_name
            buf = buffers.setdefault(uid, bytearray())
            buf.extend(data.pcm)
            last_spoke[uid] = time.time()

            # Ограничиваем буфер ~12 секундами на человека, чтобы не забивать память
            if len(buf) > 48000 * 4 * 12:
                del buf[: 48000 * 4 * 2]

        def cleanup(self):
            pass


async def voice_session_loop(guild_id: int):
    """Фоновый цикл войса: ловит паузы в речи, распознаёт фразы и отвечает голосом."""
    await bot.wait_until_ready()
    while not bot.is_closed():
        await asyncio.sleep(0.35)
        session = voice_sessions.get(guild_id)
        if not session:
            break

        vc = session.get("vc")
        if vc is None or not vc.is_connected():
            voice_sessions.pop(guild_id, None)
            break

        # Если все живые люди вышли из голосового канала — через 2 минуты выходим сами
        humans = [m for m in vc.channel.members if not m.bot]
        if humans:
            session["empty_since"] = None
        else:
            if session.get("empty_since") is None:
                session["empty_since"] = time.time()
            elif time.time() - session["empty_since"] > 120:
                await vc.disconnect(force=True)
                voice_sessions.pop(guild_id, None)
                break

        if vc.is_playing() or session.get("processing"):
            continue

        now = time.time()
        ready_uids = []
        for uid, ts in list(session["last_spoke"].items()):
            buf = session["buffers"].get(uid)
            if buf and len(buf) > 38400 and (now - ts) >= 1.15:
                ready_uids.append(uid)

        if not ready_uids:
            continue

        session["processing"] = True
        try:
            utterances = []
            for uid in ready_uids:
                raw_pcm = bytes(session["buffers"].pop(uid, b""))
                session["last_spoke"].pop(uid, None)
                user_name = session["names"].get(uid, "Участник")

                heard_text = await bot.loop.run_in_executor(None, transcribe_pcm_groq, raw_pcm)
                if heard_text and len(heard_text.strip()) >= 2:
                    utterances.append((user_name, heard_text.strip()))
                    server_feed.append(f"[Войс #{vc.channel.name}] {user_name}: {heard_text.strip()}")

            if utterances:
                # Если сказали сразу несколько человек — объединяем в один контекст
                combined = "\n".join(f"{name}: {txt}" for name, txt in utterances)
                main_speaker = utterances[-1][0]
                main_text = utterances[-1][1] if len(utterances) == 1 else combined

                reply = await bot.loop.run_in_executor(
                    None,
                    ask_openrouter,
                    vc.channel.id,
                    main_speaker,
                    main_text,
                    None,
                    "Сейчас вы общаетесь в ГОЛОСОВОМ канале Discord вживую! Ответь максимально коротко (1–2 разговорные фразы, без эмодзи и скобок), чтобы это естественно звучало вслух.",
                )
                reply = re.sub(r"\[SAY:\s*.*?\]", "", reply, flags=re.IGNORECASE | re.DOTALL).strip()
                if reply:
                    server_feed.append(f"[Войс #{vc.channel.name}] Yumi: {reply}")
                    await speak_in_vc(vc, reply, session["lock"])
        except Exception as e:
            print(f"[Voice loop error] {e}")
        finally:
            session["processing"] = False


async def join_voice_channel(channel: discord.VoiceChannel, text_channel: discord.abc.Messageable):
    guild_id = channel.guild.id

    if not GROQ_API_KEY:
        await text_channel.send("Добавь `GROQ_API_KEY` в переменные на Alwaysdata, чтобы я могла слышать микрофоны в войсе!")
        return

    old = voice_sessions.pop(guild_id, None)
    if old and old.get("vc") and old["vc"].is_connected():
        await old["vc"].disconnect(force=True)

    try:
        if HAS_VOICE_RECV:
            vc = await channel.connect(cls=voice_recv.VoiceRecvClient, self_deaf=False)
        else:
            vc = await channel.connect(self_deaf=False)
    except Exception as e:
        await text_channel.send(f"Не смогла залететь в войс: `{e}`")
        return

    session = {
        "vc": vc,
        "buffers": {},
        "last_spoke": {},
        "names": {},
        "lock": asyncio.Lock(),
        "processing": False,
        "empty_since": None,
    }
    voice_sessions[guild_id] = session

    if HAS_VOICE_RECV:
        vc.listen(YumiAudioSink(session))

    bot.loop.create_task(voice_session_loop(guild_id))
    await speak_in_vc(vc, "Йоу, я залетела. Чё обсуждаем?", session["lock"])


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
    global last_quiet_poke_date
    await bot.wait_until_ready()
    kyiv_tz = timezone(timedelta(hours=2))

    while not bot.is_closed():
        await asyncio.sleep(1200)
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
    print(f"Бот запущен как {bot.user} (ID: {bot.user.id}) | voice_recv={HAS_VOICE_RECV}")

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

    # Голосовые команды из текстового чата или ЛС (когда упоминают Юми)
    if (is_dm or is_mentioned or "юми" in content_lower):
        if any(w in content_lower for w in ("зайди в войс", "заходи в войс", "залетай в войс", "иди в войс", "в войс")):
            target_vc = None
            if not is_dm and getattr(message.author, "voice", None) and message.author.voice.channel:
                target_vc = message.author.voice.channel
            else:
                for g in bot.guilds:
                    member = g.get_member(message.author.id)
                    if member and member.voice and member.voice.channel:
                        target_vc = member.voice.channel
                        break
            if target_vc:
                await message.reply("Ща залечу!", mention_author=False)
                await join_voice_channel(target_vc, message.channel)
            else:
                await message.reply("Так ты сам сначала в голосовой канал зайди, куда мне залетать-то?", mention_author=False)
            return

        if any(w in content_lower for w in ("выйди из войса", "выходи из войса", "ливай с войса", "уйди из войса", "отключись от войса")):
            for gid, sess in list(voice_sessions.items()):
                vc = sess.get("vc")
                if vc and vc.is_connected():
                    await vc.disconnect(force=True)
                voice_sessions.pop(gid, None)
            await message.reply("Всё, вышла.", mention_author=False)
            return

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
