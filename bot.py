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
from gtts import gTTS

try:
    import edge_tts
    HAS_EDGE_TTS = True
except Exception:
    edge_tts = None
    HAS_EDGE_TTS = False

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


# 2. Запросы к LLM (Groq для мгновенного войса + OpenRouter)
def _call_chat_api(url: str, api_key: str, model: str, messages: list, extra_headers: dict = None) -> str:
    payload = json.dumps({
        "model": model,
        "messages": messages,
        "temperature": 0.9,
        "frequency_penalty": 0.4,
        "max_tokens": 320,
    }).encode("utf-8")

    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
    }
    if extra_headers:
        headers.update(extra_headers)

    req = urllib.request.Request(url, data=payload, headers=headers)
    with urllib.request.urlopen(req, timeout=25) as resp:
        data = json.loads(resp.read().decode("utf-8"))

    msg = data["choices"][0]["message"]
    raw_content = (msg.get("content") or "").strip()
    return re.sub(r"<think>.*?</think>", "", raw_content, flags=re.DOTALL).strip()


def ask_llm(channel_id: int, user_name: str, text: str, image_urls: list = None, extra_instruction: str = "", fast_voice: bool = False) -> str:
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

    reply_text = ""
    last_err = None

    # Для войса сначала пробуем мгновенный Groq (отвечает за ~0.3 сек), если нет картинок
    if fast_voice and GROQ_API_KEY and not image_urls:
        try:
            reply_text = _call_chat_api(
                "https://api.groq.com/openai/v1/chat/completions",
                GROQ_API_KEY,
                "llama-3.3-70b-versatile",
                messages,
            )
        except Exception as e:
            last_err = e

    if not reply_text:
        or_headers = {
            "HTTP-Referer": "https://akeno.alwaysdata.net",
            "X-Title": "Yumi Discord Bot",
        }
        models_to_try = (
            ["google/gemma-3-27b-it:free", "openrouter/free"]
            if image_urls
            else ["google/gemma-3-27b-it:free", "meta-llama/llama-3.3-70b-instruct:free", "openrouter/free"]
        )
        for m in models_to_try:
            try:
                reply_text = _call_chat_api(
                    "https://openrouter.ai/api/v1/chat/completions",
                    OPENROUTER_API_KEY,
                    m,
                    messages,
                    or_headers,
                )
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


# 3. Распознавание речи (Groq Whisper) и озвучка (gTTS + FFmpeg тембр)
def transcribe_pcm_groq(pcm_bytes: bytes) -> str:
    if not GROQ_API_KEY or len(pcm_bytes) < 38400:
        return ""

    sample_count = len(pcm_bytes) // 2
    if sample_count == 0:
        return ""
    shorts = struct.unpack(f"<{sample_count}h", pcm_bytes[: sample_count * 2])
    rms = (sum(s * s for s in shorts[::8]) / max(1, len(shorts[::8]))) ** 0.5
    if rms < 200:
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
        junk = ("субтитры", "продолжение следует", "редактор субтитров", "спасибо за просмотр")
        if any(j in text.lower() for j in junk):
            return ""
        return text
    except Exception as e:
        print(f"[Whisper error] {e}")
        return ""


def _clean_text_for_tts(text: str) -> str:
    text = re.sub(r"\[.*?\]", "", text)
    text = re.sub(r"https?://\S+", "", text)
    text = re.sub(r"[^\w\s.,!?—–\-:;()\"'«»ёЁа-яА-Яa-zA-Z0-9]", "", text)
    return re.sub(r"\s+", " ", text).strip()


def _generate_gtts_file(text: str, path: str):
    tts = gTTS(text=text, lang="ru", slow=False)
    tts.save(path)


async def speak_in_vc(vc: discord.VoiceClient, text: str, voice_lock: asyncio.Lock):
    clean = _clean_text_for_tts(text)
    if not clean or vc is None or not vc.is_connected():
        return

    async with voice_lock:
        if not vc.is_connected():
            return
        tmp_mp3 = os.path.join(tempfile.gettempdir(), f"yumi_{uuid.uuid4().hex}.mp3")
        try:
            # Генерируем через gTTS (не блокируется на Alwaysdata) + чуть ускоряем через FFmpeg для живости
            await bot.loop.run_in_executor(None, _generate_gtts_file, clean, tmp_mp3)

            done_event = asyncio.Event()

            def _after(err):
                if err:
                    print(f"[FFmpeg play error] {err}")
                bot.loop.call_soon_threadsafe(done_event.set)

            if vc.is_playing():
                vc.stop()

            source = discord.FFmpegPCMAudio(
                tmp_mp3,
                executable=FFMPEG_BIN,
                options='-filter:a "atempo=1.14"',
            )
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
        self.send_header("Content-
