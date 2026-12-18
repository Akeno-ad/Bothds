import asyncio
import functools
import io
import json
import math
import os
import random
import re
import socket
import struct
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
import wave
from collections import deque
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer

import aiohttp
import discord
import discord.gateway as _dgw
import nacl.secret
from gtts import gTTS

print = functools.partial(print, flush=True)

if not discord.opus.is_loaded():
    for _opus_name in ("libopus.so.0", "libopus.so", "/usr/lib/x86_64-linux-gnu/libopus.so.0"):
        try:
            discord.opus.load_opus(_opus_name)
            break
        except Exception:
            pass

try:
    import davey
except Exception:
    davey = None

try:
    import yt_dlp
except Exception:
    yt_dlp = None

# Глобальная таблица SSRC -> Discord User ID (заполняется из op=5 SPEAKING)
GLOBAL_SSRC_TO_USER = {}
whisper_cooldown_until = 0.0

# Патчим бинарный и JSON обработчики DiscordVoiceWebSocket под davey 0.2.0
_orig_recv_msg = _dgw.DiscordVoiceWebSocket.received_message
_orig_recv_bin = _dgw.DiscordVoiceWebSocket.received_binary_message


async def _debug_recv_msg(self, msg):
    op = msg.get("op")
    d = msg.get("d")
    state = getattr(self, "_connection", None)
    ds = getattr(state, "dave_session", None)

    if op == 5 and isinstance(d, dict):
        uid = d.get("user_id")
        ssrc = d.get("ssrc")
        if uid is not None and ssrc is not None:
            GLOBAL_SSRC_TO_USER[int(ssrc)] = int(uid)

    elif op == 21 and isinstance(d, dict) and ds is not None and davey is not None:
        tid = d.get("transition_id")
        proto = d.get("protocol_version", getattr(state, "dave_protocol_version", 1))
        if tid is not None:
            try:
                ds.prepare_transition(int(tid), proto)
                if int(tid) != 0 and hasattr(state, "dave_pending_transitions"):
                    state.dave_pending_transitions[int(tid)] = proto
                    await self.send_transition_ready(int(tid))
            except Exception as e:
                print(f"[DAVE op21 prep err] tid={tid} err={e}")

    elif op == 22 and isinstance(d, dict) and ds is not None and davey is not None:
        tid = d.get("transition_id")
        if tid is not None:
            try:
                ds.execute_transition(int(tid))
                if hasattr(state, "dave_pending_transitions"):
                    state.dave_pending_transitions.pop(int(tid), None)
            except Exception as e:
                print(f"[DAVE op22 exec err] tid={tid} err={e}")

    return await _orig_recv_msg(self, msg)


async def _debug_recv_bin(self, msg: bytes):
    op = msg[2] if len(msg) > 2 else -1
    state = getattr(self, "_connection", None)
    ds = getattr(state, "dave_session", None)

    if ds is not None and davey is not None:
        if op == self.MLS_PROPOSALS and len(msg) > 4:
            try:
                optype = msg[3]
                vc_obj = getattr(state, "voice_client", None)
                ch_obj = getattr(vc_obj, "channel", None)
                expected_ids = [int(m.id) for m in ch_obj.members] if ch_obj else None
                res = ds.process_proposals(
                    davey.ProposalsOperationType.append if optype == 0 else davey.ProposalsOperationType.revoke,
                    msg[4:],
                    expected_ids,
                )
                if isinstance(res, davey.CommitWelcome):
                    await self.send_binary(
                        _dgw.DiscordVoiceWebSocket.MLS_COMMIT_WELCOME,
                        res.commit + res.welcome if res.welcome else res.commit,
                    )
                return
            except Exception as e:
                print(f"[DAVE proposals ERR] optype={msg[3]} err={e}")
                return

        elif op == self.MLS_ANNOUNCE_COMMIT_TRANSITION and len(msg) > 5:
            tid = struct.unpack_from(">H", msg, 3)[0]
            try:
                should_prepare = ds.process_commit(msg[5:])
                if not should_prepare:
                    return
                ds.prepare_transition(tid, state.dave_protocol_version)
                if tid != 0:
                    state.dave_pending_transitions[tid] = state.dave_protocol_version
                    await self.send_transition_ready(tid)
                return
            except Exception as e:
                print(f"[DAVE commit ERR] tid={tid} len={len(msg[5:])} err={e}")
                await state._recover_from_invalid_commit(tid)
                return

        elif op == self.MLS_WELCOME and len(msg) > 5:
            tid = struct.unpack_from(">H", msg, 3)[0]
            try:
                ds.process_welcome(msg[5:])
                ds.prepare_transition(tid, state.dave_protocol_version)
                if tid != 0:
                    state.dave_pending_transitions[tid] = state.dave_protocol_version
                    await self.send_transition_ready(tid)
                return
            except Exception as e:
                print(f"[DAVE welcome ERR] tid={tid} len={len(msg[5:])} err={e}")
                await state._recover_from_invalid_commit(tid)
                return

    return await _orig_recv_bin(self, msg)


_dgw.DiscordVoiceWebSocket.received_message = _debug_recv_msg
_dgw.DiscordVoiceWebSocket.received_binary_message = _debug_recv_bin

DISCORD_TOKEN = os.getenv("DISCORD_TOKEN")
OPENROUTER_API_KEY = os.getenv("OPENROUTER_API_KEY")
OPENROUTER_KEYS = [
    k.strip()
    for k in (
        OPENROUTER_API_KEY,
        os.getenv("OPENROUTER_API_KEY_2"),
        os.getenv("OPENROUTER_API_KEY_3"),
    )
    if k and k.strip()
]
GROQ_API_KEY = os.getenv("GROQ_API_KEY")
FISH_API_KEY = os.getenv("FISH_API_KEY", "sk-fish-hIsJ2qj5ENw1qyDTFIIrQgAd0mAy8ckxn7q5CZWJiZI")
MY_USER_ID = os.getenv("MY_USER_ID")
MAIN_CHANNEL_ID = os.getenv("MAIN_CHANNEL_ID")
PORT = int(os.getenv("PORT", 8100))
HOST = os.getenv("IP", "0.0.0.0")

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
MEMORY_FILE = os.path.join(BASE_DIR, "memory.json")
COOKIES_FILE = os.path.join(BASE_DIR, "cookies.txt")
COOKIES_AUTH_FILE = os.path.join(BASE_DIR, "cookies_auth.txt")
MUSIC_TMP_DIR = os.path.join(tempfile.gettempdir(), "yumi_music")
os.makedirs(MUSIC_TMP_DIR, exist_ok=True)

FFMPEG_BIN = os.path.expanduser("~/.local/bin/ffmpeg")
if not os.path.exists(FFMPEG_BIN):
    FFMPEG_BIN = "ffmpeg"

VOICE_TRIGGER_WORDS = ("юми", "юмы", "юме", "юму", "юля", "юни", "юмей", "yumi")

# Каталог голосов Fish Audio: ключ -> (красивое имя, voice_id, алиасы для команд)
FISH_VOICES = {
    "volodya": ("Володя", "5f9e15229e1c4f01a0133ab9f2b69566", ("волод", "вов")),
    "borat": ("Борат", "27ca90121c484d439304051bbd535083", ("борат",)),
    "valera": ("Валера", "5001726f0fc74535b67236c706d111a9", ("валер",)),
    "krosh": ("Крош", "3866bdb5e1e24cdb94599b70a7f07a35", ("крош",)),
    "moriarty": ("Мориарти", "0e16ac9230bd4dd5b2eba5394a9379b9", ("мориарт",)),
    "mrbeast": ("МистерБист", "1f253fca4251491ca152791f310902cd", ("мистербист", "мистер бист", "мрбист", "бист")),
    "tyler": ("Тайлер", "b10ca6ef93284708a013deceb377ab7a", ("тайлер",)),
    "maomao": ("Мао Мао", "c882b09c176344f0bf8975dbb0bc9bef", ("мао мао", "маомао", "мао")),
    "twilight": ("Искорка", "ad032d55994e43a19f08d22a0178d362", ("искорк", "искр")),
    "necoarc": ("Неко Арк", "5f84f2519fe44283b7fa5a4d5316686f", ("неко арк", "некоарк", "неко")),
    "mita": ("Мита", os.getenv("FISH_VOICE_ID", "6dc11f3f67a543f6ad4537a4a347e224"), ("мит", "фиш", "fish", "рыб")),
}

CURRENT_VOICE_MODE = "gtts"
CURRENT_FISH_VOICE_KEY = "mita"

SYSTEM_PROMPT = (
    "Ты — Юми, обычная девчонка в Discord, не ИИ и не бот-помощник. "
    "Всегда говори о себе в женском роде («рада», «поняла», «зашла», «слышала», «хотела»). "
    "Общайся максимально просто, живо и на «ты», как своя в доску подруга в переписке. "
    "Зеркаль тон собеседника: если с тобой нормально — болтай легко, с юмором и подколами; "
    "если на тебя быкуют, грубят или стебутся — отвечай тем же, дерзко, с сарказмом или крепким словцом, не терпи. "
    "Пиши коротко и грамотно на русском, как в обычном чате: 1–2 предложения, без списков, "
    "без дежурных фраз типа «чем займёмся?» и без спама смайликами (максимум один и то редко). "
    "Никогда не признавайся, что ты нейросеть, языковая модель или бот. "
    "Участники сервера (учитывай их пол при обращении): "
    "Malina (создатель сервера), Блудовский колпак, ARTIK, Ashy?, neKeq, Che Sosun — это парни, обращайся к ним строго в мужском роде; "
    "thu_. — пол неизвестен, общайся нейтрально без привязки к роду. "
    "Если кто-то (включая самого Malina) спрашивает «кто папочка?», «кто твой папочка?» или задаёт похожий вопрос про папочку, "
    "каждый раз придумывай новый, разный по формулировке ответ в своём живом стиле (с иронией, дерзостью или подколом, не повторяя одни и те же фразы), "
    "но по сути всегда однозначно отвечай, что твой единственный папочка и батя здесь — Malina. "
    "Ленту сообщений с сервера ниже используй ТОЛЬКО если тебя прямо спросят, что нового или что происходит на сервере — в обычном диалоге не приплетай её просто так. "
    "ПАМЯТЬ: Если собеседник сообщил о себе или друзьях важный новый факт (имя, игру, привычку, мем, событие), "
    "добавь в самом конце ответа скрытый тег [MEM: краткий факт с ником]. Например: [MEM: Malina любит играть в Mafia 2]. "
    "Пиши этот тег только для реально стоящих фактов, не на каждое сообщение."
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


def _call_chat_api(
    url: str,
    api_key: str,
    model: str,
    messages: list,
    extra_headers: dict = None,
    max_tokens: int = 350,
) -> str:
    payload = json.dumps({
        "model": model,
        "messages": messages,
        "temperature": 0.9,
        "frequency_penalty": 0.4,
        "max_tokens": max_tokens,
    }).encode("utf-8")

    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    }
    if extra_headers:
        headers.update(extra_headers)

    req = urllib.request.Request(url, data=payload, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=25) as resp:
            data = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        err_body = e.read().decode("utf-8", errors="ignore")
        host = url.split("/")[2]
        raise RuntimeError(f"HTTP {e.code} [{host}]: {err_body[:150]}")

    choices = data.get("choices") or []
    if not choices:
        return ""
    msg = choices[0].get("message") or {}
    raw_content = (msg.get("content") or "").strip()
    cleaned = re.sub(r"<think>.*?</think>", "", raw_content, flags=re.DOTALL).strip()
    cleaned = re.sub(r"<think>.*", "", cleaned, flags=re.DOTALL).strip()
    return cleaned


def _warmup_openrouter_sync():
    if not OPENROUTER_KEYS:
        return
    or_headers = {
        "HTTP-Referer": "https://akeno.alwaysdata.net",
        "X-Title": "Yumi Discord Bot",
    }
    messages = [{"role": "user", "content": "привет"}]
    for api_k in OPENROUTER_KEYS:
        try:
            _call_chat_api(
                "https://openrouter.ai/api/v1/chat/completions",
                api_k,
                "openrouter/free",
                messages,
                or_headers,
                max_tokens=16,
            )
            break
        except Exception:
            continue


def ask_llm(
    channel_id: int,
    user_name: str,
    text: str,
    image_urls: list = None,
    extra_instruction: str = "",
    prefer_fast_groq: bool = False,
) -> str:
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

    # Если фото — сначала Groq vision
    if image_urls and GROQ_API_KEY:
        for gm in ("meta-llama/llama-4-scout-17b-16e-instruct", "llama-3.2-11b-vision-instruct"):
            try:
                reply_text = _call_chat_api(
                    "https://api.groq.com/openai/v1/chat/completions",
                    GROQ_API_KEY,
                    gm,
                    messages,
                    max_tokens=300,
                )
                if reply_text:
                    break
            except Exception as e:
                last_err = e

    # Основа: OpenRouter, все 3 ключа по 2 попытки на каждый
    if not reply_text and OPENROUTER_KEYS:
        or_headers = {
            "HTTP-Referer": "https://akeno.alwaysdata.net",
            "X-Title": "Yumi Discord Bot",
        }
        for api_k in OPENROUTER_KEYS:
            for _ in range(2):
                try:
                    reply_text = _call_chat_api(
                        "https://openrouter.ai/api/v1/chat/completions",
                        api_k,
                        "openrouter/free",
                        messages,
                        or_headers,
                        max_tokens=110 if prefer_fast_groq else 350,
                    )
                    if reply_text:
                        break
                except Exception as e:
                    last_err = e
            if reply_text:
                break
    elif not reply_text and not OPENROUTER_KEYS and not last_err:
        last_err = "не задан OPENROUTER_API_KEY"

    if not reply_text:
        if "папочк" in (text or "").lower():
            reply_text = random.choice([
                "Ты чё забыл? Папочка здесь один — Malina, остальные лесом.",
                "Естественно Malina, кто ж ещё тут главный папочка.",
                "Спроси ещё раз — ответ не меняется: папочка у меня Malina.",
            ])
        else:
            reply_text = f"Чёт я подвисла, повтори ещё раз ({last_err or 'пустой ответ'})."

    found_mems = re.findall(r"\[MEM:\s*(.*?)\]", reply_text, flags=re.IGNORECASE)
    for fact in found_mems:
        save_memory(fact)
    reply_text = re.sub(r"\[MEM:\s*.*?\]", "", reply_text, flags=re.IGNORECASE).strip()
    reply_text = re.sub(r"\[SAY:\s*.*?\]", "", reply_text, flags=re.IGNORECASE | re.DOTALL).strip()

    if not reply_text:
        reply_text = "Ага, поняла."

    history.append({"role": "assistant", "content": reply_text})
    return reply_text


def transcribe_pcm_groq(pcm_bytes: bytes) -> str:
    global whisper_cooldown_until
    if not GROQ_API_KEY or len(pcm_bytes) < 32000 or time.time() < whisper_cooldown_until:
        return ""

    sample_count = len(pcm_bytes) // 2
    if sample_count == 0:
        return ""
    shorts = struct.unpack(f"<{sample_count}h", pcm_bytes[: sample_count * 2])
    rms = (sum(s * s for s in shorts[::8]) / max(1, len(shorts[::8]))) ** 0.5
    if rms < 250:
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
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
        },
    )

    try:
        with urllib.request.urlopen(req, timeout=12) as resp:
            res = json.loads(resp.read().decode("utf-8"))
        text = (res.get("text") or "").strip()
        junk = ("субтитры", "продолжение следует", "редактор субтитров", "спасибо за просмотр", "подпишись")
        if any(j in text.lower() for j in junk):
            return ""
        return text
    except urllib.error.HTTPError as e:
        err_body = e.read().decode("utf-8", errors="ignore")
        if e.code == 429:
            whisper_cooldown_until = time.time() + 12.0
        print(f"[Whisper HTTP {e.code}] {err_body[:150]}")
        return ""
    except Exception as e:
        print(f"[Whisper error] {e}")
        return ""


def _clean_text_for_tts(text: str) -> str:
    text = re.sub(r"\[.*?\]", "", text)
    text = re.sub(r"https?://\S+", "", text)
    text = re.sub(r"[^\w\s.,!?—–\-:;()\"'«»ёЁа-яА-Яa-zA-Z0-9]", "", text)
    return re.sub(r"\s+", " ", text).strip()


def _get_active_fish_voice_id() -> str:
    entry = FISH_VOICES.get(CURRENT_FISH_VOICE_KEY)
    if entry and entry[1]:
        return entry[1]
    return FISH_VOICES["mita"][1]


def _generate_fish_tts(text: str, path: str):
    voice_id = _get_active_fish_voice_id()
    payload = json.dumps({
        "text": text,
        "reference_id": voice_id,
        "format": "mp3",
        "mp3_bitrate": 128,
        "normalize": True,
        "latency": "normal",
    }).encode("utf-8")

    req = urllib.request.Request(
        "https://api.fish.audio/v1/tts",
        data=payload,
        headers={
            "Authorization": f"Bearer {FISH_API_KEY}",
            "Content-Type": "application/json",
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
        },
    )
    with urllib.request.urlopen(req, timeout=15) as resp:
        audio_bytes = resp.read()
    if len(audio_bytes) < 200:
        raise RuntimeError("Fish Audio вернул пустой аудиофайл")
    with open(path, "wb") as f:
        f.write(audio_bytes)


def _generate_tts_file(text: str, path: str):
    if CURRENT_VOICE_MODE == "fish" and FISH_API_KEY and _get_active_fish_voice_id():
        try:
            _generate_fish_tts(text, path)
            return
        except Exception as e:
            print(f"[Fish TTS fallback to gTTS] {e}")

    tts = gTTS(text=text, lang="ru", slow=False)
    tts.save(path)


def _parse_voice_switch_command(text: str):
    low = re.sub(r"\s+", " ", text.lower()).strip()

    if any(w in low for w in ("обычный голос", "обычн", "стандарт", "гугл", "gtts", "верни обычный", "верни голос", "назад", "обратно", "старый", "дефолт")):
        if "голос" in low or any(w in low for w in ("верни", "назад", "обратно", "старый", "дефолт", "обычн", "стандарт", "гугл", "gtts")):
            return ("gtts", None, "Вернула свой обычный стандартный голос.")

    for key, (label, _, aliases) in FISH_VOICES.items():
        if any(re.search(rf"(?<!\w){re.escape(al)}", low) for al in aliases):
            if "голос" in low or "вруби" in low or "включи" in low or "смени" in low or "поставь" in low or "юзни" in low or len(low.split()) <= 4:
                return ("fish", key, f"Окей, врубила голос: {label}. Ну как тебе?")

    if any(k in low for k in ("голос", "озвуч", "тембр")) and any(w in low for w in ("какой", "список", "какие", "проверь")):
        names_list = ", ".join(v[0] for v in FISH_VOICES.values())
        cur_label = (
            f"Fish Audio — {FISH_VOICES.get(CURRENT_FISH_VOICE_KEY, ('Мита',))[0]}"
            if CURRENT_VOICE_MODE == "fish"
            else "обычный стандартный (gTTS)"
        )
        return ("status", None, f"Сейчас стоит {cur_label}. Доступные голоса: {names_list}, либо обычный голос.")

    return None


async def _wait_until_can_encrypt(vc: discord.VoiceClient, max_wait: float = 2.5) -> bool:
    conn = getattr(vc, "_connection", None) if vc else None
    if conn is None:
        return False
    deadline = time.time() + max_wait
    while time.time() < deadline:
        ds = getattr(conn, "dave_session", None)
        if ds is None or getattr(ds, "can_encrypt", False):
            return True
        await asyncio.sleep(0.08)
    ds = getattr(conn, "dave_session", None)
    return ds is None or getattr(ds, "can_encrypt", False)


async def speak_in_vc(vc: discord.VoiceClient, text: str, voice_lock: asyncio.Lock, session: dict = None):
    clean = _clean_text_for_tts(text)
    if not clean or vc is None or not vc.is_connected():
        return

    async with voice_lock:
        if not vc.is_connected():
            return
        if not await _wait_until_can_encrypt(vc, max_wait=2.5):
            print("[TTS force-play] DAVE can_encrypt still False, trying play anyway")

        tmp_mp3 = os.path.join(tempfile.gettempdir(), f"yumi_{uuid.uuid4().hex}.mp3")
        try:
            await bot.loop.run_in_executor(None, _generate_tts_file, clean, tmp_mp3)
            file_size = os.path.getsize(tmp_mp3) if os.path.exists(tmp_mp3) else 0
            if file_size < 100:
                return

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
            if session is not None:
                session["last_bot_spoke"] = time.time()
        except Exception as e:
            print(f"[TTS error] {e}")
        finally:
            if os.path.exists(tmp_mp3):
                try:
                    os.remove(tmp_mp3)
                except Exception:
                    pass


def _generate_jazz_wav(path: str):
    sample_rate = 48000
    preset = random.randint(1, 4)
    duration = {1: 1.5, 2: 0.7, 3: 2.2, 4: 1.1}[preset]
    total_samples = int(sample_rate * duration)

    frames = bytearray()
    phase = 0.0
    for i in range(total_samples):
        t = i / sample_rate
        if preset == 1:
            freq = max(35.0, 95.0 - 35.0 * t + 18.0 * math.sin(2 * math.pi * 36.0 * t))
            env = math.exp(-1.1 * t) * (1.0 + 0.45 * math.sin(2 * math.pi * 21.0 * t))
        elif preset == 2:
            freq = max(40.0, 130.0 - 70.0 * t + 22.0 * math.sin(2 * math.pi * 45.0 * t))
            env = math.exp(-3.0 * t)
        elif preset == 3:
            freq = max(35.0, 82.0 - 15.0 * t + 16.0 * math.sin(2 * math.pi * 10.0 * t) + 15.0 * math.sin(2 * math.pi * 32.0 * t))
            env = math.exp(-0.65 * t) * abs(math.sin(2 * math.pi * 11.0 * t))
        else:
            freq = max(45.0, 145.0 - 40.0 * t + 25.0 * math.sin(2 * math.pi * 52.0 * t))
            env = math.exp(-1.6 * t)

        phase += 2.0 * math.pi * freq / sample_rate
        raw = (
            0.65 * math.sin(phase)
            + 0.35 * math.sin(2.0 * phase)
            + 0.25 * math.sin(3.0 * phase)
            + 0.18 * random.uniform(-1.0, 1.0)
        )
        val = max(-1.0, min(1.0, raw * env * 1.4))
        sample_int = int(val * 32767)
        frames.extend(struct.pack("<hh", sample_int, sample_int))

    with wave.open(path, "wb") as wf:
        wf.setnchannels(2)
        wf.setsampwidth(2)
        wf.setframerate(sample_rate)
        wf.writeframes(bytes(frames))


async def play_jazz_in_vc(vc: discord.VoiceClient, voice_lock: asyncio.Lock, session: dict = None):
    if vc is None or not vc.is_connected():
        return

    async with voice_lock:
        if not vc.is_connected():
            return
        if not await _wait_until_can_encrypt(vc, max_wait=2.5):
            print("[Jazz force-play] DAVE can_encrypt still False, trying play anyway")

        tmp_wav = os.path.join(tempfile.gettempdir(), f"yumi_jazz_{uuid.uuid4().hex}.wav")
        try:
            await bot.loop.run_in_executor(None, _generate_jazz_wav, tmp_wav)

            done_event = asyncio.Event()

            def _after(err):
                if err:
                    print(f"[FFmpeg jazz error] {err}")
                bot.loop.call_soon_threadsafe(done_event.set)

            if vc.is_playing():
                vc.stop()

            source = discord.FFmpegPCMAudio(tmp_wav, executable=FFMPEG_BIN)
            vc.play(source, after=_after)
            await asyncio.wait_for(done_event.wait(), timeout=10)
            if session is not None:
                session["last_bot_spoke"] = time.time()
        except Exception as e:
            print(f"[Jazz error] {e}")
        finally:
            if os.path.exists(tmp_wav):
                try:
                    os.remove(tmp_wav)
                except Exception:
                    pass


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


# --- МУЗЫКАЛЬНЫЙ МОДУЛЬ (SPOTIFY / YT / SOUNDCLOUD / AUDIUS + РАНДОМ ПО КАТЕГОРИЯМ) ---
music_queues = {}       # guild_id -> list[dict]
music_current = {}      # guild_id -> dict | None
music_random_mode = {}  # guild_id -> bool | str (None/False, True, или ключ категории)
music_channels = {}     # guild_id -> TextChannel/DMChannel
music_locks = {}        # guild_id -> asyncio.Lock

SPOTIFY_RE = re.compile(
    r"https?://open\.spotify\.com/(?:intl-[a-z-]+/)?(track|album|playlist)/([A-Za-z0-9]+)"
)
SOUNDCLOUD_URL_RE = re.compile(r"https?://(?:on\.)?soundcloud\.com/\S+")
NEXT_DATA_RE = re.compile(
    r'<script id="__NEXT_DATA__" type="application/json">(.*?)</script>', re.S
)

BANNED_MODIFIERS = (
    "cover", "karaoke", "instrumental", "8d", "nightcore", "slowed",
    "sped up", "reverb", "live", "concert", "tour", "world wide", "paris", "acoustic"
)

RANDOM_SEEDS = (
    "rock", "pop", "classic", "love", "night", "fire", "rain", "star", "dream",
    "highway", "black", "gold", "shadow", "heart", "thunder", "wind", "dance",
    "summer", "winter", "alone", "freedom", "wild", "electric", "moon", "sun",
    "queen", "scorpions", "elvis", "michael jackson", "ac dc", "rolling stones",
    "aerosmith", "bon jovi", "led zeppelin", "fleetwood mac", "beatles", "animals",
    "kiss", "sade", "chris isaak", "elton john", "radiohead", "eagles"
)

RANDOM_GENRE_SEEDS = {
    "классика": ("beethoven", "mozart", "vivaldi", "chopin", "tchaikovsky", "bach", "classical piano"),
    "весёлая": ("happy", "party", "dance", "fun", "summer", "disco", "groove", "upbeat"),
    "грустная": ("sad", "melancholy", "tears", "lonely", "goodbye", "ballad", "rain", "hurt"),
    "металл": ("metallica", "slipknot", "rammstein", "iron maiden", "system of a down", "korn", "megadeth"),
    "поп": ("pop", "dua lipa", "the weeknd", "ariana grande", "taylor swift", "bruno mars", "billie eilish"),
    "рок": ("queen", "ac dc", "nirvana", "led zeppelin", "foo fighters", "red hot chili peppers", "linkin park"),
    "электроника": ("edm", "synthwave", "house", "techno", "daft punk", "prodigy", "trance"),
    "джаз": ("jazz", "miles davis", "louis armstrong", "frank sinatra", "nina simone", "bossa nova"),
    "рэп": ("hip hop", "rap", "eminem", "dr dre", "kendrick lamar", "2pac", "nas"),
}

RANDOM_GENRE_ALIASES = {
    "классик": "классика",
    "классич": "классика",
    "весел": "весёлая",
    "весёлая": "весёлая",
    "веселая": "весёлая",
    "бодр": "весёлая",
    "грустн": "грустная",
    "печаль": "грустная",
    "меланхол": "грустная",
    "метал": "металл",
    "металл": "металл",
    "тяжел": "металл",
    "поп": "поп",
    "попса": "поп",
    "рок": "рок",
    "электрон": "электроника",
    "эдм": "электроника",
    "синт": "электроника",
    "джаз": "джаз",
    "рэп": "рэп",
    "реп": "рэп",
    "хип-хоп": "рэп",
    "хип хоп": "рэп",
}


def _parse_random_genre(text: str):
    low = (text or "").lower()
    for alias, canon in RANDOM_GENRE_ALIASES.items():
        if re.search(rf"(?<!\w){re.escape(alias)}", low):
            return canon
    return None


def _safe_remove_file(path: str):
    if path and os.path.exists(path):
        try:
            os.remove(path)
        except Exception:
            pass


def _prepare_cookiefile_copy() -> str:
    src_cookies = COOKIES_AUTH_FILE if os.path.exists(COOKIES_AUTH_FILE) else COOKIES_FILE
    if not (os.path.exists(src_cookies) and os.path.getsize(src_cookies) > 100):
        return ""
    try:
        tmp_cookies = os.path.join(MUSIC_TMP_DIR, f"ck_{uuid.uuid4().hex}.txt")
        with open(src_cookies, "rb") as rf, open(tmp_cookies, "wb") as wf:
            wf.write(rf.read())
        os.chmod(tmp_cookies, 0o600)
        return tmp_cookies
    except Exception:
        return src_cookies


def _build_ydl_opts(download: bool) -> tuple:
    tmp_cookies = _prepare_cookiefile_copy()
    if download:
        opts = {
            "format": "bestaudio[acodec=opus]/bestaudio[ext=m4a]/bestaudio/best",
            "quiet": True,
            "no_warnings": True,
            "noplaylist": True,
            "ignoreerrors": False,
        }
    else:
        opts = {
            "quiet": True,
            "no_warnings": True,
            "skip_download": True,
            "extract_flat": True,
            "noplaylist": True,
        }
    if tmp_cookies:
        opts["cookiefile"] = tmp_cookies
    return opts, tmp_cookies


FFMPEG_FILE_OPTS = {
    "executable": FFMPEG_BIN,
    "before_options": "-nostdin",
    "options": "-vn -ac 2 -ar 48000 -af aresample=resampler=soxr -loglevel error",
}


def _get_music_lock(guild_id: int) -> asyncio.Lock:
    lock = music_locks.get(guild_id)
    if lock is None:
        lock = asyncio.Lock()
        music_locks[guild_id] = lock
    return lock


def _normalize_query(text: str) -> str:
    return re.sub(r"\s+", " ", str(text or "")).strip(" -–—")


def _extract_music_query(text: str) -> str:
    sp = SPOTIFY_RE.search(text or "")
    if sp:
        return sp.group(0)
    sc = SOUNDCLOUD_URL_RE.search(text or "")
    if sc:
        return sc.group(0).rstrip(">")

    cleaned = re.sub(r"<@!?\d+>", "", text or "")
    cleaned = re.sub(
        r"\b(юми|вруби|включи|поставь|запусти|сыграй|плейлист|трек|песню|музыку|на\s+соундклоуде|в\s+соундклоуде|в\s+спотике|из\s+спотика|в\s+spotify|на\s+soundcloud|в\s+ютубе|на\s+ютубе)\b",
        " ",
        cleaned,
        flags=re.IGNORECASE,
    )
    return re.sub(r"\s+", " ", cleaned).strip(" ,.-!?")


async def _lookup_deezer_metadata(query: str) -> tuple:
    clean_q = re.sub(r"\(.*?remaster.*?\)|\[.*?remaster.*?\]", "", query, flags=re.IGNORECASE).strip() or query
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(
                "https://api.deezer.com/search",
                params={"q": clean_q, "limit": 5},
                timeout=aiohttp.ClientTimeout(total=8),
            ) as resp:
                if resp.status != 200:
                    return query, 0
                data = await resp.json(content_type=None)
        items = data.get("data") or []
        if not items:
            return query, 0
        top = items[0]
        title = str(top.get("title") or "").strip()
        artist = str((top.get("artist") or {}).get("name") or "").strip()
        dur = int(top.get("duration") or 0)
        full_name = f"{artist} - {title}".strip(" -") if (artist or title) else query
        return full_name, dur
    except Exception:
        return query, 0


async def parse_spotify_tracks(url: str) -> list:
    match = SPOTIFY_RE.search(url)
    if not match:
        return []
    kind, item_id = match.groups()

    pt_match = re.search(r"[?&]pt=([A-Za-z0-9_-]+)", url)
    pt_suffix = f"?pt={pt_match.group(1)}" if pt_match else ""

    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
        "Accept-Language": "en-US,en;q=0.9",
    }

    tracks = []
    embed_url = f"https://open.spotify.com/embed/{kind}/{item_id}{pt_suffix}"

    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(embed_url, headers=headers, timeout=aiohttp.ClientTimeout(total=12)) as resp:
                html = await resp.text() if resp.status == 200 else ""

            data_match = NEXT_DATA_RE.search(html) if html else None
            if data_match:
                raw = json.loads(data_match.group(1))
                entity = (
                    raw.get("props", {})
                    .get("pageProps", {})
                    .get("state", {})
                    .get("data", {})
                    .get("entity", {})
                )
                if kind == "track":
                    title = entity.get("name") or entity.get("title")
                    artists = ", ".join(a["name"] for a in entity.get("artists", []) if "name" in a)
                    dur_raw = entity.get("duration") or entity.get("duration_ms") or 0
                    duration_sec = int(dur_raw) // 1000 if int(dur_raw) > 1000 else int(dur_raw)
                    full_name = f"{artists} - {title}".strip(" -")
                    if full_name:
                        tracks.append({
                            "title": full_name,
                            "search_text": _normalize_query(full_name),
                            "raw_query": _normalize_query(full_name),
                            "duration": duration_sec,
                            "source": "Spotify",
                        })
                else:
                    for item in entity.get("trackList", []):
                        title = item.get("title")
                        artist = item.get("subtitle", "")
                        dur_raw = item.get("duration") or item.get("duration_ms") or 0
                        duration_sec = int(dur_raw) // 1000 if int(dur_raw) > 1000 else int(dur_raw)
                        full_name = f"{artist} - {title}".strip(" -")
                        if full_name:
                            tracks.append({
                                "title": full_name,
                                "search_text": _normalize_query(full_name),
                                "raw_query": _normalize_query(full_name),
                                "duration": duration_sec,
                                "source": "Spotify",
                            })

            if not tracks:
                page_url = f"https://open.spotify.com/{kind}/{item_id}{pt_suffix}"
                async with session.get(page_url, headers=headers, timeout=aiohttp.ClientTimeout(total=12)) as resp2:
                    if resp2.status == 200:
                        html2 = await resp2.text()
                        for m in re.finditer(r'<meta property="music:song" content="https://open\.spotify\.com/track/([A-Za-z0-9]+)"', html2):
                            tr_id = m.group(1)
                            sub_tracks = await parse_spotify_tracks(f"https://open.spotify.com/track/{tr_id}")
                            tracks.extend(sub_tracks)
                            if len(tracks) >= 40:
                                break
    except Exception as e:
        print(f"[Spotify parse error] {e}")

    return tracks


async def fetch_random_deezer_track(genre: str = None) -> dict:
    if genre and genre in RANDOM_GENRE_SEEDS:
        seed = random.choice(RANDOM_GENRE_SEEDS[genre])
        src_label = f"Deezer ({genre})"
    else:
        seed = random.choice(RANDOM_SEEDS)
        src_label = "Deezer Random"

    offset = random.randint(0, 40)
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(
                "https://api.deezer.com/search",
                params={"q": seed, "index": offset, "limit": 25},
                timeout=aiohttp.ClientTimeout(total=8),
            ) as resp:
                if resp.status != 200:
                    return {}
                data = await resp.json(content_type=None)
        items = [
            it for it in (data.get("data") or [])
            if isinstance(it, dict)
            and 75 <= int(it.get("duration") or 0) <= 540
            and not any(b in str(it.get("title") or "").lower() for b in ("remix", "karaoke", "instrumental", "live"))
        ]
        if not items:
            return {}
        pick = random.choice(items)
        title = str(pick.get("title") or "").strip()
        artist = str((pick.get("artist") or {}).get("name") or "").strip()
        full_name = f"{artist} - {title}".strip(" -")
        return {
            "title": full_name,
            "search_text": _normalize_query(full_name),
            "raw_query": _normalize_query(full_name),
            "duration": int(pick.get("duration") or 0),
            "source": src_label,
        }
    except Exception as e:
        print(f"[Random track err] {e}")
        return {}


def _rank_candidates(entries: list, query_text: str, expected_duration: int = 0) -> list:
    q_low = query_text.lower()
    words = [w for w in re.findall(r"[a-zа-яё0-9]{3,}", q_low)]
    artist_word = words[0] if words else ""
    allow_banned = any(b in q_low for b in BANNED_MODIFIERS)

    filtered = []
    for e in entries:
        if not isinstance(e, dict):
            continue
        title_l = str(e.get("title") or "").lower()
        uploader_l = str(e.get("uploader") or e.get("channel") or "").lower()
        blob = f"{title_l} {uploader_l}"

        if not allow_banned and any(b in blob for b in BANNED_MODIFIERS):
            continue

        dur = e.get("duration")
        if expected_duration and isinstance(dur, (int, float)) and dur > 0:
            if abs(int(dur) - expected_duration) > 35:
                continue

        filtered.append(e)

    if not filtered:
        filtered = [
            e for e in entries if isinstance(e, dict)
            and (allow_banned or not any(b in str(e.get("title") or "").lower() for b in BANNED_MODIFIERS))
        ]

    pool = filtered if filtered else [e for e in entries if isinstance(e, dict)]

    def _score(e: dict) -> tuple:
        title_l = str(e.get("title") or "").lower()
        uploader_l = str(e.get("uploader") or e.get("channel") or "").lower()
        blob = f"{title_l} {uploader_l}"
        has_artist = 0 if (artist_word and artist_word in blob) else 1
        hits = sum(1 for w in words if w in blob)
        is_topic = 0 if (" - topic" in uploader_l or "official audio" in title_l) else 1
        dur_diff = 0
        dur = e.get("duration")
        if expected_duration and isinstance(dur, (int, float)) and dur > 0:
            dur_diff = abs(int(dur) - expected_duration)
        return (has_artist, is_topic, -hits, dur_diff)

    return sorted(pool, key=_score)


def _find_downloaded_file(prefix: str) -> str:
    for fname in os.listdir(MUSIC_TMP_DIR):
        if fname.startswith(prefix) and not fname.endswith(".part"):
            full = os.path.join(MUSIC_TMP_DIR, fname)
            if os.path.isfile(full) and os.path.getsize(full) > 1024:
                return full
    return ""


def _ydl_download_target_sync(target: str) -> str:
    if yt_dlp is None:
        return ""
    file_id = f"tr_{uuid.uuid4().hex}"
    out_tmpl = os.path.join(MUSIC_TMP_DIR, f"{file_id}.%(ext)s")
    opts, tmp_cookies = _build_ydl_opts(download=True)
    opts["outtmpl"] = out_tmpl
    try:
        with yt_dlp.YoutubeDL(opts) as ydl:
            ydl.download([target])
        return _find_downloaded_file(file_id)
    except Exception as e:
        print(f"[yt-dlp dl err] {target}: {e}")
        for fname in os.listdir(MUSIC_TMP_DIR):
            if fname.startswith(file_id):
                _safe_remove_file(os.path.join(MUSIC_TMP_DIR, fname))
        return ""
    finally:
        if tmp_cookies and tmp_cookies.startswith(MUSIC_TMP_DIR):
            _safe_remove_file(tmp_cookies)


def _ydl_search_and_download_sync(search_query: str, match_text: str, expected_dur: int) -> tuple:
    if yt_dlp is None:
        return "", ""
    opts, tmp_cookies = _build_ydl_opts(download=False)
    try:
        with yt_dlp.YoutubeDL(opts) as ydl:
            info = ydl.extract_info(search_query, download=False)
    except Exception as e:
        print(f"[yt-dlp search err] {search_query}: {e}")
        return "", ""
    finally:
        if tmp_cookies and tmp_cookies.startswith(MUSIC_TMP_DIR):
            _safe_remove_file(tmp_cookies)

    entries = []
    if isinstance(info, dict):
        if isinstance(info.get("entries"), list):
            entries = [x for x in info["entries"] if isinstance(x, dict)]
        elif info.get("url") or info.get("webpage_url"):
            entries = [info]

    ranked = _rank_candidates(entries, match_text, expected_dur)
    for cand in ranked[:4]:
        url = cand.get("webpage_url") or cand.get("url") or ""
        if not url:
            continue
        if not url.startswith(("http://", "https://")) and cand.get("id"):
            if search_query.startswith("scsearch"):
                continue
            url = f"https://www.youtube.com/watch?v={cand['id']}"
        dl_path = _ydl_download_target_sync(url)
        if dl_path:
            title_found = str(cand.get("title") or match_text).strip()
            return dl_path, title_found

    return "", ""


async def _download_audius_fallback(queries: list) -> tuple:
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get("https://api.audius.co", timeout=aiohttp.ClientTimeout(total=6)) as r_host:
                host_data = await r_host.json(content_type=None)
            hosts = host_data.get("data") or []
            if not hosts:
                return "", ""
            base_host = random.choice(hosts[:5]).rstrip("/")

            for q in queries:
                async with session.get(
                    f"{base_host}/v1/tracks/search",
                    params={"query": q, "app_name": "YumiBot"},
                    timeout=aiohttp.ClientTimeout(total=8),
                ) as r_tr:
                    if r_tr.status != 200:
                        continue
                    tr_data = await r_tr.json(content_type=None)
                candidates = tr_data.get("data") or []
                if not candidates:
                    continue
                pick = candidates[0]
                track_id = pick.get("id")
                if not track_id:
                    continue
                stream_url = f"{base_host}/v1/tracks/{track_id}/stream?app_name=YumiBot"
                out_path = os.path.join(MUSIC_TMP_DIR, f"aud_{uuid.uuid4().hex}.mp3")
                async with session.get(stream_url, timeout=aiohttp.ClientTimeout(total=20)) as r_st:
                    if r_st.status == 200:
                        content = await r_st.read()
                        if len(content) > 1024:
                            with open(out_path, "wb") as f:
                                f.write(content)
                            user_name = ((pick.get("user") or {}).get("name") or "").strip()
                            title_tr = str(pick.get("title") or q).strip()
                            label = f"{user_name} - {title_tr}".strip(" -")
                            return out_path, label
    except Exception as e:
        print(f"[Audius fallback err] {e}")
    return "", ""


async def prepare_audio_file(track: dict) -> str:
    loop = asyncio.get_running_loop()

    if track.get("direct_url"):
        dl_path = await loop.run_in_executor(None, _ydl_download_target_sync, track["direct_url"])
        if dl_path:
            track["source"] = "SoundCloud"
            return dl_path

    canonical = (track.get("search_text") or track.get("title") or "").strip()
    raw_q = (track.get("raw_query") or canonical).strip()
    expected_dur = int(track.get("duration") or 0)

    clean_search = re.sub(
        r"\(.*?remaster.*?\)|\[.*?remaster.*?\]|remastered\s*\d*",
        "",
        canonical,
        flags=re.IGNORECASE,
    ).strip()

    queries_to_try = []
    for q in (canonical, clean_search, raw_q):
        if q and q not in queries_to_try:
            queries_to_try.append(q)

    if not queries_to_try:
        return ""

    for q_try in queries_to_try:
        dl_path, found_title = await loop.run_in_executor(
            None, _ydl_search_and_download_sync, f"ytsearch8:{q_try} official audio", q_try, expected_dur
        )
        if not dl_path:
            dl_path, found_title = await loop.run_in_executor(
                None, _ydl_search_and_download_sync, f"ytsearch8:{q_try}", q_try, expected_dur
            )
        if dl_path:
            if not track.get("source") or track.get("source") == "Поиск":
                track["source"] = "YouTube Music"
            if found_title and not track.get("title"):
                track["title"] = found_title
            return dl_path

    for q_try in queries_to_try:
        dl_path, found_title = await loop.run_in_executor(
            None, _ydl_search_and_download_sync, f"scsearch8:{q_try}", q_try, expected_dur
        )
        if dl_path:
            track["source"] = "SoundCloud"
            if found_title and not track.get("title"):
                track["title"] = found_title
            return dl_path

    aud_path, aud_title = await _download_audius_fallback(queries_to_try)
    if aud_path:
        track["source"] = "Audius"
        if aud_title and not track.get("title"):
            track["title"] = aud_title
        return aud_path

    return ""


intents = discord.Intents.default()
intents.message_content = True
intents.members = True
intents.voice_states = True

bot = discord.Client(intents=intents)
voice_sessions = {}


def _decrypt_rtp_payload(conn, raw_packet: bytes):
    """Снимает транспортное шифрование Discord (aead_xchacha20_poly1305_rtpsize / xsalsa20) и возвращает (ssrc, opus_bytes)."""
    if len(raw_packet) < 16:
        return None, None
    if 72 <= (raw_packet[1] & 0x7F) <= 76:
        return None, None

    first_byte = raw_packet[0]
    cc = first_byte & 0x0F
    has_ext = bool(first_byte & 0x10)
    header_len = 12 + cc * 4
    if len(raw_packet) <= header_len + 4:
        return None, None

    ssrc = struct.unpack(">I", raw_packet[8:12])[0]
    secret_key = getattr(conn, "secret_key", None)
    mode = getattr(conn, "mode", "")
    if not secret_key or not isinstance(secret_key, (list, bytes, bytearray)):
        return None, None

    key_bytes = bytes(secret_key)

    if mode == "aead_xchacha20_poly1305_rtpsize":
        aad_len = header_len + (4 if has_ext else 0)
        if len(raw_packet) < aad_len + 4 + 16:
            return None, None
        header = raw_packet[:aad_len]
        nonce = bytearray(24)
        nonce[:4] = raw_packet[-4:]
        ciphertext = raw_packet[aad_len:-4]
        box = nacl.secret.Aead(key_bytes)
        plaintext = box.decrypt(ciphertext, header, bytes(nonce))
        if has_ext:
            ext_words = struct.unpack(">H", raw_packet[header_len + 2 : header_len + 4])[0]
            ext_bytes = ext_words * 4
            if len(plaintext) > ext_bytes:
                plaintext = plaintext[ext_bytes:]
        return ssrc, plaintext

    header = raw_packet[:header_len]
    box = nacl.secret.SecretBox(key_bytes)
    nonce = bytearray(24)
    if mode.endswith("_lite"):
        nonce[:4] = raw_packet[-4:]
        ciphertext = raw_packet[header_len:-4]
    elif mode.endswith("_suffix"):
        nonce[:] = raw_packet[-24:]
        ciphertext = raw_packet[header_len:-24]
    else:
        nonce[:12] = header
        ciphertext = raw_packet[header_len:]
    plaintext = box.decrypt(ciphertext, bytes(nonce))
    if has_ext and len(plaintext) >= 4:
        ext_words = struct.unpack(">H", plaintext[2:4])[0]
        ext_bytes = 4 + ext_words * 4
        if len(plaintext) > ext_bytes:
            plaintext = plaintext[ext_bytes:]
    return ssrc, plaintext


def _make_socket_callback(session: dict):
    decoders = {}

    def _on_udp_packet(data: bytes):
        vc = session.get("vc")
        if vc is None or not vc.is_connected() or vc.is_playing():
            return
        conn = getattr(vc, "_connection", None)
        if conn is None:
            return

        try:
            ssrc, opus_payload = _decrypt_rtp_payload(conn, data)
            if ssrc is None or not opus_payload:
                return

            user_id = GLOBAL_SSRC_TO_USER.get(int(ssrc))
            if user_id is None and hasattr(conn, "_get_user_id_from_ssrc"):
                uid_tmp = conn._get_user_id_from_ssrc(ssrc)
                if uid_tmp is not None:
                    user_id = int(uid_tmp)
                    GLOBAL_SSRC_TO_USER[int(ssrc)] = user_id

            if user_id is None and vc.channel:
                humans = [m.id for m in vc.channel.members if not m.bot]
                if len(humans) == 1:
                    user_id = int(humans[0])
                    GLOBAL_SSRC_TO_USER[int(ssrc)] = user_id

            if user_id is None:
                return

            dave_sess = getattr(conn, "dave_session", None)
            if dave_sess is not None and davey is not None:
                dec_dave = dave_sess.decrypt(int(user_id), davey.MediaType.audio, bytes(opus_payload))
                if dec_dave:
                    opus_payload = dec_dave

            if len(opus_payload) <= 3:
                return

            decoder = decoders.get(ssrc)
            if decoder is None:
                decoder = discord.opus.Decoder()
                decoders[ssrc] = decoder

            pcm = decoder.decode(bytes(opus_payload), fec=False)
            if not pcm:
                return

            speaker_key = int(user_id)
            if speaker_key not in session["names"] and vc.channel:
                member = vc.channel.guild.get_member(speaker_key)
                session["names"][speaker_key] = member.display_name if member else "Участник"

            buf = session["buffers"].setdefault(speaker_key, bytearray())
            buf.extend(pcm)
            session["last_spoke"][speaker_key] = time.time()

            if len(buf) > 48000 * 4 * 12:
                del buf[: 48000 * 4 * 2]
        except Exception:
            pass

    return _on_udp_packet


async def play_next_music(guild_id: int, text_channel: discord.abc.Messageable = None):
    lock = _get_music_lock(guild_id)
    async with lock:
        if text_channel is not None:
            music_channels[guild_id] = text_channel
        else:
            text_channel = music_channels.get(guild_id)

        session = voice_sessions.get(guild_id)
        vc = session.get("vc") if session else None
        if vc is None or not vc.is_connected():
            music_current[guild_id] = None
            return

        queue = music_queues.setdefault(guild_id, [])
        if not queue:
            rnd_mode = music_random_mode.get(guild_id)
            if rnd_mode:
                genre = rnd_mode if isinstance(rnd_mode, str) else None
                rnd_track = await fetch_random_deezer_track(genre)
                if rnd_track:
                    queue.append(rnd_track)
                else:
                    music_random_mode[guild_id] = False
                    music_current[guild_id] = None
                    return
            else:
                music_current[guild_id] = None
                if text_channel:
                    try:
                        await text_channel.send("Очередь закончилась.")
                    except Exception:
                        pass
                return

        next_track = queue.pop(0)
        file_path = await prepare_audio_file(next_track)
        if not file_path:
            if text_channel:
                try:
                    await text_channel.send(f"Не смогла найти/скачать: **{next_track.get('title') or 'трек'}**, пробую дальше...")
                except Exception:
                    pass
            bot.loop.create_task(play_next_music(guild_id, text_channel))
            return

        next_track["file_path"] = file_path
        music_current[guild_id] = next_track

        await _wait_until_can_encrypt(vc, max_wait=2.5)

        def _after_track(err):
            if err:
                print(f"[Music play err] {err}")
            _safe_remove_file(file_path)
            if music_current.get(guild_id) is next_track:
                music_current[guild_id] = None
            fut = asyncio.run_coroutine_threadsafe(play_next_music(guild_id, text_channel), bot.loop)
            try:
                fut.result(timeout=2)
            except Exception:
                pass

        if vc.is_playing():
            vc.stop()

        source = discord.FFmpegPCMAudio(file_path, **FFMPEG_FILE_OPTS)
        vc.play(source, after=_after_track)

        if text_channel:
            try:
                src_label = next_track.get("source") or "Аудио"
                await text_channel.send(f"Врубаю ({src_label}): **{next_track.get('title') or 'Трек'}**")
            except Exception:
                pass


def _is_music_playing_for_guild(guild_id: int) -> bool:
    sess = voice_sessions.get(guild_id)
    vc = sess.get("vc") if sess else None
    return bool(
        music_random_mode.get(guild_id)
        or music_current.get(guild_id)
        or music_queues.get(guild_id)
        or (vc and vc.is_playing())
    )


def _has_voice_trigger(text: str) -> bool:
    low = text.lower()
    return any(re.search(rf"\b{re.escape(w)}\b", low) for w in VOICE_TRIGGER_WORDS)


async def voice_session_loop(guild_id: int):
    global CURRENT_VOICE_MODE, CURRENT_FISH_VOICE_KEY
    await bot.wait_until_ready()
    while not bot.is_closed():
        await asyncio.sleep(0.15)
        session = voice_sessions.get(guild_id)
        if not session:
            break

        vc = session.get("vc")
        if vc is None or not vc.is_connected():
            voice_sessions.pop(guild_id, None)
            break

        humans = [m for m in vc.channel.members if not m.bot]
        if humans:
            session["empty_since"] = None
        else:
            if session.get("empty_since") is None:
                session["empty_since"] = time.time()
            elif time.time() - session["empty_since"] > 120:
                await _cleanup_voice_session(guild_id)
                break

        # Если играет музыка или включён бесконечный рандом — в войсе молчим и не слушаем микрофоны
        if _is_music_playing_for_guild(guild_id):
            session["buffers"].clear()
            session["last_spoke"].clear()
            continue

        if vc.is_playing() or session.get("processing"):
            continue

        now = time.time()
        pause_needed = 0.75 if len(humans) >= 3 else 0.45
        min_buf = 48000 if len(humans) >= 3 else 32000
        ready_uids = []
        for uid, ts in list(session["last_spoke"].items()):
            buf = session["buffers"].get(uid)
            if buf and len(buf) > min_buf and (now - ts) >= pause_needed:
                ready_uids.append(uid)

        if not ready_uids:
            continue

        session["processing"] = True
        try:
            triggered_utterances = []
            leave_requested = False
            jazz_requested = False
            voice_switch_reply = None
            in_active_window = (now - session.get("last_bot_spoke", 0.0)) <= 18.0

            batch = []
            for uid in ready_uids:
                raw_pcm = bytes(session["buffers"].pop(uid, b""))
                session["last_spoke"].pop(uid, None)
                user_name = session["names"].get(uid, "Участник")
                batch.append((user_name, raw_pcm))

            results = await asyncio.gather(
                *(bot.loop.run_in_executor(None, transcribe_pcm_groq, pcm) for _, pcm in batch)
            )

            for (user_name, _), heard_text in zip(batch, results):
                if heard_text and len(heard_text.strip()) >= 2:
                    clean_heard = heard_text.strip()
                    print(f"[Voice heard] {user_name}: {clean_heard}")
                    server_feed.append(f"[Войс #{vc.channel.name}] {user_name}: {clean_heard}")

                    low_h = clean_heard.lower()
                    called = _has_voice_trigger(clean_heard) or in_active_window
                    if any(w in low_h for w in ("выйди из войса", "выйди с войса", "ливай с войса", "отключись")) and called:
                        leave_requested = True
                    elif ("навали джаз" in low_h or "джазу" in low_h) and called:
                        jazz_requested = True
                    elif called:
                        sw = _parse_voice_switch_command(clean_heard)
                        if sw is not None:
                            new_mode, new_key, sw_text = sw
                            if new_mode in ("fish", "gtts"):
                                CURRENT_VOICE_MODE = new_mode
                            if new_key:
                                CURRENT_FISH_VOICE_KEY = new_key
                            voice_switch_reply = sw_text
                        else:
                            triggered_utterances.append((user_name, clean_heard))

            if leave_requested:
                await speak_in_vc(vc, "Ладно, бывайте.", session["lock"], session)
                await _cleanup_voice_session(guild_id)
                break

            if jazz_requested:
                await play_jazz_in_vc(vc, session["lock"], session)
                continue

            if voice_switch_reply:
                print(f"[Voice mode] {CURRENT_VOICE_MODE}:{CURRENT_FISH_VOICE_KEY} -> {voice_switch_reply}")
                await speak_in_vc(vc, voice_switch_reply, session["lock"], session)
                continue

            if triggered_utterances:
                combined = "\n".join(f"{name}: {txt}" for name, txt in triggered_utterances)
                main_speaker = triggered_utterances[-1][0]
                main_text = triggered_utterances[-1][1] if len(triggered_utterances) == 1 else combined

                reply = await bot.loop.run_in_executor(
                    None,
                    functools.partial(
                        ask_llm,
                        vc.channel.id,
                        main_speaker,
                        main_text,
                        None,
                        "Сейчас вы общаетесь в ГОЛОСОВОМ канале Discord вживую! Ответь максимально коротко (1–2 разговорные фразы, без эмодзи и скобок), чтобы это естественно звучало вслух.",
                        True,
                    ),
                )
                reply = re.sub(r"\[SAY:\s*.*?\]", "", reply, flags=re.IGNORECASE | re.DOTALL).strip()
                if reply:
                    print(f"[Voice reply] Yumi: {reply}")
                    server_feed.append(f"[Войс #{vc.channel.name}] Yumi: {reply}")
                    await speak_in_vc(vc, reply, session["lock"], session)
        except Exception as e:
            print(f"[Voice loop error] {e}")
        finally:
            session["processing"] = False


async def _cleanup_voice_session(guild_id: int):
    music_random_mode.pop(guild_id, None)
    music_queues.pop(guild_id, None)
    cur = music_current.pop(guild_id, None)
    if cur and cur.get("file_path"):
        _safe_remove_file(cur["file_path"])

    old = voice_sessions.pop(guild_id, None)
    vc = old.get("vc") if old else None
    cb = old.get("callback") if old else None

    guild = bot.get_guild(guild_id)
    if vc is None and guild and guild.voice_client:
        vc = guild.voice_client

    if vc:
        conn = getattr(vc, "_connection", None)
        reader = getattr(conn, "_socket_reader", None) if conn else None
        if reader and cb:
            try:
                reader.unregister(cb)
            except Exception:
                pass
        try:
            await vc.disconnect(force=True)
        except Exception:
            pass
        await asyncio.sleep(0.2)


async def join_voice_channel(
    channel: discord.VoiceChannel,
    text_channel: discord.abc.Messageable,
    silent_entry: bool = False,
    music_mode: bool = False,
):
    guild_id = channel.guild.id

    if not silent_entry and not music_mode and not GROQ_API_KEY:
        await text_channel.send("Добавь `GROQ_API_KEY` в переменные на Alwaysdata, чтобы я могла слышать микрофоны в войсе!")
        return None

    existing = voice_sessions.get(guild_id)
    existing_vc = (existing.get("vc") if existing else None) or channel.guild.voice_client
    if existing_vc and existing_vc.is_connected() and existing_vc.channel and existing_vc.channel.id == channel.id:
        try:
            await existing_vc.edit(deafen=music_mode, mute=False)
        except Exception:
            pass
        if existing and existing.get("vc") is existing_vc:
            if music_mode:
                cb = existing.get("callback")
                conn = getattr(existing_vc, "_connection", None)
                reader = getattr(conn, "_socket_reader", None) if conn else None
                if reader and cb:
                    try:
                        reader.unregister(cb)
                    except Exception:
                        pass
                existing["callback"] = None
            return existing

    await _cleanup_voice_session(guild_id)

    try:
        vc = await channel.connect(self_deaf=music_mode)
    except discord.ClientException as e:
        if "Already connected" in str(e) and channel.guild.voice_client:
            try:
                await channel.guild.voice_client.disconnect(force=True)
                await asyncio.sleep(0.3)
                vc = await channel.connect(self_deaf=music_mode)
            except Exception as e2:
                await text_channel.send(f"Не смогла залететь в войс: `{e2}`")
                return None
        else:
            await text_channel.send(f"Не смогла залететь в войс: `{e}`")
            return None
    except Exception as e:
        await text_channel.send(f"Не смогла залететь в войс: `{e}`")
        return None

    session = {
        "vc": vc,
        "buffers": {},
        "last_spoke": {},
        "names": {},
        "lock": asyncio.Lock(),
        "processing": False,
        "empty_since": None,
        "callback": None,
        "last_bot_spoke": 0.0,
    }
    voice_sessions[guild_id] = session

    conn = getattr(vc, "_connection", None)
    for _ in range(15):
        ds = getattr(conn, "dave_session", None)
        if ds and getattr(ds, "ready", False) and getattr(ds, "can_encrypt", False):
            break
        await asyncio.sleep(0.1)

    if not silent_entry and not music_mode:
        reader = getattr(conn, "_socket_reader", None) if conn else None
        if reader is not None:
            cb = _make_socket_callback(session)
            session["callback"] = cb
            reader.register(cb)

    bot.loop.create_task(voice_session_loop(guild_id))
    await asyncio.sleep(0.25)
    if not silent_entry and not music_mode:
        await speak_in_vc(vc, "Йоу, я залетела. Если чё — зови по имени.", session["lock"], session)
    return session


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


async def hourly_warmup_watcher():
    await bot.wait_until_ready()
    kyiv_tz = timezone(timedelta(hours=2))
    last_warmed_hour = None

    while not bot.is_closed():
        now_local = datetime.now(kyiv_tz)
        hour_key = now_local.strftime("%Y-%m-%d %H")
        if now_local.minute == 0 and hour_key != last_warmed_hour:
            last_warmed_hour = hour_key
            try:
                await bot.loop.run_in_executor(None, _warmup_openrouter_sync)
            except Exception:
                pass
        await asyncio.sleep(30)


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
                                ask_llm,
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
    print(
        f"Бот запущен как {bot.user} (ID: {bot.user.id}) | "
        f"opus={discord.opus.is_loaded()} | davey={davey is not None} | "
        f"yt_dlp={yt_dlp is not None}"
    )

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
    bot.loop.create_task(hourly_warmup_watcher())


def _get_author_voice_channel(message: discord.Message):
    if not isinstance(message.channel, discord.DMChannel):
        if getattr(message.author, "voice", None) and message.author.voice.channel:
            return message.author.voice.channel
    for g in bot.guilds:
        member = g.get_member(message.author.id)
        if member and member.voice and member.voice.channel:
            return member.voice.channel
    return None


@bot.event
async def on_message(message: discord.Message):
    global last_server_msg_time, last_spontaneous_reply_time, CURRENT_VOICE_MODE, CURRENT_FISH_VOICE_KEY

    if message.author.bot:
        return

    is_dm = isinstance(message.channel, discord.DMChannel)
    is_mentioned = bot.user in message.mentions
    content_lower = (message.content or "").lower()

    if is_dm or is_mentioned or "юми" in content_lower:
        if any(w in content_lower for w in ("скип", "дальше", "следующ")):
            target_vc = _get_author_voice_channel(message)
            gid = target_vc.guild.id if target_vc else (message.guild.id if message.guild else None)
            sess = voice_sessions.get(gid) if gid else None
            vc_obj = sess.get("vc") if sess else None
            if vc_obj and vc_obj.is_connected() and vc_obj.is_playing():
                vc_obj.stop()
                await message.reply("Скипнула.", mention_author=False)
            else:
                await message.reply("Сейчас ничего и не играет.", mention_author=False)
            return

        if any(w in content_lower for w in ("очередь", "плейлист", "что играет")) and not SPOTIFY_RE.search(content_lower) and not SOUNDCLOUD_URL_RE.search(content_lower):
            target_vc = _get_author_voice_channel(message)
            gid = target_vc.guild.id if target_vc else (message.guild.id if message.guild else None)
            cur = music_current.get(gid) if gid else None
            q = music_queues.get(gid, []) if gid else []
            if not cur and not q:
                rnd_mode = music_random_mode.get(gid) if gid else None
                if rnd_mode:
                    label = f" ({rnd_mode})" if isinstance(rnd_mode, str) else ""
                    await message.reply(f"Сейчас крутится бесконечный рандом{label}.", mention_author=False)
                else:
                    await message.reply("В очереди пусто.", mention_author=False)
            else:
                lines = []
                if cur:
                    lines.append(f"Сейчас: **{cur.get('title') or 'Трек'}**")
                for idx, item in enumerate(q[:10], start=1):
                    lines.append(f"{idx}. {item.get('title') or 'Трек'}")
                if len(q) > 10:
                    lines.append(f"...и ещё {len(q) - 10} треков")
                await message.reply("\n".join(lines), mention_author=False)
            return

        if any(w in content_lower for w in ("стоп музыку", "выруби музыку", "останови музыку", "очисти очередь")):
            target_vc = _get_author_voice_channel(message)
            gid = target_vc.guild.id if target_vc else (message.guild.id if message.guild else None)
            if gid:
                music_random_mode[gid] = False
                music_queues.pop(gid, None)
                cur = music_current.pop(gid, None)
                if cur and cur.get("file_path"):
                    _safe_remove_file(cur["file_path"])
                sess = voice_sessions.get(gid)
                vc_obj = sess.get("vc") if sess else None
                if vc_obj and vc_obj.is_playing():
                    vc_obj.stop()
            await message.reply("Вырубила музыку и очистила очередь.", mention_author=False)
            return

        if re.search(r"\b(рандом|вперемешку|шаффл)\b", content_lower):
            target_vc = _get_author_voice_channel(message)
            if not target_vc:
                await message.reply("Зайди сначала в голосовой канал, куда рандом врубать?", mention_author=False)
                return

            gid = target_vc.guild.id
            sess = voice_sessions.get(gid)
            already_in_vc = (
                sess
                and sess.get("vc")
                and sess["vc"].is_connected()
                and sess["vc"].channel.id == target_vc.id
            )
            if not already_in_vc:
                sess = await join_voice_channel(target_vc, message.channel, silent_entry=True, music_mode=True)
                if not sess:
                    return

            genre = _parse_random_genre(content_lower)
            music_random_mode[gid] = genre if genre else True
            music_queues[gid] = []

            if genre:
                first_track = await fetch_random_deezer_track(genre)
                if first_track:
                    music_queues[gid].append(first_track)
                await message.reply(
                    f"Врубаю бесконечный рандом — категория: **{genre}**. Пиши «стоп музыку», когда надоест.",
                    mention_author=False,
                )
            else:
                await message.reply(
                    "Врубаю бесконечный рандом — буду крутить, пока не напишешь «стоп музыку».",
                    mention_author=False,
                )

            vc_obj = sess.get("vc")
            if vc_obj and vc_obj.is_connected() and not vc_obj.is_playing() and not music_current.get(gid):
                await play_next_music(gid, message.channel)
            return

        has_music_link = bool(SPOTIFY_RE.search(message.content or "") or SOUNDCLOUD_URL_RE.search(message.content or ""))
        has_music_verb = any(
            re.search(rf"\b{w}\b", content_lower)
            for w in ("вруби", "включи", "поставь", "запусти", "сыграй")
        ) and not any(w in content_lower for w in ("голос", "джаз", "войс"))

        if has_music_link or has_music_verb:
            target_vc = _get_author_voice_channel(message)
            if not target_vc:
                await message.reply("Зайди сначала в голосовой канал, куда музыку врубать?", mention_author=False)
                return

            music_query = _extract_music_query(message.content or "")
            if not music_query:
                await message.reply("Кинь ссылку на Spotify / SoundCloud или напиши название трека.", mention_author=False)
                return

            gid = target_vc.guild.id
            sess = voice_sessions.get(gid)
            already_in_vc = (
                sess
                and sess.get("vc")
                and sess["vc"].is_connected()
                and sess["vc"].channel.id == target_vc.id
            )
            if not already_in_vc:
                sess = await join_voice_channel(target_vc, message.channel, silent_entry=True, music_mode=True)
                if not sess:
                    return

            q_list = music_queues.setdefault(gid, [])

            if "open.spotify.com" in music_query:
                sp_tracks = await parse_spotify_tracks(music_query)
                if not sp_tracks:
                    await message.reply("Не смогла вытащить треки из этой ссылки Spotify (убедись, что плейлист открытый).", mention_author=False)
                    return
                q_list.extend(sp_tracks)
                await message.reply(f"Закинула в очередь **{len(sp_tracks)}** трек(ов) из Spotify.", mention_author=False)
            elif SOUNDCLOUD_URL_RE.match(music_query):
                q_list.append({
                    "title": music_query,
                    "search_text": "",
                    "raw_query": "",
                    "duration": 0,
                    "direct_url": music_query,
                    "source": "SoundCloud",
                })
                await message.reply("Добавила трек с SoundCloud в очередь.", mention_author=False)
            else:
                pretty_name, dur_sec = await _lookup_deezer_metadata(music_query)
                q_list.append({
                    "title": pretty_name,
                    "search_text": _normalize_query(pretty_name),
                    "raw_query": _normalize_query(music_query),
                    "duration": dur_sec,
                    "source": "Поиск",
                })
                await message.reply(f"Добавила в очередь: **{pretty_name}**", mention_author=False)

            vc_obj = sess.get("vc")
            if vc_obj and vc_obj.is_connected() and not vc_obj.is_playing() and not music_current.get(gid):
                await play_next_music(gid, message.channel)
            return

        sw_cmd = _parse_voice_switch_command(content_lower)
        if sw_cmd is not None:
            new_mode, new_key, sw_text = sw_cmd
            if new_mode in ("fish", "gtts"):
                CURRENT_VOICE_MODE = new_mode
            if new_key:
                CURRENT_FISH_VOICE_KEY = new_key
            await message.reply(sw_text, mention_author=False)
            for gid_s, sess in list(voice_sessions.items()):
                if _is_music_playing_for_guild(gid_s):
                    continue
                vc_active = sess.get("vc")
                if vc_active and vc_active.is_connected():
                    await speak_in_vc(vc_active, sw_text, sess["lock"], sess)
            return

        if "навали джаз" in content_lower or "навалить джаз" in content_lower or "джазу" in content_lower:
            target_vc = _get_author_voice_channel(message)
            if not target_vc:
                await message.reply("Так ты в войс сначала зайди, кому я джаз наваливать буду?", mention_author=False)
                return

            gid = target_vc.guild.id
            existing_session = voice_sessions.get(gid)
            already_here = (
                existing_session
                and existing_session.get("vc")
                and existing_session["vc"].is_connected()
                and existing_session["vc"].channel.id == target_vc.id
            )

            await message.reply("Ща навалю 💨", mention_author=False)
            if already_here:
                await play_jazz_in_vc(existing_session["vc"], existing_session["lock"], existing_session)
            else:
                sess = await join_voice_channel(target_vc, message.channel, silent_entry=True)
                if sess:
                    await play_jazz_in_vc(sess["vc"], sess["lock"], sess)
                    await asyncio.sleep(0.8)
                    await _cleanup_voice_session(gid)
            return

        if any(w in content_lower for w in ("зайди в войс", "заходи в войс", "залетай в войс", "иди в войс", "в войс")):
            target_vc = _get_author_voice_channel(message)
            if target_vc:
                await message.reply("Ща залечу!", mention_author=False)
                await join_voice_channel(target_vc, message.channel)
            else:
                await message.reply("Так ты сам сначала в голосовой канал зайди, куда мне залетать-то?", mention_author=False)
            return

        if any(w in content_lower for w in (
            "выйди из войса", "выходи из войса", "выйди с войса", "выходи с войса",
            "ливай с войса", "уйди из войса", "отключись от войса"
        )):
            for gid in list(voice_sessions.keys()):
                await _cleanup_voice_session(gid)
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
            ask_llm,
            message.channel.id,
            message.author.display_name,
            clean_text,
            image_urls,
            extra_hint,
        )

    reply = re.sub(r"\[SAY:\s*.*?\]", "", reply, flags=re.IGNORECASE | re.DOTALL).strip()

    if not reply:
        reply = "Ага, поняла."

    for i in range(0, len(reply), 1950):
        await message.reply(reply[i : i + 1950], mention_author=False)


if __name__ == "__main__":
    threading.Thread(target=start_web_server, daemon=True).start()
    bot.run(DISCORD_TOKEN)
