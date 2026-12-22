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
import wavelink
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
OPENROUTER_API_KEYS = [
    k.strip()
    for k in (
        os.getenv("OPENROUTER_API_KEY"),
        os.getenv("OPENROUTER_API_KEY_2"),
        os.getenv("OPENROUTER_API_KEY_3"),
    )
    if k and k.strip()
]
GROQ_API_KEY = os.getenv("GROQ_API_KEY")
FISH_API_KEY = os.getenv("FISH_API_KEY")
MY_USER_ID = os.getenv("MY_USER_ID")
MAIN_CHANNEL_ID = os.getenv("MAIN_CHANNEL_ID")
PORT = int(os.getenv("PORT", 8100))
HOST = os.getenv("IP", "0.0.0.0")

LAVALINK_URI = os.getenv("LAVALINK_URI", "https://freelavalinkvinster.in:443")
LAVALINK_PASSWORD = os.getenv("LAVALINK_PASSWORD", "youshallnotpass")

FALLBACK_LAVALINK_NODES = (
    ("https://freelavalinkvinster.in:443", "youshallnotpass"),
    ("https://lavalinkv4.serenetia.com:443", "https://seretia.link/discord"),
    ("https://lavalink-v4.triniumhost.com:443", "free"),
)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
MEMORY_FILE = os.path.join(BASE_DIR, "memory.json")

FFMPEG_BIN = os.path.expanduser("~/.local/bin/ffmpeg")
if not os.path.exists(FFMPEG_BIN):
    FFMPEG_BIN = "ffmpeg"

VOICE_TRIGGER_WORDS = ("юми", "юмы", "юме", "юму", "юля", "юни", "юмей", "yumi")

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
    "Пиши этот тег только для реально стоящих фактов, не на каждое сообщение. "
    "НЕ пиши тег [SAY: ...] в обычной переписке и НИКОГДА не отправляй сообщения в общий чат без явной просьбы."
)

chat_history = {}
MAX_HISTORY = 14
server_feed = deque(maxlen=35)

last_server_msg_time = time.time()
last_spontaneous_reply_time = 0.0
last_quiet_poke_at = None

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


def _deduplicate_sentences(text: str) -> str:
    parts = re.split(r"(?<=[.!?…])\s+", text.strip())
    out = []
    for p in parts:
        p_clean = p.strip()
        if not p_clean:
            continue
        if out and out[-1].lower() == p_clean.lower():
            continue
        out.append(p_clean)
    return " ".join(out).strip()


def _call_chat_api(
    url: str,
    api_key: str,
    model: str,
    messages: list,
    extra_headers: dict = None,
    max_tokens: int = 1000,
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
    return _deduplicate_sentences(cleaned)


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

    if prefer_fast_groq and GROQ_API_KEY and not image_urls:
        try:
            reply_text = _call_chat_api(
                "https://api.groq.com/openai/v1/chat/completions",
                GROQ_API_KEY,
                "llama-3.1-8b-instant",
                messages,
                max_tokens=150,
            )
        except Exception as e:
            last_err = e
            print(f"[LLM Groq err] {e}")

    if not reply_text and OPENROUTER_API_KEYS:
        or_headers = {
            "HTTP-Referer": "https://akeno.alwaysdata.net",
            "X-Title": "Yumi Discord Bot",
        }
        models_to_try = (
            "google/gemma-4-31b-it:free",
            "google/gemma-4-26b-a4b-it:free",
            "nvidia/nemotron-3-ultra-550b-a55b:free",
            "z-ai/glm-5.3:free",
            "openrouter/free",
        )
        for model_name in models_to_try:
            for idx, key in enumerate(OPENROUTER_API_KEYS, start=1):
                try:
                    reply_text = _call_chat_api(
                        "https://openrouter.ai/api/v1/chat/completions",
                        key,
                        model_name,
                        messages,
                        or_headers,
                        max_tokens=1000,
                    )
                    if reply_text:
                        break
                    print(f"[LLM empty] model={model_name} key=#{idx}")
                except Exception as e:
                    last_err = e
                    err_str = str(e)
                    print(f"[LLM err] model={model_name} key=#{idx}: {e}")
                    if "HTTP 404" in err_str or "rate-limited upstream" in err_str:
                        break
            if reply_text:
                break
    elif not reply_text and not OPENROUTER_API_KEYS and not last_err:
        last_err = "не задан OPENROUTER_API_KEY"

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

            if not vc.is_connected():
                return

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

            if not vc.is_connected():
                return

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


# --- РАБОЧИЙ МУЗЫКАЛЬНЫЙ МОДУЛЬ (WAVELINK / LAVALINK v4 + SPOTIFY EMBED + БЕСКОНЕЧНЫЙ РАНДОМ) ---
lavalink_ready = False
lavalink_init_lock = asyncio.Lock()

music_random_mode = {}
music_channels = {}

SPOTIFY_RE = re.compile(
    r"https?://open\.spotify\.com/(?:intl-[a-z-]+/)?(track|album|playlist)/([A-Za-z0-9]+)"
)
SOUNDCLOUD_URL_RE = re.compile(r"https?://(?:on\.)?soundcloud\.com/\S+")
NEXT_DATA_RE = re.compile(
    r'<script id="__NEXT_DATA__" type="application/json">(.*?)</script>', re.S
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


async def parse_spotify_tracks(url: str) -> list:
    match = SPOTIFY_RE.search(url or "")
    if not match:
        return []
    kind, item_id = match.groups()

    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
        "Accept-Language": "en-US,en;q=0.9",
    }
    embed_url = f"https://open.spotify.com/embed/{kind}/{item_id}"
    titles = []

    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(embed_url, headers=headers, timeout=aiohttp.ClientTimeout(total=12)) as resp:
                html = await resp.text() if resp.status == 200 else ""

            m = NEXT_DATA_RE.search(html) if html else None
            if m:
                raw = json.loads(m.group(1))
                entity = (
                    raw.get("props", {})
                    .get("pageProps", {})
                    .get("state", {})
                    .get("data", {})
                    .get("entity", {})
                )
                if kind == "track":
                    name = (entity.get("name") or "").strip()
                    artists = ", ".join(
                        a.get("name", "") for a in (entity.get("artists") or []) if a.get("name")
                    )
                    full = f"{artists} - {name}".strip(" -")
                    if full:
                        titles.append(full)
                else:
                    for item in (entity.get("trackList") or []):
                        title = (item.get("title") or "").strip()
                        artist = (item.get("subtitle") or "").strip()
                        full = f"{artist} - {title}".strip(" -")
                        if full:
                            titles.append(full)
    except Exception as e:
        print(f"[Spotify parse err] {e}")

    seen = set()
    uniq = []
    for t in titles:
        k = t.lower()
        if k not in seen:
            seen.add(k)
            uniq.append(t)
    return uniq[:50]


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


async def fetch_random_deezer_track(genre: str = None) -> dict:
    if genre and genre in RANDOM_GENRE_SEEDS:
        seed = random.choice(RANDOM_GENRE_SEEDS[genre])
        src_label = f"Deezer ({genre})"
    else:
        seed = random.choice(RANDOM_SEEDS)
        src_label = "Deezer Random"
    offset = random.randint(0, 60)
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
            and 90 <= int(it.get("duration") or 0) <= 480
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
            "source": src_label,
        }
    except Exception as e:
        print(f"[Random track err] {e}")
        return {}


intents = discord.Intents.default()
intents.message_content = True
intents.members = True
intents.voice_states = True

bot = discord.Client(intents=intents)
voice_sessions = {}


async def _has_connected_lavalink_node() -> bool:
    nodes = getattr(wavelink.Pool, "nodes", None) or {}
    return any(
        getattr(node, "status", None) == wavelink.NodeStatus.CONNECTED
        for node in nodes.values()
    )


async def wait_for_lavalink_node(timeout: float = 12.0) -> bool:
    global lavalink_ready
    if await _has_connected_lavalink_node():
        lavalink_ready = True
        return True

    await init_lavalink()
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if await _has_connected_lavalink_node():
            lavalink_ready = True
            return True
        await asyncio.sleep(0.25)
    return False


async def init_lavalink() -> bool:
    global lavalink_ready
    async with lavalink_init_lock:
        if await _has_connected_lavalink_node():
            lavalink_ready = True
            return True

        candidates = []
        if LAVALINK_URI and LAVALINK_PASSWORD:
            candidates.append((LAVALINK_URI.strip(), LAVALINK_PASSWORD.strip()))
        for uri, pwd in FALLBACK_LAVALINK_NODES:
            pair = (uri.strip(), pwd.strip())
            if pair not in candidates:
                candidates.append(pair)

        nodes = [wavelink.Node(uri=uri, password=pwd) for uri, pwd in candidates]
        try:
            await wavelink.Pool.connect(nodes=nodes, client=bot)
            lavalink_ready = await _has_connected_lavalink_node()
            print(f"[Lavalink] пул инициализирован ({len(nodes)} нод, connected={lavalink_ready})")
            return True
        except Exception as e:
            lavalink_ready = False
            print(f"[Lavalink] ошибка подключения: {e}")
            return False


def _get_wavelink_player(guild_id: int):
    guild = bot.get_guild(guild_id)
    vc = guild.voice_client if guild else None
    if isinstance(vc, wavelink.Player) and vc.connected:
        return vc
    return None


async def _cleanup_voice_session(guild_id: int):
    music_random_mode.pop(guild_id, None)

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
        await asyncio.sleep(0.25)


async def get_music_player(target_vc: discord.VoiceChannel) -> wavelink.Player:
    gid = target_vc.guild.id
    if gid in voice_sessions:
        await _cleanup_voice_session(gid)

    vc = target_vc.guild.voice_client
    if isinstance(vc, wavelink.Player) and vc.connected:
        if vc.channel and vc.channel.id != target_vc.id:
            await vc.move_to(target_vc)
        return vc

    if vc is not None:
        try:
            await vc.disconnect(force=True)
        except Exception:
            pass
        await asyncio.sleep(0.3)

    player: wavelink.Player = await target_vc.connect(
        cls=wavelink.Player,
        self_deaf=True,
        timeout=15.0,
        reconnect=True,
    )
    player.autoplay = wavelink.AutoPlayMode.disabled
    return player


async def _search_lavalink_tracks(query: str):
    q = (query or "").strip()
    if not q:
        return None

    if re.match(r"^https?://", q):
        try:
            tracks = await wavelink.Playable.search(q)
            if tracks:
                return tracks
        except Exception as e:
            print(f"[Lavalink url err] q={q}: {e}")
        return None

    candidates = [
        f"scsearch:{q}",
        f"dzsearch:{q}",
        f"spsearch:{q}",
        f"ytsearch:{q}",
    ]
    for q_try in candidates:
        try:
            tracks = await wavelink.Playable.search(q_try)
            if tracks:
                return tracks
        except Exception as e:
            print(f"[Lavalink search err] q={q_try}: {e}")
    return None


async def _start_wavelink_track(
    player: wavelink.Player,
    track: wavelink.Playable,
    text_channel=None,
    prefix: str = "Врубаю",
):
    try:
        if player.paused:
            await player.pause(False)
        if getattr(player, "volume", 100) != 100:
            await player.set_volume(100)
        await player.play(track, volume=100)
        if text_channel:
            await text_channel.send(f"{prefix}: **{track.title}**")
    except Exception as e:
        print(f"[Lavalink play err] track={getattr(track, 'title', track)}: {e}")
        if text_channel:
            try:
                await text_channel.send(f"Не смогла запустить **{getattr(track, 'title', 'трек')}**: `{e}`")
            except Exception:
                pass


async def play_with_lavalink(
    target_vc: discord.VoiceChannel,
    query: str,
    text_channel: discord.abc.Messageable,
    announce_added: bool = True,
):
    gid = target_vc.guild.id
    music_channels[gid] = text_channel

    if not await wait_for_lavalink_node(timeout=12.0):
        await text_channel.send("Музыкальный сервер (Lavalink) ещё не до конца поднялся, попробуй через пару секунд.")
        return

    try:
        player = await get_music_player(target_vc)
    except Exception as e:
        await _cleanup_voice_session(gid)
        print(f"[Lavalink connect timeout] guild={gid} vc={target_vc.id}: {e}")
        await text_channel.send(f"Не смогла зацепиться за войс **{target_vc.name}** (таймаут шлюза Discord). Попробуй ещё раз.")
        return

    tracks = await _search_lavalink_tracks(query)
    if not tracks:
        await text_channel.send(f"Не нашла трек по запросу: **{query}**")
        return

    if isinstance(tracks, wavelink.Playlist):
        added = await player.queue.put_wait(tracks)
        if announce_added:
            await text_channel.send(f"Закинула плейлист **{tracks.name}** ({added} трек(ов)).")
    else:
        track = tracks[0]
        await player.queue.put_wait(track)
        if announce_added:
            await text_channel.send(f"Добавила в очередь: **{track.title}**")

    if not player.playing and not player.queue.is_empty:
        next_track = player.queue.get()
        await _start_wavelink_track(player, next_track, text_channel, prefix="Врубаю")


@bot.event
async def on_wavelink_node_ready(payload: wavelink.NodeReadyEventPayload):
    global lavalink_ready
    lavalink_ready = True
    print(f"[Lavalink] node ready: {payload.node.identifier} (session={payload.session_id})")


@bot.event
async def on_wavelink_track_start(payload: wavelink.TrackStartEventPayload):
    p = payload.player
    guild_id = p.guild.id if p and p.guild else "?"
    print(f"[Lavalink start] guild={guild_id} track={payload.track.title} uri={payload.track.uri}")


@bot.event
async def on_wavelink_track_exception(payload: wavelink.TrackExceptionEventPayload):
    p = payload.player
    guild_id = p.guild.id if p and p.guild else "?"
    print(f"[Lavalink exception] guild={guild_id} track={payload.track.title} err={payload.exception}")
    if p and p.connected:
        text_channel = music_channels.get(p.guild.id) if p.guild else None
        if not p.queue.is_empty:
            next_track = p.queue.get()
            await _start_wavelink_track(p, next_track, text_channel, prefix="Скипнула битый, врубаю")
        else:
            try:
                await p.stop()
            except Exception:
                pass


@bot.event
async def on_wavelink_track_stuck(payload: wavelink.TrackStuckEventPayload):
    p = payload.player
    guild_id = p.guild.id if p and p.guild else "?"
    print(f"[Lavalink stuck] guild={guild_id} track={payload.track.title} threshold={payload.threshold}")


@bot.event
async def on_wavelink_track_end(payload: wavelink.TrackEndEventPayload):
    player = payload.player
    if not player or not player.guild:
        return
    gid = player.guild.id
    text_channel = music_channels.get(gid)

    if not player.connected:
        return

    if not player.queue.is_empty:
        next_track = player.queue.get()
        await _start_wavelink_track(player, next_track, text_channel, prefix="Врубаю")
        return

    rnd_mode = music_random_mode.get(gid)
    if rnd_mode:
        genre = rnd_mode if isinstance(rnd_mode, str) else None
        rnd_track = await fetch_random_deezer_track(genre)
        q = (rnd_track or {}).get("search_text")
        if q:
            tracks = await _search_lavalink_tracks(q)
            if tracks:
                pick = tracks[0] if not isinstance(tracks, wavelink.Playlist) else tracks.tracks[0]
                src_label = rnd_track.get("source") or "Рандом"
                await _start_wavelink_track(player, pick, text_channel, prefix=f"Врубаю ({src_label})")
                return
        music_random_mode[gid] = False


def _decrypt_rtp_payload(conn, raw_packet: bytes):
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


def _is_music_playing_for_guild(guild_id: int) -> bool:
    player = _get_wavelink_player(guild_id)
    return bool(
        music_random_mode.get(guild_id)
        or (player and (player.playing or not player.queue.is_empty))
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
    if (
        existing_vc
        and not isinstance(existing_vc, wavelink.Player)
        and existing_vc.is_connected()
        and existing_vc.channel
        and existing_vc.channel.id == channel.id
    ):
        try:
            await existing_vc.edit(deafen=music_mode, mute=False)
        except Exception:
            pass
        if existing and existing.get("vc") is existing_vc:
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


async def evening_quiet_watcher():
    global last_quiet_poke_at
    await bot.wait_until_ready()
    kyiv_tz = timezone(timedelta(hours=2))

    while not bot.is_closed():
        await asyncio.sleep(1200)
        now_local = datetime.now(kyiv_tz)
        enough_days_passed = (
            last_quiet_poke_at is None
            or (now_local - last_quiet_poke_at) >= timedelta(days=2)
        )

        if 18 <= now_local.hour <= 23 and enough_days_passed:
            idle_seconds = time.time() - last_server_msg_time
            if idle_seconds >= 7200:
                channel = _find_main_channel()
                if channel is not None:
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
                            last_quiet_poke_at = now_local
                    except Exception:
                        pass


@bot.event
async def on_ready():
    print(
        f"Бот запущен как {bot.user} (ID: {bot.user.id}) | "
        f"opus={discord.opus.is_loaded()} | davey={davey is not None} | "
        f"wavelink={wavelink.__version__} | or_keys={len(OPENROUTER_API_KEYS)}"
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

    bot.loop.create_task(init_lavalink())
    bot.loop.create_task(evening_quiet_watcher())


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
    has_music_link = bool(SPOTIFY_RE.search(message.content or "") or SOUNDCLOUD_URL_RE.search(message.content or ""))

    if is_dm or is_mentioned or "юми" in content_lower or has_music_link:
        if any(w in content_lower for w in ("скип", "дальше", "следующ")):
            target_vc = _get_author_voice_channel(message)
            gid = target_vc.guild.id if target_vc else (message.guild.id if message.guild else None)
            player = _get_wavelink_player(gid) if gid else None
            if player and player.playing:
                await player.skip(force=True)
                await message.reply("Скипнула.", mention_author=False)
                return
            sess = voice_sessions.get(gid) if gid else None
            vc_obj = sess.get("vc") if sess else None
            if vc_obj and vc_obj.is_connected() and vc_obj.is_playing():
                vc_obj.stop()
                await message.reply("Скипнула.", mention_author=False)
            else:
                await message.reply("Сейчас ничего и не играет.", mention_author=False)
            return

        if any(w in content_lower for w in ("очередь", "плейлист", "что играет")) and not has_music_link:
            target_vc = _get_author_voice_channel(message)
            gid = target_vc.guild.id if target_vc else (message.guild.id if message.guild else None)
            player = _get_wavelink_player(gid) if gid else None
            cur = player.current if player else None
            q = list(player.queue) if player else []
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
                    lines.append(f"Сейчас: **{cur.title}**")
                for idx, item in enumerate(q[:10], start=1):
                    lines.append(f"{idx}. {item.title}")
                if len(q) > 10:
                    lines.append(f"...и ещё {len(q) - 10} треков")
                await message.reply("\n".join(lines), mention_author=False)
            return

        if any(w in content_lower for w in ("стоп музыку", "выруби музыку", "останови музыку", "очисти очередь")):
            target_vc = _get_author_voice_channel(message)
            gid = target_vc.guild.id if target_vc else (message.guild.id if message.guild else None)
            if gid:
                music_random_mode[gid] = False
                player = _get_wavelink_player(gid)
                if player:
                    player.queue.clear()
                    await player.stop()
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
            genre = _parse_random_genre(content_lower)
            music_random_mode[gid] = genre if genre else True

            if genre:
                first_track = await fetch_random_deezer_track(genre)
                query = (first_track or {}).get("search_text") or genre
                await message.reply(
                    f"Врубаю бесконечный рандом — жанр: **{genre}**. Пиши «стоп музыку», когда надоест.",
                    mention_author=False,
                )
            else:
                first_track = await fetch_random_deezer_track(None)
                query = (first_track or {}).get("search_text") or random.choice(RANDOM_SEEDS)
                await message.reply("Врубаю бесконечный рандом — буду крутить, пока не напишешь «стоп музыку».", mention_author=False)

            await play_with_lavalink(target_vc, query, message.channel, announce_added=False)
            return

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

            if "open.spotify.com" in music_query:
                sp_titles = await parse_spotify_tracks(music_query)
                if not sp_titles:
                    await message.reply(
                        "Не смогла вытащить треки из этого плейлиста Spotify (проверь, что он открытый).",
                        mention_author=False,
                    )
                    return

                await message.reply(
                    f"Вытащила **{len(sp_titles)}** трек(ов) из спотика, врубаю первый и подкидываю остальные.",
                    mention_author=False,
                )
                await play_with_lavalink(target_vc, sp_titles[0], message.channel, announce_added=False)

                async def _fill_spotify_queue(rest: list):
                    if not await wait_for_lavalink_node(timeout=10.0):
                        return
                    for q_item in rest:
                        if not music_random_mode.get(target_vc.guild.id) and not _get_wavelink_player(target_vc.guild.id):
                            return
                        player = _get_wavelink_player(target_vc.guild.id)
                        if not player:
                            return
                        try:
                            found = await _search_lavalink_tracks(q_item)
                            if found:
                                tr = found[0] if not isinstance(found, wavelink.Playlist) else found.tracks[0]
                                await player.queue.put_wait(tr)
                        except Exception as e:
                            print(f"[Spotify queue err] {q_item}: {e}")
                        await asyncio.sleep(0.15)

                if len(sp_titles) > 1:
                    bot.loop.create_task(_fill_spotify_queue(sp_titles[1:]))
                return

            if not re.match(r"^https?://", music_query):
                pretty_name, _ = await _lookup_deezer_metadata(music_query)
                music_query = _normalize_query(pretty_name)

            await play_with_lavalink(target_vc, music_query, message.channel, announce_added=True)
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
            for guild in bot.guilds:
                player = _get_wavelink_player(guild.id)
                if player:
                    music_random_mode[guild.id] = False
                    player.queue.clear()
                    try:
                        await player.disconnect()
                    except Exception:
                        pass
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
