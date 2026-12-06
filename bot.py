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

# Логируем DAVE/MLS пакеты голосового шлюза и завершаем переход при tid == 0
_orig_recv_msg = _dgw.DiscordVoiceWebSocket.received_message
_orig_recv_bin = _dgw.DiscordVoiceWebSocket.received_binary_message


async def _debug_recv_msg(self, msg):
    op = msg.get("op")
    if op in (21, 22, 23, 24) or op == getattr(self, "SESSION_DESCRIPTION", -1):
        print(f"[Voice WS JSON] op={op} d={msg.get('d')}")
    return await _orig_recv_msg(self, msg)


async def _debug_recv_bin(self, msg: bytes):
    op = msg[2] if len(msg) > 2 else -1
    state = getattr(self, "_connection", None)
    ds = getattr(state, "dave_session", None)
    print(f"[Voice WS BIN] len={len(msg)} op={op} ds={ds is not None}")

    if ds is not None and davey is not None:
        if op == self.MLS_PROPOSALS and len(msg) > 4:
            try:
                optype = msg[3]
                res = ds.process_proposals(
                    davey.ProposalsOperationType.append if optype == 0 else davey.ProposalsOperationType.revoke,
                    msg[4:],
                )
                print(f"[DAVE proposals OK] res_type={type(res).__name__}")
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
                ds.process_commit(msg[5:])
                if tid == 0:
                    try:
                        ds.execute_transition(0)
                    except Exception as ex0:
                        print(f"[DAVE exec0 note] {ex0}")
                print(f"[DAVE process_commit OK] tid={tid} ready={ds.ready} can_enc={ds.can_encrypt}")
                if tid != 0:
                    state.dave_pending_transitions[tid] = state.dave_protocol_version
                    await self.send_transition_ready(tid)
                return
            except Exception as e:
                print(f"[DAVE process_commit ERR] tid={tid} len={len(msg[5:])} err={e}")
                await state._recover_from_invalid_commit(tid)
                return

        elif op == self.MLS_WELCOME and len(msg) > 5:
            tid = struct.unpack_from(">H", msg, 3)[0]
            try:
                ds.process_welcome(msg[5:])
                if tid == 0:
                    try:
                        ds.execute_transition(0)
                    except Exception as ex0:
                        print(f"[DAVE welcome exec0 note] {ex0}")
                print(f"[DAVE process_welcome OK] tid={tid} ready={ds.ready} can_enc={ds.can_encrypt}")
                if tid != 0:
                    state.dave_pending_transitions[tid] = state.dave_protocol_version
                    await self.send_transition_ready(tid)
                return
            except Exception as e:
                print(f"[DAVE process_welcome ERR] tid={tid} len={len(msg[5:])} err={e}")
                await state._recover_from_invalid_commit(tid)
                return

    return await _orig_recv_bin(self, msg)


_dgw.DiscordVoiceWebSocket.received_message = _debug_recv_msg
_dgw.DiscordVoiceWebSocket.received_binary_message = _debug_recv_bin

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

VOICE_TRIGGER_WORDS = ("юми", "юмы", "юме", "юму", "юля", "юни", "yumi")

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


def _call_chat_api(url: str, api_key: str, model: str, messages: list, extra_headers: dict = None) -> str:
    payload = json.dumps({
        "model": model,
        "messages": messages,
        "temperature": 0.9,
        "frequency_penalty": 0.4,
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


def ask_llm(channel_id: int, user_name: str, text: str, image_urls: list = None, extra_instruction: str = "") -> str:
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

    if OPENROUTER_API_KEY:
        or_headers = {
            "HTTP-Referer": "https://akeno.alwaysdata.net",
            "X-Title": "Yumi Discord Bot",
        }
        for _ in range(2):
            try:
                reply_text = _call_chat_api(
                    "https://openrouter.ai/api/v1/chat/completions",
                    OPENROUTER_API_KEY,
                    "openrouter/free",
                    messages,
                    or_headers,
                )
                if reply_text:
                    break
            except Exception as e:
                last_err = e
    else:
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
    if not GROQ_API_KEY or len(pcm_bytes) < 38400:
        return ""

    sample_count = len(pcm_bytes) // 2
    if sample_count == 0:
        return ""
    shorts = struct.unpack(f"<{sample_count}h", pcm_bytes[: sample_count * 2])
    rms = (sum(s * s for s in shorts[::8]) / max(1, len(shorts[::8]))) ** 0.5
    if rms < 650:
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
        with urllib.request.urlopen(req, timeout=15) as resp:
            res = json.loads(resp.read().decode("utf-8"))
        text = (res.get("text") or "").strip()
        junk = ("субтитры", "продолжение следует", "редактор субтитров", "спасибо за просмотр", "подпишись")
        if any(j in text.lower() for j in junk):
            return ""
        return text
    except urllib.error.HTTPError as e:
        err_body = e.read().decode("utf-8", errors="ignore")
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
            await bot.loop.run_in_executor(None, _generate_gtts_file, clean, tmp_mp3)
            file_size = os.path.getsize(tmp_mp3) if os.path.exists(tmp_mp3) else 0
            print(f"[TTS ready] bytes={file_size} text={clean}")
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


async def play_jazz_in_vc(vc: discord.VoiceClient, voice_lock: asyncio.Lock):
    if vc is None or not vc.is_connected():
        return

    async with voice_lock:
        if not vc.is_connected():
            return
        tmp_wav = os.path.join(tempfile.gettempdir(), f"yumi_jazz_{uuid.uuid4().hex}.wav")
        try:
            await bot.loop.run_in_executor(None, _generate_jazz_wav, tmp_wav)
            print(f"[Jazz ready] bytes={os.path.getsize(tmp_wav)}")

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
    # Отбрасываем RTCP-пакеты (200..204)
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
        if has_ext and len(plaintext) >= 4:
            ext_words = struct.unpack(">H", plaintext[2:4])[0]
            ext_bytes = 4 + ext_words * 4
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
    ssrc_user_cache = {}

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

            user_id = ssrc_user_cache.get(ssrc)
            if user_id is None:
                if hasattr(conn, "_get_user_id_from_ssrc"):
                    user_id = conn._get_user_id_from_ssrc(ssrc)
                if user_id is None:
                    ws = getattr(conn, "ws", None)
                    for obj in (conn, ws):
                        for attr in ("_ssrc_to_id", "ssrc_map", "_ssrc_map"):
                            mp = getattr(obj, attr, None)
                            if isinstance(mp, dict) and ssrc in mp:
                                user_id = mp[ssrc]
                                break
                if user_id is None and vc.channel:
                    humans = [m.id for m in vc.channel.members if not m.bot]
                    if len(humans) == 1:
                        user_id = humans[0]
                if user_id is not None:
                    ssrc_user_cache[ssrc] = int(user_id)

            # DAVE E2EE расшифровка кадра
            dave_sess = getattr(conn, "dave_session", None)
            if dave_sess is not None and davey is not None and user_id is not None:
                try:
                    dec_dave = dave_sess.decrypt(int(user_id), davey.MediaType.audio, bytes(opus_payload))
                    if dec_dave:
                        opus_payload = dec_dave
                except Exception as e:
                    if not session.get("_logged_dave_err"):
                        session["_logged_dave_err"] = True
                        print(
                            f"[DAVE decrypt err] uid={user_id} ready={dave_sess.ready} "
                            f"epoch={dave_sess.epoch} users={dave_sess.get_user_ids()} err={e}"
                        )

            if len(opus_payload) <= 3:
                return

            decoder = decoders.get(ssrc)
            if decoder is None:
                decoder = discord.opus.Decoder()
                decoders[ssrc] = decoder

            pcm = decoder.decode(bytes(opus_payload), fec=False)
            if not pcm:
                return

            speaker_key = int(user_id) if user_id is not None else int(ssrc)
            if speaker_key not in session["names"] and vc.channel:
                member = vc.channel.guild.get_member(speaker_key) if user_id else None
                session["names"][speaker_key] = member.display_name if member else "Участник"

            buf = session["buffers"].setdefault(speaker_key, bytearray())
            buf.extend(pcm)
            session["last_spoke"][speaker_key] = time.time()

            if len(buf) > 48000 * 4 * 12:
                del buf[: 48000 * 4 * 2]
        except Exception:
            pass

    return _on_udp_packet


def _has_voice_trigger(text: str) -> bool:
    low = text.lower()
    return any(re.search(rf"\b{re.escape(w)}\b", low) for w in VOICE_TRIGGER_WORDS)


async def voice_session_loop(guild_id: int):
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

        humans = [m for m in vc.channel.members if not m.bot]
        if humans:
            session["empty_since"] = None
        else:
            if session.get("empty_since") is None:
                session["empty_since"] = time.time()
            elif time.time() - session["empty_since"] > 120:
                await _cleanup_voice_session(guild_id)
                break

        if vc.is_playing() or session.get("processing"):
            continue

        now = time.time()
        ready_uids = []
        for uid, ts in list(session["last_spoke"].items()):
            buf = session["buffers"].get(uid)
            if buf and len(buf) > 38400 and (now - ts) >= 1.1:
                ready_uids.append(uid)

        if not ready_uids:
            continue

        session["processing"] = True
        try:
            triggered_utterances = []
            leave_requested = False
            jazz_requested = False

            for uid in ready_uids:
                raw_pcm = bytes(session["buffers"].pop(uid, b""))
                session["last_spoke"].pop(uid, None)
                user_name = session["names"].get(uid, "Участник")

                heard_text = await bot.loop.run_in_executor(None, transcribe_pcm_groq, raw_pcm)
                if heard_text and len(heard_text.strip()) >= 2:
                    clean_heard = heard_text.strip()
                    print(f"[Voice heard] {user_name}: {clean_heard}")
                    server_feed.append(f"[Войс #{vc.channel.name}] {user_name}: {clean_heard}")

                    if _has_voice_trigger(clean_heard):
                        low_h = clean_heard.lower()
                        if any(w in low_h for w in ("выйди из войса", "выйди с войса", "ливай с войса", "отключись")):
                            leave_requested = True
                        elif "навали джаз" in low_h or "джазу" in low_h:
                            jazz_requested = True
                        else:
                            triggered_utterances.append((user_name, clean_heard))

            if leave_requested:
                await speak_in_vc(vc, "Ладно, бывайте.", session["lock"])
                await _cleanup_voice_session(guild_id)
                break

            if jazz_requested:
                await play_jazz_in_vc(vc, session["lock"])
                continue

            if triggered_utterances:
                combined = "\n".join(f"{name}: {txt}" for name, txt in triggered_utterances)
                main_speaker = triggered_utterances[-1][0]
                main_text = triggered_utterances[-1][1] if len(triggered_utterances) == 1 else combined

                reply = await bot.loop.run_in_executor(
                    None,
                    ask_llm,
                    vc.channel.id,
                    main_speaker,
                    main_text,
                    None,
                    "Сейчас вы общаетесь в ГОЛОСОВОМ канале Discord вживую и тебя позвали по имени! Ответь максимально коротко (1–2 разговорные фразы, без эмодзи и скобок), чтобы это естественно звучало вслух.",
                )
                reply = re.sub(r"\[SAY:\s*.*?\]", "", reply, flags=re.IGNORECASE | re.DOTALL).strip()
                if reply:
                    print(f"[Voice reply] Yumi: {reply}")
                    server_feed.append(f"[Войс #{vc.channel.name}] Yumi: {reply}")
                    await speak_in_vc(vc, reply, session["lock"])
        except Exception as e:
            print(f"[Voice loop error] {e}")
        finally:
            session["processing"] = False


async def _cleanup_voice_session(guild_id: int):
    old = voice_sessions.pop(guild_id, None)
    if not old:
        return
    vc = old.get("vc")
    cb = old.get("callback")
    if vc:
        conn = getattr(vc, "_connection", None)
        reader = getattr(conn, "_socket_reader", None) if conn else None
        if reader and cb:
            try:
                reader.unregister(cb)
            except Exception:
                pass
        if vc.is_connected():
            try:
                await vc.disconnect(force=True)
            except Exception:
                pass


async def _ensure_dave_ready(conn):
    """Принудительно завершает зависший DAVE transition, если Discord не прислал EXECUTE_TRANSITION."""
    if conn is None:
        return
    ds = getattr(conn, "dave_session", None)
    if ds is None:
        return

    for _ in range(12):
        if getattr(ds, "ready", False) and getattr(conn, "can_encrypt", False):
            return
        await asyncio.sleep(0.15)

    pending = getattr(conn, "dave_pending_transitions", None)
    if isinstance(pending, dict) and pending:
        for tid in list(pending.keys()):
            try:
                if hasattr(conn, "_execute_transition"):
                    await conn._execute_transition(tid)
                elif hasattr(ds, "execute_transition"):
                    ds.execute_transition(tid)
            except Exception as e:
                print(f"[DAVE force transition err] tid={tid} err={e}")


async def join_voice_channel(channel: discord.VoiceChannel, text_channel: discord.abc.Messageable, silent_entry: bool = False):
    guild_id = channel.guild.id

    if not silent_entry and not GROQ_API_KEY:
        await text_channel.send("Добавь `GROQ_API_KEY` в переменные на Alwaysdata, чтобы я могла слышать микрофоны в войсе!")
        return None

    await _cleanup_voice_session(guild_id)

    try:
        vc = await channel.connect(self_deaf=False)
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
    }
    voice_sessions[guild_id] = session

    conn = getattr(vc, "_connection", None)
    await _ensure_dave_ready(conn)

    ds = getattr(conn, "dave_session", None)
    print(
        f"[DAVE status] ds={ds is not None} can_encrypt={getattr(conn, 'can_encrypt', None)} "
        f"ready={getattr(ds, 'ready', None)} epoch={getattr(ds, 'epoch', None)} "
        f"pending={getattr(conn, 'dave_pending_transitions', None)} "
        f"users={ds.get_user_ids() if ds else None}"
    )

    if not silent_entry:
        reader = getattr(conn, "_socket_reader", None) if conn else None
        if reader is not None:
            cb = _make_socket_callback(session)
            session["callback"] = cb
            reader.register(cb)

    bot.loop.create_task(voice_session_loop(guild_id))
    await asyncio.sleep(0.5)
    if not silent_entry:
        await speak_in_vc(vc, "Йоу, я залетела. Если чё — зови по имени.", session["lock"])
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
        f"opus={discord.opus.is_loaded()} | davey={davey is not None}"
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
    global last_server_msg_time, last_spontaneous_reply_time

    if message.author.bot:
        return

    is_dm = isinstance(message.channel, discord.DMChannel)
    is_mentioned = bot.user in message.mentions
    content_lower = (message.content or "").lower()

    if is_dm or is_mentioned or "юми" in content_lower:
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
                await play_jazz_in_vc(existing_session["vc"], existing_session["lock"])
            else:
                sess = await join_voice_channel(target_vc, message.channel, silent_entry=True)
                if sess:
                    await play_jazz_in_vc(sess["vc"], sess["lock"])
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
