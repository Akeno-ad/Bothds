import json
import os
import re
import socket
import threading
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer

import discord

# 1. Переменные окружения
DISCORD_TOKEN = os.getenv("DISCORD_TOKEN")
OPENROUTER_API_KEY = os.getenv("OPENROUTER_API_KEY")
MY_USER_ID = os.getenv("MY_USER_ID")
PORT = int(os.getenv("PORT", 8100))
HOST = os.getenv("IP", "0.0.0.0")

# Характер Юми
SYSTEM_PROMPT = (
    "Тебя зовут Юми (Yumi). Ты — живая, остроумная, немного дерзкая и дружелюбная "
    "собеседница в Discord. Общайся на «ты», легко, естественно, без официоза, канцелярита "
    "и длинных лекций. Отвечай по делу и в разговорном стиле."
)

chat_history = {}
MAX_HISTORY = 12


def _call_or_model(model: str, messages: list) -> str:
    payload = json.dumps({
        "model": model,
        "messages": messages,
        "temperature": 0.85,
        "max_tokens": 800,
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

    with urllib.request.urlopen(req, timeout=25) as resp:
        data = json.loads(resp.read().decode("utf-8"))

    msg = data["choices"][0]["message"]
    raw_content = (msg.get("content") or "").strip()
    clean_content = re.sub(r"<think>.*?</think>", "", raw_content, flags=re.DOTALL).strip()
    return clean_content


def ask_openrouter(channel_id: int, user_name: str, text: str) -> str:
    history = chat_history.setdefault(channel_id, [])
    history.append({"role": "user", "content": f"{user_name}: {text}"})
    if len(history) > MAX_HISTORY:
        history[:] = history[-MAX_HISTORY:]

    messages = [{"role": "system", "content": SYSTEM_PROMPT}] + history

    models_to_try = [
        "meta-llama/llama-3.3-70b-instruct:free",
        "google/gemma-3-27b-it:free",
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
        reply_text = f"Что-то я задумалась и ничего не ответила ({last_err or 'пустой ответ'})."

    history.append({"role": "assistant", "content": reply_text})
    return reply_text


# 2. Мини-веб-сервер для Alwaysdata с поддержкой IPv6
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


# 3. Настройка Discord-бота
intents = discord.Intents.default()
intents.message_content = True

bot = discord.Client(intents=intents)


@bot.event
async def on_ready():
    print(f"Бот запущен как {bot.user} (ID: {bot.user.id})")


@bot.event
async def on_message(message: discord.Message):
    if message.author.bot:
        return

    is_dm = isinstance(message.channel, discord.DMChannel)
    is_mentioned = bot.user in message.mentions

    if not is_dm and not is_mentioned:
        return

    clean_text = message.content.replace(f"<@{bot.user.id}>", "").replace(f"<@!{bot.user.id}>", "").strip()
    if not clean_text:
        clean_text = "Привет!"

    async with message.channel.typing():
        reply = await bot.loop.run_in_executor(
            None,
            ask_openrouter,
            message.channel.id,
            message.author.display_name,
            clean_text,
        )

    for i in range(0, len(reply), 1950):
        await message.reply(reply[i : i + 1950], mention_author=False)


if __name__ == "__main__":
    threading.Thread(target=start_web_server, daemon=True).start()
    bot.run(DISCORD_TOKEN)
