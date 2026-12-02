import os
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import discord
from google import genai
from google.genai import types

# 1. Переменные окружения
DISCORD_TOKEN = os.getenv("DISCORD_TOKEN")
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY")
MY_USER_ID = os.getenv("MY_USER_ID")
PORT = int(os.getenv("PORT", 8100))

# 2. Инициализация клиента Gemini под ключи формата AQ... (через Bearer-заголовок)
ai_client = genai.Client(
    http_options=types.HttpOptions(
        headers={"Authorization": f"Bearer {GEMINI_API_KEY}"}
    )
)

# Характер Юми (можешь поправить текст под себя)
SYSTEM_PROMPT = (
    "Тебя зовут Юми (Yumi). Ты — живая, остроумная, немного дерзкая и дружелюбная "
    "собеседница в Discord. Общайся на «ты», легко, естественно, без официоза, канцелярита "
    "и длинных лекций. Отвечай по делу и в разговорном стиле."
)

# Простая память последних сообщений для каждого чата/пользователя
chat_history = {}
MAX_HISTORY = 12


def ask_gemini(channel_id: int, user_name: str, text: str) -> str:
    history = chat_history.setdefault(channel_id, [])
    history.append(f"{user_name}: {text}")
    if len(history) > MAX_HISTORY:
        history[:] = history[-MAX_HISTORY:]

    prompt = "\n".join(history)

    response = ai_client.models.generate_content(
        model="gemini-2.5-flash",
        contents=prompt,
        config=types.GenerateContentConfig(
            system_instruction=SYSTEM_PROMPT,
            temperature=0.85,
        ),
    )

    reply_text = (response.text or "Хм, мысли запутались, повтори ещё раз.").strip()
    history.append(f"Yumi: {reply_text}")
    return reply_text


# 3. Мини-веб-сервер для Alwaysdata (чтобы сайт отвечал 200 OK на порту 8100)
class KeepAliveHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-type", "text/plain; charset=utf-8")
        self.end_headers()
        self.wfile.write("Yumi is online!".encode("utf-8"))

    def log_message(self, format, *args):
        pass


def start_web_server():
    server = HTTPServer(("::", PORT), KeepAliveHandler)
    server.serve_forever()


# 4. Настройка Discord-бота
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
            ask_gemini,
            message.channel.id,
            message.author.display_name,
            clean_text,
        )

    # Discord ограничивает сообщения до 2000 символов
    for i in range(0, len(reply), 1950):
        await message.reply(reply[i : i + 1950], mention_author=False)


if __name__ == "__main__":
    threading.Thread(target=start_web_server, daemon=True).start()
    bot.run(DISCORD_TOKEN)
