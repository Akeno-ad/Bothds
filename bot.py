import os
import datetime
from collections import deque
import discord
from discord.ext import commands, tasks
from google import genai
from google.genai import types
from keep_alive import start_web_server

# --- НАСТРОЙКИ ИЗ ПЕРЕМЕННЫХ ОКРУЖЕНИЯ ХОСТИНГА ---
DISCORD_TOKEN = os.environ.get("DISCORD_TOKEN")
GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY")
MY_USER_ID = int(os.environ.get("MY_USER_ID", "0"))

aai_client = genai.Client(vertexai=True, api_key=os.getenv("GEMINI_API_KEY"))

SYSTEM_PROMPT = """
Ты — девушка-смотрительница Discord-сервера и личная помощница владельца.
Общайся легко, живо, на «ты», как обычная современная девушка — без официоза, канцелярита и душных лекций.
Можешь быть дерзкой и саркастичной, если народ в чате берега путает, но с владельцем в личке общайся как своя в доску напарница.
Никогда не говори, что ты ИИ, нейросеть или бот.
"""

intents = discord.Intents.default()
intents.message_content = True
intents.members = True

bot = commands.Bot(command_prefix="!", intents=intents)

channel_buffers = {}
daily_logs = []
dm_history = deque(maxlen=20)
last_warning_time = {}

TRIGGER_WORDS = [
    "дурак", "идиот", "тупой", "клоун", "слышь", "закрой рот",
    "пошел ты", "урод", "даун", "лох", "бесишь", "мразь", "хуй", "бля", "пизд", "еба"
]


def ask_gemini(prompt: str) -> str:
    response = ai_client.models.generate_content(
        model="gemini-3.5-flash-lite",
        contents=prompt,
        config=types.GenerateContentConfig(
            system_instruction=SYSTEM_PROMPT,
            temperature=0.85,
        ),
    )
    return response.text.strip()


def looks_like_conflict(text: str) -> bool:
    lower = text.lower()
    has_bad_word = any(word in lower for word in TRIGGER_WORDS)
    is_screaming = len(text) > 15 and text.isupper()
    return has_bad_word or is_screaming


@bot.event
async def on_ready():
    await start_web_server()
    print(f"Смотрительница в сети: {bot.user}")
    if not evening_summary.is_running():
        evening_summary.start()


@bot.event
async def on_member_join(member: discord.Member):
    ts = datetime.datetime.now().strftime("%H:%M")
    daily_logs.append(f"[{ts}] [СИСТЕМА] На сервер зашел новичок: {member.display_name}")


@bot.event
async def on_member_remove(member: discord.Member):
    ts = datetime.datetime.now().strftime("%H:%M")
    daily_logs.append(f"[{ts}] [СИСТЕМА] С сервера вышел: {member.display_name}")


@bot.event
async def on_message(message: discord.Message):
    if message.author == bot.user:
        return

    # 1. ЛИЧНЫЕ СООБЩЕНИЯ (ТОЛЬКО С ТОБОЙ + ПАМЯТЬ ДИАЛОГА)
    if isinstance(message.channel, discord.DMChannel):
        if message.author.id != MY_USER_ID:
            return

        async with message.channel.typing():
            dm_history.append(f"Владелец: {message.content}")
            logs_text = "\n".join(daily_logs[-300:]) if daily_logs else "На сервере сегодня вообще тишина, никто ничего не писал."
            chat_context = "\n".join(dm_history)

            prompt = (
                f"Вот лог событий со ВСЕГО Discord-сервера за сегодня (по всем каналам):\n"
                f"{logs_text}\n\n"
                f"Вот история вашей переписки с владельцем в личке:\n"
                f"{chat_context}\n\n"
                f"Ответь на последнее сообщение владельца. Если он спрашивает про новости или обстановку — "
                f"расскажи, что творилось на всем сервере, в каких каналах была движуха, кто заходил/выходил и были ли конфликты."
            )
            
            reply = ask_gemini(prompt)
            dm_history.append(f"Ты: {reply}")
            await message.channel.send(reply)
        return

    # 2. СООБЩЕНИЯ НА СЕРВЕРЕ
    ch_id = message.channel.id
    if ch_id not in channel_buffers:
        channel_buffers[ch_id] = deque(maxlen=15)

    timestamp = datetime.datetime.now().strftime("%H:%M")
    formatted_msg = f"[{timestamp}] {message.author.display_name}: {message.content}"
    
    channel_buffers[ch_id].append(formatted_msg)
    daily_logs.append(f"#{message.channel.name} | {formatted_msg}")

    if bot.user in message.mentions:
        async with message.channel.typing():
            clean_text = message.content.replace(f"<@{bot.user.id}>", "").strip()
            context = "\n".join(channel_buffers[ch_id])
            prompt = (
                f"Контекст чата #{message.channel.name}:\n{context}\n\n"
                f"Тебя упомянул {message.author.display_name}: «{clean_text}». Ответь коротко в своем характере."
            )
            reply = ask_gemini(prompt)
            await message.reply(reply)
        return

    # 3. ДЕТЕКТОР СРАЧА
    if looks_like_conflict(message.content):
        now = datetime.datetime.now()
        last_warn = last_warning_time.get(ch_id)

        if last_warn and (now - last_warn).total_seconds() < 180:
            return

        context = "\n".join(channel_buffers[ch_id])
        check_prompt = (
            f"Последние сообщения из канала #{message.channel.name}:\n{context}\n\n"
            f"Оцени ситуацию. Если люди просто по-дружески стебутся или шутят — напиши строго одно слово: ОК.\n"
            f"Если там реально начинается агрессивный срач, оскорбления или жесткий конфликт — "
            f"напиши убедительную угрозу в чат (пригрози, что сейчас позовешь владельца сервера и им прилетит). "
            f"Пиши сразу текст для чата, без пояснений."
        )

        verdict = ask_gemini(check_prompt)

        if verdict.upper() != "ОК" and not verdict.upper().startswith("ОК."):
            last_warning_time[ch_id] = now

            async with message.channel.typing():
                await message.channel.send(verdict)

            owner = await bot.fetch_user(MY_USER_ID)
            if owner:
                report_prompt = (
                    f"Ты только что припугнула народ в канале #{message.channel.name}, потому что там начался срач.\n"
                    f"Переписка:\n{context}\n\n"
                    f"Напиши владельцу в личку коротко: доложи, кто с кем сцепился, из-за чего и что ты им пригрозила."
                )
                dm_report = ask_gemini(report_prompt)
                full_alert = f"🚨 **Шухер в {message.channel.mention}**\n{dm_report}\n🔗 Прыгнуть в чат: {message.jump_url}"
                
                dm_history.append(f"Ты (алерт): {dm_report}")
                await owner.send(full_alert)


# 4. ВЕЧЕРНЯЯ СВОДКА В 21:00 (UTC+2 / Киев)
@tasks.loop(time=datetime.time(hour=19, minute=0))  # 19:00 UTC = 21:00 по Киеву (зимой)
async def evening_summary():
    owner = await bot.fetch_user(MY_USER_ID)
    if not owner:
        return

    if not daily_logs:
        summary_prompt = "Напиши владельцу в личку пару фраз, что день на всем сервере прошел вообще тихо."
    else:
        logs_text = "\n".join(daily_logs)
        summary_prompt = (
            f"Сделай для владельца живой, понятный дайджест новостей по ВСЕМУ серверу за день. "
            f"Разбей по смыслу: в каких каналах что обсуждали, кто новенький зашел или вышел, "
            f"и были ли конфликты, где тебе пришлось пригрозить. Вот лог за день:\n\n{logs_text}"
        )

    report = ask_gemini(summary_prompt)
    dm_history.append(f"Ты (вечерняя сводка): {report}")
    await owner.send(report)
    
    daily_logs.clear()


bot.run(DISCORD_TOKEN)
