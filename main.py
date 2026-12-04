"""ANIFLIX entrypoint; create the event loop before importing Pyrogram."""
import asyncio
import logging
import os

# Pyrogram/Pyrofork may query the current event loop while importing modules.
# Explicitly set one first for Python 3.11+ and Render worker threads.
loop = asyncio.new_event_loop()
asyncio.set_event_loop(loop)

from aiohttp import web
from pyrogram import idle
from bot import bot, register_handlers

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger("MAIN")


async def health_check(request):
    return web.Response(text="Bot is running!")


async def start_web_server():
    app = web.Application()
    app.router.add_get("/", health_check)
    app.router.add_get("/health", health_check)
    runner = web.AppRunner(app)
    await runner.setup()
    port = int(os.environ.get("PORT", "10000"))
    site = web.TCPSite(runner, "0.0.0.0", port)
    await site.start()
    logger.info("Health server started on port %s", port)
    return runner


async def main():
    web_runner = await start_web_server() if os.environ.get("PORT") else None
    register_handlers(bot)
    started = False
    try:
        await bot.start()
        started = True
        logger.info("ANIFLIX File Store Bot is online.")
        await idle()
    finally:
        if started:
            await bot.stop()
        if web_runner:
            await web_runner.cleanup()


if __name__ == "__main__":
    try:
        loop.run_until_complete(main())
    except (KeyboardInterrupt, SystemExit):
        logger.info("Bot execution interrupted.")
    finally:
        loop.run_until_complete(loop.shutdown_asyncgens())
        loop.close()
        asyncio.set_event_loop(None)
