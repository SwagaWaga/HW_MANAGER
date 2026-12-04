import asyncio
import os
import sys
import logging
import uvicorn
from contextlib import asynccontextmanager
from server import app, on_startup_tasks, on_shutdown_tasks
from bot import (
    dp, bot,
    send_scheduled_reminder,
    send_evening_reminder,
    send_weekly_reminder,
    check_and_send_minutely_reminders,
    sync_menu_button,
    sync_bot_profile,
    TARGET_TZ
)
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from db import init_db

# Flush stdout/stderr immediately for real-time Render and container logs
try:
    sys.stdout.reconfigure(line_buffering=True)
    sys.stderr.reconfigure(line_buffering=True)
except Exception:
    pass

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("hw_runner")

scheduler = AsyncIOScheduler(timezone=TARGET_TZ)

async def render_keep_alive_task():
    """
    Self-pinger to prevent free hosting (such as Render.com) from spinning down
    after 15 minutes of inactivity. Non-blocking async pings every 4 minutes.
    """
    await asyncio.sleep(10)
    render_hostname = os.getenv("RENDER_EXTERNAL_HOSTNAME")
    render_url = (
        os.getenv("WEBAPP_URL")
        or os.getenv("WEB_APP_URL")
        or os.getenv("RENDER_EXTERNAL_URL")
        or (f"https://{render_hostname}" if render_hostname else None)
    )
    if not render_url or "localhost" in render_url or "127.0.0.1" in render_url:
        logger.info(f"ℹ️ Keep-Alive self-pinger idle (local dev mode or no public URL: {render_url})")
        return

    import httpx
    ping_url = render_url.rstrip("/") + "/ping"
    logger.info(f"🔄 Keep-Alive self-pinger ACTIVE for: {ping_url} (interval: 240s / 4min)")
    async with httpx.AsyncClient(timeout=15.0) as client:
        while True:
            try:
                resp = await client.get(ping_url, headers={"User-Agent": "HW-KeepAlive-Worker/2.0"})
                logger.info(f"⚡ Keep-alive ping sent to {ping_url} -> HTTP {resp.status_code} (Instance stays awake)")
            except Exception as e:
                logger.warning(f"⚠️ Keep-alive ping note: {e}")
            await asyncio.sleep(240)

@asynccontextmanager
async def lifespan(fastapi_app):
    logger.info("🚀 Starting 10th Grade Homework Portal & Bot...")
    init_db()
    try:
        await on_startup_tasks()
    except Exception as st_err:
        logger.warning(f"Startup tasks note: {st_err}")

    # 1. Start reminder scheduler (checks every minute for daily 18:00 reminder in TARGET_TZ)
    try:
        scheduler.add_job(check_and_send_minutely_reminders, 'cron', minute='*', misfire_grace_time=60)
        scheduler.start()
        logger.info(f"⏰ Scheduler started (daily reminder at 18:00 in {TARGET_TZ})")
    except Exception as e:
        logger.warning(f"Scheduler note: {e}")

    # 2. Start Telegram Bot polling in the background with auto-recovery
    bot_task = None
    if bot:
        async def _sync_bot_bg():
            try:
                await sync_bot_profile()
            except Exception as sync_err:
                logger.warning(f"⚠️ Telegram profile sync note: {sync_err}")

        async def run_bot_polling():
            asyncio.create_task(_sync_bot_bg())
            while True:
                try:
                    await bot.delete_webhook(drop_pending_updates=False)
                    await dp.start_polling(bot, handle_signals=False)
                    break
                except asyncio.CancelledError:
                    raise
                except Exception as bot_err:
                    logger.warning(f"⚠️ Telegram Bot polling retry in 5s: {bot_err}")
                    await asyncio.sleep(5)

        bot_task = asyncio.create_task(run_bot_polling())
        logger.info("🤖 Telegram Bot polling started in background")
    else:
        logger.warning("⚠️ BOT_TOKEN is not configured! Telegram Bot polling is disabled. (Set BOT_TOKEN in Render Environment Variables)")

    # 3. Start Keep-Alive task
    pinger_task = asyncio.create_task(render_keep_alive_task())

    try:
        yield
    finally:
        logger.info("🛑 Shutting down services...")
        pinger_task.cancel()
        if bot_task:
            bot_task.cancel()
            try:
                await bot_task
            except asyncio.CancelledError:
                pass
        if bot and hasattr(bot, 'session') and bot.session:
            await bot.session.close()
        scheduler.shutdown(wait=False)
        try:
            await on_shutdown_tasks()
        except Exception as sh_err:
            logger.warning(f"Shutdown flush note: {sh_err}")
        logger.info("👋 All services stopped cleanly")

app.router.lifespan_context = lifespan

if __name__ == "__main__":
    port = int(os.getenv("PORT", 8000))
    host = "0.0.0.0"
    logger.info(f"🌐 Serving on {host}:{port}")
    uvicorn.run(app, host=host, port=port, log_level="info")
