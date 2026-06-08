import asyncio
import aiohttp
import json
import os
import ssl
import websockets
from dotenv import load_dotenv

load_dotenv()

TELEGRAM_TOKEN = os.environ.get("TELEGRAM_TOKEN") or os.getenv("TELEGRAM_TOKEN")
subscribers = set()
seen = set()

ssl_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
ssl_ctx.check_hostname = False
ssl_ctx.verify_mode = ssl.CERT_NONE


async def send_to(chat_id, text):
    try:
        connector = aiohttp.TCPConnector(ssl=False)
        async with aiohttp.ClientSession(connector=connector) as s:
            await s.post(
                f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage",
                json={"chat_id": chat_id, "text": text, "parse_mode": "HTML", "disable_web_page_preview": True}
            )
    except Exception as e:
        print(f"Send error: {e}")


async def broadcast(text):
    if not subscribers:
        return
    for cid in list(subscribers):
        await send_to(cid, text)
        await asyncio.sleep(0.3)


async def fetch_metadata(uri):
    try:
        connector = aiohttp.TCPConnector(ssl=False)
        async with aiohttp.ClientSession(connector=connector) as s:
            async with s.get(uri, timeout=aiohttp.ClientTimeout(total=5)) as r:
                if r.status == 200:
                    return await r.json(content_type=None)
    except Exception as e:
        print(f"Metadata error: {e}")
    return None


def extract_telegram(metadata):
    if not metadata:
        return "", "", ""

    tg = metadata.get("telegram", "") or ""
    tw = metadata.get("twitter", "") or ""
    web = metadata.get("website", "") or ""

    if not tg:
        ext = metadata.get("extensions", {}) or {}
        tg = ext.get("telegram", "") or ""
        tw = ext.get("twitter", "") or tw
        web = ext.get("website", "") or web

    if not tg:
        lnk = metadata.get("links", {}) or {}
        tg = lnk.get("telegram", "") or ""
        tw = lnk.get("twitter", "") or tw
        web = lnk.get("website", "") or web

    if not tg:
        cc = metadata.get("coin_community", "") or ""
        if cc and ("t.me" in cc or "telegram" in cc.lower()):
            tg = cc

    return tg, tw, web


async def check_and_send(mint, name, symbol, uri):
    if not uri:
        return

    metadata = await fetch_metadata(uri)
    tg, tw, web = extract_telegram(metadata)
    desc = (metadata.get("description", "") or "").strip() if metadata else ""

    if not tg:
        print(f"No TG for {name} — skipping")
        return

    print(f"FOUND TG for {name}: {tg} — sending to {len(subscribers)} subs")

    social = f"📱 <a href='{tg}'>Telegram</a>"
    if tw:
        social += f" | 🐦 <a href='{tw}'>Twitter</a>"
    if web:
        social += f" | 🌐 <a href='{web}'>Website</a>"

    desc_line = f"\n💬 {desc[:120]}\n" if desc and len(desc) > 5 else ""

    msg = (
        f"🆕 <b>NEW PUMP.FUN LAUNCH</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n\n"
        f"🪙 <b>{name}</b> (${symbol})\n"
        f"{desc_line}\n"
        f"{social}\n\n"
        f"🔗 <code>{mint}</code>\n"
        f"📊 <a href='https://pump.fun/{mint}'>Pump.fun</a> | "
        f"<a href='https://dexscreener.com/solana/{mint}'>Dex</a>\n"
        f"━━━━━━━━━━━━━━━━━━━━"
    )

    await broadcast(msg)
    print(f"Sent: {name} ({symbol})")


async def feed():
    global seen
    while True:
        try:
            async with websockets.connect(
                "wss://pumpportal.fun/api/data",
                ping_interval=20,
                ssl=ssl_ctx
            ) as ws:
                await ws.send(json.dumps({"method": "subscribeNewToken"}))
                print("Connected to Pump.fun WebSocket!")

                while True:
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=30)
                        data = json.loads(raw)
                        mint = data.get("mint", "")
                        if not mint or mint in seen:
                            continue
                        seen.add(mint)
                        if len(seen) > 2000:
                            seen = set(list(seen)[-1000:])
                        name = data.get("name", "Unknown")
                        symbol = data.get("symbol", "???")
                        uri = data.get("uri", "")
                        print(f"New: {name} ({symbol})")
                        if uri:
                            asyncio.create_task(check_and_send(mint, name, symbol, uri))
                    except asyncio.TimeoutError:
                        continue
                    except Exception as e:
                        print(f"Feed error: {e}")
                        break
        except Exception as e:
            print(f"Reconnecting: {e}")
            await asyncio.sleep(5)


async def listener():
    offset = 0
    print("Telegram listener started!")
    while True:
        try:
            connector = aiohttp.TCPConnector(ssl=False)
            async with aiohttp.ClientSession(connector=connector) as s:
                async with s.get(
                    f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/getUpdates",
                    params={"offset": offset, "timeout": 10}
                ) as r:
                    data = await r.json()
                    if data.get("ok"):
                        for update in data.get("result", []):
                            offset = update["update_id"] + 1
                            msg = update.get("message", {})
                            chat_id = str(msg.get("chat", {}).get("id", ""))
                            fname = msg.get("chat", {}).get("first_name", "User")
                            text = msg.get("text", "").strip().lower()
                            if not chat_id or not text:
                                continue

                            if text in ["/start", "start", "hi", "hello"]:
                                await send_to(chat_id,
                                    f"👋 <b>Welcome {fname}!</b>\n\n"
                                    f"Get every new Pump.fun launch with Telegram link!\n\n"
                                    f"<code>feed on</code> — subscribe\n"
                                    f"<code>feed off</code> — unsubscribe\n"
                                    f"<code>status</code> — your status"
                                )
                            elif text in ["feed on", "/feed", "subscribe"]:
                                subscribers.add(chat_id)
                                await send_to(chat_id,
                                    f"✅ <b>Subscribed {fname}!</b>\n\n"
                                    f"You'll get every new Pump.fun launch with Telegram.\n"
                                    f"Type <code>feed off</code> to stop."
                                )
                                print(f"New sub: {fname} total: {len(subscribers)}")
                            elif text in ["feed off", "unsubscribe", "stop"]:
                                subscribers.discard(chat_id)
                                await send_to(chat_id,
                                    f"❌ <b>Unsubscribed {fname}.</b>\n"
                                    f"Type <code>feed on</code> to resubscribe."
                                )
                                print(f"Unsub: {fname} total: {len(subscribers)}")
                            elif text == "status":
                                await send_to(chat_id,
                                    f"📊 <b>Status</b>\n\n"
                                    f"Feed: <b>{'✅ Subscribed' if chat_id in subscribers else '❌ Not subscribed'}</b>\n"
                                    f"Total subscribers: <b>{len(subscribers)}</b>"
                                )
                            else:
                                await send_to(chat_id,
                                    "Commands:\n"
                                    "<code>feed on</code> — subscribe\n"
                                    "<code>feed off</code> — unsubscribe\n"
                                    "<code>status</code> — check status"
                                )
        except Exception as e:
            print(f"Listener error: {e}")
        await asyncio.sleep(2)


async def main():
    print("Pump.fun Feed Bot starting...")
    await asyncio.gather(feed(), listener())


if __name__ == "__main__":
    asyncio.run(main())