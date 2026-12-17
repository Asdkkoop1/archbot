import asyncio, json, os, re, sqlite3, tempfile, shutil, time, logging
from telethon import TelegramClient, events, functions
from telethon.sessions import StringSession
from telethon.tl.types import MessageMediaPhoto, MessageMediaDocument, MessageMediaWebPage
from telethon.errors import FloodWaitError, ChatForwardsRestrictedError, UserAlreadyParticipantError

logging.basicConfig(level=logging.INFO)
API_ID, API_HASH = int(os.environ["API_ID"]), os.environ["API_HASH"]
TOKEN = os.environ["BOT_TOKEN"]
ALLOWED = {int(x) for x in os.environ.get("ALLOWED_USERS", "").split(",") if x.strip()}
CFG = json.load(open("config.json"))
BUDGET, MAX_MSG = 200, 120
TYPES = set(CFG["types"])

db = sqlite3.connect("state.db")
db.executescript("""
CREATE TABLE IF NOT EXISTS sent(channel_id INTEGER, msg_id INTEGER, PRIMARY KEY(channel_id,msg_id));
CREATE TABLE IF NOT EXISTS jobs(id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER, link TEXT,
    channel_id INTEGER, offset_id INTEGER DEFAULT 0, done INTEGER DEFAULT 0);
""")
db.commit()

bot = TelegramClient(StringSession(), API_ID, API_HASH)


def parse_link(t):
    m = re.match(r"^(?:https?://)?(?:www\.)?t(?:elegram)?\.me/(?:s/)?(.+?)/?$", t.strip())
    if not m:
        return None
    r = m.group(1).split("?")[0]
    if r.startswith("+"): return ("invite", r[1:])
    if r.startswith("joinchat/"): return ("invite", r[7:])
    r = r.split("/")[0]
    return ("username", r) if re.fullmatch(r"[A-Za-z0-9_]{4,}", r) else None


@bot.on(events.NewMessage)
async def on_msg(ev):
    if ALLOWED and ev.sender_id not in ALLOWED:
        return
    link = parse_link(ev.raw_text or "")
    if not link:
        return
    db.execute("INSERT INTO jobs(chat_id,link) VALUES (?,?)", (ev.chat_id, ev.raw_text.strip()))
    db.commit()
    await ev.reply("📥 В очереди. Начну в течение ~5 минут.")


def accepted(m):
    if m.action: return False
    if m.media is None or isinstance(m.media, MessageMediaWebPage):
        return "text" in TYPES and bool(m.message)
    if isinstance(m.media, MessageMediaPhoto): return "photo" in TYPES
    if isinstance(m.media, MessageMediaDocument):
        if m.video or m.gif: return "video" in TYPES
        if m.audio or m.voice: return "audio" in TYPES
        return "doc" in TYPES
    return False


async def resolve(job_id, link):
    kind, val = parse_link(link)
    if kind == "invite":
        try:
            res = await bot(functions.messages.ImportChatInviteRequest(val))
            ch = res.chats[0]
        except UserAlreadyParticipantError:
            chk = await bot(functions.messages.CheckChatInviteRequest(val))
            ch = getattr(chk, "chat", None) or getattr(chk, "peer", None)
    else:
        try:
            res = await bot(functions.channels.JoinChannelRequest(val))
            ch = res.chats[0] if res.chats else await bot.get_entity(val)
        except UserAlreadyParticipantError:
            ch = await bot.get_entity(val)
    db.execute("UPDATE jobs SET channel_id=? WHERE id=?", (ch.id, job_id))
    db.commit()
    return ch


async def process(job, tmp):
    jid, chat, cid, off = job
    link = db.execute("SELECT link FROM jobs WHERE id=?", (jid,)).fetchone()[0]
    ch = await bot.get_entity(cid) if cid else await resolve(jid, link)
    cid = ch.id
    title = getattr(ch, "title", "канал")
    deadline, n = time.time() + BUDGET, 0

    async for m in bot.iter_messages(ch, reverse=True, min_id=off, limit=MAX_MSG):
        if time.time() > deadline or n >= MAX_MSG:
            break
        if db.execute("SELECT 1 FROM sent WHERE channel_id=? AND msg_id=?", (cid, m.id)).fetchone():
            db.execute("UPDATE jobs SET offset_id=? WHERE id=?", (m.id, jid)); db.commit(); continue
        if not accepted(m):
            db.execute("UPDATE jobs SET offset_id=? WHERE id=?", (m.id, jid)); db.commit(); continue
        try:
            if CFG["mode"] == "forward":
                await bot.forward_messages(chat, [m.id], cid)
            else:
                p = await m.download_media(file=tmp)
                if p:
                    await bot.send_file(chat, p, caption=m.message or "")
            db.execute("INSERT OR IGNORE INTO sent VALUES (?,?)", (cid, m.id))
        except ChatForwardsRestrictedError:
            p = await m.download_media(file=tmp)
            if p: await bot.send_file(chat, p, caption=m.message or "")
        except FloodWaitError as e:
            await asyncio.sleep(min(e.seconds, 30))
        except Exception as e:
            logging.warning("send: %s", e)
        db.execute("UPDATE jobs SET offset_id=? WHERE id=?", (m.id, jid))
        db.commit()
        n += 1

    last = db.execute("SELECT offset_id FROM jobs WHERE id=?", (jid,)).fetchone()[0]
    try:
        newest = (await bot.get_messages(ch, limit=1))[0].id
    except Exception:
        newest = last
    if last >= newest:
        db.execute("UPDATE jobs SET done=1 WHERE id=?", (jid,))
        db.commit()
        await bot.send_message(chat, f"✅ «{title}» закончен.")
        if CFG.get("leave"):
            try: await bot(functions.channels.LeaveChannelRequest(ch))
            except Exception: pass
    return n


async def main():
    await bot.start(bot_token=TOKEN)
    await bot.catch_up()
    jobs = db.execute("SELECT id,chat_id,channel_id,offset_id FROM jobs WHERE done=0").fetchall()
    tmp = tempfile.mkdtemp()
    for job in jobs:
        try:
            await process(job, tmp)
        except Exception as e:
            logging.exception("job: %s", e)
            await bot.send_message(job[1], f"❌ Ошибка: {e}")
            db.execute("UPDATE jobs SET done=1 WHERE id=?", (job[0],)); db.commit()
    shutil.rmtree(tmp, ignore_errors=True)
    await bot.disconnect()


asyncio.run(main())
