import asyncio
import json
import os
import re
import requests
from telethon import TelegramClient
from telethon.sessions import StringSession

API_ID = int(os.environ["API_ID"])
API_HASH = os.environ["API_HASH"]
SESSION_STRING = os.environ["SESSION_STRING"]
BOT_TOKEN = os.environ["BOT_TOKEN"]
FIXED_COMMENT = os.environ.get("FIXED_COMMENT", "")
BATCH_SIZE = 20
STATE_FILE = "state.json"

LINK_RE = re.compile(r"https?://\S+", re.IGNORECASE)


def parse_channels(raw: str):
    items = []
    for part in raw.split(","):
        part = part.strip()
        if not part:
            continue
        items.append(int(part) if part.lstrip("-").isdigit() else part)
    return items


def load_state():
    if os.path.exists(STATE_FILE):
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    return {"rotation_index": 0, "batch_size": BATCH_SIZE, "sources": {}, "sent_keys": []}


def save_state(state):
    with open(STATE_FILE, "w", encoding="utf-8") as f:
        json.dump(state, f, indent=2, ensure_ascii=False)


def extract_diskwala_link(text: str):
    if not text:
        return None
    for url in LINK_RE.findall(text):
        clean = url.rstrip(").,]")
        if "diskwala" in clean.lower():
            return clean
    return None


def build_caption(link: str):
    if "{link}" in FIXED_COMMENT:
        return FIXED_COMMENT.replace("{link}", link).strip()
    return f"{FIXED_COMMENT}\n{link}".strip()


def is_video_msg(msg) -> bool:
    if getattr(msg, "video", None):
        return True
    doc = getattr(msg, "document", None)
    if doc and (getattr(doc, "mime_type", "") or "").lower().startswith("video/"):
        return True
    return False


def send_text_fallback(base_url: str, chat_id, caption: str):
    r = requests.post(
        f"{base_url}/sendMessage",
        json={"chat_id": chat_id, "text": caption[:4096], "disable_web_page_preview": False},
        timeout=60,
    )
    r.raise_for_status()


def send_to_target(chat_id, media_path, media_type, caption):
    base = f"https://api.telegram.org/bot{BOT_TOKEN}"
    if media_path and os.path.exists(media_path):
        try:
            if media_type == "video":
                with open(media_path, "rb") as vid:
                    r = requests.post(
                        f"{base}/sendVideo",
                        data={
                            "chat_id": chat_id,
                            "caption": caption[:1024],
                            "supports_streaming": "true",
                        },
                        files={"video": vid},
                        timeout=180,
                    )
                r.raise_for_status()
                return "video"
            if media_type == "photo":
                with open(media_path, "rb") as img:
                    r = requests.post(
                        f"{base}/sendPhoto",
                        data={"chat_id": chat_id, "caption": caption[:1024]},
                        files={"photo": img},
                        timeout=60,
                    )
                r.raise_for_status()
                return "photo"
        except Exception as exc:
            print(f"[WARN] {media_type} send failed for {chat_id}, fallback to text: {exc}")

    send_text_fallback(base, chat_id, caption)
    return "text_fallback"


async def main():
    sources = parse_channels(os.environ["SOURCE_CHANNELS"])
    targets = parse_channels(os.environ["TARGET_CHANNELS"])
    state = load_state()
    sent_set = set(state.get("sent_keys", []))

    collected = []
    os.makedirs("downloads", exist_ok=True)

    client = TelegramClient(StringSession(SESSION_STRING), API_ID, API_HASH)
    await client.start()

    try:
        for src in sources:
            src_key = str(src)
            src_state = state["sources"].setdefault(src_key, {"last_id": 0, "archive_min_id": None})
            last_id = src_state.get("last_id", 0)

            new_msgs = []
            async for msg in client.iter_messages(src, min_id=last_id, limit=100, reverse=True):
                new_msgs.append(msg)

            msgs_to_check = new_msgs

            if not msgs_to_check:
                archive_min = src_state.get("archive_min_id")
                kwargs = {"limit": 60}
                if archive_min:
                    kwargs["max_id"] = archive_min
                old_msgs = []
                async for msg in client.iter_messages(src, **kwargs):
                    old_msgs.append(msg)
                if old_msgs:
                    src_state["archive_min_id"] = min(m.id for m in old_msgs)
                    msgs_to_check = list(reversed(old_msgs))

            for msg in msgs_to_check:
                if msg.id > src_state.get("last_id", 0):
                    src_state["last_id"] = msg.id

                link = extract_diskwala_link(msg.raw_text or "")
                if not link:
                    continue

                dedup_key = f"{src_key}:{msg.id}:{link}"
                if dedup_key in sent_set:
                    continue

                media_path = None
                media_type = None
                try:
                    if is_video_msg(msg):
                        media_type = "video"
                        media_path = await client.download_media(
                            msg, file=f"downloads/{src_key}_{msg.id}.mp4"
                        )
                    elif msg.photo:
                        media_type = "photo"
                        media_path = await client.download_media(
                            msg, file=f"downloads/{src_key}_{msg.id}.jpg"
                        )
                except Exception as exc:
                    print(f"[WARN] Download failed for {src_key}:{msg.id}: {exc}")
                    media_path = None

                caption = build_caption(link)
                collected.append((dedup_key, media_path, media_type, caption))
                if len(collected) >= BATCH_SIZE * len(targets):
                    break
    finally:
        await client.disconnect()

    if not collected or not targets:
        save_state(state)
        print("No new diskwala posts to send.")
        return

    rot = state.get("rotation_index", 0) % len(targets)
    idx = 0
    sent_count = 0

    for t_offset in range(len(targets)):
        target_chat = targets[(rot + t_offset) % len(targets)]
        batch = collected[idx : idx + BATCH_SIZE]
        idx += len(batch)
        for dedup_key, media_path, media_type, caption in batch:
            try:
                mode = send_to_target(target_chat, media_path, media_type, caption)
                sent_set.add(dedup_key)
                sent_count += 1
                print(f"[OK] {dedup_key} -> {target_chat} ({mode})")
            except Exception as exc:
                print(f"[ERR] Failed {dedup_key} -> {target_chat}: {exc}")
            finally:
                if media_path and os.path.exists(media_path):
                    try:
                        os.remove(media_path)
                    except OSError:
                        pass

    state["rotation_index"] = (rot + 1) % len(targets)
    state["sent_keys"] = list(sent_set)[-5000:]
    save_state(state)
    print(f"Sent {sent_count} posts.")


if __name__ == "__main__":
    asyncio.run(main())
