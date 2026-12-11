import json
import math
import os
import threading
import time
from collections import defaultdict, deque

import requests
from flask import Flask, jsonify, request
from google.auth.transport.requests import AuthorizedSession, Request
from google.oauth2 import id_token, service_account

SERVICE_ACCOUNT_JSON = os.environ.get("FIREBASE_SERVICE_ACCOUNT", "")
IMGBB_API_KEY = os.environ.get("IMGBB_API_KEY", "")

DB_URL = "https://userbroadcastmanager-default-rtdb.firebaseio.com"
USERS = "nexorausers"
PORT = int(os.environ.get("PORT", "8080"))
SCHEDULER_INTERVAL = 20
RATE_LIMIT = 120
RATE_WINDOW = 60
CACHE_TTL = 60
CHANNEL_MESSAGES = "messages"
CHANNEL_GAMES = "games"
CHANNEL_NOTES = "notes"

SCOPES = [
    "https://www.googleapis.com/auth/firebase.messaging",
    "https://www.googleapis.com/auth/firebase.database",
    "https://www.googleapis.com/auth/userinfo.email",
]

try:
    ACCOUNT = json.loads(SERVICE_ACCOUNT_JSON)
except ValueError:
    raise SystemExit("Set the FIREBASE_SERVICE_ACCOUNT environment variable to the full service account JSON.")

PROJECT_ID = ACCOUNT["project_id"]
CREDS = service_account.Credentials.from_service_account_info(ACCOUNT, scopes=SCOPES)
SESSION = AuthorizedSession(CREDS)
FCM_URL = f"https://fcm.googleapis.com/v1/projects/{PROJECT_ID}/messages:send"


class CachedRequest(Request):
    def __init__(self):
        super().__init__()
        self.cache = {}

    def __call__(self, url, method="GET", body=None, headers=None, timeout=30, **kwargs):
        hit = self.cache.get(url)
        if method == "GET" and hit and time.time() - hit[0] < 3600:
            return hit[1]
        resp = super().__call__(url, method, body, headers, timeout, **kwargs)
        if method == "GET" and resp.status == 200:
            self.cache[url] = (time.time(), resp)
        return resp


AUTH_REQUEST = CachedRequest()

app = Flask(__name__)
app.config["MAX_CONTENT_LENGTH"] = 14 * 1024 * 1024

hits = defaultdict(deque)
hits_lock = threading.Lock()
cache = {}
cache_lock = threading.Lock()


def cached(key, fn, ttl=CACHE_TTL):
    now = time.time()
    with cache_lock:
        hit = cache.get(key)
        if hit and now - hit[0] < ttl:
            return hit[1]
    value = fn()
    if value is not None:
        with cache_lock:
            cache[key] = (now, value)
    return value


def rate_limited(uid):
    now = time.time()
    with hits_lock:
        q = hits[uid]
        while q and now - q[0] > RATE_WINDOW:
            q.popleft()
        if len(q) >= RATE_LIMIT:
            return True
        q.append(now)
    return False


def verify_caller():
    header = request.headers.get("Authorization", "")
    if not header.startswith("Bearer "):
        return None
    try:
        claims = id_token.verify_firebase_token(
            header[7:], AUTH_REQUEST, audience=PROJECT_ID
        )
        return claims.get("user_id") or claims.get("sub")
    except Exception:
        return None


def db_get(path, **params):
    r = SESSION.get(f"{DB_URL}/{path}.json", params=params, timeout=10)
    return r.json() if r.status_code == 200 else None


def db_put(path, value):
    return SESSION.put(f"{DB_URL}/{path}.json", json=value, timeout=10)


def db_patch(path, value):
    return SESSION.patch(f"{DB_URL}/{path}.json", json=value, timeout=10)


def db_post(path, value):
    r = SESSION.post(f"{DB_URL}/{path}.json", json=value, timeout=10)
    return r.json().get("name") if r.status_code == 200 else None


def db_delete(path):
    return SESSION.delete(f"{DB_URL}/{path}.json", timeout=10)


def send_push(token, title, body, data, channel, tag, data_only=False):
    message = {
        "token": token,
        "data": {k: str(v) for k, v in data.items()},
        "android": {"priority": "HIGH"},
    }
    if data_only:
        message["data"]["title"] = str(title)
        message["data"]["body"] = str(body)
    else:
        message["notification"] = {"title": title, "body": body}
        message["android"]["notification"] = {"channel_id": channel, "tag": tag}
    return SESSION.post(FCM_URL, json={"message": message}, timeout=10)


def token_is_dead(text):
    return "UNREGISTERED" in text or "not a valid FCM registration token" in text


def push_to(uid, title, body, data, channel, tag, data_only=False):
    token = cached(f"token:{uid}", lambda: db_get(f"{USERS}/{uid}/fcmToken"), ttl=20)
    if not token:
        return False
    resp = send_push(token, title, body, data, channel, tag, data_only)
    if resp.status_code == 200:
        return True
    if token_is_dead(resp.text):
        with cache_lock:
            cache.pop(f"token:{uid}", None)
        db_delete(f"{USERS}/{uid}/fcmToken")
    return False


def find_partner(uid):
    def lookup():
        users = db_get(USERS, shallow="true") or {}
        others = [u for u in users if u != uid]
        return others[0] if others else None
    return cached(f"partner:{uid}", lookup)


def user_name(uid, fallback):
    return cached(f"name:{uid}", lambda: db_get(f"{USERS}/{uid}/fullName")) or fallback


@app.route("/")
@app.route("/health")
def health():
    return jsonify(ok=True, time=int(time.time()))


@app.route("/notify", methods=["POST"])
def notify():
    sender_uid = verify_caller()
    if not sender_uid:
        return jsonify(ok=False, error="unauthorized"), 401

    if rate_limited(sender_uid):
        return jsonify(ok=False, error="rate_limited"), 429

    body = request.get_json(silent=True) or {}
    receiver_uid = str(body.get("receiverUid", "")).strip()
    chat_id = str(body.get("chatId", "")).strip()
    text = str(body.get("text", "")).strip()
    msg_id = str(body.get("msgId", "")).strip()

    if not receiver_uid or not chat_id or not text:
        return jsonify(ok=False, error="missing_fields"), 400
    if receiver_uid == sender_uid:
        return jsonify(ok=False, error="self_notify"), 400
    if chat_id != "_".join(sorted([sender_uid, receiver_uid])):
        return jsonify(ok=False, error="invalid_chat"), 403

    try:
        sender_name = user_name(sender_uid, "New message")
        preview = text if len(text) <= 120 else text[:117] + "..."
        sent = push_to(
            receiver_uid,
            sender_name,
            preview,
            {
                "type": "message",
                "chatId": chat_id,
                "senderUid": sender_uid,
                "senderName": sender_name,
                "msgId": msg_id,
            },
            CHANNEL_MESSAGES,
            chat_id,
            data_only=True,
        )
    except Exception:
        return jsonify(ok=False, error="backend_error"), 502

    return jsonify(ok=True, sent=sent)


@app.route("/react", methods=["POST"])
def react():
    uid = verify_caller()
    if not uid:
        return jsonify(ok=False, error="unauthorized"), 401
    if rate_limited(uid):
        return jsonify(ok=False, error="rate_limited"), 429

    body = request.get_json(silent=True) or {}
    chat_id = str(body.get("chatId", "")).strip()
    msg_id = str(body.get("msgId", "")).strip()
    emoji = str(body.get("emoji", "")).strip()
    if not chat_id or not msg_id or not emoji or len(emoji) > 16:
        return jsonify(ok=False, error="missing_fields"), 400

    try:
        msg = db_get(f"chats/{chat_id}/messages/{msg_id}")
        if not isinstance(msg, dict):
            return jsonify(ok=False, error="not_found"), 404
        owner = msg.get("senderId")
        if not owner or owner == uid:
            return jsonify(ok=True, sent=False)
        if chat_id != "_".join(sorted([uid, owner])):
            return jsonify(ok=False, error="invalid_chat"), 403
        if (msg.get("reactions") or {}).get(uid) != emoji:
            return jsonify(ok=True, sent=False)

        name = user_name(uid, "Your love")
        if msg.get("type") == "image":
            preview = "📷 Photo"
        else:
            text = str(msg.get("text", ""))
            preview = text if len(text) <= 60 else text[:57] + "..."
        sent = push_to(
            owner,
            f"{name} reacted {emoji}",
            f"to “{preview}”",
            {"type": "message", "kind": "react", "chatId": chat_id, "senderUid": uid, "senderName": name},
            CHANNEL_MESSAGES,
            f"react-{msg_id}",
        )
    except Exception:
        return jsonify(ok=False, error="backend_error"), 502

    return jsonify(ok=True, sent=sent)


@app.route("/upload", methods=["POST"])
def upload():
    uid = verify_caller()
    if not uid:
        return jsonify(ok=False, error="unauthorized"), 401
    if rate_limited(uid):
        return jsonify(ok=False, error="rate_limited"), 429
    if not IMGBB_API_KEY:
        return jsonify(ok=False, error="photos_not_configured"), 503

    body = request.get_json(silent=True) or {}
    image = str(body.get("image", "")).strip()
    if "," in image[:120]:
        image = image.split(",", 1)[1]
    if not image or len(image) > 11_000_000:
        return jsonify(ok=False, error="Please choose a smaller photo."), 400

    try:
        resp = requests.post(
            "https://api.imgbb.com/1/upload",
            params={"key": IMGBB_API_KEY},
            data={"image": image},
            timeout=60,
        )
        data = resp.json().get("data") if resp.status_code == 200 else None
    except Exception:
        return jsonify(ok=False, error="upload_failed"), 502

    if not isinstance(data, dict):
        return jsonify(ok=False, error="upload_failed"), 502

    url = data.get("url") or data.get("display_url")
    if not url:
        return jsonify(ok=False, error="upload_failed"), 502
    medium = (data.get("medium") or {}).get("url") or url
    thumb = (data.get("thumb") or {}).get("url") or medium

    def to_int(value):
        try:
            return int(value)
        except (TypeError, ValueError):
            return 0

    return jsonify(
        ok=True,
        url=url,
        medium=medium,
        thumb=thumb,
        w=to_int(data.get("width")),
        h=to_int(data.get("height")),
    )


GAME_TEXT = {
    "invite": ("🎲 {name} wants to play Ludo", "Tap to join the game"),
    "accepted": ("🎲 {name} joined your Ludo game", "The game has started. Tap to play"),
    "turn": ("🎲 Your turn in Ludo", "{name} made a move"),
    "win": ("🏆 {name} won the Ludo game!", "Tap to see the result"),
}
game_last = {}


@app.route("/game", methods=["POST"])
def game():
    uid = verify_caller()
    if not uid:
        return jsonify(ok=False, error="unauthorized"), 401
    if rate_limited(uid):
        return jsonify(ok=False, error="rate_limited"), 429

    body = request.get_json(silent=True) or {}
    chat_id = str(body.get("chatId", "")).strip()
    receiver = str(body.get("receiverUid", "")).strip()
    kind = str(body.get("kind", "")).strip()
    if kind not in GAME_TEXT or not receiver or receiver == uid:
        return jsonify(ok=False, error="bad_request"), 400
    if chat_id != "_".join(sorted([uid, receiver])):
        return jsonify(ok=False, error="invalid_chat"), 403

    if kind == "turn":
        now = time.time()
        key = (chat_id, receiver)
        if now - game_last.get(key, 0) < 12:
            return jsonify(ok=True, sent=False)
        game_last[key] = now

    try:
        name = user_name(uid, "Your love")
        title, text = GAME_TEXT[kind]
        sent = push_to(
            receiver,
            title.format(name=name),
            text.format(name=name),
            {"type": "game", "kind": kind, "chatId": chat_id, "senderUid": uid, "senderName": name},
            CHANNEL_GAMES,
            "game",
        )
    except Exception:
        return jsonify(ok=False, error="backend_error"), 502

    return jsonify(ok=True, sent=sent)


def deliver_note(author, note_id, note, now_ms):
    receiver = note.get("to")
    if not receiver:
        db_patch(f"notesOut/{author}/{note_id}", {"status": "failed"})
        return

    title = str(note.get("title", ""))
    db_put(
        f"notesIn/{receiver}/{note_id}",
        {
            "from": author,
            "title": title,
            "message": note.get("message", ""),
            "sendAt": note.get("sendAt", now_ms),
            "deliveredAt": now_ms,
        },
    )
    db_patch(f"notesOut/{author}/{note_id}", {"status": "sent", "sentAt": now_ms})

    author_name = db_get(f"{USERS}/{author}/fullName") or "Your love"
    data = {"type": "note", "noteId": note_id, "senderUid": author}
    push_to(
        receiver,
        f"💌 {author_name} sent you a love note",
        title,
        dict(data, senderName=author_name),
        CHANNEL_NOTES,
        f"note-{note_id}",
    )
    push_to(
        author,
        "Your love note was delivered 💌",
        title,
        data,
        CHANNEL_NOTES,
        f"note-{note_id}",
    )


def deliver_due_notes():
    all_out = db_get("notesOut") or {}
    now_ms = int(time.time() * 1000)
    for author, notes in all_out.items():
        if not isinstance(notes, dict):
            continue
        for note_id, note in notes.items():
            if not isinstance(note, dict) or note.get("status") != "scheduled":
                continue
            if int(note.get("sendAt") or 0) > now_ms:
                continue
            deliver_note(author, note_id, note, now_ms)


def scheduler_loop():
    while True:
        try:
            deliver_due_notes()
        except Exception as e:
            print("scheduler error:", e)
        time.sleep(SCHEDULER_INTERVAL)


def start_scheduler():
    threading.Thread(target=scheduler_loop, daemon=True).start()


if os.environ.get("RUN_SCHEDULER", "1") == "1":
    start_scheduler()


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=PORT, threaded=True)
