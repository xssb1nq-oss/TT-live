# Сервер-посредник: слушает TikTok LIVE и шлёт события в игру по WebSocket.
# Запуск на Render: uvicorn server:app --host 0.0.0.0 --port $PORT
import asyncio, json, os, time
from pathlib import Path
from contextlib import asynccontextmanager
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.middleware.cors import CORSMiddleware
from TikTokLive import TikTokLiveClient
from TikTokLive.events import LikeEvent, GiftEvent, FollowEvent, ShareEvent

USERNAME = os.environ.get("TIKTOK_USERNAME", "").lstrip("@")  # ник стримера без @
clients = set()      # подключённые игры
last_seen = {}       # защита от спама: ник -> время последнего события

async def broadcast(msg: dict):
    """Отправляет событие всем открытым играм."""
    data = json.dumps(msg, ensure_ascii=False)
    for ws in list(clients):
        try:
            await ws.send_text(data)
        except Exception:
            clients.discard(ws)

def spam_ok(user: str, kind: str) -> bool:
    """Не больше 10 событий в секунду от одного человека (подарки не режем)."""
    if kind == "gift":
        return True
    now = time.time()
    if now - last_seen.get(user, 0) < 0.1:
        return False
    last_seen[user] = now
    return True

def make_client() -> TikTokLiveClient:
    c = TikTokLiveClient(unique_id="@" + USERNAME)

    @c.on(LikeEvent)
    async def on_like(e: LikeEvent):
        u = e.user.nickname
        if spam_ok(u, "like"):
            await broadcast({"type": "like", "user": u, "count": e.count})

    @c.on(GiftEvent)
    async def on_gift(e: GiftEvent):
        # Серию подарков (комбо) считаем один раз, когда она закончилась
        if e.gift.streakable and e.streaking:
            return
        n = max(1, e.repeat_count or 1)
        print("GIFT:", e.gift.name, e.gift.diamond_count)  # смотри названия подарков в логах Render
        await broadcast({"type": "gift", "user": e.user.nickname, "giftName": e.gift.name,
                         "diamonds": e.gift.diamond_count * n})

    @c.on(FollowEvent)
    async def on_follow(e: FollowEvent):
        await broadcast({"type": "follow", "user": e.user.nickname})

    @c.on(ShareEvent)
    async def on_share(e: ShareEvent):
        await broadcast({"type": "share", "user": e.user.nickname})

    return c

async def tiktok_loop():
    """Подключается к лайву и переподключается при обрыве (пауза 1, 2, 4... до 30 сек)."""
    delay = 1
    while True:
        try:
            print("Подключаюсь к лайву @" + USERNAME)
            await make_client().connect()   # блокирует, пока лайв идёт
            delay = 1
        except Exception as ex:
            print("Нет связи с лайвом:", ex)
        await asyncio.sleep(delay)
        delay = min(delay * 2, 30)

@asynccontextmanager
async def lifespan(app):
    task = asyncio.create_task(tiktok_loop()) if USERNAME else None
    yield
    if task:
        task.cancel()

app = FastAPI(lifespan=lifespan)

BASE_DIR = Path(__file__).resolve().parent

@app.get("/", include_in_schema=False)
async def index():
    # Отдаём игровой интерфейс при открытии основной ссылки Render.
    return FileResponse(BASE_DIR / "index.html")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

@app.get("/health")
async def health():
    return {"ok": True, "streamer": USERNAME, "games": len(clients)}

@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()
    clients.add(ws)
    try:
        while True:
            await ws.receive_text()   # держим соединение открытым
    except WebSocketDisconnect:
        pass
    finally:
        clients.discard(ws)
