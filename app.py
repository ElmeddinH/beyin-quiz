# -*- coding: utf-8 -*-
"""
Beynimiz bizi necə aldadır? — Bulud (Render.com) üçün Kahoot tipli canlı viktorina serveri.
200+ eyni anda oyunçu üçün WebSocket push + avtomatik HTTP fallback arxitekturası.

İşə salma (Render):
    uvicorn app:app --host 0.0.0.0 --port $PORT --workers 1
"""
import asyncio
import csv
import io
import json
import os
import re
import secrets
import time
from contextlib import asynccontextmanager
from pathlib import Path

import segno
from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, Response
from fastapi.staticfiles import StaticFiles

BASE = Path(__file__).resolve().parent


def load_questions(path: Path):
    if not path.exists():
        raise RuntimeError(f"Sual faylı tapılmadı: {path}")
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, list) or not data:
        raise RuntimeError(f"{path} faylında sual tapılmadı")
    qs = []
    for i, item in enumerate(data, start=1):
        text = str(item.get("q", "")).strip()
        answers = [str(x).strip() for x in (item.get("a") or [])[:4]]
        while len(answers) < 4:
            answers.append("")
        t = int(item.get("time", 20) or 20)
        correct = [int(c) for c in (item.get("correct") or [])]
        if not text or sum(1 for a in answers if a) < 2 or not correct:
            raise RuntimeError(f"Sual {i} formatı səhvdir")
        qs.append({
            "q": text,
            "a": answers,
            "time": t if t > 0 else 20,
            "correct": correct,
            "image": str(item.get("image", "") or "").strip(),
            "pixel_reveal": bool(item.get("pixel_reveal", False)),
        })
    return qs


class Game:
    def __init__(self, questions, title, double_last=3, read_time=5):
        self.questions = questions
        self.title = title
        self.read_time = read_time
        n = len(questions)
        for i, q in enumerate(questions):
            q["double"] = i >= n - double_last
        self.host_key = os.environ.get("HOST_KEY") or "beyin2026"
        self.pin = os.environ.get("GAME_PIN") or str(secrets.randbelow(900000) + 100000)
        self.cids = {}
        self.join_url = (os.environ.get("RENDER_EXTERNAL_URL") or os.environ.get("PUBLIC_URL") or "").rstrip("/")
        self.qr = ""
        self.link_mode = "internet"
        self.version = 0
        self.players = {}
        self.sockets: dict[str, WebSocket] = {}
        self._broadcast_needed = False
        self.reset(keep_players=False)
        if self.join_url:
            self._build_qr()

    def _build_qr(self):
        if self.join_url:
            self.qr = segno.make(f"{self.join_url}/?pin={self.pin}", error="m").svg_data_uri(
                scale=10, border=2, dark="#1a0a3d"
            )

    def ensure_url(self, req: Request):
        if not self.join_url:
            proto = req.headers.get("x-forwarded-proto") or req.url.scheme
            host = req.headers.get("x-forwarded-host") or req.headers.get("host") or req.url.netloc
            if host:
                self.join_url = f"{proto}://{host}".rstrip("/")
                self._build_qr()

    def reset(self, keep_players=True, new_pin=False):
        self.phase = "lobby"  # lobby | intro | question | reveal | leaderboard | end
        self.qi = -1
        self.locked = False
        self.intro_until = self.q_start = self.deadline = 0.0
        self.counts = [0, 0, 0, 0]
        self.answered = 0
        self.ranking = []
        if new_pin and not os.environ.get("GAME_PIN"):
            self.pin = str(secrets.randbelow(900000) + 100000)
            self._build_qr()
        if keep_players:
            for p in self.players.values():
                p.update(score=0, answers={}, streak=0, last=None, rank=None, behind=None)
        else:
            self.players = {}
            self.cids = {}
        self.names = {p["name"].lower() for p in self.players.values() if not p["kicked"]}
        self.bump(notify=True)

    def bump(self, notify=False):
        self.version += 1
        if notify:
            self._broadcast_needed = True

    def join(self, pin, name, cid=""):
        cid = str(cid or "")[:40]
        if cid and cid in self.cids:
            pid = self.cids[cid]
            p = self.players.get(pid)
            if p and not p["kicked"]:
                return pid, p["name"]
        if str(pin).replace(" ", "") != self.pin:
            raise HTTPException(400, "Oyun PIN-i səhvdir")
        if self.locked:
            raise HTTPException(423, "Oyun kilidlənib — host-dan açmasını xahiş edin")
        name = re.sub(r"\s+", " ", (name or "")).strip()[:15]
        if len(name) < 2:
            raise HTTPException(400, "Ad ən azı 2 simvol olmalıdır")
        if name.lower() in self.names:
            raise HTTPException(409, "Bu ad artıq götürülüb, başqa ad yazın")
        pid = secrets.token_urlsafe(9)
        self.players[pid] = {
            "name": name,
            "score": 0,
            "answers": {},
            "streak": 0,
            "last": None,
            "rank": None,
            "behind": None,
            "seen": time.time(),
            "kicked": False,
            "joined": time.time(),
        }
        self.names.add(name.lower())
        if cid:
            self.cids[cid] = pid
        # Join does NOT need to broadcast to all 200 players (saves 200x WS fanout per join)
        self.bump(notify=False)
        return pid, name

    def active(self):
        return [p for p in self.players.values() if not p["kicked"]]

    def kick(self, pid):
        p = self.players.get(pid)
        if p and not p["kicked"]:
            p["kicked"] = True
            self.names.discard(p["name"].lower())
            self.bump(notify=False)
            return True
        return False

    def ordered(self):
        return sorted(self.active(), key=lambda p: (-p["score"], p["joined"]))

    def start_question(self, qi):
        self.qi = qi
        self.phase = "intro"
        self.intro_until = time.monotonic() + self.read_time
        self.counts = [0, 0, 0, 0]
        self.answered = 0
        self.bump(notify=True)

    def open_answers(self):
        q = self.questions[self.qi]
        self.phase = "question"
        self.q_start = time.monotonic()
        self.deadline = self.q_start + q["time"]
        self.bump(notify=True)

    def answer(self, pid, qi, choice):
        self.tick()
        p = self.players.get(pid)
        if not p or p["kicked"]:
            raise HTTPException(404, "Oyunçu tapılmadı")
        if self.phase != "question" or qi != self.qi:
            return {"ok": False, "reason": "closed"}
        if qi in p["answers"]:
            return {"ok": False, "reason": "already"}
        q = self.questions[qi]
        if not (0 <= choice < 4) or not q["a"][choice]:
            raise HTTPException(400, "Yanlış variant")
        now = time.monotonic()
        if now > self.deadline + 0.5:
            return {"ok": False, "reason": "late"}
        elapsed = min(max(now - self.q_start, 0.0), q["time"])
        ok = choice in q["correct"]
        base = round(1000 * (1 - (elapsed / q["time"]) / 2)) if ok else 0
        p["answers"][qi] = {"c": choice, "ok": ok, "base": base, "pts": 0, "t": round(elapsed, 2)}
        self.counts[choice] += 1
        self.answered += 1
        return {"ok": True}

    def to_reveal(self):
        if self.phase not in ("question", "intro"):
            return
        q = self.questions[self.qi]
        for p in self.active():
            a = p["answers"].get(self.qi)
            if a and a["ok"]:
                p["streak"] += 1
                bonus = min((p["streak"] - 1) * 100, 500)
                pts = (a["base"] + bonus) * (2 if q["double"] else 1)
                a["pts"], a["bonus"] = pts, bonus
                p["score"] += pts
                p["last"] = {"answered": True, "ok": True, "pts": pts, "bonus": bonus, "choice": a["c"]}
            else:
                p["streak"] = 0
                p["last"] = {
                    "answered": bool(a),
                    "ok": False,
                    "pts": 0,
                    "bonus": 0,
                    "choice": a["c"] if a else None,
                }
        self.ranking = self.ordered()
        for i, p in enumerate(self.ranking):
            p["rank"] = i + 1
            if i > 0:
                ahead = self.ranking[i - 1]
                p["behind"] = {"name": ahead["name"], "pts": ahead["score"] - p["score"]}
            else:
                p["behind"] = None
        self.phase = "reveal"
        self.bump(notify=True)

    def tick(self):
        now = time.monotonic()
        if self.phase == "intro" and now >= self.intro_until:
            self.open_answers()
        elif self.phase == "question":
            n = len(self.active())
            if now >= self.deadline + 0.4 or (n > 0 and self.answered >= n):
                self.to_reveal()

    def scoreboard(self, k=5):
        out = []
        for p in self.ranking[:k]:
            a = p["answers"].get(self.qi)
            out.append({
                "name": p["name"],
                "score": p["score"],
                "delta": a["pts"] if a else 0,
                "streak": p["streak"],
            })
        return out

    def ms(self, t):
        return max(0, int((t - time.monotonic()) * 1000))

    def qmeta(self, full=True):
        q = self.questions[self.qi]
        d = {"n": [bool(a) for a in q["a"]], "time": q["time"], "double": q["double"]}
        if full:
            d.update(q=q["q"], a=q["a"], image=q["image"], pixel_reveal=q.get("pixel_reveal", False))
        return d

    def host_view(self):
        self.tick()
        v = {
            "phase": self.phase,
            "qi": self.qi,
            "total": len(self.questions),
            "title": self.title,
            "count": len(self.active()),
            "locked": self.locked,
            "pin": self.pin,
            "answered": self.answered,
            "read_time": self.read_time,
        }
        if self.phase == "lobby":
            v.update(
                join_url=self.join_url,
                qr=self.qr,
                link_mode=self.link_mode,
                players=[{"pid": pid, "name": p["name"]} for pid, p in self.players.items() if not p["kicked"]],
            )
        else:
            v["question"] = self.qmeta()
        if self.phase == "intro":
            v["intro_ms"] = self.ms(self.intro_until)
        if self.phase == "question":
            v["remaining_ms"] = self.ms(self.deadline)
        if self.phase in ("reveal", "leaderboard", "end"):
            v["correct"] = self.questions[self.qi]["correct"]
            v["counts"] = self.counts
            v["scoreboard"] = self.scoreboard(5 if self.phase != "end" else 10)
        return v

    def player_view(self, pid):
        self.tick()
        p = self.players.get(pid)
        if not p:
            return {"phase": "unknown"}
        p["seen"] = time.time()
        if p["kicked"]:
            return {"phase": "kicked"}
        v = {
            "v": self.version,
            "phase": self.phase,
            "qi": self.qi,
            "total": len(self.questions),
            "name": p["name"],
            "score": p["score"],
        }
        if self.phase == "intro":
            v["question"] = self.qmeta(full=False)
            v["opens_ms"] = self.ms(self.intro_until)
            v["read_ms"] = self.read_time * 1000
        elif self.phase == "question":
            v["question"] = self.qmeta(full=False)
            v["remaining_ms"] = self.ms(self.deadline)
            a = p["answers"].get(self.qi)
            v["my"] = a["c"] if a else None
        elif self.phase in ("reveal", "leaderboard", "end"):
            v["result"] = p["last"] or {"answered": False, "ok": False, "pts": 0, "bonus": 0, "choice": None}
            v.update(rank=p["rank"], behind=p["behind"], streak=p["streak"], count=len(self.active()))
        return v

    async def push_one(self, pid: str):
        ws = self.sockets.get(pid)
        if not ws:
            return
        try:
            await asyncio.wait_for(ws.send_text(json.dumps(self.player_view(pid), separators=(",", ":"))), timeout=3.0)
        except Exception:
            if self.sockets.get(pid) is ws:
                self.sockets.pop(pid, None)

    async def broadcast_all(self):
        self._broadcast_needed = False
        if not self.sockets:
            return
        items = list(self.sockets.items())
        # Pre-compute shared fields once so 200-player fanout takes < 2ms CPU
        qmeta = self.qmeta(full=False) if self.phase in ("intro", "question") else None
        opens_ms = self.ms(self.intro_until) if self.phase == "intro" else 0
        rem_ms = self.ms(self.deadline) if self.phase == "question" else 0
        read_ms = self.read_time * 1000
        active_cnt = len(self.active())
        total_q = len(self.questions)
        ver = self.version
        phase = self.phase
        qi = self.qi

        async def _send(pid, ws):
            p = self.players.get(pid)
            if not p:
                msg = '{"phase":"unknown"}'
            elif p["kicked"]:
                msg = '{"phase":"kicked"}'
            else:
                v = {"v": ver, "phase": phase, "qi": qi, "total": total_q, "name": p["name"], "score": p["score"]}
                if phase == "intro":
                    v["question"] = qmeta
                    v["opens_ms"] = opens_ms
                    v["read_ms"] = read_ms
                elif phase == "question":
                    v["question"] = qmeta
                    v["remaining_ms"] = rem_ms
                    a = p["answers"].get(qi)
                    v["my"] = a["c"] if a else None
                elif phase in ("reveal", "leaderboard", "end"):
                    v["result"] = p["last"] or {"answered": False, "ok": False, "pts": 0, "bonus": 0, "choice": None}
                    v.update(rank=p["rank"], behind=p["behind"], streak=p["streak"], count=active_cnt)
                msg = json.dumps(v, separators=(",", ":"))
            try:
                await asyncio.wait_for(ws.send_text(msg), timeout=3.0)
            except Exception:
                if self.sockets.get(pid) is ws:
                    self.sockets.pop(pid, None)

        await asyncio.gather(*(_send(pid, ws) for pid, ws in items), return_exceptions=True)

    def results_csv(self):
        buf = io.StringIO()
        w = csv.writer(buf)
        w.writerow(["Yer", "Ad", "Bal", "Düzgün", "Cavab verdiyi"] + [f"S{i + 1}" for i in range(len(self.questions))])
        for i, p in enumerate(self.ordered(), 1):
            cells = []
            for qi in range(len(self.questions)):
                a = p["answers"].get(qi)
                cells.append("" if not a else "ABCD"[a["c"]] + ("✓" if a["ok"] else "✗"))
            w.writerow([
                i,
                p["name"],
                p["score"],
                sum(1 for a in p["answers"].values() if a["ok"]),
                len(p["answers"]),
            ] + cells)
        return "\ufeff" + buf.getvalue()


QUESTIONS = load_questions(BASE / "questions.json")
GAME = Game(
    QUESTIONS,
    title="Qarabağ Universiteti — Viktorina",
    double_last=0,
    read_time=int(os.environ.get("READ_TIME", "5")),
)


@asynccontextmanager
async def lifespan(app):
    async def ticker():
        while True:
            GAME.tick()
            if GAME._broadcast_needed:
                await GAME.broadcast_all()
            await asyncio.sleep(0.2)

    task = asyncio.create_task(ticker())
    yield
    task.cancel()


app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
app.add_middleware(GZipMiddleware, minimum_size=1000)
NOCACHE = {"Cache-Control": "no-store"}

@app.get("/images/{filename}")
async def serve_image(filename: str):
    safe = Path(filename).name
    for p in (BASE / "images" / safe, BASE / safe):
        if p.exists() and p.is_file():
            return FileResponse(p, headers={"Cache-Control": "public, max-age=86400"})
    raise HTTPException(404, "Şəkil tapılmadı")


@app.get("/carx", response_class=HTMLResponse)
async def carx_page():
    p = BASE / "carx.html"
    if not p.exists():
        raise HTTPException(404, "Çarx səhifəsi tapılmadı")
    return FileResponse(p, media_type="text/html; charset=utf-8", headers=NOCACHE)


def check_key(key):
    if not key or not secrets.compare_digest(key, GAME.host_key):
        raise HTTPException(403, "Host açarı səhvdir")


@app.get("/health")
async def health():
    return Response("ok", media_type="text/plain", headers=NOCACHE)


@app.get("/favicon.ico")
async def favicon():
    svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 100 100"><rect width="100" height="100" rx="20" '
        'fill="#46178f"/><text x="50" y="72" font-size="64" text-anchor="middle" fill="#fff">?</text></svg>'
    )
    return Response(svg, media_type="image/svg+xml")


@app.get("/", response_class=HTMLResponse)
async def player_page():
    return HTMLResponse(PLAYER_HTML.replace("__TITLE__", GAME.title), headers=NOCACHE)


@app.get("/host", response_class=HTMLResponse)
async def host_page(req: Request, key: str = ""):
    GAME.ensure_url(req)
    if not key or not secrets.compare_digest(key, GAME.host_key):
        err = "Host açarı səhvdir" if key else ""
        return HTMLResponse(
            HOST_LOGIN_HTML.replace("__TITLE__", GAME.title).replace("__ERR__", err),
            headers=NOCACHE,
        )
    return HTMLResponse(HOST_HTML.replace("__TITLE__", GAME.title), headers=NOCACHE)


@app.websocket("/ws")
async def ws_player(ws: WebSocket, pid: str = ""):
    await ws.accept()
    if not pid or pid not in GAME.players:
        try:
            await ws.send_text('{"phase":"unknown"}')
            await ws.close()
        except Exception:
            pass
        return
    GAME.sockets[pid] = ws
    try:
        await ws.send_text(json.dumps(GAME.player_view(pid), separators=(",", ":")))
        while True:
            raw = await ws.receive_text()
            if raw == "ping":
                p = GAME.players.get(pid)
                if p:
                    p["seen"] = time.time()
                await ws.send_text('{"pong":1}')
                continue
            try:
                msg = json.loads(raw)
            except Exception:
                continue
            if msg.get("type") == "answer":
                try:
                    res = GAME.answer(pid, int(msg.get("qi", -1)), int(msg.get("choice", -1)))
                    res["type"] = "ack"
                    res["qi"] = int(msg.get("qi", -1))
                    await ws.send_text(json.dumps(res, separators=(",", ":")))
                    if GAME._broadcast_needed:
                        await GAME.broadcast_all()
                except HTTPException as e:
                    await ws.send_text(json.dumps({"type": "ack", "ok": False, "reason": e.detail}, separators=(",", ":")))
            elif msg.get("type") == "sync":
                await ws.send_text(json.dumps(GAME.player_view(pid), separators=(",", ":")))
    except (WebSocketDisconnect, Exception):
        pass
    finally:
        if GAME.sockets.get(pid) is ws:
            GAME.sockets.pop(pid, None)


@app.post("/api/pin")
async def api_pin(req: Request):
    b = await req.json()
    if str(b.get("pin", "")).replace(" ", "") != GAME.pin:
        raise HTTPException(400, "Bu PIN ilə oyun tapılmadı")
    if GAME.locked:
        raise HTTPException(423, "Oyun kilidlənib")
    return {"ok": True}


@app.post("/api/join")
async def api_join(req: Request):
    b = await req.json()
    pid, name = GAME.join(b.get("pin", ""), b.get("name", ""), b.get("cid", ""))
    return {"pid": pid, "name": name}


@app.get("/api/state")
async def api_state(pid: str, v: int = -1):
    GAME.tick()
    p = GAME.players.get(pid)
    if p and not p["kicked"] and v == GAME.version:
        p["seen"] = time.time()
        return JSONResponse({"same": True}, headers=NOCACHE)
    return JSONResponse(GAME.player_view(pid), headers=NOCACHE)


@app.post("/api/answer")
async def api_answer(req: Request):
    b = await req.json()
    res = GAME.answer(str(b.get("pid")), int(b.get("qi", -1)), int(b.get("choice", -1)))
    if GAME._broadcast_needed:
        asyncio.create_task(GAME.broadcast_all())
    return res


@app.get("/api/host/state")
async def api_host_state(req: Request, key: str):
    check_key(key)
    GAME.ensure_url(req)
    return JSONResponse(GAME.host_view(), headers=NOCACHE)


@app.post("/api/host/action")
async def api_host_action(req: Request, key: str):
    check_key(key)
    b = await req.json()
    act, g = b.get("action"), GAME
    if act == "next":
        if g.phase == "lobby":
            if g.active():
                g.start_question(0)
        elif g.phase == "intro":
            g.open_answers()
        elif g.phase == "question":
            g.to_reveal()
        elif g.phase == "reveal":
            g.phase = "end" if g.qi + 1 >= len(g.questions) else "leaderboard"
            g.bump(notify=True)
        elif g.phase == "leaderboard":
            g.start_question(g.qi + 1)
    elif act == "kick":
        kpid = b.get("pid")
        if g.kick(kpid):
            asyncio.create_task(g.push_one(kpid))
    elif act == "lock":
        g.locked = not g.locked
        g.bump(notify=False)
    elif act == "restart":
        g.reset(keep_players=True)
    elif act == "new_game":
        g.reset(keep_players=False, new_pin=True)
    if g._broadcast_needed:
        asyncio.create_task(g.broadcast_all())
    return {"ok": True, "phase": g.phase}


@app.get("/results.csv")
async def results(key: str):
    check_key(key)
    return Response(
        GAME.results_csv(),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": 'attachment; filename="qarabag_universiteti_netice.csv"'},
    )


COMMON_CSS = r"""
*{box-sizing:border-box;margin:0;padding:0;-webkit-tap-highlight-color:transparent}
html,body{height:100%}
body{font-family:"Montserrat","Segoe UI",system-ui,-apple-system,Roboto,Arial,sans-serif;background:#46178f;color:#fff;overflow-x:hidden}
.bgfx{position:fixed;inset:0;z-index:-1;overflow:hidden;background:#46178f}
.bgfx i{position:absolute;opacity:.12;background:#fff;animation:drift 18s linear infinite}
.bgfx i:nth-child(1){width:38vmax;height:38vmax;border-radius:50%;left:-10vmax;top:-12vmax}
.bgfx i:nth-child(2){width:30vmax;height:30vmax;transform:rotate(45deg);right:-8vmax;bottom:-10vmax;animation-duration:24s}
.bgfx i:nth-child(3){width:14vmax;height:14vmax;border-radius:50%;right:22vmax;top:8vmax;opacity:.07;animation-duration:30s}
@keyframes drift{50%{transform:translate(3vmax,2vmax) rotate(25deg)}}
button{font-family:inherit;cursor:pointer;border:0}
.c0{background:#e21b3c}.c1{background:#1368ce}.c2{background:#d89e00}.c3{background:#26890c}
.card{background:#fff;color:#333;border-radius:6px;box-shadow:0 4px 0 rgba(0,0,0,.25)}
.btn{background:#fff;color:#333;font-weight:800;border-radius:4px;padding:12px 22px;font-size:18px;box-shadow:inset 0 -4px rgba(0,0,0,.15)}
.btn.dark{background:#333;color:#fff}
.btn:active{transform:translateY(2px)}
.muted{opacity:.8}
.fade{animation:fade .35s ease both}
@keyframes fade{from{opacity:0;transform:translateY(10px)}to{opacity:1;transform:none}}
@keyframes pop{0%{transform:scale(.4);opacity:0}70%{transform:scale(1.1)}100%{transform:scale(1);opacity:1}}
@keyframes spin{to{transform:rotate(360deg)}}
.shape svg{width:1em;height:1em;display:block;fill:#fff}
"""

SHAPES_JS = r"""
const SHAPE=[
 '<svg viewBox="0 0 32 32"><path d="M16 3 30 28H2z"/></svg>',
 '<svg viewBox="0 0 32 32"><path d="M16 1 31 16 16 31 1 16z"/></svg>',
 '<svg viewBox="0 0 32 32"><circle cx="16" cy="16" r="14"/></svg>',
 '<svg viewBox="0 0 32 32"><rect x="3" y="3" width="26" height="26"/></svg>'];
const esc=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const $=s=>document.querySelector(s);
const ord=n=>n+([1,2,5,7,8].includes(n%10)||n%100===50?'-ci':[3,4].includes(n%10)||n%100===100?'-cü':n%10===6?'-cı':[9,0].includes(n%10)?'-cu':'-ci');
"""

HOST_LOGIN_HTML = r"""<!doctype html><html lang="az"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>Host Girişi — __TITLE__</title>
<style>""" + COMMON_CSS + r"""
.center{min-height:100vh;display:flex;flex-direction:column;align-items:center;justify-content:center;gap:16px;padding:24px;text-align:center}
.box{width:min(360px,92vw);padding:20px;display:flex;flex-direction:column;gap:12px}
.box input{font-size:20px;padding:12px;border:2px solid #ccc;border-radius:4px;text-align:center;font-weight:800;font-family:inherit;color:#333}
.err{background:#e21b3c;color:#fff;font-weight:700;padding:10px 16px;border-radius:4px}
</style></head><body><div class="bgfx"><i></i><i></i><i></i></div>
<div class="center fade">
  <h1 style="font-size:32px">__TITLE__</h1>
  <p style="font-size:18px;opacity:.9">Aparıcı (Host) ekranına giriş</p>
  <form class="card box" method="get" action="/host">
    <input name="key" type="password" placeholder="Host açarı" autofocus required>
    <button class="btn dark" type="submit">Host ekranını aç</button>
  </form>
  <div id="err"></div>
</div>
<script>const e="__ERR__";if(e)document.getElementById('err').innerHTML='<div class="err">'+e+'</div>';</script>
</body></html>"""

HOST_HTML = r"""<!doctype html><html lang="az"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>Host — __TITLE__</title>
<style>""" + COMMON_CSS + r"""
#app{min-height:100vh;display:flex;flex-direction:column}
.strip{display:flex;justify-content:center;align-items:stretch;gap:0;margin:14px auto 0;background:#fff;color:#333;border-radius:6px;overflow:hidden;box-shadow:0 4px 0 rgba(0,0,0,.25)}
.strip .l{padding:10px 22px;font-weight:700;font-size:clamp(16px,1.6vw,22px);display:flex;flex-direction:column;justify-content:center}
.strip .l b{font-size:clamp(18px,2vw,28px);font-weight:900}
.strip .r{padding:6px 26px;border-left:3px solid #eee;display:flex;flex-direction:column;justify-content:center}
.strip .r span{font-weight:700;font-size:18px}
.strip .r b{font-size:clamp(40px,5vw,72px);font-weight:900;letter-spacing:4px;line-height:1}
.lob{flex:1;display:grid;grid-template-columns:auto 1fr;gap:28px;padding:20px 32px;align-items:start}
.qr{background:#fff;padding:10px;border-radius:8px}
.qr img{width:min(40vh,360px);display:block}
.ctrl{display:flex;align-items:center;gap:14px;margin-bottom:16px;flex-wrap:wrap}
.cnt{background:rgba(0,0,0,.35);padding:10px 18px;border-radius:6px;font-size:26px;font-weight:900;display:flex;align-items:center;gap:8px}
.names{display:flex;flex-wrap:wrap;gap:10px;justify-content:center;max-height:58vh;overflow:auto;padding:4px}
.nm{font-weight:900;font-size:22px;padding:6px 10px;animation:pop .35s both;cursor:pointer;border-radius:4px}
.nm:hover{background:#e21b3c;text-decoration:line-through}
.wait{font-size:28px;font-weight:800;text-align:center;margin-top:40px;background:rgba(0,0,0,.25);padding:14px 26px;border-radius:6px;display:inline-block}
.top{display:flex;justify-content:space-between;align-items:center;padding:12px 20px}
.qbox{margin:0 20px;padding:18px 26px;font-size:clamp(24px,3vw,42px);font-weight:800;text-align:center}
.mid{flex:1;display:flex;align-items:center;justify-content:space-between;padding:10px 28px;gap:20px}
.timer{width:118px;height:118px;border-radius:50%;background:#864cbf;display:flex;align-items:center;justify-content:center;font-size:52px;font-weight:900;flex:none}
.acnt{text-align:center;font-weight:800;font-size:20px;width:130px;flex:none}.acnt b{display:block;font-size:54px}
.qimg{max-height:36vh;max-width:52vw;border-radius:6px}
.grid{display:grid;grid-template-columns:1fr 1fr;gap:10px;padding:0 20px 16px}
.ans{display:flex;align-items:center;gap:16px;padding:16px 20px;border-radius:4px;font-size:clamp(18px,2.2vw,30px);font-weight:800;min-height:88px;box-shadow:inset 0 -5px rgba(0,0,0,.15);transition:opacity .4s}
.ans .shape{font-size:40px;flex:none}.ans.dim{opacity:.3}.ans .ok{margin-left:auto;font-size:44px;font-weight:900}
.intro{flex:1;display:flex;flex-direction:column;align-items:center;justify-content:center;gap:28px;padding:20px}
.intro .q{font-size:clamp(30px,4.4vw,64px);font-weight:900;text-align:center;max-width:1100px;padding:28px 40px;animation:pop .5s both}
.pbar{width:min(1000px,90vw);height:14px;background:rgba(255,255,255,.2);border-radius:7px;overflow:hidden}
.pbar div{height:100%;background:#fff;width:100%}
.badge{background:#fff;color:#46178f;font-weight:900;padding:6px 16px;border-radius:999px;font-size:20px}
.dbl{background:#d89e00;color:#fff}
.bars{display:flex;align-items:flex-end;justify-content:center;gap:24px;min-height:170px;width:100%}
.bar{width:110px;display:flex;flex-direction:column;align-items:center;justify-content:flex-end;gap:6px}
.bar .h{width:100%;border-radius:3px 3px 0 0;transition:height .8s cubic-bezier(.2,.8,.2,1);min-height:6px;box-shadow:inset 0 -4px rgba(0,0,0,.15)}
.bar .lab{width:100%;display:flex;align-items:center;justify-content:center;gap:6px;padding:6px 0;font-size:26px;font-weight:900;border-radius:0 0 3px 3px}
.bar .lab .shape{font-size:22px}
.bar.dim{opacity:.35}
.sb{width:min(980px,92vw);margin:6px auto;display:flex;flex-direction:column;gap:10px}
.row{display:flex;align-items:center;gap:16px;padding:14px 24px;font-size:28px;font-weight:900;animation:fade .5s both}
.row .s{margin-left:auto}.row.me{background:#fff;color:#333}
.row.other{background:rgba(255,255,255,.15);color:#fff;box-shadow:none}
.title{font-size:clamp(30px,3.6vw,52px);font-weight:900;text-align:center;background:#fff;color:#333;padding:10px 40px;border-radius:6px;margin:16px auto 10px;box-shadow:0 4px 0 rgba(0,0,0,.25)}
.bottom{display:flex;justify-content:flex-end;gap:10px;padding:12px 20px;flex-wrap:wrap}
.podium{display:flex;align-items:flex-end;justify-content:center;gap:14px;flex:1;padding-top:10px}
.pod{width:min(270px,27vw);text-align:center;display:flex;flex-direction:column;align-items:center;opacity:0}
.pod.show{animation:rise 1s cubic-bezier(.2,.8,.2,1) both}
@keyframes rise{from{opacity:0;transform:translateY(120px)}to{opacity:1;transform:none}}
.pod .who{font-size:clamp(22px,2.4vw,34px);font-weight:900;background:#fff;color:#333;padding:8px 18px;border-radius:6px;margin-bottom:10px;word-break:break-word;box-shadow:0 4px 0 rgba(0,0,0,.25)}
.pod .blk{width:100%;border-radius:4px 4px 0 0;display:flex;flex-direction:column;align-items:center;padding-top:16px;gap:6px;font-weight:900;font-size:24px}
.pod .medal{font-size:60px;line-height:1}
.confetti{position:fixed;top:-20px;width:10px;height:16px;z-index:5;animation:fall linear forwards}
@keyframes fall{to{transform:translateY(110vh) rotate(720deg)}}
.mute{position:fixed;left:50%;top:10px;margin-left:-23px;background:rgba(0,0,0,.35);color:#fff;border-radius:50%;width:46px;height:46px;font-size:22px;z-index:9}
.lockbtn.on{background:#e21b3c;color:#fff}
</style></head><body><div class="bgfx"><i></i><i></i><i></i></div><div id="app"></div>
<button class="mute" id="mute" title="Səs">🔊</button>
<script>""" + SHAPES_JS + r"""
const KEY=new URLSearchParams(location.search).get('key');
let S=null,viewKey='',deadline=0,introEnd=0,busy=false,podTimers=[];
const M={ctx:null,on:true,mode:null,step:0,next:0,iv:null,
 init(){if(!this.ctx){try{this.ctx=new(window.AudioContext||window.webkitAudioContext)()}catch(e){return}}if(this.ctx.state==='suspended')this.ctx.resume();},
 tone(f,t,d,type='triangle',g=.07){const c=this.ctx,o=c.createOscillator(),a=c.createGain();o.type=type;o.frequency.setValueAtTime(f,t);
  a.gain.setValueAtTime(0,t);a.gain.linearRampToValueAtTime(g,t+.008);a.gain.exponentialRampToValueAtTime(.0001,t+d);o.connect(a).connect(c.destination);o.start(t);o.stop(t+d+.05);},
 hit(t,d=.05,g=.05,hp=6000){const c=this.ctx,b=c.createBuffer(1,c.sampleRate*d,c.sampleRate),x=b.getChannelData(0);for(let i=0;i<x.length;i++)x[i]=Math.random()*2-1;
  const s=c.createBufferSource(),f=c.createBiquadFilter(),a=c.createGain();s.buffer=b;f.type='highpass';f.frequency.value=hp;a.gain.setValueAtTime(g,t);a.gain.exponentialRampToValueAtTime(.0001,t+d);s.connect(f).connect(a).connect(c.destination);s.start(t);},
 P:{ lobby:{bpm:104,ch:[[262,330,392],[247,294,392],[220,262,330],[220,262,349]],bass:[65.4,98,110,87.3],lead:'triangle',tick:false},
     question:{bpm:150,ch:[[220,262,330],[175,220,262],[262,330,392],[196,247,294]],bass:[55,43.65,65.4,49],lead:'square',tick:true},
     score:{bpm:120,ch:[[349,440,523],[392,494,587],[330,415,494],[440,523,659]],bass:[87.3,98,82.4,110],lead:'triangle',tick:false}},
 play(mode){if(this.mode===mode)return;this.stop();this.mode=mode;if(!this.on||!this.ctx||!this.P[mode])return;
  const p=this.P[mode],dur=60/p.bpm/2;this.step=0;this.next=this.ctx.currentTime+.05;
  this.iv=setInterval(()=>{while(this.next<this.ctx.currentTime+.12){const i=this.step%16,ch=p.ch[i>>2];
    if(i%4===0)this.tone(p.bass[i>>2],this.next,dur*3.5,'sine',.16);
    this.tone(ch[[0,1,2,1][i%4]]*2,this.next,dur*.9,p.lead,p.lead==='square'?.025:.06);
    if(p.tick)this.hit(this.next,.03,i%2?.02:.05);
    this.next+=dur;this.step++;}},25);},
 stop(){clearInterval(this.iv);this.iv=null;this.mode=null;},
 gong(){if(!this.on||!this.ctx)return;const t=this.ctx.currentTime;[110,138.6,164.8,220].forEach(f=>this.tone(f,t,2.2,'sine',.12));},
 ding(){if(!this.on||!this.ctx)return;const t=this.ctx.currentTime;[523,659,784,1047].forEach((f,i)=>this.tone(f,t+i*.09,.5,'triangle',.08));},
 roll(sec){if(!this.on||!this.ctx)return;const t=this.ctx.currentTime;for(let x=0;x<sec;x+=.05)this.hit(t+x,.05,.03+.06*x/sec,800);},
 fanfare(){if(!this.on||!this.ctx)return;const t=this.ctx.currentTime;[[523,0],[659,.12],[784,.24],[1047,.36],[784,.6],[1047,.72]].forEach(([f,d])=>{this.tone(f,t+d,.6,'square',.04);this.tone(f/2,t+d,.6,'triangle',.06)});}
};
$('#mute').onclick=()=>{M.init();M.on=!M.on;$('#mute').textContent=M.on?'🔊':'🔇';M.stop();if(M.on)M.play(musicFor());};
document.addEventListener('pointerdown',()=>{if(!M.ctx){M.init();M.play(musicFor());}},{once:false});
function musicFor(){if(!S)return null;return {lobby:'lobby',intro:null,question:'question',reveal:null,leaderboard:'score',end:null}[S.phase];}
async function act(action,extra={}){if(busy)return;busy=true;M.init();
 try{await fetch('/api/host/action?key='+encodeURIComponent(KEY),{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({action,...extra})});}
 finally{busy=false;poll();}}
const nextBtn=t=>`<button class="btn" onclick="act('next')">${t}</button>`;
function hostTop(left,right=''){return `<div class="top"><span class="badge">${left}</span>${right}</div>`;}
function tiles(q,correct){return `<div class="grid">${q.a.map((a,i)=>a?`<div class="ans c${i} ${correct&&!correct.includes(i)?'dim':''}"><span class="shape">${SHAPE[i]}</span><span>${esc(a)}</span>${correct&&correct.includes(i)?'<span class="ok">✓</span>':''}</div>`:'<div></div>').join('')}</div>`;}
let pixIv=null;
function startPixelReveal(src,totalMs){
 clearInterval(pixIv);
 const cv=$('#pix');if(!cv)return;
 const img=new Image();img.crossOrigin='anonymous';
 img.onload=()=>{
  const maxH=Math.min(Math.round(window.innerHeight*0.38),360);
  const ratio=img.naturalWidth/img.naturalHeight;
  const H=maxH,W=Math.round(H*ratio);
  cv.width=W;cv.height=H;
  const ctx=cv.getContext('2d');
  const off=document.createElement('canvas');
  const octx=off.getContext('2d');
  const draw=()=>{
   const rem=Math.max(0,deadline-performance.now());
   const p=Math.min(1,Math.max(0,1-rem/totalMs));
   const cols=p>=0.92?W:Math.max(7,Math.round(7*Math.pow(W/7,Math.pow(p,1.45))));
   const rows=Math.max(7,Math.round(cols/ratio));
   off.width=cols;off.height=rows;
   octx.imageSmoothingEnabled=true;
   octx.drawImage(img,0,0,cols,rows);
   ctx.imageSmoothingEnabled=(p>=0.92);
   ctx.clearRect(0,0,W,H);
   ctx.drawImage(off,0,0,cols,rows,0,0,W,H);
   if(p>=0.95||!S||S.phase!=='question')clearInterval(pixIv);
  };
  draw();pixIv=setInterval(draw,250);
 };
 img.src=src;
}
function confetti(n=140){const cols=['#e21b3c','#1368ce','#d89e00','#26890c','#fff'];for(let i=0;i<n;i++){const c=document.createElement('div');c.className='confetti';
 c.style.left=Math.random()*100+'vw';c.style.background=cols[i%5];c.style.animationDuration=(2.5+Math.random()*3)+'s';c.style.animationDelay=Math.random()*1.5+'s';document.body.appendChild(c);setTimeout(()=>c.remove(),7000);}}
function render(){
 const a=$('#app'),q=S.question;podTimers.forEach(clearTimeout);podTimers=[];
 if(S.phase==='lobby'){
  a.innerHTML=`<div class="strip fade"><div class="l">Telefonda bu ünvanı açın:<b>${esc(S.join_url.replace(/^https?:\/\//,''))}</b></div><div class="r"><span>Oyun PIN:</span><b>${S.pin.replace(/(\d{3})(\d{3})/,'$1 $2')}</b></div></div>
  <div class="lob"><div class="qr fade">${S.qr?`<img src="${S.qr}" alt="QR">`:''}</div>
  <div><div class="ctrl"><div class="cnt">👤 <span id="cnt">${S.count}</span></div><div style="flex:1"></div>
   <button class="btn lockbtn ${S.locked?'on':''}" id="lk" onclick="act('lock')">${S.locked?'🔒 Kilidli':'🔓 Kilidlə'}</button>
   <button class="btn" onclick="act('next')" style="font-size:22px;padding:14px 34px">Başla</button></div>
   <div id="names" class="names"></div></div></div>`;
  updLobby();return;}
 if(S.phase==='intro'){
  introEnd=performance.now()+S.intro_ms;
  a.innerHTML=hostTop(`${S.qi+1} / ${S.total}`, q.double?'<span class="badge dbl">x2 İKİQAT BAL</span>':'')+
  `<div class="intro"><div class="q card">${esc(q.q)}</div><div class="pbar"><div id="pb"></div></div></div><div class="bottom">${nextBtn('Keç')}</div>`;
  M.stop();M.ding();return;}
 if(S.phase==='question'){
  deadline=performance.now()+S.remaining_ms;
  const imgSrc=q.image?(q.image.startsWith('http')?q.image:'/images/'+q.image):'';
  const mediaHtml=imgSrc?(q.pixel_reveal?`<canvas id="pix" class="qimg" style="image-rendering:pixelated;border-radius:8px;box-shadow:0 4px 16px rgba(0,0,0,.35)"></canvas>`:`<img class="qimg" src="${esc(imgSrc)}">`):'';
  a.innerHTML=`<div class="top"><span></span>${nextBtn('Keç')}</div><div class="card qbox">${esc(q.q)}</div>
  <div class="mid"><div class="timer" id="tm">${Math.ceil(S.remaining_ms/1000)}</div>
  ${mediaHtml}
  <div class="acnt"><b id="ac">${S.answered}</b>Cavab</div></div>`+tiles(q,null);
  if(imgSrc&&q.pixel_reveal){startPixelReveal(imgSrc,q.time*1000);}
  M.play('question');return;}
 if(S.phase==='reveal'){
  const mx=Math.max(1,...S.counts);
  a.innerHTML=`<div class="top"><span></span>${nextBtn('Növbəti')}</div><div class="card qbox">${esc(q.q)}</div>
  <div class="mid"><div class="bars">${q.a.map((t,i)=>t?`<div class="bar ${S.correct.includes(i)?'':'dim'}"><div class="h c${i}" style="height:0" data-h="${Math.round(140*S.counts[i]/mx)}"></div>
   <div class="lab c${i}"><span class="shape">${SHAPE[i]}</span>${S.counts[i]}${S.correct.includes(i)?' ✓':''}</div></div>`:'').join('')}</div></div>`+tiles(q,S.correct);
  requestAnimationFrame(()=>setTimeout(()=>document.querySelectorAll('.bar .h').forEach(b=>b.style.height=b.dataset.h+'px'),50));
  M.stop();M.gong();return;}
 if(S.phase==='leaderboard'){
  a.innerHTML=`<div class="title">Lider cədvəli</div><div class="sb">${S.scoreboard.map((r,i)=>
   `<div class="row card ${i===0?'me':'other'}" style="animation-delay:${i*90}ms"><span>${esc(r.name)}${r.streak>=3?' 🔥':''}</span><span class="s">${r.score}</span></div>`).join('')}</div>
   <div class="bottom" style="margin-top:auto">${nextBtn('Növbəti')}</div>`;
  M.play('score');return;}
 if(S.phase==='end'){
  const L=S.scoreboard,P=[[1,'🥈','#c0c0c0',230,2600],[0,'🥇','#f1c40f',320,5200],[2,'🥉','#cd7f32',160,900]];
  a.innerHTML=`<div class="title">${esc(S.title)}</div><div class="podium">${P.map(([i,m,c,h])=>L[i]?
   `<div class="pod" id="pod${i}"><div class="who">${esc(L[i].name)}</div><div class="blk" style="height:${h}px;background:${c};color:#333"><span class="medal">${m}</span>${L[i].score}</div></div>`:'').join('')}</div>
   <div class="bottom"><a class="btn" style="text-decoration:none" href="/results.csv?key=${encodeURIComponent(KEY)}">⬇ Nəticələr (Excel/CSV)</a>
   <button class="btn" onclick="if(confirm('Ballar sıfırlansın, eyni oyunçularla yenidən başlansın?'))act('restart')">↻ Yenidən oyna</button>
   <button class="btn dark" onclick="if(confirm('Bütün oyunçular təmizlənsin və yeni PIN yaradılsın?'))act('new_game')">+ Yeni oyun</button></div>`;
  M.stop();M.roll(5);
  P.forEach(([i,,,,d])=>podTimers.push(setTimeout(()=>{const e=$('#pod'+i);if(e){e.classList.add('show');if(i===0){M.fanfare();confetti();}}},d)));
 }}
function updLobby(){const n=$('#names');if(!n)return;$('#cnt').textContent=S.count;
 const k=S.players.map(p=>p.pid).join(',');if(n.dataset.k===k)return;n.dataset.k=k;
 n.innerHTML=S.players.length?S.players.map(p=>`<span class="nm" title="Oyundan çıxar" data-pid="${p.pid}">${esc(p.name)}</span>`).join('')
  :'<div class="wait">Oyunçular gözlənilir...</div>';
 n.querySelectorAll('.nm').forEach(e=>e.onclick=()=>{if(confirm(e.textContent+' oyundan çıxarılsın?'))act('kick',{pid:e.dataset.pid});});}
function update(){
 if(S.phase==='lobby'){updLobby();const lk=$('#lk');if(lk){lk.classList.toggle('on',S.locked);lk.textContent=S.locked?'🔒 Kilidli':'🔓 Kilidlə';}}
 if(S.phase==='question'){const ac=$('#ac');if(ac)ac.textContent=S.answered;}}
async function poll(){
 try{const r=await fetch('/api/host/state?key='+encodeURIComponent(KEY),{cache:'no-store'});if(!r.ok)throw 0;S=await r.json();}catch(e){return;}
 const k=S.phase+':'+S.qi+(S.phase==='lobby'?':'+S.pin:'');if(k!==viewKey){viewKey=k;render();}else update();}
setInterval(poll,700);poll();
setInterval(()=>{if(!S)return;
 if(S.phase==='question'){const t=$('#tm');if(t){const s=Math.max(0,Math.ceil((deadline-performance.now())/1000));if(t.textContent!=s){t.textContent=s;if(s<=5&&s>0&&M.on&&M.ctx)M.tone(880,M.ctx.currentTime,.08,'square',.03);}}}
 if(S.phase==='intro'){const b=$('#pb');if(b)b.style.width=Math.max(0,(introEnd-performance.now())/(S.read_time*1000)*100)+'%';}},50);
document.addEventListener('keydown',e=>{if((e.key===' '||e.key==='Enter'||e.key==='ArrowRight')&&S&&S.phase!=='end'&&!e.repeat){e.preventDefault();act('next');}});
</script></body></html>"""

PLAYER_HTML = r"""<!doctype html><html lang="az"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1,maximum-scale=1,user-scalable=no">
<meta name="theme-color" content="#46178f"><title>__TITLE__</title>
<style>""" + COMMON_CSS + r"""
#app{min-height:100vh;min-height:100dvh;display:flex;flex-direction:column}
.center{flex:1;display:flex;flex-direction:column;align-items:center;justify-content:center;text-align:center;padding:24px;gap:16px}
.logo{font-size:44px;font-weight:900;letter-spacing:-1px}
.box{width:min(340px,90vw);padding:16px;display:flex;flex-direction:column;gap:10px}
.box input{font-size:20px;padding:12px;border:2px solid #ccc;border-radius:4px;text-align:center;font-weight:800;font-family:inherit;color:#333}
.box input:focus{outline:none;border-color:#333}
.box button{font-size:20px;padding:12px}
.err{background:#e21b3c;color:#fff;font-weight:700;padding:10px 16px;border-radius:4px;animation:fade .3s}
.hdr{display:flex;justify-content:space-between;align-items:center;padding:10px 14px;background:#fff;color:#333;font-weight:800}
.hdr .n{background:#333;color:#fff;border-radius:999px;padding:2px 12px}
.grid{flex:1;display:grid;grid-template-columns:1fr 1fr;grid-auto-rows:1fr;gap:8px;padding:8px}
.a{border-radius:4px;display:flex;align-items:center;justify-content:center;box-shadow:inset 0 -6px rgba(0,0,0,.18)}
.a .shape{font-size:min(22vw,110px)}
.a:active{transform:scale(.97)}
.foot{display:flex;justify-content:space-between;align-items:center;padding:10px 14px;background:#fff;color:#333;font-weight:800;font-size:18px}
.foot .sc{background:#333;color:#fff;border-radius:4px;padding:2px 12px}
.big{font-size:80px;line-height:1;animation:pop .5s both}
.res{flex:1;display:flex;flex-direction:column;align-items:center;justify-content:center;gap:16px;padding:24px;text-align:center}
.res.ok{background:#66bf39}.res.bad{background:#ff3355}.res.none{background:#555}
.res h1{font-size:36px}
.pill{background:rgba(0,0,0,.25);padding:10px 24px;border-radius:4px;font-size:26px;font-weight:900}
.streak{display:flex;align-items:center;gap:8px;font-weight:900;font-size:20px}
.place{background:rgba(0,0,0,.25);padding:10px 18px;border-radius:4px;font-weight:700;font-size:18px;line-height:1.4}
.spin{width:64px;height:64px;border:7px solid rgba(255,255,255,.25);border-top-color:#fff;border-radius:50%;animation:spin 1s linear infinite}
.ring{position:relative;width:130px;height:130px}
.ring svg{transform:rotate(-90deg)}
.ring b{position:absolute;inset:0;display:flex;align-items:center;justify-content:center;font-size:42px}
.net{background:#e21b3c;text-align:center;padding:6px;font-weight:700}
</style></head><body><div class="bgfx"><i></i><i></i><i></i></div><div id="app"></div>
<script>""" + SHAPES_JS + r"""
let timeUp=false,pid=null,pin='',S=null,ver=-1,viewKey='',deadline=0,opensAt=0,myChoice=null,pending=false,fails=0,lastVibe='';
let ws=null,wsOpen=false,wsPing=null,wsRetry=null,ackTimer=null;
const store={get(k){try{return localStorage.getItem(k)}catch(e){return null}},set(k,v){try{localStorage.setItem(k,v)}catch(e){}},del(k){try{localStorage.removeItem(k)}catch(e){}}};
const vib=p=>{try{navigator.vibrate&&navigator.vibrate(p)}catch(e){}};
let cid=store.get('bq_cid');if(!cid){cid=Math.random().toString(36).slice(2)+Date.now().toString(36);store.set('bq_cid',cid);}
function tfetch(url,opt={},ms=7000){const c=new AbortController();const t=setTimeout(()=>c.abort(),ms);return fetch(url,{...opt,signal:c.signal}).finally(()=>clearTimeout(t));}
async function post(url,body,tries=1){let last;for(let k=0;k<tries;k++){try{return await post1(url,body);}catch(e){last=e;if(e.server)throw e;await new Promise(r=>setTimeout(r,300+Math.random()*500));}}throw last;}
async function post1(url,body){let r;try{r=await tfetch(url,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});}catch(e){throw new Error('Bağlantı xətası, yenidən cəhd edin');}
 if([429,502,503,504].includes(r.status))throw new Error('Server məşğuldur, yenidən cəhd edilir');
 const d=await r.json().catch(()=>({}));if(!r.ok){const e=new Error(d.detail||'Server xətası');e.server=true;throw e;}return d;}
function errBox(m){return m?`<div class="err">${esc(m)}</div>`:''}
function showPin(msg=''){closeWS();viewKey='pin';
 $('#app').innerHTML=`<div class="center fade"><div class="logo">Viktorina!</div><div class="card box">
 <input id="pin" inputmode="numeric" maxlength="7" placeholder="Oyun PIN" autocomplete="off"><button class="btn dark" id="go">Daxil ol</button></div>${errBox(msg)}</div>`;
 const i=$('#pin');i.focus();i.onkeydown=e=>{if(e.key==='Enter')checkPin();};$('#go').onclick=checkPin;}
async function checkPin(v){const val=(v||$('#pin').value).replace(/\D/g,'');if(!val)return;
 try{await post('/api/pin',{pin:val},3);pin=val;showName();}catch(e){showPin(e.message);}}
function showName(msg=''){viewKey='name';
 $('#app').innerHTML=`<div class="center fade"><div class="logo">Viktorina!</div><div class="card box">
 <input id="nm" maxlength="15" placeholder="Ləqəb (ad)" autocomplete="off" enterkeyhint="go"><button class="btn dark" id="go">Hazırdır, başla!</button></div>${errBox(msg)}</div>`;
 const i=$('#nm');i.focus();i.onkeydown=e=>{if(e.key==='Enter')join();};$('#go').onclick=join;}
async function join(){const n=$('#nm').value.trim();if(n.length<2)return showName('Ən azı 2 hərf yazın');$('#go').disabled=true;
 try{const d=await post('/api/join',{pin,name:n,cid},3);pid=d.pid;store.set('bq_pid',pid);ver=-1;viewKey='';connectWS();poll();}
 catch(e){showName(e.message);}}
const foot=()=>`<div class="foot"><span>${esc(S.name)}</span><span class="sc">${S.score}</span></div>`;
const hdr=()=>`<div class="hdr"><span class="n">${S.qi+1} / ${S.total}</span><span>${S.question&&S.question.double?'x2 BAL':'Viktorina'}</span></div>`;
function grid(){const q=S.question;return hdr()+`<div class="grid">${q.n.map((ok,i)=>ok?`<button class="a c${i}" data-i="${i}"><span class="shape">${SHAPE[i]}</span></button>`:'<div></div>').join('')}</div>`+foot();}
function render(){
 const a=$('#app');
 if(S.phase==='lobby'){a.innerHTML=`<div class="center fade"><h1>Oyundasan!</h1><p style="font-size:20px">Adını ekranda görürsən?</p></div>`+foot();return;}
 if(S.phase==='intro'){a.innerHTML=hdr()+`<div class="center fade"><h1>Sual ${S.qi+1}</h1><div class="ring"><svg width="130" height="130"><circle cx="65" cy="65" r="56" stroke="rgba(255,255,255,.25)" stroke-width="12" fill="none"/>
  <circle id="rc" cx="65" cy="65" r="56" stroke="#fff" stroke-width="12" fill="none" stroke-dasharray="352" stroke-dashoffset="0"/></svg><b id="rn"></b></div><h2>Hazır ol...</h2></div>`+foot();return;}
 if(S.phase==='question'){
  if(myChoice===null&&timeUp){a.innerHTML=hdr()+`<div class="center fade"><div class="big">⏱</div><h1>Vaxt bitdi</h1></div>`+foot();return;}
  if(myChoice!==null){a.innerHTML=hdr()+`<div class="center fade"><div class="spin"></div><h1>Cavabın qəbul olundu</h1><p style="font-size:18px">Çox sürətli idin? 😏</p></div>`+foot();return;}
  a.innerHTML=grid();a.querySelectorAll('.a').forEach(b=>b.addEventListener('pointerdown',()=>answer(+b.dataset.i),{once:true}));return;}
 if(['reveal','leaderboard','end'].includes(S.phase)){
  const r=S.result,cls=!r.answered?'none':(r.ok?'ok':'bad');
  let place='';
  if(S.phase==='end'){
   a.innerHTML=`<div class="center fade"><h2>Oyun bitdi!</h2><div class="big">${S.rank<=3?['🥇','🥈','🥉'][S.rank-1]:'🎉'}</div>
    <h1 style="font-size:34px">${ord(S.rank)} yer</h1><div class="pill">${S.score} bal</div><p style="font-size:18px">${S.count} oyunçu arasında</p></div>`+foot();return;}
  if(S.rank===1)place=`<div class="place">Sən 1-ci yerdəsən! 🏆</div>`;
  else if(S.behind)place=`<div class="place">${ord(S.rank)} yerdəsən<br><b>${esc(S.behind.name)}</b>-dən ${S.behind.pts} bal geridə</div>`;
  const head=!r.answered?'Vaxt bitdi':(r.ok?'Düzdür':'Səhvdir');
  a.innerHTML=hdr()+`<div class="res ${cls} fade">${S.phase==='end'?'<h2>Oyun bitdi!</h2>':''}<h1>${head}</h1><div class="big">${!r.answered?'⏱':(r.ok?'✔':'✖')}</div>
   ${S.streak>=2?`<div class="streak">🔥 Ardıcıl ${S.streak} düz cavab</div>`:''}
   ${r.ok?`<div class="pill">+ ${r.pts}</div>${r.bonus?`<div style="font-weight:700">(+${r.bonus} ardıcıllıq bonusu)</div>`:''}`:`<div style="font-weight:700;font-size:18px">${r.answered?'Növbəti dəfə alınacaq!':'Növbəti suala hazır ol!'}</div>`}
   ${place}</div>`+foot();
  const vk=S.phase+S.qi;if(lastVibe!==vk&&S.phase==='reveal'){lastVibe=vk;vib(r.ok?120:[80,60,80]);}
  return;}
 if(S.phase==='kicked'){store.del('bq_pid');pid=null;showPin('Siz host tərəfindən oyundan çıxarıldınız.');}}
function applyState(d){
 if(fails>=3)document.querySelector('.net')?.remove();fails=0;
 if(d.same||d.pong)return;
 if(d.type==='ack'){clearTimeout(ackTimer);pending=false;if(!d.ok&&d.reason!=='already'){myChoice=null;timeUp=true;render();}return;}
 if(d.phase==='unknown'){store.del('bq_pid');pid=null;showPin('Sessiya bitib, yenidən qoşulun');return;}
 const prevKey=viewKey;S=d;ver=d.v??-1;
 if(S.phase==='intro'&&viewKey==='question:'+S.qi){S.phase='question';S.remaining_ms=Math.max(0,deadline-performance.now());return;}
 if(S.phase==='intro'){opensAt=performance.now()+S.opens_ms;}
 if(S.phase==='question'){deadline=performance.now()+S.remaining_ms;if(S.my!=null)myChoice=S.my;}
 const k=S.phase+':'+S.qi;
 if(k!==prevKey){if(S.phase==='question'&&!prevKey.startsWith('question:'+S.qi)){myChoice=S.my??null;timeUp=S.remaining_ms<=0;}viewKey=k;render();}}
function closeWS(){clearInterval(wsPing);clearTimeout(wsRetry);wsOpen=false;if(ws){try{ws.close()}catch(e){}ws=null;}}
function connectWS(){
 if(!pid)return;closeWS();
 const proto=location.protocol==='https:'?'wss:':'ws:';
 try{ws=new WebSocket(`${proto}//${location.host}/ws?pid=${encodeURIComponent(pid)}`);}catch(e){return;}
 ws.onopen=()=>{wsOpen=true;fails=0;document.querySelector('.net')?.remove();
  wsPing=setInterval(()=>{if(ws&&ws.readyState===1)ws.send('ping');},22000);};
 ws.onmessage=e=>{try{applyState(JSON.parse(e.data));}catch(err){}};
 ws.onclose=()=>{wsOpen=false;clearInterval(wsPing);if(pid){wsRetry=setTimeout(connectWS,1500+Math.random()*2000);}};
 ws.onerror=()=>{try{ws.close()}catch(e){}};}
async function answerHTTP(qi,i){
 try{const d=await post('/api/answer',{pid,qi,choice:i},3);if(!d.ok&&d.reason!=='already'){myChoice=null;timeUp=true;render();}}
 catch(e){myChoice=null;render();}finally{pending=false;}}
async function answer(i){if(pending||myChoice!==null)return;pending=true;myChoice=i;vib(25);render();
 const qi=S.qi;
 if(wsOpen&&ws&&ws.readyState===1){
  try{ws.send(JSON.stringify({type:'answer',qi,choice:i}));
   ackTimer=setTimeout(()=>{if(pending)answerHTTP(qi,i);},2500);return;}catch(e){}
 }
 answerHTTP(qi,i);}
setInterval(()=>{if(!S)return;
 if(S.phase==='question'&&myChoice===null&&!timeUp&&deadline&&performance.now()>deadline+300){timeUp=true;render();}
 if(S.phase==='intro'){const left=opensAt-performance.now();const rc=$('#rc'),rn=$('#rn');
  if(rc){rc.style.strokeDashoffset=352*(1-Math.max(0,left)/(S.read_ms||5000));rn.textContent=Math.max(0,Math.ceil(left/1000));}
  if(left<=0){S.phase='question';S.remaining_ms=S.question.time*1000;deadline=opensAt+S.remaining_ms;myChoice=null;timeUp=false;viewKey='question:'+S.qi;render();if(!wsOpen)poll();}}},50);
async function poll(){if(!pid)return;
 try{const r=await tfetch(`/api/state?pid=${encodeURIComponent(pid)}&v=${ver}`,{cache:'no-store'},6000);if(!r.ok)throw 0;applyState(await r.json());
 }catch(e){if(++fails===3&&!wsOpen)document.body.insertAdjacentHTML('afterbegin','<div class="net" style="position:fixed;top:0;left:0;right:0;z-index:9">Bağlantı zəifdir...</div>');}}
function loop(){
 const run=wsOpen?Promise.resolve():poll();
 run.finally(()=>setTimeout(loop,(wsOpen?5000:2500)+Math.random()*600));}
pid=store.get('bq_pid');
const qp=new URLSearchParams(location.search).get('pin');
if(pid){$('#app').innerHTML='<div class="center"><div class="spin"></div></div>';connectWS();poll();}
else if(qp){checkPin(qp);}else showPin();
loop();
document.addEventListener('visibilitychange',()=>{if(!document.hidden&&pid){if(!wsOpen)connectWS();else if(ws&&ws.readyState===1)ws.send('{"type":"sync"}');poll();}});
</script></body></html>"""
