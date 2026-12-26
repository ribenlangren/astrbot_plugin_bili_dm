import asyncio
import base64
import json
import random
import time
import uuid
from io import BytesIO
from pathlib import Path

import aiohttp

from astrbot.api import logger
from astrbot.api.star import Context, Star, register

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36"
)
API_BASE = "https://api.vc.bilibili.com"
PLUGIN_DIR = Path(__file__).resolve().parent
DATA_DIR = PLUGIN_DIR / "data"

SYSTEM_UID_FLOOR = 844424930131000  # 8444 开头的虚拟号是系统通知

IMG_MAX_EDGE = 1280  # 长边压缩到这个尺寸，省 token 又不影响看图
IMG_MAX_BYTES = 12 * 1024 * 1024  # 单张原图上限
IMG_MAX_COUNT = 2  # 一条消息最多看几张


def parse_cookie(raw: str) -> dict:
    out = {}
    for seg in (raw or "").split(";"):
        seg = seg.strip()
        if not seg or "=" not in seg:
            continue
        k, v = seg.split("=", 1)
        out[k.strip()] = v.strip()
    return out


class BiliDM:
    """最小化的 B站私信客户端：只要 cookie，不要登录流程。"""

    def __init__(self, cookie: str):
        self.cookies = parse_cookie(cookie)
        self.sessdata = self.cookies.get("SESSDATA", "")
        self.csrf = self.cookies.get("bili_jct", "")
        self.buvid3 = self.cookies.get("buvid3", "")
        try:
            self.uid = int(self.cookies.get("DedeUserID", "0"))
        except ValueError:
            self.uid = 0
        self.dev_id = (self.buvid3 or uuid.uuid4().hex) + str(int(time.time() * 1000))

    @property
    def ready(self) -> bool:
        return bool(self.sessdata and self.csrf and self.uid)

    def headers(self) -> dict:
        return {
            "Cookie": "; ".join(f"{k}={v}" for k, v in self.cookies.items()),
            "User-Agent": UA,
            "Referer": "https://message.bilibili.com/",
            "Origin": "https://message.bilibili.com",
        }

    async def _get(self, session: aiohttp.ClientSession, url: str, params: dict = None):
        async with session.get(url, params=params, headers=self.headers(), timeout=15) as r:
            return await r.json(content_type=None)

    async def sessions(self, session: aiohttp.ClientSession):
        return await self._get(
            session,
            f"{API_BASE}/session_svr/v1/session_svr/get_sessions",
            {
                "session_type": 1,
                "group_fold": 1,
                "unfollow_fold": 0,
                "sort_rule": 2,
                "build": 0,
                "mobi_app": "web",
            },
        )

    async def messages(self, session: aiohttp.ClientSession, talker_id: int, size: int = 10):
        return await self._get(
            session,
            f"{API_BASE}/svr_sync/v1/svr_sync/fetch_session_msgs",
            {"talker_id": talker_id, "session_type": 1, "size": size},
        )

    async def send(self, session: aiohttp.ClientSession, talker_id: int, text: str):
        form = {
            "msg[sender_uid]": str(self.uid),
            "msg[receiver_id]": str(talker_id),
            "msg[receiver_type]": "1",
            "msg[msg_type]": "1",
            "msg[msg_status]": "0",
            "msg[content]": json.dumps({"content": text}, ensure_ascii=False),
            "msg[timestamp]": str(int(time.time())),
            "msg[dev_id]": self.dev_id,
            "csrf": self.csrf,
            "csrf_token": self.csrf,
            "build": "0",
            "mobi_app": "web",
        }
        async with session.post(
            f"{API_BASE}/web_im/v1/web_im/send_msg",
            data=form,
            headers=self.headers(),
            timeout=15,
        ) as r:
            return await r.json(content_type=None)


@register(
    "astrbot_plugin_bili_dm",
    "local",
    "B站私信自动回复（单独人设、轻量、不接主管线）",
    "1.0.0",
)
class BiliDMPlugin(Star):
    def __init__(self, context: Context, config=None):
        super().__init__(context)
        self.config = config or {}
        self._task = None
        self._state = {}
        self._state_file = DATA_DIR / "state.json"
        self._log_file = DATA_DIR / "dm.log"
        self._hour_window = []  # 最近一小时的回复时间戳
        self._backoff_until = 0.0  # 撞限流后的静默截止时间
        self._last_trim = 0.0  # 上次清理日志的时间

    # ---------- 生命周期 ----------

    async def initialize(self):
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        self._load_state()
        if not self.config.get("enabled", True):
            logger.info("[bili_dm] 未启用")
            return
        client = self._client()
        if client is None or not client.ready:
            logger.warning("[bili_dm] cookie 不完整，跳过启动")
            return
        self._task = asyncio.create_task(self._loop())
        logger.info(
            "[bili_dm] 后台轮询已启动（看图: %s）"
            % ("开" if self.config.get("vision_enable", True) else "关")
        )

    async def terminate(self):
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except (asyncio.CancelledError, Exception):
                pass
            self._task = None
        logger.info("[bili_dm] 后台轮询已停止")

    # ---------- 状态 ----------

    def _load_state(self):
        if self._state_file.exists():
            try:
                self._state = json.loads(self._state_file.read_text("utf-8"))
            except Exception:
                self._state = {}
        self._state.setdefault("replied", {})  # talker_id -> 最后回复的消息 ts
        self._state.setdefault("last_reply_at", {})  # talker_id -> 本地时间戳

    def _save_state(self):
        try:
            self._state_file.write_text(
                json.dumps(self._state, ensure_ascii=False), "utf-8"
            )
        except Exception as e:
            logger.error(f"[bili_dm] 状态写入失败: {e}")

    def _log(self, msg: str):
        line = f"{time.strftime('%Y-%m-%d %H:%M:%S')} {msg}"
        logger.info(f"[bili_dm] {msg}")
        try:
            self._log_file.parent.mkdir(parents=True, exist_ok=True)
            with open(self._log_file, "a", encoding="utf-8") as f:
                f.write(line + "\n")
        except Exception:
            pass
        self._trim_log()

    def _trim_log(self):
        """按 log_retention_days 裁掉旧日志，最多每小时检查一次。"""
        days = int(self.config.get("log_retention_days", 7) or 0)
        if days <= 0 or time.time() - self._last_trim < 3600:
            return
        self._last_trim = time.time()
        try:
            if not self._log_file.exists():
                return
            cutoff = time.strftime(
                "%Y-%m-%d %H:%M:%S", time.localtime(time.time() - days * 86400)
            )
            lines = self._log_file.read_text("utf-8").splitlines()
            keep = [ln for ln in lines if ln[:19] >= cutoff or not ln[:19].startswith("20")]
            if len(keep) != len(lines):
                self._log_file.write_text("\n".join(keep) + "\n", "utf-8")
        except Exception:
            pass

    # ---------- 主循环 ----------

    def _client(self):
        cookie = (self.config.get("cookie") or "").strip()
        if not cookie:
            return None
        return BiliDM(cookie)

    async def _loop(self):
        interval = max(60, int(self.config.get("poll_interval", 600)))
        while True:
            try:
                await self._tick()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                self._log(f"轮询异常: {e}")
            # 固定节拍太像脚本，加 ±15% 抖动
            await asyncio.sleep(interval * random.uniform(0.85, 1.15))

    def _in_quiet_hours(self) -> bool:
        """静默时段内不轮询，省请求也更像人。格式 '0-8'，支持跨零点 '23-7'。"""
        raw = str(self.config.get("quiet_hours", "") or "").strip()
        if not raw or "-" not in raw:
            return False
        try:
            a, b = raw.split("-", 1)
            start, end = int(a), int(b)
        except ValueError:
            return False
        h = time.localtime().tm_hour
        if start == end:
            return False
        if start < end:
            return start <= h < end
        return h >= start or h < end

    async def _tick(self):
        if self._in_quiet_hours():
            return
        if time.time() < self._backoff_until:
            return
        client = self._client()
        if not client or not client.ready:
            return
        async with aiohttp.ClientSession() as session:
            r = await client.sessions(session)
            if r.get("code") != 0:
                code = r.get("code")
                if code == -509:
                    mins = int(self.config.get("backoff_minutes", 60))
                    self._backoff_until = time.time() + mins * 60
                    self._log(
                        f"会话列表被限流 code=-509，静默 {mins} 分钟后再试"
                    )
                else:
                    self._log(
                        f"会话列表返回异常 code={code} msg={r.get('message')}"
                    )
                return
            data = r.get("data") or {}
            lst = data.get("session_list") or []

            # 首轮只记录基线，避免开机就把历史私信全回一遍
            if not self._state.get("baseline_done"):
                for s in lst:
                    t = s.get("talker_id")
                    lm = s.get("last_msg") or {}
                    if t:
                        self._state["replied"][str(int(t))] = lm.get("timestamp") or 0
                self._state["baseline_done"] = True
                self._save_state()
                self._log(f"已建立基线：{len(lst)} 个会话，此后只回新私信")
                return

            for s in lst:
                try:
                    await self._handle_session(session, client, s)
                except Exception as e:
                    self._log(f"处理会话 {s.get('talker_id')} 失败: {e}")

    async def _handle_session(self, session, client, s):
        talker = s.get("talker_id")
        if not talker:
            return
        talker = int(talker)
        if self._is_ignored(talker):
            return

        # 用 last_msg 判断，不依赖 unread_count（web 端经常恒为 0）
        last_msg = s.get("last_msg") or {}
        last_ts = int(last_msg.get("timestamp") or 0)
        last_sender = int(last_msg.get("sender_uid") or 0)
        if last_sender == client.uid:
            return  # 最后一条是自己发的，无需回
        if last_ts <= self._state["replied"].get(str(talker), 0):
            return
        if self._in_cooldown(talker):
            return

        r = await client.messages(
            session, talker, size=max(4, int(self.config.get("context_turns", 6)))
        )
        if r.get("code") != 0:
            self._log(f"读会话 {talker} 失败 code={r.get('code')}")
            return
        msgs = (r.get("data") or {}).get("messages") or []
        if not msgs:
            return
        inbox = [m for m in msgs if int(m.get("sender_uid", 0)) != client.uid]
        if not inbox:
            return
        latest = max(inbox, key=lambda m: m.get("timestamp") or 0)
        latest_ts = latest.get("timestamp") or 0
        if self._state["replied"].get(str(talker), 0) >= latest_ts:
            return

        text, img_urls = self._parse_message(latest)
        if not text and not img_urls:
            return
        history = self._format_history(msgs, client.uid)

        # 图片：下载 + 压缩 + 转 base64 data URL（B站图床直链，不需要 cookie）
        images = []
        if img_urls:
            if self.config.get("vision_enable", True):
                for u in img_urls[:IMG_MAX_COUNT]:
                    durl = await self._fetch_image_data_url(session, u)
                    if durl:
                        images.append(durl)
                    else:
                        self._log(f"会话 {talker} 图片获取失败: {u[:80]}")
            else:
                self._log(f"会话 {talker} 收到图片，但看图已关闭")

        if not text and not images:
            self._log(f"会话 {talker} 只有图片且没取到内容，跳过")
            return

        reply = await self._generate(text, history, images)
        if not reply:
            self._log(f"会话 {talker} 生成回复为空，跳过")
            return

        if self._hit_hourly_limit():
            self._log(f"已达每小时上限，跳过 {talker}")
            return

        dry = bool(self.config.get("dry_run", True))
        tag = f"[图×{len(images)}]" if images else ""
        if dry:
            self._log(
                f"[演练] {talker} 收到{tag}: {text[:60] or '(无文字)'} | 拟回复: {reply}"
            )
        else:
            res = await client.send(session, talker, reply)
            if res.get("code") == 0:
                self._log(f"已回复 {talker}{tag}: {reply}")
            else:
                self._log(f"发送失败 {talker} code={res.get('code')} msg={res.get('message')}")
                return
            self._hour_window.append(time.time())

        self._state["replied"][str(talker)] = latest_ts
        self._state["last_reply_at"][str(talker)] = int(time.time())
        self._save_state()

    # ---------- 判定 ----------

    def _is_ignored(self, talker: int) -> bool:
        if talker >= SYSTEM_UID_FLOOR:
            return True
        raw = (self.config.get("ignore_uids") or "").strip()
        if not raw:
            return False
        for x in raw.replace("，", ",").split(","):
            x = x.strip()
            if x and x.isdigit() and int(x) == talker:
                return True
        return False

    def _in_cooldown(self, talker: int) -> bool:
        minutes = int(self.config.get("cooldown_minutes", 10))
        last = self._state["last_reply_at"].get(str(talker), 0)
        return (time.time() - last) < minutes * 60

    def _hit_hourly_limit(self) -> bool:
        cutoff = time.time() - 3600
        self._hour_window = [t for t in self._hour_window if t > cutoff]
        return len(self._hour_window) >= int(self.config.get("max_reply_per_hour", 10))

    # ---------- 消息解析 ----------

    @staticmethod
    def _extract_text(msg: dict) -> str:
        raw = msg.get("content")
        if not raw:
            return ""
        try:
            obj = json.loads(raw)
        except Exception:
            return str(raw)
        if isinstance(obj, dict):
            return (obj.get("content") or "").strip()
        if isinstance(obj, list) and obj:
            first = obj[0]
            if isinstance(first, dict):
                return (first.get("text") or "").strip()
        return ""

    @staticmethod
    def _parse_message(msg: dict):
        """解析一条私信，返回 (文本, 图片URL列表)。只有 msg_type=2 才按图片处理。"""
        raw = msg.get("content")
        if not raw:
            return "", []
        try:
            obj = json.loads(raw)
        except Exception:
            return str(raw).strip(), []

        texts = []
        urls = []

        def walk(node):
            if isinstance(node, list):
                for x in node:
                    walk(x)
                return
            if not isinstance(node, dict):
                return
            for k in ("content", "text"):
                v = node.get(k)
                if isinstance(v, str) and v.strip():
                    texts.append(v.strip())
                    break
            for k in ("origin_url", "url", "img_src", "image_url"):
                v = node.get(k)
                if isinstance(v, str) and v.startswith(("http", "//")):
                    urls.append(v)
            for k in ("image", "img", "pictures", "images"):
                if k in node:
                    walk(node[k])

        walk(obj)

        text = " ".join(dict.fromkeys(texts)).strip()
        # 只有图片消息才采信 url，避免把分享卡片的封面当成用户发的图
        if int(msg.get("msg_type") or 0) != 2:
            urls = []
        urls = list(dict.fromkeys(urls))
        return text, urls

    async def _fetch_image_data_url(self, session, url: str) -> str:
        """下载图片并转成压缩后的 base64 data URL。"""
        if url.startswith("//"):
            url = "https:" + url
        elif url.startswith("http://"):
            url = "https://" + url[len("http://"):]
        if not url.startswith("https://"):
            return ""
        try:
            async with session.get(
                url,
                headers={"User-Agent": UA, "Referer": "https://message.bilibili.com/"},
                timeout=aiohttp.ClientTimeout(total=25),
            ) as r:
                if r.status != 200:
                    logger.warning(f"[bili_dm] 图片 HTTP {r.status}: {url[:90]}")
                    return ""
                raw = await r.read()
        except Exception as e:
            logger.warning(f"[bili_dm] 下载图片失败 {type(e).__name__}: {e} | {url[:90]}")
            return ""
        if not raw or len(raw) > IMG_MAX_BYTES:
            logger.warning(f"[bili_dm] 图片数据异常 size={len(raw)} url={url[:90]}")
            return ""
        try:
            return await asyncio.to_thread(self._to_data_url, raw)
        except Exception as e:
            logger.warning(f"[bili_dm] 图片转换失败 {type(e).__name__}: {e}")
            return ""

    @staticmethod
    def _to_data_url(raw: bytes) -> str:
        from PIL import Image, ImageFile

        # 私信图片偶尔尾部缺几个字节，容错读，别整张丢弃
        ImageFile.LOAD_TRUNCATED_IMAGES = True
        im = Image.open(BytesIO(raw))
        try:
            im.seek(0)
        except Exception:
            pass
        # 透明图垫白底，避免转 JPEG 变黑
        if im.mode in ("RGBA", "LA") or (im.mode == "P" and "transparency" in im.info):
            im = im.convert("RGBA")
            bg = Image.new("RGB", im.size, (255, 255, 255))
            bg.paste(im, mask=im.split()[-1])
            im = bg
        elif im.mode != "RGB":
            im = im.convert("RGB")

        w, h = im.size
        if max(w, h) > IMG_MAX_EDGE:
            im.thumbnail((IMG_MAX_EDGE, IMG_MAX_EDGE), Image.LANCZOS)
        buf = BytesIO()
        im.save(buf, "JPEG", quality=85, optimize=True)
        b64 = base64.b64encode(buf.getvalue()).decode()
        return f"data:image/jpeg;base64,{b64}"

    def _format_history(self, msgs: list, self_uid: int) -> str:
        turns = int(self.config.get("context_turns", 6))
        if turns <= 0:
            return ""
        rows = []
        for m in msgs[-turns:]:
            t = self._extract_text(m)
            if not t and int(m.get("msg_type") or 0) == 2:
                t = "[图片]"
            if not t:
                continue
            who = "我" if int(m.get("sender_uid", 0)) == self_uid else "对方"
            rows.append(f"{who}: {t[:120]}")
        return "\n".join(rows)

    # ---------- 生成 ----------

    def _pick_provider(self, need_vision: bool):
        pid = ""
        if need_vision:
            pid = (self.config.get("vision_provider_id") or "").strip()
        if not pid:
            pid = (self.config.get("provider_id") or "").strip()
        provider = None
        try:
            if pid:
                provider = self.context.get_provider_by_id(pid)
            if provider is None:
                provider = self.context.get_using_provider()
        except Exception as e:
            self._log(f"获取 provider 失败: {e}")
            return None
        return provider

    async def _generate(self, text: str, history: str, images: list = None) -> str:
        images = images or []
        persona = (self.config.get("persona") or "").strip()
        body = (text or "").strip()
        if not body and images:
            body = "（对方发来一张图片，没有配文字）"
        prompt = body
        if history:
            prompt = f"[最近的对话]\n{history}\n\n[对方最新一条]\n{body}"

        provider = self._pick_provider(bool(images))
        if provider is None:
            self._log("没有可用的模型 provider")
            return ""

        resp = None
        if images:
            try:
                resp = await provider.text_chat(
                    prompt=prompt, system_prompt=persona, contexts=[], image_urls=images
                )
            except Exception as e:
                self._log(f"带图调用失败，降级纯文本: {e}")
                resp = None

        if resp is None:
            try:
                resp = await provider.text_chat(
                    prompt=prompt, system_prompt=persona, contexts=[]
                )
            except TypeError:
                resp = await provider.text_chat(prompt=prompt, system_prompt=persona)
            except Exception as e:
                self._log(f"模型调用失败: {e}")
                return ""

        out = getattr(resp, "completion_text", None) or ""
        out = out.strip()
        limit = int(self.config.get("max_reply_chars", 120))
        if len(out) > limit:
            out = out[:limit]
        return out
