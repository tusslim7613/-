import os, io, re, json, time, shutil, asyncio, subprocess, traceback
import aiohttp
import discord
from discord import app_commands
from discord.ext import commands
from dotenv import load_dotenv

try:
    from MyServer import server_on
except ImportError:
    server_on = None

load_dotenv()

# Role เพิ่มเติมที่กดปุ่ม "✅ จบเควสแล้ว" ได้ (ใส่ ID คั่นด้วยลูกน้ำ)
EXTRA_END_QUEST_ROLES = [1390249619325452351, 1409961278981804195]


# ============================================================
# 🗄️ JSON store: config ต่อเซิร์ฟเวอร์ + junkcash
# ============================================================
CONFIG_FILE = "guild_configs.json"
JUNK_CASH_FILE = "junkcash.json"

def _read_json(path: str) -> dict:
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, dict) else {}
    except (OSError, json.JSONDecodeError):
        return {}

def _write_json(path: str, data: dict):
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, ensure_ascii=False)

def get_guild_config(guild_id: int) -> dict:
    return _read_json(CONFIG_FILE).get(str(guild_id), {})

def update_guild_config(guild_id: int, **kwargs):
    configs = _read_json(CONFIG_FILE)
    configs.setdefault(str(guild_id), {}).update(kwargs)
    _write_json(CONFIG_FILE, configs)

def get_junkcash_balance(guild_id: int, user_id: int) -> int:
    return int(_read_json(JUNK_CASH_FILE).get(str(guild_id), {}).get(str(user_id), 0))

def add_junkcash(guild_id: int, user_id: int, amount: int) -> int:
    data = _read_json(JUNK_CASH_FILE)
    guild = data.setdefault(str(guild_id), {})
    guild[str(user_id)] = max(0, int(guild.get(str(user_id), 0)) + int(amount))
    _write_json(JUNK_CASH_FILE, data)
    return guild[str(user_id)]

def clear_junkcash(guild_id: int, user_id: int = None) -> dict:
    """user_id=None → ล้างทั้ง guild (สำรองไฟล์ก่อน); ไม่งั้นตั้งคนเดียวเป็น 0"""
    data = _read_json(JUNK_CASH_FILE)
    gid = str(guild_id)
    if user_id is None:
        backup = f"junkcash_backup_{time.strftime('%Y%m%d_%H%M%S')}.json"
        try:
            _write_json(backup, data.get(gid, {}))
        except OSError:
            backup = None
        cleared = list(data.get(gid, {}))
        data[gid] = {}
        _write_json(JUNK_CASH_FILE, data)
        return {"mode": "guild", "cleared_users": cleared, "backup_file": backup}
    before = int(data.get(gid, {}).get(str(user_id), 0))
    data.setdefault(gid, {})[str(user_id)] = 0
    _write_json(JUNK_CASH_FILE, data)
    return {"mode": "user", "before": before, "backup_file": None}


# ============================================================
# 🛟 Rate limit helpers
# ============================================================
# ⚠️ ถอด "global HTTP guard" เดิมออกแล้ว: discord.py จัดการ 429 ต่อ route เองอยู่แล้ว
# และ guard เดิมไป retry GET /users/@me ตอน login ซ้ำ ๆ ซึ่งยิ่งทำให้โดนบล็อกนานขึ้น
_ERR_LOG = {}

def throttle_error_send(key: str, cooldown: int = 30) -> bool:
    """True = ควรส่งข้อความ error ตอนนี้; False = เพิ่งส่งไป ให้แค่ log"""
    now = time.time()
    if now - _ERR_LOG.get(key, 0.0) < cooldown:
        return False
    _ERR_LOG[key] = now
    return True

async def call_api(func, *args, label: str = "api", retries: int = 2, **kwargs):
    """เรียก API สำคัญ: ถ้าเจอ 429 รอตาม Retry-After แล้วลองใหม่"""
    for attempt in range(retries):
        try:
            return await func(*args, **kwargs)
        except discord.HTTPException as e:
            if e.status != 429 or attempt == retries - 1:
                raise
            try:
                wait = float(e.response.headers.get("Retry-After", 3))
            except (TypeError, ValueError, AttributeError):
                wait = 3.0
            wait = min(max(wait, 1.0), 30.0)
            print(f"[429] {label} รอ {wait:.1f} วินาที แล้วลองใหม่")
            await asyncio.sleep(wait)


# ============================================================
# 🔒 กันรันซ้อนบนเครื่องเดียวกัน
# ============================================================
_INSTANCE_LOCK_FILE = "bot_instance.lock"

def _pid_alive(pid: int) -> bool:
    try:
        import psutil
        return psutil.pid_exists(pid)
    except ImportError:
        if os.name == "nt":      # บน Windows os.kill(pid, 0) จะฆ่าโปรเซสทิ้ง ห้ามใช้
            return False
        try:
            os.kill(pid, 0)
            return True
        except OSError:
            return False

def check_single_instance() -> str:
    try:
        old_pid = -1
        if os.path.exists(_INSTANCE_LOCK_FILE):
            try:
                with open(_INSTANCE_LOCK_FILE, "r", encoding="utf-8") as f:
                    old_pid = int(f.read().strip())
            except (ValueError, OSError):
                pass
        if old_pid > 0 and old_pid != os.getpid() and _pid_alive(old_pid):
            return f"⚠️ พบบอทเก่า PID {old_pid} ยังรันอยู่ — รัน 2 ตัวต่อ token เดียวจะโดน 429 ให้ปิดตัวเก่าก่อน"
        with open(_INSTANCE_LOCK_FILE, "w", encoding="utf-8") as f:
            f.write(str(os.getpid()))
    except OSError:
        pass
    return ""

def list_other_local_bot_pids() -> list:
    """Windows: หา python process ที่รันสคริปต์นี้ซ้ำ (ไม่นับตัวเอง)"""
    if os.name != "nt":
        return []
    try:
        cmd = ("Get-CimInstance Win32_Process | Where-Object { $_.CommandLine -like '*quest_bot_multi_guild*' } "
               "| Select-Object -ExpandProperty ProcessId")
        out = subprocess.run(["powershell", "-NoProfile", "-Command", cmd],
                             capture_output=True, text=True, timeout=8)
        return [int(t) for t in out.stdout.split() if t.isdigit() and int(t) != os.getpid()]
    except Exception:
        return []


# ============================================================
# 🧹 เคลียร์ไฟล์ขยะ (!clean_junk + อัตโนมัติทุก 30 นาที)
# ============================================================
_BOT_DIR = os.path.dirname(os.path.abspath(__file__))
_KEEP_FILE_NAMES = {".env", ".env.example", "guild_configs.json", "quest_bot_multi_guild.py",
                    "quest_bot_STATE.md", "MyServer.py", "requirements.txt"}
_KEEP_SUFFIXES = (".py", ".json", ".md", ".html", ".css", ".js", ".svg", ".toml", ".txt")
_JUNK_FILE_SUFFIXES = (".pyc", ".pyo", ".tmp", ".temp", ".bak", ".old", ".swp", ".log", ".download", ".part")
_SKIP_SCAN_DIRS = {".git", ".skills", ".sessions", "node_modules", "status-marker", "venv", ".venv", "site-packages"}
_CLEANUP_INTERVAL_SEC = 1800

def _dir_size(path: str) -> int:
    total = 0
    for dp, _, fnames in os.walk(path):
        for fname in fnames:
            try:
                total += os.path.getsize(os.path.join(dp, fname))
            except OSError:
                pass
    return total

def clean_junk_files() -> dict:
    files, dirs_removed, freed = [], [], 0
    for root, dirs, fnames in os.walk(_BOT_DIR):
        dirs[:] = [d for d in dirs if d not in _SKIP_SCAN_DIRS]
        for d in list(dirs):
            if d == "__pycache__":
                p = os.path.join(root, d)
                freed += _dir_size(p)
                shutil.rmtree(p, ignore_errors=True)
                dirs_removed.append(os.path.relpath(p, _BOT_DIR))
                dirs.remove(d)
        for fname in fnames:
            low = fname.lower()
            if fname in _KEEP_FILE_NAMES or low.endswith(_KEEP_SUFFIXES) or not low.endswith(_JUNK_FILE_SUFFIXES):
                continue
            p = os.path.join(root, fname)
            try:
                size = os.path.getsize(p)
                os.remove(p)
                files.append(os.path.relpath(p, _BOT_DIR))
                freed += size
            except OSError:
                pass
    return {"files": files, "dirs": dirs_removed, "bytes": freed}


# ============================================================
# 🚨 Error helpers
# ============================================================
def _error_message_for(error: Exception) -> str:
    if isinstance(error, discord.Forbidden):
        return ("⛔ บอทไม่มีสิทธิ์ดำเนินการนี้\n"
                "ตรวจสิทธิ์ในห้อง Forum (คลิกขวาห้อง → Edit Channel → Permissions)")
    if isinstance(error, discord.HTTPException):
        return f"❌ Discord API Error: {error.status} — {error.text}"
    return (f"❌ เกิดข้อผิดพลาด: `{type(error).__name__}`\nรายละเอียด: {str(error)[:200]}\n\n"
            "กรุณาส่งข้อความนี้ (พร้อม log ใน Terminal) ให้ผู้พัฒนา")

async def _safe_reply(interaction: discord.Interaction, msg: str):
    try:
        if interaction.response.is_done():
            await interaction.followup.send(msg, ephemeral=True)
        else:
            await interaction.response.send_message(msg, ephemeral=True)
    except Exception:
        pass

async def _report_error(interaction, error: Exception, key: str, cooldown: int):
    """ใช้ร่วมกันทั้ง View และ Slash Command: log + กันส่ง error ซ้ำ + ไม่ยิงเพิ่มตอนโดน 429"""
    print(f"[Error] {key}: {type(error).__name__}: {error!r}")
    traceback.print_exception(type(error), error, error.__traceback__)
    if isinstance(error, discord.HTTPException) and error.status == 429:
        print("[429] ข้ามการส่งข้อความ error เพื่อไม่ยิง request เพิ่ม — รอแล้วลองใหม่")
        return
    if throttle_error_send(f"{key}:{type(error).__name__}", cooldown):
        await _safe_reply(interaction, _error_message_for(error))

class SafeView(discord.ui.View):
    """View พื้นฐานที่จัดการ error ให้ทุกปุ่ม"""
    async def on_error(self, interaction, error, item):
        await _report_error(interaction, error, f"view:{getattr(item, 'custom_id', '?')}", 30)


# ============================================================
# 🏷️ Helper: Tag / รูปภาพ
# ============================================================
def _pick_forum_tags(forum: discord.ForumChannel) -> list:
    tags = forum.available_tags
    if not tags:
        return []
    pool = [t for t in tags if not getattr(t, "moderated", False)] or tags
    for kw in ["เควส", "quest", "ทั่วไป", "general", "อื่นๆ", "other", "dm", "จอง", "ปกติ"]:
        for tag in pool:
            if kw in tag.name.lower():
                return [tag]
    return [pool[0]]

def _resolve_board_tag(forum: discord.ForumChannel, tag_id: str = None) -> list:
    if tag_id:
        try:
            chosen = discord.utils.get(forum.available_tags, id=int(tag_id))
            if chosen:
                return [chosen]
        except (ValueError, TypeError):
            pass
    return _pick_forum_tags(forum)

async def _load_image_file(url: str = None, content: str = ""):
    """ดาวน์โหลดรูปจาก URL; ถ้าไม่ได้จะต่อ URL ท้าย content (คืน (File|None, content))"""
    if not url:
        return None, content
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(url) as resp:
                if resp.status == 200:
                    return discord.File(io.BytesIO(await resp.read()), filename="quest_image.png"), content
    except Exception:
        pass
    return None, f"{content}\n\n{url}"

async def _get_or_create_forum_tags(forum: discord.ForumChannel, names: list) -> list:
    result, existing = [], {t.name.lower(): t for t in forum.available_tags}
    for name in names:
        key = str(name).lower().strip()
        if not key:
            continue
        if key not in existing:
            try:
                existing[key] = await call_api(forum.create_tag, name=str(name), label="create_tag")
            except (discord.Forbidden, discord.HTTPException):
                continue
        result.append(existing[key])
    return result[:5]

def _find_matching_tag(forum: discord.ForumChannel, target: str):
    """หา Tag ที่ตรง/ใกล้เคียงชื่อ (ไม่สร้างใหม่)"""
    key = target.lower().strip()
    tags = forum.available_tags
    for check in (lambda n: n == key, lambda n: n.startswith(key)):
        for t in tags:
            if check(t.name.lower().strip()):
                return t
    for kw in ["จบเควส", "จบ", "เควสแล้ว", "จบแล้ว", "complete", "done", "finished"]:
        for t in tags:
            if kw in t.name.lower():
                return t
    return None


# ============================================================
# 🛡️ สิทธิ์
# ============================================================
def _dm_role_id(interaction) -> int:
    return int(get_guild_config(interaction.guild_id).get("dm_role_id") or 0)

def _is_dm_user(interaction) -> bool:
    rid = _dm_role_id(interaction)
    return bool(rid) and any(r.id == rid for r in getattr(interaction.user, "roles", []))

def is_dm_role():
    async def predicate(interaction: discord.Interaction) -> bool:
        if not _dm_role_id(interaction):
            raise app_commands.CheckFailure("เซิร์ฟเวอร์นี้ยังไม่ได้ตั้งค่า DM Role — ให้ผู้ดูแลใช้คำสั่ง /setup ก่อน")
        return _is_dm_user(interaction)
    return app_commands.check(predicate)

def _is_booking_owner(interaction) -> bool:
    for line in (interaction.message.content or "").split("\n"):
        if "**ผู้เล่นที่จอง:**" in line:
            m = re.search(r"<@(\d+)>", line)
            return bool(m and m.group(1) == str(interaction.user.id))
    return False

def _has_extra_end_role(interaction) -> bool:
    return any(r.id in EXTRA_END_QUEST_ROLES for r in getattr(interaction.user, "roles", []))


# ============================================================
# 🛠️ แก้ไขเวลา / จบเควส
# ============================================================
class EditTimeModal(discord.ui.Modal, title="เลื่อน / แก้ไขเวลา"):
    new_schedule = discord.ui.TextInput(
        label="ระบุวันและเวลาใหม่", placeholder="เช่น 02/12/26 21.00",
        style=discord.TextStyle.short, required=True, max_length=50,
    )

    async def on_submit(self, interaction: discord.Interaction):
        await interaction.response.defer(ephemeral=True)
        message, thread = interaction.message, interaction.channel
        t = self.new_schedule.value.strip()

        lines = [f"🗓️ **วันเวลาที่สะดวก:** {t}" if l.startswith("🗓️ **วันเวลาที่สะดวก:**") else l
                 for l in (message.content or "").split("\n")
                 if not l.startswith("✏️ **แก้ไขเวลาล่าสุด:**")]
        lines.append(f"✏️ **แก้ไขเวลาล่าสุด:** {t} (โดย {interaction.user.display_name})")
        try:
            await call_api(message.edit, content="\n".join(lines), label="edit booking message")
        except Exception as e:
            await interaction.followup.send(f"❌ เกิดข้อผิดพลาดในการอัปเดต: {e}", ephemeral=True)
            return

        # อัปเดต [เวลา] นำหน้าชื่อกระทู้ (รักษา prefix [✅ จบแล้ว] ไว้)
        if isinstance(thread, discord.Thread):
            raw = thread.name or ""
            done = re.match(r"^\[✅ จบแล้ว\]\s*", raw)
            rest = raw[done.end():] if done else raw
            rest = re.sub(r"^\[[^\[\]]*\]\s*", "", rest, count=1)
            new_name = f"{done.group(0) if done else ''}[{t}] {rest}"[:100]
            if new_name != raw:
                try:
                    await call_api(thread.edit, name=new_name, label="rename thread (edit time)")
                except Exception:
                    pass

        await interaction.followup.send(
            "✅ แก้ไขเวลานัดหมายเรียบร้อยแล้ว!\n💡 สามารถแก้ไขได้อีกครั้งได้ตลอดเลยครับ", ephemeral=True)

class EditTimeView(SafeView):
    def __init__(self):
        super().__init__(timeout=None)

    @discord.ui.button(label="⏳ เลื่อน/แก้ไขเวลา", style=discord.ButtonStyle.primary, custom_id="quest:edit_time")
    async def edit_time_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not (_is_dm_user(interaction) or _is_booking_owner(interaction)):
            await interaction.response.send_message(
                "❌ คุณไม่ใช่ผู้จองเควสนี้ หรือไม่ใช่ DM ไม่สามารถแก้ไขเวลาได้ครับ", ephemeral=True)
            return
        await interaction.response.send_modal(EditTimeModal())

    @discord.ui.button(label="✅ จบเควสแล้ว", style=discord.ButtonStyle.success, custom_id="quest:end_quest")
    async def end_quest_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not (_is_dm_user(interaction) or _is_booking_owner(interaction) or _has_extra_end_role(interaction)):
            await interaction.response.send_message(
                "❌ ปุ่มนี้ใช้ได้เฉพาะ DM, ผู้จองเควส, หรือผู้มีสิทธิ์เท่านั้น", ephemeral=True)
            return
        await interaction.response.defer(ephemeral=False)
        thread = interaction.channel

        forum = getattr(thread, "parent", None)
        if isinstance(forum, discord.ForumChannel):
            end_tag = _find_matching_tag(forum, "✅ จบเควสแล้ว")
            tags = list(getattr(thread, "applied_tags", []) or [])
            if end_tag and end_tag.id not in {t.id for t in tags}:
                try:
                    await call_api(thread.edit, applied_tags=(tags + [end_tag])[:5], label="thread tags (end quest)")
                except Exception:
                    pass

        if not thread.name.startswith("[✅ จบแล้ว]"):
            try:
                await call_api(thread.edit, name=f"[✅ จบแล้ว] {thread.name}"[:100], label="rename thread (end quest)")
            except Exception:
                pass

        await interaction.followup.send("✅ **เควสจบเรียบร้อยแล้ว!** ขอบคุณที่ร่วมเล่นครับ 🎉", ephemeral=False)


# ============================================================
# 🧩 Modal กรอกวันเวลา + ตัวเลือก Tag ตอนจอง
# ============================================================
class BookingModal(discord.ui.Modal, title="จองเควส"):
    schedule = discord.ui.TextInput(
        label="วันเวลาที่สะดวก (ไม่บังคับ — ปล่อยว่างได้)",
        placeholder="เช่น 01/12/26 20.00 (ปล่อยว่างได้ถ้ายังไม่แน่ใจ)",
        style=discord.TextStyle.short, required=False, max_length=50,
    )

    def __init__(self, title_: str, description: str, level: str, image_url: str = None, selected_tags: list = None):
        super().__init__()
        self.quest_title, self.quest_description = title_, description
        self.recommended_level, self.image_url = level, image_url
        self.selected_tags = selected_tags or []

    async def on_submit(self, interaction: discord.Interaction):
        join_forum_id = get_guild_config(interaction.guild_id).get("quest_join_forum_id")
        if not join_forum_id:
            await interaction.response.send_message(
                "❌ เซิร์ฟเวอร์นี้ยังไม่ได้ตั้งค่าห้อง Join เควส — ให้ผู้ดูแลใช้คำสั่ง /setup ก่อน", ephemeral=True)
            return
        join_forum = interaction.client.get_channel(int(join_forum_id))
        if not isinstance(join_forum, discord.ForumChannel):
            await interaction.response.send_message(
                "❌ ห้อง Join เควสที่ตั้งค่าไว้ไม่ถูกต้อง (ต้องเป็น Forum Channel)", ephemeral=True)
            return

        await interaction.response.defer(ephemeral=True)
        sched = (self.schedule.value or "").strip()
        content = (
            f"📥 **บันทึกการจองเควส:** {self.quest_title}\n"
            f"━━━━━━━━━━━━━━━━━━━━━━\n"
            f"🙋 **ผู้เล่นที่จอง:** {interaction.user.mention}\n"
            f"🗓️ **วันเวลาที่สะดวก:** {sched or '⏳ ยังไม่ระบุเวลา (จะแจ้งภายหลัง)'}\n"
            f"⚔️ **เลเวลที่แนะนำ:** {self.recommended_level}\n\n"
            f"📜 **รายละเอียดเควส:**\n{self.quest_description}"
        )
        file_to_send, content = await _load_image_file(self.image_url, content)

        prefix = f"[{sched}] " if sched else ""
        kwargs = {
            "name": f"{prefix}{self.quest_title} - {interaction.user.display_name}"[:100],
            "content": content[:2000],
            "allowed_mentions": discord.AllowedMentions(users=[interaction.user]),
            "view": EditTimeView(),
        }
        tags = (await _get_or_create_forum_tags(join_forum, self.selected_tags)) if self.selected_tags else []
        tags = tags or _pick_forum_tags(join_forum)
        if tags:
            kwargs["applied_tags"] = tags
        if file_to_send:
            kwargs["file"] = file_to_send

        await call_api(join_forum.create_thread, label="create booking thread", **kwargs)
        await interaction.followup.send("✅ ส่งคำขอจองเควสสำเร็จแล้ว! รอ DM ติดต่อกลับได้เลย", ephemeral=True)

QUEST_TYPE_OPTIONS = ["One Shot", "Short Adventure"]
PAYMENT_OPTIONS = ["Donation", "Payment"]
TIER_OPTIONS = ["Lv. 1-4", "Lv. 5-10", "Lv. 11-16", "Lv. 17-20"]

class TagSelectView(SafeView):
    def __init__(self, title_: str, description: str, level: str, image_url: str = None):
        super().__init__(timeout=300)
        self.args = (title_, description, level, image_url)
        self.selected_tags = []
        for placeholder, options, cid in (
            ("1. ประเภทเควส: One Shot / Short Adventure", QUEST_TYPE_OPTIONS, "quest:tag_type"),
            ("2. Payment: Donation / Payment", PAYMENT_OPTIONS, "quest:tag_payment"),
            ("3. Level: Lv. 1-4 / Lv. 5-10 / Lv. 11-16 / Lv. 17-20", TIER_OPTIONS, "quest:tag_tier"),
        ):
            sel = discord.ui.Select(placeholder=placeholder, custom_id=cid, min_values=1, max_values=1,
                                    options=[discord.SelectOption(label=o, value=o) for o in options])
            sel.callback = lambda i, s=sel: self._confirm_tag(i, s)
            self.add_item(sel)
        nxt = discord.ui.Button(label="ถัดไป → กรอกเวลา", style=discord.ButtonStyle.primary, custom_id="quest:tag_next")
        nxt.callback = self._next
        self.add_item(nxt)

    async def _confirm_tag(self, interaction: discord.Interaction, select: discord.ui.Select):
        self.selected_tags.append(select.values[0])
        select.placeholder, select.disabled = f"✅ {select.values[0]}", True
        await interaction.response.edit_message(view=self)

    async def _next(self, interaction: discord.Interaction):
        if len(self.selected_tags) < 3:
            await interaction.response.send_message(
                f"⚠️ ยังเลือกไม่ครบ ({len(self.selected_tags)}/3 หัวข้อ) กรุณาแตะเลือกให้ครบทั้ง 3 ช่องก่อน", ephemeral=True)
            return
        await interaction.response.send_modal(BookingModal(*self.args, selected_tags=self.selected_tags))


# ============================================================
# 🟩 ปุ่ม "จองเควสนี้" ในกระดานเควส
# ============================================================
class BookingView(SafeView):
    def __init__(self):
        super().__init__(timeout=None)

    @discord.ui.button(label="จองเควสนี้", style=discord.ButtonStyle.success, custom_id="quest:book")
    async def book_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        message = interaction.message
        content = message.content or ""
        title_, level, desc = "ไม่ทราบชื่อเควส", "ไม่ระบุ", "-"

        for line in content.split("\n"):
            if line.startswith("📌 **เควส:**"):
                title_ = line.replace("📌 **เควส:**", "").strip()
            elif line.startswith("⚔️ **เลเวลที่แนะนำ:**"):
                level = line.replace("⚔️ **เลเวลที่แนะนำ:**", "").strip()
        if "📜 **รายละเอียด:**" in content:
            desc_lines = content.split("📜 **รายละเอียด:**")[1].strip().split("\n")
            if desc_lines and desc_lines[-1].startswith(("http://", "https://")):
                desc_lines.pop()
            desc = "\n".join(desc_lines).strip()

        last_line = content.split("\n")[-1].strip()
        image_url = message.attachments[0].url if message.attachments else (
            last_line if last_line.startswith(("http://", "https://")) else None)

        if not get_guild_config(interaction.guild_id).get("quest_join_forum_id"):
            await interaction.response.send_message(
                "❌ เซิร์ฟเวอร์นี้ยังไม่ได้ตั้งค่าห้อง Join เควส — ให้ผู้ดูแลใช้คำสั่ง /setup ก่อน", ephemeral=True)
            return
        await interaction.response.send_message(
            "📋 **ขั้นตอนที่ 1/2: เลือก Tag สำหรับเควสนี้**\n"
            "แตะเลือกให้ครบทั้ง 3 ช่อง แล้วกดปุ่ม **'ถัดไป → กรอกเวลา'**",
            view=TagSelectView(title_, desc, level, image_url), ephemeral=True)


# ============================================================
# 🤖 ตัวบอทหลัก
# ============================================================
async def _cleanup_tick():
    r = clean_junk_files()
    if r["files"] or r["dirs"]:
        print(f"[AutoClean] ลบ {len(r['files'])} ไฟล์ / {len(r['dirs'])} โฟลเดอร์ คืน {r['bytes'] / 1048576:.2f} MB")

async def _periodic_loop(name: str, interval: int, initial_delay: int, tick):
    await bot.wait_until_ready()
    await asyncio.sleep(initial_delay)
    while not bot.is_closed():
        try:
            await tick()
        except Exception as e:
            print(f"[{name}] ข้ามรอบนี้: {e!r}")
        await asyncio.sleep(interval)

class QuestBot(commands.Bot):
    def __init__(self):
        intents = discord.Intents.default()
        intents.message_content = True   # ต้องเปิดใน Developer Portal ด้วย (ใช้กับ !sync)
        super().__init__(command_prefix="!", intents=intents)

    async def setup_hook(self):
        self.add_view(BookingView())
        self.add_view(EditTimeView())
        self.loop.create_task(_periodic_loop("AutoClean", _CLEANUP_INTERVAL_SEC, 5, _cleanup_tick))

    async def on_ready(self):
        for warn in (check_single_instance(),):
            if warn:
                print(warn)
        others = list_other_local_bot_pids()
        if others:
            print(f"⚠️ พบ python process ที่รันสคริปต์เดียวกัน PID {others} — ปิดตัวเก่าก่อน")
        print(f"✅ ล็อกอินแล้วในชื่อ {self.user} (ID: {self.user.id}) | เซิร์ฟเวอร์: {len(self.guilds)}")
        print("✅ Admin ใช้ /setup ตั้งค่าในแต่ละเซิร์ฟเวอร์ แล้วพิมพ์ !sync")

bot = QuestBot()


# ============================================================
# 🔧 คำสั่งสำหรับ Owner
# ============================================================
@bot.command()
@commands.is_owner()
async def sync(ctx):
    try:
        bot.tree.copy_global_to(guild=ctx.guild)
        synced = await call_api(bot.tree.sync, guild=ctx.guild, label="tree.sync")
        await ctx.send(f"🔄 ซิงค์ Slash Commands ลงเซิร์ฟเวอร์ '{ctx.guild.name}' สำเร็จจำนวน {len(synced)} คำสั่ง")
    except Exception as e:
        await ctx.send(f"❌ เกิดข้อผิดพลาดในการซิงค์: {e}")

@bot.command()
@commands.is_owner()
async def clear_sync(ctx):
    try:
        await ctx.send("🧹 กำลังล้าง Slash Command เก่าทั้งหมด...")
        bot.tree.clear_commands(guild=ctx.guild)
        await call_api(bot.tree.sync, guild=ctx.guild, label="tree.clear_sync")
        bot.tree.copy_global_to(guild=ctx.guild)
        synced = await call_api(bot.tree.sync, guild=ctx.guild, label="tree.sync")
        await ctx.send(f"✅ ล้างและซิงค์ใหม่สำเร็จ จำนวน {len(synced)} คำสั่ง\n"
                       "⏳ รอประมาณ 1-2 นาทีให้ Discord อัปเดต")
    except Exception as e:
        await ctx.send(f"❌ เกิดข้อผิดพลาด: {e}")

@bot.command(name="clean_junk", aliases=["clear_junk", "clean"])
@commands.is_owner()
async def clean_junk(ctx):
    """ลบไฟล์ขยะ: __pycache__, .pyc/.bak/.tmp/.log ฯลฯ (ไม่แตะ .env/config/โค้ด)"""
    await ctx.send("🧹 กำลังตรวจไฟล์ขยะในโฟลเดอร์บอท...")
    r = clean_junk_files()
    if not r["files"] and not r["dirs"]:
        await ctx.send("✅ ไม่พบไฟล์ขยะ — โฟลเดอร์บอทสะอาดอยู่แล้ว")
        return
    lines = []
    if r["dirs"]:
        more = f" ...และอีก {len(r['dirs']) - 10} โฟลเดอร์" if len(r["dirs"]) > 10 else ""
        lines.append(f"📁 ลบโฟลเดอร์ {len(r['dirs'])}: {', '.join(r['dirs'][:10])}{more}")
    if r["files"]:
        more = f" ...และอีก {len(r['files']) - 15} ไฟล์" if len(r["files"]) > 15 else ""
        lines.append(f"📄 ลบไฟล์ {len(r['files'])}: {', '.join(os.path.basename(f) for f in r['files'][:15])}{more}")
    lines.append(f"💾 คืนพื้นที่ประมาณ {r['bytes'] / 1048576:.2f} MB")
    await ctx.send("🧹 เคลียร์ไฟล์ขยะเสร็จแล้ว:\n" + "\n".join(lines))


# ============================================================
# ⚙️ /setup, /show_config
# ============================================================
@bot.tree.command(name="setup", description="ตั้งค่าบอท Quest สำหรับเซิร์ฟเวอร์นี้ (เฉพาะผู้ดูแล)")
@app_commands.describe(quest_join_forum="เลือกห้อง Forum ที่ใช้เป็น 'ห้อง Join เควส'",
                       dm_role="เลือก Role ที่เป็นคนคุมเควส (DM)")
@app_commands.checks.has_permissions(manage_guild=True)
@app_commands.guild_only()
async def setup(interaction: discord.Interaction, quest_join_forum: discord.ForumChannel, dm_role: discord.Role):
    update_guild_config(interaction.guild_id, quest_join_forum_id=quest_join_forum.id, dm_role_id=dm_role.id)
    await interaction.response.send_message(
        f"✅ ตั้งค่าเซิร์ฟเวอร์เรียบร้อยแล้ว!\n\n📌 **ห้อง Join เควส:** {quest_join_forum.mention}\n"
        f"👑 **DM Role:** {dm_role.mention}\n\nตอนนี้สามารถใช้ /create_quest และระบบจองเควสได้แล้วครับ",
        ephemeral=True)

@bot.tree.command(name="show_config", description="แสดงการตั้งค่าบอทของเซิร์ฟเวอร์นี้ (เฉพาะผู้ดูแล)")
@app_commands.checks.has_permissions(manage_guild=True)
@app_commands.guild_only()
async def show_config(interaction: discord.Interaction):
    config = get_guild_config(interaction.guild_id)
    if not config:
        await interaction.response.send_message("⚠️ เซิร์ฟเวอร์นี้ยังไม่ได้ตั้งค่า — ให้ใช้คำสั่ง /setup ก่อน", ephemeral=True)
        return
    fid, rid = config.get("quest_join_forum_id"), config.get("dm_role_id")
    forum = interaction.client.get_channel(int(fid)) if fid else None
    role = interaction.guild.get_role(int(rid)) if rid else None
    await interaction.response.send_message(
        "📋 **การตั้งค่าปัจจุบันของเซิร์ฟเวอร์นี้:**\n\n"
        f"📌 ห้อง Join เควส: {forum.mention if forum else '❌ ไม่พบห้อง (ตั้งค่าใหม่ด้วย /setup)'}\n"
        f"👑 DM Role: {role.mention if role else '❌ ไม่พบ Role (ตั้งค่าใหม่ด้วย /setup)'}",
        ephemeral=True)


# ============================================================
# 💵 junkcash
# ============================================================
@bot.tree.command(name="junkcash", description="ดูยอด junkcash ของตัวเองหรือผู้อื่น")
@app_commands.describe(user="เลือกผู้ใช้ที่จะดู (เว้นว่าง = ตัวเอง)")
@app_commands.guild_only()
async def junkcash_balance(interaction: discord.Interaction, user: discord.User = None):
    target = user or interaction.user
    await interaction.response.send_message(
        f"💵 {target.mention} มี junkcash: **{get_junkcash_balance(interaction.guild_id, target.id):,}**", ephemeral=True)

@bot.tree.command(name="junkcash_add", description="ปรับยอด junkcash ของผู้ใช้ (แอดมิน)")
@app_commands.describe(user="ผู้ใช้ที่จะปรับ", amount="จำนวนบวกหรือลบ เช่น 50 หรือ -20")
@app_commands.checks.has_permissions(manage_guild=True)
@app_commands.guild_only()
async def junkcash_add(interaction: discord.Interaction, user: discord.User, amount: int):
    new_balance = add_junkcash(interaction.guild_id, user.id, amount)
    await interaction.response.send_message(f"✅ ปรับยอดของ {user.mention} เป็น **{new_balance:,}** junkcash", ephemeral=True)

@bot.tree.command(name="clear_junkcash", description="เคลียร์ยอด junkcash (ล้างทั้งเซิร์ฟเวอร์จะ backup ก่อน)")
@app_commands.describe(user="เลือกเพื่อล้างเฉพาะคนนี้; เว้นว่าง = ล้างทั้งเซิร์ฟเวอร์")
@app_commands.checks.has_permissions(manage_guild=True)
@app_commands.guild_only()
async def clear_junkcash_cmd(interaction: discord.Interaction, user: discord.User = None):
    await interaction.response.defer(ephemeral=True)
    r = clear_junkcash(interaction.guild_id, user.id if user else None)
    if r["mode"] == "guild":
        msg = f"🧹 เคลียร์ junkcash ทั้งเซิร์ฟเวอร์แล้ว ({len(r['cleared_users'])} ผู้ใช้)"
        if r.get("backup_file"):
            msg += f"\n💾 สำรองข้อมูลเดิมไว้ที่ `{r['backup_file']}` ในโฟลเดอร์บอท"
    else:
        msg = f"🧹 ตั้งยอด junkcash ของ {user.mention} เป็น 0 (เดิม {r['before']:,})"
    await interaction.followup.send(msg, ephemeral=True)


# ============================================================
# 🧙 /create_quest
# ============================================================
async def autocomplete_quest_tags(interaction: discord.Interaction, current: str):
    board = getattr(interaction.namespace, "quest_board", None)
    # ใน autocomplete ค่าที่ได้เป็นอ็อบเจ็กต์ย่อ จึงดึงห้องจริงจาก ID
    forum = interaction.client.get_channel(board.id) if board else None
    if not isinstance(forum, discord.ForumChannel):
        return []
    tags = [t for t in forum.available_tags if current.lower() in t.name.lower()]
    return [app_commands.Choice(name=t.name[:100], value=str(t.id)) for t in tags[:25]]

@bot.tree.command(name="create_quest", description="สร้างเควสใหม่บนกระดานเควสพร้อมรูปภาพ (เฉพาะ DM)")
@app_commands.describe(
    quest_board="เลือกห้อง Forum กระดานเควสที่ต้องการลง (เช่น Tier 1, Tier 2 ฯลฯ)",
    title="ชื่อเควส",
    dm_name="ชื่อ DM ที่คุมเควสนี้ (พิมพ์ชื่อเองได้เลย)",
    description="คำอธิบายเควส",
    max_players="จำนวนผู้เล่นที่รับ",
    recommended_level="ระดับเลเวลที่แนะนำ (เช่น เลเวล 3, หรือ 1-4)",
    quest_tag="เลือก Tag สำหรับกระทู้นี้ (ไม่ใส่ก็ได้ บอทจะเลือกอัตโนมัติ)",
    image_file="อัปโหลดรูปภาพโดยตรง (ลากรูปใส่ช่องนี้)",
    image_url="หรือ วางลิงก์รูปภาพเว็บนอก (เช่น https://...)",
)
@app_commands.autocomplete(quest_tag=autocomplete_quest_tags)
@app_commands.guild_only()
@is_dm_role()
async def create_quest(
    interaction: discord.Interaction,
    quest_board: discord.ForumChannel,
    title: app_commands.Range[str, 1, 90],
    dm_name: app_commands.Range[str, 1, 100],
    description: app_commands.Range[str, 1, 1500],
    max_players: app_commands.Range[int, 1, 20],
    recommended_level: app_commands.Range[str, 1, 20],
    quest_tag: str = None,
    image_file: discord.Attachment = None,
    image_url: str = None,
):
    await interaction.response.defer(ephemeral=True)
    content = (
        f"📌 **เควส:** {title}\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n"
        f"👥 **รับผู้เล่น:** {max_players} คน\n"
        f"⚔️ **เลเวลที่แนะนำ:** {recommended_level}\n"
        f"👑 **DM:** {dm_name}\n\n"
        f"📜 **รายละเอียด:**\n{description}"
    )

    file_to_send = None
    if image_file:
        if image_file.filename.lower().endswith((".png", ".jpg", ".jpeg", ".gif", ".webp")):
            file_to_send = await image_file.to_file()
    elif image_url and image_url.startswith(("http://", "https://")):
        file_to_send, content = await _load_image_file(image_url, content)

    kwargs = {"name": title, "content": content[:2000], "view": BookingView()}
    tags = _resolve_board_tag(quest_board, quest_tag)
    if tags:
        kwargs["applied_tags"] = tags
    if file_to_send:
        kwargs["file"] = file_to_send

    await call_api(quest_board.create_thread, label="create quest thread", **kwargs)
    await interaction.followup.send(f"✅ สร้างเควสในห้อง {quest_board.mention} เรียบร้อยแล้ว", ephemeral=True)


# ============================================================
# 🚨 Error Handler ของ Slash Command
# ============================================================
@bot.tree.error
async def on_app_command_error(interaction: discord.Interaction, error: app_commands.AppCommandError):
    original = getattr(error, "original", error)
    name = getattr(interaction.command, "name", "?")

    if isinstance(error, app_commands.MissingRole):
        msg = "⛔ คุณไม่มีสิทธิ์ใช้คำสั่งนี้"
    elif isinstance(error, app_commands.MissingPermissions):
        msg = "⛔ คำสั่งนี้ใช้ได้เฉพาะผู้ดูแลเซิร์ฟเวอร์ (มีสิทธิ์ Manage Server) เท่านั้น"
    elif isinstance(error, app_commands.CheckFailure):
        msg = f"⛔ {error}"
    else:
        await _report_error(interaction, original, f"cmd:{name}", 60)
        return
    await _safe_reply(interaction, msg)


# ============================================================
# 🚀 เริ่มรันบอท
# ============================================================
async def run_bot(token: str):
    """ถ้า login โดน 429 (IP ถูกบล็อก) → รอนาน ๆ แล้วลองใหม่ ไม่ยิงถี่และไม่ปล่อยให้ host รีสตาร์ทวนซ้ำ"""
    wait = 900  # เริ่มที่ 15 นาที เพิ่มเป็นสองเท่า สูงสุด 1 ชั่วโมง
    async with bot:
        while True:
            try:
                await bot.start(token)
                return
            except discord.HTTPException as e:
                if e.status != 429:
                    raise
                print(f"🚫 Login โดน 429 (IP/โฮสต์ถูกบล็อกชั่วคราว) — รอ {wait // 60} นาทีแล้วลองใหม่ "
                      "(ถ้าเป็นโฮสต์ฟรี/ใช้ IP ร่วม ให้ย้ายไปรันที่อื่น)")
                await asyncio.sleep(wait)
                wait = min(wait * 2, 3600)

if __name__ == "__main__":
    token = os.getenv("DISCORD_TOKEN")
    if not token:
        print("❌ ไม่พบ DISCORD_TOKEN ในไฟล์ .env")
    else:
        if server_on:
            server_on()
        try:
            asyncio.run(run_bot(token))
        except KeyboardInterrupt:
            pass
