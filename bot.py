import os
import json
import re
import io
import time
import asyncio
import traceback
import subprocess
import aiohttp
import discord
import discord.http as discord_http
from discord import app_commands
from discord.ext import commands
from dotenv import load_dotenv

# พยายามนำเข้า MyServer (ถ้าไม่มีไฟล์นี้ก็ทำงานได้ตามปกติ)
try:
    from MyServer import server_on
    HAS_MYSERVER = True
except ImportError:
    HAS_MYSERVER = False

load_dotenv()

# ============================================================
# ⚙️ ส่วนตั้งค่า Role พิเศษเพิ่มเติม
# ============================================================
# หากต้องการให้ Role อื่นกดปุ่ม "✅ จบเควสแล้ว" ได้ด้วย ให้เอา ID Role มาใส่ในวงเล็บนี้ (คั่นด้วยลูกน้ำ)
# เช่น [112233445566, 998877665544]
EXTRA_END_QUEST_ROLES = [1390249619325452351, 1409961278981804195]


# ============================================================
# 🗄️ ระบบจัดการการตั้งค่าต่อเซิร์ฟเวอร์ (Multi-Guild Config)
# ============================================================
CONFIG_FILE = "guild_configs.json"

def load_configs() -> dict:
    if os.path.exists(CONFIG_FILE):
        try:
            with open(CONFIG_FILE, "r", encoding="utf-8") as f:
                return json.load(f)
        except (json.JSONDecodeError, IOError):
            return {}
    return {}

def save_configs(configs: dict):
    with open(CONFIG_FILE, "w", encoding="utf-8") as f:
        json.dump(configs, f, indent=2, ensure_ascii=False)

def get_guild_config(guild_id: int) -> dict:
    return load_configs().get(str(guild_id), {})

def update_guild_config(guild_id: int, **kwargs):
    configs = load_configs()
    gid = str(guild_id)
    if gid not in configs:
        configs[gid] = {}
    configs[gid].update(kwargs)
    save_configs(configs)


# ============================================================
# 🛟 กัน Rate Limit 429 (Too Many Requests / Global Rate Limit)
# ============================================================
# Discord แบ่ง 429 เป็น 2 แบบ:
#  - ต่อ route (ห้อง/ปุ่มเดียว) discord.py จัดการ Retry-After ให้เองอยู่แล้ว
#  - global (ทั้งบอทเกินเพดานรวม) discord.py จะยก HTTPException ทันที ไม่รอเอง
#    ซึ่งตรงกับ error log "exceeding global rate limits"
# ชุดกลไกตรงนี้:
#   1) _install_global_http_guard() ครอบทุก request ที่ออกจาก HTTPClient
#      — เว้นจังหวะกัน burst และ retry บน global 429 ตาม retry_after
#   2) call_api() wrapper log สำหรับจุดสำคัญ (retry จริงทำที่ global guard แล้ว)
#   3) throttle_error_send() กัน error handler ส่งข้อความซ้ำเป็นชุด ๆ
# สาเหตุที่เจอบ่อย: รันบอทพร้อมกันหลายตัวด้วย token เดียวกัน,
# กด !sync/!clear_sync รัว, ปุ่มกดซ้ำจน error ส่งข้อความซ้ำ, burst การสร้างกระทู้/tag
_RL_SEND_LOG = {}

# --- จังหวะ global request guard ---
_HTTP_GAP = 0.10           # วินาทีขั้นต่ำระหว่าง request (ประมาณไม่เกิน 10 req/s)
_HTTP_CONCURRENCY = 6      # request พร้อมกันสูงสุดต่อครั้ง
_HTTP_429_RETRIES = 5      # จำนวนครั้งลองใหม่เมื่อเจอ 429 global
_LAST_HTTP_TS = 0.0
_http_sem = asyncio.Semaphore(_HTTP_CONCURRENCY)
_http_gap_lock = asyncio.Lock()

# --- สถิติ request แบบเบา: ดูว่าจุดไหนยิงถี่ตอนโดน 429 (พิมพ์ทุก 60 วินาที) ---
_RL_STATS = {"total": 0, "err429": 0, "routes": {}}

def _rl_record(label: str, hit429: bool = False):
    _RL_STATS["total"] += 1
    if hit429:
        _RL_STATS["err429"] += 1
    _RL_STATS["routes"][label] = _RL_STATS["routes"].get(label, 0) + 1


async def call_api(func, *args, label: str = "api", retries: int = 1, **kwargs):
    """Wrapper สำหรับจุดสำคัญ (log ชัดเจน); การ retry 429 จริงทำที่ global HTTP guard"""
    for attempt in range(max(1, retries)):
        try:
            return await func(*args, **kwargs)
        except discord.HTTPException as e:
            if getattr(e, "status", None) == 429 and attempt < retries - 1:
                retry_after = getattr(e, "retry_after", None)
                wait = min(max(float(retry_after) if retry_after is not None else 3.0, 1.0), 30.0)
                print(f"[429] {label} รอ {wait:.1f} วินาที แล้วลองใหม่ (ครั้งที่ {attempt + 1}/{retries})")
                await asyncio.sleep(wait)
                continue
            raise

def throttle_error_send(key: str, cooldown: int = 30) -> bool:
    """คืน True ถ้าควรส่งข้อความ error นี้ตอนนี้; False = เพิ่งส่งไปเมื่อเร็ว ๆ ให้แค่ log ใน Terminal"""
    now = time.time()
    last = _RL_SEND_LOG.get(key, 0.0)
    if now - last < cooldown:
        return False
    _RL_SEND_LOG[key] = now
    return True


def _install_global_http_guard() -> None:
    """ครอบ discord.http.HTTPClient.request ทุกเมธอด:
    - เว้นระยะห่างระหว่าง request เพื่อกัน burst ที่ชน global limit
    - เจอ 429 (รวม global) จะนอนตาม retry_after แล้วลองใหม่ ไม่ยก error ทันที"""
    try:
        client_cls = discord_http.HTTPClient
        original_request = client_cls.request
    except AttributeError:
        print("[RateLimit] ไม่พบ discord.http.HTTPClient.request — ข้าม global guard (ใช้ call_api เฉพาะจุดแทน)")
        return

    def _is_interaction_route(route) -> bool:
        # interaction callback / modal / autocomplete / followup webhook ต้องตอบภายใน ~3 วินาที
        # ห้ามต่อคิวรอแบบ bulk request ไม่งั้น Discord ขึ้น "แอปพลิเคชันไม่ตอบสนองในเวลาที่กำหนด"
        path = getattr(route, "path", "") or ""
        return "/interactions/" in path or "/webhooks/" in path

    async def guarded_request(self, route, *args, **kwargs):
        global _LAST_HTTP_TS
        method = getattr(route, "method", "?")
        path = getattr(route, "path", "?")
        label = f"{method} {path}"
        urgent = _is_interaction_route(route)

        if urgent:
            # ข้าม queue ทันที: interaction ถ้าเลย 3 วินาทีจะหมดอายุ (Discord จะแจ้งว่าไม่ตอบสนอง)
            _rl_record(label)
            try:
                return await original_request(self, route, *args, **kwargs)
            except discord.HTTPException as e:
                if getattr(e, "status", None) == 429:
                    _rl_record(label, hit429=True)
                raise

        async with _http_sem:
            async with _http_gap_lock:
                loop = asyncio.get_running_loop()
                gap = loop.time() - _LAST_HTTP_TS
                if gap < _HTTP_GAP:
                    await asyncio.sleep(_HTTP_GAP - gap)
                _LAST_HTTP_TS = loop.time()

            for attempt in range(_HTTP_429_RETRIES):
                _rl_record(label)
                try:
                    return await original_request(self, route, *args, **kwargs)
                except discord.HTTPException as e:
                    if getattr(e, "status", None) != 429:
                        raise
                    _rl_record(label, hit429=True)
                    if attempt >= _HTTP_429_RETRIES - 1:
                        raise
                    retry_after = getattr(e, "retry_after", None)
                    try:
                        wait = float(retry_after) if retry_after is not None else 5.0
                    except (TypeError, ValueError):
                        wait = 5.0
                    wait = min(max(wait, 1.0), 60.0)
                    print(f"[429-global] {label} ถูกจำกัดชั่วคราว รอ {wait:.1f} วินาที "
                          f"แล้วลองใหม่ (ครั้งที่ {attempt + 1}/{_HTTP_429_RETRIES})")
                    await asyncio.sleep(wait)

    client_cls.request = guarded_request
    print("[RateLimit] ติดตั้ง global HTTP guard เรียบร้อย (เว้นจังหวะ request + retry บน 429 ทุกจุด)")


_install_global_http_guard()


# --- ตรวจว่ามีบอทอีกตัวรันซ้อนบนเครื่องนี้หรือไม่ (lock file ต่อ PID) ---
_INSTANCE_LOCK_FILE = "bot_instance.lock"

def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except Exception:
        return False
    return True

def check_single_instance() -> str:
    """คืนข้อความเตือนถ้าพบบอทเก่ายังรันอยู่บนเครื่องเดียวกัน; คืน '' ถ้าปกติ"""
    try:
        old_pid = -1
        if os.path.exists(_INSTANCE_LOCK_FILE):
            try:
                with open(_INSTANCE_LOCK_FILE, "r", encoding="utf-8") as f:
                    old_pid = int(f.read().strip())
            except (ValueError, IOError):
                old_pid = -1
        if old_pid > 0 and old_pid != os.getpid() and _pid_alive(old_pid):
            return (
                f"⚠️ พบล็อกบอทเก่า PID {old_pid} ยังรันอยู่บนเครื่องนี้ — "
                "ถ้ารัน 2 ตัวด้วย token เดียวกันจะชน global 429 ทันที "
                "ให้ปิดหน้าต่าง/โปรเซสตัวเก่าก่อน"
            )
        with open(_INSTANCE_LOCK_FILE, "w", encoding="utf-8") as f:
            f.write(str(os.getpid()))
    except IOError:
        pass
    return ""


def list_other_local_bot_pids() -> list:
    """Windows: หา python process ที่รันสคริปต์บอทเดียวกัน (ไม่นับตัวปัจจุบัน)
    ใช้เตือนตอนเปิดว่ามีตัวเก่าค้างอยู่ไหม — เครื่องอื่น/hosting อีกเครื่องตรวจไม่ได้"""
    if os.name != "nt":
        return []
    found = []
    try:
        ps_cmd = (
            "Get-CimInstance Win32_Process | "
            "Where-Object { $_.CommandLine -like '*quest_bot_multi_guild*' } | "
            "Select-Object -ExpandProperty ProcessId"
        )
        out = subprocess.run(
            ["powershell", "-NoProfile", "-Command", ps_cmd],
            capture_output=True, text=True, timeout=8,
        )
        for token in out.stdout.split():
            if token.strip().isdigit() and int(token.strip()) != os.getpid():
                found.append(int(token.strip()))
    except Exception:
        pass
    return found


# ============================================================
# 🚨 Helper: จัดการ error ที่เกิดจากปุ่ม (View)
# ============================================================
async def _handle_view_error(interaction: discord.Interaction, error: Exception, item: discord.ui.Item):
    print(f"[View Error] item={getattr(item, 'custom_id', '?')}: {type(error).__name__}: {error!r}")
    traceback.print_exception(type(error), error, error.__traceback__)

    if isinstance(error, discord.HTTPException) and getattr(error, "status", None) == 429:
        if throttle_error_send("view:global429", cooldown=60):
            print("[429] global limit: ข้ามการส่งข้อความ error เพื่อไม่ยิง request เพิ่ม — รอ Discord ปลดล็อกแล้วลองใหม่")
        return

    if isinstance(error, discord.Forbidden):
        msg = (
            "⛔ บอทไม่มีสิทธิ์ดำเนินการนี้\n"
            "สาเหตุที่พบบ่อย: บอทไม่มีสิทธิ์จัดการกระทู้/แก้ไขข้อความในห้องนี้ "
            "ให้ตรวจสอบสิทธิ์ของบอทในห้อง Forum นั้นๆ (คลิกขวาที่ห้อง → Edit Channel → Permissions)"
        )
    elif isinstance(error, discord.HTTPException):
        msg = f"❌ Discord API Error: {error.status} — {error.text}"
    else:
        error_type = type(error).__name__
        error_msg = str(error)[:200]
        msg = (
            f"❌ เกิดข้อผิดพลาด: `{error_type}`\n"
            f"รายละเอียด: {error_msg}\n\n"
            f"กรุณาส่งข้อความนี้ (พร้อม log ใน Terminal) ให้ผู้พัฒนาเพื่อตรวจสอบต่อ"
        )

    err_key = f"view:{getattr(item, 'custom_id', '?')}:{type(error).__name__}"
    if not throttle_error_send(err_key, cooldown=30):
        print(f"[Throttle] ข้ามการส่งข้อความ error ซ้ำของ {err_key}")
        return
    try:
        if interaction.response.is_done():
            await interaction.followup.send(msg, ephemeral=True)
        else:
            await interaction.response.send_message(msg, ephemeral=True)
    except Exception:
        pass


# ============================================================
# 🏷️ Helper: จัดการระบบ Tag
# ============================================================
def _pick_forum_tags(forum_channel: discord.ForumChannel) -> list:
    """ถ้าห้อง Forum ต้องการ tag ตอนสร้างกระทู้ ให้เลือก tag ที่เหมาะสมอัตโนมัติ"""
    tags = forum_channel.available_tags
    if not tags:
        return []
    unmoderated = [t for t in tags if not getattr(t, "moderated", False)]
    pool = unmoderated if unmoderated else tags
    preferred_keywords = ["เควส", "quest", "ทั่วไป", "general", "อื่นๆ", "other", "dm", "จอง", "ปกติ"]
    for keyword in preferred_keywords:
        for tag in pool:
            if keyword.lower() in tag.name.lower():
                return [tag]
    return [pool[0]]

async def _get_or_create_forum_tags(forum_channel: discord.ForumChannel, tag_names: list) -> list:
    """หา Tag จากชื่อ ถ้าไม่มีให้สร้างใหม่อัตโนมัติ (ใช้สำหรับตอนจองเควส 3 หัวข้อ)"""
    result = []
    existing = {t.name.lower(): t for t in forum_channel.available_tags}
    for name in tag_names:
        key = str(name).lower().strip()
        if not key:
            continue
        if key in existing:
            result.append(existing[key])
        else:
            try:
                new_tag = await call_api(forum_channel.create_tag, name=str(name), label="create_tag")
                result.append(new_tag)
                existing[key] = new_tag
            except (discord.Forbidden, discord.HTTPException):
                pass
    return result[:5]

async def _find_matching_tag(forum_channel: discord.ForumChannel, target_name: str):
    """ค้นหา Tag ที่ตรงหรือใกล้เคียงกับชื่อที่ระบุ โดยไม่สร้างใหม่ (ใช้สำหรับตอนกดจบเควส)"""
    tags = forum_channel.available_tags
    if not tags:
        return None
    target_key = target_name.lower().strip()

    for tag in tags:
        if tag.name.lower().strip() == target_key:
            return tag
    for tag in tags:
        if tag.name.lower().startswith(target_key):
            return tag

    keywords = ["จบเควส", "จบ", "เควสแล้ว", "จบแล้ว", "complete", "done", "finished"]
    for kw in keywords:
        for tag in tags:
            if kw in tag.name.lower():
                return tag
    return None


# ============================================================
# 🛡️ Custom Check: ตรวจสอบว่าผู้ใช้มี DM Role
# ============================================================
def is_dm_role():
    async def predicate(interaction: discord.Interaction) -> bool:
        config = get_guild_config(interaction.guild_id)
        dm_role_id = config.get("dm_role_id")
        if not dm_role_id:
            raise app_commands.CheckFailure(
                "เซิร์ฟเวอร์นี้ยังไม่ได้ตั้งค่า DM Role — ให้ผู้ดูแลใช้คำสั่ง /setup ก่อน"
            )
        return any(role.id == int(dm_role_id) for role in interaction.user.roles)
    return app_commands.check(predicate)


# ============================================================
# 🛠️ Modal & View สำหรับการ "แก้ไขเวลา" และ "จบเควส"
# ============================================================
class EditTimeModal(discord.ui.Modal, title="เลื่อน / แก้ไขเวลา"):
    new_schedule = discord.ui.TextInput(
        label="ระบุวันและเวลาใหม่",
        placeholder="เช่น 02/12/26 21.00",
        style=discord.TextStyle.short,
        required=True,
        max_length=50,
    )

    async def on_submit(self, interaction: discord.Interaction):
        await interaction.response.defer(ephemeral=True)
        message = interaction.message
        thread = interaction.channel

        old_content = message.content
        lines = old_content.split('\n')
        new_lines = []
        for line in lines:
            if line.startswith("🗓️ **วันเวลาที่สะดวก:**"):
                new_lines.append(f"🗓️ **วันเวลาที่สะดวก:** {self.new_schedule.value}")
            else:
                new_lines.append(line)
        new_content = '\n'.join(new_lines)

        history_line = f"✏️ **แก้ไขเวลาล่าสุด:** {self.new_schedule.value} (โดย {interaction.user.display_name})"
        hist_lines = new_content.split('\n')
        hist_lines = [l for l in hist_lines if not l.startswith("✏️ **แก้ไขเวลาล่าสุด:**")]
        hist_lines.append(history_line)
        new_content = '\n'.join(hist_lines)

        try:
            await call_api(message.edit, content=new_content, label="edit booking message")
        except Exception as e:
            await interaction.followup.send(f"❌ เกิดข้อผิดพลาดในการอัปเดต: {e}", ephemeral=True)
            return

        # อัปเดตเวลานำหน้าชื่อกระทู้ให้ตรงกับเวลาใหม่ด้วย
        # - ถ้ามี [เวลา] นำหน้าอยู่แล้ว จะแทนที่ด้วยเวลาใหม่
        # - ถ้าไม่มี จะเติม [เวลาใหม่] นำหน้า
        # - รักษา prefix [✅ จบแล้ว] ไว้ (ถ้าเคยกดจบเควสแล้ว)
        if isinstance(thread, discord.Thread):
            raw_name = thread.name or ""
            done_prefix = ""
            rest = raw_name
            done_m = re.match(r"^\[✅ จบแล้ว\]\s*", rest)
            if done_m:
                done_prefix = done_m.group(0)
                rest = rest[done_m.end():]
            bracket_m = re.match(r"^\[[^\[\]]*\]\s*", rest)
            if bracket_m:
                rest = rest[bracket_m.end():]
            new_thread_name = f"{done_prefix}[{self.new_schedule.value.strip()}] {rest}"[:100]
            if new_thread_name != raw_name:
                try:
                    await call_api(thread.edit, name=new_thread_name, label="rename thread (edit time)")
                except Exception:
                    pass

        await interaction.followup.send(
            "✅ แก้ไขเวลานัดหมายเรียบร้อยแล้ว!\n💡 สามารถแก้ไขได้อีกครั้งได้ตลอดเลยครับ",
            ephemeral=True
        )

class EditTimeView(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    @discord.ui.button(
        label="⏳ เลื่อน/แก้ไขเวลา",
        style=discord.ButtonStyle.primary,
        custom_id="quest:edit_time"
    )
    async def edit_time_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        config = get_guild_config(interaction.guild_id)
        dm_role_id = config.get("dm_role_id")
        is_dm = bool(dm_role_id) and any(role.id == int(dm_role_id) for role in interaction.user.roles)

        is_owner = False
        content = interaction.message.content or ""
        for line in content.split('\n'):
            if "**ผู้เล่นที่จอง:**" in line:
                match = re.search(r'<@(\d+)>', line)
                if match and match.group(1) == str(interaction.user.id):
                    is_owner = True
                break

        if not (is_owner or is_dm):
            await interaction.response.send_message(
                "❌ คุณไม่ใช่ผู้จองเควสนี้ หรือไม่ใช่ DM ไม่สามารถแก้ไขเวลาได้ครับ",
                ephemeral=True
            )
            return
        await interaction.response.send_modal(EditTimeModal())

    @discord.ui.button(
        label="✅ จบเควสแล้ว",
        style=discord.ButtonStyle.success,
        custom_id="quest:end_quest"
    )
    async def end_quest_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        config = get_guild_config(interaction.guild_id)
        dm_role_id = config.get("dm_role_id")

        is_dm = bool(dm_role_id) and any(role.id == int(dm_role_id) for role in interaction.user.roles)
        has_extra_role = any(role.id in EXTRA_END_QUEST_ROLES for role in interaction.user.roles)

        is_owner = False
        content = interaction.message.content or ""
        for line in content.split('\n'):
            if "**ผู้เล่นที่จอง:**" in line:
                match = re.search(r'<@(\d+)>', line)
                if match and match.group(1) == str(interaction.user.id):
                    is_owner = True
                break

        if not (is_dm or is_owner or has_extra_role):
            await interaction.response.send_message(
                "❌ ปุ่มนี้ใช้ได้เฉพาะ DM, ผู้จองเควส, หรือผู้มีสิทธิ์เท่านั้น",
                ephemeral=True
            )
            return

        await interaction.response.defer(ephemeral=False)

        thread = interaction.channel
        old_name = thread.name

        forum = getattr(thread, "parent", None)
        if isinstance(forum, discord.ForumChannel):
            end_tag = await _find_matching_tag(forum, "✅ จบเควสแล้ว")
            if end_tag:
                current_tags = list(getattr(thread, "applied_tags", []) or [])
                existing_ids = {t.id for t in current_tags}
                if end_tag.id not in existing_ids:
                    current_tags.append(end_tag)
                    try:
                        await call_api(thread.edit, applied_tags=current_tags[:5], label="thread tags (end quest)")
                    except Exception:
                        pass

        if not old_name.startswith("[✅ จบแล้ว]"):
            new_name = f"[✅ จบแล้ว] {old_name}"[:100]
            try:
                await call_api(thread.edit, name=new_name, label="rename thread (end quest)")
            except Exception:
                pass

        await interaction.followup.send(
            f"✅ **เควสจบเรียบร้อยแล้ว!** ขอบคุณที่ร่วมเล่นครับ 🎉",
            ephemeral=False,
        )

    async def on_error(self, interaction: discord.Interaction, error: Exception, item: discord.ui.Item):
        await _handle_view_error(interaction, error, item)


# ============================================================
# 🏷️ ตัวเลือก Tag สำหรับตอนจองเควส
# ============================================================
QUEST_TYPE_OPTIONS = ["One Shot", "Short Adventure"]
PAYMENT_OPTIONS = ["Donation", "Payment"]
TIER_OPTIONS = ["Lv. 1-4", "Lv. 5-10", "Lv. 11-16", "Lv. 17-20"]

class TagSelectView(discord.ui.View):
    def __init__(self, quest_title: str, quest_description: str, recommended_level: str, image_url: str = None):
        super().__init__(timeout=300)
        self.quest_title = quest_title
        self.quest_description = quest_description
        self.recommended_level = recommended_level
        self.image_url = image_url
        self.selected_tags = []

    @discord.ui.select(
        placeholder="1. ประเภทเควส: One Shot / Short Adventure",
        options=[discord.SelectOption(label=opt, value=opt) for opt in QUEST_TYPE_OPTIONS],
        custom_id="quest:tag_type",
        min_values=1, max_values=1,
    )
    async def select_type(self, interaction: discord.Interaction, select: discord.ui.Select):
        self.selected_tags.append(select.values[0])
        select.placeholder = f"✅ {select.values[0]}"
        select.disabled = True
        await interaction.response.edit_message(view=self)

    @discord.ui.select(
        placeholder="2. Payment: Donation / Payment",
        options=[discord.SelectOption(label=opt, value=opt) for opt in PAYMENT_OPTIONS],
        custom_id="quest:tag_payment",
        min_values=1, max_values=1,
    )
    async def select_payment(self, interaction: discord.Interaction, select: discord.ui.Select):
        self.selected_tags.append(select.values[0])
        select.placeholder = f"✅ {select.values[0]}"
        select.disabled = True
        await interaction.response.edit_message(view=self)

    @discord.ui.select(
        placeholder="3. Level: Lv. 1-4 / Lv. 5-10 / Lv. 11-16 / Lv. 17-20",
        options=[discord.SelectOption(label=opt, value=opt) for opt in TIER_OPTIONS],
        custom_id="quest:tag_tier",
        min_values=1, max_values=1,
    )
    async def select_tier(self, interaction: discord.Interaction, select: discord.ui.Select):
        self.selected_tags.append(select.values[0])
        select.placeholder = f"✅ {select.values[0]}"
        select.disabled = True
        await interaction.response.edit_message(view=self)

    @discord.ui.button(
        label="ถัดไป → กรอกเวลา",
        style=discord.ButtonStyle.primary,
        custom_id="quest:tag_next",
    )
    async def next_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        if len(self.selected_tags) < 3:
            await interaction.response.send_message(
                f"⚠️ ยังเลือกไม่ครบ ({len(self.selected_tags)}/3 หัวข้อ) กรุณาแตะเลือกให้ครบทั้ง 3 ช่องก่อน",
                ephemeral=True,
            )
            return
        modal = BookingModal(
            self.quest_title, self.quest_description, self.recommended_level, self.image_url,
            selected_tags=self.selected_tags,
        )
        await interaction.response.send_modal(modal)


# ============================================================
# 🧩 Modal: หน้าต่างกรอกวันเวลา
# ============================================================
class BookingModal(discord.ui.Modal, title="จองเควส"):
    schedule = discord.ui.TextInput(
        label="วันเวลาที่สะดวก (ไม่บังคับ — ปล่อยว่างได้)",
        placeholder="เช่น 01/12/26 20.00 (ปล่อยว่างได้ถ้ายังไม่แน่ใจ)",
        style=discord.TextStyle.short,
        required=False,
        max_length=50,
    )

    def __init__(self, quest_title: str, quest_description: str, recommended_level: str, image_url: str = None, selected_tags: list = None):
        super().__init__()
        self.quest_title = quest_title
        self.quest_description = quest_description
        self.recommended_level = recommended_level
        self.image_url = image_url
        self.selected_tags = selected_tags or []

    async def on_submit(self, interaction: discord.Interaction):
        config = get_guild_config(interaction.guild_id)
        join_forum_id = config.get("quest_join_forum_id")

        if not join_forum_id:
            await interaction.response.send_message(
                "❌ เซิร์ฟเวอร์นี้ยังไม่ได้ตั้งค่าห้อง Join เควส — ให้ผู้ดูแลใช้คำสั่ง /setup ก่อน",
                ephemeral=True,
            )
            return

        join_forum = interaction.client.get_channel(int(join_forum_id))
        if not isinstance(join_forum, discord.ForumChannel):
            await interaction.response.send_message(
                "❌ ห้อง Join เควสที่ตั้งค่าไว้ไม่ถูกต้อง (ต้องเป็น Forum Channel)",
                ephemeral=True,
            )
            return

        await interaction.response.defer(ephemeral=True)

        schedule_text = self.schedule.value.strip() if self.schedule.value else ""
        schedule_display = schedule_text if schedule_text else "⏳ ยังไม่ระบุเวลา (จะแจ้งภายหลัง)"

        content = (
            f"📥 **บันทึกการจองเควส:** {self.quest_title}\n"
            f"━━━━━━━━━━━━━━━━━━━━━━\n"
            f"🙋 **ผู้เล่นที่จอง:** {interaction.user.mention}\n"
            f"🗓️ **วันเวลาที่สะดวก:** {schedule_display}\n"
            f"⚔️ **เลเวลที่แนะนำ:** {self.recommended_level}\n\n"
            f"📜 **รายละเอียดเควส:**\n{self.quest_description}"
        )

        file_to_send = None
        if self.image_url:
            try:
                async with aiohttp.ClientSession() as session:
                    async with session.get(self.image_url) as resp:
                        if resp.status == 200:
                            data = io.BytesIO(await resp.read())
                            file_to_send = discord.File(data, filename="quest_image.png")
                        else:
                            content += f"\n\n{self.image_url}"
            except Exception:
                content += f"\n\n{self.image_url}"

        # หากผู้เล่นกรอกเวลา ให้แสดงเวลาไว้หน้าชื่อกระทู้ด้วย
        if schedule_text:
            thread_name = f"[{schedule_text}] {self.quest_title} - {interaction.user.display_name}"[:100]
        else:
            thread_name = f"{self.quest_title} - {interaction.user.display_name}"[:100]

        kwargs = {
            "name": thread_name,
            "content": content,
            "allowed_mentions": discord.AllowedMentions(users=[interaction.user]),
            "view": EditTimeView()
        }

        if self.selected_tags:
            applied_tags = await _get_or_create_forum_tags(join_forum, self.selected_tags)
        else:
            applied_tags = []

        if not applied_tags:
            applied_tags = _pick_forum_tags(join_forum)
        if applied_tags:
            kwargs["applied_tags"] = applied_tags

        if file_to_send:
            kwargs["file"] = file_to_send

        await call_api(join_forum.create_thread, label="create booking thread", **kwargs)
        await interaction.followup.send("✅ ส่งคำขอจองเควสสำเร็จแล้ว! รอ DM ติดต่อกลับได้เลย", ephemeral=True)


# ============================================================
# 🟩 View: ปุ่ม "จองเควสนี้" ในกระดานเควส
# ============================================================
class BookingView(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    @discord.ui.button(
        label="จองเควสนี้",
        style=discord.ButtonStyle.success,
        custom_id="quest:book",
    )
    async def book_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        message = interaction.message
        quest_title = "ไม่ทราบชื่อเควส"
        quest_description = "-"
        recommended_level = "ไม่ระบุ"
        image_url = None

        if message.content:
            lines = message.content.split('\n')
            for line in lines:
                if line.startswith("📌 **เควส:**"):
                    quest_title = line.replace("📌 **เควส:**", "").strip()
                elif line.startswith("⚔️ **เลเวลที่แนะนำ:**"):
                    recommended_level = line.replace("⚔️ **เลเวลที่แนะนำ:**", "").strip()
            if "📜 **รายละเอียด:**" in message.content:
                quest_description = message.content.split("📜 **รายละเอียด:**")[1].strip()
                desc_lines = quest_description.split('\n')
                if desc_lines and desc_lines[-1].startswith(("http://", "https://")):
                    desc_lines.pop()
                    quest_description = "\n".join(desc_lines).strip()

        if message.attachments:
            image_url = message.attachments[0].url
        else:
            last_line = message.content.split('\n')[-1].strip()
            if last_line.startswith(("http://", "https://")):
                image_url = last_line

        config = get_guild_config(interaction.guild_id)
        if not config.get("quest_join_forum_id"):
            await interaction.response.send_message(
                "❌ เซิร์ฟเวอร์นี้ยังไม่ได้ตั้งค่าห้อง Join เควส — ให้ผู้ดูแลใช้คำสั่ง /setup ก่อน",
                ephemeral=True,
            )
            return

        view = TagSelectView(quest_title, quest_description, recommended_level, image_url)
        await interaction.response.send_message(
            "📋 **ขั้นตอนที่ 1/2: เลือก Tag สำหรับเควสนี้**\n"
            "แตะเลือกให้ครบทั้ง 3 ช่อง แล้วกดปุ่ม **'ถัดไป → กรอกเวลา'**",
            view=view,
            ephemeral=True,
        )

    async def on_error(self, interaction: discord.Interaction, error: Exception, item: discord.ui.Item):
        await _handle_view_error(interaction, error, item)


# ============================================================
# 🤖 ตัวบอทหลัก
# ============================================================
class QuestBot(commands.Bot):
    def __init__(self):
        intents = discord.Intents.default()
        intents.message_content = True
        super().__init__(command_prefix="!", intents=intents)

    async def setup_hook(self):
        self.add_view(BookingView())
        self.add_view(EditTimeView())
        self.loop.create_task(rl_stats_loop(), name="rl-stats")

    async def on_ready(self):
        instance_warn = check_single_instance()
        if instance_warn:
            print(instance_warn)
        other_pids = list_other_local_bot_pids()
        if other_pids:
            print(
                f"⚠️ พบ python process ที่รันสคริปต์บอทเดียวกัน PID {other_pids} บนเครื่องนี้ — "
                "ปิดตัวเก่าใน Task Manager (python.exe) ก่อน; หลายตัวต่อ token เดียวกันยิ่งโดน global 429"
            )
        print(f"✅ ล็อกอินแล้วในชื่อ {self.user} (ID: {self.user.id})")
        print(f"✅ รองรับหลายเซิร์ฟเวอร์! ในแต่ละเซิร์ฟเวอร์ ให้ Admin ใช้ /setup ตั้งค่า แล้วพิมพ์ !sync")
        print(f"📋 จำนวนเซิร์ฟเวอร์ที่บอทเข้าร่วม: {len(self.guilds)}")

bot = QuestBot()


async def rl_stats_loop():
    """พิมพ์ยอด request และ 429 ย้อนหลังทุก 60 วินาที เพื่อดูว่าจุดไหนยิงถี่เวลาโดน limit"""
    await bot.wait_until_ready()
    while not bot.is_closed():
        await asyncio.sleep(60)
        total = _RL_STATS["total"]
        if total <= 0:
            continue
        top = sorted(_RL_STATS["routes"].items(), key=lambda kv: kv[1], reverse=True)[:5]
        print(f"[RateLimit-60s] requests={total} 429={_RL_STATS['err429']} top_routes={top}")
        _RL_STATS["total"] = 0
        _RL_STATS["err429"] = 0
        _RL_STATS["routes"].clear()


# ============================================================
# 🔧 คำสั่งพิเศษสำหรับ Owner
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
        await ctx.send(
            f"✅ ล้างและซิงค์ใหม่สำเร็จ จำนวน {len(synced)} คำสั่ง\n"
            f"⏳ รอประมาณ 1-2 นาทีให้ Discord อัปเดต แล้วค่อยลองใช้ Slash Command ใหม่นะครับ"
        )
    except Exception as e:
        await ctx.send(f"❌ เกิดข้อผิดพลาด: {e}")


# ============================================================
# ⚙️ Slash Command: /setup & /show_config
# ============================================================
@bot.tree.command(name="setup", description="ตั้งค่าบอท Quest สำหรับเซิร์ฟเวอร์นี้ (เฉพาะผู้ดูแล)")
@app_commands.describe(
    quest_join_forum="เลือกห้อง Forum ที่ใช้เป็น 'ห้อง Join เควส'",
    dm_role="เลือก Role ที่เป็นคนคุมเควส (DM)",
)
@app_commands.checks.has_permissions(manage_guild=True)
async def setup(
    interaction: discord.Interaction,
    quest_join_forum: discord.ForumChannel,
    dm_role: discord.Role,
):
    update_guild_config(
        interaction.guild_id,
        quest_join_forum_id=quest_join_forum.id,
        dm_role_id=dm_role.id,
    )
    await interaction.response.send_message(
        f"✅ ตั้งค่าเซิร์ฟเวอร์เรียบร้อยแล้ว!\n\n"
        f"📌 **ห้อง Join เควส:** {quest_join_forum.mention}\n"
        f"👑 **DM Role:** {dm_role.mention}\n\n"
        f"ตอนนี้สามารถใช้ /create_quest และระบบจองเควสได้แล้วครับ",
        ephemeral=True,
    )

@bot.tree.command(name="show_config", description="แสดงการตั้งค่าบอทของเซิร์ฟเวอร์นี้ (เฉพาะผู้ดูแล)")
@app_commands.checks.has_permissions(manage_guild=True)
async def show_config(interaction: discord.Interaction):
    config = get_guild_config(interaction.guild_id)
    if not config:
        await interaction.response.send_message(
            "⚠️ เซิร์ฟเวอร์นี้ยังไม่ได้ตั้งค่า — ให้ใช้คำสั่ง /setup ก่อน",
            ephemeral=True,
        )
        return

    join_forum_id = config.get("quest_join_forum_id")
    dm_role_id = config.get("dm_role_id")
    join_forum = interaction.client.get_channel(int(join_forum_id)) if join_forum_id else None
    dm_role = interaction.guild.get_role(int(dm_role_id)) if dm_role_id else None

    lines = ["📋 **การตั้งค่าปัจจุบันของเซิร์ฟเวอร์นี้:**\n"]
    lines.append(f"📌 ห้อง Join เควส: {join_forum.mention if join_forum else '❌ ไม่พบห้อง (ตั้งค่าใหม่ด้วย /setup)'}")
    lines.append(f"👑 DM Role: {dm_role.mention if dm_role else '❌ ไม่พบ Role (ตั้งค่าใหม่ด้วย /setup)'}")
    await interaction.response.send_message("\n".join(lines), ephemeral=True)


# ============================================================
# 🧙 Slash Command: /create_quest
# ============================================================
async def autocomplete_quest_tags(interaction: discord.Interaction, current: str):
    quest_board = getattr(interaction.namespace, "quest_board", None)
    if not quest_board or not isinstance(quest_board, discord.ForumChannel):
        return []
    tags = quest_board.available_tags
    if not tags:
        return []
    if current:
        tags = [t for t in tags if current.lower() in t.name.lower()]
    return [
        app_commands.Choice(name=tag.name[:100], value=str(tag.id))
        for tag in tags[:25]
    ]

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
    image_url="หรือ วางลิงก์รูปภาพเว็บนอก (เช่น https://...)"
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
        image_url: str = None
):
    board_forum = quest_board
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
        if any(image_file.filename.lower().endswith(ext) for ext in ['.png', '.jpg', '.jpeg', '.gif', '.webp']):
            file_to_send = await image_file.to_file()
    elif image_url:
        if image_url.startswith(("http://", "https://")):
            try:
                async with aiohttp.ClientSession() as session:
                    async with session.get(image_url) as resp:
                        if resp.status == 200:
                            data = io.BytesIO(await resp.read())
                            file_to_send = discord.File(data, filename="quest_image.png")
                        else:
                            content += f"\n\n{image_url}"
            except Exception:
                content += f"\n\n{image_url}"

    kwargs = {
        "name": title,
        "content": content,
        "view": BookingView()
    }

    if quest_tag:
        try:
            tag_id = int(quest_tag)
            chosen = discord.utils.get(board_forum.available_tags, id=tag_id)
            applied_tags = [chosen] if chosen else _pick_forum_tags(board_forum)
        except (ValueError, TypeError):
            applied_tags = _pick_forum_tags(board_forum)
    else:
        applied_tags = _pick_forum_tags(board_forum)

    if applied_tags:
        kwargs["applied_tags"] = applied_tags
    if file_to_send:
        kwargs["file"] = file_to_send

    await call_api(board_forum.create_thread, label="create quest thread", **kwargs)
    await interaction.followup.send(f"✅ สร้างเควสในห้อง {board_forum.mention} เรียบร้อยแล้ว", ephemeral=True)


# ============================================================
# 🚨 Error Handler สำหรับ Slash Command
# ============================================================
@bot.tree.error
async def on_app_command_error(interaction: discord.Interaction, error: app_commands.AppCommandError):
    original = getattr(error, "original", error)
    print(f"[Command Error] {type(original).__name__}: {original!r}")
    traceback.print_exception(type(original), original, original.__traceback__)

    if isinstance(original, discord.HTTPException) and getattr(original, "status", None) == 429:
        if throttle_error_send("cmd:global429", cooldown=60):
            print("[429] global limit: ข้ามการส่งข้อความ error เพื่อไม่ยิง request เพิ่ม — รอ Discord ปลดล็อกแล้วลองใหม่")
        return

    if isinstance(error, app_commands.MissingRole):
        msg = "⛔ คุณไม่มีสิทธิ์ใช้คำสั่งนี้"
    elif isinstance(error, app_commands.MissingPermissions):
        msg = "⛔ คำสั่งนี้ใช้ได้เฉพาะผู้ดูแลเซิร์ฟเวอร์ (มีสิทธิ์ Manage Server) เท่านั้น"
    elif isinstance(error, app_commands.CheckFailure):
        msg = f"⛔ {error}"
    elif isinstance(original, discord.Forbidden):
        msg = (
            "⛔ บอทไม่มีสิทธิ์ดำเนินการนี้\n"
            "สาเหตุที่พบบ่อย: บอทไม่มีสิทธิ์สร้าง/จัดการกระทู้ในห้องนั้นๆ "
            "ให้ตรวจสอบสิทธิ์ของบอทในห้อง Forum นั้น (คลิกขวาที่ห้อง → Edit Channel → Permissions)"
        )
    elif isinstance(original, discord.HTTPException):
        msg = f"❌ Discord API Error: {original.status} — {original.text}"
    else:
        error_type = type(original).__name__
        error_msg = str(original)[:200]
        msg = (
            f"❌ เกิดข้อผิดพลาด: `{error_type}`\n"
            f"รายละเอียด: {error_msg}\n\n"
            f"กรุณาส่งข้อความนี้ (พร้อม log ใน Terminal) ให้ผู้พัฒนาเพื่อตรวจสอบต่อ"
        )

    err_key = f"cmd:{getattr(interaction.command, 'name', '?')}:{type(original).__name__}"
    if not throttle_error_send(err_key, cooldown=60):
        print(f"[Throttle] ข้ามการส่งข้อความ error ซ้ำของ {err_key}")
        return

    if interaction.response.is_done():
        await interaction.followup.send(msg, ephemeral=True)
    else:
        await interaction.response.send_message(msg, ephemeral=True)


# ============================================================
# 🚀 เริ่มรันบอท
# ============================================================
if __name__ == "__main__":
    token = os.getenv("DISCORD_TOKEN")
    if token:
        # คำเตือนสำคัญต่อ 429 Global Rate Limit:
        # 1) เปิดบอทได้แค่หน่วยเดียวต่อ token — ถ้ามีหน้าต่าง/เซิร์ฟเวอร์เก่ารันค้างอยู่ให้ปิดก่อน
        # 2) อย่ากด !sync / !clear_sync รัวในรอบเดียว
        # 3) ถ้าเพิ่งโดน 429 ให้รอประมาณ 5-15 นาทีแล้วค่อยเปิดใหม่
        # โค้ดมี global HTTP guard อยู่แล้ว (เว้นจังหวะ + retry 429 ทุกจุด) แต่ตัวซ้อนกัน
        # ของบอท 2 ตัวต่อ token ยังต้องปิดเองที่ระดับระบบ
        print("ℹ️ กลไกกัน 429: global HTTP guard ทำงานอัตโนมัติทุก request; ควรรันบอทหน่วยเดียวต่อ DISCORD_TOKEN")
        if HAS_MYSERVER:
            server_on()
        bot.run(token)
    else:
        print("❌ ไม่พบ DISCORD_TOKEN ในไฟล์ .env")
