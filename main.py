# -*- coding: utf-8 -*-
"""群文件 AI 管家 · 只读盘点、规则分类、审批执行与回滚。

设计约束：
  * 读操作通过 OneBot action 查询群文件；写操作集中在 writer.py，
    需要启用 execution.enabled 并通过管理员一次性令牌确认；
  * 默认优先使用规则分类；每批写操作均有限量、校验、失败熔断和审计；
  * 管理指令要求白名单群和管理员；找书功能只读取同群文件元数据。
  * 索引支持启动、写后和过期时刷新。

所有 OneBot action 均在运行时通过 event.bot.api.call_action 发出。
"""
from __future__ import annotations

import asyncio
import glob
import json
import os
import time
from typing import Any, Dict, List, Optional, Tuple

from astrbot.api import logger
from astrbot.api.event import AstrMessageEvent, filter
from astrbot.api.star import Context, Star, StarTools

from . import book_search, core, executor, writer

PLUGIN_NAME = "astrbot_plugin_group_file_ai"


class GroupFileAIPlugin(Star):
    # 指令名与别名全集（用于从 message_str 里剥离命令前缀，见 _argv）
    COMMAND_TOKENS = {
        "文件盘点", "群文件盘点", "文件整理", "群文件整理", "一键整理",
        "文件整理计划", "群文件整理计划",
        "文件查重", "群文件查重", "文件状态", "群文件状态",
        "文件清除重复", "文件去重", "群文件去重", "清除重复文件",
        "文件清除重复确认", "确认文件清除", "确认清除重复",
        "文件执行", "群文件执行", "文件执行确认", "确认文件执行",
        "文件执行取消", "取消文件执行", "文件回滚", "群文件回滚",
        "文件回滚确认", "确认文件回滚", "文件写入自检", "群文件写入自检",
    }

    def __init__(self, context: Context, config: Optional[Dict] = None):
        super().__init__(context)
        self.config = config or {}
        self.bot = None
        self.library = book_search.Library()
        self.admin_users = {str(u) for u in (self.config.get("admin_users") or [])}
        self.group_whitelist = {str(g) for g in (self.config.get("group_whitelist") or [])}
        self.data_dir = str(StarTools.get_data_dir(PLUGIN_NAME))
        self.db_path = os.path.join(self.data_dir, "index.db")
        self._scan_lock = None          # asyncio.Lock 懒创建，避免绑定错误的事件循环
        self._auto_tasks = set()       # 持有后台重盘 task 引用，防止被 GC
        os.makedirs(self.data_dir, exist_ok=True)
        core.init_db(self.db_path)
        exec_cfg = self._section("execution")
        self._write_ready = bool(exec_cfg.get("enabled"))
        logger.info("[群文件AI管家] v0.8.0 已加载 白名单=%s 管理员=%s 写开关=%s 自动盘点=%s 数据目录=%s",
                    sorted(self.group_whitelist), sorted(self.admin_users),
                    "ON" if self._write_ready else "OFF",
                    "ON" if self._auto_scan_cfg()["enabled"] else "OFF", self.data_dir)
        if self._auto_scan_cfg().get("on_startup"):
            try:
                asyncio.get_event_loop().create_task(self._startup_auto_scan())
                logger.info("[群文件AI管家] 已排队启动补盘（auto_scan.on_startup=true，只跑一次）")
            except Exception as exc:
                logger.warning("[群文件AI管家] 启动补盘排队失败: %s", exc)
        if bool(self._section("selftest").get("run_on_startup")):
            try:
                asyncio.get_event_loop().create_task(self._startup_selftest())
                logger.info("[群文件AI管家] 已排队启动自检（selftest.run_on_startup=true）")
            except Exception as exc:
                logger.warning("[群文件AI管家] 启动自检排队失败: %s", exc)

    # ---------------- 基础闸门 ----------------
    def _section(self, name: str) -> Dict[str, Any]:
        """兼容 AstrBot 把 object 配置渲染成 dict 或模板 list 的两种形态。"""
        val = self.config.get(name)
        if isinstance(val, dict):
            return val
        if isinstance(val, list):
            for item in val:
                if isinstance(item, dict):
                    return item
        return {}

    def _is_admin(self, event: AstrMessageEvent) -> bool:
        uid = str(event.get_sender_id() or "")
        if uid in self.admin_users:
            return True
        try:
            fn = getattr(event, "is_admin", None)
            return bool(fn and fn())
        except Exception:
            return False

    def _guard(self, event: AstrMessageEvent) -> Tuple[Optional[str], Optional[str]]:
        gid = str(event.get_group_id() or "")
        if not gid:
            return None, "此指令只能在群聊中使用。"
        if not self.group_whitelist or gid not in self.group_whitelist:
            return None, "群 %s 不在白名单内（P1 单群试点）。" % gid
        if not self._is_admin(event):
            return None, "仅管理员可使用群文件管理指令。"
        return gid, None

    def _bot_ok(self, bot: Any) -> bool:
        return bot is not None and hasattr(bot, "api") and hasattr(bot.api, "call_action")

    async def _ensure_bot(self, event: AstrMessageEvent) -> bool:
        if self._bot_ok(self.bot):
            return True
        candidate = getattr(event, "bot", None)
        if self._bot_ok(candidate):
            self.bot = candidate
            logger.info("[群文件AI管家] 已绑定当前事件来源的 OneBot 客户端")
            return True
        # event.bot 偶发缺失时，从平台管理器获取客户端。
        try:
            platform = self.context.get_platform(filter.PlatformAdapterType.AIOCQHTTP)
            client = platform.get_client() if platform and hasattr(platform, "get_client") else None
            if self._bot_ok(client):
                self.bot = client
                logger.info("[群文件AI管家] 已从平台管理器绑定 OneBot 客户端")
                return True
        except Exception as exc:
            logger.warning("[群文件AI管家] 平台管理器绑定失败: %s", exc)
        return False

    def _log(self, group_id: str, actor: str, action: str, detail: str) -> None:
        try:
            core.audit(self.db_path, group_id, actor, action, detail)
        except Exception as exc:
            logger.warning("[群文件AI管家] 审计写入失败: %s", exc)

    # ---------------- P2：执行层配置与辅助 ----------------
    def _exec_cfg(self) -> Dict[str, Any]:
        cfg = self._section("execution")
        return {
            "enabled": bool(cfg.get("enabled")),
            "batch_size": max(1, min(int(cfg.get("batch_size") or 10), 10)),
            "ttl": int(cfg.get("confirm_ttl_seconds") or 600),
            "delay_ms": int(cfg.get("delay_ms") if cfg.get("delay_ms") is not None else 300),
            "max_total_moves": int(cfg.get("max_total_moves") or 600),
            "verify": True if cfg.get("verify_after_move") is None else bool(cfg.get("verify_after_move")),
            "abort_streak": max(1, int(cfg.get("abort_fail_streak") or 3)),
            "max_fail_rate": float(cfg.get("max_fail_rate") or 0.2),
        }

    def _write_enabled(self) -> bool:
        return bool(self._exec_cfg()["enabled"])

    async def _ensure_bot_ctx(self) -> bool:
        """没有 event 时（启动自检）也要能拿到 OneBot 客户端。"""
        if self._bot_ok(self.bot):
            return True
        for getter in ("get_platform",):
            try:
                platform = getattr(self.context, getter)(filter.PlatformAdapterType.AIOCQHTTP)
                client = platform.get_client() if platform and hasattr(platform, "get_client") else None
                if self._bot_ok(client):
                    self.bot = client
                    return True
            except Exception as exc:
                logger.warning("[群文件AI管家] 平台管理器绑定失败: %s", exc)
        try:
            for inst in self.context.platform_manager.get_insts():
                client = inst.get_client() if hasattr(inst, "get_client") else None
                if self._bot_ok(client):
                    self.bot = client
                    return True
        except Exception as exc:
            logger.warning("[群文件AI管家] platform_manager 遍历失败: %s", exc)
        return False

    def _argv(self, event: AstrMessageEvent) -> List[str]:
        """取指令参数。

        `CommandFilter` 只在自己的局部变量里剥掉命令名，`event.message_str` 仍以
        命令名开头（唤醒前缀 `/` 可能已剥、也可能在）。因此不能无脑丢掉第一个
        token —— 万一某天 message_str 不含命令名，就会把令牌本身吞掉。
        """
        text = str(getattr(event, "message_str", "") or "").strip().replace("／", "/")
        if text.startswith("/"):
            text = text[1:].strip()
        parts = text.split()
        if parts and parts[0] in self.COMMAND_TOKENS:
            parts = parts[1:]
        return parts

    def _latest_plan(self, group_id: str, prefix: str = "plan") -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
        files = sorted(glob.glob(os.path.join(self.data_dir, "plans", "%s_%s_*.json" % (prefix, group_id))),
                       key=lambda p: (os.path.getmtime(p), os.path.basename(p)), reverse=True)
        if not files:
            return None, None
        try:
            with open(files[0], "r", encoding="utf-8") as f:
                return json.load(f), files[0]
        except Exception as exc:
            logger.warning("[群文件AI管家] 计划读取失败: %s", exc)
            return None, files[0]

    async def _dedup_scan_and_save(self, gid: str, cfg: Dict[str, Any]
                                   ) -> Tuple[Optional[Dict[str, Any]], str, Optional[str]]:
        """跑一次查重并把报告落盘，供 /文件查重 与 /文件清除重复 共用。"""
        try:
            report = await core.dedup_scan(self.bot, gid, core.load_files(self.db_path, gid),
                                           cfg, self.db_path)
        except Exception as exc:
            logger.exception("[群文件AI管家] 查重失败")
            return None, "", "%s: %s" % (type(exc).__name__, str(exc)[:160])
        folder = os.path.join(self.data_dir, "dedup")
        rpath = ""
        try:
            os.makedirs(folder, exist_ok=True)
            rpath = os.path.join(folder, "dedup_%s_%d.json" % (gid, report["created_at"]))
            with open(rpath, "w", encoding="utf-8") as f:
                json.dump(report, f, ensure_ascii=False, indent=2)
        except Exception as exc:
            logger.warning("[群文件AI管家] 查重报告落盘失败: %s", exc)
        return report, rpath, None

    # ---------------- v0.6：索引自动保鲜 ----------------
    def _auto_scan_cfg(self) -> Dict[str, Any]:
        """auto_scan 段缺省时保持启用，兼容尚未添加该配置段的现有配置。"""
        cfg = self._section("auto_scan")
        return {
            "enabled": bool(cfg.get("enabled", True)),
            "max_age_sec": max(0, int(cfg.get("max_age_sec", 1800))),
            "after_write": bool(cfg.get("after_write", True)),
            # 下限 2 秒：finished_at / scanned_at 都是整秒时间戳，间隔太短会落在
            # 同一秒，导致 index_freshness 仍判成 after_write（拦截不会真正消失）。
            "after_write_delay_sec": max(2, int(cfg.get("after_write_delay_sec", 5))),
            "on_startup": bool(cfg.get("on_startup", True)),
        }

    async def _auto_scan(self, gid: str, event: Optional[AstrMessageEvent] = None,
                         reason: str = "", force: bool = False
                         ) -> Tuple[bool, str, int]:
        """只读自动盘点，返回 (是否真的刷新, 说明, 文件数)。

        三道保险：
          1. 有写操作 running 时直接跳过，绝不并发列举（NapCat LRU 句柄会被挤掉）；
          2. 一把 asyncio.Lock，杜绝多条命令同时触发重复盘点；
          3. 结果异常（0 文件 / 带 API 错误且比旧索引少四成）保护性跳过，
             绝不拿一次失败的全量列举去覆盖旧索引。
        """
        cfg = self._auto_scan_cfg()
        if not cfg["enabled"]:
            return False, "自动盘点未启用", 0
        if getattr(self, "_scan_lock", None) is None:
            self._scan_lock = asyncio.Lock()
        async with self._scan_lock:
            if core.has_running_execution(self.db_path, gid):
                return False, "有写操作正在进行，跳过自动盘点", 0
            fresh = core.index_freshness(self.db_path, gid, cfg["max_age_sec"])
            if not force and fresh["fresh"]:
                return False, "索引新鲜（%d 个文件，%d 分钟前）" % (
                    fresh["file_count"], max(0, int(fresh["age_sec"]) // 60)), fresh["file_count"]
            # 多条命令并发进来时锁只保证串行；排在后面的没必要再盘一次（前一个
            # 刚把索引刷到最新），1 秒防抖避免重复消耗 NapCat 的 LRU 句柄。
            if time.monotonic() - float(getattr(self, "_last_scan_done", 0.0)) < 1.0:
                return False, "索引刚刚已刷新，跳过重复盘点", fresh["file_count"]
            if event is not None:
                await self._ensure_bot(event)
            else:
                await self._ensure_bot_ctx()
            if not self._bot_ok(self.bot):
                return False, "未获取到 OneBot 客户端", fresh["file_count"]
            scan_cfg = self._section("scan")
            try:
                result = await core.scan(
                    self.bot, gid,
                    max_depth=int(scan_cfg.get("max_depth") or 4),
                    max_files=int(scan_cfg.get("max_files") or 2000),
                )
            except Exception as exc:
                logger.warning("[群文件AI管家] 自动盘点失败 reason=%s: %s", reason, exc)
                return False, "自动盘点失败：%s" % type(exc).__name__, fresh["file_count"]
            new_n = len(result["files"])
            old_n = int(fresh["file_count"] or 0)
            if new_n == 0 or (result["errors"] and old_n and new_n < old_n * 0.6):
                return False, ("盘点结果异常（新 %d / 旧 %d，API 错误 %d），保护性不覆盖旧索引"
                               % (new_n, old_n, len(result["errors"]))), old_n
            n = core.save_scan(self.db_path, gid, result)
            self._last_scan_done = time.monotonic()
            total = sum(int(f["file_size"]) for f in result["files"])
            self._log(gid, "auto", "inventory_auto",
                      "reason=%s files=%d folders=%d errors=%d bytes=%d old=%d"
                      % (reason or "-", n, len(result["folders"]),
                         len(result["errors"]), total, old_n))
            logger.info("[群文件AI管家] 自动盘点完成 reason=%s files=%d (原 %d)",
                        reason or "-", n, old_n)
            return True, "已自动刷新索引：%d 个文件 / %s" % (n, core.format_size(total)), n

    async def _freshen(self, gid: str, event: AstrMessageEvent, reason: str) -> str:
        """命令入口统一补盘钩子；成功才回一行提示，失败交给原命令的既有错误路径。"""
        ok, note, _n = await self._auto_scan(gid, event, reason)
        return "🔄 %s\n" % note if ok else ""

    def _schedule_auto_scan(self, gid: str, reason: str) -> None:
        """写操作结束后延迟重盘，让索引永远新于最后一次写操作。

        延迟是必要的：刚 move/delete 完，NapCat 侧的目录状态可能还没稳定；
        重盘发生在写操作结束之后，has_running_execution 这把闸也会兜住并发。
        """
        cfg = self._auto_scan_cfg()
        if not (cfg["enabled"] and cfg["after_write"]):
            return

        async def _job() -> None:
            try:
                await asyncio.sleep(cfg["after_write_delay_sec"])
                await self._auto_scan(gid, None, reason, force=True)
            except Exception as exc:
                logger.warning("[群文件AI管家] 写后自动盘点异常: %s", exc)

        try:
            tasks = getattr(self, "_auto_tasks", None)
            if tasks is None:
                tasks = self._auto_tasks = set()
            task = asyncio.get_event_loop().create_task(_job())
            tasks.add(task)
            task.add_done_callback(tasks.discard)
        except Exception as exc:
            logger.warning("[群文件AI管家] 写后自动盘点排队失败: %s", exc)

    async def _startup_auto_scan(self) -> None:
        """启动后补盘一次（只一次，非常驻定时）；索引新鲜则直接跳过。"""
        if not self.group_whitelist:
            return
        gid = str(sorted(self.group_whitelist)[0])
        for attempt in range(1, 13):
            await asyncio.sleep(10)
            if not await self._ensure_bot_ctx():
                logger.info("[群文件AI管家] 启动补盘等待平台就绪 %d/12", attempt)
                continue
            ok, note, _n = await self._auto_scan(gid, None, "startup")
            logger.info("[群文件AI管家] 启动补盘%s：%s", "完成" if ok else "跳过", note)
            return
        logger.warning("[群文件AI管家] 启动补盘放弃：12 次仍未拿到 OneBot 客户端")

    async def _startup_selftest(self) -> None:
        """开机自检：等平台就绪后跑一次可逆写验证，结果落盘，避免占用群聊带宽。"""
        cfg = self._section("selftest")
        gid = str(cfg.get("group_id") or (sorted(self.group_whitelist)[0] if self.group_whitelist else ""))
        if not gid:
            logger.warning("[群文件AI管家] 启动自检跳过：没有可用的群号")
            return
        for attempt in range(1, 13):
            await asyncio.sleep(10)
            if not await self._ensure_bot_ctx():
                logger.info("[群文件AI管家] 启动自检等待平台就绪 %d/12", attempt)
                continue
            try:
                report = await writer.selftest(self.bot, gid, "startup")
            except Exception as exc:
                logger.exception("[群文件AI管家] 启动自检异常")
                report = {"ok": False, "steps": [{"step": "异常", "ok": False,
                                                  "detail": "%s: %s" % (type(exc).__name__, exc)}]}
            path = os.path.join(self.data_dir, "selftest_startup.json")
            try:
                with open(path, "w", encoding="utf-8") as f:
                    json.dump(report, f, ensure_ascii=False, indent=2)
            except Exception:
                pass
            self._log(gid, "startup", "selftest", json.dumps(
                {"ok": report.get("ok"), "steps": report.get("steps")}, ensure_ascii=False)[:1500])
            logger.info("[群文件AI管家] 启动自检完成 ok=%s 结果=%s", report.get("ok"), path)
            return
        logger.warning("[群文件AI管家] 启动自检放弃：12 次仍未拿到 OneBot 客户端")

    # ---------------- 指令 ----------------
    @filter.platform_adapter_type(filter.PlatformAdapterType.AIOCQHTTP)
    @filter.command("文件整理", alias={"群文件整理", "一键整理"})
    async def cmd_oneclick(self, event: AstrMessageEvent):
        """v0.6 一条龙：自动盘点 -> 生成整理计划 -> 下发审批令牌。

        直接复用 cmd_plan / cmd_execute 的生成器，两个既有命令的行为与输出一字不变；
        用户只发这一条指令即可，审批确认仍然单独发，安全链不动。
        """
        gid, err = self._guard(event)
        if err:
            yield event.plain_result(err)
            return
        ok, note, _n = await self._auto_scan(gid, event, "oneclick", force=True)
        if ok:
            yield event.plain_result("📦 %s\n（以后不用再单独发 /文件盘点）" % note)
        elif note and "索引新鲜" not in note and "自动盘点未启用" not in note:
            yield event.plain_result("⚠️ %s；本次沿用现有索引继续。" % note)
        async for msg in self.cmd_plan(event):
            yield msg
        async for msg in self.cmd_execute(event):
            yield msg

    async def _search_reply(self, event, query, documents=True):
        try:
            return await self.library.run(self, event, query, documents)
        except Exception as exc:
            logger.exception("[群文件AI管家] 检索失败：%s", type(exc).__name__)
            return "群文件索引暂时无法读取，请稍后重试或联系管理员。"

    @filter.platform_adapter_type(filter.PlatformAdapterType.AIOCQHTTP)
    @filter.command("找书", alias={"搜书", "找文件", "群文件搜索"})
    async def cmd_book_search(self, event: AstrMessageEvent):
        """检索本群文件。用法 /找书 交换代数、/找书 下一页、/找书 详情 2。"""
        text = str(event.message_str or "").strip().lstrip("/／").strip()
        parts = text.split(None, 1)
        cmd = parts[0] if parts else ""
        if cmd in book_search.COMMANDS:
            text = parts[1] if len(parts) > 1 else ""
        result = await self._search_reply(event, text, cmd not in ("找文件", "群文件搜索"))
        await event.send(event.plain_result(result))
        event.stop_event()

    @filter.platform_adapter_type(filter.PlatformAdapterType.AIOCQHTTP, priority=65)
    async def on_book_question(self, event: AstrMessageEvent):
        """仅接管唤醒机器人的本群找书请求，日常聊天不触发。"""
        if not getattr(event, "is_at_or_wake_command", False):
            return
        if str(event.get_group_id() or "") not in self.group_whitelist:
            return
        cfg = self._section("search")
        if not cfg.get("enabled", True) or not cfg.get("natural_questions", True):
            return
        text = str(event.message_str or "").strip()
        match = book_search.NATURAL.fullmatch(text) if len(text) <= 120 else None
        if not match or not match["topic"].strip():
            return
        query = text[match.start("topic"):]
        result = await self._search_reply(event, query)
        await event.send(event.plain_result(result))
        event.stop_event()

    @filter.platform_adapter_type(filter.PlatformAdapterType.AIOCQHTTP)
    @filter.command("文件盘点", alias={"群文件盘点"})
    async def cmd_inventory(self, event: AstrMessageEvent):
        """只读递归盘点群文件，落地到 SQLite 索引（不改动任何群文件）。"""
        gid, err = self._guard(event)
        if err:
            yield event.plain_result(err)
            return
        if not await self._ensure_bot(event):
            yield event.plain_result("❌ 未获取到 OneBot 客户端，请在群内触发一次指令后重试。")
            return
        cfg = self._section("scan")
        yield event.plain_result("正在只读盘点群文件……（不会移动或删除任何文件）")
        try:
            result = await core.scan(
                self.bot, gid,
                max_depth=int(cfg.get("max_depth") or 4),
                max_files=int(cfg.get("max_files") or 2000),
            )
            n = core.save_scan(self.db_path, gid, result)
            total = sum(f["file_size"] for f in result["files"])
            self._log(gid, str(event.get_sender_id() or ""), "inventory",
                      "files=%d folders=%d errors=%d" % (n, len(result["folders"]), len(result["errors"])))
            text = (
                "✅ 群 %s 只读盘点完成\n"
                "文件 %d 个 / 文件夹 %d 个 / 合计 %s\n"
                "API 错误 %d 条%s\n"
                "索引已写入 %s\n"
                "⚠️ 盘点只读；要把整理计划真正落地，需 /文件执行 + 管理员令牌确认。\n"
                "💡 v0.6 起索引会自动刷新，平时不必再单独发本指令；/文件整理 可一步出计划+令牌。"
                % (gid, n, len(result["folders"]), core.format_size(total),
                   len(result["errors"]), "（已截断到上限）" if result["truncated"] else "",
                   self.db_path)
            )
            if result["errors"]:
                text += "\n首批错误：" + "; ".join(result["errors"][:2])[:200]
            yield event.plain_result(text)
        except Exception as exc:
            logger.exception("[群文件AI管家] 盘点失败")
            yield event.plain_result("❌ 盘点失败：%s: %s" % (type(exc).__name__, str(exc)[:160]))

    @filter.platform_adapter_type(filter.PlatformAdapterType.AIOCQHTTP)
    @filter.command("文件整理计划", alias={"群文件整理计划"})
    async def cmd_plan(self, event: AstrMessageEvent):
        """基于规则生成 dry-run 分类整理计划，不执行任何写操作。"""
        gid, err = self._guard(event)
        if err:
            yield event.plain_result(err)
            return
        note = await self._freshen(gid, event, "plan")
        files = core.load_files(self.db_path, gid)
        if not files:
            yield event.plain_result("索引为空，请先执行 /文件盘点。")
            return
        cfg = self._section("classify")
        bot_folders = core.bot_created_folders(self.db_path, gid)
        plan = core.build_plan(files, cfg, bot_folders)
        path = core.save_plan(self.data_dir, gid, plan)
        dropped = core.supersede_stale(self.db_path, gid)
        self._log(gid, str(event.get_sender_id() or ""), "plan",
                  "moves=%d kept=%d preserved=%d unknown=%d bot_folders=%d superseded=%d"
                  % (len(plan["proposed_moves"]), len(plan["unchanged"]),
                     len(plan["preserved_in_place"]), len(plan["need_llm_fallback"]),
                     len(bot_folders), len(dropped)))
        # 目标分布，用于判断规则是否有效（防止「全塞一个桶」）
        by_subject = plan.get("by_subject") or {}
        by_target = plan.get("by_target") or {}
        top_sub = sorted(by_subject.items(), key=lambda x: -x[1])[:8]
        top_target = sorted(by_target.items(), key=lambda x: -x[1])[:12]
        sample = plan["proposed_moves"][:6]
        lines = [
            "📋 群 %s 整理计划（dry-run，不会执行）" % gid,
            "共 %d 个文件：建议移动 %d，已就位 %d，原地保留 %d，规则未命中 %d"
            % (plan["total_files"], len(plan["proposed_moves"]), len(plan["unchanged"]),
               len(plan["preserved_in_place"]), len(plan["need_llm_fallback"])),
            "分类：学科二级细化（分析→数学/实/复/泛函/调和，微分方程→常微分/偏微分…）",
            "目标文件夹 %d 个｜保留现有文件夹：%s｜未命中的保持原位：%s"
            % (len(by_target), "开" if plan["preserve_existing_folders"] else "关",
               "否（会搬进 %s）" % cfg.get("default_folder", "其他")
               if plan.get("move_unmatched_to_default") else "是"),
        ]
        if plan.get("min_bucket_size"):
            lines.append("小子学科阈值：少于 %d 条并入一级（避免一个文件一个夹）"
                         % plan["min_bucket_size"])
        if plan.get("reorganized_from_bot_folders"):
            lines.append("其中 %d 条来自机器人自己建的旧分类夹（如「分析」），将被重新细分到二级"
                         % plan["reorganized_from_bot_folders"])
        if plan.get("bot_folders"):
            lines.append("机器人自建夹（允许重排）：%s" % "、".join(plan["bot_folders"][:10]))
        if dropped:
            lines.append("已作废 %d 条旧的未完成待办（避免续跑旧计划）" % len(dropped))
        if top_sub:
            lines.append("按一级学科：" + "，".join("%s %d" % (k, v) for k, v in top_sub))
        if top_target:
            lines.append("按文件夹（前 12）：" + "，".join("%s %d" % (k, v) for k, v in top_target))
        if sample:
            lines.append("示例：")
            for m in sample:
                lines.append("  %s  %s → %s（%s）" %
                             (m["file_name"][:32], m["from"], m["to"], m["reason"][:28]))
        lines.append("计划文件：%s" % path)
        lines.append("⚠️ 本计划不会自动执行。确认无误后发送 /文件执行 获取审批令牌。")
        yield event.plain_result(note + "\n".join(lines))

    @filter.platform_adapter_type(filter.PlatformAdapterType.AIOCQHTTP)
    @filter.command("文件查重", alias={"群文件查重"})
    async def cmd_dedup(self, event: AstrMessageEvent):
        """大小分组 + 标题归一化 + 词集包含 + SHA256 内容哈希，只出报告不删除。"""
        gid, err = self._guard(event)
        if err:
            yield event.plain_result(err)
            return
        if not await self._ensure_bot(event):
            yield event.plain_result("❌ 未获取到 OneBot 客户端。")
            return
        note = await self._freshen(gid, event, "dedup")
        files = core.load_files(self.db_path, gid)
        if not files:
            yield event.plain_result("索引为空，请先执行 /文件盘点。")
            return
        cfg = self._section("dedup")
        yield event.plain_result(note +
            "正在生成只读查重报告……内容哈希需要下载文件，已按配置限制单文件与总量上限。")
        report, rpath, rerr = await self._dedup_scan_and_save(gid, cfg)
        if rerr or not report:
            yield event.plain_result("❌ 查重失败：%s" % (rerr or "未知错误"))
            return
        if not rpath:
            rpath = "(落盘失败)"

        iso = str(cfg.get("isolate_folder") or "重复文件待删")
        plan_path = None
        if bool(cfg.get("isolate_enabled")) and report["exact_duplicate_files"]:
            plan = core.dedup_plan(report, iso)
            if plan["proposed_moves"]:
                plan_path = core.save_plan(self.data_dir, gid, plan, prefix="dedup_plan")

        self._log(gid, str(event.get_sender_id() or ""), "dedup",
                  "exact_groups=%d dup_files=%d reclaim=%d hashed=%d cached=%d"
                  % (report["exact_groups"], report["exact_duplicate_files"],
                     report["reclaimable_bytes"], report["hashed_files"], report["cached_files"]))

        lines = [
            "🔍 群 %s 查重报告（只读，不删不移动）" % gid,
            "扫描 %d 个文件｜确认重复 %d 组 / 多出 %d 个副本 / 约 %s"
            % (len(files), report["exact_groups"], report["exact_duplicate_files"],
               core.format_size(report["reclaimable_bytes"])),
            "证据：内容哈希 %d 个（缓存命中 %d，下载 %s MB / 预算 %d MB）"
            % (report["hashed_files"], report["cached_files"], report["downloaded_mb"],
               report["budget_mb"]),
            "同名（去掉 (1)/来源水印）%d 组｜异名同源 %d 组｜仅大小相同 %d 组｜同书不同版本 %d 组"
            % (report["same_title_groups"], report["renamed_groups"],
               report["size_only_groups"], report["version_groups"]),
        ]
        shown = 0
        for g in report["groups"]:
            if g["kind"] != "exact" or shown >= 6:
                continue
            shown += 1
            keep = g.get("keep")
            drops = [m["file_name"] for m in g["members"] if m.get("role") == "duplicate"]
            lines.append("  ✅ %s ×%d｜留「%s」删「%s」"
                         % (core.format_size(g["size"]), len(g["members"]),
                            str(keep)[:28], "、".join(str(d)[:22] for d in drops[:3])))
        if not shown:
            lines.append("  （没有达到字节级相同的重复组）")
        pending = [g for g in report["groups"]
                   if g["kind"] != "exact" and g["confidence"] in ("high", "medium")]
        for g in pending[:4]:
            names = "、".join(str(m["file_name"])[:20] for m in g["members"][:3])
            lines.append("  ❔ %s ×%d（%s）：%s"
                         % (core.format_size(g["size"]), len(g["members"]),
                            "高度疑似" if g["confidence"] == "high" else "疑似", names))
        if report["versions"]:
            v = report["versions"][0]
            lines.append("  📚 同书不同版本 %d 组（如「%s」有 %d 个版本，建议保留）"
                         % (report["version_groups"], str(v.get("title"))[:24],
                            len(v["members"])))
        if plan_path:
            lines.append("🧾 已生成隔离计划（只移副本，不删除）：%s" % plan_path)
            lines.append("   执行：/文件执行 %s → 按令牌确认；随时可 /文件回滚" % iso)
        if report["exact_duplicate_files"]:
            if bool(cfg.get("delete_enabled", True)):
                lines.append("🧹 直接删掉这些副本：/文件清除重复（先出清单+令牌，确认后才真删，"
                             "**删除不可恢复**）")
            else:
                lines.append("如需直接删除副本：打开配置 dedup.delete_enabled 后 /文件清除重复。")
        lines.append("完整报告：%s" % rpath)
        yield event.plain_result("\n".join(lines))

    @filter.platform_adapter_type(filter.PlatformAdapterType.AIOCQHTTP)
    @filter.command("文件状态", alias={"群文件状态"})
    async def cmd_status(self, event: AstrMessageEvent):
        """查看索引与最近一次盘点状态。"""
        gid, err = self._guard(event)
        if err:
            yield event.plain_result(err)
            return
        note = await self._freshen(gid, event, "status")
        import sqlite3
        con = sqlite3.connect(self.db_path)
        try:
            row = con.execute(
                "SELECT scanned_at,file_count,folder_count,total_bytes FROM scans WHERE group_id=?",
                (gid,),
            ).fetchone()
        finally:
            con.close()
        if not row:
            exec_cfg0 = self._exec_cfg()
            lines0 = ["📊 群 %s" % gid, "尚无盘点记录，请先执行 /文件盘点。",
                      "写操作总开关：%s（每批 ≤%d）"
                      % ("ON" if exec_cfg0["enabled"] else "OFF", exec_cfg0["batch_size"])]
            if await self._ensure_bot(event):
                is_admin0, detail0 = await writer.bot_is_admin(self.bot, gid)
                lines0.append("机器人群管理权限：%s（%s）"
                              % ("✅ 是" if is_admin0 else ("❌ 否，写操作会被 QQ 拒绝"
                                                          if is_admin0 is False else "？未取到"),
                                 detail0))
            yield event.plain_result(note + "\n".join(lines0))
            return
        exec_cfg = self._exec_cfg()
        lines = [
            "📊 群 %s" % gid,
            "最近盘点：%s" % time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(row[0])),
            "文件 %d / 文件夹 %d / 合计 %s" % (row[1], row[2], core.format_size(row[3])),
            "写操作总开关：%s（每批 ≤%d，令牌 %ds 过期）"
            % ("ON" if exec_cfg["enabled"] else "OFF", exec_cfg["batch_size"], exec_cfg["ttl"]),
        ]
        if await self._ensure_bot(event):
            is_admin, detail = await writer.bot_is_admin(self.bot, gid)
            lines.append("机器人群管理权限：%s（%s）"
                         % ("✅ 是" if is_admin else ("❌ 否，写操作会被 QQ 拒绝" if is_admin is False
                                                     else "？未取到"), detail))
        else:
            lines.append("机器人群管理权限：？未获取到客户端")
        recs = core.recent_executions(self.db_path, gid, 3)
        if recs:
            lines.append("最近执行：")
            for r in recs:
                c = core.count_items(self.db_path, r["exec_id"])
                lines.append("  %s  %s  成功 %d / 失败 %d / 待办 %d"
                             % (r["exec_id"], r.get("state"),
                                c.get("moved", 0), c.get("failed", 0), c.get("pending", 0)))
            lines.append("回滚：/文件回滚 %s" % recs[0]["exec_id"])
        else:
            lines.append("尚无执行记录。")
        yield event.plain_result(note + "\n".join(lines))

    # ---------------- P2：审批执行 ----------------
    @filter.platform_adapter_type(filter.PlatformAdapterType.AIOCQHTTP)
    @filter.command("文件执行", alias={"群文件执行"})
    async def cmd_execute(self, event: AstrMessageEvent):
        """审批第一步：把最新计划落库为待办清单并下发一次性令牌，本身不移动任何文件。"""
        gid, err = self._guard(event)
        if err:
            yield event.plain_result(err)
            return
        exec_cfg = self._exec_cfg()
        if not exec_cfg["enabled"]:
            yield event.plain_result(
                "⚠️ 写操作总开关未开：插件配置 execution.enabled 需设为 true（改完重启 AstrBot）。")
            return
        if not await self._ensure_bot(event):
            yield event.plain_result("❌ 未获取到 OneBot 客户端。")
            return
        is_admin, detail = await writer.bot_is_admin(self.bot, gid)
        if is_admin is False:
            self._log(gid, str(event.get_sender_id() or ""), "execute_blocked",
                      "bot not group admin: %s" % detail)
            yield event.plain_result(
                "🚫 机器人当前不是群 %s 的管理员（%s）。\n"
                "群文件建夹/移动会被 QQ 直接拒绝（retCode=-36 not group admin），"
                "请先在 群设置 → 群管理 → 管理员 里把机器人设为管理员，再重新发送本指令。"
                % (gid, detail))
            return
        note = await self._freshen(gid, event, "execute")
        argv = self._argv(event)
        scope = (argv[0].strip() if argv else "")
        iso_folder = str(self._section("dedup").get("isolate_folder") or "重复文件待删")
        plan, path = self._latest_plan(gid)
        # 索引真的被刷新过时，旧计划里的 from 位置已经不可信：就地按最新群文件
        # 重建计划，用户不必再单独发 /文件整理计划（v0.6 的核心去麻烦点）。
        if note:
            fresh_files = core.load_files(self.db_path, gid)
            if fresh_files:
                ccfg = self._section("classify")
                plan = core.build_plan(fresh_files, ccfg,
                                       core.bot_created_folders(self.db_path, gid))
                path = core.save_plan(self.data_dir, gid, plan)
                core.supersede_stale(self.db_path, gid)
                note += "🔄 已按最新群文件重建整理计划\n"
        if scope and scope == iso_folder:
            dplan, dpath = self._latest_plan(gid, "dedup_plan")
            if dplan:
                plan, path = dplan, dpath
        if not plan:
            yield event.plain_result("没有可用计划，请先执行 /文件整理计划（去重隔离请先 /文件查重）。")
            return
        # 目标 → 计数；一级学科 → 其下所有目标（/文件执行 分析 一次跑完整组）
        targets: Dict[str, int] = {}
        subjects: Dict[str, set] = {}
        for m in plan.get("proposed_moves") or []:
            to = str(m.get("to") or "")
            targets[to] = targets.get(to, 0) + 1
            subj = str(m.get("subject") or to)
            subjects.setdefault(subj, set()).add(to)
        allowed: Optional[set] = None
        if scope:
            # 「分析」既可能是一级学科名，也可能是同名文件夹（规则兜底就会产出这个夹）。
            # 两者同名时必须**取并集**，否则 /文件执行 分析 只会跑那一个兜底夹。
            hit = False
            if scope in targets:
                allowed = {scope}
                hit = True
            if scope in subjects:
                allowed = (allowed or set()) | set(subjects[scope])
                hit = True
            if not hit:
                yield event.plain_result(
                    "❌ 没有名为「%s」的目标分类或学科。\n可用学科：\n%s\n可用文件夹：\n%s\n"
                    "用法：/文件执行 [学科 或 文件夹名]，不带参数则执行全部。"
                    % (scope,
                       "、".join("%s(%d)" % (k, sum(targets[t] for t in v))
                                for k, v in sorted(subjects.items(), key=lambda x: -sum(targets[t] for t in x[1]))),
                       "、".join("%s %d" % (k, v)
                                for k, v in sorted(targets.items(), key=lambda x: -x[1]))))
                return
        # 索引过期：计划里的 from 位置已不可信。但 v0.3.1 起执行层是「现场列举 + 按名字
        # 定位」，不再依赖索引里的 id，所以只要还有未跑完的执行，就允许直接续跑。
        last_id, last_fin = core.last_finished(self.db_path, gid)
        scanned = core.last_scan_at(self.db_path, gid)
        actor = str(event.get_sender_id() or "")
        bs = exec_cfg["batch_size"]
        exec_id, total, resumed = "", 0, False
        # note 非空 = 本次刚现场列举并刷新过索引，它一定比任何已结束的写操作新。
        # 整秒时间戳可能恰好与 finished_at 相同（用户写完立刻发下一条指令），
        # 这时不该再走「索引过期」拦截，否则自动补盘就白做了。
        if last_fin and scanned <= last_fin and not note:
            for r in core.recent_executions(self.db_path, gid, 5):
                if str(r.get("state") or "") not in ("running", "partial", "aborted"):
                    continue
                c = core.count_items(self.db_path, r["exec_id"])
                if c.get("pending", 0) > 0:
                    exec_id = str(r["exec_id"])
                    total = int(c["pending"])
                    resumed = True
                    break
            if not exec_id:
                yield event.plain_result(
                    "⚠️ 索引早于上次执行（%s 完成于 %s，索引停在 %s），本次自动补盘未成功。\n"
                    "请稍后重发本指令（会自动补盘），或手动 /文件盘点 + /文件整理计划。"
                    % (last_id,
                       time.strftime("%m-%d %H:%M", time.localtime(last_fin)),
                       time.strftime("%m-%d %H:%M", time.localtime(scanned))))
                return
        if not resumed:
            files = core.load_files(self.db_path, gid)
            if not files:
                yield event.plain_result("索引为空，请先执行 /文件盘点。")
                return
            exec_id, total = executor.prepare(self.db_path, gid, path or "", actor, plan,
                                              files, bs, only_to=allowed)
            if not total:
                yield event.plain_result("计划里没有需要移动的文件。")
                return
        token = core.new_token()
        expires = core.put_pending(self.db_path, token, gid, actor, "execute",
                                   {"exec_id": exec_id}, exec_cfg["ttl"])
        dist: Dict[str, int] = {}
        if resumed:
            for it in core.exec_items(self.db_path, exec_id, status="pending", limit=None):
                k = str(it.get("to_folder") or "")
                dist[k] = dist.get(k, 0) + 1
        else:
            for m in plan.get("proposed_moves") or []:
                to = str(m.get("to") or "")
                if allowed is not None and to not in allowed:
                    continue
                dist[to] = dist.get(to, 0) + 1
        top = sorted(dist.items(), key=lambda x: -x[1])[:8]
        preview = core.exec_items(self.db_path, exec_id, status="pending", limit=bs)
        batches = (total + bs - 1) // bs
        lines = [
            "%s %s（尚未移动任何文件）" % ("🔁 续跑未完成执行" if resumed else "🧾 已登记执行",
                                          exec_id),
            "范围：%s" % (("续上次剩余 %d 条" % total) if resumed
                          else (("仅「%s」" % scope) if scope else "全部待整理文件")),
            "待办 %d 条，按每批 ≤%d 分 %d 批；一次确认会连续跑完，失败自动熔断。" % (total, bs, batches),
            "目标目录 %d 个：" % len(dist) + "，".join("%s %d" % (k, v) for k, v in top),
            "第 1 批预览（%d 条）：" % len(preview),
        ]
        for it in preview:
            lines.append("  %s  %s → %s" % (str(it.get("file_name"))[:34],
                                            it.get("from_folder"), it.get("to_folder")))
        lines.append("审批令牌：%s（%d 分钟内有效，只能用一次，绑定本群与你）"
                     % (token, int((expires - time.time()) // 60)))
        lines.append("✅ 执行全部：/文件执行确认 %s" % token)
        lines.append("🧪 先试 10 条：/文件执行确认 %s 10" % token)
        lines.append("🛑 放弃：/文件执行取消")
        self._log(gid, actor, "execute_request", "%s total=%d batches=%d" % (exec_id, total, batches))
        yield event.plain_result(note + "\n".join(lines))

    @filter.platform_adapter_type(filter.PlatformAdapterType.AIOCQHTTP)
    @filter.command("文件执行确认", alias={"确认文件执行"})
    async def cmd_execute_confirm(self, event: AstrMessageEvent):
        """审批第二步：凭令牌分批真实移动，逐批校验 + 熔断 + 账本。"""
        gid, err = self._guard(event)
        if err:
            yield event.plain_result(err)
            return
        exec_cfg = self._exec_cfg()
        if not exec_cfg["enabled"]:
            yield event.plain_result("⚠️ 写操作总开关未开（execution.enabled=false）。")
            return
        if not await self._ensure_bot(event):
            yield event.plain_result("❌ 未获取到 OneBot 客户端。")
            return
        actor = str(event.get_sender_id() or "")
        # 参数容错：/文件执行确认 <令牌> [条数]、/文件执行确认 [条数]（令牌省略时取本管理员最近的）
        argv = self._argv(event)
        token = ""
        limit = 0
        for a in argv:
            u = a.strip()
            if not u:
                continue
            if u.isdigit():
                if not limit:
                    limit = max(1, int(u))
                continue
            if not token:
                token = u.upper()
        auto = False
        if not token:
            token = core.latest_pending(self.db_path, gid, actor, kind="execute") or ""
            auto = bool(token)
        if not token:
            yield event.plain_result(
                "❌ 没有可用令牌。用法：\n  先 /文件执行 [分类] 领取令牌\n"
                "  再 /文件执行确认 <令牌> [条数]（条数可省，令牌也可省=用最近那个）")
            return
        pend = core.get_pending(self.db_path, token, gid, actor, kind="execute")
        if not pend:
            tips = [
                "❌ 令牌无效 / 已使用 / 已过期 / 不属于你。",
                "令牌是 6 位字母数字（例：LPEH9K）。常见误用：",
                "  · 想只跑某个分类 → 先发 /文件执行 分析 领令牌，再发 /文件执行确认 <令牌>",
                "  · 想先试 10 条 → /文件执行确认 <令牌> 10（或直接 /文件执行确认 10 用最近令牌）",
            ]
            yield event.plain_result("\n".join(tips))
            return
        core.consume_pending(self.db_path, token)
        exec_id = str((pend.get("payload") or {}).get("exec_id") or "")
        rec = core.load_execution(self.db_path, exec_id)
        if not rec:
            yield event.plain_result("❌ 执行记录不存在：%s" % exec_id)
            return
        core.set_exec_state(self.db_path, exec_id, "running")
        moved_total = failed_total = batch_no = streak = 0
        created: List[str] = []
        warnings: List[str] = []
        fails: List[Tuple[str, str]] = []
        aborted: Optional[str] = None
        yield event.plain_result("🚀 开始执行 %s（每批 ≤%d，连续 %d 批有失败即熔断）%s……"
                                 % (exec_id, exec_cfg["batch_size"], exec_cfg["abort_streak"],
                                    "（使用最近令牌）" if auto else ""))
        while True:
            remain_cap = exec_cfg["max_total_moves"] - moved_total
            if remain_cap <= 0:
                aborted = "已达单次上限 %d 条" % exec_cfg["max_total_moves"]
                break
            n = min(exec_cfg["batch_size"], remain_cap)
            if limit:
                n = min(n, limit - moved_total)
            if n <= 0:
                break
            batch = executor.next_pending(self.db_path, exec_id, n)
            if not batch:
                break
            rep = await executor.run_batch(self.bot, self.db_path, gid, exec_id, batch,
                                          exec_cfg["delay_ms"], exec_cfg["verify"])
            batch_no += 1
            moved_total += len(rep["moved"])
            failed_total += len(rep["failed"])
            fails.extend(rep["failed"])
            warnings.extend(rep["warnings"])
            created.extend(rep["created"])
            streak = streak + 1 if rep["failed"] else 0
            if streak >= exec_cfg["abort_streak"]:
                aborted = "连续 %d 批出现失败，已熔断" % streak
                break
            done = moved_total + failed_total
            if done >= 20 and failed_total / float(done) > exec_cfg["max_fail_rate"]:
                aborted = "失败率 %.0f%% 超过阈值 %.0f%%" % (100.0 * failed_total / done,
                                                          100.0 * exec_cfg["max_fail_rate"])
                break
            if batch_no % 5 == 0:
                yield event.plain_result("… %s 进行中：成功 %d / 失败 %d（第 %d 批，已建夹 %d）"
                                         % (exec_id, moved_total, failed_total, batch_no,
                                            len(created)))
        counts = core.count_items(self.db_path, exec_id)
        pending_left = counts.get("pending", 0)
        if pending_left == 0:
            state = "done"
        elif aborted:
            state = "aborted"
        else:
            state = "partial"
        core.set_exec_state(self.db_path, exec_id, state, aborted)
        self._log(gid, actor, "execute_run",
                  "%s state=%s moved=%d failed=%d pending=%d abort=%s"
                  % (exec_id, state, counts.get("moved", 0), counts.get("failed", 0),
                     pending_left, aborted or ""))
        lines = [
            "%s 执行%s：%s" % ("✅" if state == "done" else ("⚠️" if state == "partial" else "🛑"),
                             "完成" if state == "done" else "中止", exec_id),
            "成功移动 %d / 失败 %d / 本次新建文件夹 %d 个" % (counts.get("moved", 0),
                                                          counts.get("failed", 0), len(set(created))),
            "剩余待办 %d 条" % pending_left,
        ]
        if aborted:
            lines.append("熔断原因：%s" % aborted)
        if fails:
            lines.append("失败示例：")
            for name, err in fails[:3]:
                lines.append("  %s：%s" % (str(name)[:30], str(err)[:80]))
            for _n, err in fails:
                hint = writer.hint_for(err)
                if hint:
                    lines.append("💡 " + hint)
                    break
        if warnings:
            lines.append("⚠️ 需复核 %d 条：%s" % (len(warnings),
                                              "、".join(str(w)[:24] for w in warnings[:3])))
        if created:
            lines.append("本次新建：%s" % "、".join(sorted(set(created))[:8]))
        lines.append("回滚全部：/文件回滚 %s" % exec_id)
        if counts.get("moved", 0):
            self._schedule_auto_scan(gid, "after_execute")
            lines.append("🔄 索引将自动刷新，下次直接 /文件整理 即可（无需再 /文件盘点）。")
        if pending_left:
            lines.append("继续剩余：重新发送 /文件执行（会生成新令牌）后确认，或先排查失败原因。")
        yield event.plain_result("\n".join(lines))

    @filter.platform_adapter_type(filter.PlatformAdapterType.AIOCQHTTP)
    @filter.command("文件执行取消", alias={"取消文件执行"})
    async def cmd_execute_cancel(self, event: AstrMessageEvent):
        gid, err = self._guard(event)
        if err:
            yield event.plain_result(err)
            return
        actor = str(event.get_sender_id() or "")
        n = sum(core.drop_pending(self.db_path, gid, actor, kind)
                for kind in ("execute", "rollback", "purge"))
        self._log(gid, actor, "execute_cancel", "dropped=%d" % n)
        yield event.plain_result("🛑 已撤销 %d 个待用审批令牌。" % n if n
                                 else "当前没有待用令牌。")

    @filter.platform_adapter_type(filter.PlatformAdapterType.AIOCQHTTP)
    @filter.command("文件回滚", alias={"群文件回滚"})
    async def cmd_rollback(self, event: AstrMessageEvent):
        """回滚第一步：列出某次执行里「已移动」的文件并下发令牌。"""
        gid, err = self._guard(event)
        if err:
            yield event.plain_result(err)
            return
        exec_cfg = self._exec_cfg()
        if not exec_cfg["enabled"]:
            yield event.plain_result("⚠️ 写操作总开关未开（execution.enabled=false）。")
            return
        if not await self._ensure_bot(event):
            yield event.plain_result("❌ 未获取到 OneBot 客户端。")
            return
        argv = self._argv(event)
        exec_id = (argv[0] if argv else "").strip()
        if not exec_id:
            # 忽略尚未实际移动文件的 pending 执行，只选择最近一次产生移动记录的执行。
            for r in core.recent_executions(self.db_path, gid, 10, kind="move"):
                c = core.count_items(self.db_path, r["exec_id"])
                if c.get("moved", 0) > 0:
                    exec_id = str(r["exec_id"])
                    break
        rec = core.load_execution(self.db_path, exec_id) if exec_id else None
        if not rec or str(rec.get("group_id")) != gid:
            yield event.plain_result(
                "❌ 找不到可回滚的执行：%s\n"
                "（回滚只针对「移动」类执行；重复清理是删除，无法回滚。）"
                % (exec_id or "(无)"))
            return
        rows = [r for r in core.exec_items(self.db_path, exec_id) if r.get("status") == "moved"]
        if not rows:
            yield event.plain_result("执行 %s 没有可回滚的文件（状态：%s）。"
                                     % (exec_id, rec.get("state")))
            return
        actor = str(event.get_sender_id() or "")
        token = core.new_token()
        expires = core.put_pending(self.db_path, token, gid, actor, "rollback",
                                   {"exec_id": exec_id}, exec_cfg["ttl"])
        lines = ["↩️ 回滚预览 %s" % exec_id,
                 "已移动 %d 条，将逐条移回原目录（同样每批 ≤%d，逐条校验）。"
                 % (len(rows), exec_cfg["batch_size"])]
        for r in rows[:5]:
            lines.append("  %s  %s → %s" % (str(r.get("file_name"))[:34],
                                            r.get("to_folder"), r.get("from_folder")))
        lines.append("审批令牌：%s（%d 分钟内有效，一次性）"
                     % (token, int((expires - time.time()) // 60)))
        lines.append("✅ 确认回滚：/文件回滚确认 %s" % token)
        self._log(gid, actor, "rollback_request", "%s items=%d" % (exec_id, len(rows)))
        yield event.plain_result("\n".join(lines))

    @filter.platform_adapter_type(filter.PlatformAdapterType.AIOCQHTTP)
    @filter.command("文件回滚确认", alias={"确认文件回滚"})
    async def cmd_rollback_confirm(self, event: AstrMessageEvent):
        gid, err = self._guard(event)
        if err:
            yield event.plain_result(err)
            return
        exec_cfg = self._exec_cfg()
        if not exec_cfg["enabled"]:
            yield event.plain_result("⚠️ 写操作总开关未开（execution.enabled=false）。")
            return
        if not await self._ensure_bot(event):
            yield event.plain_result("❌ 未获取到 OneBot 客户端。")
            return
        actor = str(event.get_sender_id() or "")
        argv = self._argv(event)
        token = (argv[0].strip().upper() if argv else "")
        if not token:
            token = core.latest_pending(self.db_path, gid, actor, kind="rollback") or ""
        if not token:
            yield event.plain_result(
                "❌ 没有可用令牌。用法：/文件回滚 <执行号> 领取令牌，再 /文件回滚确认 [令牌]。")
            return
        pend = core.get_pending(self.db_path, token, gid, actor, kind="rollback")
        if not pend:
            yield event.plain_result("❌ 令牌无效 / 已使用 / 已过期。请重新发送 /文件回滚。")
            return
        core.consume_pending(self.db_path, token)
        exec_id = str((pend.get("payload") or {}).get("exec_id") or "")
        rec = core.load_execution(self.db_path, exec_id)
        if not rec:
            yield event.plain_result("❌ 执行记录不存在：%s" % exec_id)
            return
        yield event.plain_result("↩️ 开始回滚 %s……" % exec_id)
        reverted_total = failed_total = batch_no = 0
        fails: List[Tuple[str, str]] = []
        while True:
            batch = executor.next_moved(self.db_path, exec_id, exec_cfg["batch_size"])
            if not batch:
                break
            rep = await executor.revert_batch(self.bot, self.db_path, gid, exec_id,
                                             batch, exec_cfg["delay_ms"])
            batch_no += 1
            reverted_total += len(rep["reverted"])
            failed_total += len(rep["failed"])
            fails.extend(rep["failed"])
            if batch_no % 5 == 0:
                yield event.plain_result("… 回滚进行中：已移回 %d / 失败 %d（第 %d 批）"
                                         % (reverted_total, failed_total, batch_no))
        counts = core.count_items(self.db_path, exec_id)
        state = "rolled_back" if counts.get("moved", 0) == 0 else "rollback_partial"
        core.set_exec_state(self.db_path, exec_id, state,
                            "reverted=%d failed=%d" % (reverted_total, failed_total))
        self._log(gid, actor, "rollback_run",
                  "%s reverted=%d failed=%d" % (exec_id, reverted_total, failed_total))
        lines = ["%s 回滚%s：%s" % ("✅" if state == "rolled_back" else "⚠️",
                                  "完成" if state == "rolled_back" else "部分完成", exec_id),
                 "已移回 %d 条 / 失败 %d 条 / 仍留在目标夹 %d 条"
                 % (counts.get("reverted", 0), counts.get("revert_failed", 0), counts.get("moved", 0))]
        for name, err in fails[:3]:
            lines.append("  %s：%s" % (str(name)[:30], str(err)[:80]))
        for _n, err in fails:
            hint = writer.hint_for(err)
            if hint:
                lines.append("💡 " + hint)
                break
        if reverted_total:
            self._schedule_auto_scan(gid, "after_rollback")
            lines.append("🔄 索引将自动刷新，下次直接 /文件整理 即可。")
        lines.append("提示：回滚只移文件，不会删除执行时新建的空文件夹。")
        yield event.plain_result("\n".join(lines))

    @filter.platform_adapter_type(filter.PlatformAdapterType.AIOCQHTTP)
    @filter.command("文件写入自检", alias={"群文件写入自检"})
    async def cmd_selftest(self, event: AstrMessageEvent):
        """P0b：真实但可逆的写路径自检（建夹 → 移入最小文件 → 移回 → 删夹）。"""
        gid, err = self._guard(event)
        if err:
            yield event.plain_result(err)
            return
        if not self._write_enabled():
            yield event.plain_result("⚠️ 写操作总开关未开（execution.enabled=false），自检也需要写权限。")
            return
        if not await self._ensure_bot(event):
            yield event.plain_result("❌ 未获取到 OneBot 客户端。")
            return
        is_admin, detail = await writer.bot_is_admin(self.bot, gid)
        if is_admin is False:
            yield event.plain_result(
                "🚫 自检未开始：机器人不是群 %s 的管理员（%s）。\n"
                "建夹一定会被 QQ 以 retCode=-36 拒绝，请先设置管理员。" % (gid, detail))
            return
        yield event.plain_result("🧪 开始写权限自检：会建一个临时文件夹、移动 1 个最小文件再移回，全程可逆。")
        try:
            report = await writer.selftest(self.bot, gid, str(event.get_sender_id() or "selftest"))
        except Exception as exc:
            logger.exception("[群文件AI管家] 写自检异常")
            yield event.plain_result("❌ 自检异常：%s: %s" % (type(exc).__name__, str(exc)[:160]))
            return
        try:
            path = os.path.join(self.data_dir, "selftest_last.json")
            with open(path, "w", encoding="utf-8") as f:
                json.dump(report, f, ensure_ascii=False, indent=2)
        except Exception:
            path = "(结果落盘失败)"
        self._log(gid, str(event.get_sender_id() or ""), "selftest",
                  json.dumps(report.get("steps"), ensure_ascii=False)[:1500])
        yield event.plain_result(writer.selftest_text(report) + "\n结果文件：%s" % path)

    # ---------------- v0.5：重复文件清除（真正删除） ----------------
    @filter.platform_adapter_type(filter.PlatformAdapterType.AIOCQHTTP)
    @filter.command("文件清除重复", alias={"文件去重", "群文件去重", "清除重复文件"})
    async def cmd_purge(self, event: AstrMessageEvent):
        """审批第一步：生成「删除副本」清单 + 令牌。**本身不删除任何文件。**"""
        gid, err = self._guard(event)
        if err:
            yield event.plain_result(err)
            return
        exec_cfg = self._exec_cfg()
        if not exec_cfg["enabled"]:
            yield event.plain_result(
                "⚠️ 写操作总开关未开：插件配置 execution.enabled 需设为 true（改完重启 AstrBot）。")
            return
        dcfg = self._section("dedup")
        if not bool(dcfg.get("delete_enabled", True)):
            yield event.plain_result(
                "⚠️ 删除开关未开（dedup.delete_enabled=false）。\n"
                "也可先用「先隔离后人工删」：打开 dedup.isolate_enabled，/文件查重 会生成隔离计划，"
                "再用 /文件执行 重复文件待删 把副本移进隔离夹（可回滚）。")
            return
        if not await self._ensure_bot(event):
            yield event.plain_result("❌ 未获取到 OneBot 客户端。")
            return
        is_admin, detail = await writer.bot_is_admin(self.bot, gid)
        if is_admin is False:
            self._log(gid, str(event.get_sender_id() or ""), "purge_blocked",
                      "bot not group admin: %s" % detail)
            yield event.plain_result(
                "🚫 机器人当前不是群 %s 的管理员（%s），删除会被 QQ 拒绝（retCode=-36）。"
                % (gid, detail))
            return

        note = await self._freshen(gid, event, "purge")
        files = core.load_files(self.db_path, gid)
        if not files:
            yield event.plain_result("索引为空，请先执行 /文件盘点。")
            return

        # 零风险能力探测：拿不存在的 file_id 试一次 delete_group_file。
        # 老版 NapCat 没有这个 action，早点说清楚，别等确认后逐条失败。
        supported, why = await writer.delete_supported(self.bot, gid)
        if supported is False:
            self._log(gid, str(event.get_sender_id() or ""), "purge_unsupported", why)
            yield event.plain_result(
                "🚫 这版 NapCat 没提供删除群文件接口（%s），无法直接清除。\n"
                "两条可选路：\n"
                "  1. 升级 NapCat 到带 delete_group_file 的版本后重试；\n"
                "  2. 打开配置 dedup.isolate_enabled，/文件查重 生成隔离计划，"
                "再用 /文件执行 重复文件待删 把副本移进隔离夹（可回滚），由你在 QQ 里手动删。"
                % why)
            return

        actor = str(event.get_sender_id() or "")
        argv = self._argv(event)
        cap = int(dcfg.get("delete_max_per_run") or 60)
        if argv and argv[0].isdigit():
            cap = max(1, min(cap, int(argv[0])))

        ttl = int(dcfg.get("report_ttl_sec") or 1800)
        report, _rpath = core.latest_dedup_report(self.data_dir, gid, ttl)
        # 上次删除之后群文件已经变了：旧报告里的副本可能已经被删掉，继续用会给出
        # 「待删但已不存在」的清单，所以强制重扫（哈希有缓存，通常很快）。
        last_del = core.last_delete_finished(self.db_path, gid)
        if report is not None and last_del and int(report.get("created_at") or 0) <= last_del:
            report = None
        reused = report is not None
        if report is None:
            yield event.plain_result(
                "没有可复用的查重报告，正在现扫（要下载同尺寸候选算 SHA256，约 1~3 分钟）……")
            report, _rpath, rerr = await self._dedup_scan_and_save(gid, dcfg)
            if rerr or not report:
                yield event.plain_result("❌ 查重失败：%s" % (rerr or "未知错误"))
                return

        plan = core.dedup_delete_plan(
            report, max_items=cap,
            allow_metadata_only=bool(dcfg.get("allow_metadata_only")))
        if not plan["proposed_moves"]:
            lines = [
                "🧹 没有可安全删除的副本。",
                "确认重复 %d 组 / 多出 %d 个副本"
                % (report.get("exact_groups", 0), report.get("exact_duplicate_files", 0)),
            ]
            if report.get("exact_duplicate_files") == 0:
                lines.append("说明：没有字节级相同的文件。同名不同大小属于「同书不同版本」，"
                             "改名但内容不同也不该删。")
            elif plan.get("skipped_metadata_groups"):
                lines.append("有 %d 组只是文件名相似、没拿到内容哈希，不会删除。"
                             % plan["skipped_metadata_groups"])
            yield event.plain_result("\n".join(lines))
            return

        path = core.save_plan(self.data_dir, gid, plan, prefix="delete_plan")
        exec_id, total = executor.prepare_delete(self.db_path, gid, path, actor, plan,
                                                exec_cfg["batch_size"])
        token = core.new_token()
        expires = core.put_pending(self.db_path, token, gid, actor, "purge",
                                   {"exec_id": exec_id}, exec_cfg["ttl"])
        self._log(gid, actor, "purge_request",
                  "%s delete=%d reclaim=%d cap=%d reused_report=%s"
                  % (exec_id, total, plan["reclaimable_bytes"], cap, reused))

        # 预览：按「保留件」归组，最多 6 组
        preview: Dict[Tuple[str, str], List[str]] = {}
        for m in plan["proposed_moves"]:
            k = (str(m.get("keep_folder") or ""), str(m.get("keep_name") or ""))
            preview.setdefault(k, []).append("%s（%s）" % (str(m.get("file_name"))[:34],
                                                         m.get("from")))
        batches = (total + exec_cfg["batch_size"] - 1) // exec_cfg["batch_size"]
        lines = [
            "🧹 重复清理清单（尚未删除任何文件）",
            "扫描 %d 个文件｜确认重复 %d 组｜本批可删 %d 个副本｜可释放 %s%s"
            % (len(files), report.get("exact_groups", 0), total,
               core.format_size(plan["reclaimable_bytes"]),
               ("（上限 %d 条）" % cap) if total >= cap else ""),
            "证据：字节级 SHA256 相同（不是只比文件名）%s"
            % (("；复用 %d 分钟前的查重报告" % int(report.get("_age", 0) // 60)) if reused else ""),
            "执行前重新下载并核对两份文件，无法确认的一律跳过。每组保留 1 个：",
        ]
        for i, ((kf, kn), drops) in enumerate(preview.items()):
            if i >= 6:
                lines.append("  …还有 %d 组" % (len(preview) - 6))
                break
            lines.append("  ✅ 留「%s」%s" % (str(kn)[:40], ("（%s）" % kf) if kf != "根目录" else ""))
            for d in drops[:3]:
                lines.append("     ✗ 删 %s" % d)
            if len(drops) > 3:
                lines.append("     ✗ 删 …（另 %d 个）" % (len(drops) - 3))
        lines.append("按每批 ≤%d 分 %d 批；确认后一次性跑完，连续 %d 批失败即熔断。"
                     % (exec_cfg["batch_size"], batches, exec_cfg["abort_streak"]))
        lines.append("审批令牌：%s（%d 分钟内有效，只能用一次，绑定本群与你）"
                     % (token, int((expires - time.time()) // 60)))
        lines.append("⚠️ 删除**不可恢复**：真正执行前会把清单（文件名/大小/SHA256/保留件）"
                     "落盘到 data/dedup/，事后可据此核对。")
        lines.append("✅ 执行全部：/文件清除重复确认 %s" % token)
        lines.append("🧪 先试 %d 条：/文件清除重复确认 %s %d"
                     % (min(5, total), token, min(5, total)))
        lines.append("🛑 放弃：/文件执行取消（撤销全部待用令牌）")
        if note:
            lines.insert(0, note.rstrip())
        yield event.plain_result("\n".join(lines))

    @filter.platform_adapter_type(filter.PlatformAdapterType.AIOCQHTTP)
    @filter.command("文件清除重复确认", alias={"确认文件清除", "确认清除重复"})
    async def cmd_purge_confirm(self, event: AstrMessageEvent):
        """审批第二步：凭令牌分批**真正删除**重复副本（先落盘清单，逐批校验保留件）。"""
        gid, err = self._guard(event)
        if err:
            yield event.plain_result(err)
            return
        exec_cfg = self._exec_cfg()
        if not exec_cfg["enabled"]:
            yield event.plain_result("⚠️ 写操作总开关未开（execution.enabled=false）。")
            return
        if not await self._ensure_bot(event):
            yield event.plain_result("❌ 未获取到 OneBot 客户端。")
            return
        dcfg = self._section("dedup")
        actor = str(event.get_sender_id() or "")
        argv = self._argv(event)
        if not dcfg.get("delete_enabled", True) or not dcfg.get("enable_content_hash"):
            yield event.plain_result("删除或内容哈希已关闭，未执行。")
            return
        if not 1 <= len(argv) <= 2 or (len(argv) == 2 and
                (not argv[1].isascii() or not argv[1].isdigit() or len(argv[1]) > 6 or int(argv[1]) < 1)):
            yield event.plain_result("请明确指定本次令牌：/文件清除重复确认 <令牌> [条数]")
            return
        token = argv[0].strip().upper()
        limit = int(argv[1]) if len(argv) == 2 else 0
        if core.has_running_execution(self.db_path, gid):
            yield event.plain_result("本群已有写任务进行中，请稍后重试。")
            return
        pend = core.get_pending(self.db_path, token, gid, actor, kind="purge")
        if not pend:
            yield event.plain_result(
                "❌ 令牌无效 / 已使用 / 已过期 / 不属于你（6 位字母数字，例：LPEH9K）。")
            return
        if not core.consume_pending(self.db_path, token):
            yield event.plain_result("令牌已使用或撤销，未执行。")
            return
        exec_id = str((pend.get("payload") or {}).get("exec_id") or "")
        rec = core.load_execution(self.db_path, exec_id)
        if not rec:
            yield event.plain_result("❌ 删除记录不存在：%s" % exec_id)
            return
        if (rec.get("kind") != "delete" or rec.get("group_id") != gid or
                rec.get("actor") != actor or rec.get("state") != "pending"):
            yield event.plain_result("❌ %s 清单身份或状态不匹配，未执行。" % exec_id)
            return

        items_all = core.exec_items(self.db_path, exec_id, limit=None)
        try:
            manifest = core.write_delete_manifest(self.data_dir, gid, exec_id, actor, items_all)
        except Exception as exc:
            logger.warning("[群文件AI管家] 删除清单落盘失败: %s", exc)
            yield event.plain_result("删除清单保存失败，未删除任何文件。请重新申请。")
            return

        budget = [int(dcfg.get("max_download_mb_total") or 400) * 1024 * 1024]
        core.set_exec_state(self.db_path, exec_id, "running")
        cap = int(dcfg.get("delete_max_per_run") or 60)
        if limit:
            cap = min(cap, limit)
        deleted_total = failed_total = skipped_total = freed = batch_no = streak = 0
        rows_all: List[Dict[str, Any]] = []
        fails: List[Tuple[str, str]] = []
        skips: List[Tuple[str, str]] = []
        warns: List[str] = []
        aborted: Optional[str] = None
        yield event.plain_result(
            "🚀 开始删除 %s（每批 ≤%d，最多 %d 条；清单已落盘：%s）……"
            % (exec_id, exec_cfg["batch_size"], cap, manifest))
        while True:
            remain_cap = cap - deleted_total
            if remain_cap <= 0:
                aborted = "已达单次上限 %d 条（可再次 /文件清除重复 继续）" % cap
                break
            n = min(exec_cfg["batch_size"], remain_cap)
            batch = executor.next_pending(self.db_path, exec_id, n)
            if not batch:
                break
            rep = await executor.run_delete_batch(self.bot, self.db_path, gid, exec_id, batch,
                                                 exec_cfg["delay_ms"], exec_cfg["verify"],
                                                 budget=budget, timeout=int(dcfg.get("download_timeout_sec") or 20),
                                                 max_size=int(dcfg.get("max_hash_mb") or 30) * 1024 * 1024)
            batch_no += 1
            deleted_total += len(rep["deleted"])
            failed_total += len(rep["failed"])
            skipped_total += len(rep["skipped"])
            freed += int(rep.get("bytes") or 0)
            rows_all.extend(rep.get("rows") or [])
            fails.extend(rep["failed"])
            skips.extend(rep["skipped"])
            warns.extend(rep["warnings"])
            streak = streak + 1 if rep["failed"] else 0
            if streak >= exec_cfg["abort_streak"]:
                aborted = "连续 %d 批出现失败，已熔断" % streak
                break
            done = deleted_total + failed_total
            if done >= 20 and failed_total / float(done) > exec_cfg["max_fail_rate"]:
                aborted = "失败率 %.0f%% 超过阈值 %.0f%%" % (100.0 * failed_total / done,
                                                          100.0 * exec_cfg["max_fail_rate"])
                break
            if batch_no % 5 == 0:
                yield event.plain_result("… %s 进行中：已删 %d / 失败 %d / 释放 %s"
                                         % (exec_id, deleted_total, failed_total,
                                            core.format_size(freed)))

        if rows_all:
            core.drop_index_rows(self.db_path, gid, rows_all)
        counts = core.count_items(self.db_path, exec_id)
        pending_left = counts.get("pending", 0)
        if pending_left == 0:
            state = "done"
        elif aborted:
            state = "aborted"
        else:
            state = "partial"
        core.set_exec_state(self.db_path, exec_id, state, aborted)
        self._log(gid, actor, "purge_run",
                  "%s state=%s deleted=%d failed=%d skipped=%d freed=%d abort=%s"
                  % (exec_id, state, deleted_total, failed_total, skipped_total, freed,
                     aborted or ""))
        lines = [
            "%s 重复清理%s：%s" % ("✅" if state == "done" else "⚠️", 
                                 "完成" if state == "done" else "中止", exec_id),
            "删除 %d 个副本 / 失败 %d / 跳过 %d / 释放 %s"
            % (deleted_total, failed_total, skipped_total, core.format_size(freed)),
        ]
        if aborted:
            lines.append("中止原因：%s" % aborted)
        if skips:
            lines.append("复核未通过，已跳过：")
            for name, why in skips[:3]:
                lines.append("  %s：%s" % (str(name)[:28], str(why)[:70]))
        if fails:
            lines.append("失败示例：")
            for name, e in fails[:3]:
                lines.append("  %s：%s" % (str(name)[:28], str(e)[:70]))
            for _n, e in fails:
                hint = writer.hint_for(e)
                if hint:
                    lines.append("💡 " + hint)
                    break
        if warns:
            lines.append("⚠️ 需复核：%s" % "；".join(str(w)[:60] for w in warns[:3]))
        lines.append("🧾 删除清单：%s" % manifest)
        if pending_left:
            lines.append("剩余 %d 条未处理：重新 /文件清除重复 会按当前实际情况重新核对清单。"
                         % pending_left)
        self._schedule_auto_scan(gid, "after_purge")
        lines.append("🔄 索引将自动刷新，下次直接 /文件整理 即可。")
        lines.append("❗ 删除不可回滚。若误删，可用清单里的「保留件」核对；"
                     "需要恢复只能重新上传原文件。")
        yield event.plain_result("\n".join(lines))
