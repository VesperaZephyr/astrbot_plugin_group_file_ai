# -*- coding: utf-8 -*-
"""群文件 AI 管家 · 审批执行层（P2 / v0.3.1）。

一次执行的完整生命周期：
    /文件整理计划 → 计划 JSON
    /文件执行 [分类]  → 落库为「待办清单」+ 下发一次性令牌（TTL，绑定群与管理员）
    /文件执行确认 T [条数] → 每批 ≤batch_size 条真实移动，逐批校验，失败熔断
    /文件回滚 E       → 按账本逐条移回原目录（同样需要令牌确认）

写操作不依赖索引里长期保存的文件和文件夹 ID。执行前重新列举，并在同一批次内连续处理。）

其它设计要点：
  * 审批不是「一次处理大量文件」：令牌一次性、10 分钟过期、绑定 (群, 管理员)；
  * 熔断：连续 N 批有失败或失败率超阈值立即停，避免批量造灾；
  * 每条移动都写 exec_items 账本，回滚不依赖「记得刚才做了什么」；
  * 目标文件夹存在即复用（不覆盖人工文件夹），没有才新建。
"""
from __future__ import annotations

import asyncio
import time
from collections import OrderedDict
from typing import Any, Dict, List, Optional, Tuple

from astrbot.api import logger

from . import core, writer


def new_exec_id() -> str:
    return "ex" + time.strftime("%Y%m%d%H%M%S")


def build_items(plan: Dict[str, Any], files: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """把计划里的移动建议变成可执行条目。

    **不再携带任何 id**（file_id/folder_id 都会失效）；只留名字 + 大小，
    执行时现场列举解析。大小用于区分同名文件。
    """
    by_id = {str(f.get("file_id")): f for f in files}
    items: List[Dict[str, Any]] = []
    for m in plan.get("proposed_moves") or []:
        row = by_id.get(str(m.get("file_id") or "")) or {}
        items.append({
            "file_name": m.get("file_name"),
            # 去重隔离计划不带 file_id（来自查重报告），但自带 size，优先用它
            "file_size": int(m.get("size") or row.get("file_size") or 0),
            "from": m.get("from") or "根目录",
            "to": m.get("to"),
        })
    return items


def prepare(db_path: str, group_id: str, plan_path: str, actor: str,
            plan: Dict[str, Any], files: List[Dict[str, Any]],
            batch_size: int, only_to: Optional[Any] = None) -> Tuple[str, int]:
    """登记执行清单。

    only_to 可以是单个目标名，也可以是名字集合（/文件执行 分析 会把该一级学科
    下的实分析/复分析/泛函分析…一次性纳入）。空表示全部。
    """
    items = build_items(plan, files)
    if only_to:
        wanted = {str(x) for x in (only_to if isinstance(only_to, (set, list, tuple)) else [only_to])}
        items = [it for it in items if str(it.get("to") or "") in wanted]
    exec_id = new_exec_id()
    suffix = 0
    while core.load_execution(db_path, exec_id):
        suffix += 1
        exec_id = new_exec_id() + "-%d" % suffix
    scope_txt = "" if not only_to else (
        " scope=%s" % (only_to if isinstance(only_to, str) else "/".join(sorted(only_to))))
    note = "moves=%d kept=%d preserved=%d unknown=%d%s" % (
        len(items), len(plan.get("unchanged") or []),
        len(plan.get("preserved_in_place") or []), len(plan.get("need_llm_fallback") or []),
        scope_txt)
    core.create_execution(db_path, exec_id, group_id, plan_path, actor, items,
                          int(batch_size), note)
    return exec_id, len(items)


def next_pending(db_path: str, exec_id: str, limit: int,
                 to_folder: Optional[str] = None) -> List[Dict[str, Any]]:
    """取下一批待办；to_folder 非空时只取该分类（支持 /文件执行 分析）。"""
    rows = core.exec_items(db_path, exec_id, status="pending", limit=None)
    if to_folder:
        rows = [r for r in rows if str(r.get("to_folder") or "") == to_folder]
    return rows[:int(limit)]


def next_moved(db_path: str, exec_id: str, limit: int) -> List[Dict[str, Any]]:
    rows = core.exec_items(db_path, exec_id, limit=None)
    return [r for r in rows if r.get("status") in ("moved",)][:limit]


def _mark_failed(db_path: str, exec_id: str, rows: List[Dict[str, Any]],
                 reason: str, failed: List[Tuple[str, str]]) -> None:
    now = int(time.time())
    for it in rows:
        core.update_item(db_path, exec_id, int(it["seq"]), status="failed",
                         error=str(reason)[:300], ts=now)
        failed.append((str(it.get("file_name") or ""), str(reason)))


async def _fresh_root(bot: Any, group_id: str) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    payload, err = await writer.list_dir(bot, group_id, writer.ROOT)
    if err or payload is None:
        return None, err or "根目录列举失败"
    return writer.snapshot(payload), None


async def ensure_folders(bot: Any, group_id: str, names: List[str]) -> Tuple[List[str], List[str]]:
    """批量补齐目标文件夹：先列举一次看已有哪些，只建缺的，建完由调用方重新列举。

    返回 (新建成功的名字, 失败说明)。
    """
    created: List[str] = []
    errs: List[str] = []
    if not names:
        return created, errs
    snap, err = await _fresh_root(bot, group_id)
    if snap is None:
        return created, ["列举根目录失败: %s" % err]
    missing = [n for n in names if writer.resolve_folder(snap, n) is None]
    for n in missing:
        ok, cerr = await writer.create_folder(bot, group_id, n)
        if ok:
            created.append(n)
            logger.info("[群文件AI管家] 已创建文件夹 %s（群 %s）", n, group_id)
        else:
            errs.append("%s: %s" % (n, cerr))
    return created, errs


def _drop_from_snap(snap: Dict[str, Any], name: str, file_id: str) -> None:
    """从「本次列举」的快照里移除已移动的文件。

    同目录里可能存在多个**同名同大小**的文件（群文件允许重名），只靠名字+大小
    无法区分实例；不移除就会反复 move 同一个（已失效的）file_id。
    """
    try:
        lst = (snap.get("files_by_name") or {}).get(name) or []
        lst = [x for x in lst if str(x.get("file_id")) != file_id]
        if lst:
            snap["files_by_name"][name] = lst
        else:
            (snap.get("files_by_name") or {}).pop(name, None)
    except Exception:
        pass


STALE_MARKS = ("fileuuid not found", "retcode=1200", "real fileuuid")


def is_stale(err: Any) -> bool:
    """判断失败是不是「句柄过期」这一类（可重试），而不是逻辑错误（重试无意义）。"""
    s = str(err or "").lower()
    return any(m in s for m in STALE_MARKS)


async def _move_one(bot: Any, group_id: str, it: Dict[str, Any]) -> Tuple[bool, Optional[str]]:
    """单条移动：**自己现场列举**再动手，专用于重试路径（保证句柄最新）。"""
    snap, err = await _fresh_root(bot, group_id)
    if snap is None:
        return False, "重新列举根目录失败: %s" % err
    tgt_id = writer.resolve_folder(snap, str(it.get("to_folder") or ""))
    if not tgt_id:
        return False, "重试时目标夹「%s」不存在" % it.get("to_folder")
    src_name = str(it.get("from_folder") or "根目录")
    if writer.is_root(src_name):
        src_id, src_snap = writer.ROOT, snap
    else:
        src_id = writer.resolve_folder(snap, src_name)
        if not src_id:
            return False, "重试时源夹「%s」不存在" % src_name
        payload, serr = await writer.list_dir(bot, group_id, src_id)
        if serr or payload is None:
            return False, "重试时列举源夹失败: %s" % (serr or "")
        src_snap = writer.snapshot(payload)
    f = writer.pick_file(src_snap, str(it.get("file_name") or ""), it.get("file_size"))
    if not f:
        return False, "重试时源目录已找不到该文件"
    return await writer.move_file(bot, group_id, str(f["file_id"]), src_id, tgt_id)


async def run_batch(bot: Any, db_path: str, group_id: str, exec_id: str,
                    batch: List[Dict[str, Any]], delay_ms: int = 300,
                    verify: bool = True) -> Dict[str, Any]:
    """执行一批（调用方保证 len(batch) <= batch_size）。

    关键顺序（不能改）：
      1. 补齐本批涉及的目标文件夹（建夹会改变根目录 → 必须重新列举）；
      2. **按源目录分组**，每组开头重新列举根目录拿新鲜的 folder_id；
      3. 组内连续 move，中间不列举（列举会把刚拿到的 id 挤出 NapCat 的 LRU）；
      4. 全部搬完才 verify。
    """
    moved: List[str] = []
    failed: List[Tuple[str, str]] = []
    warnings: List[str] = []
    created: List[str] = []
    touched: Dict[str, List[Tuple[int, str, Optional[int]]]] = {}
    stale_todo: List[Tuple[int, Dict[str, Any], str]] = []

    if not batch:
        return {"moved": moved, "failed": failed, "warnings": warnings, "created": created}

    # 1) 补齐目标夹（一批一次，避免逐条建夹反复列举）
    wants: List[str] = []
    for it in batch:
        n = str(it.get("to_folder") or "").strip()
        if n and not writer.is_root(n) and n not in wants:
            wants.append(n)
    created, cerrs = await ensure_folders(bot, group_id, wants)
    warnings.extend(cerrs)

    # 2) 按源目录分组，逐组处理
    groups: "OrderedDict[str, List[Dict[str, Any]]]" = OrderedDict()
    for it in batch:
        src = str(it.get("from_folder") or "根目录")
        groups.setdefault(src, []).append(it)

    for src, items in groups.items():
        snap, err = await _fresh_root(bot, group_id)
        if snap is None:
            _mark_failed(db_path, exec_id, items, "列举根目录失败: %s" % err, failed)
            continue

        if writer.is_root(src):
            src_id, src_snap = writer.ROOT, snap
        else:
            src_id = writer.resolve_folder(snap, src)
            if not src_id:
                _mark_failed(db_path, exec_id, items, "源文件夹「%s」已不存在" % src, failed)
                continue
            payload, serr = await writer.list_dir(bot, group_id, src_id)
            if serr or payload is None:
                _mark_failed(db_path, exec_id, items, "列举源夹失败: %s" % (serr or ""), failed)
                continue
            src_snap = writer.snapshot(payload)

        for it in items:
            seq = int(it["seq"])
            name = str(it.get("file_name") or "")
            target_name = str(it.get("to_folder") or "")
            size = it.get("file_size")

            tgt_id = writer.resolve_folder(snap, target_name)
            if not tgt_id:
                reason = "目标夹「%s」不存在（建夹可能失败：%s）" % (
                    target_name, "；".join(cerrs) if cerrs else "未知")
                core.update_item(db_path, exec_id, seq, status="failed",
                                 error=reason[:300], ts=int(time.time()))
                failed.append((name, reason))
                continue

            f = writer.pick_file(src_snap, name, size)
            if not f:
                reason = "源目录里已找不到该文件（可能已被手动移动/删除）"
                core.update_item(db_path, exec_id, seq, status="failed",
                                 error=reason, ts=int(time.time()))
                failed.append((name, reason))
                continue

            fid = str(f.get("file_id") or "")
            core.update_item(db_path, exec_id, seq, to_folder_id=tgt_id,
                             file_id_old=fid, ts=int(time.time()))
            ok, merr = await writer.move_file(bot, group_id, fid, src_id, tgt_id)
            if ok:
                core.update_item(db_path, exec_id, seq, status="moved", error=None,
                                 ts=int(time.time()))
                moved.append(name)
                touched.setdefault(target_name, []).append(
                    (seq, name, int(f.get("file_size") or 0)))
                _drop_from_snap(src_snap, name, fid)
            else:
                core.update_item(db_path, exec_id, seq, status="failed",
                                 error=str(merr)[:300], ts=int(time.time()))
                # 句柄过期类失败先留着，批末重新列举后统一重试一次
                if is_stale(merr):
                    stale_todo.append((seq, it, name))
                else:
                    failed.append((name, str(merr)))
            if delay_ms > 0:
                await asyncio.sleep(delay_ms / 1000.0)

    # 2.5) 句柄过期自愈：重新列举后逐条重试（NapCat 的 file_id 会被任何列举挤掉，
    #      包括别的插件和定时任务 —— 只有重新列举才能拿到新句柄）
    rescued = 0
    for seq, it, name in stale_todo:
        ok, merr = await _move_one(bot, group_id, it)
        if ok:
            core.update_item(db_path, exec_id, seq, status="moved", error=None,
                             ts=int(time.time()))
            moved.append(name)
            rescued += 1
            touched.setdefault(str(it.get("to_folder") or ""), []).append(
                (seq, name, it.get("file_size")))
        else:
            core.update_item(db_path, exec_id, seq, status="failed",
                             error=str(merr)[:300], ts=int(time.time()))
            failed.append((name, str(merr)))
        if delay_ms > 0:
            await asyncio.sleep(delay_ms / 1000.0)
    if rescued:
        logger.info("[群文件AI管家] %s 句柄过期自愈成功 %d 条", exec_id, rescued)
        warnings.append("句柄过期自愈 %d 条" % rescued)

    # 3) 批末校验：重新列举目标夹，按名字 + 大小确认真的到位
    if verify and touched:
        # 先一次性拿全目标夹的 folder_id，再连续列举（避免边列举边失效）
        snap_v, _verr = await _fresh_root(bot, group_id)
        targets: Dict[str, Optional[str]] = {}
        for nm in touched:
            targets[nm] = writer.resolve_folder(snap_v, nm) if snap_v else None
        for nm, pairs in touched.items():
            tgt_id = targets.get(nm)
            if not tgt_id:
                warnings.append("校验时找不到目标夹「%s」" % nm)
                continue
            payload, lerr = await writer.list_dir(bot, group_id, tgt_id)
            if lerr or payload is None:
                warnings.append("校验目标夹 %s 失败: %s" % (nm, lerr or ""))
                continue
            snap2 = writer.snapshot(payload)
            for seq, name, size in pairs:
                hit = writer.pick_file(snap2, name, size)
                if hit:
                    core.update_item(db_path, exec_id, seq, file_id_new=str(hit.get("file_id")))
                else:
                    core.update_item(db_path, exec_id, seq,
                                     error="移动返回成功但目标夹内未找到（需复核）")
                    warnings.append(name)

    logger.info("[群文件AI管家] %s 批执行完成: 成功 %d 失败 %d 警告 %d 新建夹 %d",
                exec_id, len(moved), len(failed), len(warnings), len(created))
    return {"moved": moved, "failed": failed, "warnings": warnings, "created": created}


async def revert_batch(bot: Any, db_path: str, group_id: str, exec_id: str,
                       batch: List[Dict[str, Any]], delay_ms: int = 300) -> Dict[str, Any]:
    """按账本把文件移回原目录。

    同样遵守「现场列举 + 连续操作」：每组（源 = 当前所在的目标夹）开头列举根目录
    拿「原目录」的 folder_id，再列举该夹定位文件，然后连续移回。
    """
    reverted: List[str] = []
    failed: List[Tuple[str, str]] = []
    groups: "OrderedDict[str, List[Dict[str, Any]]]" = OrderedDict()
    for it in batch:
        groups.setdefault(str(it.get("to_folder") or ""), []).append(it)

    for cur_name, items in groups.items():
        snap, err = await _fresh_root(bot, group_id)
        if snap is None:
            _mark_failed(db_path, exec_id, items, "列举根目录失败: %s" % err, failed)
            continue
        cur_id = writer.resolve_folder(snap, cur_name)
        if not cur_id:
            _mark_failed(db_path, exec_id, items, "当前所在文件夹「%s」不存在" % cur_name, failed)
            continue
        payload, lerr = await writer.list_dir(bot, group_id, cur_id)
        if lerr or payload is None:
            _mark_failed(db_path, exec_id, items, "列举目标夹失败: %s" % (lerr or ""), failed)
            continue
        here_snap = writer.snapshot(payload)

        for it in items:
            seq = int(it["seq"])
            name = str(it.get("file_name") or "")
            back_name = str(it.get("from_folder") or "根目录")
            size = it.get("file_size")
            dst_id = writer.resolve_folder(snap, back_name)
            if not dst_id:
                core.update_item(db_path, exec_id, seq, status="revert_failed",
                                 error="原目录「%s」不存在" % back_name, ts=int(time.time()))
                failed.append((name, "原目录不存在"))
                continue
            here = writer.pick_file(here_snap, name, size)
            if not here:
                core.update_item(db_path, exec_id, seq, status="revert_failed",
                                 error="回滚时未在「%s」找到该文件" % cur_name,
                                 ts=int(time.time()))
                failed.append((name, "目标夹内已不存在"))
                continue
            fid = str(here.get("file_id") or "")
            ok, merr = await writer.move_file(bot, group_id, fid, cur_id, dst_id)
            if ok:
                core.update_item(db_path, exec_id, seq, status="reverted",
                                 file_id_new=fid, error=None, ts=int(time.time()))
                reverted.append(name)
                # 移走后该夹的快照里少了一条，但其余条目的 id 仍在缓存里，可继续用
                try:
                    lst = here_snap["files_by_name"].get(name) or []
                    lst = [x for x in lst if str(x.get("file_id")) != fid]
                    if lst:
                        here_snap["files_by_name"][name] = lst
                    else:
                        here_snap["files_by_name"].pop(name, None)
                except Exception:
                    pass
            else:
                core.update_item(db_path, exec_id, seq, status="revert_failed",
                                 error=str(merr)[:300], ts=int(time.time()))
                failed.append((name, str(merr)))
            if delay_ms > 0:
                await asyncio.sleep(delay_ms / 1000.0)

    logger.info("[群文件AI管家] %s 批回滚完成: 成功 %d 失败 %d", exec_id, len(reverted), len(failed))
    return {"reverted": reverted, "failed": failed}


# ========================= v0.5：重复清理（真正删除） =========================
#
# 与搬移的根本区别：**删掉的文件再也回不来**，所以这里的设计重心不是「搬得快」，
# 而是「绝不删掉最后一份」。三道闸：
#   1. 计划层只收「字节级相同（sha256 相同）」的副本，每组必须有 keep；
#   2. 每次重新定位两份文件并独立下载，核对实际大小与计划哈希。歧义或变化跳过。
#   3. 删除前把清单落盘（含 SHA256 / 保留件 / 执行号），事后可查、可人工找回。
# 句柄契约与 move 相同：file_id 只在本次列举后有效，必须现场列举、连续使用。

def new_delete_exec_id() -> str:
    return "dl" + time.strftime("%Y%m%d%H%M%S")


# 删除路径上「再试也没用」的错误：NapCat 没这个接口 / 机器人不是管理员。
FATAL_MARKS_IN_DELETE = ("unknown action", "not group admin", "retcode=-36", "retcode=1404")


def prepare_delete(db_path: str, group_id: str, plan_path: str, actor: str,
                   plan: Dict[str, Any], batch_size: int) -> Tuple[str, int]:
    """把重复清理计划登记成删除待办（kind=delete，不会被 /文件执行 续跑）。"""
    items: List[Dict[str, Any]] = []
    for m in plan.get("proposed_moves") or []:
        items.append({
            "file_name": m.get("file_name"),
            "file_size": int(m.get("size") or 0),
            "from": m.get("from") or "根目录",
            "to": "",
            "keep_name": m.get("keep_name"),
            "keep_folder": m.get("keep_folder") or "根目录",
            "sha256": m.get("sha256"),
        })
    exec_id = new_delete_exec_id()
    suffix = 0
    while core.load_execution(db_path, exec_id):
        suffix += 1
        exec_id = new_delete_exec_id() + "-%d" % suffix
    note = "delete=%d reclaim=%s groups=%s" % (
        len(items), core.format_size(int(plan.get("reclaimable_bytes") or 0)),
        plan.get("groups"))
    core.create_execution(db_path, exec_id, group_id, plan_path, actor, items,
                          int(batch_size), note, kind="delete")
    return exec_id, len(items)


def _folder_key(name: Any) -> str:
    return "" if writer.is_root(name) else str(name or "").strip()


async def _verified_pair(bot, group_id, item, budget, timeout, max_size):
    """Resolve both live handles, then verify both bodies without the scan cache."""
    size = int(item.get("file_size") or 0)
    expected = str(item.get("sha256") or "")
    if not 0 < size <= max_size or len(expected) != 64:
        return None, "缺少有效哈希或超过单文件复核上限"
    if budget[0] < 2 * size:
        return None, "本次下载复核预算不足"
    root, err = await _fresh_root(bot, group_id)
    if not root or err:
        return None, "无法读取当前目录"
    folders = {"": root}
    pair = []
    for folder, name in ((item.get("from_folder"), item.get("file_name")),
                         (item.get("keep_folder"), item.get("keep_name"))):
        key = _folder_key(folder)
        if key not in folders:
            matches = [d for d in root["folders"] if d.get("folder_name") == key]
            if len(matches) != 1:
                return None, "目录不存在或名称重复"
            data, err = await writer.list_dir(bot, group_id, matches[0]["folder_id"])
            if err or not data:
                return None, "复核时无法读取文件夹"
            folders[key] = writer.snapshot(data)
        matches = [f for f in folders[key]["files_by_name"].get(name, [])
                   if int(f.get("file_size") or 0) == size]
        if not name or len(matches) != 1 or not matches[0].get("file_id"):
            return None, "文件缺失、大小改变或存在同名同大小歧义"
        pair.append(matches[0])
    if str(pair[0]["file_id"]) == str(pair[1]["file_id"]):
        return None, "保留件和待删件相同"
    budget[0] -= 2 * size
    for f in pair:
        digest = await core._sha256_of_url(bot, group_id, str(f["file_id"]), size, timeout)
        if digest != expected:
            return None, "下载不完整、句柄失效或内容已改变"
    return pair[0], ""


async def run_delete_batch(bot: Any, db_path: str, group_id: str, exec_id: str,
                           batch: List[Dict[str, Any]], delay_ms: int = 300,
                           verify: bool = True, *, budget=None, timeout=20,
                           max_size=30 * 1024 * 1024) -> Dict[str, Any]:
    """执行一批删除（调用方保证 len(batch) <= batch_size）。

    每项重新取句柄，双份复核后立即使用同一个句柄。过期或失败不盲重试。
    """
    if budget is None:
        budget = [400 * 1024 * 1024]
    deleted: List[str] = []
    failed: List[Tuple[str, str]] = []
    skipped: List[Tuple[str, str]] = []
    warnings: List[str] = []
    gone_rows: List[Dict[str, Any]] = []

    if not batch:
        return {"deleted": deleted, "failed": failed, "skipped": skipped,
                "warnings": warnings, "bytes": 0}

    groups: "OrderedDict[str, List[Dict[str, Any]]]" = OrderedDict()
    for it in batch:
        groups.setdefault(str(it.get("from_folder") or "根目录"), []).append(it)

    for src, items in groups.items():
        snap, err = await _fresh_root(bot, group_id)
        if snap is None:
            _mark_failed(db_path, exec_id, items, "列举根目录失败: %s" % err, failed)
            continue
        if writer.is_root(src):
            src_id, src_snap = writer.ROOT, snap
        else:
            src_id = writer.resolve_folder(snap, src)
            if not src_id:
                _mark_failed(db_path, exec_id, items, "源文件夹「%s」已不存在" % src, failed)
                continue
            payload, serr = await writer.list_dir(bot, group_id, src_id)
            if serr or payload is None:
                _mark_failed(db_path, exec_id, items, "列举源夹失败: %s" % (serr or ""), failed)
                continue
            src_snap = writer.snapshot(payload)

        before_count = len(src_snap.get("files") or [])
        # 本批在该目录里要删掉的「名字+大小」份数（保留件同名时用于扣减）
        done_here = 0
        for idx, it in enumerate(items):
            seq = int(it["seq"])
            name = str(it.get("file_name") or "")
            size = int(it.get("file_size") or 0)
            f, why = await _verified_pair(bot, group_id, it, budget, timeout, max_size)
            if not f:
                core.update_item(db_path, exec_id, seq, status="skipped",
                                 error=why[:300], ts=int(time.time()))
                skipped.append((name, why))
                continue
            fid = str(f["file_id"])
            ok, derr = await writer.delete_file(bot, group_id, fid, f.get("busid") or 102)
            if ok:
                core.update_item(db_path, exec_id, seq, status="deleted",
                                 error=None, ts=int(time.time()))
                deleted.append(name)
                done_here += 1
                gone_rows.append({"file_name": name, "folder_name": src,
                                  "file_size": size,
                                  "sha256": it.get("sha256"),
                                  "keep_name": it.get("keep_name"),
                                  "keep_folder": it.get("keep_folder")})
            else:
                core.update_item(db_path, exec_id, seq, status="failed",
                                 error=str(derr)[:300], ts=int(time.time()))
                failed.append((name, str(derr)))
                # 接口不存在 / 权限被拒：后面的必然同样失败，立刻停手（不再逐条试错）。
                # 只标记**尚未处理**的条目，已经删掉的绝不能改状态。
                if any(m in str(derr).lower() for m in FATAL_MARKS_IN_DELETE):
                    rest = items[idx + 1:]
                    _mark_failed(db_path, exec_id, rest,
                                 "前置失败（%s），本批其余未尝试" % str(derr)[:60], failed)
                    break
            if delay_ms > 0:
                await asyncio.sleep(delay_ms / 1000.0)

        if verify and done_here:
            payload3, _e3 = await writer.list_dir(bot, group_id, src_id)
            if payload3 is not None:
                after_count = len(payload3.get("files") or [])
                if after_count != before_count - done_here:
                    warnings.append("「%s」删除后文件数 %d → %d（预期减 %d），建议复核"
                                    % (src, before_count, after_count, done_here))

    if gone_rows:
        actor = str((core.load_execution(db_path, exec_id) or {}).get("actor") or "")
        core.record_deleted(db_path, group_id, exec_id, actor, gone_rows)
    total_bytes = sum(int(r["file_size"] or 0) for r in gone_rows)
    logger.info("[群文件AI管家] %s 批删除完成: 成功 %d 失败 %d 跳过 %d 释放 %s",
                exec_id, len(deleted), len(failed), len(skipped),
                core.format_size(total_bytes))
    return {"deleted": deleted, "failed": failed, "skipped": skipped,
            "warnings": warnings, "bytes": total_bytes, "rows": gone_rows}
