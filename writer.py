# -*- coding: utf-8 -*-
"""群文件 AI 管家 · 写操作层（P2）。

**唯一允许发出群文件写 action 的模块**，且只能由 executor.py 在
「管理员令牌确认 + execution.enabled 打开」双闸门之后调用。

NapCat 群文件 action 的运行约束：
  * create_group_file_folder(group_id, folder_name) → {'result':{'retCode':0,'retMsg':'ok'}}
    创建后**必须重新列举根目录**才能拿到 folder_id；
  * move_group_file(group_id, file_id, current_parent_directory, target_parent_directory)
    根目录的目录 id 就是字符串 "/"；
  * delete_group_folder(group_id, folder_id, folder=folder_id)  ← 注意不是 delete_group_file_folder；
  * 移动/改名后 file_id 可能变化，回滚前必须按文件名重新定位。

⚠️ file_id / folder_id 可能是短期运行句柄，不能假定它们长期有效。写操作前重新列举，并在当前句柄有效时连续处理本批文件。
  必须遵守：
    1. 索引里存的 file_id **绝对不能**用于写操作；
    2. folder_id 同样会失效，不能跨批缓存；
    3. 正确姿势 = 现场列举 → **同一次列举拿到的 id 连续用完**（中途不要再列举）→ 再列举下一轮。
"""
from __future__ import annotations

import time
from typing import Any, Dict, List, Optional, Tuple

from astrbot.api import logger

from . import core

ROOT = "/"
READ_ACTIONS = ("get_group_root_files", "get_group_files_by_folder", "get_group_file_url")
WRITE_ACTIONS = ("create_group_file_folder", "move_group_file",
                 "delete_group_folder", "delete_group_file")

ADMIN_HINT = ("NapCat 返回 not group admin（retCode=-36）：**机器人不是该群管理员**，"
              "写操作全部被 QQ 侧拒绝。请先在 群设置 → 群管理 → 管理员 里把机器人 QQ "
              "设为管理员，再重新执行。")


def hint_for(err: Any) -> str:
    """把常见写失败翻译成可操作的提示（读操作的 -36 不会出现，写操作才会）。"""
    s = str(err or "")
    low = s.lower()
    if "not group admin" in low or "retcode=-36" in low or "-36" in low and "admin" in low:
        return ADMIN_HINT
    if "fileuuid not found" in low:
        return ("NapCat 报 `real fileUUID not found!`：手里这个 file_id 已失效。"
                "它不是持久 ID，而是 NapCat 进程内 LRU 的临时句柄，列举几次后就会被挤掉。"
                "本插件 v0.3.1 起已改成「现场列举 → 连续操作」，若仍出现请把日志发给维护者。")
    if "retcode=1200" in low:
        return "外层 retcode=1200：通常是机器人已不在该群，或对该文件无操作权限。"
    if "file not found" in low or "retcode=102" in low:
        return "文件已不存在（可能刚被人手动移动/删除），建议重新 /文件盘点。"
    if "folder not found" in low or "retcode=100" in low or "retcode=104" in low:
        return "目标文件夹不存在（可能刚被删除），重新 /文件整理计划 即可重建。"
    return ""


async def call(bot: Any, action: str, **params: Any) -> Tuple[bool, Any]:
    """统一包一层：异常转成 (False, 错误文本)，成功返回 (True, 原始响应)。"""
    try:
        raw = await bot.api.call_action(action, **params)
    except Exception as exc:
        return False, "%s: %s" % (type(exc).__name__, str(exc)[:200])
    err = core._action_error(raw)
    if err:
        return False, err
    if isinstance(raw, dict):
        inner = raw.get("result")
        if isinstance(inner, dict) and inner.get("retCode") not in (0, None):
            return False, "retCode=%s %s" % (inner.get("retCode"), str(inner.get("retMsg"))[:80])
    return True, raw


async def list_dir(bot: Any, group_id: str, folder_id: str = ROOT) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    """列举目录，返回 ({"files": [...], "folders": [...]}, 错误)。"""
    file_count = 2000
    if folder_id in (ROOT, "", None):
        ok, raw = await call(bot, "get_group_root_files", group_id=group_id, file_count=file_count)
    else:
        ok, raw = await call(bot, "get_group_files_by_folder", group_id=group_id,
                             folder_id=folder_id, file_count=file_count)
    if not ok:
        return None, str(raw)
    payload = core._normalize(raw)
    if not isinstance(payload, dict):
        return None, "unexpected payload: %s" % type(raw).__name__
    files = [f for f in (payload.get("files") or []) if isinstance(f, dict) and f.get("file_id")]
    folders = [f for f in (payload.get("folders") or []) if isinstance(f, dict) and f.get("folder_id")]
    return {"files": files, "folders": folders}, None


ROOT_ALIASES = ("根目录", "/", "", None)


def is_root(name: Any) -> bool:
    return str(name or "").strip() in ("根目录", "/", "")


def snapshot(payload: Dict[str, Any]) -> Dict[str, Any]:
    """把一次列举结果整理成「按名字索引」的快照。

    ⚠️ 快照里的 file_id / folder_id 只在**这之后到下一次列举之前**有效
    （NapCat 内存 LRU 句柄，见模块 docstring）。所以必须：一次列举 → 连续用完。
    """
    files_by_name: Dict[str, List[Dict[str, Any]]] = {}
    for f in payload.get("files") or []:
        files_by_name.setdefault(str(f.get("file_name") or ""), []).append(f)
    folders_by_name: Dict[str, str] = {}
    for d in payload.get("folders") or []:
        folders_by_name[str(d.get("folder_name") or "").strip().lower()] = str(d.get("folder_id") or "")
    return {
        "files": payload.get("files") or [],
        "folders": payload.get("folders") or [],
        "files_by_name": files_by_name,
        "folders_by_name": folders_by_name,
    }


def pick_file(snap: Dict[str, Any], name: str, size: Optional[int] = None) -> Optional[Dict[str, Any]]:
    """在快照里按文件名取文件；指定大小时必须匹配。"""
    cands = (snap.get("files_by_name") or {}).get(str(name or "")) or []
    if not cands:
        return None
    if size is not None:
        for f in cands:
            try:
                if int(f.get("file_size") or -1) == int(size):
                    return f
            except (TypeError, ValueError):
                continue
        return None
    return cands[0]


def resolve_folder(snap: Dict[str, Any], name: str) -> Optional[str]:
    """按文件夹名在快照里查 folder_id；根目录返回 "/"。"""
    if is_root(name):
        return ROOT
    return (snap.get("folders_by_name") or {}).get(str(name or "").strip().lower())


async def root_listing(bot: Any, group_id: str,
                       cache: Optional[Dict[str, Any]] = None) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    if cache is not None and "__root__" in cache:
        return cache["__root__"], None
    payload, err = await list_dir(bot, group_id, ROOT)
    if err:
        return None, err
    if cache is not None:
        cache["__root__"] = payload
    return payload, None


async def find_folder(bot: Any, group_id: str, name: str,
                      cache: Optional[Dict[str, Any]] = None) -> Optional[str]:
    """按名字在根目录找文件夹（大小写与首尾空白不敏感的精确匹配）。"""
    payload, err = await root_listing(bot, group_id, cache)
    if err or not payload:
        return None
    want = str(name or "").strip().lower()
    for f in payload.get("folders") or []:
        if str(f.get("folder_name") or "").strip().lower() == want:
            return str(f["folder_id"])
    return None


async def create_folder(bot: Any, group_id: str, name: str) -> Tuple[bool, Optional[str]]:
    ok, raw = await call(bot, "create_group_file_folder", group_id=group_id, folder_name=name)
    if not ok:
        return False, str(raw)
    return True, None


async def ensure_folder(bot: Any, group_id: str, name: str,
                        cache: Optional[Dict[str, Any]] = None) -> Tuple[Optional[str], bool, Optional[str]]:
    """存在同名文件夹就复用（不覆盖人工建的），否则新建。

    返回 (folder_id, 是否新建, 错误)。复用是硬要求：v0.1.0 的教训是自动整理
    工具一旦不认人工文件夹，第一次运行就会毁掉人工成果。
    """
    name = str(name or "").strip()
    if not name:
        return None, False, "目标文件夹名为空"
    fid = await find_folder(bot, group_id, name, cache)
    if fid:
        return fid, False, None
    ok, err = await create_folder(bot, group_id, name)
    if not ok:
        return None, False, err
    logger.info("[群文件AI管家] 已创建文件夹 %s（群 %s）", name, group_id)
    if cache is not None:
        cache.pop("__root__", None)
    fid = await find_folder(bot, group_id, name, cache)
    if not fid:
        return None, True, "建夹成功但未在根目录找到 %s" % name
    return fid, True, None


async def move_file(bot: Any, group_id: str, file_id: str,
                    src: str, dst: str) -> Tuple[bool, Optional[str]]:
    ok, raw = await call(bot, "move_group_file", group_id=group_id, file_id=file_id,
                         current_parent_directory=src, target_parent_directory=dst)
    return (True, None) if ok else (False, str(raw))


async def delete_folder(bot: Any, group_id: str, folder_id: str) -> Tuple[bool, Optional[str]]:
    ok, raw = await call(bot, "delete_group_folder", group_id=group_id,
                         folder_id=folder_id, folder=folder_id)
    return (True, None) if ok else (False, str(raw))


async def delete_file(bot: Any, group_id: str, file_id: str,
                      busid: Any = 102) -> Tuple[bool, Optional[str]]:
    """删除单个群文件（**不可恢复**）。

    OneBot v11 / NapCat 契约：`delete_group_file(group_id, file_id, busid)`，
    busid 是文件的业务分区号，列举结果里带（一般 102），拿不到时兜 102。
    与 move 一样，file_id 必须是**本次列举**刚拿到的句柄。
    """
    try:
        bus = int(busid) if str(busid or "").strip() not in ("", "None") else 102
    except (TypeError, ValueError):
        bus = 102
    ok, raw = await call(bot, "delete_group_file", group_id=group_id,
                         file_id=file_id, busid=bus)
    if ok:
        logger.info("[群文件AI管家] 已删除群文件 file_id=%s（群 %s）", file_id, group_id)
        return True, None
    text = str(raw)
    # 已经不存在 = 目标已达成（例如上一次请求其实成功了但响应丢了）
    low = text.lower()
    if "file not found" in low or "retcode=102" in low:
        return True, None
    if "unknown action" in low or "retcode=1404" in low:
        return False, ("NapCat 不支持 delete_group_file（%s）：这版 NapCat 没有开放删除接口，"
                       "请升级 NapCat 到带群文件删除的版本，或改用"
                       "「先隔离后人工删」（dedup.isolate_enabled）" % text[:80])
    return False, text


async def locate_in(bot: Any, group_id: str, folder_id: str, file_name: str) -> Optional[Dict[str, Any]]:
    payload, err = await list_dir(bot, group_id, folder_id)
    if err or not payload:
        return None
    for f in payload.get("files") or []:
        if str(f.get("file_name") or "") == file_name:
            return f
    return None


async def delete_supported(bot: Any, group_id: str) -> Tuple[Optional[bool], str]:
    """用**一个不存在的 file_id** 探测 NapCat 是否支持 delete_group_file。

    探测本身不可能删掉任何东西（id 无效，只会得到 file not found / fileUUID not found）。
    「接口不存在」和「文件不存在」可通过错误文本区分，因此可以
    能力探测：宁可在出清单前就告诉用户「这版 NapCat 没开删除」，也不要等他确认后才逐条失败。
    """
    ok, raw = await call(bot, "delete_group_file", group_id=group_id,
                         file_id="0" * 32, busid=102)
    text = str(raw).lower()
    if "unknown action" in text or "retcode=1404" in text:
        return False, "NapCat 未提供 delete_group_file 接口"
    if ok:
        return True, "探测返回成功（该 id 不存在，未删除任何文件）"
    return True, "接口存在（返回 %s）" % str(raw)[:80]


async def bot_is_admin(bot: Any, group_id: str) -> Tuple[Optional[bool], str]:
    """写操作前置检查：机器人自己是不是群管理员（admin/owner）。

    这两条都是只读 action。历史教训：只读盘点全通 ≠ 有写权限，
    群文件写操作会被 QQ 侧以 retCode=-36 not group admin 拒绝，
    必须在动手前就问清楚，而不是等整批操作失败。
    """
    ok, raw = await call(bot, "get_login_info")
    if not ok:
        return None, "拿不到机器人 QQ：%s" % raw
    data = raw.get("data") if isinstance(raw, dict) else None
    uid = str((data or {}).get("user_id") or "")
    if not uid:
        return None, "登录信息缺少 user_id"
    ok, raw2 = await call(bot, "get_group_member_info", group_id=group_id,
                          user_id=uid, no_cache=True)
    if not ok:
        return None, "拿不到成员信息（QQ %s）：%s" % (uid, raw2)
    d = raw2.get("data") if isinstance(raw2, dict) else None
    role = str((d or {}).get("role") or "")
    return role in ("admin", "owner"), "QQ %s role=%s" % (uid, role or "未知")


# --------------------------- P0b：可逆写自检 ---------------------------

async def selftest(bot: Any, group_id: str, actor: str = "selftest",
                   tag: Optional[str] = None) -> Dict[str, Any]:
    """真实但可逆的写路径验证：建临时夹 → 移入唯一的**最小**文件 → 移回 → 删夹。

    每一步都重新列举校验，最后断言根目录文件数与开始一致。任何一步失败都
    继续尽力回滚，绝不留半成品（报告里会明确列出残留）。
    """
    started = int(time.time())
    report: Dict[str, Any] = {
        "group_id": group_id, "actor": actor, "started_at": started,
        "ok": False, "steps": [], "residual": [],
    }

    def step(name: str, ok: bool, detail: str = "") -> bool:
        report["steps"].append({"step": name, "ok": bool(ok), "detail": str(detail)[:300]})
        return bool(ok)

    payload, err = await list_dir(bot, group_id, ROOT)
    if err:
        step("列举根目录", False, err)
        return report
    files0 = payload.get("files") or []
    folders0 = payload.get("folders") or []
    report["before"] = {"files": len(files0), "folders": len(folders0)}
    step("列举根目录", True, "文件 %d / 文件夹 %d" % (len(files0), len(folders0)))

    names: Dict[str, int] = {}
    for f in files0:
        names[str(f.get("file_name") or "")] = names.get(str(f.get("file_name") or ""), 0) + 1
    cands = [f for f in files0
             if names.get(str(f.get("file_name") or "")) == 1
             and not str(f.get("file_name") or "").startswith("_AI自检")]
    if not cands:
        step("选择测试文件", False, "根目录没有唯一命名的文件，放弃自检")
        return report
    victim = min(cands, key=lambda f: int(f.get("file_size") or 0))
    report["victim"] = {"file_id": str(victim.get("file_id")),
                        "file_name": str(victim.get("file_name") or ""),
                        "file_size": int(victim.get("file_size") or 0)}
    step("选择测试文件", True, "%s（%s）" % (report["victim"]["file_name"],
                                            core.format_size(report["victim"]["file_size"])))

    folder_name = str(tag or ("_AI自检_%s" % time.strftime("%m%d%H%M%S")))
    used = {str(f.get("folder_name") or "") for f in folders0}
    if folder_name in used:
        folder_name += "_%d" % (started % 1000)
    report["folder_name"] = folder_name

    ok, cerr = await create_folder(bot, group_id, folder_name)
    if not step("创建临时文件夹", ok, cerr or folder_name):
        return report

    folder_id = await find_folder(bot, group_id, folder_name)
    if not step("定位临时文件夹", bool(folder_id), folder_id or "未在根目录找到"):
        report["residual"].append(folder_name)
        return report

    # 建夹会重新列举根目录 → NapCat 的内存句柄已刷新，必须重新取一次 file_id，
    # 否则 move 会报 `real fileUUID not found!`（之前发现的问题）。
    fresh, _ferr = await list_dir(bot, group_id, ROOT)
    if fresh:
        f2 = pick_file(snapshot(fresh), report["victim"]["file_name"], report["victim"]["file_size"])
        if f2:
            report["victim"]["file_id"] = str(f2["file_id"])

    moved_in = False
    ok, merr = await move_file(bot, group_id, report["victim"]["file_id"], ROOT, folder_id)
    moved_in = ok
    step("移入临时文件夹", ok, merr or "")
    if ok:
        inside = await locate_in(bot, group_id, folder_id, report["victim"]["file_name"])
        step("校验已移入", bool(inside), "命中 file_id=%s" % (inside or {}).get("file_id"))
        if inside:
            report["victim"]["file_id_in_folder"] = str(inside.get("file_id"))
            ok2, berr = await move_file(bot, group_id, str(inside["file_id"]), folder_id, ROOT)
            step("移回根目录", ok2, berr or "")
        else:
            step("移回根目录", False, "目标夹内未找到文件，跳过回移")
    else:
        step("移回根目录", False, "移入失败，无需回移")

    final_root, rerr = await list_dir(bot, group_id, ROOT)
    if final_root:
        back = [f for f in final_root.get("files") or []
                if str(f.get("file_name") or "") == report["victim"]["file_name"]]
        step("校验文件已回到根目录", bool(back), "同名文件 %d 个" % len(back))
        left = [f for f in final_root.get("files") or []
                if str(f.get("file_name") or "") == report["victim"]["file_name"]]
        if not left:
            report["residual"].append(report["victim"]["file_name"])
    else:
        step("校验文件已回到根目录", False, rerr or "列举失败")

    sub, serr = await list_dir(bot, group_id, folder_id)
    if sub is None:
        step("删除临时文件夹", False, serr or "列举临时夹失败")
        report["residual"].append(folder_name)
    elif sub.get("files"):
        step("删除临时文件夹", False, "夹内仍有 %d 个文件，保留不删" % len(sub["files"]))
        report["residual"].append("%s(非空)" % folder_name)
    else:
        # 删夹前重新定位 folder_id：中间多次列举后旧句柄可能已被淘汰
        fresh_id = await find_folder(bot, group_id, folder_name)
        if not fresh_id:
            step("删除临时文件夹", False, "临时夹已找不到")
            report["residual"].append(folder_name)
        else:
            folder_id = fresh_id
            ok, derr = await delete_folder(bot, group_id, folder_id)
            step("删除临时文件夹", ok, derr or "")
            if not ok:
                report["residual"].append(folder_name)

    check, cerr2 = await list_dir(bot, group_id, ROOT)
    if check:
        names_after = {str(f.get("folder_name") or "") for f in check.get("folders") or []}
        step("校验临时文件夹已消失", folder_name not in names_after)
        step("校验根目录文件数恢复", int(report["before"]["files"]) == len(check.get("files") or []),
             "开始 %d → 现在 %d" % (report["before"]["files"], len(check.get("files") or [])))
        report["after"] = {"files": len(check.get("files") or []),
                           "folders": len(check.get("folders") or [])}
    else:
        step("校验临时文件夹已消失", False, cerr2 or "")

    report["ok"] = all(s["ok"] for s in report["steps"]) and not report["residual"]
    report["finished_at"] = int(time.time())
    report["elapsed"] = report["finished_at"] - started
    return report


def selftest_text(report: Dict[str, Any]) -> str:
    lines = ["🧪 写权限自检（建夹 → 移入 → 移回 → 删夹，全程可逆）",
             "群 %s｜耗时 %ss｜结论：%s" % (report.get("group_id"), report.get("elapsed"),
                                          "✅ 全部通过，写权限可用" if report.get("ok") else "❌ 存在失败步骤")]
    for s in report.get("steps") or []:
        lines.append("  %s %s%s" % ("✅" if s["ok"] else "❌", s["step"],
                                    ("：" + s["detail"]) if s.get("detail") else ""))
    if report.get("residual"):
        lines.append("⚠️ 残留（需人工清理）：" + "、".join(report["residual"]))
    bad = [s.get("detail") or "" for s in report.get("steps") or [] if not s["ok"]]
    for detail in bad:
        hint = hint_for(detail)
        if hint:
            lines.append("💡 " + hint)
            break
    v = report.get("victim") or {}
    if v:
        lines.append("测试文件：%s（%s）" % (v.get("file_name"), core.format_size(v.get("file_size") or 0)))
    return "\n".join(lines)
