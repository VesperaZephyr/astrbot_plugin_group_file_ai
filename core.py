# -*- coding: utf-8 -*-
"""群文件 AI 管家 · 核心层（P2）。

职责：递归只读盘点、SQLite 索引、规则分类计划、内容级查重候选、执行/回滚账本。
**本模块仍然不含任何写 action** —— 写操作全部隔离在 writer.py，且只能经
executor.py 在「管理员令牌确认 + execution.enabled」双闸门后调用。
"""
from __future__ import annotations

import asyncio
from collections import Counter
import glob
import hashlib
import json
import os
import posixpath
import re
import secrets
import sqlite3
import time
import urllib.request
from typing import Any, Dict, List, Optional, Tuple

SCHEMA_VERSION = 5

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS files (
    group_id        TEXT NOT NULL,
    file_id         TEXT NOT NULL,
    file_name       TEXT,
    file_size       INTEGER,
    modify_time     INTEGER,
    busid           TEXT,
    folder_id       TEXT,
    folder_name     TEXT,
    relative_path   TEXT,
    sha256          TEXT,
    category        TEXT,
    scanned_at      INTEGER,
    PRIMARY KEY (group_id, file_id)
);
CREATE TABLE IF NOT EXISTS scans (
    group_id        TEXT PRIMARY KEY,
    scanned_at      INTEGER,
    file_count      INTEGER,
    folder_count    INTEGER,
    total_bytes     INTEGER
);
CREATE TABLE IF NOT EXISTS audit (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    ts              INTEGER,
    group_id        TEXT,
    actor           TEXT,
    action          TEXT,
    detail          TEXT
);
CREATE TABLE IF NOT EXISTS executions (
    exec_id         TEXT PRIMARY KEY,
    group_id        TEXT,
    plan_path       TEXT,
    actor           TEXT,
    created_at      INTEGER,
    finished_at     INTEGER,
    state           TEXT,
    batch_size      INTEGER,
    note            TEXT,
    kind            TEXT DEFAULT 'move'
);
CREATE TABLE IF NOT EXISTS exec_items (
    exec_id         TEXT NOT NULL,
    seq             INTEGER NOT NULL,
    file_name       TEXT,
    file_size       INTEGER,
    from_folder     TEXT,
    to_folder       TEXT,
    from_folder_id  TEXT,
    to_folder_id    TEXT,
    file_id_old     TEXT,
    file_id_new     TEXT,
    status          TEXT,
    error           TEXT,
    ts              INTEGER,
    keep_name       TEXT,
    keep_folder     TEXT,
    sha256          TEXT,
    PRIMARY KEY (exec_id, seq)
);
CREATE TABLE IF NOT EXISTS pending (
    token           TEXT PRIMARY KEY,
    group_id        TEXT,
    actor           TEXT,
    kind            TEXT,
    payload         TEXT,
    created_at      INTEGER,
    expires_at      INTEGER,
    used            INTEGER DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_exec_items_status ON exec_items(exec_id, status);
CREATE TABLE IF NOT EXISTS hash_cache (
    cache_key       TEXT PRIMARY KEY,
    group_id        TEXT,
    file_name       TEXT,
    file_size       INTEGER,
    modify_time     INTEGER,
    sha256          TEXT,
    computed_at     INTEGER
);
CREATE TABLE IF NOT EXISTS deleted_files (
    group_id        TEXT NOT NULL,
    file_name       TEXT,
    folder_name     TEXT,
    file_size       INTEGER,
    sha256          TEXT,
    keep_name       TEXT,
    keep_folder     TEXT,
    exec_id         TEXT,
    actor           TEXT,
    deleted_at      INTEGER
);
CREATE TABLE IF NOT EXISTS dedup_runs (
    run_id          TEXT PRIMARY KEY,
    group_id        TEXT,
    created_at      INTEGER,
    files           INTEGER,
    exact_groups    INTEGER,
    exact_files     INTEGER,
    reclaimable     INTEGER,
    report_path     TEXT,
    plan_path       TEXT
);
"""


def init_db(path: str) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    con = sqlite3.connect(path)
    try:
        con.executescript(SCHEMA_SQL)
        # 幂等迁移：老库（v2）没有 file_size 列。加列比重建安全，历史行留 NULL。
        cols = {r[1] for r in con.execute("PRAGMA table_info(exec_items)")}
        for name, decl in (("file_size", "INTEGER"), ("keep_name", "TEXT"),
                           ("keep_folder", "TEXT"), ("sha256", "TEXT")):
            if name not in cols:
                con.execute("ALTER TABLE exec_items ADD COLUMN %s %s" % (name, decl))
        # v0.5：执行要区分「移动」与「删除」——否则 /文件执行 的自动续跑会把
        # 删除清单当成移动清单去准备目标文件夹。
        ecols = {r[1] for r in con.execute("PRAGMA table_info(executions)")}
        if "kind" not in ecols:
            con.execute("ALTER TABLE executions ADD COLUMN kind TEXT DEFAULT 'move'")
        con.commit()
    finally:
        con.close()


def _normalize(resp: Any) -> Dict[str, Any]:
    """兼容 OneBot action 的多种返回包装，统一取出 {files, folders}。"""
    if isinstance(resp, dict):
        if "data" in resp and isinstance(resp["data"], dict):
            return resp["data"]
        if "data" in resp and isinstance(resp["data"], list):
            items = resp["data"]
            return {
                "files": [x for x in items if isinstance(x, dict) and x.get("file_id")],
                "folders": [x for x in items if isinstance(x, dict) and x.get("folder_id")],
            }
        if "files" in resp or "folders" in resp:
            return resp
    return {}


def _action_error(raw: Any) -> Optional[str]:
    """把 OneBot 失败响应显式暴露出来，避免只读盘点静默返回 0 个文件。"""
    if not isinstance(raw, dict):
        return None
    status = str(raw.get("status") or "")
    retcode = raw.get("retcode")
    bad = status == "failed"
    if not bad and retcode is not None:
        try:
            bad = int(retcode) != 0
        except (TypeError, ValueError):
            bad = False
    if not bad:
        return None
    msg = str(raw.get("message") or raw.get("wording") or raw.get("echo") or "")[:120]
    return "%s(retcode=%s): %s" % (status or "error", retcode, msg)


async def scan(bot: Any, group_id: str, max_depth: int = 4,
               max_files: int = 2000) -> Dict[str, Any]:
    """只读递归盘点。返回 {files, folders, errors}；不调用任何写 action。"""
    files: List[Dict[str, Any]] = []
    folders: List[Dict[str, Any]] = []
    errors: List[str] = []
    queue: List[Tuple[str, str, int]] = [("/", "根目录", 0)]
    seen: set = set()

    while queue and len(files) < max_files:
        cur_id, cur_name, depth = queue.pop(0)
        if cur_id in seen:
            continue
        seen.add(cur_id)
        # NapCat 的 get_group_root_files 默认只返回少量条目，显式传 file_count
        # 避免只读取默认返回的部分条目。
        file_count = max(1, min(int(max_files), 2000))
        try:
            if cur_id == "/":
                raw = await bot.api.call_action(
                    "get_group_root_files", group_id=group_id, file_count=file_count
                )
            else:
                raw = await bot.api.call_action(
                    "get_group_files_by_folder", group_id=group_id,
                    folder_id=cur_id, file_count=file_count,
                )
        except Exception as exc:
            errors.append("%s: %s: %s" % (cur_name, type(exc).__name__, exc))
            continue

        api_err = _action_error(raw)
        if api_err:
            errors.append("%s: %s" % (cur_name, api_err))
            continue

        payload = _normalize(raw)
        if not isinstance(payload, dict):
            errors.append("%s: unexpected payload %s" % (cur_name, type(raw).__name__))
            continue

        for info in payload.get("files") or []:
            if not isinstance(info, dict) or not info.get("file_id"):
                continue
            fname = str(info.get("file_name") or "")
            files.append({
                "file_id": str(info["file_id"]),
                "file_name": fname,
                "file_size": int(info.get("file_size") or 0),
                "modify_time": int(info.get("modify_time") or 0),
                "busid": str(info.get("busid") or ""),
                "folder_id": cur_id,
                "folder_name": cur_name,
                "relative_path": fname if cur_name == "根目录" else posixpath.join(cur_name, fname),
            })
            if len(files) >= max_files:
                break

        for info in payload.get("folders") or []:
            if not isinstance(info, dict):
                continue
            fid = str(info.get("folder_id") or "")
            if not fid:
                continue
            fname = str(info.get("folder_name") or fid)
            folders.append({"folder_id": fid, "folder_name": fname,
                            "parent_folder_id": cur_id, "parent_folder_name": cur_name})
            if depth < max_depth:
                queue.append((fid, posixpath.join(cur_name, fname) if cur_name != "根目录" else fname,
                              depth + 1))

    return {"files": files, "folders": folders, "errors": errors,
            "truncated": len(files) >= max_files}


def save_scan(path: str, group_id: str, result: Dict[str, Any]) -> int:
    init_db(path)
    now = int(time.time())
    con = sqlite3.connect(path)
    try:
        # 全量盘点：先清掉该群旧索引，避免群内已删除的文件变成幽灵记录。
        con.execute("DELETE FROM files WHERE group_id=?", (group_id,))
        for f in result["files"]:
            con.execute(
                "INSERT OR REPLACE INTO files "
                "(group_id,file_id,file_name,file_size,modify_time,busid,folder_id,"
                " folder_name,relative_path,sha256,category,scanned_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                (group_id, f["file_id"], f["file_name"], f["file_size"], f["modify_time"],
                 f["busid"], f["folder_id"], f["folder_name"], f["relative_path"],
                 None, None, now),
            )
        con.execute(
            "INSERT OR REPLACE INTO scans (group_id,scanned_at,file_count,folder_count,total_bytes) "
            "VALUES (?,?,?,?,?)",
            (group_id, now, len(result["files"]), len(result["folders"]),
             sum(f["file_size"] for f in result["files"])),
        )
        con.commit()
    finally:
        con.close()
    return len(result["files"])


def load_files(path: str, group_id: str) -> List[Dict[str, Any]]:
    init_db(path)
    con = sqlite3.connect(path)
    con.row_factory = sqlite3.Row
    try:
        rows = con.execute("SELECT * FROM files WHERE group_id=?", (group_id,)).fetchall()
        return [dict(r) for r in rows]
    finally:
        con.close()


def last_scan_at(path: str, group_id: str) -> int:
    """最近一次盘点时间戳（0 = 从未盘点）。执行过写操作后索引即失效。"""
    con = _con(path)
    try:
        row = con.execute("SELECT scanned_at FROM scans WHERE group_id=?", (group_id,)).fetchone()
    finally:
        con.close()
    return int(row["scanned_at"]) if row and row["scanned_at"] else 0


def index_freshness(path: str, group_id: str, max_age_sec: int = 1800) -> Dict[str, Any]:
    """判断群文件索引是否新鲜，供自动盘点决策（v0.6）。

    不新鲜的三类原因：
      empty        从未盘点，或索引里 0 个文件
      after_write  索引时间不晚于最近一次写操作完成（移动 / 删除 / 回滚）
      expired      距上次盘点超过 max_age_sec

    注意 last_finished() 只看 move 类；这里必须把 delete 类的 executions.finished_at
    和 deleted_files.deleted_at 一起算进来，否则刚删完副本会误判成「索引新鲜」。
    """
    con = _con(path)
    try:
        row = con.execute(
            "SELECT scanned_at,file_count FROM scans WHERE group_id=?", (group_id,)
        ).fetchone()
        nf = con.execute(
            "SELECT COUNT(*) AS n FROM files WHERE group_id=?", (group_id,)
        ).fetchone()
        ex = con.execute(
            "SELECT MAX(finished_at) AS t FROM executions WHERE group_id=?", (group_id,)
        ).fetchone()
        dl = con.execute(
            "SELECT MAX(deleted_at) AS t FROM deleted_files WHERE group_id=?", (group_id,)
        ).fetchone()
    finally:
        con.close()
    scanned = int(row["scanned_at"] or 0) if row else 0
    count = int(nf["n"] if nf else 0)
    last_write = max(int(ex["t"] or 0) if ex else 0,
                     int(dl["t"] or 0) if dl else 0)
    now = int(time.time())
    reason = ""
    if scanned <= 0 or count <= 0:
        reason = "empty"
    elif scanned <= last_write:
        reason = "after_write"
    elif max_age_sec > 0 and now - scanned > max_age_sec:
        reason = "expired"
    return {
        "fresh": not reason,
        "reason": reason,
        "scanned_at": scanned,
        "file_count": count,
        "last_write_at": last_write,
        "age_sec": (now - scanned) if scanned else -1,
    }


def has_running_execution(path: str, group_id: str) -> bool:
    """有没有正在跑的写操作。

    自动盘点必须避开这个窗口：NapCat 的 file_id/folder_id 是进程内 LRU 句柄，
    一次全量列举约 570 个新键，并发会挤掉执行层刚拿到的 id（v0.3.0 的 16 条
    `1200 real fileUUID not found!` 就是这么来的）。
    """
    con = _con(path)
    try:
        row = con.execute(
            "SELECT 1 FROM executions WHERE group_id=? AND state='running' LIMIT 1",
            (group_id,),
        ).fetchone()
    finally:
        con.close()
    return bool(row)


def audit(path: str, group_id: str, actor: str, action: str, detail: str) -> None:
    init_db(path)
    con = sqlite3.connect(path)
    try:
        con.execute("INSERT INTO audit (ts,group_id,actor,action,detail) VALUES (?,?,?,?,?)",
                    (int(time.time()), group_id, actor, action, detail[:2000]))
        con.commit()
    finally:
        con.close()


def parse_rules(cfg: Dict[str, Any]) -> Dict[str, Any]:
    suffix: Dict[str, str] = {}
    keyword: List[Tuple[str, str]] = []
    for item in cfg.get("suffix_rules") or []:
        if isinstance(item, dict):
            # 兼容前端把字符串规则渲染成 {key:value} 的形态
            for k, v in item.items():
                suffix[str(k).strip().lower().lstrip(".")] = str(v).strip()
            continue
        if ":" in str(item):
            k, v = str(item).split(":", 1)
            suffix[k.strip().lower().lstrip(".")] = v.strip()
    for item in cfg.get("keyword_rules") or []:
        if isinstance(item, dict):
            for k, v in item.items():
                keyword.append((str(k).strip().lower(), str(v).strip()))
            continue
        if ":" in str(item):
            k, v = str(item).split(":", 1)
            keyword.append((k.strip().lower(), v.strip()))
    preserve = cfg.get("preserve_existing_folders")
    move_unmatched = cfg.get("move_unmatched_to_default")
    groups = _parse_groups(cfg.get("subject_groups"))
    parent: Dict[str, str] = {}
    for p, subs in groups.items():
        for s in subs:
            parent[s] = p
    try:
        min_bucket = int(cfg.get("min_bucket_size"))
    except (TypeError, ValueError):
        min_bucket = 2
    return {"suffix": suffix, "keyword": keyword,
            "preserve": True if preserve is None else bool(preserve),
            "move_unmatched": bool(move_unmatched),
            "default": str(cfg.get("default_folder") or "其他"),
            "groups": groups, "parent": parent,
            "min_bucket": max(1, min_bucket)}


def _parse_groups(raw: Any) -> Dict[str, List[str]]:
    """解析 一级学科 → 子学科 的归属表。

    兼容三种形态：
      {"分析": ["实分析","复分析"], ...}          # 标准 dict
      [{"分析": ["实分析","复分析"]}, ...]        # 前端 object 渲染成 list
      ["分析: 实分析/复分析", ...]               # 纯字符串（子学科用 / 或 , 分隔）
    """
    out: Dict[str, List[str]] = {}
    items: List[Any]
    if isinstance(raw, dict):
        items = [raw]
    elif isinstance(raw, list):
        items = raw
    else:
        return out
    for item in items:
        if isinstance(item, dict):
            for k, v in item.items():
                name = str(k).strip()
                if not name:
                    continue
                if isinstance(v, str):
                    subs = [x.strip() for x in re.split(r"[/,，、|]", v) if x.strip()]
                elif isinstance(v, (list, tuple)):
                    subs = [str(x).strip() for x in v if str(x).strip()]
                else:
                    subs = []
                out.setdefault(name, [])
                for s in subs:
                    if s not in out[name]:
                        out[name].append(s)
        elif isinstance(item, str) and ":" in item:
            k, v = item.split(":", 1)
            name = k.strip()
            subs = [x.strip() for x in re.split(r"[/,，、|]", v) if x.strip()]
            if name:
                out.setdefault(name, [])
                for s in subs:
                    if s not in out[name]:
                        out[name].append(s)
    return out



def _flat(name: str) -> str:
    """把 - _ 连续空白归一成单个空格，让 representation_theory 命中 representation theory。"""
    return re.sub(r"[-_\s]+", " ", (name or "").lower())


def classify(name: str, rules: Dict[str, Any]) -> Tuple[str, str]:
    """纯规则分类，返回 (目标文件夹, 依据)。不调用 LLM。

    **最长命中优先**（同长按配置顺序），这样不需要靠人肉排序来防冲突：
      「代数拓扑」压过「代数」、「数值分析」压过「分析」、
      「representation theory」压过「geometry」、「函数论」压过「数论」。
    这是 v0.1.0「先命中先用」踩过的坑：只要顺序排错一次就会把整类文件搬错。
    """
    low = (name or "").lower()
    flat = _flat(name)
    best_score = None
    best_target = ""
    best_kw = ""
    for order, (kw, target) in enumerate(rules["keyword"]):
        if not kw:
            continue
        if kw in low or kw in flat:
            score = (len(kw), -order)
            if best_score is None or score > best_score:
                best_score, best_target, best_kw = score, target, kw
    if best_score is not None:
        return best_target, "关键词:%s" % best_kw
    ext = low.rsplit(".", 1)[-1] if "." in low else ""
    if ext in rules["suffix"]:
        return rules["suffix"][ext], "后缀:.%s" % ext
    return rules["default"], "规则未命中"


def bot_created_folders(path: str, group_id: str) -> set:
    """机器人自己搬过文件的文件夹集合。

    用途：`preserve_existing_folders` 的目的是保护**人工**整理成果；而上一版按一级
    学科建出来的「分析」「代数」等夹是机器人自己建的，里面的文件必须允许被更细的
    规则重新拆分，否则升级到二级学科后「细分不生效」。
    """
    con = _con(path)
    try:
        rows = con.execute(
            "SELECT DISTINCT to_folder FROM exec_items WHERE to_folder IS NOT NULL "
            "AND status IN ('moved','reverted') AND exec_id IN "
            "(SELECT exec_id FROM executions WHERE group_id=?)",
            (str(group_id),),
        ).fetchall()
    finally:
        con.close()
    return {str(r[0]) for r in rows if r[0]}


def supersede_stale(path: str, group_id: str, keep: Optional[str] = None) -> List[str]:
    """把该群所有「未跑完的旧执行」作废，避免 /文件执行 误续跑已过期的计划。

    场景：用户分三次按分类执行了 分析/代数几何/数论，还剩 300+ 条 pending；
    此时生成新计划后若仍允许「续跑」，跑的就是**旧规则的旧目标**。作废后
    /文件执行 只会用最新计划重新登记。
    """
    con = _con(path)
    try:
        rows = con.execute(
            "SELECT exec_id FROM executions WHERE group_id=? AND exec_id<>? "
            "AND state IN ('pending','running','partial','aborted')",
            (str(group_id), str(keep or "")),
        ).fetchall()
        ids = [str(r[0]) for r in rows]
        for eid in ids:
            con.execute(
                "UPDATE executions SET state='superseded', "
                "note=COALESCE(note,'')||' superseded=1' WHERE exec_id=?", (eid,))
        con.commit()
    finally:
        con.close()
    return ids


def build_plan(files: List[Dict[str, Any]], cfg: Dict[str, Any],
               bot_folders: Optional[set] = None) -> Dict[str, Any]:
    """生成 dry-run 整理计划。**只产出建议，不执行任何群文件写操作。**

    规则（v0.4 二级学科版）：
      0. 先按规则逐文件定出「子学科」；全群统计后，文件数 < min_bucket_size 的
         子学科回落到所属一级文件夹（避免「一个文件一个夹」）；
      1. 已在该分类文件夹内的文件不重复移动（计入 unchanged）；
      2. 管理员手工建的非根目录文件夹默认**原地保留**；但机器人自己建过、搬过文
         件的文件夹（bot_folders）例外 —— 允许按新规则重新细分；
      3. 规则未命中的文件默认只进 need_llm_fallback，**不建「待分类」垃圾文件夹**；
         只有显式打开 move_unmatched_to_default 才会统一搬进 default_folder。
    """
    rules = parse_rules(cfg)
    bot_folders = {str(x) for x in (bot_folders or set())}
    reorganize = cfg.get("reorganize_bot_folders")
    reorganize = True if reorganize is None else bool(reorganize)
    rows: List[Dict[str, Any]] = []
    for f in files:
        target, reason = classify(f["file_name"] or "", rules)
        rows.append({"f": f, "target": target, "reason": reason})

    # ---- 子学科 → 一级 回落（只依赖全群统计，与文件当前位置无关）
    counts: Dict[str, int] = {}
    for r in rows:
        counts[r["target"]] = counts.get(r["target"], 0) + 1
    rolled: Dict[str, str] = {}
    for t, n in counts.items():
        if n < rules["min_bucket"] and t in rules["parent"]:
            rolled[t] = rules["parent"][t]
    for r in rows:
        if r["target"] in rolled:
            r["final"] = rolled[r["target"]]
            r["reason"] = r["reason"] + "（%s 共 %d 条，并入%s）" % (
                r["target"], counts[r["target"]], rolled[r["target"]])
        else:
            r["final"] = r["target"]

    moves, unknown, unchanged, preserved = [], [], [], []
    reorganized = 0
    for r in rows:
        f, target = r["f"], r["final"]
        cur = f["folder_name"] or "根目录"
        item = {"file_id": f["file_id"], "file_name": f["file_name"], "from": cur,
                "subject": rules["parent"].get(target, target)}
        # 机器人自己建/搬过的夹：允许重排（否则升级细分规则后老夹里的文件永远不动）
        movable = reorganize and cur != "根目录" and cur in bot_folders
        if rules["preserve"] and cur != "根目录" and target != cur and not movable:
            preserved.append(dict(item, to=target, reason="保留现有文件夹"))
            continue
        if target == cur:
            unchanged.append(item)
            continue
        if target == rules["default"] and not rules["move_unmatched"]:
            unknown.append(dict(item, to=target, reason=r["reason"]))
            continue
        if movable:
            reorganized += 1
            item["reason"] = r["reason"] + "｜原在机器人建的「%s」" % cur
        else:
            item["reason"] = r["reason"]
        moves.append(dict(item, to=target))

    # 一级 / 二级 汇总，供指令展示（判断规则是否真的把大桶拆开了）
    by_target: Dict[str, int] = {}
    by_subject: Dict[str, int] = {}
    for m in moves:
        by_target[m["to"]] = by_target.get(m["to"], 0) + 1
        by_subject[m["subject"]] = by_subject.get(m["subject"], 0) + 1
    return {
        "version": SCHEMA_VERSION,
        "created_at": int(time.time()),
        "dry_run": True,
        "write_actions_enabled": False,
        "preserve_existing_folders": rules["preserve"],
        "move_unmatched_to_default": rules["move_unmatched"],
        "min_bucket_size": rules["min_bucket"],
        "reorganize_bot_folders": reorganize,
        "bot_folders": sorted(bot_folders),
        "reorganized_from_bot_folders": reorganized,
        "rolled_up": rolled,
        "total_files": len(files),
        "proposed_moves": moves,
        "unchanged": unchanged,
        "preserved_in_place": preserved,
        "need_llm_fallback": unknown,
        "by_target": by_target,
        "by_subject": by_subject,
        "note": "dry-run：本计划不会被执行，需 /文件执行 + 管理员令牌确认后才分批落地。",
    }



def save_plan(data_dir: str, group_id: str, plan: Dict[str, Any],
              prefix: str = "plan") -> str:
    folder = os.path.join(data_dir, "plans")
    os.makedirs(folder, exist_ok=True)
    # v0.6 起同一秒可能生成两份计划（/文件执行 自动补盘后就地重建），旧逻辑会
    # 静默覆盖用户刚看过的那份预览，审批链上「看到的不等于执行的」。改为秒戳
    # 单调递增，文件名格式不变，_latest_plan 的 glob 与字典序都保持有效。
    stamp = int(plan["created_at"])
    while True:
        path = os.path.join(folder, "%s_%s_%d.json" % (prefix, group_id, stamp))
        if not os.path.exists(path):
            break
        stamp += 1
    with open(path, "w", encoding="utf-8") as f:
        json.dump(plan, f, ensure_ascii=False, indent=2)
    return path


# ------------------------- 查重（v0.4：四层证据） -------------------------
#
# 群文件里「同一个文件」有四种形态，单靠文件名或单靠大小都会漏：
#   1) 同名同大小            —— 重复下载，字节级相同（Gemini做中科大考研题 ×4）
#   2) 异名同大小            —— 加了作者/来源前缀（notes540 vs Sophie Morel - ... - notes540）
#   3) 异名同内容            —— 改名后重新上传（内容哈希相同，只能下载确认）
#   4) 同书不同版本/不同扫描  —— 大小不同，标题相同（属于「多版本」，不该当重复删）
# 因此证据分层：大小 → 归一化标题 → 词集包含 → SHA256 内容哈希（同书不同版另计）。

_NOISE_RE = [
    r"\(z-library[^)]*\)", r"\(z-lib[^)]*\)", r"\(1lib[^)]*\)", r"\(libgen[^)]*\)",
    r"-?\s*libgen\.[a-z]+", r"\(annas?-archive[^)]*\)", r"\(anna's archive\)",
    r"\((\d+)\)", r"（(\d+)）", r"\s+copy\s*", r"副本",
]


def norm_title(name: str) -> str:
    """归一化标题：剥扩展名、来源水印、副本序号、标点，用于判「是不是同一本书」。"""
    s = (name or "").strip()
    if "." in s:
        s = s.rsplit(".", 1)[0]
    s = s.lower()
    for pat in _NOISE_RE:
        s = re.sub(pat, " ", s)
    s = re.sub(r"[^0-9a-z\u4e00-\u9fff]+", " ", s)
    return " ".join(s.split())


def title_tokens(name: str) -> set:
    """标题词集：只保留含字母的 token（纯数字书号/时间戳会把无关文件误连）。"""
    out = set()
    for tok in re.findall(r"[a-z0-9]*[a-z][a-z0-9]*|[\u4e00-\u9fff]{2,}", norm_title(name)):
        if tok.isdigit():
            continue
        out.add(tok)
    return out


def _subset_ok(a: set, b: set) -> bool:
    """a ⊆ b 且 a 里最长的词足够长（notes540 ⊆ homological algebra notes540）。"""
    if not a or not a.issubset(b):
        return False
    longest = max(len(x) for x in a)
    return longest >= 5


def group_by_size(files: List[Dict[str, Any]]) -> List[List[Dict[str, Any]]]:
    buckets: Dict[int, List[Dict[str, Any]]] = {}
    for f in files:
        size = int(f.get("file_size") or 0)
        if size > 0:
            buckets.setdefault(size, []).append(f)
    return [g for g in buckets.values() if len(g) > 1]


def _hash_key(group_id, member):
    # Never reuse legacy entries which did not distinguish folders.
    fields = ["v2", group_id, member["folder_name"], member["file_name"],
              member["file_size"], member["modify_time"]]
    return hashlib.sha256(json.dumps(fields).encode()).hexdigest()


def _cache_get(path: Optional[str], key: str) -> Optional[str]:
    if not path:
        return None
    try:
        con = _con(path)
        try:
            row = con.execute("SELECT sha256 FROM hash_cache WHERE cache_key=?", (key,)).fetchone()
        finally:
            con.close()
        return str(row["sha256"]) if row and row["sha256"] else None
    except Exception:
        return None


def _cache_put(path: Optional[str], key: str, group_id: str, f: Dict[str, Any],
               digest: str) -> None:
    if not path:
        return
    try:
        con = _con(path)
        try:
            con.execute(
                "INSERT OR REPLACE INTO hash_cache "
                "(cache_key,group_id,file_name,file_size,modify_time,sha256,computed_at) "
                "VALUES (?,?,?,?,?,?,?)",
                (key, group_id, f.get("file_name"), int(f.get("file_size") or 0),
                 int(f.get("modify_time") or 0), digest, int(time.time())),
            )
            con.commit()
        finally:
            con.close()
    except Exception:
        pass


def _download_sha(url: str, limit_bytes: int, timeout: int) -> Optional[str]:
    """同步下载并算 SHA256（**必须放到线程里跑**，见 _sha256_of_url）。"""
    try:
        req = urllib.request.Request(str(url))
        h = hashlib.sha256()
        total = 0
        with urllib.request.urlopen(req, timeout=timeout) as r:
            if r.status != 200 or r.headers.get_content_type() in ("text/html", "application/json"):
                return None
            while True:
                chunk = r.read(65536)
                if not chunk:
                    break
                total += len(chunk)
                if total > limit_bytes:
                    return None  # 超过上限，跳过哈希
                h.update(chunk)
        return h.hexdigest() if total == limit_bytes and total > 0 else None
    except Exception:
        return None


async def _sha256_of_url(bot: Any, group_id: str, file_id: str,
                         limit_bytes: int, timeout: int) -> Optional[str]:
    """取下载直链 + 流式算 SHA256。

    ⚠️ 下载是**同步阻塞**（urllib），一个 30MB 文件在慢链路上要几十秒；
    直接在协程里调会卡死整个 AstrBot 事件循环（其他群的消息、定时任务全停）。
    所以必须丢进 `asyncio.to_thread`，避免阻塞事件循环。
    """
    try:
        resp = await asyncio.wait_for(bot.api.call_action(
            "get_group_file_url", group_id=group_id, file_id=file_id
        ), timeout=timeout)
        payload = _normalize(resp)
        url = payload.get("url") if isinstance(payload, dict) else None
        if not url and isinstance(resp, dict):
            url = resp.get("url")
        if not url:
            return None
        return await asyncio.to_thread(_download_sha, str(url), limit_bytes, timeout)
    except Exception:
        return None


JUNK_FOLDER_HINTS = ("待删", "重复文件", "回收站", "临时", "tmp", "trash")


def _pick_keep(members: List[Dict[str, Any]]) -> int:
    """在一簇重复里挑「保留哪一个」。

    打分优先级（从高到低）：
      1. **不在隔离/待删夹里** —— 否则清理会把唯一好副本也删掉，只留在垃圾夹；
      2. 名字信息量（词数、归一化长度、原始长度）—— 优先留「作者 - 书名」这种；
    索引位置用于稳定 tie-break。
    """
    best, best_score = 0, None
    for i, m in enumerate(members):
        name = str(m.get("file_name") or "")
        folder = str(m.get("folder_name") or "")
        junk = any(h in folder for h in JUNK_FOLDER_HINTS)
        score = (0 if junk else 1, len(title_tokens(name)),
                 len(norm_title(name)), len(name))
        if best_score is None or score > best_score:
            best, best_score = i, score
    return best


async def dedup_scan(bot: Any, group_id: str, files: List[Dict[str, Any]],
                     cfg: Dict[str, Any], db_path: Optional[str] = None) -> Dict[str, Any]:
    """四层查重。只读，不删除、不移动。

    预算意义：SHA256 必须先把文件下载下来（QQ 群文件没有服务端哈希接口），
    因此受「单文件大小 / 单次文件数 / 总量」三重上限约束；超预算的只给元数据结论。
    """
    enable = bool(cfg.get("enable_content_hash"))
    limit = int(cfg.get("max_hash_mb") or 30) * 1024 * 1024
    max_files = int(cfg.get("max_hash_files") or 200)
    budget_mb = int(cfg.get("max_download_mb_total") or 400)
    timeout = int(cfg.get("download_timeout_sec") or 20)
    use_cache = bool(cfg.get("hash_cache_enabled", True))

    hashed = cached = 0
    downloaded_bytes = 0
    groups: List[Dict[str, Any]] = []

    # ---------- 第一层：同尺寸分组（唯一无成本的初筛） ----------
    for bucket in group_by_size(files):
        size = int(bucket[0].get("file_size") or 0)
        members = [{"file_name": f.get("file_name"), "folder_name": f.get("folder_name") or "根目录",
                    "file_id": f.get("file_id"), "file_size": size,
                    "modify_time": f.get("modify_time") or 0,
                    "_tok": title_tokens(f.get("file_name") or ""),
                    "_norm": norm_title(f.get("file_name") or ""),
                    "sha256": None, "hash_status": "skipped"} for f in bucket]

        # 归一化标题全同 → same_title（高置信），否则找词集包含 → renamed
        norms = {m["_norm"] for m in members}
        kind = "same_title" if len(norms) == 1 and "" not in norms else "size_only"
        if kind == "size_only":
            for i in range(len(members)):
                for j in range(i + 1, len(members)):
                    a, b = members[i]["_tok"], members[j]["_tok"]
                    if _subset_ok(a, b) or _subset_ok(b, a):
                        kind = "renamed"
                        break
                if kind == "renamed":
                    break

        # ---------- 第二层：内容哈希（有预算才下；组内并发，跨组串行） ----------
        keys = Counter(_hash_key(group_id, m) for m in members)
        if enable and hashed < max_files:
            todo: List[Tuple[Dict[str, Any], str, int]] = []
            for m in members:
                fsize = int(m["file_size"] or 0)
                if fsize <= 0 or fsize > limit:
                    m["hash_status"] = "too_large"
                    continue
                if hashed + len(todo) >= max_files:
                    m["hash_status"] = "over_budget"
                    continue
                if downloaded_bytes + fsize > budget_mb * 1024 * 1024:
                    m["hash_status"] = "over_budget"
                    continue
                key = _hash_key(group_id, m)
                if not m["modify_time"] or keys[key] > 1:
                    key = ""
                digest = _cache_get(db_path, key) if use_cache and key else None
                if digest:
                    cached += 1
                    m["sha256"] = digest
                    m["hash_status"] = "cached"
                    continue
                downloaded_bytes += fsize          # 先按顺序「预留」预算，避免并发超支
                todo.append((m, key, fsize))
            if todo:
                # 只在同尺寸候选组内并发，避免对整个群文件列表同时发起请求。
                results = await asyncio.gather(*[
                    _sha256_of_url(bot, group_id, str(m["file_id"]), size, timeout)
                    for m, _k, _s in todo
                ])
                for (m, key, _fsize), digest in zip(todo, results):
                    if digest:
                        hashed += 1
                        m["sha256"] = digest
                        m["hash_status"] = "hashed"
                        if key and use_cache:
                            _cache_put(db_path, key, group_id, m, digest)
                    else:
                        m["hash_status"] = "failed"

        # ---------- 第三层：按摘要再分簇 ----------
        by_sha: Dict[str, List[Dict[str, Any]]] = {}
        no_sha: List[Dict[str, Any]] = []
        for m in members:
            if m["sha256"]:
                by_sha.setdefault(m["sha256"], []).append(m)
            else:
                no_sha.append(m)
        emitted = False
        for digest, same in by_sha.items():
            if len(same) < 2:
                continue
            emitted = True
            keep = _pick_keep(same)
            for i, m in enumerate(same):
                m["role"] = "keep" if i == keep else "duplicate"
            groups.append({
                "kind": "exact", "confidence": "high", "size": size,
                "sha256": digest, "evidence": "内容哈希完全相同（字节级一致）",
                "members": same, "keep": same[keep]["file_name"],
            })
        leftover = [m for m in members if m.get("role") not in ("keep", "duplicate")]
        if len(leftover) > 1 and no_sha:
            keep = _pick_keep(leftover)
            for i, m in enumerate(leftover):
                m["role"] = "keep" if i == keep else "duplicate"
            conf = "high" if kind in ("same_title", "renamed") else "low"
            evidence = {
                "same_title": "归一化文件名相同（去掉 (1)/来源水印后一致）",
                "renamed": "文件名互相包含（同一份文件被加了作者/来源前缀）",
                "size_only": "仅大小相同，需内容哈希才能确认",
            }[kind]
            if all(m["hash_status"] == "hashed" or m["hash_status"] == "cached" for m in leftover):
                conf = "low"
                evidence += "；已哈希，内容不同 → 判为不同文件"
            elif enable is False:
                evidence += "；内容哈希已关闭，无法定论"
            groups.append({
                "kind": kind, "confidence": conf, "size": size, "sha256": None,
                "evidence": evidence, "members": leftover,
                "keep": leftover[keep]["file_name"],
            })
        elif len(leftover) > 1 and not no_sha:
            pass
        if not emitted and no_sha and len(no_sha) > 1 and kind != "size_only":
            # 哈希全部失败/超预算，但元数据已高度疑似
            keep = _pick_keep(no_sha)
            for i, m in enumerate(no_sha):
                m["role"] = "keep" if i == keep else "duplicate"
            groups.append({
                "kind": kind, "confidence": "medium", "size": size, "sha256": None,
                "evidence": "文件名高度相似但未取到内容哈希（下载失败/超预算）",
                "members": no_sha, "keep": no_sha[keep]["file_name"],
            })

    # ---------- 第四层：同名不同大小 = 同书不同版本（不是重复！） ----------
    by_title: Dict[str, List[Dict[str, Any]]] = {}
    for f in files:
        if int(f.get("file_size") or 0) <= 0:
            continue
        t = norm_title(f.get("file_name") or "")
        if len(t) < 4:
            continue
        by_title.setdefault(t, []).append(f)
    version_groups = []
    for t, rows in by_title.items():
        if len(rows) < 2:
            continue
        sizes = {int(r.get("file_size") or 0) for r in rows}
        if len(sizes) > 1:
            version_groups.append({
                "kind": "version", "confidence": "info", "title": t,
                "evidence": "标题相同但大小不同：同一本书的不同版本/扫描件，建议保留不要删",
                "members": [{"file_name": r.get("file_name"),
                             "folder_name": r.get("folder_name") or "根目录",
                             "file_size": int(r.get("file_size") or 0),
                             "role": "keep"} for r in rows],
                "keep": None,
            })

    for g in groups:
        for m in g["members"]:
            m.pop("_tok", None)
            m.pop("_norm", None)

    exact = [g for g in groups if g["kind"] == "exact"]
    dup_files = sum(len([m for m in g["members"] if m.get("role") == "duplicate"])
                    for g in exact)
    reclaim = sum(g["size"] * (len(g["members"]) - 1) for g in exact)
    return {
        "created_at": int(time.time()),
        "dry_run": True,
        "hash_version": 2,
        "content_hash_enabled": enable,
        "hashed_files": hashed,
        "cached_files": cached,
        "downloaded_mb": round(downloaded_bytes / 1048576.0, 1),
        "budget_mb": budget_mb,
        "candidate_groups": len(groups),
        "exact_groups": len(exact),
        "exact_duplicate_files": dup_files,
        "reclaimable_bytes": reclaim,
        "renamed_groups": sum(1 for g in groups if g["kind"] == "renamed"),
        "same_title_groups": sum(1 for g in groups if g["kind"] == "same_title"),
        "size_only_groups": sum(1 for g in groups if g["kind"] == "size_only"),
        "version_groups": len(version_groups),
        "groups": sorted(groups, key=lambda g: (-g["size"] * (len(g["members"]) - 1))),
        "versions": version_groups,
        "note": "只读报告：确认重复组里 role=duplicate 的是建议清理的副本，本插件不会自动删除。",
    }


def dedup_plan(report: Dict[str, Any], isolate_folder: str = "重复文件待删",
               only_kinds: Tuple[str, ...] = ("exact",)) -> Dict[str, Any]:
    """把「确认重复的副本」转成可执行的移动计划（复用审批/熔断/回滚链）。

    只搬 role=duplicate 的成员，keep 一律不动；不删除任何东西，因此可 100% 回滚。
    """
    moves = []
    for g in report.get("groups") or []:
        if g.get("kind") not in only_kinds or g.get("confidence") != "high":
            continue
        for m in g.get("members") or []:
            if m.get("role") != "duplicate":
                continue
            moves.append({
                "file_name": m.get("file_name"),
                "from": m.get("folder_name") or "根目录",
                "to": isolate_folder,
                "subject": "去重",
                "reason": "与「%s」内容完全相同" % (g.get("keep") or ""),
                "size": int(m.get("file_size") or 0),
                "sha256": g.get("sha256"),
            })
    return {
        "version": SCHEMA_VERSION, "created_at": int(time.time()),
        "dry_run": True, "kind": "dedup",
        "total_files": len(moves), "proposed_moves": moves,
        "unchanged": [], "preserved_in_place": [], "need_llm_fallback": [],
        "by_target": {isolate_folder: len(moves)} if moves else {},
        "by_subject": {"去重": len(moves)} if moves else {},
        "note": "去重隔离计划：只把确认重复的副本移进「%s」，不删除，随时可回滚。" % isolate_folder,
    }



def dedup_delete_plan(report: Dict[str, Any], max_items: int = 200,
                      allow_metadata_only: bool = False) -> Dict[str, Any]:
    """把「确认重复的副本」转成**删除清单**（v0.5，真正删除，不可逆）。

    安全约束（每一条都必须在执行层再校验一次，这里只是第一道）：
      1. 每组**必须保留一个**（role=keep），绝不整组删空；
      2. 只有内容哈希一致的组可申请删除。旧 allow_metadata_only 参数仅为兼容保留。
      3. 真正删除前还需重新下载并验证两件文件。
    """
    deletes: List[Dict[str, Any]] = []
    used_groups = 0
    skipped_meta = 0
    for g in report.get("groups") or []:
        conf = str(g.get("confidence") or "")
        if (g.get("kind") != "exact" or conf != "high" or
                not re.fullmatch("[0-9a-f]{64}", str(g.get("sha256") or ""))):
            skipped_meta += 1
            continue
        members = g.get("members") or []
        keep = next((m for m in members if m.get("role") == "keep"), None)
        dups = [m for m in members if m.get("role") == "duplicate"]
        if not keep or not dups:
            continue
        used_groups += 1
        for m in dups:
            if len(deletes) >= int(max_items):
                break
            deletes.append({
                "file_name": m.get("file_name"),
                "from": m.get("folder_name") or "根目录",
                "to": "",                       # 删除没有目标目录
                "subject": "重复清理",
                "reason": "与「%s」字节级完全相同" % str(keep.get("file_name") or "")[:40],
                "size": int(m.get("file_size") or 0),
                "sha256": g.get("sha256"),
                "keep_name": keep.get("file_name"),
                "keep_folder": keep.get("folder_name") or "根目录",
            })
    reclaim = sum(int(d["size"] or 0) for d in deletes)
    return {
        "version": SCHEMA_VERSION, "created_at": int(time.time()),
        "dry_run": True, "kind": "delete",
        "total_files": len(deletes), "proposed_moves": deletes,
        "unchanged": [], "preserved_in_place": [], "need_llm_fallback": [],
        "by_target": {}, "by_subject": {"重复清理": len(deletes)} if deletes else {},
        "groups": used_groups, "skipped_metadata_groups": skipped_meta,
        "reclaimable_bytes": reclaim,
        "note": ("重复清理计划：每组保留一个，删除其余**字节级相同**的副本；"
                 "删除不可撤销，执行前会落盘删除清单（含 SHA256）。"),
    }


def record_deleted(path: str, group_id: str, exec_id: str, actor: str,
                   rows: List[Dict[str, Any]]) -> int:
    """把真正删掉的文件写进 deleted_files（不可逆操作的审计留痕）。"""
    if not rows:
        return 0
    now = int(time.time())
    con = _con(path)
    try:
        for r in rows:
            con.execute(
                "INSERT INTO deleted_files "
                "(group_id,file_name,folder_name,file_size,sha256,keep_name,keep_folder,"
                " exec_id,actor,deleted_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
                (group_id, r.get("file_name"), r.get("folder_name"),
                 int(r.get("file_size") or 0), r.get("sha256"), r.get("keep_name"),
                 r.get("keep_folder"), exec_id, actor, now),
            )
        con.commit()
        return len(rows)
    finally:
        con.close()


def drop_index_rows(path: str, group_id: str, rows: List[Dict[str, Any]]) -> int:
    """删掉索引里的对应行（按 目录+文件名+大小 匹配，因为 file_id 早已失效）。"""
    if not rows:
        return 0
    con = _con(path)
    n = 0
    try:
        for r in rows:
            folder = str(r.get("folder_name") or "根目录")
            cur = con.execute(
                "DELETE FROM files WHERE group_id=? AND file_name=? AND file_size=? "
                "AND IFNULL(folder_name,'根目录')=?",
                (group_id, r.get("file_name"), int(r.get("file_size") or 0), folder),
            )
            n += int(cur.rowcount or 0)
        # 盘点摘要同步，否则 /文件状态 会一直显示删除前的数字
        con.execute(
            "UPDATE scans SET file_count=(SELECT COUNT(*) FROM files WHERE group_id=?), "
            "total_bytes=(SELECT IFNULL(SUM(file_size),0) FROM files WHERE group_id=?) "
            "WHERE group_id=?", (group_id, group_id, group_id))
        con.commit()
    finally:
        con.close()
    return n


def last_delete_finished(path: str, group_id: str) -> int:
    """最近一次「重复清理（删除）」的完成时间，用于判断查重报告是否已过期。"""
    con = _con(path)
    try:
        row = con.execute(
            "SELECT MAX(finished_at) AS t FROM executions "
            "WHERE group_id=? AND IFNULL(kind,'move')='delete'", (group_id,)).fetchone()
    finally:
        con.close()
    return int((row["t"] if row else 0) or 0)


def write_delete_manifest(data_dir: str, group_id: str, exec_id: str,
                          actor: str, items: List[Dict[str, Any]]) -> str:
    """删除前落盘清单：即使删错，也能从这份 JSON 查到删了什么、和谁重复。"""
    folder = os.path.join(data_dir, "dedup")
    os.makedirs(folder, exist_ok=True)
    path = os.path.join(folder, "deleted_%s_%s.json" % (group_id, exec_id))
    payload = {
        "group_id": group_id, "exec_id": exec_id, "actor": actor,
        "created_at": int(time.time()), "count": len(items),
        "total_bytes": sum(int(i.get("file_size") or 0) for i in items),
        "items": items,
        "note": "删除不可恢复。本清单是唯一的事后凭据：可按 keep_name/keep_folder 找回同名文件。",
    }
    with open(path, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
        f.flush()
        os.fsync(f.fileno())
    return path


def latest_dedup_report(data_dir: str, group_id: str,
                        max_age: int = 3600) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    """取最近一份查重报告（默认 1 小时内），供 /文件清除重复 复用，避免重复下载。"""
    files = sorted(glob.glob(os.path.join(data_dir, "dedup", "dedup_%s_*.json" % group_id)),
                   key=lambda p: os.path.getmtime(p), reverse=True)
    for p in files:
        try:
            with open(p, "r", encoding="utf-8") as f:
                rep = json.load(f)
        except Exception:
            continue
        if rep.get("hash_version") != 2:
            continue
        age = int(time.time()) - int(rep.get("created_at") or 0)
        if max_age <= 0 or age <= max_age:
            rep["_path"] = p
            rep["_age"] = age
            return rep, p
    return None, (files[0] if files else None)


def format_size(n: int) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024 or unit == "TB":
            return "%.1f %s" % (n, unit)
        n = n / 1024.0
    return str(n)


# ------------------------- P2：令牌与执行账本 -------------------------

TokenAlphabet = "ACDEFGHJKLMNPQRTUVWXY34679"   # 去掉易混淆的 0/O/1/I/S/5/8/B/2/Z


def new_token(length: int = 6) -> str:
    return "".join(secrets.choice(TokenAlphabet) for _ in range(length))


def _con(path: str) -> sqlite3.Connection:
    init_db(path)
    con = sqlite3.connect(path)
    con.row_factory = sqlite3.Row
    return con


def put_pending(path: str, token: str, group_id: str, actor: str, kind: str,
                payload: Dict[str, Any], ttl: int) -> int:
    """登记一次性审批令牌，返回过期时间戳。同一 token 不可复用。"""
    now = int(time.time())
    expires = now + max(30, int(ttl))
    con = _con(path)
    try:
        con.execute("DELETE FROM pending WHERE expires_at < ?", (now,))
        con.execute(
            "INSERT OR REPLACE INTO pending "
            "(token,group_id,actor,kind,payload,created_at,expires_at,used) "
            "VALUES (?,?,?,?,?,?,?,0)",
            (token, group_id, actor, kind,
             json.dumps(payload, ensure_ascii=False), now, expires),
        )
        con.commit()
    finally:
        con.close()
    return expires


def get_pending(path: str, token: str, group_id: str, actor: str,
                kind: Optional[str] = None) -> Optional[Dict[str, Any]]:
    """取令牌：必须同群、同管理员、未使用、未过期，否则一律 None。"""
    con = _con(path)
    try:
        row = con.execute("SELECT * FROM pending WHERE token=?", (str(token).strip().upper(),)).fetchone()
    finally:
        con.close()
    if not row:
        return None
    item = dict(row)
    if int(item.get("used") or 0):
        return None
    if int(item.get("expires_at") or 0) < int(time.time()):
        return None
    if kind and item.get("kind") != kind:
        return None
    if str(item.get("group_id")) != str(group_id):
        return None
    if str(item.get("actor")) != str(actor):
        return None
    try:
        item["payload"] = json.loads(item.get("payload") or "{}")
    except (TypeError, ValueError):
        item["payload"] = {}
    return item


def latest_pending(path: str, group_id: str, actor: str,
                   kind: Optional[str] = None) -> Optional[str]:
    """取该管理员最近一个仍有效的令牌（用于「/文件执行确认 10」这种省略令牌的写法）。"""
    now = int(time.time())
    sql = ("SELECT token,kind FROM pending WHERE group_id=? AND actor=? AND used=0 "
           "AND expires_at>=?")
    args: List[Any] = [str(group_id), str(actor), now]
    if kind:
        sql += " AND kind=?"
        args.append(kind)
    sql += " ORDER BY created_at DESC LIMIT 1"
    con = _con(path)
    try:
        row = con.execute(sql, args).fetchone()
    finally:
        con.close()
    return str(row["token"]) if row else None


def consume_pending(path: str, token: str) -> bool:
    con = _con(path)
    try:
        cur = con.execute("UPDATE pending SET used=1 WHERE token=? AND used=0",
                          (str(token).strip().upper(),))
        con.commit()
        return cur.rowcount > 0
    finally:
        con.close()


def drop_pending(path: str, group_id: str, actor: str, kind: str) -> int:
    con = _con(path)
    try:
        cur = con.execute("DELETE FROM pending WHERE group_id=? AND actor=? AND kind=?",
                          (group_id, actor, kind))
        con.commit()
        return cur.rowcount
    finally:
        con.close()


def create_execution(path: str, exec_id: str, group_id: str, plan_path: str,
                     actor: str, items: List[Dict[str, Any]], batch_size: int,
                     note: str = "", kind: str = "move") -> int:
    """登记一次执行（待办清单全部落库，状态 pending）。

    kind: "move"（搬移，可回滚）/ "delete"（删除，不可逆，只留清单与摘要）。
    """
    now = int(time.time())
    con = _con(path)
    try:
        con.execute(
            "INSERT OR REPLACE INTO executions "
            "(exec_id,group_id,plan_path,actor,created_at,finished_at,state,batch_size,note,kind) "
            "VALUES (?,?,?,?,?,?,?,?,?,?)",
            (exec_id, group_id, plan_path, actor, now, None, "pending", batch_size, note[:500], kind),
        )
        con.execute("DELETE FROM exec_items WHERE exec_id=?", (exec_id,))
        for seq, it in enumerate(items):
            con.execute(
                "INSERT INTO exec_items "
                "(exec_id,seq,file_name,file_size,from_folder,to_folder,from_folder_id,to_folder_id,"
                " file_id_old,file_id_new,status,error,ts,keep_name,keep_folder,sha256) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (exec_id, seq, it.get("file_name"), it.get("file_size"),
                 it.get("from"), it.get("to"),
                 None, None, None, None, "pending", None, None,
                 it.get("keep_name"), it.get("keep_folder"), it.get("sha256")),
            )
        con.commit()
        return len(items)
    finally:
        con.close()


def load_execution(path: str, exec_id: str) -> Optional[Dict[str, Any]]:
    con = _con(path)
    try:
        row = con.execute("SELECT * FROM executions WHERE exec_id=?", (exec_id,)).fetchone()
    finally:
        con.close()
    return dict(row) if row else None


def recent_executions(path: str, group_id: str, limit: int = 3,
                      kind: Optional[str] = None) -> List[Dict[str, Any]]:
    """最近几次执行。kind 用于把「移动」和「删除」分开（不能混着续跑）。"""
    sql = "SELECT * FROM executions WHERE group_id=?"
    args: List[Any] = [group_id]
    if kind:
        sql += " AND IFNULL(kind,'move')=?"
        args.append(kind)
    sql += " ORDER BY created_at DESC, exec_id DESC LIMIT ?"
    args.append(int(limit))
    con = _con(path)
    try:
        rows = con.execute(sql, args).fetchall()
    finally:
        con.close()
    return [dict(r) for r in rows]


def last_finished(path: str, group_id: str) -> Tuple[Optional[str], int]:
    """最近**真正结束过**的执行（(exec_id, finished_at)）。

    注意不能用 recent_executions()[0]：刚登记但尚未执行的那次没有 finished_at，
    会让「索引过期保护」失效。
    """
    con = _con(path)
    try:
        row = con.execute(
            "SELECT exec_id, finished_at FROM executions "
            "WHERE group_id=? AND finished_at IS NOT NULL AND IFNULL(kind,'move')='move' "
            "ORDER BY finished_at DESC LIMIT 1",
            (group_id,),
        ).fetchone()
    finally:
        con.close()
    if not row:
        return None, 0
    return str(row["exec_id"]), int(row["finished_at"] or 0)


def exec_items(path: str, exec_id: str, status: Optional[str] = None,
               limit: Optional[int] = None) -> List[Dict[str, Any]]:
    sql = "SELECT * FROM exec_items WHERE exec_id=?"
    args: List[Any] = [exec_id]
    if status:
        sql += " AND status=?"
        args.append(status)
    sql += " ORDER BY seq"
    if limit:
        sql += " LIMIT %d" % int(limit)
    con = _con(path)
    try:
        rows = con.execute(sql, args).fetchall()
    finally:
        con.close()
    return [dict(r) for r in rows]


def update_item(path: str, exec_id: str, seq: int, **fields: Any) -> None:
    if not fields:
        return
    allowed = {"to_folder_id", "from_folder_id", "file_id_old", "file_id_new",
               "status", "error", "ts"}
    keys = [k for k in fields if k in allowed]
    if not keys:
        return
    sql = "UPDATE exec_items SET " + ", ".join("%s=?" % k for k in keys) + " WHERE exec_id=? AND seq=?"
    args = [fields[k] for k in keys] + [exec_id, seq]
    con = _con(path)
    try:
        con.execute(sql, args)
        con.commit()
    finally:
        con.close()


def count_items(path: str, exec_id: str) -> Dict[str, int]:
    con = _con(path)
    try:
        rows = con.execute(
            "SELECT status, COUNT(*) AS n FROM exec_items WHERE exec_id=? GROUP BY status",
            (exec_id,),
        ).fetchall()
    finally:
        con.close()
    out: Dict[str, int] = {}
    for r in rows:
        out[str(r["status"])] = int(r["n"])
    out["total"] = sum(out.values())
    return out


def set_exec_state(path: str, exec_id: str, state: str, note: Optional[str] = None) -> None:
    con = _con(path)
    try:
        if note is None:
            con.execute("UPDATE executions SET state=? WHERE exec_id=?", (state, exec_id))
        else:
            con.execute("UPDATE executions SET state=?, note=? WHERE exec_id=?",
                        (state, note[:500], exec_id))
        if state in ("done", "aborted", "rolled_back"):
            con.execute("UPDATE executions SET finished_at=? WHERE exec_id=? AND finished_at IS NULL",
                        (int(time.time()), exec_id))
        con.commit()
    finally:
        con.close()


def owner_of_item(path: str, exec_id: str) -> Optional[str]:
    rec = load_execution(path, exec_id)
    return rec.get("actor") if rec else None

