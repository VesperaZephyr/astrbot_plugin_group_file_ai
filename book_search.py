"""Read-only, group-scoped file search. Works solely on metadata in the local index."""
from __future__ import annotations

import asyncio
import difflib
import re
import sqlite3
import time
import unicodedata
from collections import Counter, OrderedDict
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path

from . import core

COMMANDS = ("找书", "搜书", "找文件", "群文件搜索")
HELP = """群文件检索 · 按书名、作者、学科和目录查找
/找书 交换代数
/找书 松村 或 /找书 Matsumura
/找书 代数拓扑 英文 pdf
/找书 泛函分析 中文版
/找书 适合初学者的代数几何教材
/找书 目录  查看常用学科和文件夹
/找书 下一页  或  /找书 详情 2
也可以 @我 问“群里有没有代数几何的入门书？”
只查本群索引。语言、难度按文件名推测，未检索正文。"""

# Aliases are deliberately separate from the organizer's classification rules.
# An author name in a subject rule must not become a synonym for that subject.
SUBJECTS = {
    "交换代数": ("交换环论", "commutative algebra", "commutative ring theory"),
    "同调代数": ("homological algebra",),
    "代数几何": ("代几", "algebraic geometry"),
    "代数拓扑": ("代拓", "algebraic topology"),
    "抽象代数": ("近世代数", "abstract algebra", "modern algebra"),
    "线性代数": ("线代", "linear algebra"),
    "高等代数": ("高代", "higher algebra"),
    "群论": ("group theory",),
    "域论": ("field theory",),
    "表示论": ("representation theory",),
    "范畴论": ("category theory", "范畴学"),
    "伽罗瓦": ("伽罗华", "伽罗瓦理论", "galois", "galois theory"),
    "数论": ("number theory",),
    "解析数论": ("analytic number theory",),
    "代数数论": ("algebraic number theory",),
    "数学分析": ("数分", "mathematical analysis"),
    "高等数学": ("高数", "calculus", "微积分"),
    "泛函分析": ("泛函", "functional analysis"),
    "实分析": ("实变函数", "实变", "real analysis", "real and functional analysis", "real and complex analysis"),
    "复分析": ("复变函数", "复变", "complex analysis"),
    "调和分析": ("harmonic analysis",),
    "测度论": ("measure theory",),
    "微分几何": ("微几", "differential geometry"),
    "黎曼几何": ("riemannian geometry",),
    "点集拓扑": ("一般拓扑", "general topology", "point set topology"),
    "拓扑": ("topology", "拓扑学"),
    "偏微分方程": ("pde", "partial differential equations", "partial differential equation"),
    "常微分方程": ("ode", "ordinary differential equations", "ordinary differential equation"),
    "数学物理方程": ("数理方程", "数物方程", "equations of mathematical physics"),
    "概率论": ("概率", "probability"),
    "数理统计": ("mathematical statistics",),
    "随机过程": ("stochastic processes",),
    "数值分析": ("numerical analysis",),
    "最优化": ("optimization",),
    "集合论": ("set theory",),
    "数理逻辑": ("mathematical logic",),
    "组合数学": ("组合学", "combinatorics"),
    "图论": ("graph theory",),
    "有限平展": ("有限 étale", "finite etale"),
    "微分方程": ("differential equations",),
    "抽象调和分析": ("abstract harmonic analysis",),
    "平展上同调": ("étale cohomology",),
}
TITLES = {
    "数学分析原理": ("principles of mathematical analysis", "baby rudin"),
    "实分析与复分析": ("real and complex analysis", "实与复分析"),
    "泛函分析基础": ("basic functional analysis",),
    "交换代数导论": ("introduction to commutative algebra",),
    "代数几何原理": ("principles of algebraic geometry",),
    "线性代数应该这样学": ("linear algebra done right",),
    "具体数学": ("concrete mathematics",),
}
AUTHORS = {
    "matsumura": ("松村", "松村英树", "松村英樹"),
    "atiyah": ("阿蒂亚", "阿提亚", "阿蒂雅"),
    "macdonald": ("麦克唐纳", "麦克唐纳德"),
    "hartshorne": ("哈茨霍恩", "哈茨霍尔恩", "哈特向", "哈特肖恩"),
    "hatcher": ("哈彻", "哈切尔"),
    "spanier": ("斯潘尼尔",),
    "munkres": ("芒克里斯", "芒克雷斯"),
    "rudin": ("鲁丁", "卢丁"),
    "folland": ("福兰德", "佛兰德"),
    "yosida": ("吉田耕作", "吉田"),
    "serre": ("塞尔",),
    "grothendieck": ("格罗滕迪克", "格罗森迪克"),
    "bourbaki": ("布尔巴基",),
    "eisenbud": ("艾森布德",),
    "weibel": ("韦贝尔", "魏贝尔"),
    "spivak": ("斯皮瓦克",),
    "ahlfors": ("阿尔福斯", "阿尔弗斯"),
    "kolmogorov": ("柯尔莫哥洛夫",),
    "stein": ("斯坦因", "斯泰因"),
    "axler": ("阿克斯勒",),
    "evans": ("埃文斯", "伊万斯"),
    "milnor": ("米尔诺", "米尔诺尔"),
}
FORMATS = set("pdf epub djvu mobi azw3 tex md doc docx ppt pptx txt zip rar 7z mp4 png jpg jpeg".split())
LANG = {"中文":"中文", "中文版":"中文", "中译本":"中文", "汉译本":"中文",
        "英文":"英文", "英文版":"英文", "英语版":"英文", "english":"英文"}
INTRO = re.compile(r"入门|初级|初等|基础|导论|概论|101\b|\b(?:first course|introduct\w*|elementary|basic|beginners?)\b")
EXERCISE = re.compile(r"习题|解答|题解|試題|试题|期末|试卷|考试|答案|\b(?:exercises?|solutions?|exams?)\b")
NOTES = re.compile(r"讲义|笔记|讲稿|\b(?:lectures?|notes)\b")
OTHER = re.compile(r"发票|收据|报销|身份证|成绩单|名单|个人信息|通讯录")
NATURAL = re.compile(
    r"^(?:请问[，, ]*)?(?:咱们?|我们|本|这个)?群(?:文件|资料库)?(?:里|中|内)?"
    r"(?:有没有|有无|有|能找到)(?P<topic>.+?)(?:的)?(?:书籍|书|教材|讲义|资料|参考书|电子书|习题集)"
    r"(?:吗|么|嘛|没)?[？?。！!]*$"
)


def clean(value):
    # Prevent control characters and CQ codes in filenames from affecting presentation.
    value = re.sub(r"[\x00-\x1f\x7f\u202a-\u202e\u2066-\u2069]", " ", str(value or ""))
    return re.sub(r"\s+", " ", value).strip().replace("[", "［").replace("]", "］")


def norm(value):
    text = unicodedata.normalize("NFKD", str(value or "").casefold())
    text = "".join(c for c in text if not unicodedata.combining(c))
    return re.sub(r"[\W_]+", " ", text).strip()


def compact(value):
    return value.replace(" ", "")


ALIASES = {norm(v):key for group in (SUBJECTS, AUTHORS, TITLES)
           for key, variants in group.items() for v in (key, *variants)}
PHRASES = sorted((name for name in ALIASES if " " in name), key=len, reverse=True)


@dataclass(frozen=True)
class Book:
    name: str
    folder: str
    size: int
    ext: str
    title: str
    language: str
    subject: str
    parent: str


def make_book(row, rules):
    name, folder, size = row
    name = clean(name)
    folder = clean(folder) or "根目录"
    stem, dot, ext = name.rpartition(".")
    title = norm(stem if dot else name)
    if re.search(r"中译|中文版|中文|汉译|译本|翻译版", title):
        lang = "中文"
    elif re.search(r"英文|英语原版|影印版英文|\benglish\b", title):
        lang = "英文"
    elif re.search(r"[\u3400-\u9fff]{2}", title):
        lang = "中文"
    elif len(re.findall(r"\b[a-z]{2,}\b", title)) >= 2:
        lang = "英文"
    else:
        lang = ""
    subject, reason = core.classify(name, rules)
    if not reason.startswith("关键词:"):
        subject = ""
    return Book(name, folder, int(size or 0), ext.casefold(), title, lang,
                subject, rules["parent"].get(subject or folder, ""))


def aliases(term):
    canonical = ALIASES.get(term, term)
    options = SUBJECTS.get(canonical, AUTHORS.get(canonical, TITLES.get(canonical, ())))
    return tuple(dict.fromkeys(norm(t) for t in (term, canonical, *options)))


def parse(text):
    """Normalize common requests. Keep all remaining terms as AND conditions."""
    text = unicodedata.normalize("NFKC", text).strip().casefold()
    text = re.sub(r"[吗么嘛呢？?。！! ]+$", "", text)
    text = re.sub(r"^(?:请问[，, ]*)?(?:咱们?|我们|本|这个)?群(?:文件|资料库)?(?:里|中|内)?(?=有没有|有无|能找到|有)", "", text)
    text = re.sub(r"^(?:请|麻烦)?(?:帮忙|帮我)?(?:有没有|有无|查找|搜索|查一下|找一找|"
                  r"搜一下|找一下|找找|找一本|找几本|推荐几本|推荐一本|推荐|能找到|找|有(?!限|理|序|界|机|向|效|关|穷|心|序|根))", "", text)
    text = re.sub(r"^(?:关于|有关|讲(?!义)|几本|一本|哪些|什么|本群的)", "", text.strip())
    text = re.sub(r"(?:电子书|参考书|教科书|教材|书籍|书|资料|文件)$", "", text.strip())
    intro = bool(re.search(r"初学者|入门|零基础|新手|初学", text))
    text = re.sub(r"(?:适合)?(?:初学者|新手|零基础|初学|入门级?)(?:阅读|看|学习)?", " ", text)
    text = re.sub(r"(?:方面|相关|有关|一类|方向)的?\s*$", "", text.strip())
    text = re.sub(r"(中文版?|英文版?|中译本|汉译本|英语版|讲义|习题集?|笔记)", r" \1 ", text)
    # Possessive 的 splits the author and title. Preserve a literal title like 《数学的发现》.
    text = re.sub(r"(^|\s)的|的(?=\s|$)", " ", text)
    for author in AUTHORS:
        for alias in aliases(author):
            if text.startswith(alias + "的"):
                text = alias + " " + text[len(alias)+1:]
                break
    text = re.sub(r"([\u3400-\u9fff])([a-z])",r"\1 \2",text)
    text = re.sub(r"([a-z])([\u3400-\u9fff])",r"\1 \2",text)
    text = re.sub(r"(^|\s)的|的(?=\s|$)", " ", text)
    words = norm(text).split()
    terms, filters = [], {}
    if intro:
        filters["intro"] = True
    while words:
        phrase = next((p for p in PHRASES if words[:len(p.split())] == p.split()), None)
        word = phrase or words[0]
        del words[:len(word.split())]
        if word in LANG:
            filters["language"] = LANG[word]
        elif word in FORMATS:
            filters["ext"] = word
        elif word in ("讲义","笔记","习题","习题集"):
            filters["kind"] = "习题" if word.startswith("习题") else "讲义"
        elif word not in ("的", "教材", "教程", "书籍", "资料", "一本", "一些", "关于", "几本", "书", "电子书") and word not in terms:
            terms.append(word)
    return terms, filters



def contains(title, term):
    if not term:
        return False
    if re.fullmatch(r"[a-z0-9]+", term):
        # Word boundaries for surnames and abbreviations, e.g. ODE ≠ modern.
        if len(term) < 4 or term in AUTHORS or term.isnumeric():
            return bool(re.search(r"(?<![a-z0-9])" + re.escape(term) + r"(?![a-z0-9])", title))
        return term in title
    return compact(term) in compact(title)


def rank(books, terms, filters, documents=True):
    """Return stable, globally numbered matches with an explanation of the best evidence."""
    groups = [(key, aliases(key)) for key in terms]
    hits = []
    for book in books:
        if documents and not filters.get("ext") and book.ext not in (
                "pdf","djvu","epub","mobi","azw3","tex","md","txt","doc","docx","ppt","pptx"):
            continue
        if filters.get("ext") and book.ext != filters["ext"]:
            continue
        if filters.get("language") and book.language != filters["language"]:
            continue
        if filters.get("kind") == "讲义" and not NOTES.search(book.title):
            continue
        if filters.get("kind") == "习题" and not EXERCISE.search(book.title):
            continue
        is_intro = bool(INTRO.search(book.title))
        if filters.get("intro") and not terms and not is_intro:
            continue
        score, reasons = 0, []
        folder = norm(book.folder)
        for term, variants in groups:
            if contains(book.title, term):
                score += 100 if compact(term)==compact(book.title) else 70
                reasons.append("文件名")
            elif any(contains(book.title, v) for v in variants[1:]):
                score += 55
                canonical = ALIASES.get(term)
                reasons.append("作者别名" if canonical in AUTHORS else
                               "书名别称" if canonical in TITLES else "中英别名")
            elif any(contains(folder, v) for v in variants):
                score += 28
                reasons.append("目录")
            elif ALIASES.get(term, term) in (book.subject, book.parent):
                score += 18
                reasons.append("分类推测")
            else:
                break
        else:
            if filters.get("intro"):
                score += 80 if is_intro else -10
                reasons.append("入门线索" if is_intro else "难度未知")
            if EXERCISE.search(book.title) and not filters.get("kind"):
                score -= 14
            if NOTES.search(book.title) and not filters.get("kind"):
                score -= 3
            if book.ext == "pdf":
                score += 3
            if len(terms) > 1 and compact(" ".join(terms)) in compact(book.title):
                score += 20
            if not reasons:
                reasons.append("筛选")
            hits.append((score,book,"＋".join(dict.fromkeys(reasons))))
    hits.sort(key=lambda hit: (-hit[0],len(hit[1].name),hit[1].title,hit[1].folder,hit[1].size))
    return hits


def clip(name, n):
    if len(name) <= n:
        return name
    return name[:n-10] + "…" + name[-9:]


def hint(terms, filters):
    if filters and terms:
        return "可先放宽筛选，试试 /找书 " + " ".join(terms)
    for term in terms:
        if term in ("有限平展", "平展上同调", "概形", "层上同调"):
            return "相关学科可试 /找书 代数几何 或 /找书 交换代数。"
        if len(term) >= 4 and term not in ALIASES:
            similar = difflib.get_close_matches(term, ALIASES, n=1, cutoff=.76)
            if similar:
                return "是否想找 /找书 " + similar[0] + " ？"
    return "可减少关键词，或发送 /找书 目录 查看现有分类。"


@dataclass
class Edition:
    scanned: int
    books: list
    stale: bool


@dataclass
class Result:
    expires: float
    query: str
    edition: Edition
    hits: list
    page: int = 1


def snapshot(path, gid, max_age, rules, previous=None):
    """Read scan and rows in one SQLite snapshot. Never create or migrate a database."""
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+"?mode=ro", uri=True, timeout=2)) as con:
        con.execute("BEGIN")
        scan = con.execute("SELECT scanned_at,file_count FROM scans WHERE group_id=?", (gid,)).fetchone()
        if not scan:
            return Edition(0, [], True)
        scanned = int(scan[0] or 0)
        changed = con.execute(
            "SELECT 1 FROM executions WHERE group_id=? AND (state='running' OR finished_at>=?) LIMIT 1",
            (gid, scanned)).fetchone()
        stale = bool(changed or not scanned or (max_age > 0 and time.time()-scanned > max_age))
        if previous and previous.scanned==scanned and len(previous.books)==scan[1] and not changed:
            return Edition(scanned,previous.books,stale)
        rows = con.execute("SELECT file_name,folder_name,file_size FROM files WHERE group_id=? AND file_name IS NOT NULL",
                           (gid,)).fetchall()
    return Edition(scanned, [make_book(row,rules) for row in rows],stale)


def page_text(result, page, page_size):
    count = len(result.hits)
    pages = (count + page_size - 1) // page_size
    if not 1 <= page <= pages:
        return f"本次结果共 {pages} 页，可发送 /找书 第1页 返回。"
    result.page = page
    lines = [f"「{clip(result.query,45)}」共 {count} 份 · {page}/{pages} 页"]
    start = (page-1)*page_size
    for i,(_,b,why) in enumerate(result.hits[start:start+page_size],start+1):
        lines.append(f"{i}. {clip(b.name,60)}\n   {clip(b.folder,20)} · {core.format_size(b.size)} · {why}")
    if any(k in result.query.casefold() for k in ("中文","英文","中译","汉译","英语版","english")):
        lines.append("语言按文件名推测，未核对正文。")
    if result.edition.stale:
        lines.append("使用旧索引，文件位置可能有变化。")
    lines.append(("下一页用 /找书 下一页 · " if page<pages else "")+f"查看全名用 /找书 详情 {start+1}")
    return "\n".join(lines)


def details(result, number):
    if not 1 <= number <= len(result.hits):
        return f"请使用本次列表中的编号（1–{len(result.hits)}）。"
    _,book,reason = result.hits[number-1]
    stamp = time.strftime("%m-%d %H:%M",time.localtime(result.edition.scanned))
    return (f"{number}. {book.name}\n所在目录：{book.folder}\n大小：{core.format_size(book.size)}"
            f"\n匹配依据：{reason}\n按文件名推测语言：{book.language or '未知'}"
            f"\n索引时间：{stamp}。可在本群文件中按原名查找。")


class Library:
    """One metadata index per group, separate short-lived results per group and sender."""
    def __init__(self):
        self.editions = OrderedDict()
        self.results = OrderedDict()
        self.refresh_at = {}
        self.lock = asyncio.Lock()

    async def run(self, plugin, event, query, documents=True):
        gid = str(event.get_group_id() or "")
        uid = str(event.get_sender_id() or "")
        if not gid or gid not in plugin.group_whitelist or not uid:
            return "仅限已启用群文件服务的群聊使用。"
        cfg = plugin._section("search")
        if not cfg.get("enabled", True):
            return "本群未启用找书。"
        if not cfg.get("allow_members", True) and not plugin._is_admin(event):
            return "当前仅管理员可查找群文件。"
        query = clean(query)
        if not query or query in ("帮助","用法","help"):
            return HELP
        if len(query)>120:
            return "请将检索内容缩短到 120 个字符以内。"
        key = (gid,uid)
        size = max(2,min(8,int(cfg.get("page_size") or 5)))
        now = time.monotonic()
        while self.results and next(iter(self.results.values())).expires <= now:
            self.results.popitem(last=False)
        page = re.fullmatch(r"(?:第\s*)?([0-9]{1,5})\s*页",query)
        detail = re.fullmatch(r"(?:详情|详细|查看)\s*([0-9]{1,5})",query)
        if page or detail or query in ("下一页","上一页","下页","上页"):
            prior = self.results.get(key)
            if not prior or prior.expires <= now:
                return "没有有效的检索记录。请先发送 /找书 关键词，结果保留 10 分钟。"
            if detail:
                return details(prior,int(detail[1]))
            n = int(page[1]) if page else prior.page + (1 if query.startswith("下") else -1)
            return page_text(prior,n,size)

        terms, filters = parse(query)
        if not terms and not filters:
            return HELP
        if len(terms)>12:
            return "关键词太多，请保留最重要的书名、作者或学科。"
        async with self.lock:
            max_age = plugin._auto_scan_cfg()["max_age_sec"]
            rules = core.parse_rules(plugin._section("classify"))
            edition = await asyncio.to_thread(snapshot,plugin.db_path,gid,max_age,rules,self.editions.get(gid))
            if (edition.stale and plugin._auto_scan_cfg()["enabled"]
                    and time.monotonic() >= self.refresh_at.get(gid,0)):
                self.refresh_at[gid] = time.monotonic()+60
                try:
                    updated,_,_ = await asyncio.wait_for(plugin._auto_scan(gid,event,"book_search"),12)
                    if updated:
                        edition = await asyncio.to_thread(snapshot,plugin.db_path,gid,max_age,rules)
                except Exception as exc:
                    from astrbot.api import logger
                    logger.warning("[群文件AI管家] 找书刷新失败，使用已有索引：%s",type(exc).__name__)
            self.editions[gid] = edition
            self.editions.move_to_end(gid)
            if len(self.editions)>8:
                self.editions.popitem(last=False)
        if not edition.books:
            return "本群尚无可用文件索引，请管理员执行 /文件盘点。"
        if query in ("目录","分类","学科"):
            folders = Counter(b.folder for b in edition.books if not OTHER.search(b.folder) and b.folder!="根目录")
            lines = [f"本群已索引 {len(edition.books)} 份文件 · 常用目录"]
            lines.extend(f"{clip(folder,30)}（{n}）" for folder,n in folders.most_common(20))
            lines.append("发送 /找书 学科名 或 /找文件 关键词，也可加 中文、英文、PDF 等筛选。")
            return "\n".join(lines)
        hits = await asyncio.to_thread(rank,edition.books,terms,filters,documents)
        self.results.pop(key,None)
        if not hits:
            return (f"本群索引中未找到「{clip(query,45)}」。\n" + hint(terms, filters) +
                    ("\n当前为旧索引。" if edition.stale else "") + "\n只查文件名、目录和分类，未检索正文。")
        result = Result(time.monotonic()+600,query,Edition(edition.scanned,[],edition.stale),hits)
        self.results[key] = result
        if len(self.results)>96:
            self.results.popitem(last=False)
        return page_text(result,1,size)

