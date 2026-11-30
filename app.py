#!/usr/bin/env python3
"""KSM 本地演练（Kernel Samepage Merging 模拟）

宿主机回收多台来宾虚拟机里的重复内存页。

模型约定：
- 预置 3 台来宾，每台 4 页，每页 4 KiB，正文跨来宾重复；
- 物理页池有上限；来宾页、合并后的共享页、扫描器留存的正文都占物理页；
- 扫描按批进行，每批有读页上限（>= 2），重读与续作校验都计入当批额度；
- 候选比对完成后批次自动暂停，来宾照常读写；续作时逐页重读校验，
  未改动的相同候选照常合并，正文已变的不得合并；
- 共享页改写 = 写时复制（只影响对应来宾，需要 1 个空闲物理页）；
  独占页原地改写（没有空位也能写）；空间不足写失败时正文与页位照旧。
"""
from __future__ import annotations

import hashlib
import threading
import time

from flask import Flask, flash, redirect, render_template, request, url_for

PAGE_SIZE = 4096
N_GUESTS = 3
PAGES_PER_GUEST = 4
TOTAL_PAGES = N_GUESTS * PAGES_PER_GUEST
DEFAULT_PHYS_LIMIT = 16
DEFAULT_QUOTA = 24
MIN_QUOTA = 2
MAX_EVENTS = 80


def normalize(text: str) -> bytes:
    """把表单正文规整成一页 4 KiB：截断 + 零填充。"""
    return text.encode("utf-8")[:PAGE_SIZE].ljust(PAGE_SIZE, b"\0")


def content_hash(content: bytes) -> str:
    return hashlib.sha1(content).hexdigest()[:10]


def preview(content: bytes, n: int = 56) -> str:
    text = content.rstrip(b"\0").decode("utf-8", "replace").replace("\n", " ")
    return text[:n] + ("…" if len(text) > n else "")


def _preset(label: str) -> bytes:
    return normalize(f"共享正文 {label}｜这份 4 KiB 页在多台来宾中完全相同，是 KSM 的回收目标。")


PRESETS = {label: _preset(label) for label in ("ALPHA", "BRAVO", "CHARLIE")}

# 预置三台来宾的页正文（重复分布）
INITIAL = [
    ["ALPHA", "BRAVO", "ALPHA", "CHARLIE"],
    ["ALPHA", "BRAVO", "CHARLIE", "CHARLIE"],
    ["BRAVO", "BRAVO", "ALPHA", "CHARLIE"],
]


class PhysPage:
    __slots__ = ("kind", "content", "refcount", "reads")

    def __init__(self, kind: str, content: bytes):
        self.kind = kind          # "guest" 来宾页 | "retained" 扫描留存
        self.content = content    # 4 KiB
        self.refcount = 1         # guest 页：映射到它的来宾页数；>1 即共享（只读）
        self.reads = 0            # 实读次数（来宾读 + 扫描读 + 续作校验读）


class Batch:
    def __init__(self, no: int, quota: int):
        self.no = no
        self.quota = quota
        self.reads_used = 0
        self.phase = "scan"       # scan -> paused -> done/aborted
        self.log: list[str] = []
        self.scanned: list[tuple[int, int, str]] = []   # 本批扫描读过的页
        self.candidates: list[dict] = []                # 比对出的候选组


class Sim:
    """整个演练场的状态与规则。所有改动都在锁内完成。"""

    def __init__(self):
        self.lock = threading.RLock()
        self.reset_all()

    # ---------- 基础 ----------

    def reset_all(self):
        with self.lock:
            self.phys_limit = DEFAULT_PHYS_LIMIT
            self.quota = DEFAULT_QUOTA
            self.phys: list[PhysPage | None] = []
            self.guests = []
            for gi in range(N_GUESTS):
                pages = []
                for label in INITIAL[gi]:
                    pid = self._alloc_slot()
                    self.phys[pid] = PhysPage("guest", PRESETS[label])
                    pages.append({"phys": pid})
                self.guests.append({"name": f"来宾{gi}", "pages": pages})
            self.retained: dict[str, int] = {}        # 正文hash -> 留存物理页
            self.scanned_map: dict[tuple[int, int], str] = {}  # (来宾,页) -> 扫描时正文hash
            self.cursor = 0                            # 扫描游标（跨批保持）
            self.batch: Batch | None = None            # 暂停中的批
            self.last_batch: Batch | None = None       # 最近完成的批（供展示）
            self.batch_no = 0
            self.stats = dict(guest_reads=0, guest_writes=0, cow=0, failed_writes=0,
                              scan_reads=0, batches=0, merges=0, reclaimed=0)
            self.events: list[str] = []
            self._log("演练场已初始化：3 台来宾 × 4 页，正文含重复")

    def _log(self, msg: str):
        self.events.insert(0, f"[{time.strftime('%H:%M:%S')}] {msg}")
        del self.events[MAX_EVENTS:]

    def used(self) -> int:
        return sum(1 for s in self.phys if s is not None)

    def _alloc_slot(self) -> int | None:
        for i, s in enumerate(self.phys):
            if s is None:
                return i
        if len(self.phys) < self.phys_limit:
            self.phys.append(None)
            return len(self.phys) - 1
        return None

    # ---------- 配置 ----------

    def set_config(self, phys_limit: int, quota: int):
        with self.lock:
            if self.batch is not None:
                return False, f"第 {self.batch.no} 批暂停中，不能调整配置"
            if quota < MIN_QUOTA:
                return False, f"每批读页上限至少 {MIN_QUOTA} 页"
            used = self.used()
            if phys_limit < used:
                return False, f"物理页上限 {phys_limit} 低于当前实占 {used}，拒绝"
            for i in range(phys_limit, len(self.phys)):
                if self.phys[i] is not None:
                    return False, f"物理页 P{i} 仍在使用，无法把上限收缩到 {phys_limit}"
            del self.phys[phys_limit:]
            self.phys_limit = phys_limit
            self.quota = quota
            self._log(f"配置更新：物理页上限 {phys_limit}，每批读页上限 {quota}")
            return True, "配置已更新"

    # ---------- 来宾读写 ----------

    def read_page(self, gi: int, pi: int):
        with self.lock:
            pid = self.guests[gi]["pages"][pi]["phys"]
            pp = self.phys[pid]
            pp.reads += 1
            self.stats["guest_reads"] += 1
            return pid, pp.content

    def write_page(self, gi: int, pi: int, text: str):
        with self.lock:
            content = normalize(text)
            vp = self.guests[gi]["pages"][pi]
            pid = vp["phys"]
            pp = self.phys[pid]
            self.stats["guest_writes"] += 1
            if pp.refcount == 1:
                pp.content = content  # 独占页原地改写：不需要空闲页
                self._log(f"来宾{gi} 页{pi}：独占页 P{pid} 原地改写")
                return True, f"来宾{gi} 页{pi}：独占页 P{pid} 原地改写成功（无需空闲物理页）"
            slot = self._alloc_slot()  # 共享页写时复制：只影响对应来宾
            if slot is None:
                self.stats["failed_writes"] += 1
                self._log(f"来宾{gi} 页{pi}：写时复制无空闲物理页，写入失败")
                return False, (f"来宾{gi} 页{pi}：共享页 P{pid} 写时复制需要 1 个空闲物理页，"
                               f"空间不足，写入失败，正文与页位保持不变")
            self.phys[slot] = PhysPage("guest", content)
            pp.refcount -= 1
            vp["phys"] = slot
            self.stats["cow"] += 1
            self._log(f"来宾{gi} 页{pi}：共享页 P{pid} 写时复制 → 新物理页 P{slot}")
            return True, (f"来宾{gi} 页{pi}：共享页 P{pid} 写时复制 → 新物理页 P{slot}"
                          f"（仅影响来宾{gi}）")

    # ---------- 扫描 ----------

    def _scan_read(self, gi: int, pi: int, b: Batch) -> bool:
        pid = self.guests[gi]["pages"][pi]["phys"]
        pp = self.phys[pid]
        pp.reads += 1
        b.reads_used += 1
        self.stats["scan_reads"] += 1
        hh = content_hash(pp.content)
        self.scanned_map[(gi, pi)] = hh
        b.scanned.append((gi, pi, hh))
        if hh not in self.retained:
            slot = self._alloc_slot()  # 扫描留存的正文也占物理页
            if slot is None:
                b.log.append(f"留存 来宾{gi}·页{pi} 的正文需要 1 个空闲物理页，"
                             f"空间不足，本批扫描提前结束")
                return False
            self.phys[slot] = PhysPage("retained", pp.content)
            self.retained[hh] = slot
            b.log.append(f"留存新正文 {hh}，占用物理页 P{slot}")
        return True

    def _compare(self, b: Batch):
        groups: dict[str, list[tuple[int, int]]] = {}
        for (gi, pi), hh in self.scanned_map.items():
            groups.setdefault(hh, []).append((gi, pi))
        for hh in sorted(groups):
            members = sorted(groups[hh])
            if len(members) < 2:
                continue
            pids = {self.guests[gi]["pages"][pi]["phys"] for gi, pi in members}
            if len(pids) <= 1:
                continue  # 已经共享同一物理页，无需再合并
            b.candidates.append({"hash": hh, "members": members,
                                 "status": "待合并", "results": {}})
        b.log.append(f"比对完成：{len(b.candidates)} 个候选组（基于扫描留存，含以往批次）")

    def start_batch(self):
        with self.lock:
            if self.batch is not None:
                return False, f"第 {self.batch.no} 批比对后暂停中，请先继续或放弃"
            self.batch_no += 1
            b = Batch(self.batch_no, self.quota)
            n = 0
            while b.reads_used < b.quota and n < TOTAL_PAGES:  # 重读也计入当批额度
                gi, pi = divmod(self.cursor, PAGES_PER_GUEST)
                self.cursor = (self.cursor + 1) % TOTAL_PAGES
                n += 1
                if not self._scan_read(gi, pi, b):
                    break
            self._compare(b)
            b.phase = "paused"  # 候选比对完、尚未合并：暂停，来宾照常读写
            self.batch = b
            self._log(f"第 {b.no} 批扫描暂停：实读 {b.reads_used}/{b.quota}，"
                      f"候选组 {len(b.candidates)} 个，等待续作合并")
            return True, (f"第 {b.no} 批：扫描实读 {b.reads_used}/{b.quota}，"
                          f"比对出 {len(b.candidates)} 个候选组，已暂停（来宾可正常读写）")

    # ---------- 续作合并 ----------

    def resume_batch(self):
        with self.lock:
            b = self.batch
            if b is None or b.phase != "paused":
                return False, "当前没有暂停中的批次"
            b.log.append(f"续作：逐页重读校验（计入本批额度 {b.reads_used}/{b.quota}）")
            exhausted = False
            for grp in b.candidates:
                if grp["status"] != "待合并":
                    continue
                alive = []
                verified_any = False
                for (gi, pi) in grp["members"]:
                    if b.reads_used >= b.quota:
                        exhausted = True
                        grp["results"][(gi, pi)] = "本批读页额度耗尽，顺延到后续批次"
                        continue
                    verified_any = True
                    pid = self.guests[gi]["pages"][pi]["phys"]
                    pp = self.phys[pid]
                    pp.reads += 1
                    b.reads_used += 1
                    self.stats["scan_reads"] += 1
                    if content_hash(pp.content) != grp["hash"]:
                        grp["results"][(gi, pi)] = "正文已变，不得合并"
                    else:
                        alive.append((gi, pi))
                        grp["results"][(gi, pi)] = "校验一致"
                pids = []
                for (gi, pi) in alive:
                    pid = self.guests[gi]["pages"][pi]["phys"]
                    if pid not in pids:
                        pids.append(pid)
                if len(alive) >= 2 and len(pids) >= 2:
                    target = pids[0]
                    freed = 0
                    for (gi, pi) in alive:
                        vp = self.guests[gi]["pages"][pi]
                        if vp["phys"] == target:
                            grp["results"][(gi, pi)] += f"，保留 P{target}"
                            continue
                        old = vp["phys"]
                        self.phys[old].refcount -= 1
                        if self.phys[old].refcount == 0:
                            self.phys[old] = None
                            freed += 1
                        vp["phys"] = target
                        self.phys[target].refcount += 1
                        grp["results"][(gi, pi)] += f"，并入 P{target}"
                    self.stats["merges"] += 1
                    self.stats["reclaimed"] += freed
                    grp["status"] = "已合并"
                    b.log.append(f"候选组 {grp['hash']} 合并到物理页 P{target}，回收 {freed} 页")
                elif not verified_any:
                    grp["status"] = "顺延（读页额度耗尽）"
                elif alive:
                    grp["status"] = "未合并（有效候选不足）"
                else:
                    grp["status"] = "未合并（正文均已变化）"
                if exhausted:
                    break
            for grp in b.candidates:
                if grp["status"] == "待合并":
                    grp["status"] = "顺延（读页额度耗尽）"
            b.phase = "done"
            self.stats["batches"] += 1
            self.last_batch = b
            self.batch = None
            self._log(f"第 {b.no} 批完成：本批实读 {b.reads_used}/{b.quota}")
            return True, f"第 {b.no} 批续作完成：本批实读 {b.reads_used}/{b.quota}"

    def abort_batch(self):
        with self.lock:
            if self.batch is None:
                return False, "当前没有暂停中的批次"
            b = self.batch
            b.phase = "aborted"
            for grp in b.candidates:
                if grp["status"] == "待合并":
                    grp["status"] = "已放弃"
            self.stats["batches"] += 1
            self.last_batch = b
            self.batch = None
            self._log(f"第 {b.no} 批已放弃（扫描留存保留，候选不再合并）")
            return True, f"第 {b.no} 批已放弃，扫描留存保留"

    def reset_retained(self):
        with self.lock:
            if self.batch is not None:
                return False, f"第 {self.batch.no} 批暂停中，不能清空留存"
            n = len(self.retained)
            for pid in self.retained.values():
                self.phys[pid] = None
            self.retained.clear()
            self.scanned_map.clear()
            self._log(f"清空扫描留存 {n} 页，扫描游标不变")
            return True, f"已清空 {n} 个扫描留存页"

    # ---------- 展示 ----------

    def build_view(self) -> dict:
        with self.lock:
            used = self.used()
            kinds = {"exclusive": 0, "shared": 0, "retained": 0}
            for s in self.phys:
                if s is None:
                    continue
                if s.kind == "retained":
                    kinds["retained"] += 1
                elif s.refcount > 1:
                    kinds["shared"] += 1
                else:
                    kinds["exclusive"] += 1
            guests = []
            for gi, g in enumerate(self.guests):
                pages = []
                for pi, vp in enumerate(g["pages"]):
                    pid = vp["phys"]
                    pp = self.phys[pid]
                    pages.append({"no": pi, "pid": pid, "shared": pp.refcount > 1,
                                  "refcount": pp.refcount, "hash": content_hash(pp.content),
                                  "preview": preview(pp.content), "reads": pp.reads})
                guests.append({"name": g["name"], "no": gi, "pages": pages})
            phys_rows = []
            for pid in range(self.phys_limit):
                s = self.phys[pid] if pid < len(self.phys) else None
                if s is None:
                    phys_rows.append({"pid": pid, "type": "空闲", "refcount": 0,
                                      "reads": 0, "hash": "—", "preview": ""})
                elif s.kind == "retained":
                    phys_rows.append({"pid": pid, "type": "扫描留存", "refcount": s.refcount,
                                      "reads": s.reads, "hash": content_hash(s.content),
                                      "preview": preview(s.content)})
                else:
                    t = f"来宾·共享×{s.refcount}" if s.refcount > 1 else "来宾·独占"
                    phys_rows.append({"pid": pid, "type": t, "refcount": s.refcount,
                                      "reads": s.reads, "hash": content_hash(s.content),
                                      "preview": preview(s.content)})
            batch = None
            src = self.batch or self.last_batch
            if src is not None:
                cands = []
                for grp in src.candidates:
                    members = [{"label": f"来宾{gi}·页{pi}",
                                "result": grp["results"].get((gi, pi), "（待续作校验）")}
                               for gi, pi in grp["members"]]
                    cands.append({"hash": grp["hash"], "status": grp["status"],
                                  "members": members})
                batch = {"no": src.no, "phase": src.phase, "reads_used": src.reads_used,
                         "quota": src.quota, "log": src.log, "candidates": cands,
                         "scanned": [f"来宾{gi}·页{pi}" for gi, pi, _ in src.scanned],
                         "active": self.batch is not None}
            return {"guests": guests, "phys_rows": phys_rows, "batch": batch,
                    "used": used, "free": self.phys_limit - used, "kinds": kinds,
                    "phys_limit": self.phys_limit, "quota": self.quota,
                    "stats": self.stats, "events": self.events,
                    "n_guests": N_GUESTS, "pages_per_guest": PAGES_PER_GUEST,
                    "page_size": PAGE_SIZE, "min_quota": MIN_QUOTA}


sim = Sim()
app = Flask(__name__)
app.secret_key = "ksm-lab-local-demo"


@app.template_filter("pidcolor")
def pidcolor(pid):
    return f"hsl({(pid * 67) % 360}, 75%, 85%)"


def _parse_gp(form) -> tuple[int, int]:
    gi = int(form.get("guest", "-1"))
    pi = int(form.get("page", "-1"))
    if not (0 <= gi < N_GUESTS and 0 <= pi < PAGES_PER_GUEST):
        raise ValueError
    return gi, pi


@app.get("/")
def index():
    return render_template("index.html", **sim.build_view())


@app.post("/config")
def config():
    try:
        phys_limit = int(request.form.get("phys_limit", ""))
        quota = int(request.form.get("quota", ""))
    except ValueError:
        flash("配置必须是整数", "err")
        return redirect(url_for("index"))
    ok, msg = sim.set_config(phys_limit, quota)
    flash(msg, "ok" if ok else "err")
    return redirect(url_for("index"))


@app.post("/read")
def read():
    try:
        gi, pi = _parse_gp(request.form)
    except ValueError:
        flash("来宾或页号非法", "err")
        return redirect(url_for("index"))
    pid, content = sim.read_page(gi, pi)
    flash(f"来宾{gi} 页{pi} → 物理页 P{pid}，hash {content_hash(content)}，"
          f"正文预览：{preview(content, 80)}", "ok")
    return redirect(url_for("index"))


@app.post("/write")
def write():
    try:
        gi, pi = _parse_gp(request.form)
    except ValueError:
        flash("来宾或页号非法", "err")
        return redirect(url_for("index"))
    ok, msg = sim.write_page(gi, pi, request.form.get("content", ""))
    flash(msg, "ok" if ok else "err")
    return redirect(url_for("index"))


@app.post("/scan")
def scan():
    ok, msg = sim.start_batch()
    flash(msg, "ok" if ok else "err")
    return redirect(url_for("index"))


@app.post("/resume")
def resume():
    ok, msg = sim.resume_batch()
    flash(msg, "ok" if ok else "err")
    return redirect(url_for("index"))


@app.post("/abort")
def abort():
    ok, msg = sim.abort_batch()
    flash(msg, "ok" if ok else "err")
    return redirect(url_for("index"))


@app.post("/reset_retained")
def reset_retained():
    ok, msg = sim.reset_retained()
    flash(msg, "ok" if ok else "err")
    return redirect(url_for("index"))


@app.post("/reset_all")
def reset_all():
    sim.reset_all()
    flash("演练场已重置为初始状态", "ok")
    return redirect(url_for("index"))


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8000)
