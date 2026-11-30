#!/usr/bin/env python3
"""KSM 本地演练 · 端到端冒烟测试（Flask test client，直接断言模拟器状态）。

运行：python tests/smoke_test.py
覆盖：扫描→暂停→暂停期间改写→续作合并/重校验、跨批合并、写时复制、
      独占页无空位改写、空间不足写失败、读页额度与低额度收敛、配置校验、重置。
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from app import app, sim, PRESETS, content_hash, normalize  # noqa: E402

PASS = 0


def check(cond, label):
    global PASS
    assert cond, f"FAIL: {label}"
    PASS += 1
    print(f"  ok - {label}")


def post(client, path, data=None):
    r = client.post(path, data=data or {}, follow_redirects=False)
    assert r.status_code == 302, f"{path} -> {r.status_code}"
    return r


def gp(gi, pi):
    return sim.guests[gi]["pages"][pi]["phys"]


def main():
    c = app.test_client()

    print("[0] 首页可打开")
    r = c.get("/")
    check(r.status_code == 200 and "KSM".encode() in r.data, "GET / 200")

    print("[1] 初始状态：3 来宾 × 4 页 = 12 实占 / 上限 16")
    check(sim.used() == 12 and sim.phys_limit == 16, "初始实占 12/16")

    print("[2] 第 1 批：扫描后暂停在『比对完、未合并』")
    post(c, "/scan")
    b = sim.batch
    check(b is not None and b.phase == "paused", "批次处于暂停")
    check(b.reads_used == 12 and b.quota == 24, "本批扫描实读 12/24")
    check(len(b.candidates) == 3, "3 个候选组（ALPHA/BRAVO/CHARLIE）")
    check(sim.used() == 15, "扫描留存占 3 个物理页 → 实占 15")
    check(sim.stats["scan_reads"] == 12, "扫描实读累计 12")

    print("[3] 暂停期间：来宾照常读写；改两个候选页的正文")
    delta = normalize("DELTA｜暂停期间来宾改写的新正文")
    ok, _ = sim.write_page(0, 2, "DELTA｜暂停期间来宾改写的新正文")
    check(ok and sim.phys[gp(0, 2)].content == delta, "来宾0·页2 独占页原地改写")
    ok, _ = sim.write_page(1, 3, "DELTA｜暂停期间来宾改写的新正文")
    check(ok, "来宾1·页3 独占页原地改写")
    pid, content = sim.read_page(0, 0)
    check(content == PRESETS["ALPHA"], "暂停期间来宾读正常")
    ok, msg = sim.set_config(16, 24)
    check(not ok, "暂停期间禁止改配置")

    print("[4] 续作：未改动候选照常合并，已改正文不得合并并重读校验")
    post(c, "/resume")
    done = sim.last_batch
    check(done is not None and done.phase == "done", "批次完成")
    check(done.reads_used == 14, "只有正文改过的 2 页需重读：12 + 2 = 14（≤ 24）")
    check(done.reads_used <= done.quota, "扫描读 + 续作校验读未超过本批额度")
    check(sim.stats["reclaimed"] == 7, "回收 7 页（ALPHA 2 + BRAVO 3 + CHARLIE 2）")
    al = done.candidates[0]["results"]
    check(any("正文已变" in r for r in al.values()), "改过正文的候选重读后被判不得合并")
    check(any("沿用扫描校验" in r for r in al.values()), "未改动候选不再重复读页")
    check(gp(0, 0) == gp(1, 0) == gp(2, 2), "ALPHA 未改动三页合并为一份")
    check(sim.phys[gp(0, 0)].refcount == 3, "ALPHA 物理页引用数 3")
    check(gp(0, 2) != gp(0, 0), "暂停期间改写的 来宾0·页2 未被合并")
    check(gp(1, 3) != gp(0, 3), "暂停期间改写的 来宾1·页3 未被合并")
    check(gp(0, 1) == gp(1, 1) == gp(2, 0) == gp(2, 1), "BRAVO 四页合并为一份")
    check(sim.used() == 8, "实占降到 8（5 来宾页 + 3 留存）")

    print("[5] 跨批合并：不同批次读出的相同页也能合并")
    post(c, "/scan")          # 第 2 批：重读全部 12 页（计入本批），留存新增 DELTA
    b2 = sim.batch
    check(b2 is not None and b2.phase == "paused", "第 2 批暂停")
    check(b2.reads_used == 12, "第 2 批重读 12 页计入当批")
    check(len(b2.candidates) == 1, "只有 DELTA 一组候选（其余已共享）")
    check(sim.used() == 9, "DELTA 留存新占 1 页 → 实占 9")

    print("[6] 暂停期间改写共享页 = 写时复制，只影响对应来宾")
    before = gp(1, 0)
    ok, _ = sim.write_page(1, 0, "来宾1 私有正文")
    check(ok and gp(1, 0) != before, "来宾1·页0 写时复制到新物理页")
    check(sim.phys[before].refcount == 2, "原共享页引用数降为 2")
    check(sim.phys[gp(0, 0)].content == PRESETS["ALPHA"], "其他来宾的 ALPHA 不受影响")
    check(sim.stats["cow"] == 1, "写时复制计数 1")
    post(c, "/resume")
    check(gp(0, 2) == gp(1, 3), "DELTA 跨批合并成功（两份变一份）")
    check(sim.stats["reclaimed"] == 8, "累计回收 8 页")

    print("[7] 空间不足：共享页写失败且正文页位照旧；独占页无空位仍可改写")
    sim.reset_retained()      # 清掉 4 个留存页，便于把上限收缩到实占
    used = sim.used()
    ok, _ = sim.set_config(used + 1, 24)
    check(ok, f"上限收缩到 {used + 1}")
    ok, _ = sim.write_page(0, 0, "占掉最后一个空位")   # 共享页 COW，占满
    check(ok and sim.used() == used + 1, "写时复制占掉最后空位")
    pid_shared = gp(2, 0)   # BRAVO 共享页（引用数 4）
    ok, msg = sim.write_page(2, 0, "来宾2 想改写共享页")
    check(not ok, "无空位时共享页写时复制失败")
    check(gp(2, 0) == pid_shared, "写失败：页位照旧")
    check(sim.phys[pid_shared].content == PRESETS["BRAVO"], "写失败：正文照旧")
    check(sim.stats["failed_writes"] == 1, "写失败计数 1")
    ok, _ = sim.write_page(1, 0, "来宾1 再次改写独占页")
    check(ok, "无空位时独占页仍可原地改写")
    check(sim.phys[gp(1, 0)].content == normalize("来宾1 再次改写独占页"), "独占页新正文生效")

    print("[8] 配置校验")
    ok, _ = sim.set_config(16, 1)
    check(not ok, "每批读页上限至少 2")
    ok, _ = sim.set_config(2, 24)
    check(not ok, "物理页上限不得低于实占")

    print("[9] 小额度批次：正文改过后无额度重读则顺延，不硬合并")
    sim.reset_all()
    ok, _ = sim.set_config(16, 4)
    check(ok, "读页上限设为 4")
    post(c, "/scan")
    b3 = sim.batch
    check(b3.reads_used == 4 and len(b3.candidates) == 1, "扫描 4 页，ALPHA 成候选")
    sim.write_page(0, 2, "暂停期间改掉 ALPHA 的一份")   # 候选成员正文变了
    post(c, "/resume")
    check(sim.last_batch.reads_used == 4, "续作无额度可用（扫描已用满 4/4）")
    check(sim.stats["reclaimed"] == 0, "额度耗尽：改过的候选不得合并、顺延")
    check(b3.candidates[0]["status"].startswith("顺延"), "候选组标记为顺延")
    check(gp(0, 0) != gp(0, 2), "正文已变的两页仍各自独立")

    print("[9b] 每批上限=2：反复扫描/续作，未改动的相同来宾页最终共用物理页")
    sim.reset_all()
    ok, _ = sim.set_config(16, 2)
    check(ok, "读页上限设为 2")
    trio = [(0, 0), (1, 0), (2, 2)]          # 三份相同 ALPHA
    for i in range(8):
        post(c, "/scan")
        sim.write_page(0, 2, f"暂停期间另一个页被改写-{i}")   # 每次暂停都改写别的页
        post(c, "/resume")
    check(len({gp(*x) for x in trio}) == 1, "有限批次内三份 ALPHA 合并为同一物理页")
    check(sim.phys[gp(0, 0)].refcount == 3, "ALPHA 共享页引用数 3")
    check(sim.phys[gp(0, 0)].content == PRESETS["ALPHA"], "合并后正文保持不变")
    check(sim.used() <= sim.phys_limit, "物理页实占未超过上限")
    ok, _ = sim.write_page(0, 0, "共享后改写")
    check(ok and gp(0, 0) != gp(1, 0), "合并后的共享页改写仍走写时复制")

    print("[10] 放弃本批")
    post(c, "/scan")
    check(sim.batch is not None, "第 2 批暂停中")
    post(c, "/abort")
    check(sim.batch is None and sim.last_batch.phase == "aborted", "放弃后无暂停批次")

    print("[11] 重置")
    post(c, "/reset_all")
    check(sim.used() == 12 and sim.stats["scan_reads"] == 0, "重置全部恢复初始")

    print(f"\n全部通过：{PASS} 项断言")


if __name__ == "__main__":
    main()
