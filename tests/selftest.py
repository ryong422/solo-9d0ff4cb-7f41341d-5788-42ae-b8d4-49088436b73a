#!/usr/bin/env python3
"""关键情形端到端自测（仅依赖 Python 标准库）。

覆盖：
  S1  正常发送 → 已确认
  S2  同内容重试只记一次（两端均不重复）
  S3  同键不同内容 → 409 冲突（发送端登记与接收端直连均验证）
  S4  入库后丢回执 → 待核 → 重发去重 → 已确认
  S5  入库后丢回执 → 待核 → 核对补账 → 已确认
  S6  慢回执（发送端超时）→ 待核 → 核对 → 已确认
  S7  并发同内容提交 → 两端各仅一条
  S8  并发不同内容 → 仅一条，败者 409
  S9  接收端不可用 → 待核且不虚报成功（--lifecycle）
  S10 发送端重启（接收端停机中）→ 待核持久 → 恢复后凭回执补核（--lifecycle）
  S11 发送端重启（接收端正常）→ 启动自动核对凭回执结案（--lifecycle）

更正场景：
  C1  更正追加版本；原回执 v1 仍在，当前结果/版本更新
  C2  同版本同内容更正重试（含并发重试、超时丢响应后的重发）只生成一版
  C3  并发不同更正：仅一项生效，另一项 409；写入失败回滚保持旧结论
  C4  同键旧内容重发仍去重，但不抹去更正；发送端核对追上最新版本
  C5  发送端核对显示最新结果与版本
  C6  已核实后迟到的旧发送响应/超时不能倒退结论
  C7  接收端失联时保留上次核实结果与版本（--lifecycle）
  C8  同键不同原始内容仍是 409 冲突，不会被当成更正

用法：
  python3 tests/selftest.py [--lifecycle]
环境变量：
  SENDER_URL / RECEIVER_URL   服务地址（默认 http://127.0.0.1:8000 / :8001）
  RN_LIFECYCLE=1              等价于 --lifecycle
  RN_HOOK_STOP_RECEIVER 等    生命周期钩子命令（默认 docker compose ...）
"""
import json
import os
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

SENDER = os.environ.get("SENDER_URL", "http://127.0.0.1:8000").rstrip("/")
RECEIVER = os.environ.get("RECEIVER_URL", "http://127.0.0.1:8001").rstrip("/")
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RUN = str(int(time.time()))
ENV = "itest"

PASSED, FAILED = [], []


def check(name, cond, extra=""):
    (PASSED if cond else FAILED).append(name)
    mark = "PASS" if cond else "FAIL"
    print(f"[{mark}] {name}" + ("" if cond else f"  | {extra}"), flush=True)


def req(method, url, body=None, timeout=20):
    data = json.dumps(body).encode() if body is not None else None
    r = urllib.request.Request(url, data=data, method=method,
                               headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(r, timeout=timeout) as resp:
            raw = resp.read()
            return resp.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as e:
        raw = e.read()
        try:
            payload = json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            payload = {"raw": raw.decode(errors="replace")}
        return e.code, payload
    except urllib.error.URLError as e:
        return 0, {"error": str(e)}


def sender_create(env, rel, result):
    return req("POST", SENDER + "/api/notifications",
               {"env": env, "release_no": rel, "result": result})


def sender_send(nid, simulate=None):
    url = f"{SENDER}/api/notifications/{nid}/send"
    if simulate:
        url += f"?simulate={simulate}"
    return req("POST", url)


def sender_reconcile(nid):
    return req("POST", f"{SENDER}/api/notifications/{nid}/reconcile")


def receiver_correct(env, rel, result, reason, seen_version, simulate=None):
    body = {"env": env, "release_no": rel, "result": result,
            "reason": reason, "seen_version": seen_version}
    if simulate:
        body["simulate"] = simulate
    return req("POST", RECEIVER + "/api/receipts/corrections", body)


def receiver_get(rel):
    return req("GET", f"{RECEIVER}/api/receipts?env={ENV}&release_no={rel}")


def receiver_versions(rel):
    _, state = receiver_get(rel)
    return state.get("versions", [])


def sender_rows(rel):
    _, d = req("GET", SENDER + "/api/notifications")
    return [x for x in d.get("items", []) if x["env"] == ENV and x["release_no"] == rel]


def receiver_rows(rel):
    _, d = req("GET", RECEIVER + "/api/receipts")
    return [x for x in d.get("items", []) if x["env"] == ENV and x["release_no"] == rel]


def hook(env_var, default_cmd):
    cmd = os.environ.get(env_var, default_cmd)
    print(f"  >> 钩子: {cmd}", flush=True)
    r = subprocess.run(cmd, shell=True, cwd=PROJECT_ROOT,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    if r.returncode != 0:
        print(f"  !! 钩子返回码 {r.returncode}", flush=True)


def wait_up(base, tries=60):
    for _ in range(tries):
        code, _ = req("GET", base + "/api/health", timeout=3)
        if code == 200:
            return True
        time.sleep(0.5)
    return False


def key(tag):
    return f"R{RUN}-{tag}"


# ---------------- 场景 ----------------

def s1_basic():
    k = key("k1")
    code, n = sender_create(ENV, k, "success")
    check("S1 登记通知成功且初始为待发送", code in (200, 201) and n.get("status") == "PENDING", f"code={code} {n}")
    code, n2 = sender_send(n["id"])
    check("S1 发送后已确认且有回执号", n2.get("status") == "ACKED" and bool(n2.get("receipt_id")), f"{n2}")
    check("S1 接收端仅一条记录", len(receiver_rows(k)) == 1, f"{receiver_rows(k)}")


def s2_retry_dedup():
    k = key("k1")  # 与 S1 同键：同内容重试
    code, n = sender_create(ENV, k, "success")
    check("S2 同内容重复登记被幂等去重", code == 200 and n.get("deduplicated") is True, f"code={code} {n}")
    code, n2 = sender_send(n["id"])
    check("S2 重发后仍为已确认", n2.get("status") == "ACKED", f"{n2}")
    check("S2 发送端同键仅一条", len(sender_rows(k)) == 1)
    check("S2 接收端同键仍仅一条", len(receiver_rows(k)) == 1)


def s3_conflict():
    k = key("k1")
    code, n = sender_create(ENV, k, "failed")
    check("S3 同键不同内容登记报 409 冲突", code == 409, f"code={code} {n}")
    rows = sender_rows(k)
    check("S3 发送端原记录未被篡改", len(rows) == 1 and rows[0]["result"] == "success", f"{rows}")
    code, _ = req("POST", RECEIVER + "/api/receipts",
                  {"env": ENV, "release_no": k, "result": "failed"})
    check("S3 接收端直连同键不同内容也报 409", code == 409, f"code={code}")
    check("S3 接收端同键仍仅一条", len(receiver_rows(k)) == 1)


def s4_lost_response_resend():
    k = key("k4")
    code, n = sender_create(ENV, k, "success")
    nid = n["id"]
    code, n2 = sender_send(nid, simulate="lose_response")
    check("S4 丢回执后为待核而非成功", n2.get("status") == "UNCERTAIN", f"{n2}")
    check("S4 接收端其实已记账（1 条）", len(receiver_rows(k)) == 1, f"{receiver_rows(k)}")
    code, n3 = sender_send(nid)
    check("S4 重发后凭回执确认", n3.get("status") == "ACKED", f"{n3}")
    check("S4 重发未产生重复记录", len(receiver_rows(k)) == 1, f"{receiver_rows(k)}")


def s5_lost_response_reconcile():
    k = key("k5")
    code, n = sender_create(ENV, k, "success")
    nid = n["id"]
    sender_send(nid, simulate="lose_response")
    check("S5 丢回执后状态为待核", sender_rows(k)[0]["status"] == "UNCERTAIN")
    code, n3 = sender_reconcile(nid)
    check("S5 核对后凭接收端回执确认", n3.get("status") == "ACKED" and bool(n3.get("receipt_id")), f"{n3}")
    check("S5 接收端仍仅一条", len(receiver_rows(k)) == 1)


def s6_slow_response():
    k = key("k6")
    code, n = sender_create(ENV, k, "success")
    nid = n["id"]
    code, n2 = sender_send(nid, simulate="slow")
    check("S6 慢回执超时后为待核", n2.get("status") == "UNCERTAIN", f"{n2}")
    code, n3 = sender_reconcile(nid)
    check("S6 核对后确认", n3.get("status") == "ACKED", f"{n3}")
    check("S6 接收端仅一条", len(receiver_rows(k)) == 1)


def s7_concurrent_same():
    k = key("k7")
    results = []

    def worker():
        try:
            c1, n1 = sender_create(ENV, k, "success")
            c2, n2 = sender_send(n1["id"])
            results.append((c1, c2, n2.get("status")))
        except Exception as e:  # noqa: BLE001
            results.append(("EXC", str(e), None))

    threads = [threading.Thread(target=worker) for _ in range(12)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    check("S7 并发同内容：无线程异常", all(r[0] != "EXC" for r in results), f"{results}")
    check("S7 并发同内容：发送端仅一条", len(sender_rows(k)) == 1, f"{sender_rows(k)}")
    check("S7 并发同内容：接收端仅一条", len(receiver_rows(k)) == 1, f"{receiver_rows(k)}")
    rows = sender_rows(k)
    check("S7 并发同内容：最终已确认", bool(rows) and rows[0]["status"] == "ACKED", f"{rows}")


def s8_concurrent_diff():
    k = key("k8")
    codes = []

    def worker(i):
        content = "success" if i % 2 == 0 else "failed"
        c, _ = sender_create(ENV, k, content)
        codes.append(c)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    ok = sum(1 for c in codes if c in (200, 201))
    conflict = sum(1 for c in codes if c == 409)
    check("S8 并发不同内容：一组入库一组 409", ok == 5 and conflict == 5, f"codes={codes}")
    rows = sender_rows(k)
    check("S8 并发不同内容：发送端仅一条", len(rows) == 1, f"{rows}")
    if rows:
        code, n2 = sender_send(rows[0]["id"])
        check("S8 胜出发送后已确认", n2.get("status") == "ACKED", f"{n2}")
        rrows = receiver_rows(k)
        check("S8 接收端仅一条且内容与发送端一致",
              len(rrows) == 1 and rrows[0]["result"] == rows[0]["result"], f"{rrows} vs {rows}")


def s9_receiver_down():
    k = key("k9")
    hook("RN_HOOK_STOP_RECEIVER", "docker compose stop receiver")
    time.sleep(1)
    code, n = sender_create(ENV, k, "success")
    check("S9 接收端停机时本地可登记", code in (200, 201), f"code={code} {n}")
    nid = n["id"]
    code, n2 = sender_send(nid)
    check("S9 接收端不可达 → 待核而非成功", n2.get("status") == "UNCERTAIN", f"{n2}")
    code, n3 = sender_reconcile(nid)
    check("S9 不可达时核对仍保持待核（不虚报）", n3.get("status") == "UNCERTAIN", f"{n3}")
    return nid


def s10_sender_restart_while_down(nid_k9):
    k = key("k10")
    code, n = sender_create(ENV, k, "success")
    nid = n["id"]
    sender_send(nid)  # 接收端仍停机 → 待核
    check("S10 停机期间发送为待核", sender_rows(k)[0]["status"] == "UNCERTAIN")
    hook("RN_HOOK_RESTART_SENDER", "docker compose restart sender")
    if not wait_up(SENDER):
        check("S10 发送端重启后恢复服务", False)
        return
    time.sleep(4)  # 等启动核对线程跑完（接收端仍停机，应保持待核）
    rows = sender_rows(k)
    check("S10 重启后待核状态持久（未丢未虚报）", bool(rows) and rows[0]["status"] == "UNCERTAIN", f"{rows}")
    hook("RN_HOOK_START_RECEIVER", "docker compose start receiver")
    if not wait_up(RECEIVER):
        check("S10 接收端恢复", False)
        return
    code, n4 = sender_reconcile(nid)
    check("S10 恢复后核对判定未送达（回退待发送）", n4.get("status") == "PENDING", f"{n4}")
    code, n4b = sender_send(nid)
    check("S10 安全重发后确认且接收端仅一条",
          n4b.get("status") == "ACKED" and len(receiver_rows(k)) == 1, f"{n4b}")
    code, n5 = sender_reconcile(nid_k9)
    check("S10 此前停机期间的通知核对同为未送达", n5.get("status") == "PENDING", f"{n5}")
    code, n5b = sender_send(nid_k9)
    check("S10 补发后确认", n5b.get("status") == "ACKED", f"{n5b}")
    check("S10 接收端两键各仅一条",
          len(receiver_rows(key("k9"))) == 1 and len(receiver_rows(k)) == 1)


def s11_auto_reconcile_after_restart():
    k = key("k11")
    code, n = sender_create(ENV, k, "success")
    nid = n["id"]
    sender_send(nid, simulate="lose_response")
    check("S11 重启前为待核", sender_rows(k)[0]["status"] == "UNCERTAIN")
    hook("RN_HOOK_RESTART_SENDER", "docker compose restart sender")
    if not wait_up(SENDER):
        check("S11 发送端重启后恢复服务", False)
        return
    final = None
    for _ in range(20):  # 启动核对线程约 2s 后触发
        rows = sender_rows(k)
        if rows and rows[0]["status"] == "ACKED":
            final = rows[0]
            break
        time.sleep(0.5)
    check("S11 重启后自动凭接收端回执结案", final is not None, f"{sender_rows(k)}")
    check("S11 接收端仍仅一条", len(receiver_rows(k)) == 1)


# ---------------- 更正场景 ----------------

def c1_append_version_keeps_original():
    k = key("c1")
    code, n = sender_create(ENV, k, "success")
    nid = n["id"]
    code, n2 = sender_send(nid)
    check("C1 原通知已确认 v1", n2.get("status") == "ACKED" and n2.get("verified_version") == 1,
          f"{n2}")

    code, st = receiver_correct(ENV, k, "failed", "值班员填错结果", 1)
    check("C1 更正追加成功且当前版本为 2",
          code == 201 and st.get("current_version") == 2 and st.get("current_result") == "failed",
          f"code={code} {st}")
    versions = st.get("versions") or []
    check("C1 原回执 v1 仍完整留存",
          len(versions) == 2 and versions[0]["version"] == 1
          and versions[0]["result"] == "success" and versions[0]["content_hash"],
          f"{versions}")
    check("C1 更正版本记录原因与基版本",
          versions[1]["version"] == 2 and versions[1]["base_version"] == 1
          and versions[1]["reason"] == "值班员填错结果", f"{versions}")
    _, listed = receiver_get(k)
    check("C1 纠正后查询当前结论为更正结果", listed.get("current_result") == "failed", f"{listed}")
    return k, nid


def c2_same_correction_retry(k, nid):
    # 同版本（v1）+ 同内容 + 同原因：普通的超时重试
    code, st = receiver_correct(ENV, k, "failed", "值班员填错结果", 1)
    check("C2 同内容更正重试不新增版本",
          code == 200 and st.get("deduplicated") is True and st.get("current_version") == 2,
          f"code={code} {st}")

    # 并发同内容重试（如客户端超时后多路重发）也只生成一版
    kc = key("c2-concurrent")
    sender_create(ENV, kc, "success")
    _, n = sender_create(ENV, kc, "success")
    sender_send(n["id"])
    results = []

    def retry():
        results.append(receiver_correct(ENV, kc, "failed", "同一更正并发重试", 1))

    threads = [threading.Thread(target=retry) for _ in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    _, stc = receiver_get(kc)
    check("C2 并发同内容更正只生成一版",
          stc["current_version"] == 2 and len(stc["versions"]) == 2
          and all(r[0] in (200, 201) for r in results),
          f"v={stc['current_version']} versions={len(stc['versions'])} codes={[r[0] for r in results]}")

    # 丢响应场景：第一次提交已生效但调用方超时/丢响应，再重试
    code, _ = receiver_correct(ENV, k, "rolled_back", "复核后发现应回滚", 2, simulate="lose_response")
    check("C2 丢响应时更正实际已提交（返回 500）", code == 500, f"code={code}")
    code, st = receiver_correct(ENV, k, "rolled_back", "复核后发现应回滚", 2)
    check("C2 超时重试只生成一版",
          code == 200 and st.get("deduplicated") is True and st.get("current_version") == 3,
          f"code={code} {st}")
    check("C2 版本总数为 3（原回执 + 两次更正）", len(st.get("versions") or []) == 3,
          f"{st.get('versions')}")
    sender_reconcile(nid)
    rows = sender_rows(k)
    check("C2 发送端核对后显示 v3 与最新结果",
          rows and rows[0]["status"] == "ACKED" and rows[0]["verified_version"] == 3
          and rows[0]["verified_result"] == "rolled_back", f"{rows}")


def c3_competing_and_failed_write(k):
    _, before = receiver_get(k)
    base = before["current_version"]

    results = []

    def worker(i):
        # 全部基于同一所见版本、不同新结果 → 只能一项生效
        results.append(receiver_correct(ENV, k, "success" if i % 2 == 0 else "failed",
                                        f"并发更正-{i}", base))

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    ok = [r for r in results if r[0] in (200, 201)]
    conflicts = [r for r in results if r[0] == 409]
    check("C3 并发不同更正仅一项生效",
          len(ok) == 1 and len(conflicts) == 7, f"{[r[0] for r in results]}")
    _, st = receiver_get(k)
    check("C3 版本只前进一版", st["current_version"] == base + 1, f"{st['current_version']}")
    check("C3 冲突方返回当前结论",
          all("current_version" in r[1] for r in conflicts), f"{conflicts[:1]}")

    _, before = receiver_get(k)
    base2 = before["current_version"]
    old_result = before["current_result"]
    code, _ = receiver_correct(ENV, k, "success", "模拟写入失败", base2, simulate="fail_write")
    check("C3 写入失败返回 5xx", code == 500, f"code={code}")
    _, after = receiver_get(k)
    check("C3 写入失败保持旧结论与版本",
          after["current_version"] == base2 and after["current_result"] == old_result,
          f"{after}")
    check("C3 失败更正未留下半个版本", len(after["versions"]) == len(before["versions"]))


def c4_old_content_resend_does_not_erase(k):
    _, st = receiver_get(k)
    v_before = st["current_version"]
    old = st["versions"][0]
    # 接收端：同键旧内容重发仍走幂等（不 409），且绝不改写当前结论
    code, dedup = req("POST", RECEIVER + "/api/receipts",
                      {"env": ENV, "release_no": k, "result": old["result"]})
    check("C4 接收端旧内容重发幂等去重", code == 200 and dedup.get("deduplicated") is True,
          f"code={code} {dedup}")
    check("C4 旧内容重发不抹去更正",
          dedup.get("current_version") == v_before
          and dedup.get("current_result") == st["current_result"], f"{dedup}")
    _, after = receiver_get(k)
    check("C4 接收端版本历史未被改写", len(after["versions"]) == len(st["versions"]))

    # 发送端：对已确认记录再次发送旧内容，不得把结论拉回待核或原始成功
    _, rows = req("GET", SENDER + "/api/notifications")
    row = next(r for r in rows["items"] if r["env"] == ENV and r["release_no"] == k)
    code, sent = sender_send(row["id"])
    check("C4 发送端旧内容重发不倒退已核实结论",
          code == 200 and sent.get("status") == "ACKED"
          and sent.get("verified_version") >= 2
          and sent.get("verified_result") == row["verified_result"]
          and sent.get("verified_result") != old["result"], f"code={code} {sent}")

    # 再核对后，发送端追上接收端最新版本
    code, n = sender_reconcile(row["id"])
    check("C4 核对后发送端显示接收端最新版本",
          n.get("verified_version") == v_before
          and n.get("verified_result") == st["current_result"], f"{n}")


def c5_sender_shows_latest(k, nid):
    code, n = sender_reconcile(nid)
    _, st = receiver_get(k)
    check("C5 发送端核对显示接收端最新结果与版本",
          code == 200 and n.get("verified_version") == st["current_version"]
          and n.get("latest_version") == st["current_version"]
          and n.get("latest_result") == st["current_result"], f"{n} vs {st}")


def _wait_receiver_has(k, tries=40):
    for _ in range(tries):
        code, _ = receiver_get(k)
        if code == 200:
            return True
        time.sleep(0.1)
    return False


def c6_late_old_response_and_timeout(k, nid):
    """已核实 vN 后：迟到的旧发送响应 / 超时都不得倒退结论。"""
    # ---- 6a 迟到的旧发送响应 ----
    k6 = key("c6-delay")
    _, n6 = sender_create(ENV, k6, "success")
    nid6 = n6["id"]
    bg = {}

    def late_send():
        bg["result"] = sender_send(nid6, simulate="delay")  # 接收端 2s 后才返回 v1

    t = threading.Thread(target=late_send)
    t.start()
    check("C6 延迟发送期间接收端已生成原回执 v1", _wait_receiver_has(k6))
    # 在旧响应到达之前，完成更正并核实到 v2
    code, st = receiver_correct(ENV, k6, "failed", "迟到的旧响应测试", 1)
    check("C6 更正为 v2", code == 201 and st.get("current_version") == 2, f"{code} {st}")
    code, n6r = sender_reconcile(nid6)
    check("C6 核实到 v2（failed）",
          n6r.get("status") == "ACKED" and n6r.get("verified_version") == 2
          and n6r.get("verified_result") == "failed", f"{n6r}")
    t.join()
    code, late = bg["result"]
    rows6 = sender_rows(k6)
    check("C6 迟到的旧 v1 响应被忽略且不倒退",
          code == 200 and late.get("status") == "ACKED"
          and late.get("verified_version") == 2, f"{late}")
    check("C6 迟到的旧 v1 响应后最终结论仍为 v2/failed",
          bool(rows6) and rows6[0]["status"] == "ACKED"
          and rows6[0]["verified_version"] == 2
          and rows6[0]["verified_result"] == "failed", f"{rows6}")

    # ---- 6b 已核实后发送超时 ----
    k6b = key("c6-timeout")
    _, n6b = sender_create(ENV, k6b, "success")
    nid6b = n6b["id"]
    bg2 = {}

    def slow_send():
        bg2["result"] = sender_send(nid6b, simulate="slow")  # 3s 后超时

    t2 = threading.Thread(target=slow_send)
    t2.start()
    check("C6 慢发送期间接收端已生成原回执 v1", _wait_receiver_has(k6b))
    code, st = receiver_correct(ENV, k6b, "rolled_back", "超时前已更正", 1)
    check("C6 超时场景更正为 v2", code == 201 and st.get("current_version") == 2, f"{code}")
    code, n6br = sender_reconcile(nid6b)
    check("C6 超时前核实到 v2",
          n6br.get("verified_version") == 2 and n6br.get("verified_result") == "rolled_back",
          f"{n6br}")
    t2.join()
    code, timed = bg2["result"]
    check("C6 超时不得把已核实结论倒退",
          code == 200 and timed.get("status") == "ACKED"
          and timed.get("verified_version") == 2
          and timed.get("verified_result") == "rolled_back", f"{timed}")

    # ---- 6c 原记录仍保持已核实 vN ----
    _, rows = req("GET", SENDER + "/api/notifications")
    row = next(r for r in rows["items"] if r["id"] == nid)
    _, st = receiver_get(k)
    check("C6 既有记录版本未被上述场景影响",
          row["verified_version"] == st["current_version"], f"{row} vs {st}")


def c7_receiver_down_keeps_last(k, nid):
    _, st = receiver_get(k)
    v_before = st["current_version"]
    result_before = st["current_result"]
    hook("RN_HOOK_STOP_RECEIVER", "docker compose stop receiver")
    time.sleep(1)
    code, r = sender_reconcile(nid)
    check("C7 接收端失联时核对仍显示已核实结果",
          code == 200 and r.get("status") == "ACKED"
          and r.get("verified_version") == v_before
          and r.get("verified_result") == result_before, f"{r}")
    check("C7 失联时保留提示但不虚报新结论",
          "接收端暂不可达" in (r.get("last_error") or ""), f"{r}")
    hook("RN_HOOK_START_RECEIVER", "docker compose start receiver")
    if not wait_up(RECEIVER):
        check("C7 接收端恢复", False)
        return
    code, r2 = sender_reconcile(nid)
    check("C7 恢复后仍为已核实结果",
          r2.get("status") == "ACKED" and r2.get("verified_version") == v_before, f"{r2}")


def c8_original_conflict_not_correction():
    k = key("c8")
    sender_create(ENV, k, "success")
    _, n = sender_create(ENV, k, "success")
    sender_send(n["id"])
    # 同键不同“原始内容”仍按投递规则 409，不允许借更正接口之外改写原回执
    code, _ = req("POST", RECEIVER + "/api/receipts",
                  {"env": ENV, "release_no": k, "result": "failed"})
    check("C8 同键不同原始内容仍 409", code == 409, f"code={code}")
    _, st = receiver_get(k)
    check("C8 409 后原回执与版本不变",
          st["current_version"] == 1 and st["current_result"] == "success", f"{st}")
    # 更正接口对不存在的回执应 404，而不是凭空新建
    code, _ = receiver_correct(ENV, key("c8-missing"), "failed", "x", 1)
    check("C8 对不存在回执的更正返回 404", code == 404, f"code={code}")
    check("C8 404 更正未创建记录", len(receiver_rows(key("c8-missing"))) == 0)


def main():
    lifecycle = "--lifecycle" in sys.argv or os.environ.get("RN_LIFECYCLE") == "1"
    print(f"发送端 {SENDER}  接收端 {RECEIVER}  lifecycle={lifecycle}", flush=True)
    if not wait_up(SENDER) or not wait_up(RECEIVER):
        print("服务未就绪，请先启动两端。")
        sys.exit(2)
    # 发送端启动约 2s 后会主动核对存量记录；等它结束，避免与慢回执/超时场景竞争。
    time.sleep(4)

    s1_basic()
    s2_retry_dedup()
    s3_conflict()
    s4_lost_response_resend()
    s5_lost_response_reconcile()
    s6_slow_response()
    s7_concurrent_same()
    s8_concurrent_diff()
    k_c1, nid_c1 = c1_append_version_keeps_original()
    c2_same_correction_retry(k_c1, nid_c1)
    c3_competing_and_failed_write(k_c1)
    c4_old_content_resend_does_not_erase(k_c1)
    c5_sender_shows_latest(k_c1, nid_c1)
    c6_late_old_response_and_timeout(k_c1, nid_c1)
    c8_original_conflict_not_correction()
    if lifecycle:
        nid_k9 = s9_receiver_down()
        s10_sender_restart_while_down(nid_k9)
        s11_auto_reconcile_after_restart()
        c7_receiver_down_keeps_last(k_c1, nid_c1)

    print(f"\n通过 {len(PASSED)} 项，失败 {len(FAILED)} 项")
    if FAILED:
        print("失败项：")
        for name in FAILED:
            print(f"  - {name}")
        sys.exit(1)


if __name__ == "__main__":
    main()
