# -*- coding: utf-8 -*-
"""
云端全市场逐笔补拉 (GitHub Actions 版)

数据源 (东财, 单请求返回当天全天逐笔):
  主: details/get  HTTP JSON
  备: details/sse  SSE 首包 full=1 (HTTP 路径被封时仍可用, 实测封禁只针对部分路径)

输出: out/ticks/YYYY-MM-DD/{code}.parquet
      schema 与本地 tick_store 完全一致:
      ts=int64(墙钟时间按UTC解释的毫秒, 与本地 UTC+8 机器落盘约定相同)
      price=int32(价格x1000) vol=int32(手) cnt=int32 dir=int8

防封策略:
  - 全局限速 0.25s/请求 + 随机抖动
  - HTTP 路径连续失败 5 次 → 自动切换 SSE-only 模式
  - 连续 30 次网络失败 → 熔断中止本轮
  - 多轮重试 (轮间等待 40 分钟), 已落盘股票自动跳过 (断点续拉)

用法:
  python fetch_ticks.py --date 2026-12-15 --out out [--limit 20] [--workers 4]
"""
import argparse
import json
import os
import random
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone

import pyarrow as pa
import pyarrow.parquet as pq
import requests

HOST = "http://30.push2.eastmoney.com"
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36")
JSON_HEADERS = {"User-Agent": UA, "Referer": HOST + "/", "Accept": "application/json"}
SSE_HEADERS = {"Accept": "text/event-stream", "Origin": HOST, "Referer": HOST + "/",
               "User-Agent": UA, "Accept-Encoding": "identity"}

PACE_S = 0.25          # 全局限速: 相邻请求最小间隔
PACE_JITTER = 0.10     # 随机抖动上限
WORKERS = 4            # 并发线程 (云端保守值)
FAIL_STREAK_LIMIT = 30     # 连续网络失败熔断阈值
HTTP_BAN_SWITCH = 5        # HTTP 连续失败 N 次 → 切 SSE-only
MAX_ROUNDS = 3             # 最大重试轮数
ROUND_WAIT_S = 40 * 60     # 轮间等待 (封禁通常 ~40 分钟解除)

_pace_lock = threading.Lock()
_last_req_ts = [0.0]
_abort = threading.Event()
_http_fail_streak = [0]
_sse_only = [False]


def secid_of(code):
    """沪=1.代码, 深=0.代码"""
    if code.startswith("6"):
        return "1." + code
    if code.startswith(("0", "3")):
        return "0." + code
    return None


def is_virtual_call_quote(t, market):
    """集合竞价虚拟报价 (非真实成交): 09:15-09:25 沪深; 14:57-15:00 仅深市"""
    if "09:15:00" <= t < "09:25:00":
        return True
    if market == "0" and "14:57:00" <= t < "15:00:00":
        return True
    return False


def parse_fill(item):
    """'HH:MM:SS,price,vol,tradeCount,direction' -> dict 或 None"""
    try:
        p = item.split(",")
        if len(p) < 3:
            return None
        return {"t": p[0], "p": float(p[1]), "v": int(float(p[2])),
                "c": int(float(p[3])) if len(p) >= 4 else 0,
                "d": int(p[4]) if len(p) >= 5 else 0}
    except (ValueError, IndexError):
        return None


def _filter_fills(details, market):
    fills = []
    for x in details:
        f = parse_fill(x)
        if f is None:
            continue
        if f["d"] == 4:
            continue
        if is_virtual_call_quote(f["t"], market):
            continue
        fills.append(f)
    return fills


def _pace():
    """全局限速: 相邻请求至少间隔 PACE_S + 随机抖动"""
    with _pace_lock:
        wait = PACE_S + random.uniform(0, PACE_JITTER) - (time.time() - _last_req_ts[0])
        if wait > 0:
            time.sleep(wait)
        _last_req_ts[0] = time.time()


def _query_url(path):
    return (f"{HOST}{path}"
            "?fields1=f1,f2,f3,f4&fields2=f51,f52,f53,f54,f55"
            "&mpi=2000&ut=bd1d9ddb04089700cf9c27f6f7426281&fltt=2&pos=-0"
            "&secid={secid}&wbp2u=|0|0|0|web")


URL_HTTP = _query_url("/api/qt/stock/details/get")
URL_SSE = _query_url("/api/qt/stock/details/sse")


def fetch_via_http(code):
    """details/get 单请求取全天逐笔"""
    secid = secid_of(code)
    _pace()
    r = requests.get(URL_HTTP.format(secid=secid), headers=JSON_HEADERS, timeout=15)
    j = r.json()
    details = (j.get("data") or {}).get("details") or []
    return _filter_fills(details, secid.split(".")[0])


def fetch_via_sse(code, deadline_s=25):
    """details/sse 连接后取首个 full=1 快照包 (= 全天逐笔), 随即断开"""
    secid = secid_of(code)
    _pace()
    t0 = time.monotonic()
    r = requests.get(URL_SSE.format(secid=secid), headers=SSE_HEADERS,
                     stream=True, timeout=(10, 20))
    try:
        if r.status_code != 200:
            raise RuntimeError(f"SSE HTTP {r.status_code}")
        for raw in r.iter_lines(decode_unicode=True):
            if time.monotonic() - t0 > deadline_s:
                raise RuntimeError("SSE deadline exceeded")
            if raw is None:
                continue
            line = raw.rstrip("\r")
            if not line.startswith("data:"):
                continue
            cand = line[5:].strip()
            if not cand or cand == "null":
                continue  # keepalive
            obj = json.loads(cand)
            if obj.get("full") == 1:
                details = (obj.get("data") or {}).get("details") or []
                return _filter_fills(details, secid.split(".")[0])
            # 非全量包 (异常场景): 继续读下一包
        raise RuntimeError("SSE no full=1 event")
    finally:
        try:
            r.close()
        except Exception:
            pass


SCHEMA = pa.schema([
    ("ts", pa.int64()), ("price", pa.int32()), ("vol", pa.int32()),
    ("cnt", pa.int32()), ("dir", pa.int8()),
])


def build_ts(date_str, t_str):
    """与本地 tick_store 落盘约定一致: 墙钟时间按 UTC 解释的毫秒时间戳。
    本地 (UTC+8 机器): naive.timestamp()*1000 + 8h ≡ 墙钟按 UTC;
    云端 runner (UTC): strptime + tzinfo=utc → 相同结果, 不依赖机器时区。"""
    dt = datetime.strptime(f"{date_str} {t_str}", "%Y-%m-%d %H:%M:%S")
    return int(dt.replace(tzinfo=timezone.utc).timestamp() * 1000)


def write_stock_parquet(out_dir, code, fills, date_str):
    """单股票原子写 parquet, 返回行数"""
    os.makedirs(out_dir, exist_ok=True)
    seen = set()
    rows = []
    for f in fills:
        key = (f["t"], f["p"], f["v"], f.get("c", 0), f.get("d", 0))
        if key in seen:
            continue
        seen.add(key)
        rows.append(f)
    rows.sort(key=lambda x: x["t"])
    if not rows:
        return 0
    table = pa.Table.from_arrays([
        pa.array([build_ts(date_str, r["t"]) for r in rows], type=pa.int64()),
        pa.array([int(round(r["p"] * 1000)) for r in rows], type=pa.int32()),
        pa.array([int(r["v"]) for r in rows], type=pa.int32()),
        pa.array([int(r.get("c", 0)) for r in rows], type=pa.int32()),
        pa.array([int(r.get("d", 0)) for r in rows], type=pa.int8()),
    ], schema=SCHEMA)
    out_path = os.path.join(out_dir, f"{code}.parquet")
    tmp_path = out_path + ".tmp"
    pq.write_table(table, tmp_path, compression="snappy", row_group_size=65536)
    os.replace(tmp_path, out_path)
    return len(rows)


def fetch_one(code, out_dir, date_str):
    """单股票: HTTP 主 → SSE 备 → 落盘。返回 ('ok'|'empty', rows)"""
    last_err = None
    for attempt in range(3):
        if _abort.is_set():
            raise RuntimeError("aborted (circuit breaker)")
        if attempt:
            time.sleep((0, 2, 5)[attempt])
        try:
            fills = None
            if not _sse_only[0]:
                try:
                    fills = fetch_via_http(code)
                    with _pace_lock:
                        _http_fail_streak[0] = 0
                except Exception as e:
                    last_err = e
                    with _pace_lock:
                        _http_fail_streak[0] += 1
                        if _http_fail_streak[0] >= HTTP_BAN_SWITCH:
                            _sse_only[0] = True
                            print("[CLOUD-FETCH] HTTP 连续失败 → 切换 SSE-only 模式", flush=True)
            if fills is None:
                fills = fetch_via_sse(code)
                with _pace_lock:
                    _http_fail_streak[0] = 0
            if not fills:
                return ("empty", 0)   # 接口正常但无成交 (停牌), 不算故障
            return ("ok", write_stock_parquet(out_dir, code, fills, date_str))
        except Exception as e:
            last_err = e
    raise last_err


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", required=True, help="YYYY-MM-DD (北京时间)")
    ap.add_argument("--out", default="out")
    ap.add_argument("--list", default="stock_list.json")
    ap.add_argument("--limit", type=int, default=None)
    ap.add_argument("--workers", type=int, default=WORKERS)
    ap.add_argument("--max-minutes", type=int, default=150,
                    help="全局时间上限: 到点停止抓取, 已拉部分照常上传 (防节点故障空转数小时)")
    args = ap.parse_args()
    datetime.strptime(args.date, "%Y-%m-%d")  # 校验
    t_start = time.time()

    with open(args.list, encoding="utf-8") as f:
        d = json.load(f)
    codes_all = sorted(set(str(c).strip() for c in d.get("codes", [])
                           if str(c).strip().isdigit() and len(str(c).strip()) == 6
                           and str(c).strip().startswith(("6", "0", "3"))))
    if args.limit:
        codes_all = codes_all[:args.limit]
    out_dir = os.path.join(args.out, "ticks", args.date)
    os.makedirs(out_dir, exist_ok=True)
    print(f"[CLOUD-FETCH] {args.date}: {len(codes_all)} 只 × {args.workers} 线程 → {out_dir}",
          flush=True)

    grand = {"ok": 0, "rows": 0, "empty": 0}
    aborted = False
    deadline_reached = False
    for rnd in range(1, MAX_ROUNDS + 1):
        todo = [c for c in codes_all
                if not os.path.exists(os.path.join(out_dir, c + ".parquet"))]
        if not todo:
            break
        print(f"[CLOUD-FETCH] round {rnd}: 待拉 {len(todo)} "
              f"(已落盘跳过 {len(codes_all) - len(todo)})", flush=True)
        netfail, fail_streak = [], 0
        _abort.clear()
        with ThreadPoolExecutor(max_workers=args.workers) as ex:
            futs = {ex.submit(fetch_one, c, out_dir, args.date): c for c in todo}
            done = 0
            for fut in as_completed(futs):
                if time.time() - t_start > args.max_minutes * 60:
                    deadline_reached = True
                    _abort.set()
                    print(f"[CLOUD-FETCH] 达到 {args.max_minutes} 分钟上限 → 停止, "
                          f"已拉部分照常上传", flush=True)
                    break
                code = futs[fut]
                done += 1
                try:
                    st, n = fut.result()
                    if st == "ok":
                        grand["ok"] += 1
                        grand["rows"] += n
                        fail_streak = 0
                    else:
                        grand["empty"] += 1
                        fail_streak = 0
                except Exception as e:
                    if "aborted" in str(e):
                        continue
                    netfail.append(code)
                    fail_streak += 1
                    if len(netfail) <= 5:
                        print(f"[CLOUD-FETCH] ERR {code}: {e}", flush=True)
                    if fail_streak >= FAIL_STREAK_LIMIT:
                        aborted = True
                        _abort.set()
                        print(f"[CLOUD-FETCH] 连续 {fail_streak} 次失败 → 熔断中止本轮",
                              flush=True)
                        break
                if done % 500 == 0:
                    print(f"[CLOUD-FETCH] progress {done}/{len(todo)} "
                          f"ok={grand['ok']} rows={grand['rows']:,}", flush=True)
        if deadline_reached:
            break
        if not netfail and not aborted:
            break
        if rnd < MAX_ROUNDS:
            print(f"[CLOUD-FETCH] netfail={len(netfail)} aborted={aborted}, "
                  f"等待 {ROUND_WAIT_S // 60} 分钟后续拉失败部分", flush=True)
            time.sleep(ROUND_WAIT_S)

    total_files = len([f for f in os.listdir(out_dir) if f.endswith(".parquet")])
    print(f"[CLOUD-FETCH] SUMMARY date={args.date} ok={grand['ok']} rows={grand['rows']:,} "
          f"empty={grand['empty']} netfail_last_round={len(netfail)} aborted={aborted} "
          f"deadline={deadline_reached} files={total_files}", flush=True)
    # 摘要文件: workflow 据此在 Release 标题/备注标注 PARTIAL (成功率过低时)
    with open(os.path.join(args.out, "summary.json"), "w", encoding="utf-8") as f:
        json.dump({"date": args.date, "ok": grand["ok"], "rows": grand["rows"],
                   "empty": grand["empty"], "netfail": len(netfail),
                   "aborted": aborted, "deadline": deadline_reached,
                   "files": total_files,
                   "elapsed_min": round((time.time() - t_start) / 60, 1)}, f,
                  ensure_ascii=False)
    if grand["ok"] == 0:
        print("[CLOUD-FETCH] 无任何成功数据, 退出码 1", flush=True)
        sys.exit(1)


if __name__ == "__main__":
    main()