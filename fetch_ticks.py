# -*- coding: utf-8 -*-
"""
云端全市场逐笔补拉 (GitHub Actions 版)

数据源:
  --source em    (默认, 东财 details, Azure 易被封)
  --source tdx   (通达信 mootdx, TCP 协议, 不封 IP, 推荐给 GitHub Actions)

输出: out/ticks/YYYY-MM-DD/{code}.parquet
      schema: ts/price/vol/cnt/dir

防封策略:
  - em: 多 host + 多 UA + 1.5-3s 安全限速
  - tdx: 通达信不封 IP, 单线程 0.1s 足够

用法:
  python fetch_ticks.py --date 2026-12-20 --out out --source tdx
  python fetch_ticks.py --date 2026-12-20 --out out --source em  --safe-mode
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
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# ====== TDX 公开服务器 (TCP 协议, 不封 IP) ======
TDX_SERVERS = [
    ("119.147.212.81", 7709),    # 通达信主服务器
    ("112.74.214.43", 7709),     # 备用
    ("221.231.141.60", 7709),    # 备用
]
TDX_PAGE_SIZE = 2000             # TDX 协议硬限制每页 2000 条
_tdx_client = [None]             # lazily created

# ====== 东财多 host 轮换 ======
# 所有 push2 子域在本地均可达, Azure runner 可能封个别节点但不会全封
HOSTS = [
    "http://push2.eastmoney.com",
    "http://10.push2.eastmoney.com",
    "http://11.push2.eastmoney.com",
    "http://20.push2.eastmoney.com",
    "http://21.push2.eastmoney.com",
    "http://30.push2.eastmoney.com",
    "http://31.push2.eastmoney.com",
]

# ====== 多 UA 轮换 (真实浏览器指纹) ======
UAS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36 Edg/120.0.0.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 "
    "(KHTML, like Gecko) Version/17.3 Safari/605.1.15",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:125.0) Gecko/20100101 Firefox/125.0",
    "Mozilla/5.0 (iPhone; CPU iPhone OS 17_4 like Mac OS X) AppleWebKit/605.1.15 "
    "(KHTML, like Gecko) Version/17.4 Mobile/15E148 Safari/604.1",
]

# ====== 全局参数 ======
PACE_S = 0.5           # 全局限速: 相邻请求最小间隔 (更保守)
PACE_JITTER = 0.25     # 随机抖动上限
WORKERS = 2            # 默认并发 (云端降为 2, 单线程更像真人)
FAIL_STREAK_LIMIT = 50     # 连续网络失败熔断阈值 (调高, 防单一 host 被封误判)
MAX_ROUNDS = 3             # 最大重试轮数
ROUND_WAIT_S = 40 * 60     # 轮间等待 (封禁通常 ~40 分钟解除)

_pace_lock = threading.Lock()
_last_req_ts = [0.0]
_abort = threading.Event()
_host_lock = threading.Lock()
_bad_hosts = set()         # 连续失败 ≥3 次才标记 BAD
_host_fail_count = {}      # host → 连续失败计数
_sse_only = [False]        # 所有 host 都 BAD 才设 True


def _pick_host():
    """随机选一个未被标记为 BAD 的 host"""
    with _host_lock:
        good = [h for h in HOSTS if h not in _bad_hosts]
        if good:
            return random.choice(good)
        # 全坏了, 强制清理后挑一个 (封禁可能已解除)
        _bad_hosts.clear()
        _host_fail_count.clear()
        return random.choice(HOSTS)


def _record_host_result(host, success):
    """host 成功时清零计数 + 清 BAD, 失败时累计; 连续 ≥3 次失败才标记 BAD"""
    with _host_lock:
        if success:
            _host_fail_count[host] = 0
            if host in _bad_hosts:
                _bad_hosts.discard(host)
            return
        cnt = _host_fail_count.get(host, 0) + 1
        _host_fail_count[host] = cnt
        if cnt >= 3 and host not in _bad_hosts:
            _bad_hosts.add(host)
            print(f"[CLOUD-FETCH] host {host} 连续失败 {cnt} 次 → 标记 BAD "
                  f"(BAD 数 {len(_bad_hosts)}/{len(HOSTS)})", flush=True)
            if len(_bad_hosts) >= len(HOSTS):
                _sse_only[0] = True
                print(f"[CLOUD-FETCH] 所有 {len(HOSTS)} 个 HTTP host 都被封 → 切换 SSE-only", flush=True)


def _pick_ua():
    return random.choice(UAS)


# ============================================================
# TDX 数据源 (mootdx, TCP 协议, 不封 IP)
# ============================================================
def _get_tdx_client():
    """懒加载 mootdx, 首个调用连接 TDX 服务器"""
    if _tdx_client[0] is not None:
        return _tdx_client[0]
    from mootdx.quotes import Quotes
    # 随机选一个 TDX 服务器; 连不上自动切换下一个
    random.shuffle(TDX_SERVERS)
    last_err = None
    for ip, port in TDX_SERVERS:
        try:
            c = Quotes.factory(market='std', ip=ip, port=port)
            # 探活: 拉 1 条测试
            _ = c.transactions(symbol='600519', date='20261218', start=0, offset=1)
            print(f"[CLOUD-FETCH] TDX 已连接 {ip}:{port}", flush=True)
            _tdx_client[0] = c
            return c
        except Exception as e:
            last_err = e
            print(f"[CLOUD-FETCH] TDX {ip}:{port} 连接失败, 换下一个...", flush=True)
    raise RuntimeError(f"TDX 所有服务器都连不上: {last_err}")


def _tdx_to_fills(df, market, date_str):
    """TDX DataFrame → 东财统一格式 fills list"""
    if df is None or len(df) == 0:
        return []
    fills = []
    for _, row in df.iterrows():
        # TDX buyorsell: 0=主买, 1=主卖, 2=中性, 8=集合竞价, 5=盘后定价
        # 东财 dir: 1=买, 2=卖, 4=撤单, 0=无
        bs = int(row['buyorsell'])
        if bs == 8:          # 集合竞价, 跳过
            continue
        if bs == 0:    # 主买
            direction = 1
        elif bs == 1:  # 主卖
            direction = 2
        else:          # 中性/盘后, 映射 0
            direction = 0
        time_str = str(row['time'])
        if len(time_str) == 5:    # HH:MM, 补 00 秒
            time_str = time_str + ":00"
        fills.append({
            "t": time_str,
            "p": float(row['price']),
            "v": int(row['vol']),
            "c": 0,              # TDX 无 cnt (tradeCount)
            "d": direction,
        })
    # 过滤虚拟竞价 + 排序
    fills = [f for f in fills if not is_virtual_call_quote(f["t"], market)]
    fills.sort(key=lambda x: x["t"])
    return fills


def fetch_via_tdx(code, date_str):
    """mootdx 分页拉全天分笔 → fills list. 返回 [] 表示停牌"""
    secid = secid_of(code)
    market = secid.split(".")[0] if secid else "1"
    tdx_date = date_str.replace("-", "")   # YYYY-MM-DD → YYYYMMDD
    client = _get_tdx_client()

    all_fills = []
    start = 0
    while True:
        if _abort.is_set():
            raise RuntimeError("aborted (circuit breaker)")
        _pace()
        try:
            df = client.transactions(symbol=code, date=tdx_date, start=start, offset=TDX_PAGE_SIZE)
        except Exception as e:
            # TDX 服务器可能临时断, 重连一次
            print(f"[CLOUD-FETCH] TDX {code} start={start} 失败: {e}, 重连...", flush=True)
            _tdx_client[0] = None
            client = _get_tdx_client()
            continue
        rows = len(df) if df is not None else 0
        if rows == 0:
            break
        all_fills.extend(_tdx_to_fills(df, market, date_str))
        if rows < TDX_PAGE_SIZE:
            break
        start += TDX_PAGE_SIZE
        if start > 100000:   # 保护: 单日不超 10 万条 (极端活跃股上限)
            break
    return all_fills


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


def _query_url(host, path, secid):
    """拼 URL, host/secid 参数化"""
    return (f"{host}{path}"
            "?fields1=f1,f2,f3,f4&fields2=f51,f52,f53,f54,f55"
            "&mpi=2000&ut=bd1d9ddb04089700cf9c27f6f7426281&fltt=2&pos=-0"
            f"&secid={secid}&wbp2u=|0|0|0|web")


def fetch_via_http(code):
    """details/get 多 host 轮换: 每次新连接(禁 keep-alive) + 连接失败重试"""
    secid = secid_of(code)
    last_err = None
    tried_hosts = []
    # 每次调用新建 session, 禁 keep-alive, 连 1 次重试 2 次 (对付东财随机断连接)
    session = requests.Session()
    adapter = HTTPAdapter(pool_connections=1, pool_maxsize=1,
                          pool_block=False, max_retries=Retry(total=2, backoff_factor=0.5))
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    for _ in range(len(HOSTS)):
        if _abort.is_set():
            raise RuntimeError("aborted (circuit breaker)")
        host = _pick_host()
        if host in tried_hosts:
            continue
        tried_hosts.append(host)
        ua = _pick_ua()
        _pace()
        try:
            url = _query_url(host, "/api/qt/stock/details/get", secid)
            headers = {"User-Agent": ua, "Referer": host + "/", "Accept": "application/json",
                       "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
                       "Connection": "close"}   # 关键: 禁 keep-alive, 每次新连接
            r = session.get(url, headers=headers, timeout=15)
            if r.status_code != 200:
                raise RuntimeError(f"HTTP {r.status_code}")
            j = r.json()
            details = (j.get("data") or {}).get("details") or []
            _record_host_result(host, success=True)
            return _filter_fills(details, secid.split(".")[0])
        except Exception as e:
            last_err = e
            _record_host_result(host, success=False)
            time.sleep(random.uniform(0.3, 1.0))
    raise last_err


def fetch_via_sse(code, deadline_s=30):
    """details/sse 多 host 轮换"""
    secid = secid_of(code)
    last_err = None
    for _ in range(3):   # SSE 重试 3 次即可 (慢)
        if _abort.is_set():
            raise RuntimeError("aborted (circuit breaker)")
        host = _pick_host()
        ua = _pick_ua()
        _pace()
        t0 = time.monotonic()
        url = _query_url(host, "/api/qt/stock/details/sse", secid)
        headers = {"Accept": "text/event-stream", "Origin": host, "Referer": host + "/",
                   "User-Agent": ua, "Accept-Encoding": "identity"}
        try:
            r = requests.get(url, headers=headers, stream=True, timeout=(10, 25))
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
                        continue
                    obj = json.loads(cand)
                    if obj.get("full") == 1:
                        details = (obj.get("data") or {}).get("details") or []
                        return _filter_fills(details, secid.split(".")[0])
                raise RuntimeError("SSE no full=1 event")
            finally:
                try:
                    r.close()
                except Exception:
                    pass
        except Exception as e:
            last_err = e
            time.sleep(random.uniform(0.5, 2.0))
    raise last_err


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


def _pace():
    """全局限速: 相邻请求至少间隔 PACE_S + 随机抖动"""
    with _pace_lock:
        wait = PACE_S + random.uniform(0, PACE_JITTER) - (time.time() - _last_req_ts[0])
        if wait > 0:
            time.sleep(wait)
        _last_req_ts[0] = time.time()


def fetch_one(code, out_dir, date_str, source="em"):
    """单股票: 按 source 走 em 或 tdx → 落盘。返回 ('ok'|'empty', rows)"""
    if source == "tdx":
        try:
            fills = fetch_via_tdx(code, date_str)
            if fills:
                return ("ok", write_stock_parquet(out_dir, code, fills, date_str))
            return ("empty", 0)
        except Exception as e:
            raise RuntimeError(f"TDX {code} fetch failed: {e}") from e

    # === 东财: HTTP 多 host 轮换 → SSE 多 host 备 → 落盘 ===
    try:
        if not _sse_only[0]:
            fills = fetch_via_http(code)
            if fills:
                return ("ok", write_stock_parquet(out_dir, code, fills, date_str))
            return ("empty", 0)
    except Exception:
        pass  # HTTP 全 host 都挂了, 继续 SSE
    # SSE 也自己做了 host 轮换
    fills = fetch_via_sse(code)
    if not fills:
        return ("empty", 0)
    return ("ok", write_stock_parquet(out_dir, code, fills, date_str))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", required=True, help="YYYY-MM-DD (北京时间)")
    ap.add_argument("--out", default="out")
    ap.add_argument("--list", default="stock_list.json")
    ap.add_argument("--limit", type=int, default=None)
    ap.add_argument("--workers", type=int, default=WORKERS)
    ap.add_argument("--max-minutes", type=int, default=150,
                    help="全局时间上限: 到点停止抓取, 已拉部分照常上传 (防节点故障空转数小时)")
    ap.add_argument("--safe-mode", action="store_true",
                    help="极保守模式 (东财本地补拉用): 单线程 + 2s/请求 + 每 500 只休息 2min")
    ap.add_argument("--source", default="em", choices=["em", "tdx"],
                    help="数据源: em=东财 details (默认, Azure 易封), tdx=通达信 mootdx (不封 IP, 推荐给 GitHub Actions)")
    args = ap.parse_args()

    # ====== 数据源适配 ======
    if args.source == "tdx":
        # TDX: 单线程 + 0.1s 足够 (TCP 协议不封 IP), 失败重试多轮
        args.workers = 1
        globals()["PACE_S"] = 0.1
        globals()["PACE_JITTER"] = 0.05
        globals()["MAX_ROUNDS"] = 5
        print(f"[CLOUD-FETCH] 数据源=通达信 TDX (TCP, 不封 IP), workers=1, pace=0.1s", flush=True)
    elif args.safe_mode:
        args.workers = 1
        globals()["PACE_S"] = 2.0       # 网上经验: 东财安全 1.5-3s/请求, 取中间
        globals()["PACE_JITTER"] = 0.5
        globals()["MAX_ROUNDS"] = 5      # 多几轮补拉
        print("[SAFE-MODE] 极保守模式启用: workers=1, pace=2.0s, 每 500 只休息 2min", flush=True)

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
            futs = {ex.submit(fetch_one, c, out_dir, args.date, args.source): c for c in todo}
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
                    if args.safe_mode:
                        print(f"[SAFE-MODE] 已完成 {done} 只, 休息 2 分钟让东财限流冷却...", flush=True)
                        time.sleep(120)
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
        json.dump({"date": args.date, "source": args.source, "ok": grand["ok"],
                   "rows": grand["rows"], "empty": grand["empty"],
                   "netfail": len(netfail), "aborted": aborted,
                   "deadline": deadline_reached, "files": total_files,
                   "elapsed_min": round((time.time() - t_start) / 60, 1)}, f,
                  ensure_ascii=False)
    if grand["ok"] == 0:
        print("[CLOUD-FETCH] 无任何成功数据, 退出码 1", flush=True)
        sys.exit(1)


if __name__ == "__main__":
    main()