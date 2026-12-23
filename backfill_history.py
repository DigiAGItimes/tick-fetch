# -*- coding: utf-8 -*-
"""TDX 历史分笔回补 (GitHub Actions 版): 按月分段, 断点续传, 自动链式触发

状态全部存 GitHub Release (无外部状态文件):
  hist-YYYY-MM          月度 Release
    hist-YYYY-MM-DD.tar.gz   每日分笔 (断点续传依据: 有此 asset = 该日已完成)
    hist-YYYY-MM.tar.gz      按月打包成品 (全部日完成后再打, 打完删每日 asset)

流程: 逐月 → 探测交易日 → 跳过已完成日 → 多线程抓取 → 逐日上传 asset
      → 月内全部完成 → 下载补齐缺失日 → 打月包上传 → 删每日 asset
时间上限内做不完 => 链式触发下一棒 (workflow_dispatch, hop+1, 防无限循环)

用法: python backfill_history.py --start-month 2008-01 --end-month 2023-12
"""
import argparse
import os
import shutil
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, date, timedelta

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import fetch_ticks as ft  # 复用 _tdx_to_fills / secid_of / TDX_PAGE_SIZE (纯函数)

OUT = "out"
TICKS = os.path.join(OUT, "ticks")
PROBE_CODES = ("000001", "600519", "600036", "000002")   # 任一有数据 = 交易日
HOP_CAP = 500

_tls = threading.local()
T0 = time.time()
DEADLINE_MIN = 285          # 内部截止 (workflow timeout 350, 留打包/上传/链式时间)
_args = None


def log(msg):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def gh(*args, **kw):
    return subprocess.run(["gh"] + list(args), capture_output=True, text=True, **kw)


def get_client():
    """每线程独立 mootdx client (socket 非线程安全)"""
    if getattr(_tls, "client", None) is None:
        from mootdx.quotes import Quotes
        _tls.client = Quotes.factory(market='std')
    return _tls.client


def reset_client():
    _tls.client = None


def is_trading_day(dstr):
    client = get_client()
    for code in PROBE_CODES:
        try:
            df = client.transactions(symbol=code, date=dstr, start=0, offset=1)
            if df is not None and len(df) > 0:
                return True
        except Exception:
            reset_client()
            client = get_client()
    return False


def fetch_day(code_list, dstr_dash):
    """抓一个交易日全市场 → out/ticks/DATE/*.parquet. 返回 (ok, empty, fail)"""
    dstr = dstr_dash.replace("-", "")
    day_dir = os.path.join(TICKS, dstr_dash)
    os.makedirs(day_dir, exist_ok=True)
    todo = [c for c in code_list
            if not os.path.exists(os.path.join(day_dir, f"{c}.parquet"))]
    ok = empty = fail = 0
    if not todo:
        return (0, 0, 0)

    def one(code):
        secid = ft.secid_of(code)
        if not secid:
            return 0
        market = secid.split(".")[0]
        fills, start = [], 0
        for attempt in range(2):
            try:
                client = get_client()
                while True:
                    df = client.transactions(symbol=code, date=dstr,
                                             start=start, offset=ft.TDX_PAGE_SIZE)
                    rows = len(df) if df is not None else 0
                    if rows == 0:
                        break
                    fills.extend(ft._tdx_to_fills(df, market, dstr_dash))
                    if rows < ft.TDX_PAGE_SIZE or start > 100000:
                        break
                    start += ft.TDX_PAGE_SIZE
                break
            except Exception:
                if attempt == 0:
                    reset_client()
                    continue
                raise
        if not fills:
            return 0
        import pyarrow as pa
        import pyarrow.parquet as pq
        # 与 fetch_ticks.write_stock_parquet 同 schema: ts/price/vol/cnt/dir
        tbl = pa.table({
            "ts": pa.array([f["t"] for f in fills], pa.string()),
            "price": pa.array([f["p"] for f in fills], pa.float64()),
            "vol": pa.array([f["v"] for f in fills], pa.int64()),
            "cnt": pa.array([f["c"] for f in fills], pa.int64()),
            "dir": pa.array([f["d"] for f in fills], pa.int8()),
        })
        tmp = os.path.join(day_dir, f"{code}.parquet.tmp")
        pq.write_table(tbl, tmp)
        os.replace(tmp, os.path.join(day_dir, f"{code}.parquet"))
        return len(fills)

    with ThreadPoolExecutor(max_workers=_args.workers) as ex:
        futs = {ex.submit(one, c): c for c in todo}
        done_n = 0
        for fut in as_completed(futs):
            done_n += 1
            try:
                n = fut.result()
                if n > 0:
                    ok += 1
                else:
                    empty += 1
            except Exception as e:
                fail += 1
                if fail <= 3:
                    log(f"  ERR {futs[fut]} {dstr_dash}: {e}")
            if done_n % 1000 == 0:
                log(f"  {dstr_dash} 进度 {done_n}/{len(todo)} ok={ok} empty={empty} fail={fail}")
    return (ok, empty, fail)


def month_days(ym):
    """该月所有工作日 (节假日由 is_trading_day 过滤)"""
    y, m = int(ym[:4]), int(ym[5:7])
    d = date(y, m, 1)
    days = []
    while d.month == m:
        if d.weekday() < 5:
            days.append(d.strftime("%Y-%m-%d"))
        d += timedelta(days=1)
    return days


def release_assets(tag):
    """返回 {asset_name: size}; release 不存在返回 None"""
    r = gh("release", "view", tag, "--json", "assets")
    if r.returncode != 0:
        return None
    import json
    try:
        assets = json.loads(r.stdout).get("assets") or []
    except Exception:
        assets = []
    return {a["name"]: a for a in assets}


def ensure_release(tag, title):
    if release_assets(tag) is None:
        r = gh("release", "create", tag, "--title", title, "--notes", "历史分笔回补 (TDX)")
        if r.returncode != 0:
            log(f"  release create 失败: {r.stderr.strip()[:200]}")


def upload_day(tag, ym, dstr_dash):
    """打包单日并上传 asset; 返回 True=成功"""
    tar_name = f"hist-{dstr_dash}.tar.gz"
    tar_path = f"out/{tar_name}"
    r = subprocess.run(["tar", "-czf", tar_path, "-C", TICKS, dstr_dash])
    if r.returncode != 0:
        log(f"  tar 失败 {dstr_dash}")
        return False
    r = gh("release", "upload", tag, tar_path, "--clobber")
    if r.returncode != 0 and "not found" in (r.stderr or "").lower():
        ensure_release(tag, f"历史分笔 {ym} (TDX)")   # 防御: Release 缺失自动补建
        r = gh("release", "upload", tag, tar_path, "--clobber")
    os.remove(tar_path)
    # 删除已上传日的 parquet 目录 (runner 磁盘保护)
    shutil.rmtree(os.path.join(TICKS, dstr_dash), ignore_errors=True)
    if r.returncode != 0:
        log(f"  upload 失败 {dstr_dash}: {r.stderr.strip()[:200]}")
        return False
    return True


def build_month_bundle(tag, ym, trading_days, have_assets):
    """月内全部日完成后: 从 release 下载全部日 tar → 解压 → 打月包上传

    无状态设计: 每日 parquet 上传后已从本地删除, 所以必须从 release
    下载该月全部日 asset (而不是只下载'缺的'), 否则解压出来是空目录。
    """
    dl_dir = os.path.join(OUT, "bundle_dl")
    shutil.rmtree(dl_dir, ignore_errors=True)
    os.makedirs(dl_dir, exist_ok=True)
    r = gh("release", "download", tag, "-p", f"hist-{ym}-*.tar.gz", "-D", dl_dir)
    if r.returncode != 0:
        log(f"  月包日 tar 下载失败: {r.stderr.strip()[:200]}")
        return False
    n_dl = len([f for f in os.listdir(dl_dir) if f.endswith(".tar.gz")])
    if n_dl < len(trading_days):
        log(f"  月包不齐: 日 tar 仅 {n_dl} 个, 期望 {len(trading_days)} 个")
        return False
    # 解压全部日到临时目录
    ext_dir = os.path.join(OUT, "bundle_ext")
    shutil.rmtree(ext_dir, ignore_errors=True)
    os.makedirs(ext_dir)
    for f in os.listdir(dl_dir):
        if f.endswith(".tar.gz"):
            subprocess.run(["tar", "-xzf", os.path.join(dl_dir, f), "-C", ext_dir], check=True)
            os.remove(os.path.join(dl_dir, f))
    day_dirs = sorted(n for n in os.listdir(ext_dir)
                      if os.path.isdir(os.path.join(ext_dir, n)))
    bundle = f"out/hist-{ym}.tar.gz"
    subprocess.run(["tar", "-czf", bundle, "-C", ext_dir] + day_dirs, check=True)
    size_mb = os.path.getsize(bundle) / 1e6
    r = gh("release", "upload", tag, bundle, "--clobber")
    os.remove(bundle)
    shutil.rmtree(ext_dir, ignore_errors=True)
    shutil.rmtree(dl_dir, ignore_errors=True)
    if r.returncode != 0:
        log(f"  月包上传失败: {r.stderr.strip()[:200]}")
        return False
    log(f"  月包完成: hist-{ym}.tar.gz ({size_mb:.0f}MB, {len(day_dirs)} 天)")
    return True


def delete_day_assets(tag, ym):
    """删除月内每日 asset (月包成品已上传)

    注意: gh release view --json assets 的 id 字段是 GraphQL RA_ 字符串,
    REST DELETE 需要数字 id (在 apiUrl 里), 用错会全部 404 静默失败。
    """
    import json
    r = gh("release", "view", tag, "--json", "assets")
    try:
        items = json.loads(r.stdout).get("assets") or []
    except Exception:
        items = []
    n_ok = n_fail = 0
    for a in items:
        name = a["name"]
        if name.startswith(f"hist-{ym}-") and name != f"hist-{ym}.tar.gz":
            url = a.get("apiUrl")
            if not url:
                n_fail += 1
                continue
            rr = gh("api", "--method", "DELETE", url)
            if rr.returncode == 0:
                n_ok += 1
            else:
                n_fail += 1
                log(f"  删除 asset 失败 {name}: {rr.stderr.strip()[:120]}")
    log(f"  月内清理日 asset: 成功 {n_ok}" + (f", 失败 {n_fail}" if n_fail else ""))


def next_month(ym):
    y, m = int(ym[:4]), int(ym[5:7])
    m += 1
    if m > 12:
        y, m = y + 1, 1
    return f"{y:04d}-{m:02d}"


def months_between(a, b):
    """[a, b] 闭区间月份列表"""
    out = []
    cur = a
    while cur <= b:
        out.append(cur)
        cur = next_month(cur)
    return out


def chain(start_month, end_month, hop):
    """链式触发下一棒 (workflow_dispatch 不受 GITHUB_TOKEN 递归限制)"""
    if hop >= HOP_CAP:
        log(f"链式跳数达上限 {HOP_CAP}, 停止 (需人工检查)")
        return
    r = gh("workflow", "run", "backfill-history.yml", "--ref", "main",
           "-f", f"start_month={start_month}", "-f", f"end_month={end_month}",
           "-f", f"hop={hop + 1}")
    if r.returncode != 0:
        log(f"链式触发失败: {r.stderr.strip()[:200]}")
    else:
        log(f"已链式触发下一棒: start={start_month} hop={hop + 1}")


def main():
    global _args
    ap = argparse.ArgumentParser()
    ap.add_argument("--start-month", required=True)
    ap.add_argument("--end-month", required=True)
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--hop", type=int, default=0)
    _args = ap.parse_args()

    import json
    with open("stock_list.json", encoding="utf-8") as f:
        codes = sorted(set(str(c).strip() for c in json.load(f).get("codes", [])
                           if str(c).strip().isdigit() and len(str(c).strip()) == 6
                           and str(c).strip().startswith(("6", "0", "3"))))
    os.makedirs(TICKS, exist_ok=True)
    months = months_between(_args.start_month, _args.end_month)
    log(f"=== backfill {months[0]} → {months[-1]} ({len(months)} 月), "
        f"{len(codes)} 只, workers={_args.workers}, hop={_args.hop} ===")

    # 预热各线程 client
    for _ in range(_args.workers):
        get_client()
    log("TDX clients 就绪")

    done_all = True
    resume_month = None
    cur_month = months[0]
    try:
        for ym in months:
            cur_month = ym
            if time.time() - T0 > DEADLINE_MIN * 60:
                log(f"到达内部截止 {DEADLINE_MIN}min, 本月剩余下棒继续")
                done_all = False
                resume_month = ym
                break
            tag = f"hist-{ym}"
            trading = [d for d in month_days(ym) if is_trading_day(d.replace("-", ""))]
            assets = release_assets(tag) or {}
            done_days = {n[len("hist-"):-len(".tar.gz")] for n in assets
                         if n.startswith(f"hist-{ym}-") and n != f"hist-{ym}.tar.gz"}
            bundle_done = f"hist-{ym}.tar.gz" in assets
            missing = [d for d in trading if d not in done_days]
            log(f"{ym}: 交易日 {len(trading)}, 已完成 {len(done_days)}, "
                f"待拉 {len(missing)}, 月包={'有' if bundle_done else '无'}")
            if bundle_done:
                continue
            ensure_release(tag, f"历史分笔 {ym} (TDX)")
            if not missing and not bundle_done:
                # 日都在但月包没打 (上棒在打包前断了)
                if build_month_bundle(tag, ym, trading, assets):
                    delete_day_assets(tag, ym)
                else:
                    done_all = False
                    resume_month = ym
                    break
                continue
            t_month = time.time()
            for d in missing:
                if time.time() - T0 > DEADLINE_MIN * 60:
                    log(f"到达内部截止, {ym} 还有 {len(missing)} 天未拉完, 下棒继续")
                    done_all = False
                    resume_month = ym
                    break
                ok, empty, fail = fetch_day(codes, d)
                if not upload_day(tag, ym, d):
                    done_all = False
                    resume_month = ym
                    break
                log(f"  {d} 完成 ok={ok} empty={empty} fail={fail} "
                    f"({(time.time()-t_month)/60:.1f}min 本月累计)")
            else:
                # 月内全部日完成 → 打月包
                assets = release_assets(tag) or {}
                if build_month_bundle(tag, ym, trading, assets):
                    delete_day_assets(tag, ym)
                    log(f"{ym} 月包完成 ✅")
                else:
                    done_all = False
                    resume_month = ym
                    break
            if not done_all:
                break
    except Exception as e:
        # 意外异常 (如 tar/网络崩溃) 也必须接棒, 否则整条回补链断掉
        import traceback
        log(f"意外异常: {e}\n{traceback.format_exc()}")
        done_all = False
        resume_month = cur_month
    finally:
        if not done_all and resume_month:
            chain(resume_month, _args.end_month, _args.hop)
        elif done_all:
            log("=== 全部月份完成 ===")


if __name__ == "__main__":
    main()