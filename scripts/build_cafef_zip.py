#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Tải CafeF Daily/Upto; hỗ trợ chuyển niêm yết HNX sang HOSE.

Giữ nguyên 4 CSV, latest.json, cafef.zip và các ZIP Daily để tương thích
GitHub Pages, Release latest, AmiBroker và các bộ lọc đang sử dụng.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import shutil
import time
import urllib.error
import urllib.request
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Optional

BASE_URLS = (
    "https://cafefnew.mediacdn.vn/data/ami_data",
    "https://cafef1.mediacdn.vn/data/ami_data",
)
TZ = dt.timezone(dt.timedelta(hours=7))
PROBE_BACK_DAYS = 20
UPTO_BACK_DAYS = 10
TIMEOUT_GET = 90
OUT_DIR = Path("out")
WORK_DIR = Path("work")
MARKETS = ("HSX", "HNX", "UPCOM", "INDEX")
ACTIVE_MARKETS = ("HSX", "UPCOM", "INDEX")
HNX_LAST_TRADE = dt.date(2026, 12, 23)
HEADER = ("<TICKER>", "<DTYYYYMMDD>", "<OPEN>", "<HIGH>", "<LOW>", "<CLOSE>", "<VOLUME>")


@dataclass
class Bundle:
    day: dt.date
    kind: str
    sources: Dict[str, str]
    zips: Dict[str, Path]
    csvs: Dict[str, Path]


def now_gmt7() -> dt.datetime:
    return dt.datetime.now(TZ)


def filename(kind: str, day: dt.date, upto: bool) -> str:
    return f"CafeF.{kind}.{'Upto' if upto else ''}{day:%d%m%Y}.zip"


def parse_line(line: str):
    """Chuẩn CafeF: mã, YYYYMMDD, O,H,L,C,V; không đổi nội dung dòng."""
    cols = line.strip().split(",", 2)
    if len(cols) < 3:
        return None
    ticker, date = (v.strip().strip('"') for v in cols[:2])
    if not ticker or len(date) != 8 or not date.isdigit():
        return None
    return (ticker.upper(), date)


def validate_header(line: str, path: Path) -> None:
    header = tuple(x.strip().upper() for x in line.strip().split(","))
    if header != HEADER:
        raise RuntimeError(f"Header CafeF không hợp lệ: {path.name}: {header}")


def inspect_csv(path: Path, wanted_dates=(), allow_missing_ticker=False):
    """Quét toàn bộ CSV, thu thập khóa ticker/date của những ngày cần ghép."""
    dates = set(wanted_dates)
    mx = ""
    count = 0
    unidentified = 0
    keys = set()
    with path.open("r", encoding="utf-8-sig", newline="") as f:
        validate_header(f.readline(), path)
        for lineno, line in enumerate(f, 2):
            if not line.strip():
                continue
            key = parse_line(line)
            if key is None:
                # Một số dòng lịch sử CafeF cũ thiếu mã gốc. Bảo toàn nguyên
                # văn nhưng không tính là giao dịch hợp lệ hay dùng để ghép.
                fields = line.strip().split(",", 2)
                if (allow_missing_ticker and len(fields) == 3
                        and not fields[0].strip().strip('"')
                        and len(fields[1].strip()) == 8 and fields[1].strip().isdigit()):
                    unidentified += 1
                    continue
                raise RuntimeError(f"Dòng CSV lỗi tại {path.name}, dòng {lineno}")
            count += 1
            if key[1] > mx:
                mx = key[1]
            if key[1] in dates:
                keys.add(key)
    return mx, count, keys, unidentified


def download_zip(kind: str, day: dt.date, upto: bool, folder: Path):
    """GET thực, kiểm tra định dạng và CRC ZIP; dùng host cũ khi host mới lỗi."""
    folder.mkdir(parents=True, exist_ok=True)
    name = filename(kind, day, upto)
    dest = folder / name
    partial = folder / (name + ".part")
    errors = []
    for base in BASE_URLS:
        url = f"{base}/{day:%Y%m%d}/{name}"
        for attempt in range(2):
            try:
                request = urllib.request.Request(url, headers={
                    "User-Agent": "cafef-daily/2.0",
                    "Accept": "application/zip,application/octet-stream,*/*",
                })
                with urllib.request.urlopen(request, timeout=TIMEOUT_GET) as response:
                    if response.status != 200:
                        raise RuntimeError(f"HTTP {response.status}")
                    with partial.open("wb") as out:
                        shutil.copyfileobj(response, out, length=1024 * 1024)
                if not zipfile.is_zipfile(partial):
                    raise RuntimeError("Không phải ZIP hợp lệ")
                with zipfile.ZipFile(partial) as z:
                    bad = z.testzip()
                    if bad:
                        raise RuntimeError(f"CRC ZIP lỗi: {bad}")
                    if not any(x.filename.lower().endswith(".csv") for x in z.infolist()):
                        raise RuntimeError("ZIP không có CSV")
                partial.replace(dest)
                print(f"OK GET {url} ({dest.stat().st_size:,} bytes)", flush=True)
                return dest, url
            except Exception as exc:
                partial.unlink(missing_ok=True)
                errors.append(f"{url}: {type(exc).__name__}: {exc}")
                if isinstance(exc, urllib.error.HTTPError) and exc.code in (404, 410):
                    break
                if attempt == 0:
                    time.sleep(1)
    raise RuntimeError("Không tải được ZIP: " + " | ".join(errors))


def extract_csvs(zips: Dict[str, Path], folder: Path):
    """Chỉ lấy đúng CSV theo tên sàn; không nhầm file CC/NN hoặc file khác."""
    folder.mkdir(parents=True, exist_ok=True)
    outputs = {}
    for kind, archive in zips.items():
        allowed = ("INDEX",) if kind == "Index" else ("HSX", "HNX", "UPCOM")
        with zipfile.ZipFile(archive) as z:
            for market in allowed:
                matches = [
                    info for info in z.infolist()
                    if not info.is_dir()
                    and info.filename.lower().endswith(".csv")
                    and Path(info.filename).name.upper().startswith("CAFEF." + market + ".")
                ]
                if not matches:
                    continue
                if len(matches) != 1:
                    raise RuntimeError(f"Nhiều CSV {market} trong {archive.name}")
                dest = folder / f"CafeF.{market}.csv"
                with z.open(matches[0]) as src, dest.open("wb") as out:
                    shutil.copyfileobj(src, out, length=1024 * 1024)
                with dest.open("r", encoding="utf-8-sig") as f:
                    validate_header(f.readline(), dest)
                outputs[market] = dest
    return outputs


def fetch_bundle(day: dt.date, upto: bool) -> Bundle:
    kind = "upto" if upto else "daily"
    folder = WORK_DIR / f"{kind}_{day:%Y%m%d}"
    zips, sources = {}, {}
    for entry in ("SolieuGD", "Index"):
        zips[entry], sources[entry] = download_zip(entry, day, upto, folder)
    csvs = extract_csvs(zips, folder / "csv")
    required = set(ACTIVE_MARKETS)
    if day <= HNX_LAST_TRADE:
        required.add("HNX")
    missing = required - set(csvs)
    if missing:
        raise RuntimeError(f"{day} {kind}: thiếu CSV {sorted(missing)}")
    if not upto:
        expected = f"{day:%Y%m%d}"
        for market, path in csvs.items():
            mx, count, _, _ = inspect_csv(path)
            if market == "HNX" and day > HNX_LAST_TRADE and count == 0:
                continue
            if not count or mx != expected:
                raise RuntimeError(f"{day} daily {market}: ngày CSV {mx!r} không đúng")
    return Bundle(day, kind, sources, zips, csvs)


def find_daily(as_of: dt.date) -> Bundle:
    # Không dùng HEAD 200 làm bằng chứng ngày giao dịch: ZIP phải tải được,
    # có đúng dữ liệu của ngày yêu cầu. Không dò thứ Bảy / Chủ nhật.
    for back in range(PROBE_BACK_DAYS + 1):
        day = as_of - dt.timedelta(days=back)
        if day.weekday() >= 5:
            continue
        try:
            return fetch_bundle(day, False)
        except Exception as exc:
            print(f"WARN Daily {day}: {exc}", flush=True)
    raise RuntimeError("Không tìm thấy bộ Daily hợp lệ trong phạm vi dò.")


def find_upto(target: dt.date) -> Bundle:
    # Không lấy Daily thay Upto: có thể làm mất toàn bộ chuỗi lịch sử.
    for back in range(UPTO_BACK_DAYS + 1):
        day = target - dt.timedelta(days=back)
        if day.weekday() >= 5:
            continue
        try:
            return fetch_bundle(day, True)
        except Exception as exc:
            print(f"WARN Upto {day}: {exc}", flush=True)
    raise RuntimeError("Không tìm thấy bộ Upto hợp lệ; giữ nguyên bản phát hành cũ.")


def date_iso(raw: str) -> Optional[str]:
    if not raw:
        return None
    return dt.datetime.strptime(raw, "%Y%m%d").date().isoformat()


def daily_lines(path: Path, day: dt.date):
    raw = f"{day:%Y%m%d}"
    with path.open("r", encoding="utf-8-sig", newline="") as f:
        validate_header(f.readline(), path)
        for line in f:
            if not line.strip():
                continue
            key = parse_line(line)
            if key is None or key[1] != raw:
                raise RuntimeError(f"Dòng Daily sai định dạng/ngày trong {path.name}")
            yield key, line.rstrip("\r\n")


def patch_csv(path: Path, daily: list[Bundle], market: str, target: dt.date):
    """Ghép các dòng thiếu ngay dưới header; chỉ chống trùng ticker+date."""
    days = [f"{b.day:%Y%m%d}" for b in daily if market in b.csvs]
    before_max, before_rows, existing, unidentified = inspect_csv(
        path, days + [f"{target:%Y%m%d}"], allow_missing_ticker=True
    )
    if not before_rows:
        raise RuntimeError(f"Upto không có lịch sử: {market}")
    inserted = []
    after_max = before_max
    for bundle in sorted(daily, key=lambda b: b.day, reverse=True):
        if market not in bundle.csvs:
            continue
        for key, line in daily_lines(bundle.csvs[market], bundle.day):
            if key not in existing:
                existing.add(key)
                inserted.append(line)
                after_max = max(after_max, key[1])
    if inserted:
        temp = path.with_suffix(".tmp")
        with path.open("r", encoding="utf-8-sig", newline="") as src, temp.open(
            "w", encoding="utf-8", newline=""
        ) as dst:
            header = src.readline()
            dst.write(header.rstrip("\r\n") + "\n")
            dst.write("\n".join(inserted) + "\n")
            shutil.copyfileobj(src, dst)
        temp.replace(path)
    has_target = any(key[1] == f"{target:%Y%m%d}" for key in existing)
    history_only = market == "HNX" and target > HNX_LAST_TRADE and not has_target
    if history_only:
        if after_max != f"{HNX_LAST_TRADE:%Y%m%d}":
            raise RuntimeError(f"HNX lịch sử chưa đến đúng {HNX_LAST_TRADE}: {after_max}")
    elif not has_target or after_max != f"{target:%Y%m%d}":
        raise RuntimeError(f"{market} thiếu/sai dữ liệu ngày {target}: max={after_max}")
    return {
        "max_before": date_iso(before_max),
        "max_after": date_iso(after_max),
        "target_date": target.isoformat(),
        "had_target_after": has_target,
        "inserted_lines": len(inserted),
        "rows_before": before_rows,
        "rows_after": before_rows + len(inserted),
        "rows_without_ticker_preserved": unidentified,
        "status": "historical_only" if history_only else "current",
    }


def main(as_of: Optional[dt.date] = None) -> None:
    run_time = now_gmt7()
    as_of = as_of or run_time.date()
    if as_of > run_time.date():
        raise RuntimeError("Ngày yêu cầu không được nằm trong tương lai GMT+7.")
    if WORK_DIR.exists():
        shutil.rmtree(WORK_DIR)
    WORK_DIR.mkdir(parents=True)
    last = find_daily(as_of)
    target = last.day
    upto = find_upto(target)
    print(f"Target={target}; Upto={upto.day}; Daily={list(last.csvs)}", flush=True)

    # Nếu CafeF không còn xuất riêng HNX Upto, phục hồi lịch sử từ ngày
    # giao dịch cuối. Không tạo CSV rỗng và không tự ghép chéo sàn.
    archive_source = None
    if "HNX" not in upto.csvs:
        archive_zip, archive_url = download_zip("SolieuGD", HNX_LAST_TRADE, True, WORK_DIR / "hnx_archive")
        archive_csvs = extract_csvs({"SolieuGD": archive_zip}, WORK_DIR / "hnx_archive" / "csv")
        if "HNX" not in archive_csvs:
            raise RuntimeError("Không tìm thấy lịch sử HNX trong Upto 23/12/2026.")
        upto.csvs["HNX"] = archive_csvs["HNX"]
        archive_source = archive_url

    # Nếu Upto chậm hơn Daily, bổ sung tất cả phiên còn thiếu, không chỉ
    # phiên cuối. Khi không xác minh được một ngày làm việc trung gian,
    # dừng an toàn thay vì xuất chuỗi có lỗ hổng.
    latest_dates = {}
    for market, path in upto.csvs.items():
        mx, count, _, unidentified = inspect_csv(path, allow_missing_ticker=True)
        if unidentified:
            print(f"WARN Upto {market}: {unidentified} dòng lịch sử thiếu mã; giữ nguyên, không tính vào ngày hợp lệ.", flush=True)
        if not count:
            raise RuntimeError(f"Upto rỗng: {market}")
        latest_dates[market] = dt.date.fromisoformat(date_iso(mx))
        if latest_dates[market] > target:
            raise RuntimeError(f"Upto {market} mới hơn ngày Daily đã xác minh")
    start = min(latest_dates[m] for m in ACTIVE_MARKETS)
    if target <= HNX_LAST_TRADE or latest_dates["HNX"] < HNX_LAST_TRADE:
        start = min(start, latest_dates["HNX"])
    if (target - start).days > PROBE_BACK_DAYS:
        raise RuntimeError("Upto quá cũ; không thể ghép an toàn trong phạm vi dò.")
    daily = [last]
    day = start + dt.timedelta(days=1)
    while day < target:
        if day.weekday() < 5:
            daily.append(fetch_bundle(day, False))
        day += dt.timedelta(days=1)
    report = {m: patch_csv(upto.csvs[m], daily, m, target) for m in MARKETS}

    # Chỉ tạo đầu ra sau khi đã xác minh đầy đủ. Giữ tên và trường JSON cũ.
    staging = WORK_DIR / "publish"
    staging.mkdir()
    for market in MARKETS:
        shutil.copyfile(upto.csvs[market], staging / f"CafeF.{market}.csv")
    latest = {
        "run_time_gmt7": run_time.strftime("%Y-%m-%d %H:%M:%S"),
        "timezone": "GMT+7",
        "schema_version": "2.0",
        "last_trade_date_web_probe": target.isoformat(),
        "data_date": target.isoformat(),
        "upto_bundle": {
            "found_date": upto.day.isoformat(),
            "kind": "upto",
            "solieu_url": upto.sources["SolieuGD"],
            "index_url": upto.sources["Index"],
        },
        "daily_pair": {
            "date": target.isoformat(),
            "solieu_url": last.sources["SolieuGD"],
            "index_url": last.sources["Index"],
            "markets_present": list(last.csvs),
        },
        "hnx_history": {
            "last_scheduled_trade": HNX_LAST_TRADE.isoformat(),
            "last_data_date": report["HNX"]["max_after"],
            "archive_source": archive_source,
            "status": report["HNX"]["status"],
        },
        "daily_patch_dates": sorted(b.day.isoformat() for b in daily),
        "patch_report": report,
        "outputs": {
            "pages_csv": [f"CafeF.{m}.csv" for m in MARKETS] + ["latest.json"],
            "zip": "cafef.zip",
        },
    }
    (staging / "latest.json").write_text(json.dumps(latest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    with zipfile.ZipFile(staging / "cafef.zip", "w", compression=zipfile.ZIP_DEFLATED) as z:
        for m in MARKETS:
            p = staging / f"CafeF.{m}.csv"
            z.write(p, arcname=p.name)
        z.write(staging / "latest.json", arcname="latest.json")
        for bundle in daily:
            for path in bundle.zips.values():
                z.write(path, arcname=path.name)
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    for p in staging.iterdir():
        p.replace(OUT_DIR / p.name)
    print("OK: out/ generated", flush=True)
    print("last_trade_date_web_probe:", target.isoformat(), flush=True)
    print("patch_report:", json.dumps(report, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Tải và chuẩn hóa dữ liệu lịch sử CafeF")
    parser.add_argument("--as-of", type=dt.date.fromisoformat, help="Ngày dò tối đa, YYYY-MM-DD (GMT+7)")
    args = parser.parse_args()
    main(args.as_of)
