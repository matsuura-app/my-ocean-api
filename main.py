import os
import threading
from datetime import datetime, timedelta, timezone
from concurrent.futures import ThreadPoolExecutor
import time

import requests
import xarray as xr
import numpy as np

from fastapi import FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware

# =========================================================
# CONFIG
# =========================================================

API_KEY = os.getenv("MSIL_API_KEY")

JST = timezone(timedelta(hours=9))

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

session = requests.Session()

session.headers.update({
    "Origin": "https://my-ocean-api.onrender.com",
    "Referer": "https://my-ocean-api.onrender.com/",
    "User-Agent": "Mozilla/5.0"
})

# =========================================================
# LOCK & CACHE
# =========================================================

lock = threading.Lock()

# キャッシュ
umishiru_cache = {}
forecast_cache = {}
# =========================================================
# HYCOM CONFIG
# =========================================================

DATA_URL = (
    "https://tds.hycom.org/thredds/dodsC/"
    "FMRC_ESPC-D-V02_uv3z/"
    "FMRC_ESPC-D-V02_uv3z_best.ncd"
)
hycom_ready = False
hycom_running = False
# =========================================================
# HYCOM CURRENT
# =========================================================

def get_from_hycom(lat, lon):

    if ds_local is None:

        return {
            "status": "loading",
            "message": "HYCOM initializing"
        }

    try:

        subset = ds_local.sel(
            lat=lat,
            lon=lon,
            method="nearest"
        )

        subset = subset.isel(time=0)

        if "depth" in subset.dims:
            subset = subset.isel(depth=0)

        u = float(subset["water_u"].values)
        v = float(subset["water_v"].values)

        if np.isnan(u) or np.isnan(v):

            return {
                "status": "error",
                "message": "land"
            }

        speed = np.sqrt(u**2 + v**2) * 1.94384

        direction = (
            np.degrees(np.arctan2(v, u)) + 360
        ) % 360

        return {
            "status": "success",
            "velocity_knot": round(speed, 2),
            "direction": round(direction, 1),
            "source": "HYCOM"
        }

    except Exception as e:

        return {
            "status": "error",
            "message": str(e)
        }

# =========================================================
# HYCOM FORECAST BUILDER (指摘1: estimated_time のバグを修正)
# =========================================================
def build_forecast_response(ds, lat, lon):
    try:
        subset = ds.sel(
            lat=lat,
            lon=lon,
            method="nearest"
        )

        if "depth" in subset.dims:
            subset = subset.isel(depth=0)

        # UとVそれぞれの時間座標を取得
        times_u = np.asarray(subset["time"].values)
        times_v = np.asarray(subset["time1"].values)

        # 時刻が一致していることを確認
        if not np.allclose(times_u, times_v, rtol=0, atol=1e-6):
            return {
                "status": "error",
                "message": "HYCOM time and time1 do not match",
                "data": []
            }

        # timeの基準日時を取得
        units = subset["time"].attrs["units"]
        origin_text = units.split("since", 1)[1].strip()
        origin_text = origin_text.replace(" UTC", "").replace("Z", "")

        base_time = datetime.fromisoformat(
            origin_text.replace(" ", "T")
        )

        # 日本時間の当日0:00 = UTC前日15:00
        today_start_jst = datetime.now(JST).replace(
            hour=0,
            minute=0,
            second=0,
            microsecond=0
        )

        today_start_utc = (
            today_start_jst
            .astimezone(timezone.utc)
            .replace(tzinfo=None)
        )

        # HYCOMの基準日時から開始時刻までの経過時間
        elapsed_hours = (
            today_start_utc - base_time
        ).total_seconds() / 3600

        # 当日0:00以降の最初の予報ステップ
        start = int(
            np.searchsorted(times_u, elapsed_hours)
        )

        if start >= len(times_u):
            return {
                "status": "success",
                "data": []
            }

        # UとVをそれぞれ正しい時間次元で最大56ステップ取得
        u_vals = subset["water_u"].isel(
            time=slice(start, start + 56)
        ).values

        v_vals = subset["water_v"].isel(
            time1=slice(start, start + 56)
        ).values

        forecast_times = times_u[start:start + 56]

        results = []

        count = min(
            56,
            len(u_vals),
            len(v_vals),
            len(forecast_times)
        )

        for h in range(count):

            u = float(u_vals[h])
            v = float(v_vals[h])

            if np.isnan(u) or np.isnan(v):
                continue

            # 速度はm/sのまま返す
            speed = np.sqrt(u**2 + v**2)

            # 北を0度、時計回りの流向
            direction = (
                np.degrees(np.arctan2(u, v)) + 360
            ) % 360

            estimated_time = (
                base_time +
                timedelta(hours=float(forecast_times[h]))
            )

            results.append({
                "hour_offset": float(h * 3),
                "estimated_time": estimated_time.isoformat(),
                "speed": round(speed, 2),
                "direction": round(direction, 1)
            })

        return {
            "status": "success",
            "data": results
        }

    except Exception as e:

        print(
            f"HYCOM FORECAST ERROR: {e}",
            flush=True
        )

        return {
            "status": "error",
            "message": str(e),
            "data": []
        }

# =========================================================
# UMISHIRU
# =========================================================

def fetch_umishiru_hour(
    area_code,
    hour_offset
):

    try:

        base_jst = datetime.now(JST).replace(
            hour=0,
            minute=0,
            second=0,
            microsecond=0
        )

        target = base_jst + timedelta(
            hours=hour_offset
        )

        time_string = target.strftime(
            "%Y%m%d%H%M"
        )

        url = (
            "https://api.msil.go.jp/"
            "tidal-current-prediction/v3/data"
        )

        params = {
            "areaCode": area_code,
            "time": time_string,
            "key": API_KEY
        }

        r = session.get(
            url,
            params=params,
            timeout=20
        )

        if r.status_code != 200:
            return None

        data = r.json()

        features = data.get(
            "features",
            []
        )

        if not features:
            return None

        p = features[0].get(
            "properties",
            {}
        )

        speed = float(
            p.get("currentSpeedKt", 0.0) or 0.0
        )

        direction = float(
            p.get("currentDirection", 0.0) or 0.0
        )

        return {
            "time": hour_offset,
            "estimated_time": target.isoformat(),
            "speed": speed,
            "direction": direction
        }

    except Exception as e:

        print(
            f"umishiru fetch error: {e}",
            flush=True
        )

        return None

def fetch_48h_parallel(area_code):

    with ThreadPoolExecutor(
        max_workers=8
    ) as executor:

        results = list(
            executor.map(
                lambda h: fetch_umishiru_hour(
                    area_code,
                    h
                ),
                range(48)
            )
        )

    filtered = [
        r for r in results if r
    ]

    filtered.sort(
        key=lambda x: x["time"]
    )

    if not filtered:

        return {
            "status": "error",
            "data": []
        }

    return {
        "status": "success",
        "generated_at": datetime.now(JST).isoformat(),
        "data": filtered
    }
# =========================================================
# UMISHIRU API
# =========================================================

@app.get("/umishiru_forecast")
def umishiru_forecast(
    areaCode: str = Query(
        ...,
        alias="areaCode"
    )
):
    if not API_KEY:

        return {
            "status": "error",
            "message": "MSIL_API_KEY missing"
        }

    with lock:
        cache = umishiru_cache.get(areaCode)

    # =====================================================
    # キャッシュ存在時
    # =====================================================

    if cache:
        
        cached_data = cache["data"]

        return cached_data

    # =====================================================
    # 初回取得
    # =====================================================
    data = fetch_48h_parallel(areaCode)

    if data["status"] == "success":

        with lock:

            umishiru_cache[areaCode] = {
                "data": data
            }

    return data

# =========================================================
# API
# =========================================================

@app.get("/")
def root():

    return {
        "status": "ok",
        "server": "marine-final",
        "hycom_ready": hycom_ready
    }


# =========================================================
# API: CURRENT (修正: 陸地バグ対応、メモリキャッシュから即返却)
# =========================================================
@app.get("/current")
def current(
    lat: float = Query(...),
    lon: float = Query(...)
):
    key = f"{round(lat,2)}_{round(lon,2)}"

    with lock:
        cache = forecast_cache.get(key)

    if cache and len(cache.get("data", [])) > 0:

        first = cache["data"][0]

        return {
            "status": "success",
            "velocity_knot": first["speed"],
            "direction": first["direction"],
            "source": "HYCOM_CACHE"
        }

    return {
        "status": "loading",
        "message": "cache not ready"
    }
# =========================================================
# API: FORECAST (修正: 毎回通信せず、保存されたキャッシュを即返すだけ)
# =========================================================
@app.get("/forecast")
def forecast(
    lat: float = Query(...),
    lon: float = Query(...)
):
    key = f"{round(lat,2)}_{round(lon,2)}"

    with lock:
        cache = forecast_cache.get(key)

    if cache:
        return {
            "status": "success",
            "data": cache["data"]
        }

    return {
        "status": "loading",
        "data": []
    }
# =========================================================
# HYCOM BATCH PROCESS (新設: 1回だけ安全にデータを開いて抽出し、すぐ閉じる)
# =========================================================
def execute_hycom_batch():
    global hycom_ready

    print("HYCOM BATCH PROCESS START", flush=True)

    success_count = 0

    for name, lat, lon in HYCOM_POINTS:

        ds = None

        try:

            print(
                f"HYCOM START: {name}",
                flush=True
            )

            ds = xr.open_dataset(
                DATA_URL,
                engine="netcdf4",
                decode_times=False
            ).sel(
                lat=slice(30, 46),
                lon=slice(129, 146)
            )

            response = build_forecast_response(
                ds,
                lat,
                lon
            )

            if (
                response["status"] == "success"
                and response["data"]
            ):

                key = f"{round(lat,2)}_{round(lon,2)}"

                with lock:

                    forecast_cache[key] = {
                        "data": response["data"]
                    }

                success_count += 1

                print(
                    f"HYCOM SAVED: {name}",
                    flush=True
                )

            else:

                print(
                    f"HYCOM EMPTY: {name}",
                    flush=True
                )

        except Exception as e:

            print(
                f"HYCOM FAIL: {name} {e}",
                flush=True
            )

        finally:

            if ds is not None:

                try:

                    ds.close()

                    print(
                        f"HYCOM CLOSED: {name}",
                        flush=True
                    )

                except Exception:
                    pass

        # 3分待機
        time.sleep(300)

    if success_count > 0:

        hycom_ready = True

    print(
        f"HYCOM BATCH COMPLETE ({success_count})",
        flush=True
    )

    return success_count
@app.get("/refresh_hycom")
def refresh_hycom(key: str = Query("")):
    global hycom_running

    refresh_key = os.getenv("REFRESH_KEY", "")

    if not refresh_key or key != refresh_key:
        return {"status": "error", "message": "invalid key"}

    with lock:
        if hycom_running:
            return {"status": "already_running"}
        hycom_running = True

    def run():
        global hycom_running
        try:
            execute_hycom_batch()
        finally:
            with lock:
                hycom_running = False

    threading.Thread(target=run, daemon=True).start()
    return {"status": "started"}


@app.get("/routes")
def routes():

    return [
        route.path
        for route in app.routes
    ]
# =========================================================
# DAILY CACHE BUILDER
# =========================================================

UMISHIRU_AREAS = [
    "03","01","02","04","05",
    "06","07","08","S01"
]

HYCOM_POINTS = [
    ("goto",32.7,128.7),
    ("amakusa",32.3,129.0),
    ("iki",33.9,129.7),
    ("shimonoseki_off",34.1,130.7),
    ("bungo",33.2,132.0),
    ("miyazaki_off",31.9,131.9),
    ("kochi_off",33.3,133.5),
    ("kii",34.0,134.8),
    ("kushimoto",33.5,136.8),
    ("omaezaki",34.60,138.20),
    ("suruga",34.8,138.6),
    ("sagami",35.0,139.4),
    ("choshi_offshore",35.5,141.0),
    ("iwate",39.6,143.5),
    ("sendai",38.2,142.5),
    ("fukushima",36.9,140.9),
    ("hachinohe",41.4,142.2),
    ("hakodate",42.0,139.5),
    ("hirosaki",41.2,140.2),
    ("akita",39.7,139.9),
    ("niigata",38.2,137.8),
    ("toyama",37.4,137.9),
    ("kanazawa",36.6,136.6),
    ("wakasa",35.9,135.6),
    ("matsue_off",35.9,133.4),
    ("tottori",35.7,134.4),
    ("shimane",34.9,132.1),
    ("hagi",34.5,131.3),
    ("sapporo",43.5,140.0),
    ("rumoi",43.9,141.6),
    ("monbetsu",44.8,144.5),
    ("kushiro",42.9,144.4),
    ("nemuro",43.3,145.9)
]


def build_daily_umishiru():

    print("UMISHIRU DAILY START", flush=True)

    success_count = 0

    for area in UMISHIRU_AREAS:

        try:

            data = fetch_48h_parallel(area)

            if data["status"] != "success":
                continue

            with lock:
                umishiru_cache[area] = {
                    "data": data
                }

            success_count += 1

            print(
                f"UMISHIRU OK {area}",
                flush=True
            )

        except Exception as e:

            print(
                f"UMISHIRU FAIL {area} {e}",
                flush=True
            )

        time.sleep(90)

    return success_count



# =========================================================
# SCHEDULED TASK & STARTUP (修正: ヘルスチェック落ち対策でバックグラウンド化)
# =========================================================
def scheduled_cache_builder():
    last_umishiru_1am = None
    last_umishiru_3am = None
    last_hycom_day = None

    while True:
        now = datetime.now(JST)
        today = now.strftime("%Y-%m-%d")

        # 01:00 海しる
        if now.hour == 1 and now.minute < 5 and last_umishiru_1am != today:
            if build_daily_umishiru() > 0:
                last_umishiru_1am = today

        # 03:00 海しる再取得
        if now.hour == 3 and now.minute < 5 and last_umishiru_3am != today:
            if build_daily_umishiru() > 0:
                last_umishiru_3am = today

        # 🔄 06:00 HYCOM 毎日更新（成功するまで毎時トライ）
        if now.hour >= 6 and last_hycom_day != today:
            print(f"⏰ Starting HYCOM daily batch attempt at {now.strftime('%H:%M')}", flush=True)
            
            count = execute_hycom_batch()
            
            if count > 0:
                print(f"✅ HYCOM daily batch success! ({count} points cached)", flush=True)
                last_hycom_day = today
            else:
                print("❌ HYCOM daily batch failed completely. Will retry in 1 hour.", flush=True)
                time.sleep(3600)

        time.sleep(180)


# 起動時に別スレッドで安全に最初のキャッシュを作るための関数
def run_initial_hycom_batch():
    print("Background thread: Building initial HYCOM cache...", flush=True)
    for i in range(3):
        count = execute_hycom_batch()
        if count > 0:
            print("✅ Initial HYCOM cache built successfully via background thread.", flush=True)
            break
        print(f"⚠️ retry initial HYCOM batch {i+1}/3", flush=True)
        time.sleep(30)


@app.on_event("startup")
def startup():

    print(
        "Startup begin",
        flush=True
    )

    threading.Thread(
        target=scheduled_cache_builder,
        daemon=True
    ).start()

    print(
        "Startup complete",
        flush=True
    )
