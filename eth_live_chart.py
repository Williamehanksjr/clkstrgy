#!/usr/bin/env python3
"""
Live ETH-USD chart with MACD, RSI, and a simple volume-profile-based entry signal.

Features:
- Streams Coinbase Advanced Trade websocket ticker for ETH-USD.
- Updates plots every second (price + entry points, MACD, RSI).
- Alternating click behavior on price chart:
  - Click 1: set lower range bound (yellow line)
  - Click 2: set upper range bound (red line)
  - Click 3: set lower again, and so on
- Plays alerts when price crosses below lower bound or above upper bound.
"""

from __future__ import annotations

import json
import io
import queue
import ssl
import subprocess
import threading
import time
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import websocket
import certifi
from matplotlib.animation import FuncAnimation


WS_URL = "wss://advanced-trade-ws.coinbase.com"
MAX_POINTS = 172800  # Keep up to 48 hours @ 1Hz
VOLUME_PROFILE_BINS = 30
VALUE_AREA_FRACTION = 0.70
DEFAULT_SYMBOL = "BTC-USD"
SYMBOL_CHOICES = ["BTC-USD", "ETH-USD", "ETH=F", "MET=F", "/MET"]
YF_SYMBOL_CANDIDATES = {
    "ETH=F": ["ETH=F", "ETH1!", "ETH-USD"],
    "MET=F": ["MET=F", "ETH1!", "ETH-USD"],
    "/MET": ["MET=F", "ETH1!", "ETH-USD"],
}
SESSION_STATE_PATH = Path(__file__).with_name(".last_symbol.json")
INDICATOR_INTERVALS = {
    "5m": "5min",
    "1m": "1min",
    "15m": "15min",
    "1hr": "1h",
    "4hr": "4h",
}
DEFAULT_VIEW_MINUTES = 240
MIN_VIEW_MINUTES = 10
MAX_VIEW_MINUTES = 2880
POC_FILTER_MODES = ["off", "regime", "bounce"]
POC_BOUNCE_LOOKBACK_BARS = 4
POC_BOUNCE_TOLERANCE_PCT = 0.0015
ENABLE_INITIAL_BACKFILL = False


@dataclass
class Tick:
    ts: pd.Timestamp
    price: float
    size: float


class CoinbaseTickerClient:
    def __init__(self, product_id: str) -> None:
        self.product_id = product_id
        self._queue: "queue.Queue[Tick]" = queue.Queue()
        self._thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()
        self._last_price: Optional[float] = None
        self._ws: Optional[websocket.WebSocketApp] = None

    @property
    def queue(self) -> "queue.Queue[Tick]":
        return self._queue

    def start(self) -> None:
        self._thread = threading.Thread(target=self._run_forever, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        if self._ws is not None:
            try:
                self._ws.close()
            except Exception:
                pass

    def _on_open(self, ws: websocket.WebSocketApp) -> None:
        subscribe_msg = {
            "type": "subscribe",
            "channel": "ticker",
            "product_ids": [self.product_id],
        }
        ws.send(json.dumps(subscribe_msg))
        print(f"[ws] subscribed to {self.product_id}")

    def _on_message(self, ws: websocket.WebSocketApp, message: str) -> None:
        try:
            payload = json.loads(message)
        except json.JSONDecodeError:
            return

        channel = payload.get("channel")
        events = payload.get("events", [])
        if channel != "ticker" or not isinstance(events, list):
            return

        for event in events:
            tickers = event.get("tickers", [])
            for ticker in tickers:
                if ticker.get("product_id") != self.product_id:
                    continue
                price_str = ticker.get("price")
                size_str = ticker.get("last_size", "0")
                if price_str is None:
                    continue
                try:
                    price = float(price_str)
                    size = float(size_str)
                except (TypeError, ValueError):
                    continue
                self._last_price = price
                tick = Tick(ts=pd.Timestamp.utcnow(), price=price, size=size)
                self._queue.put(tick)

    def _on_error(self, ws: websocket.WebSocketApp, error: Exception) -> None:
        print(f"[ws] error: {error}")

    def _on_close(
        self,
        ws: websocket.WebSocketApp,
        close_status_code: Optional[int],
        close_msg: Optional[str],
    ) -> None:
        print(f"[ws] closed code={close_status_code} msg={close_msg}")

    def _run_forever(self) -> None:
        sslopt = {
            "cert_reqs": ssl.CERT_REQUIRED,
            "ca_certs": certifi.where(),
        }
        while not self._stop_event.is_set():
            self._ws = websocket.WebSocketApp(
                WS_URL,
                on_open=self._on_open,
                on_message=self._on_message,
                on_error=self._on_error,
                on_close=self._on_close,
            )
            try:
                self._ws.run_forever(
                    ping_interval=20,
                    ping_timeout=10,
                    sslopt=sslopt,
                )
            except Exception as exc:
                print(f"[ws] reconnect after exception: {exc}")
            if self._stop_event.is_set():
                break
            time.sleep(2)


class YahooPollingClient:
    def __init__(self, display_symbol: str, symbol_candidates: list[str], poll_seconds: float = 1.0) -> None:
        self.display_symbol = display_symbol
        self.symbol_candidates = symbol_candidates
        self.poll_seconds = poll_seconds
        self._queue: "queue.Queue[Tick]" = queue.Queue()
        self._thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()
        self._last_volume: Optional[float] = None
        self._active_symbol: Optional[str] = None
        self._warned_no_data = False

    @property
    def queue(self) -> "queue.Queue[Tick]":
        return self._queue

    def start(self) -> None:
        self._thread = threading.Thread(target=self._run_forever, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()

    def _run_forever(self) -> None:
        try:
            import yfinance as yf
        except Exception:
            print("[yf] missing dependency. Install with: python3 -m pip install yfinance")
            return

        while not self._stop_event.is_set():
            try:
                if self._active_symbol is not None:
                    bars, used_symbol = fetch_yf_history(
                        yf=yf,
                        symbol_candidates=[self._active_symbol],
                        period="1d",
                        interval="1m",
                    )
                    if bars is None or bars.empty:
                        self._active_symbol = None
                        bars, used_symbol = fetch_yf_history(
                            yf=yf,
                            symbol_candidates=self.symbol_candidates,
                            period="1d",
                            interval="1m",
                        )
                else:
                    bars, used_symbol = fetch_yf_history(
                        yf=yf,
                        symbol_candidates=self.symbol_candidates,
                        period="1d",
                        interval="1m",
                    )
                if bars is None or bars.empty:
                    if not self._warned_no_data:
                        print(
                            f"[yf] no data for {self.display_symbol}. "
                            f"Tried: {', '.join(self.symbol_candidates)}"
                        )
                        self._warned_no_data = True
                    time.sleep(self.poll_seconds)
                    continue
                self._warned_no_data = False
                if used_symbol is not None and used_symbol != self._active_symbol:
                    self._active_symbol = used_symbol
                    self._last_volume = None
                    print(f"[yf] using symbol {used_symbol} for {self.display_symbol}")

                last = bars.iloc[-1]
                price = float(pd.to_numeric(last.get("Close"), errors="coerce"))
                if np.isnan(price):
                    time.sleep(self.poll_seconds)
                    continue
                total_volume = float(pd.to_numeric(last.get("Volume", 0.0), errors="coerce"))
                if np.isnan(total_volume):
                    total_volume = 0.0
                if self._last_volume is None:
                    size = 0.0
                else:
                    size = max(0.0, total_volume - self._last_volume)
                self._last_volume = total_volume
                self._queue.put(Tick(ts=pd.Timestamp.utcnow(), price=price, size=size))
            except Exception as exc:
                print(f"[yf] error for {self.display_symbol}: {exc}")

            time.sleep(self.poll_seconds)


def load_last_symbol() -> str:
    if not SESSION_STATE_PATH.exists():
        return DEFAULT_SYMBOL
    try:
        payload = json.loads(SESSION_STATE_PATH.read_text())
    except Exception:
        return DEFAULT_SYMBOL
    symbol = payload.get("symbol")
    if symbol in SYMBOL_CHOICES:
        return symbol
    return DEFAULT_SYMBOL


def save_last_symbol(symbol: str) -> None:
    try:
        SESSION_STATE_PATH.write_text(json.dumps({"symbol": symbol}, indent=2))
    except Exception as exc:
        print(f"[session] warning: unable to save default symbol: {exc}")


def select_symbol_at_startup() -> str:
    default_symbol = load_last_symbol()
    print("\nSelect market symbol:")
    for idx, symbol in enumerate(SYMBOL_CHOICES, start=1):
        default_tag = " (default)" if symbol == default_symbol else ""
        print(f"  {idx}) {symbol}{default_tag}")

    try:
        choice = input(f"Enter 1-{len(SYMBOL_CHOICES)} or press Enter for default [{default_symbol}]: ").strip()
    except EOFError:
        choice = ""

    if choice == "":
        selected = default_symbol
    else:
        try:
            idx = int(choice) - 1
            selected = SYMBOL_CHOICES[idx]
        except (ValueError, IndexError):
            print(f"[startup] invalid choice, using default: {default_symbol}")
            selected = default_symbol

    save_last_symbol(selected)
    print(f"[startup] using symbol: {selected}")
    return selected


def get_yf_candidates(symbol: str) -> list[str]:
    return YF_SYMBOL_CANDIDATES.get(symbol, [symbol])


def fetch_yf_history(
    yf,
    symbol_candidates: list[str],
    period: str,
    interval: str,
) -> tuple[Optional[pd.DataFrame], Optional[str]]:
    for candidate in symbol_candidates:
        try:
            with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
                bars = yf.Ticker(candidate).history(
                    period=period,
                    interval=interval,
                    auto_adjust=False,
                )
        except Exception:
            continue
        if bars is not None and not bars.empty:
            return bars, candidate
    return None, None


def build_data_client(display_symbol: str):
    if display_symbol in {"BTC-USD", "ETH-USD"}:
        return CoinbaseTickerClient(display_symbol)

    yf_candidates = get_yf_candidates(display_symbol)
    if yf_candidates:
        return YahooPollingClient(display_symbol=display_symbol, symbol_candidates=yf_candidates)

    print(f"[startup] unknown symbol '{display_symbol}', falling back to {DEFAULT_SYMBOL}")
    return CoinbaseTickerClient(DEFAULT_SYMBOL)


def seed_history(symbol: str) -> pd.DataFrame:
    """
    Backfill recent 1-minute candles so indicators are meaningful at startup.
    """
    yf_candidates = get_yf_candidates(symbol)
    try:
        import yfinance as yf
    except Exception:
        print("[seed] yfinance not installed; starting without historical backfill")
        return pd.DataFrame(columns=["price", "volume"], dtype=float)

    try:
        bars, used_symbol = fetch_yf_history(
            yf=yf,
            symbol_candidates=yf_candidates,
            period="2d",
            interval="1m",
        )
    except Exception as exc:
        print(f"[seed] failed to fetch history for {symbol}: {exc}")
        return pd.DataFrame(columns=["price", "volume"], dtype=float)

    if bars is None or bars.empty:
        print(f"[seed] no history for {symbol}. Tried: {', '.join(yf_candidates)}")
        return pd.DataFrame(columns=["price", "volume"], dtype=float)
    if used_symbol is not None:
        print(f"[seed] using symbol {used_symbol} for {symbol} history")

    def extract_series(frame: pd.DataFrame, column_name: str) -> pd.Series:
        # yfinance can return either flat columns or MultiIndex columns.
        if isinstance(frame.columns, pd.MultiIndex):
            series_or_df = None
            if column_name in frame.columns.get_level_values(0):
                series_or_df = frame.xs(column_name, axis=1, level=0)
            elif column_name in frame.columns.get_level_values(1):
                series_or_df = frame.xs(column_name, axis=1, level=1)
            if series_or_df is None:
                return pd.Series(index=frame.index, dtype=float)
            if isinstance(series_or_df, pd.DataFrame):
                if series_or_df.shape[1] == 0:
                    return pd.Series(index=frame.index, dtype=float)
                return pd.to_numeric(series_or_df.iloc[:, 0], errors="coerce")
            return pd.to_numeric(series_or_df, errors="coerce")

        if column_name in frame.columns:
            return pd.to_numeric(frame[column_name], errors="coerce")
        return pd.Series(index=frame.index, dtype=float)

    price_series = extract_series(bars, "Close")
    volume_series = extract_series(bars, "Volume").fillna(0.0)
    hist = pd.concat([price_series.rename("price"), volume_series.rename("volume")], axis=1)
    hist["price"] = pd.to_numeric(hist["price"], errors="coerce")
    hist["volume"] = pd.to_numeric(hist["volume"], errors="coerce").fillna(0.0)
    hist = hist.dropna(subset=["price"])
    hist.index = pd.to_datetime(hist.index, utc=True).floor("s")
    return hist.tail(MAX_POINTS)


def compute_macd(close: pd.Series) -> tuple[pd.Series, pd.Series, pd.Series]:
    ema12 = close.ewm(span=12, adjust=False).mean()
    ema26 = close.ewm(span=26, adjust=False).mean()
    macd_line = ema12 - ema26
    signal_line = macd_line.ewm(span=9, adjust=False).mean()
    hist = macd_line - signal_line
    return macd_line, signal_line, hist


def compute_rsi(close: pd.Series, period: int = 14) -> pd.Series:
    delta = close.diff()
    gain = delta.where(delta > 0, 0.0)
    loss = -delta.where(delta < 0, 0.0)
    avg_gain = gain.ewm(alpha=1 / period, adjust=False).mean()
    avg_loss = loss.ewm(alpha=1 / period, adjust=False).mean()
    rs = avg_gain / avg_loss.replace(0, np.nan)
    rsi = 100 - (100 / (1 + rs))
    return rsi.fillna(50.0)


def volume_profile_levels(
    prices: pd.Series,
    volumes: pd.Series,
    bins: int = VOLUME_PROFILE_BINS,
    value_area_fraction: float = VALUE_AREA_FRACTION,
) -> tuple[Optional[float], Optional[float], Optional[float]]:
    if prices.empty or volumes.empty:
        return None, None, None
    if prices.nunique() < 2:
        p = float(prices.iloc[-1])
        return p, p, p

    pmin = float(prices.min())
    pmax = float(prices.max())
    edges = np.linspace(pmin, pmax, bins + 1)
    hist = np.zeros(bins, dtype=float)

    idx = np.clip(np.digitize(prices.to_numpy(), edges) - 1, 0, bins - 1)
    np.add.at(hist, idx, volumes.to_numpy())

    if np.all(hist == 0):
        return None, None, None

    poc_i = int(np.argmax(hist))
    poc = (edges[poc_i] + edges[poc_i + 1]) / 2

    total = hist.sum()
    target = total * value_area_fraction

    selected = {poc_i}
    running = hist[poc_i]
    left = poc_i - 1
    right = poc_i + 1

    while running < target and (left >= 0 or right < bins):
        left_vol = hist[left] if left >= 0 else -1
        right_vol = hist[right] if right < bins else -1
        if right_vol > left_vol:
            selected.add(right)
            running += right_vol
            right += 1
        else:
            selected.add(left)
            running += left_vol
            left -= 1

    val_i = min(selected)
    vah_i = max(selected)
    val = edges[val_i]
    vah = edges[vah_i + 1]
    return float(poc), float(val), float(vah)


def play_alert(direction: str) -> None:
    print(f"[alert] price crossed {direction}")
    try:
        sound = "/System/Library/Sounds/Glass.aiff"
        subprocess.Popen(["afplay", sound], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    except Exception:
        print("\a", end="", flush=True)


def play_short_alert_tone() -> None:
    try:
        sound = "/System/Library/Sounds/Sosumi.aiff"
        subprocess.Popen(["afplay", sound], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    except Exception:
        print("\a", end="", flush=True)


def continuous_short_alert_loop(stop_event: threading.Event) -> None:
    while not stop_event.is_set():
        play_short_alert_tone()
        stop_event.wait(1.2)


def main() -> None:
    selected_symbol = select_symbol_at_startup()
    client = build_data_client(selected_symbol)
    client.start()

    # Optional startup history backfill.
    df = seed_history(selected_symbol) if ENABLE_INITIAL_BACKFILL else pd.DataFrame(
        columns=["price", "volume"], dtype=float
    )

    lower_bound: Optional[float] = None
    upper_bound: Optional[float] = None
    next_click_is_lower = True
    view_minutes = DEFAULT_VIEW_MINUTES

    last_above_upper: Optional[bool] = None
    last_below_lower: Optional[bool] = None
    prev_position_state: Optional[int] = None
    short_alert_stop_event: Optional[threading.Event] = None
    short_alert_thread: Optional[threading.Thread] = None
    selected_interval_label = "15m"
    interval_menu_open = False
    interval_options = list(INDICATOR_INTERVALS.keys())
    poc_filter_mode_idx = 0

    fig, (ax_price, ax_macd, ax_rsi) = plt.subplots(
        3, 1, sharex=True, figsize=(13, 9), gridspec_kw={"height_ratios": [3, 1, 1]}
    )
    fig.canvas.manager.set_window_title(f"{selected_symbol} Live: Price, MACD, RSI")
    fig.subplots_adjust(top=0.88)

    interval_button = fig.text(
        0.5,
        0.94,
        f"Indicator Interval: {selected_interval_label} ▼",
        ha="center",
        va="top",
        color="white",
        fontsize=11,
        bbox=dict(boxstyle="round,pad=0.3", facecolor="#2b2b2b", edgecolor="#888888"),
    )
    option_artists = []
    for idx, label in enumerate(interval_options):
        option = fig.text(
            0.5,
            0.91 - (idx * 0.03),
            label,
            ha="center",
            va="top",
            color="white",
            fontsize=10,
            visible=False,
            bbox=dict(boxstyle="round,pad=0.2", facecolor="#3a3a3a", edgecolor="#666666"),
        )
        option_artists.append(option)

    zoom_hint = fig.text(
        0.01,
        0.97,
        f"Time Span: {view_minutes}m  (+/- keys)",
        ha="left",
        va="top",
        color="white",
        fontsize=9,
        bbox=dict(boxstyle="round,pad=0.25", facecolor="#2b2b2b", edgecolor="#666666"),
    )
    poc_hint = fig.text(
        0.99,
        0.97,
        f"POC Filter: {POC_FILTER_MODES[poc_filter_mode_idx]}  (P key)",
        ha="right",
        va="top",
        color="white",
        fontsize=9,
        bbox=dict(boxstyle="round,pad=0.25", facecolor="#2b2b2b", edgecolor="#666666"),
    )

    def stop_short_alert(manual: bool = False) -> None:
        nonlocal short_alert_stop_event, short_alert_thread
        if short_alert_stop_event is not None:
            short_alert_stop_event.set()
        short_alert_stop_event = None
        short_alert_thread = None
        if manual:
            print("[alert] continuous short-entry alert stopped by click")

    def on_click(event) -> None:
        nonlocal lower_bound, upper_bound, next_click_is_lower
        nonlocal selected_interval_label, interval_menu_open
        if event.x is None or event.y is None:
            return

        # First click while alarm is active silences it immediately.
        if short_alert_thread is not None and short_alert_thread.is_alive():
            stop_short_alert(manual=True)

        canvas = fig.canvas
        renderer = canvas.get_renderer()
        interval_bbox = interval_button.get_window_extent(renderer=renderer)
        if interval_bbox.contains(event.x, event.y):
            interval_menu_open = not interval_menu_open
            for option in option_artists:
                option.set_visible(interval_menu_open)
            canvas.draw_idle()
            return

        if interval_menu_open:
            for label, option in zip(interval_options, option_artists):
                opt_bbox = option.get_window_extent(renderer=renderer)
                if opt_bbox.contains(event.x, event.y):
                    selected_interval_label = label
                    interval_button.set_text(f"Indicator Interval: {selected_interval_label} ▼")
                    interval_menu_open = False
                    for opt in option_artists:
                        opt.set_visible(False)
                    print(f"[interval] MACD/RSI interval set to {selected_interval_label}")
                    canvas.draw_idle()
                    return
            interval_menu_open = False
            for opt in option_artists:
                opt.set_visible(False)
            canvas.draw_idle()
            return

        if event.inaxes != ax_price or event.ydata is None:
            return

        y = float(event.ydata)
        if next_click_is_lower:
            lower_bound = y
            print(f"[range] lower set to {lower_bound:.2f}")
        else:
            upper_bound = y
            print(f"[range] upper set to {upper_bound:.2f}")
        next_click_is_lower = not next_click_is_lower

    fig.canvas.mpl_connect("button_press_event", on_click)

    def on_key(event) -> None:
        nonlocal view_minutes, poc_filter_mode_idx
        if event.key in {"+", "="}:
            view_minutes = min(MAX_VIEW_MINUTES, int(view_minutes * 1.5))
        elif event.key in {"-", "_"}:
            view_minutes = max(MIN_VIEW_MINUTES, int(view_minutes / 1.5))
        elif event.key in {"p", "P"}:
            poc_filter_mode_idx = (poc_filter_mode_idx + 1) % len(POC_FILTER_MODES)
            poc_hint.set_text(f"POC Filter: {POC_FILTER_MODES[poc_filter_mode_idx]}  (P key)")
            fig.canvas.draw_idle()
            print(f"[poc] filter mode set to {POC_FILTER_MODES[poc_filter_mode_idx]}")
        else:
            return
        if event.key in {"+", "=", "-", "_"}:
            zoom_hint.set_text(f"Time Span: {view_minutes}m  (+/- keys)")
            fig.canvas.draw_idle()
            print(f"[view] time span set to {view_minutes} minutes")

    fig.canvas.mpl_connect("key_press_event", on_key)

    def ingest_queue() -> None:
        nonlocal df
        has_new = False
        while True:
            try:
                tick = client.queue.get_nowait()
            except queue.Empty:
                break
            second_ts = tick.ts.floor("s")
            if second_ts in df.index:
                df.at[second_ts, "price"] = tick.price
                df.at[second_ts, "volume"] += tick.size
            else:
                df.loc[second_ts, ["price", "volume"]] = [tick.price, tick.size]
            has_new = True

        if not has_new and not df.empty:
            # Hold last price and zero volume on missing ticks, keeping 1Hz cadence.
            now = pd.Timestamp.utcnow().floor("s")
            if now > df.index[-1]:
                df.loc[now, ["price", "volume"]] = [df["price"].iloc[-1], 0.0]

        if len(df) > MAX_POINTS:
            df = df.iloc[-MAX_POINTS:]

    def update(_frame_idx: int):
        nonlocal last_above_upper, last_below_lower, prev_position_state
        nonlocal short_alert_stop_event, short_alert_thread

        ingest_queue()
        if df.empty:
            return

        view = df.copy()
        close = view["price"]
        vol = view["volume"].fillna(0.0)

        interval_rule = INDICATOR_INTERVALS[selected_interval_label]
        indicator_df = view.resample(interval_rule).agg({"price": "last", "volume": "sum"}).dropna()
        ind_close = indicator_df["price"]

        macd = pd.Series(dtype=float)
        signal = pd.Series(dtype=float)
        hist = pd.Series(dtype=float)
        rsi = pd.Series(dtype=float)
        if not ind_close.empty:
            macd, signal, hist = compute_macd(ind_close)
            rsi = compute_rsi(ind_close, period=14)

        poc, val, vah = volume_profile_levels(close.tail(300), vol.tail(300))
        poc_mode = POC_FILTER_MODES[poc_filter_mode_idx]

        macd_rsi_long_entry_times: list[pd.Timestamp] = []
        macd_rsi_long_entry_prices: list[float] = []
        macd_rsi_long_exit_times: list[pd.Timestamp] = []
        macd_rsi_long_exit_prices: list[float] = []
        macd_rsi_short_entry_times: list[pd.Timestamp] = []
        macd_rsi_short_entry_prices: list[float] = []
        macd_rsi_short_exit_times: list[pd.Timestamp] = []
        macd_rsi_short_exit_prices: list[float] = []
        if len(ind_close) >= 2:
            cross_up = (macd.shift(1) <= signal.shift(1)) & (macd > signal)
            cross_down = (macd.shift(1) >= signal.shift(1)) & (macd < signal)
            # Combined MACD + RSI signal state machine.
            # 0 = flat, 1 = long, -1 = short
            position = 0
            for ts in ind_close.index[1:]:
                price_at_ts = float(ind_close.loc[ts])
                rsi_now = float(rsi.loc[ts]) if ts in rsi.index else 50.0
                cu = bool(cross_up.loc[ts]) if ts in cross_up.index else False
                cd = bool(cross_down.loc[ts]) if ts in cross_down.index else False

                long_entry_base = cu and rsi_now >= 50.0 and rsi_now <= 72.0
                short_entry_base = cd and rsi_now <= 50.0 and rsi_now >= 28.0
                long_exit = cd or rsi_now >= 72.0 or rsi_now <= 40.0
                short_exit = cu or rsi_now <= 28.0 or rsi_now >= 60.0

                long_poc_ok = True
                short_poc_ok = True
                if poc is not None and poc_mode != "off":
                    if poc_mode == "regime":
                        long_poc_ok = price_at_ts > poc
                        short_poc_ok = price_at_ts < poc
                    elif poc_mode == "bounce":
                        prev_price = float(ind_close.shift(1).loc[ts]) if ts in ind_close.index else price_at_ts
                        recent = ind_close.loc[:ts].tail(POC_BOUNCE_LOOKBACK_BARS)
                        tol = max(0.5, abs(float(poc)) * POC_BOUNCE_TOLERANCE_PCT)
                        touched = bool(((recent - float(poc)).abs() <= tol).any())
                        long_poc_ok = touched and prev_price <= float(poc) + tol and price_at_ts > float(poc)
                        short_poc_ok = touched and prev_price >= float(poc) - tol and price_at_ts < float(poc)

                long_entry = long_entry_base and long_poc_ok
                short_entry = short_entry_base and short_poc_ok

                if position == 0:
                    if long_entry:
                        position = 1
                        macd_rsi_long_entry_times.append(ts)
                        macd_rsi_long_entry_prices.append(price_at_ts)
                    elif short_entry:
                        position = -1
                        macd_rsi_short_entry_times.append(ts)
                        macd_rsi_short_entry_prices.append(price_at_ts)
                elif position == 1:
                    if long_exit:
                        position = 0
                        macd_rsi_long_exit_times.append(ts)
                        macd_rsi_long_exit_prices.append(price_at_ts)
                        if short_entry:
                            position = -1
                            macd_rsi_short_entry_times.append(ts)
                            macd_rsi_short_entry_prices.append(price_at_ts)
                else:  # position == -1
                    if short_exit:
                        position = 0
                        macd_rsi_short_exit_times.append(ts)
                        macd_rsi_short_exit_prices.append(price_at_ts)
                        if long_entry:
                            position = 1
                            macd_rsi_long_entry_times.append(ts)
                            macd_rsi_long_entry_prices.append(price_at_ts)

            if prev_position_state is not None:
                if prev_position_state != -1 and position == -1:
                    if short_alert_thread is None or not short_alert_thread.is_alive():
                        short_alert_stop_event = threading.Event()
                        short_alert_thread = threading.Thread(
                            target=continuous_short_alert_loop,
                            args=(short_alert_stop_event,),
                            daemon=True,
                        )
                        short_alert_thread.start()
                        print("[alert] continuous short-entry alert started")
                elif prev_position_state == -1 and position != -1:
                    stop_short_alert(manual=False)
                    print("[alert] continuous short-entry alert stopped")
            prev_position_state = position

        # Price/range crossing alerts
        price_now = float(close.iloc[-1])
        if lower_bound is not None:
            below = price_now < lower_bound
            if last_below_lower is False and below is True:
                play_alert("below lower range")
            last_below_lower = below

        if upper_bound is not None:
            above = price_now > upper_bound
            if last_above_upper is False and above is True:
                play_alert("above upper range")
            last_above_upper = above

        # Draw
        ax_price.cla()
        ax_macd.cla()
        ax_rsi.cla()

        ax_price.plot(close.index, close.values, color="white", lw=1.4, label=selected_symbol)
        ax_price.set_title(
            f"{selected_symbol} Live Price with MACD+RSI Entry/Exit Points (POC: {poc_mode})"
        )
        ax_price.set_ylabel("Price (USD)")
        ax_price.grid(alpha=0.2)
        ax_price.set_facecolor("#111111")
        ax_price.figure.patch.set_facecolor("#1b1b1b")
        ax_price.tick_params(colors="white")
        ax_price.yaxis.label.set_color("white")
        ax_price.title.set_color("white")
        for spine in ax_price.spines.values():
            spine.set_color("#666666")

        if lower_bound is not None:
            ax_price.axhline(lower_bound, color="yellow", linestyle="--", lw=1.2, label="Lower range")
        if upper_bound is not None:
            ax_price.axhline(upper_bound, color="red", linestyle="--", lw=1.2, label="Upper range")
        if poc is not None:
            ax_price.axhline(poc, color="cyan", linestyle=":", lw=1.0, label="POC")
        if val is not None:
            ax_price.axhline(val, color="#4ecdc4", linestyle=":", lw=0.9, alpha=0.7, label="VAL")
        if vah is not None:
            ax_price.axhline(vah, color="#ff9f1c", linestyle=":", lw=0.9, alpha=0.7, label="VAH")

        if macd_rsi_long_entry_times:
            ax_price.scatter(
                macd_rsi_long_entry_times,
                macd_rsi_long_entry_prices,
                marker="^",
                color="lime",
                s=50,
                label=f"Long entry (MACD+RSI {selected_interval_label})",
                zorder=5,
            )
        if macd_rsi_long_exit_times:
            ax_price.scatter(
                macd_rsi_long_exit_times,
                macd_rsi_long_exit_prices,
                marker="x",
                color="#b2ff59",
                s=55,
                label=f"Long exit (MACD+RSI {selected_interval_label})",
                zorder=5,
            )
        if macd_rsi_short_entry_times:
            ax_price.scatter(
                macd_rsi_short_entry_times,
                macd_rsi_short_entry_prices,
                marker="v",
                color="magenta",
                s=50,
                label=f"Short entry (MACD+RSI {selected_interval_label})",
                zorder=5,
            )
        if macd_rsi_short_exit_times:
            ax_price.scatter(
                macd_rsi_short_exit_times,
                macd_rsi_short_exit_prices,
                marker="x",
                color="#ff80ab",
                s=55,
                label=f"Short exit (MACD+RSI {selected_interval_label})",
                zorder=5,
            )

        # Bottom-of-panel volume bars (scaled to a small fraction of price panel height).
        end_ts = close.index.max()
        start_ts = end_ts - pd.Timedelta(minutes=view_minutes)
        visible = close[(close.index >= start_ts) & (close.index <= end_ts)]
        if visible.empty:
            visible = close
        y_min = float(visible.min())
        y_max = float(visible.max())
        if lower_bound is not None:
            y_min = min(y_min, float(lower_bound))
            y_max = max(y_max, float(lower_bound))
        if upper_bound is not None:
            y_min = min(y_min, float(upper_bound))
            y_max = max(y_max, float(upper_bound))
        y_pad = max(0.5, (y_max - y_min) * 0.06)
        panel_span = (y_max + y_pad) - (y_min - y_pad)

        visible_vol = vol[(vol.index >= start_ts) & (vol.index <= end_ts)]
        if not visible_vol.empty and float(visible_vol.max()) > 0:
            vol_max = float(visible_vol.max())
            vol_heights = (visible_vol / vol_max) * (panel_span * 0.18)
            bar_bottom = y_min - y_pad
            vol_colors = np.where(close.reindex(visible_vol.index).diff().fillna(0.0) >= 0, "#2ecc71", "#e74c3c")

            bar_width_days = 0.0005
            if len(visible_vol.index) >= 2:
                dt_days = (visible_vol.index[1] - visible_vol.index[0]).total_seconds() / 86400.0
                bar_width_days = max(0.0002, dt_days * 0.8)

            ax_price.bar(
                visible_vol.index,
                vol_heights.values,
                bottom=bar_bottom,
                width=bar_width_days,
                color=vol_colors,
                alpha=0.35,
                align="center",
                zorder=1,
                label="Volume",
            )

        ax_price.legend(
            loc="upper left",
            fontsize=8,
            facecolor="#202020",
            edgecolor="#666666",
            labelcolor="white",
            framealpha=0.95,
        )

        ax_macd.plot(macd.index, macd.values, label=f"MACD ({selected_interval_label})", color="#00d4ff", lw=1.1)
        ax_macd.plot(signal.index, signal.values, label="Signal", color="#ff8f00", lw=1.1)
        colors = np.where(hist.values >= 0, "#4caf50", "#f44336") if not hist.empty else []
        bar_width = 0.003
        if len(hist.index) >= 2:
            dt_days = (hist.index[1] - hist.index[0]).total_seconds() / 86400.0
            bar_width = max(0.001, dt_days * 0.65)
        ax_macd.bar(hist.index, hist.values, color=colors, alpha=0.55, width=bar_width, label="Hist")
        ax_macd.axhline(0, color="gray", lw=0.8)
        ax_macd.set_ylabel("MACD")
        ax_macd.grid(alpha=0.2)
        ax_macd.set_facecolor("#d9d9d9")
        ax_macd.legend(
            loc="upper left",
            fontsize=8,
            facecolor="#202020",
            edgecolor="#666666",
            labelcolor="white",
            framealpha=0.95,
        )

        ax_rsi.plot(rsi.index, rsi.values, label=f"RSI(14) {selected_interval_label}", color="#8e44ad", lw=1.2)
        ax_rsi.axhline(70, color="red", linestyle="--", lw=0.9)
        ax_rsi.axhline(30, color="green", linestyle="--", lw=0.9)
        ax_rsi.set_ylim(0, 100)
        ax_rsi.set_ylabel("RSI")
        ax_rsi.set_xlabel("Time (UTC)")
        ax_rsi.grid(alpha=0.2)
        ax_rsi.set_facecolor("#b2ffff")
        ax_rsi.legend(
            loc="upper left",
            fontsize=8,
            facecolor="#202020",
            edgecolor="#666666",
            labelcolor="white",
            framealpha=0.95,
        )

        # Shared, scalable x-axis window across all panels.
        xpad_seconds = max(10, int(view_minutes * 60 * 0.02))
        ax_price.set_xlim(
            start_ts - pd.Timedelta(seconds=xpad_seconds),
            end_ts + pd.Timedelta(seconds=xpad_seconds),
        )

        ax_price.set_ylim(y_min - y_pad, y_max + y_pad)

        fig.tight_layout()

    ani = FuncAnimation(fig, update, interval=1000, cache_frame_data=False)
    try:
        plt.show()
    finally:
        stop_short_alert(manual=False)
        client.stop()


if __name__ == "__main__":
    main()
