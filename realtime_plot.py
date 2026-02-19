#!/usr/bin/env python3
"""
Real-time ETH-USD Trading Strategy Visualization
Fetches live data from Coinbase, calculates MACD and RSI indicators,
and marks entry signals on the plot.
"""

import json
import threading
import time
from collections import deque
from datetime import datetime

import matplotlib.pyplot as plt
import matplotlib.animation as animation
import numpy as np
import pandas as pd
import websocket
from ta.momentum import RSIIndicator
from ta.trend import MACD


class CoinbaseWebSocket:
    """WebSocket client for Coinbase real-time price data."""
    
    def __init__(self, product_id="ETH-USD"):
        self.product_id = product_id
        self.ws_url = "wss://ws-feed.exchange.coinbase.com"
        self.ws = None
        self.price_data = deque(maxlen=1000)  # Store last 1000 data points
        self.running = False
        
    def on_message(self, ws, message):
        """Handle incoming WebSocket messages."""
        try:
            data = json.loads(message)
            if data.get('type') == 'ticker':
                price = float(data.get('price', 0))
                timestamp = data.get('time', datetime.now().isoformat())
                volume = float(data.get('last_size', 0))
                
                self.price_data.append({
                    'timestamp': pd.to_datetime(timestamp),
                    'price': price,
                    'volume': volume
                })
        except Exception as e:
            print(f"Error processing message: {e}")
    
    def on_error(self, ws, error):
        """Handle WebSocket errors."""
        print(f"WebSocket error: {error}")
    
    def on_close(self, ws, close_status_code, close_msg):
        """Handle WebSocket connection close."""
        print("WebSocket connection closed")
        self.running = False
    
    def on_open(self, ws):
        """Subscribe to ticker channel when connection opens."""
        subscribe_message = {
            "type": "subscribe",
            "product_ids": [self.product_id],
            "channels": ["ticker"]
        }
        ws.send(json.dumps(subscribe_message))
        print(f"Subscribed to {self.product_id} ticker")
    
    def start(self):
        """Start WebSocket connection in a separate thread."""
        self.running = True
        self.ws = websocket.WebSocketApp(
            self.ws_url,
            on_message=self.on_message,
            on_error=self.on_error,
            on_close=self.on_close,
            on_open=self.on_open
        )
        
        ws_thread = threading.Thread(target=self.ws.run_forever, daemon=True)
        ws_thread.start()
        
    def stop(self):
        """Stop WebSocket connection."""
        self.running = False
        if self.ws:
            self.ws.close()
    
    def get_dataframe(self):
        """Convert price data to pandas DataFrame."""
        if len(self.price_data) == 0:
            return pd.DataFrame(columns=['timestamp', 'price', 'volume'])
        
        df = pd.DataFrame(list(self.price_data))
        df.set_index('timestamp', inplace=True)
        return df


class TechnicalIndicators:
    """Calculate technical indicators for trading signals."""
    
    @staticmethod
    def calculate_macd(df, fast=12, slow=26, signal=9):
        """Calculate MACD indicator."""
        if len(df) < slow:
            return None, None, None
        
        macd = MACD(close=df['price'], window_slow=slow, window_fast=fast, window_sign=signal)
        return macd.macd(), macd.macd_signal(), macd.macd_diff()
    
    @staticmethod
    def calculate_rsi(df, window=14):
        """Calculate RSI indicator."""
        if len(df) < window:
            return None
        
        rsi = RSIIndicator(close=df['price'], window=window)
        return rsi.rsi()
    
    @staticmethod
    def detect_entry_signal(df, macd_line, macd_signal, macd_hist, rsi):
        """
        Detect entry signals based on MACD and RSI.
        
        Buy Signal:
        - MACD line crosses above signal line (bullish crossover)
        - RSI is between 30 and 70 (not overbought/oversold extremes)
        - MACD histogram is positive
        
        Returns: 'BUY', 'SELL', or None
        """
        if macd_line is None or rsi is None or len(df) < 2:
            return None
        
        # Get last two values
        macd_curr = macd_line.iloc[-1]
        macd_prev = macd_line.iloc[-2]
        signal_curr = macd_signal.iloc[-1]
        signal_prev = macd_signal.iloc[-2]
        rsi_curr = rsi.iloc[-1]
        hist_curr = macd_hist.iloc[-1]
        
        # Bullish crossover: MACD crosses above signal
        if macd_prev <= signal_prev and macd_curr > signal_curr:
            if 30 < rsi_curr < 70 and hist_curr > 0:
                return 'BUY'
        
        # Bearish crossover: MACD crosses below signal
        if macd_prev >= signal_prev and macd_curr < signal_curr:
            if 30 < rsi_curr < 70 and hist_curr < 0:
                return 'SELL'
        
        return None


class RealTimePlotter:
    """Real-time plotting with entry signal markers."""
    
    def __init__(self, coinbase_ws):
        self.coinbase_ws = coinbase_ws
        self.fig, (self.ax1, self.ax2, self.ax3) = plt.subplots(3, 1, figsize=(14, 10))
        self.fig.suptitle('ETH-USD Real-Time Trading Strategy', fontsize=16, fontweight='bold')
        
        # Store entry signals
        self.entry_signals = []
        
        # Configure subplots
        self.ax1.set_ylabel('Price (USD)', fontsize=10)
        self.ax1.grid(True, alpha=0.3)
        self.ax1.legend(['ETH-USD Price', 'Buy Signal', 'Sell Signal'], loc='upper left')
        
        self.ax2.set_ylabel('MACD', fontsize=10)
        self.ax2.grid(True, alpha=0.3)
        self.ax2.legend(['MACD Line', 'Signal Line', 'Histogram'], loc='upper left')
        
        self.ax3.set_ylabel('RSI', fontsize=10)
        self.ax3.set_xlabel('Time', fontsize=10)
        self.ax3.grid(True, alpha=0.3)
        self.ax3.axhline(y=70, color='r', linestyle='--', alpha=0.5, label='Overbought (70)')
        self.ax3.axhline(y=30, color='g', linestyle='--', alpha=0.5, label='Oversold (30)')
        self.ax3.legend(loc='upper left')
        
        plt.tight_layout()
    
    def animate(self, frame):
        """Animation function called every second."""
        df = self.coinbase_ws.get_dataframe()
        
        if len(df) < 26:  # Need at least 26 points for MACD calculation
            return
        
        # Calculate indicators
        macd_line, macd_signal, macd_hist = TechnicalIndicators.calculate_macd(df)
        rsi = TechnicalIndicators.calculate_rsi(df)
        
        if macd_line is None or rsi is None:
            return
        
        # Detect entry signal
        signal = TechnicalIndicators.detect_entry_signal(df, macd_line, macd_signal, macd_hist, rsi)
        
        if signal:
            timestamp = df.index[-1]
            price = df['price'].iloc[-1]
            self.entry_signals.append({
                'timestamp': timestamp,
                'price': price,
                'signal': signal
            })
            print(f"\n{'='*50}")
            print(f"🚨 {signal} SIGNAL DETECTED!")
            print(f"Time: {timestamp}")
            print(f"Price: ${price:.2f}")
            print(f"RSI: {rsi.iloc[-1]:.2f}")
            print(f"MACD: {macd_line.iloc[-1]:.4f}")
            print(f"{'='*50}\n")
        
        # Clear previous plots
        self.ax1.clear()
        self.ax2.clear()
        self.ax3.clear()
        
        # Plot 1: Price with entry signals
        self.ax1.plot(df.index, df['price'], 'b-', linewidth=1.5, label='ETH-USD')
        
        # Mark buy and sell signals
        for entry in self.entry_signals:
            if entry['signal'] == 'BUY':
                self.ax1.scatter(entry['timestamp'], entry['price'], 
                               color='green', marker='^', s=200, 
                               zorder=5, label='Buy Signal', edgecolors='black', linewidth=1.5)
            elif entry['signal'] == 'SELL':
                self.ax1.scatter(entry['timestamp'], entry['price'], 
                               color='red', marker='v', s=200, 
                               zorder=5, label='Sell Signal', edgecolors='black', linewidth=1.5)
        
        self.ax1.set_ylabel('Price (USD)', fontsize=10)
        self.ax1.grid(True, alpha=0.3)
        self.ax1.legend(loc='upper left')
        self.ax1.tick_params(axis='x', rotation=45)
        
        # Plot 2: MACD
        self.ax2.plot(df.index, macd_line, 'b-', label='MACD Line', linewidth=1.5)
        self.ax2.plot(df.index, macd_signal, 'r-', label='Signal Line', linewidth=1.5)
        self.ax2.bar(df.index, macd_hist, label='Histogram', alpha=0.3, color='gray')
        self.ax2.axhline(y=0, color='black', linestyle='-', alpha=0.3)
        self.ax2.set_ylabel('MACD', fontsize=10)
        self.ax2.grid(True, alpha=0.3)
        self.ax2.legend(loc='upper left')
        self.ax2.tick_params(axis='x', rotation=45)
        
        # Plot 3: RSI
        self.ax3.plot(df.index, rsi, 'purple', linewidth=1.5, label='RSI')
        self.ax3.axhline(y=70, color='r', linestyle='--', alpha=0.5)
        self.ax3.axhline(y=30, color='g', linestyle='--', alpha=0.5)
        self.ax3.axhline(y=50, color='gray', linestyle=':', alpha=0.3)
        self.ax3.fill_between(df.index, 70, 100, alpha=0.1, color='red')
        self.ax3.fill_between(df.index, 0, 30, alpha=0.1, color='green')
        self.ax3.set_ylabel('RSI', fontsize=10)
        self.ax3.set_xlabel('Time', fontsize=10)
        self.ax3.set_ylim(0, 100)
        self.ax3.grid(True, alpha=0.3)
        self.ax3.legend(loc='upper left')
        self.ax3.tick_params(axis='x', rotation=45)
        
        # Format x-axis for better readability
        for ax in [self.ax1, self.ax2, self.ax3]:
            ax.tick_params(axis='x', labelsize=8)
        
        plt.tight_layout()
    
    def show(self):
        """Start the real-time plot animation."""
        ani = animation.FuncAnimation(
            self.fig, 
            self.animate, 
            interval=1000,  # Update every 1000ms (1 second)
            cache_frame_data=False
        )
        plt.show()


def main():
    """Main application entry point."""
    print("="*60)
    print("ETH-USD Real-Time Trading Strategy Visualization")
    print("="*60)
    print("\nConnecting to Coinbase WebSocket...")
    
    # Initialize Coinbase WebSocket
    coinbase_ws = CoinbaseWebSocket(product_id="ETH-USD")
    coinbase_ws.start()
    
    # Wait for initial data
    print("Waiting for initial data...")
    while len(coinbase_ws.price_data) < 30:
        time.sleep(1)
        print(f"Collected {len(coinbase_ws.price_data)} data points...")
    
    print(f"\n✓ Connected! Collected {len(coinbase_ws.price_data)} initial data points")
    print("\nStarting real-time plot...")
    print("The plot will update every second.")
    print("\nEntry Signal Criteria:")
    print("  • BUY:  MACD crosses above signal line + RSI 30-70 + positive histogram")
    print("  • SELL: MACD crosses below signal line + RSI 30-70 + negative histogram")
    print("\nClose the plot window to exit.")
    print("="*60 + "\n")
    
    # Start plotting
    plotter = RealTimePlotter(coinbase_ws)
    
    try:
        plotter.show()
    except KeyboardInterrupt:
        print("\n\nShutting down...")
    finally:
        coinbase_ws.stop()
        print("WebSocket connection closed.")
        print("Thank you for using ETH-USD Trading Strategy Visualization!")


if __name__ == "__main__":
    main()
