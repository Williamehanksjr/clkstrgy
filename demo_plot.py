#!/usr/bin/env python3
"""
Demo version with simulated ETH-USD data for testing the visualization.
This demonstrates the real-time plotting without requiring live Coinbase connection.
"""

import time
from collections import deque
from datetime import datetime, timedelta

import matplotlib.pyplot as plt
import matplotlib.animation as animation
import numpy as np
import pandas as pd
from ta.momentum import RSIIndicator
from ta.trend import MACD


class SimulatedDataSource:
    """Simulates real-time ETH-USD price data."""
    
    def __init__(self, initial_price=2500.0):
        self.price_data = deque(maxlen=1000)
        self.current_price = initial_price
        self.timestamp = datetime.now()
        self.running = False
        
        # Generate initial historical data
        for i in range(50):
            self.timestamp = datetime.now() - timedelta(seconds=50-i)
            self.current_price += np.random.randn() * 15
            volume = np.random.uniform(0.5, 2.0)
            
            self.price_data.append({
                'timestamp': self.timestamp,
                'price': self.current_price,
                'volume': volume
            })
        
        self.timestamp = datetime.now()
    
    def generate_next_point(self):
        """Generate next simulated data point."""
        # Simulate price movement with trend and randomness
        trend = np.sin(len(self.price_data) / 20) * 5
        random_walk = np.random.randn() * 10
        self.current_price += trend + random_walk
        
        volume = np.random.uniform(0.5, 2.0)
        self.timestamp += timedelta(seconds=1)
        
        self.price_data.append({
            'timestamp': self.timestamp,
            'price': self.current_price,
            'volume': volume
        })
    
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
    
    def __init__(self, data_source):
        self.data_source = data_source
        self.fig, (self.ax1, self.ax2, self.ax3) = plt.subplots(3, 1, figsize=(14, 10))
        self.fig.suptitle('ETH-USD Real-Time Trading Strategy (DEMO MODE)', fontsize=16, fontweight='bold')
        
        # Store entry signals
        self.entry_signals = []
        
        # Configure subplots
        self.ax1.set_ylabel('Price (USD)', fontsize=10)
        self.ax1.grid(True, alpha=0.3)
        
        self.ax2.set_ylabel('MACD', fontsize=10)
        self.ax2.grid(True, alpha=0.3)
        
        self.ax3.set_ylabel('RSI', fontsize=10)
        self.ax3.set_xlabel('Time', fontsize=10)
        self.ax3.grid(True, alpha=0.3)
        
        plt.tight_layout()
    
    def animate(self, frame):
        """Animation function called every second."""
        # Generate next data point
        self.data_source.generate_next_point()
        
        df = self.data_source.get_dataframe()
        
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
        buy_signals = [s for s in self.entry_signals if s['signal'] == 'BUY']
        sell_signals = [s for s in self.entry_signals if s['signal'] == 'SELL']
        
        if buy_signals:
            buy_times = [s['timestamp'] for s in buy_signals]
            buy_prices = [s['price'] for s in buy_signals]
            self.ax1.scatter(buy_times, buy_prices, 
                           color='green', marker='^', s=200, 
                           zorder=5, label='Buy Signal', edgecolors='black', linewidth=1.5)
        
        if sell_signals:
            sell_times = [s['timestamp'] for s in sell_signals]
            sell_prices = [s['price'] for s in sell_signals]
            self.ax1.scatter(sell_times, sell_prices, 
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
        self.ax3.axhline(y=70, color='r', linestyle='--', alpha=0.5, label='Overbought (70)')
        self.ax3.axhline(y=30, color='g', linestyle='--', alpha=0.5, label='Oversold (30)')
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
    print("DEMO MODE - Using Simulated Data")
    print("="*60)
    print("\nInitializing simulated data source...")
    
    # Initialize simulated data source
    data_source = SimulatedDataSource(initial_price=2500.0)
    
    print(f"✓ Initialized with {len(data_source.price_data)} historical data points")
    print("\nStarting real-time plot...")
    print("The plot will update every second with simulated data.")
    print("\nEntry Signal Criteria:")
    print("  • BUY:  MACD crosses above signal line + RSI 30-70 + positive histogram")
    print("  • SELL: MACD crosses below signal line + RSI 30-70 + negative histogram")
    print("\nClose the plot window to exit.")
    print("="*60 + "\n")
    
    # Start plotting
    plotter = RealTimePlotter(data_source)
    
    try:
        plotter.show()
    except KeyboardInterrupt:
        print("\n\nShutting down...")
    finally:
        print("Demo ended.")
        print("Thank you for using ETH-USD Trading Strategy Visualization!")


if __name__ == "__main__":
    main()
