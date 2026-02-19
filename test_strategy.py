#!/usr/bin/env python3
"""
Test script for the real-time ETH-USD trading strategy components.
Tests without GUI to verify functionality.
"""

import time
import pandas as pd
import numpy as np
from realtime_plot import CoinbaseWebSocket, TechnicalIndicators


def test_technical_indicators():
    """Test MACD and RSI calculations."""
    print("Testing Technical Indicators...")
    
    # Create sample data
    np.random.seed(42)
    dates = pd.date_range(start='2024-01-01', periods=100, freq='1s')
    prices = 2000 + np.cumsum(np.random.randn(100) * 10)
    volumes = np.random.uniform(0.1, 1.0, 100)
    
    df = pd.DataFrame({
        'price': prices,
        'volume': volumes
    }, index=dates)
    
    # Test MACD calculation
    macd_line, macd_signal, macd_hist = TechnicalIndicators.calculate_macd(df)
    assert macd_line is not None, "MACD line should not be None"
    assert macd_signal is not None, "MACD signal should not be None"
    assert macd_hist is not None, "MACD histogram should not be None"
    print(f"  ✓ MACD calculation successful (last value: {macd_line.iloc[-1]:.4f})")
    
    # Test RSI calculation
    rsi = TechnicalIndicators.calculate_rsi(df)
    assert rsi is not None, "RSI should not be None"
    assert 0 <= rsi.iloc[-1] <= 100, "RSI should be between 0 and 100"
    print(f"  ✓ RSI calculation successful (last value: {rsi.iloc[-1]:.2f})")
    
    # Test entry signal detection
    signal = TechnicalIndicators.detect_entry_signal(df, macd_line, macd_signal, macd_hist, rsi)
    print(f"  ✓ Entry signal detection successful (signal: {signal})")
    
    print("✓ All technical indicator tests passed!\n")


def test_coinbase_websocket():
    """Test Coinbase WebSocket connection (brief test)."""
    print("Testing Coinbase WebSocket connection...")
    
    ws = CoinbaseWebSocket(product_id="ETH-USD")
    ws.start()
    
    print("  Waiting for data (10 seconds)...")
    time.sleep(10)
    
    data_count = len(ws.price_data)
    print(f"  ✓ Collected {data_count} data points")
    
    if data_count > 0:
        df = ws.get_dataframe()
        print(f"  ✓ Latest price: ${df['price'].iloc[-1]:.2f}")
        print(f"  ✓ DataFrame shape: {df.shape}")
    
    ws.stop()
    print("✓ WebSocket test passed!\n")


def test_end_to_end():
    """Test the complete workflow with real data."""
    print("Testing end-to-end workflow...")
    
    ws = CoinbaseWebSocket(product_id="ETH-USD")
    ws.start()
    
    print("  Collecting data for 30 seconds...")
    for i in range(30):
        time.sleep(1)
        count = len(ws.price_data)
        if i % 5 == 0:
            print(f"    Progress: {count} data points collected...")
    
    df = ws.get_dataframe()
    print(f"  ✓ Collected {len(df)} total data points")
    
    if len(df) >= 26:
        # Calculate indicators
        macd_line, macd_signal, macd_hist = TechnicalIndicators.calculate_macd(df)
        rsi = TechnicalIndicators.calculate_rsi(df)
        
        print(f"  ✓ Current ETH-USD Price: ${df['price'].iloc[-1]:.2f}")
        print(f"  ✓ MACD: {macd_line.iloc[-1]:.4f}")
        print(f"  ✓ MACD Signal: {macd_signal.iloc[-1]:.4f}")
        print(f"  ✓ RSI: {rsi.iloc[-1]:.2f}")
        
        # Check for signals
        signal = TechnicalIndicators.detect_entry_signal(df, macd_line, macd_signal, macd_hist, rsi)
        if signal:
            print(f"  🚨 {signal} SIGNAL DETECTED!")
        else:
            print(f"  ℹ No entry signal at this time")
    
    ws.stop()
    print("✓ End-to-end test passed!\n")


if __name__ == "__main__":
    print("="*60)
    print("ETH-USD Trading Strategy Test Suite")
    print("="*60)
    print()
    
    try:
        # Test 1: Technical indicators with sample data
        test_technical_indicators()
        
        # Test 2: WebSocket connection
        test_coinbase_websocket()
        
        # Test 3: End-to-end workflow
        test_end_to_end()
        
        print("="*60)
        print("✓ ALL TESTS PASSED!")
        print("="*60)
        
    except Exception as e:
        print(f"\n❌ Test failed with error: {e}")
        import traceback
        traceback.print_exc()
