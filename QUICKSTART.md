# ETH-USD Real-Time Trading Strategy - Quick Start Guide

## Overview
This guide will help you get started with the ETH-USD real-time trading strategy visualization tool.

## What You'll See

The application displays three synchronized charts that update every second:

### 1. Price Chart (Top Panel)
- **Blue line**: Real-time ETH-USD price
- **Green triangles (▲)**: Buy signals
- **Red triangles (▼)**: Sell signals
- Shows current price in the corner

### 2. MACD Chart (Middle Panel)
- **Blue line**: MACD line (fast EMA - slow EMA)
- **Red line**: Signal line (EMA of MACD)
- **Gray bars**: MACD histogram (MACD - Signal)
- Crossovers indicate potential trend changes

### 3. RSI Chart (Bottom Panel)
- **Purple line**: RSI value (0-100)
- **Red shaded area**: Overbought zone (>70)
- **Green shaded area**: Oversold zone (<30)
- **Dashed lines**: Key levels at 30, 50, 70

## Installation Steps

1. **Clone the repository**:
   ```bash
   git clone https://github.com/Williamehanksjr/clkstrgy.git
   cd clkstrgy
   ```

2. **Install Python dependencies**:
   ```bash
   pip install -r requirements.txt
   ```

3. **Run the application**:
   
   For **live data** from Coinbase:
   ```bash
   python realtime_plot.py
   ```
   
   For **demo mode** with simulated data:
   ```bash
   python demo_plot.py
   ```

## How It Works

### Entry Signal Detection

The system automatically detects trading opportunities based on:

#### Buy Signal Criteria (Green ▲)
1. MACD line crosses **above** the signal line (bullish crossover)
2. RSI is between 30 and 70 (not in extreme zones)
3. MACD histogram turns positive

This suggests upward momentum is beginning.

#### Sell Signal Criteria (Red ▼)
1. MACD line crosses **below** the signal line (bearish crossover)
2. RSI is between 30 and 70 (not in extreme zones)
3. MACD histogram turns negative

This suggests downward momentum is beginning.

### When Signals Are Detected

When a buy or sell signal is detected, the system will:
- Mark it on the price chart with a colored triangle
- Print an alert to the console with details:
  - Signal type (BUY/SELL)
  - Timestamp
  - Current price
  - RSI value
  - MACD value

## Example Console Output

```
==================================================
🚨 BUY SIGNAL DETECTED!
Time: 2026-02-19 01:56:45.123456
Price: $2543.67
RSI: 45.23
MACD: 3.4567
==================================================
```

## Understanding the Indicators

### MACD (Moving Average Convergence Divergence)
- Measures momentum and trend direction
- When MACD line crosses above signal line → bullish
- When MACD line crosses below signal line → bearish
- Histogram shows the strength of the trend

### RSI (Relative Strength Index)
- Measures price momentum (0-100)
- RSI > 70 → Overbought (may reverse down)
- RSI < 30 → Oversold (may reverse up)
- RSI = 50 → Neutral

### Why We Use Both
- MACD confirms trend direction
- RSI prevents entries at extreme levels
- Together they provide more reliable signals

## Tips for Use

1. **Initial Data Collection**: The app needs 30+ data points before displaying charts (about 30 seconds)

2. **Signal Confirmation**: Wait for the signal marker to appear on the chart before acting

3. **False Signals**: Not all signals will be profitable. This is a technical analysis tool, not financial advice.

4. **Demo Mode**: Use `demo_plot.py` to familiarize yourself with the interface without using real data

5. **Performance**: The application updates every second, so close other CPU-intensive applications for smooth performance

## Troubleshooting

### WebSocket Connection Issues
- Check your internet connection
- Verify Coinbase API is accessible
- Try the demo mode if live connection fails

### Matplotlib Display Issues
- Make sure you have a display environment
- Try different matplotlib backends if needed
- Use demo mode to test

### Slow Performance
- Reduce the data buffer size in the code if needed
- Close other resource-intensive applications
- Ensure you have sufficient RAM

## Technical Parameters

- **MACD Parameters**: Fast=12, Slow=26, Signal=9
- **RSI Period**: 14
- **Update Interval**: 1 second
- **Data Buffer**: 1000 data points (rolling window)
- **Minimum Data Points**: 26 (for MACD calculation)

## Next Steps

1. Run the demo mode to see how it works
2. Switch to live mode when comfortable
3. Observe patterns over time
4. Consider combining with other analysis tools
5. Always do your own research before trading

## Disclaimer

This tool is for educational and informational purposes only. It is not financial advice. Cryptocurrency trading involves substantial risk. Always conduct your own research and consult with financial professionals before making investment decisions.

## Support

For issues or questions, please open an issue on the GitHub repository.
