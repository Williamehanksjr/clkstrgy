# clkstrgy - Real-Time ETH-USD Trading Strategy

A real-time cryptocurrency trading strategy visualization tool that fetches live ETH-USD data from Coinbase and identifies entry signals using MACD (Moving Average Convergence Divergence) and RSI (Relative Strength Index) technical indicators.

## Features

- **Real-Time Data**: Fetches live ETH-USD price data from Coinbase WebSocket API
- **Technical Indicators**: 
  - MACD (Moving Average Convergence Divergence)
  - RSI (Relative Strength Index)
  - Volume tracking
- **Entry Signal Detection**: Automatically identifies and marks buy/sell signals on the chart
- **Live Visualization**: Updates the plot every second with three synchronized charts:
  - Price chart with entry signal markers
  - MACD with signal line and histogram
  - RSI with overbought/oversold zones

## Entry Signal Criteria

### Buy Signal
- MACD line crosses **above** the signal line (bullish crossover)
- RSI is between 30 and 70 (not in extreme zones)
- MACD histogram is positive

### Sell Signal
- MACD line crosses **below** the signal line (bearish crossover)
- RSI is between 30 and 70 (not in extreme zones)
- MACD histogram is negative

## Installation

1. Clone the repository:
```bash
git clone https://github.com/Williamehanksjr/clkstrgy.git
cd clkstrgy
```

2. Install dependencies:
```bash
pip install -r requirements.txt
```

## Usage

Run the real-time plotting application:

```bash
python realtime_plot.py
```

The application will:
1. Connect to Coinbase WebSocket
2. Collect initial data points (30+ samples)
3. Display a live-updating chart with three panels
4. Mark buy signals with green upward triangles (▲)
5. Mark sell signals with red downward triangles (▼)
6. Print alerts to console when signals are detected

Close the plot window or press `Ctrl+C` to exit.

## Requirements

- Python 3.7+
- websocket-client
- matplotlib
- numpy
- pandas
- ta (Technical Analysis library)

See `requirements.txt` for specific versions.

## Chart Layout

The visualization displays three synchronized charts:

1. **Top Panel**: ETH-USD price with buy/sell signal markers
2. **Middle Panel**: MACD indicator with signal line and histogram
3. **Bottom Panel**: RSI with overbought (70) and oversold (30) levels

All charts update in real-time every second.

## Technical Details

- **MACD Parameters**: Fast=12, Slow=26, Signal=9 (standard settings)
- **RSI Parameters**: Period=14 (standard setting)
- **Data Buffer**: Stores last 1000 data points
- **Update Interval**: 1 second
- **Data Source**: Coinbase WebSocket (wss://ws-feed.exchange.coinbase.com)

## License

MIT License

## Contributing

Contributions are welcome! Please feel free to submit a Pull Request.
