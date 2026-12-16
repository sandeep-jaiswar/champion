#include "backtest_engine.hpp"

#include <cassert>
#include <cstdio>
#include <cmath>
#include <stdexcept>
#include <vector>

using champion::backtest::BacktestConfig;
using champion::backtest::Bar;
using champion::backtest::run_sma_crossover;

int main() {
    const std::vector<Bar> bars{
        {"2026-01-01", 10, 10, 10, 10, 100},
        {"2026-01-02", 10, 10, 10, 10, 100},
        {"2026-01-03", 10, 10, 10, 10, 100},
        {"2026-01-04", 10, 11, 10, 11, 100},
        {"2026-01-05", 14, 14, 13, 13, 100},
        {"2026-01-06", 12, 12, 11, 11, 100},
        {"2026-01-07", 10, 10, 9, 9, 100},
        {"2026-01-08", 9, 9, 8, 8, 100},
    };

    BacktestConfig config;
    config.fast_window = 2;
    config.slow_window = 3;
    config.initial_capital = 1000.0;
    config.commission_bps = 0.0;
    config.slippage_bps = 0.0;

    const auto result = run_sma_crossover(bars, config);
    assert(result.equity_curve.size() == bars.size());
    if (result.summary.total_trades != 1) {
        std::printf("unexpected trades: %zu\\n", result.summary.total_trades);
        return 2;
    }
    assert(result.trades.front().entry_bar_index == 4);
    assert(result.trades.front().entry_raw_price == 14.0);
    assert(result.trades.front().exit_bar_index == 7);
    assert(result.equity_curve.back().equity < config.initial_capital);

    bool rejected = false;
    try {
        config.fast_window = 0;
        (void)run_sma_crossover(bars, config);
    } catch (const std::invalid_argument&) {
        rejected = true;
    }
    assert(rejected);

    auto invalid = bars;
    invalid[2].open = 100;
    rejected = false;
    try {
        (void)run_sma_crossover(invalid, BacktestConfig{});
    } catch (const std::invalid_argument&) {
        rejected = true;
    }
    assert(rejected);
    return 0;
}
