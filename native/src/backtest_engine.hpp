#pragma once

#include <cstddef>
#include <string>
#include <vector>

namespace champion::backtest {

// A single chronologically ordered OHLC bar. Volume is optional and is not
// used by the SMA strategy, but keeping it here makes the type useful to the
// chart and future strategy implementations.
struct Bar {
    std::string timestamp;
    double open{};
    double high{};
    double low{};
    double close{};
    double volume{};
};

struct BacktestConfig {
    int fast_window{9};
    int slow_window{21};

    double initial_capital{100000.0};
    // Fraction of available cash to commit on each long entry. Fractional
    // units are allowed because lot-size rules are data/source specific.
    double position_fraction{1.0};

    // Rates are expressed in basis points. For example, 10.0 is 0.10%.
    double commission_bps{0.0};
    double slippage_bps{0.0};

    // A forced close at the final bar's close makes the reported result
    // realizable and is not a strategy signal. Strategy orders themselves
    // always fill on the next bar's open.
    bool liquidate_at_end{true};

    // Used for annualized Sharpe/Sortino and CAGR. 252 is appropriate for
    // daily US/Indian equity bars; callers should change it for other bars.
    double annualization_factor{252.0};
};

enum class Signal {
    None,
    EnterLong,
    ExitLong,
};

// A completed long-only round trip. Gross P&L is based on raw market prices;
// net P&L subtracts commissions and explicit slippage costs.
struct Trade {
    std::size_t entry_bar_index{};
    std::size_t exit_bar_index{};
    std::size_t entry_signal_bar_index{};
    std::size_t exit_signal_bar_index{};
    std::string entry_timestamp;
    std::string exit_timestamp;

    double quantity{};
    double entry_raw_price{};
    double entry_fill_price{};
    double exit_raw_price{};
    double exit_fill_price{};

    double gross_pnl{};
    double entry_fees{};
    double exit_fees{};
    double entry_slippage{};
    double exit_slippage{};
    double total_fees{};
    double total_slippage{};
    double net_pnl{};
    // Net P&L divided by the raw entry notional, in percent.
    double return_pct{};
};

// One mark-to-market observation per input bar. drawdown and drawdown_pct are
// negative while below the running equity high-water mark.
struct EquityPoint {
    std::size_t bar_index{};
    std::string timestamp;
    double close{};
    double fast_sma{};
    double slow_sma{};
    Signal signal{Signal::None};

    double cash{};
    double position_quantity{};
    double market_value{};
    double equity{};
    double drawdown{};
    double drawdown_pct{};
};

struct SummaryMetrics {
    double initial_capital{};
    double final_equity{};
    double total_return_pct{};
    double cagr_pct{};

    // These are positive magnitudes, while EquityPoint::drawdown_pct is
    // negative at a drawdown point.
    double max_drawdown{};
    double max_drawdown_pct{};

    double sharpe_ratio{};
    double sortino_ratio{};
    double exposure_pct{};

    std::size_t total_trades{};
    std::size_t winning_trades{};
    std::size_t losing_trades{};
    double win_rate_pct{};
    double profit_factor{};
    double gross_profit{};
    double gross_loss{};
    // Gross profit/loss are the sums of positive/negative net trade P&L,
    // respectively, so profit_factor remains cost-aware.
    double total_fees{};
    double total_slippage{};
};

struct BacktestResult {
    SummaryMetrics summary;
    std::vector<EquityPoint> equity_curve;
    std::vector<Trade> trades;
};

// Runs a deterministic, long-only fast/slow SMA crossover backtest.
//
// Signals are evaluated after each bar closes. A buy or sell signal created on
// bar i is filled at bar i + 1's open, with slippage applied against the
// strategy. No order is created when i is the final bar because no next-bar
// fill exists. Invalid configuration or OHLC data throws std::invalid_argument.
BacktestResult run_sma_crossover(const std::vector<Bar>& bars,
                                  const BacktestConfig& config = {});

} // namespace champion::backtest
