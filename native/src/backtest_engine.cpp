#include "backtest_engine.hpp"

#include <algorithm>
#include <cmath>
#include <limits>
#include <numeric>
#include <optional>
#include <stdexcept>
#include <utility>

namespace champion::backtest {
namespace {

constexpr double kBasisPoints = 10000.0;
constexpr double kEpsilon = 1e-12;

struct PendingOrder {
    Signal side{Signal::None};
    std::size_t signal_bar_index{};
};

double rate_from_bps(const double bps) {
    return bps / kBasisPoints;
}

void validate_config(const BacktestConfig& config) {
    if (config.fast_window <= 0 || config.slow_window <= 0 ||
        config.fast_window >= config.slow_window) {
        throw std::invalid_argument("SMA windows must be positive and fast_window < slow_window");
    }
    if (!std::isfinite(config.initial_capital) || config.initial_capital <= 0.0) {
        throw std::invalid_argument("initial_capital must be finite and positive");
    }
    if (!std::isfinite(config.position_fraction) || config.position_fraction <= 0.0 ||
        config.position_fraction > 1.0) {
        throw std::invalid_argument("position_fraction must be in (0, 1]");
    }
    if (!std::isfinite(config.commission_bps) || config.commission_bps < 0.0 ||
        !std::isfinite(config.slippage_bps) || config.slippage_bps < 0.0) {
        throw std::invalid_argument("commission_bps and slippage_bps must be finite and non-negative");
    }
    if (!std::isfinite(config.annualization_factor) || config.annualization_factor <= 0.0) {
        throw std::invalid_argument("annualization_factor must be finite and positive");
    }
}

void validate_bars(const std::vector<Bar>& bars) {
    for (const Bar& bar : bars) {
        const bool finite = std::isfinite(bar.open) && std::isfinite(bar.high) &&
                             std::isfinite(bar.low) && std::isfinite(bar.close) &&
                             std::isfinite(bar.volume);
        if (!finite || bar.open <= 0.0 || bar.high <= 0.0 || bar.low <= 0.0 ||
            bar.close <= 0.0 || bar.volume < 0.0 || bar.high < bar.low ||
            bar.open > bar.high || bar.open < bar.low || bar.close > bar.high ||
            bar.close < bar.low) {
            throw std::invalid_argument("bars contain invalid OHLCV values");
        }
    }
}

std::vector<double> simple_moving_average(const std::vector<Bar>& bars,
                                          const int window) {
    const double nan = std::numeric_limits<double>::quiet_NaN();
    std::vector<double> result(bars.size(), nan);
    double sum = 0.0;

    for (std::size_t i = 0; i < bars.size(); ++i) {
        sum += bars[i].close;
        if (i >= static_cast<std::size_t>(window)) {
            sum -= bars[i - static_cast<std::size_t>(window)].close;
        }
        if (i + 1 >= static_cast<std::size_t>(window)) {
            result[i] = sum / static_cast<double>(window);
        }
    }
    return result;
}

double standard_deviation(const std::vector<double>& values) {
    if (values.size() < 2) return 0.0;
    const double mean = std::accumulate(values.begin(), values.end(), 0.0) /
                        static_cast<double>(values.size());
    double squared = 0.0;
    for (const double value : values) {
        const double difference = value - mean;
        squared += difference * difference;
    }
    return std::sqrt(squared / static_cast<double>(values.size() - 1));
}

void update_drawdown(EquityPoint& point, double& high_water_mark) {
    high_water_mark = std::max(high_water_mark, point.equity);
    point.drawdown = point.equity - high_water_mark;
    point.drawdown_pct = high_water_mark > kEpsilon
                             ? point.drawdown / high_water_mark * 100.0
                             : 0.0;
}

} // namespace

BacktestResult run_sma_crossover(const std::vector<Bar>& bars,
                                 const BacktestConfig& config) {
    validate_config(config);
    validate_bars(bars);

    BacktestResult result;
    result.summary.initial_capital = config.initial_capital;
    if (bars.empty()) {
        result.summary.final_equity = config.initial_capital;
        return result;
    }

    const std::vector<double> fast_sma = simple_moving_average(bars, config.fast_window);
    const std::vector<double> slow_sma = simple_moving_average(bars, config.slow_window);
    const double commission_rate = rate_from_bps(config.commission_bps);
    const double slippage_rate = rate_from_bps(config.slippage_bps);

    double cash = config.initial_capital;
    double position_quantity = 0.0;
    double high_water_mark = config.initial_capital;
    std::size_t exposure_bars = 0;
    std::vector<double> period_returns;
    period_returns.reserve(bars.size() > 1 ? bars.size() - 1 : 0);

    bool has_open_trade = false;
    Trade open_trade;
    std::optional<PendingOrder> pending_order;

    const auto execute_buy = [&](const std::size_t fill_index,
                                 const std::size_t signal_index) {
        const Bar& bar = bars[fill_index];
        const double fill_price = bar.open * (1.0 + slippage_rate);
        const double fee_per_unit = fill_price * commission_rate;
        const double spend = cash * config.position_fraction;
        const double quantity = spend / (fill_price + fee_per_unit);
        if (quantity <= kEpsilon) return;

        const double entry_fees = quantity * fee_per_unit;
        const double entry_slippage = quantity * (fill_price - bar.open);
        cash -= quantity * fill_price + entry_fees;
        position_quantity = quantity;

        open_trade = {};
        open_trade.entry_bar_index = fill_index;
        open_trade.entry_signal_bar_index = signal_index;
        open_trade.entry_timestamp = bar.timestamp;
        open_trade.quantity = quantity;
        open_trade.entry_raw_price = bar.open;
        open_trade.entry_fill_price = fill_price;
        open_trade.entry_fees = entry_fees;
        open_trade.entry_slippage = entry_slippage;
        has_open_trade = true;
    };

    const auto execute_sell = [&](const std::size_t fill_index,
                                  const std::size_t signal_index,
                                  const double raw_price) {
        if (!has_open_trade || position_quantity <= kEpsilon) return;

        const Bar& bar = bars[fill_index];
        const double fill_price = raw_price * (1.0 - slippage_rate);
        const double exit_fees = position_quantity * fill_price * commission_rate;
        const double exit_slippage = position_quantity * (raw_price - fill_price);
        cash += position_quantity * fill_price - exit_fees;

        open_trade.exit_bar_index = fill_index;
        open_trade.exit_signal_bar_index = signal_index;
        open_trade.exit_timestamp = bar.timestamp;
        open_trade.exit_raw_price = raw_price;
        open_trade.exit_fill_price = fill_price;
        open_trade.exit_fees = exit_fees;
        open_trade.exit_slippage = exit_slippage;
        open_trade.gross_pnl =
            position_quantity * (open_trade.exit_raw_price - open_trade.entry_raw_price);
        open_trade.total_fees = open_trade.entry_fees + open_trade.exit_fees;
        open_trade.total_slippage = open_trade.entry_slippage + open_trade.exit_slippage;
        open_trade.net_pnl = open_trade.gross_pnl - open_trade.total_fees - open_trade.total_slippage;
        const double entry_notional = open_trade.entry_raw_price * position_quantity;
        open_trade.return_pct = entry_notional > kEpsilon
                                    ? open_trade.net_pnl / entry_notional * 100.0
                                    : 0.0;
        result.trades.push_back(open_trade);
        position_quantity = 0.0;
        has_open_trade = false;
    };

    result.equity_curve.reserve(bars.size());
    for (std::size_t i = 0; i < bars.size(); ++i) {
        const Bar& bar = bars[i];

        if (pending_order.has_value() && pending_order->side == Signal::EnterLong) {
            execute_buy(i, pending_order->signal_bar_index);
        } else if (pending_order.has_value() && pending_order->side == Signal::ExitLong) {
            execute_sell(i, pending_order->signal_bar_index, bar.open);
        }
        pending_order.reset();
        const bool held_during_bar = position_quantity > kEpsilon;

        Signal signal = Signal::None;
        if (i > 0 && std::isfinite(fast_sma[i - 1]) && std::isfinite(slow_sma[i - 1]) &&
            std::isfinite(fast_sma[i]) && std::isfinite(slow_sma[i])) {
            if (!has_open_trade && fast_sma[i - 1] <= slow_sma[i - 1] &&
                fast_sma[i] > slow_sma[i]) {
                signal = Signal::EnterLong;
            } else if (has_open_trade && fast_sma[i - 1] >= slow_sma[i - 1] &&
                       fast_sma[i] < slow_sma[i]) {
                signal = Signal::ExitLong;
            }
        }

        // There is no legal next-bar fill after the final input bar.
        if (signal != Signal::None && i + 1 < bars.size()) {
            pending_order = PendingOrder{signal, i};
        }

        // End-of-test liquidation is deliberately performed at the last
        // close, after the final normal mark, so no close signal is lookahead.
        if (i + 1 == bars.size() && config.liquidate_at_end && has_open_trade) {
            execute_sell(i, i, bar.close);
        }

        EquityPoint point;
        point.bar_index = i;
        point.timestamp = bar.timestamp;
        point.close = bar.close;
        point.fast_sma = fast_sma[i];
        point.slow_sma = slow_sma[i];
        point.signal = signal;
        point.cash = cash;
        point.position_quantity = position_quantity;
        point.market_value = position_quantity * bar.close;
        point.equity = point.cash + point.market_value;
        update_drawdown(point, high_water_mark);
        if (held_during_bar) ++exposure_bars;
        if (!result.equity_curve.empty()) {
            const double previous_equity = result.equity_curve.back().equity;
            if (previous_equity > kEpsilon) {
                period_returns.push_back(point.equity / previous_equity - 1.0);
            }
        }
        result.equity_curve.push_back(std::move(point));
    }

    SummaryMetrics& summary = result.summary;
    summary.final_equity = result.equity_curve.back().equity;
    summary.total_return_pct = (summary.final_equity / summary.initial_capital - 1.0) * 100.0;
    if (bars.size() > 1 && summary.final_equity > 0.0) {
        const double periods = static_cast<double>(bars.size() - 1);
        summary.cagr_pct =
            (std::pow(summary.final_equity / summary.initial_capital,
                      config.annualization_factor / periods) - 1.0) * 100.0;
    }

    for (const EquityPoint& point : result.equity_curve) {
        summary.max_drawdown = std::max(summary.max_drawdown, -point.drawdown);
        summary.max_drawdown_pct = std::max(summary.max_drawdown_pct, -point.drawdown_pct);
    }

    const double return_stddev = standard_deviation(period_returns);
    if (return_stddev > kEpsilon) {
        const double mean_return = std::accumulate(period_returns.begin(), period_returns.end(), 0.0) /
                                   static_cast<double>(period_returns.size());
        summary.sharpe_ratio = mean_return / return_stddev * std::sqrt(config.annualization_factor);
    }

    double downside_squared = 0.0;
    std::size_t downside_count = 0;
    for (const double period_return : period_returns) {
        if (period_return < 0.0) {
            downside_squared += period_return * period_return;
            ++downside_count;
        }
    }
    if (downside_count > 0) {
        const double downside_deviation = std::sqrt(downside_squared / static_cast<double>(downside_count));
        if (downside_deviation > kEpsilon) {
            const double mean_return = period_returns.empty()
                                           ? 0.0
                                           : std::accumulate(period_returns.begin(), period_returns.end(), 0.0) /
                                                 static_cast<double>(period_returns.size());
            summary.sortino_ratio = mean_return / downside_deviation * std::sqrt(config.annualization_factor);
        }
    }

    summary.exposure_pct = static_cast<double>(exposure_bars) /
                           static_cast<double>(result.equity_curve.size()) * 100.0;
    summary.total_trades = result.trades.size();
    for (const Trade& trade : result.trades) {
        if (trade.net_pnl > kEpsilon) {
            ++summary.winning_trades;
            summary.gross_profit += trade.net_pnl;
        } else if (trade.net_pnl < -kEpsilon) {
            ++summary.losing_trades;
            summary.gross_loss += -trade.net_pnl;
        }
        summary.total_fees += trade.total_fees;
        summary.total_slippage += trade.total_slippage;
    }
    if (summary.total_trades > 0) {
        summary.win_rate_pct = static_cast<double>(summary.winning_trades) /
                               static_cast<double>(summary.total_trades) * 100.0;
    }
    if (summary.gross_loss > kEpsilon) {
        summary.profit_factor = summary.gross_profit / summary.gross_loss;
    }

    return result;
}

} // namespace champion::backtest
