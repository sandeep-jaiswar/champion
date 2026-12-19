"""Strategic options analysis, BSM pricing, backtesting, and walk-forward ML models."""

from champion.options.backtest import (
    OptionsBacktestConfig,
    OptionsBacktestResult,
    compare_strategies,
    run_options_backtest,
)
from champion.options.costs import IndiaOptionsCosts
from champion.options.data import OPTION_FEATURES, UNDERLYING_SPECS, load_options_market_panel
from champion.options.model import (
    OptionsMLConfig,
    OptionsStrategyModel,
    generate_latest_strategic_calls,
    save_options_artifacts,
    score_options_walk_forward,
    train_and_evaluate_options_split,
)
from champion.options.pricing import (
    STRATEGIES,
    STRATEGY_SPECS,
    OptionLeg,
    bsm_greeks,
    bsm_price,
    build_strategy_legs,
    portfolio_greeks,
    strike_for_delta,
)

__all__ = [
    "OPTION_FEATURES",
    "STRATEGIES",
    "STRATEGY_SPECS",
    "UNDERLYING_SPECS",
    "IndiaOptionsCosts",
    "OptionLeg",
    "OptionsBacktestConfig",
    "OptionsBacktestResult",
    "OptionsMLConfig",
    "OptionsStrategyModel",
    "bsm_greeks",
    "bsm_price",
    "build_strategy_legs",
    "compare_strategies",
    "generate_latest_strategic_calls",
    "load_options_market_panel",
    "portfolio_greeks",
    "run_options_backtest",
    "save_options_artifacts",
    "score_options_walk_forward",
    "strike_for_delta",
    "train_and_evaluate_options_split",
]
