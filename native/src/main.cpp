#define WIN32_LEAN_AND_MEAN
#include <windows.h>
#include <winhttp.h>

#undef min
#undef max

#include <algorithm>
#include <atomic>
#include <cctype>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <future>
#include <mutex>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <vector>

#include <GLFW/glfw3.h>
#include <imgui.h>
#include <backends/imgui_impl_glfw.h>
#include <backends/imgui_impl_opengl3.h>
#include <implot.h>
#include <nlohmann/json.hpp>
#include "backtest_engine.hpp"
#include "design_system.hpp"

#define STB_IMAGE_IMPLEMENTATION
#include <stb_image.h>

using json = nlohmann::json;

namespace {

struct Bar {
    std::string date;
    double open{};
    double high{};
    double low{};
    double close{};
    double volume{};
};

struct Trade {
    std::string entry_date;
    std::string exit_date;
    double entry_price{};
    double exit_price{};
    double return_pct{};
};

struct ResearchEvent {
    std::string date;
    std::string type;
    std::string detail;
};

struct SavedExperiment {
    std::string name;
    std::string symbol;
    int fast{9};
    int slow{21};
    int date_range_days{365};
    double initial_capital{100000.0};
    double position_fraction{1.0};
    double commission_bps{10.0};
    double slippage_bps{5.0};
    double total_return_pct{};
    double max_drawdown_pct{};
    double sharpe_ratio{};
};

enum class DataState { Loading, Ready, NoData, Error, Maintenance };
enum class Screen { Chart, StrategyTester, Trades, Research };

struct QueryResult {
    bool ok{false};
    std::string error;
    std::vector<Bar> bars;
    std::vector<ResearchEvent> events;
};

struct AppState {
    Screen screen{Screen::Chart};
    DataState data_state{DataState::Loading};
    std::string symbol{"RELIANCE"};
    char symbol_input[64]{"RELIANCE"};
    int timeframe_index{0};
    int date_range_days{365};
    bool show_diagnostics{false};
    std::string error_message;
    std::vector<Bar> bars;
    std::vector<ResearchEvent> events;
    std::future<QueryResult> pending;
    std::uint64_t request_id{0};
    int fast{9};
    int slow{21};
    double initial_capital{100000.0};
    double position_fraction{1.0};
    double commission_bps{10.0};
    double slippage_bps{5.0};
    bool show_strategy_config{true};
    bool show_research_context{true};
    bool show_fast_ma{true};
    bool show_slow_ma{true};
    bool show_volume{true};
    bool show_draw_tools{false};
    bool replay_mode{false};
    bool alert_armed{false};
    std::string chart_notice;
    char experiment_name[96]{"SMA crossover study"};
    std::vector<SavedExperiment> saved_experiments;
    std::string last_query_error;
};

bool maintenance_enabled() {
    if (const char* value = std::getenv("CHAMPION_MAINTENANCE")) {
        return std::string_view(value) == "1" || std::string_view(value) == "true";
    }
    return false;
}

std::string sql_identifier(const char* name, const char* fallback) {
    const std::string value = std::getenv(name) ? std::getenv(name) : fallback;
    if (value.empty() || !std::all_of(value.begin(), value.end(), [](unsigned char c) { return std::isalnum(c) || c == '_'; })) return fallback;
    return value;
}

std::string sql_literal(std::string value) {
    std::string escaped;
    escaped.reserve(value.size() + 4);
    for (const char c : value) {
        if (c == '\'') escaped += "''";
        else escaped += c;
    }
    return escaped;
}

std::filesystem::path experiment_store_path() {
    return std::filesystem::current_path() / "champion_experiments.json";
}

void load_experiments(AppState& state) {
    std::ifstream input(experiment_store_path());
    if (!input) return;
    try {
        const json stored = json::parse(input);
        if (!stored.is_array()) return;
        for (const auto& item : stored) {
            SavedExperiment experiment;
            experiment.name = item.value("name", "Untitled experiment");
            experiment.symbol = item.value("symbol", "");
            experiment.fast = item.value("fast", 9);
            experiment.slow = item.value("slow", 21);
            experiment.date_range_days = item.value("date_range_days", 365);
            experiment.initial_capital = item.value("initial_capital", 100000.0);
            experiment.position_fraction = item.value("position_fraction", 1.0);
            experiment.commission_bps = item.value("commission_bps", 10.0);
            experiment.slippage_bps = item.value("slippage_bps", 5.0);
            experiment.total_return_pct = item.value("total_return_pct", 0.0);
            experiment.max_drawdown_pct = item.value("max_drawdown_pct", 0.0);
            experiment.sharpe_ratio = item.value("sharpe_ratio", 0.0);
            if (!experiment.name.empty()) state.saved_experiments.push_back(std::move(experiment));
        }
    } catch (const std::exception&) {
        // A corrupt local experiment file must never prevent market research.
    }
}

void persist_experiments(const AppState& state) {
    json stored = json::array();
    for (const auto& experiment : state.saved_experiments) {
        stored.push_back({
            {"name", experiment.name}, {"symbol", experiment.symbol},
            {"fast", experiment.fast}, {"slow", experiment.slow},
            {"date_range_days", experiment.date_range_days},
            {"initial_capital", experiment.initial_capital},
            {"position_fraction", experiment.position_fraction},
            {"commission_bps", experiment.commission_bps},
            {"slippage_bps", experiment.slippage_bps},
            {"total_return_pct", experiment.total_return_pct},
            {"max_drawdown_pct", experiment.max_drawdown_pct},
            {"sharpe_ratio", experiment.sharpe_ratio}
        });
    }
    std::ofstream output(experiment_store_path());
    if (output) output << stored.dump(2);
}

std::vector<Trade> crossover_trades(const std::vector<Bar>& bars, int fast_window, int slow_window) {
    std::vector<Trade> trades;
    if (bars.size() < 2 || fast_window >= slow_window) return trades;
    bool in_position = false;
    Trade open;
    for (std::size_t i = 1; i < bars.size(); ++i) {
        const auto average = [&](std::size_t window, std::size_t index) {
            const std::size_t begin = index >= window ? index - window + 1 : 0;
            double total = 0.0;
            for (std::size_t j = begin; j <= index; ++j) total += bars[j].close;
            return total / static_cast<double>(index - begin + 1);
        };
        const double fast_previous = average(static_cast<std::size_t>(fast_window), i - 1);
        const double slow_previous = average(static_cast<std::size_t>(slow_window), i - 1);
        const double fast_current = average(static_cast<std::size_t>(fast_window), i);
        const double slow_current = average(static_cast<std::size_t>(slow_window), i);
        if (!in_position && fast_previous <= slow_previous && fast_current > slow_current) {
            open = {bars[i].date, {}, bars[i].close, 0.0, 0.0};
            in_position = true;
        } else if (in_position && fast_previous >= slow_previous && fast_current < slow_current) {
            open.exit_date = bars[i].date;
            open.exit_price = bars[i].close;
            open.return_pct = open.exit_price / open.entry_price - 1.0;
            trades.push_back(open);
            in_position = false;
        }
    }
    if (in_position) {
        open.exit_date = bars.back().date;
        open.exit_price = bars.back().close;
        open.return_pct = open.exit_price / open.entry_price - 1.0;
        trades.push_back(open);
    }
    return trades;
}

std::string endpoint() {
    // Resolve once per process. Do not spawn a WSL shell for every query.
    static const std::string resolved_endpoint = [] {
        if (const char* value = std::getenv("CHAMPION_CLICKHOUSE_URL")) return std::string(value);
        // WSL2's Windows localhost forwarding can change after a restart. Use
        // the current Ubuntu address when no explicit endpoint was supplied.
        FILE* pipe = _popen("wsl.exe -d Ubuntu -- hostname -I", "r");
        if (pipe) {
            char buffer[256]{};
            if (std::fgets(buffer, sizeof(buffer), pipe)) {
                _pclose(pipe);
                std::string address(buffer);
                const auto first_space = address.find_first_of(" \t\r\n");
                address.resize(first_space == std::string::npos ? address.size() : first_space);
                const bool valid_ipv4 = !address.empty() &&
                    std::all_of(address.begin(), address.end(), [](unsigned char c) { return std::isdigit(c) || c == '.'; });
                if (valid_ipv4) return "http://" + address + ":8123/";
            } else {
                _pclose(pipe);
            }
        }
        return std::string("http://127.0.0.1:8123/");
    }();
    return resolved_endpoint;
}

std::wstring wide(std::string_view value) {
    if (value.empty()) return {};
    const int size = MultiByteToWideChar(CP_UTF8, 0, value.data(), static_cast<int>(value.size()), nullptr, 0);
    std::wstring result(size, L'\0');
    MultiByteToWideChar(CP_UTF8, 0, value.data(), static_cast<int>(value.size()), result.data(), size);
    return result;
}

std::string clickhouse_query(const std::string& query) {
    const auto url = wide(endpoint());
    URL_COMPONENTS parts{};
    parts.dwStructSize = sizeof(parts);
    wchar_t host[256]{};
    wchar_t path[2048]{};
    parts.lpszHostName = host;
    parts.dwHostNameLength = 256;
    parts.lpszUrlPath = path;
    parts.dwUrlPathLength = 2048;
    if (!WinHttpCrackUrl(url.c_str(), 0, 0, &parts)) throw std::runtime_error("Invalid ClickHouse URL");

    HINTERNET session = WinHttpOpen(L"ChampionTradingLab/1.0", WINHTTP_ACCESS_TYPE_NO_PROXY, nullptr, nullptr, 0);
    if (!session) throw std::runtime_error("WinHTTP session failed");
    WinHttpSetTimeouts(session, 3000, 5000, 10000, 10000);
    HINTERNET connection = WinHttpConnect(session, host, parts.nPort, 0);
    HINTERNET request = connection ? WinHttpOpenRequest(connection, L"POST", path, nullptr, nullptr, nullptr, parts.nScheme == INTERNET_SCHEME_HTTPS ? WINHTTP_FLAG_SECURE : 0) : nullptr;
    const std::wstring content_type = L"Content-Type: text/plain; charset=utf-8\r\n";
    BOOL sent = request && WinHttpSendRequest(request, content_type.c_str(), static_cast<DWORD>(-1), const_cast<char*>(query.data()), static_cast<DWORD>(query.size()), static_cast<DWORD>(query.size()), 0);
    if (sent) sent = WinHttpReceiveResponse(request, nullptr);
    if (!sent) {
        if (request) WinHttpCloseHandle(request);
        if (connection) WinHttpCloseHandle(connection);
        WinHttpCloseHandle(session);
        throw std::runtime_error("ClickHouse request failed");
    }
    DWORD status_code = 0;
    DWORD status_size = sizeof(status_code);
    if (!WinHttpQueryHeaders(request, WINHTTP_QUERY_STATUS_CODE | WINHTTP_QUERY_FLAG_NUMBER,
                             WINHTTP_HEADER_NAME_BY_INDEX, &status_code, &status_size,
                             WINHTTP_NO_HEADER_INDEX) || status_code < 200 || status_code >= 300) {
        WinHttpCloseHandle(request);
        WinHttpCloseHandle(connection);
        WinHttpCloseHandle(session);
        throw std::runtime_error("ClickHouse returned a non-success HTTP status");
    }
    std::string body;
    DWORD available = 0;
    do {
        if (!WinHttpQueryDataAvailable(request, &available) || available == 0) break;
        std::string chunk(available, '\0');
        DWORD read = 0;
        if (!WinHttpReadData(request, chunk.data(), available, &read)) break;
        body.append(chunk.data(), read);
    } while (available > 0);
    WinHttpCloseHandle(request);
    WinHttpCloseHandle(connection);
    WinHttpCloseHandle(session);
    return body;
}

QueryResult load_bars(std::string symbol, int date_range_days) {
    QueryResult result;
    try {
        std::ostringstream sql;
        sql << "SELECT TradDt, OpnPric, HghPric, LwPric, ClsPric, TtlTradgVol "
               "FROM " << sql_identifier("CHAMPION_CLICKHOUSE_DATABASE", "champion") << ".normalized_equity_ohlc FINAL WHERE TckrSymb = '"
            << sql_literal(symbol) << "' AND SctySrs IN ('EQ','BE') AND TradDt >= today() - INTERVAL " << date_range_days << " DAY "
               "ORDER BY TradDt ASC FORMAT JSONEachRow";
        const auto body = clickhouse_query(sql.str());
        std::istringstream lines(body);
        for (std::string line; std::getline(lines, line);) {
            if (line.empty()) continue;
            const auto row = json::parse(line);
            const Bar bar{row.value("TradDt", ""), row.value("OpnPric", 0.0), row.value("HghPric", 0.0), row.value("LwPric", 0.0), row.value("ClsPric", 0.0), row.value("TtlTradgVol", 0.0)};
            if (bar.date.empty() || !std::isfinite(bar.open) || !std::isfinite(bar.high) || !std::isfinite(bar.low) || !std::isfinite(bar.close) || !std::isfinite(bar.volume) || bar.open <= 0.0 || bar.high <= 0.0 || bar.low <= 0.0 || bar.close <= 0.0 || bar.high < bar.low || bar.open < bar.low || bar.open > bar.high || bar.close < bar.low || bar.close > bar.high || bar.volume < 0.0) continue;
            result.bars.push_back(bar);
        }
        const auto database = sql_identifier("CHAMPION_CLICKHOUSE_DATABASE", "champion");
        const auto safe_symbol = sql_literal(symbol);
        const auto corporate_sql = "SELECT ex_date, action_type, purpose FROM " + database + ".corporate_actions FINAL WHERE symbol = '" + safe_symbol + "' ORDER BY ex_date DESC LIMIT 100 FORMAT JSONEachRow";
        std::istringstream corporate_lines(clickhouse_query(corporate_sql));
        for (std::string line; std::getline(corporate_lines, line);) {
            if (line.empty()) continue;
            const auto row = json::parse(line);
            result.events.push_back({row.value("ex_date", ""), row.value("action_type", "CORPORATE ACTION"), row.value("purpose", "")});
        }
        const auto deals_sql = "SELECT deal_date, deal_type, client_name, quantity, avg_price FROM " + database + ".bulk_block_deals FINAL WHERE symbol = '" + safe_symbol + "' ORDER BY deal_date DESC LIMIT 100 FORMAT JSONEachRow";
        std::istringstream deal_lines(clickhouse_query(deals_sql));
        for (std::string line; std::getline(deal_lines, line);) {
            if (line.empty()) continue;
            const auto row = json::parse(line);
            const auto client = row.value("client_name", "");
            const auto quantity = row.value("quantity", 0LL);
            const auto price = row.value("avg_price", 0.0);
            result.events.push_back({row.value("deal_date", ""), row.value("deal_type", "DEAL"), client + "  qty " + std::to_string(quantity) + "  avg " + std::to_string(price)});
        }
        result.ok = true;
    } catch (const std::exception& error) {
        result.error = error.what();
    }
    return result;
}

void request_symbol(AppState& state, std::string symbol) {
    if (symbol.empty()) return;
    std::transform(symbol.begin(), symbol.end(), symbol.begin(), [](unsigned char c) { return static_cast<char>(std::toupper(c)); });
    if (symbol.size() >= sizeof(state.symbol_input)) symbol.resize(sizeof(state.symbol_input) - 1);
    state.symbol = std::move(symbol);
    std::snprintf(state.symbol_input, sizeof(state.symbol_input), "%s", state.symbol.c_str());
    state.bars.clear();
    state.events.clear();
    if (maintenance_enabled()) {
        state.data_state = DataState::Maintenance;
        state.bars.clear();
        return;
    }
    state.data_state = DataState::Loading;
    state.error_message.clear();
    ++state.request_id;
    const int date_range_days = state.date_range_days;
    state.pending = std::async(std::launch::async, [symbol = state.symbol, date_range_days] { return load_bars(symbol, date_range_days); });
}

void poll_request(AppState& state) {
    if (!state.pending.valid() || state.data_state != DataState::Loading) return;
    if (state.pending.wait_for(std::chrono::milliseconds(0)) != std::future_status::ready) return;
    auto result = state.pending.get();
    if (!result.ok) {
        state.data_state = DataState::Error;
        state.error_message = result.error;
    } else if (result.bars.empty()) {
        state.data_state = DataState::NoData;
        state.bars.clear();
    } else {
        state.data_state = DataState::Ready;
        state.bars = std::move(result.bars);
        state.events = std::move(result.events);
    }
}

const char* state_name(DataState state) {
    switch (state) {
        case DataState::Loading: return "LOADING";
        case DataState::Ready: return "DB LINKED";
        case DataState::NoData: return "NO DATA";
        case DataState::Error: return "ERROR";
        case DataState::Maintenance: return "MAINTENANCE";
    }
    return "UNKNOWN";
}

void draw_ohlc(const AppState& state,
               const std::vector<Bar>& bars,
               int fast_window,
               int slow_window,
               const champion::backtest::BacktestResult* backtest = nullptr) {
    if (bars.empty() || !ImPlot::BeginPlot("##ohlc", ImVec2(-1, 400))) return;
    ImPlot::SetupAxes("Date", "Price", ImPlotAxisFlags_NoHighlight, ImPlotAxisFlags_AutoFit);
    const int tick_count = std::min(8, static_cast<int>(bars.size()));
    std::vector<double> tick_positions;
    std::vector<const char*> tick_labels;
    for (int i = 0; i < tick_count; ++i) {
        const std::size_t index = static_cast<std::size_t>((bars.size() - 1) * i / std::max(1, tick_count - 1));
        tick_positions.push_back(static_cast<double>(index));
        tick_labels.push_back(bars[index].date.c_str());
    }
    ImPlot::SetupAxisTicks(ImAxis_X1, tick_positions.data(), tick_count, tick_labels.data());
    const double width = 0.65;
    std::vector<double> x(bars.size());
    std::vector<double> fast(bars.size());
    std::vector<double> slow(bars.size());
    for (std::size_t i = 0; i < bars.size(); ++i) {
        x[i] = static_cast<double>(i);
        const auto average = [&](std::size_t window) {
            const std::size_t begin = i >= window ? i - window + 1 : 0;
            double total = 0.0;
            for (std::size_t j = begin; j <= i; ++j) total += bars[j].close;
            return total / static_cast<double>(i - begin + 1);
        };
        fast[i] = average(static_cast<std::size_t>(fast_window));
        slow[i] = average(static_cast<std::size_t>(slow_window));
    }
    for (std::size_t i = 0; i < bars.size(); ++i) {
        const auto& bar = bars[i];
        const ImVec2 high = ImPlot::PlotToPixels(static_cast<double>(i), bar.high);
        const ImVec2 low = ImPlot::PlotToPixels(static_cast<double>(i), bar.low);
        const ImVec2 open = ImPlot::PlotToPixels(static_cast<double>(i) - width, bar.open);
        const ImVec2 close = ImPlot::PlotToPixels(static_cast<double>(i) + width, bar.close);
        const ImU32 tint = bar.close >= bar.open ? IM_COL32(40, 210, 160, 255) : IM_COL32(240, 80, 105, 255);
        auto* draw = ImPlot::GetPlotDrawList();
        draw->AddLine(high, low, tint, 1.0f);
        draw->AddRectFilled(ImVec2(std::min(open.x, close.x), std::min(open.y, close.y)), ImVec2(std::max(open.x, close.x), std::max(open.y, close.y)), tint);
    }
    if (state.show_fast_ma) ImPlot::PlotLine("Fast MA", x.data(), fast.data(), static_cast<int>(fast.size()));
    if (state.show_slow_ma) ImPlot::PlotLine("Slow MA", x.data(), slow.data(), static_cast<int>(slow.size()));
    if (backtest != nullptr && !backtest->trades.empty()) {
        std::vector<double> entries;
        std::vector<double> entry_prices;
        std::vector<double> exits;
        std::vector<double> exit_prices;
        for (const auto& trade : backtest->trades) {
            entries.push_back(static_cast<double>(trade.entry_bar_index));
            entry_prices.push_back(trade.entry_fill_price);
            exits.push_back(static_cast<double>(trade.exit_bar_index));
            exit_prices.push_back(trade.exit_fill_price);
        }
        ImPlot::SetNextMarkerStyle(ImPlotMarker_Up, 8.0f, champion::ui::color::positive, IMPLOT_AUTO, champion::ui::color::positive);
        ImPlot::PlotScatter("Entries", entries.data(), entry_prices.data(), static_cast<int>(entries.size()));
        ImPlot::SetNextMarkerStyle(ImPlotMarker_Down, 8.0f, champion::ui::color::negative, IMPLOT_AUTO, champion::ui::color::negative);
        ImPlot::PlotScatter("Exits", exits.data(), exit_prices.data(), static_cast<int>(exits.size()));
    }
    if (ImPlot::IsPlotHovered()) {
        const double cursor = ImPlot::GetPlotMousePos().x;
        const auto index = static_cast<std::size_t>(std::clamp(cursor, 0.0, static_cast<double>(bars.size() - 1)));
        ImPlot::PlotInfLines("##crosshair", &cursor, 1);
        ImGui::BeginTooltip();
        ImGui::Text("%s", bars[index].date.c_str());
        ImGui::Text("O %.2f  H %.2f  L %.2f  C %.2f", bars[index].open, bars[index].high, bars[index].low, bars[index].close);
        ImGui::Text("Volume %.0f", bars[index].volume);
        if (backtest != nullptr) {
            for (const auto& trade : backtest->trades) {
                if (trade.entry_bar_index == index) ImGui::TextColored(champion::ui::color::positive, "ENTRY  %.2f", trade.entry_fill_price);
                if (trade.exit_bar_index == index) ImGui::TextColored(champion::ui::color::negative, "EXIT   %.2f  net %+.2f%%", trade.exit_fill_price, trade.return_pct);
            }
        }
        ImGui::EndTooltip();
    }
    ImPlot::EndPlot();
    if (state.show_volume && ImPlot::BeginPlot("##volume", ImVec2(-1, 110))) {
        ImPlot::SetupAxes("Date", "Volume", ImPlotAxisFlags_NoHighlight, ImPlotAxisFlags_AutoFit);
        ImPlot::SetupAxisTicks(ImAxis_X1, tick_positions.data(), tick_count, tick_labels.data());
        std::vector<double> volume(bars.size());
        for (std::size_t i = 0; i < bars.size(); ++i) volume[i] = bars[i].volume;
        ImPlot::PlotBars("Volume", x.data(), volume.data(), static_cast<int>(volume.size()), 0.7);
        ImPlot::EndPlot();
    }
}

void draw_status(AppState& state) {
    const char* title = state.data_state == DataState::Loading ? "LOADING DATA" : state.data_state == DataState::NoData ? "NO DATA FOUND" : state.data_state == DataState::Maintenance ? "MAINTENANCE" : "DATA CONNECTION ERROR";
    const ImVec4 tint = state.data_state == DataState::NoData ? ImVec4(1.0f, 0.72f, 0.2f, 1.0f) : ImVec4(1.0f, 0.35f, 0.45f, 1.0f);
    ImGui::SetCursorPos(ImVec2(ImGui::GetContentRegionAvail().x * 0.08f, 120));
    ImGui::BeginChild("##state", ImVec2(-1, 230), false);
    ImGui::TextColored(tint, "%s", title);
    ImGui::Spacing();
    ImGui::TextWrapped("%s", state.data_state == DataState::Loading ? "Querying ClickHouse..." : state.data_state == DataState::NoData ? "No real OHLC rows exist for this symbol and date range." : state.data_state == DataState::Maintenance ? "The workspace is disabled by the maintenance flag." : state.error_message.c_str());
    ImGui::Spacing();
    if (state.data_state != DataState::Loading && state.data_state != DataState::Maintenance && ImGui::Button("Retry")) request_symbol(state, state.symbol);
    ImGui::EndChild();
}

champion::backtest::BacktestResult run_workspace_backtest(const AppState& state) {
    std::vector<champion::backtest::Bar> bars;
    bars.reserve(state.bars.size());
    for (const auto& bar : state.bars) {
        bars.push_back({bar.date, bar.open, bar.high, bar.low, bar.close, bar.volume});
    }
    champion::backtest::BacktestConfig config;
    config.fast_window = state.fast;
    config.slow_window = state.slow;
    config.initial_capital = state.initial_capital;
    config.position_fraction = state.position_fraction;
    config.commission_bps = state.commission_bps;
    config.slippage_bps = state.slippage_bps;
    return champion::backtest::run_sma_crossover(bars, config);
}

void draw_diagnostics(const AppState& state) {
    champion::ui::SectionLabel("DATA STATUS");
    ImGui::Text("Endpoint: %s", endpoint().c_str());
    ImGui::Text("Database: %s", sql_identifier("CHAMPION_CLICKHOUSE_DATABASE", "champion").c_str());
    ImGui::Text("Table: normalized_equity_ohlc FINAL");
    ImGui::Text("Rows loaded: %zu", state.bars.size());
    if (!state.bars.empty()) ImGui::Text("Latest bar: %s", state.bars.back().date.c_str());
    ImGui::Text("Price policy: raw OHLCV");
    ImGui::Text("Execution: next-session open");
    ImGui::Text("Research events: %zu", state.events.size());
    ImGui::TextColored(ImVec4(0.2f, 0.85f, 0.6f, 1.0f), "Database operations: SELECT only");
}

void draw_metric(const char* label, const char* value, const ImVec4& tint) {
    champion::ui::MetricCard(label, value, nullptr, tint);
}

void draw_summary(const champion::backtest::SummaryMetrics& summary) {
    champion::ui::BeginPanel("##summary_metrics_panel", ImVec2(0, 62));
    if (!ImGui::BeginTable("##summary_metrics", 4, ImGuiTableFlags_SizingStretchSame)) {
        champion::ui::EndPanel();
        return;
    }
    char return_text[32]{};
    char drawdown_text[32]{};
    char trades_text[32]{};
    char sharpe_text[32]{};
    std::snprintf(return_text, sizeof(return_text), "%+.2f%%", summary.total_return_pct);
    std::snprintf(drawdown_text, sizeof(drawdown_text), "-%.2f%%", summary.max_drawdown_pct);
    std::snprintf(trades_text, sizeof(trades_text), "%zu", summary.total_trades);
    std::snprintf(sharpe_text, sizeof(sharpe_text), "%.2f", summary.sharpe_ratio);
    const struct Metric { const char* label; const char* value; ImVec4 tint; } metrics[] = {
        {"NET RETURN", return_text, summary.total_return_pct >= 0.0 ? champion::ui::color::positive : champion::ui::color::negative},
        {"MAX DRAWDOWN", drawdown_text, champion::ui::color::negative},
        {"TRADES", trades_text, champion::ui::color::text},
        {"SHARPE", sharpe_text, champion::ui::color::accent},
    };
    for (const auto& metric : metrics) { ImGui::TableNextColumn(); draw_metric(metric.label, metric.value, metric.tint); }
    ImGui::EndTable();
    champion::ui::EndPanel();
}

void draw_market_snapshot(const AppState& state) {
    if (state.bars.empty()) return;
    champion::ui::BeginPanel("##market_snapshot", ImVec2(0, 82));
    if (ImGui::BeginTable("##market_snapshot_table", 4, ImGuiTableFlags_SizingStretchSame)) {
        const Bar& first = state.bars.front();
        const Bar& latest = state.bars.back();
        const double change_pct = first.close > 0.0 ? (latest.close / first.close - 1.0) * 100.0 : 0.0;
        const double high = std::max_element(state.bars.begin(), state.bars.end(), [](const auto& a, const auto& b) { return a.high < b.high; })->high;
        const double low = std::min_element(state.bars.begin(), state.bars.end(), [](const auto& a, const auto& b) { return a.low < b.low; })->low;
        char close_text[32]{}, change_text[32]{}, range_text[64]{}, volume_text[32]{};
        std::snprintf(close_text, sizeof(close_text), "%.2f", latest.close);
        std::snprintf(change_text, sizeof(change_text), "%+.2f%%", change_pct);
        std::snprintf(range_text, sizeof(range_text), "%.2f — %.2f", low, high);
        std::snprintf(volume_text, sizeof(volume_text), "%.1fM", latest.volume / 1000000.0);
        const struct Metric { const char* label; const char* value; ImVec4 tint; } metrics[] = {
            {"LAST CLOSE", close_text, champion::ui::color::text},
            {"PERIOD CHANGE", change_text, change_pct >= 0.0 ? champion::ui::color::positive : champion::ui::color::negative},
            {"PERIOD RANGE", range_text, champion::ui::color::accent},
            {"LATEST VOLUME", volume_text, champion::ui::color::text_muted},
        };
        for (const auto& metric : metrics) {
            ImGui::TableNextColumn();
            draw_metric(metric.label, metric.value, metric.tint);
        }
        ImGui::EndTable();
    }
    champion::ui::EndPanel();
}

void draw_chart_toolbar(AppState& state) {
    champion::ui::BeginPanel("##chart_toolbar", ImVec2(0, 48));
    ImGui::AlignTextToFramePadding();
    ImGui::TextColored(champion::ui::color::text_muted, "CHART");
    ImGui::SameLine();
    if (ImGui::Button("Indicators")) ImGui::OpenPopup("##indicator_menu");
    if (ImGui::BeginPopup("##indicator_menu")) {
        ImGui::TextDisabled("OVERLAYS");
        ImGui::Checkbox("Fast SMA", &state.show_fast_ma);
        ImGui::Checkbox("Slow SMA", &state.show_slow_ma);
        ImGui::Checkbox("Volume", &state.show_volume);
        ImGui::EndPopup();
    }
    ImGui::SameLine();
    if (ImGui::Button("Draw")) {
        state.show_draw_tools = !state.show_draw_tools;
        state.chart_notice = state.show_draw_tools ? "Drawing mode enabled: chart annotations are next." : "Drawing mode closed.";
    }
    ImGui::SameLine();
    if (ImGui::Button(state.replay_mode ? "Replay on" : "Replay")) {
        state.replay_mode = !state.replay_mode;
        state.chart_notice = state.replay_mode ? "Replay mode enabled: historical bar controls are next." : "Replay mode closed.";
    }
    ImGui::SameLine();
    if (ImGui::Button(state.alert_armed ? "Alert armed" : "Alert")) {
        state.alert_armed = !state.alert_armed;
        state.chart_notice = state.alert_armed ? "Alert armed for this workspace." : "Alert removed.";
    }
    ImGui::SameLine();
    ImGui::TextDisabled("Pan / zoom with mouse wheel and drag");
    champion::ui::EndPanel();
    if (!state.chart_notice.empty()) {
        ImGui::TextColored(champion::ui::color::accent, "%s", state.chart_notice.c_str());
    }
}

void draw_strategy_panel(AppState& state, const champion::backtest::BacktestResult& result) {
    champion::ui::SectionLabel("EXPERIMENT CONFIGURATION");
    ImGui::TextDisabled("Every result is defined by its data range, strategy parameters, and execution assumptions.");
    ImGui::SetNextItemWidth(300);
    ImGui::InputTextWithHint("Experiment name", "Name this experiment", state.experiment_name, sizeof(state.experiment_name));
    ImGui::SameLine();
    if (champion::ui::PrimaryButton("Save experiment")) {
        SavedExperiment experiment;
        experiment.name = state.experiment_name;
        experiment.symbol = state.symbol;
        experiment.fast = state.fast;
        experiment.slow = state.slow;
        experiment.date_range_days = state.date_range_days;
        experiment.initial_capital = state.initial_capital;
        experiment.position_fraction = state.position_fraction;
        experiment.commission_bps = state.commission_bps;
        experiment.slippage_bps = state.slippage_bps;
        experiment.total_return_pct = result.summary.total_return_pct;
        experiment.max_drawdown_pct = result.summary.max_drawdown_pct;
        experiment.sharpe_ratio = result.summary.sharpe_ratio;
        state.saved_experiments.push_back(std::move(experiment));
        persist_experiments(state);
    }
    ImGui::Spacing();
    const double min_position = 0.1;
    const double max_position = 1.0;
    if (ImGui::BeginTable("##strategy_inputs", 2, ImGuiTableFlags_SizingStretchSame)) {
        ImGui::TableNextColumn();
        ImGui::SliderInt("Fast SMA", &state.fast, 3, std::max(4, state.slow - 1));
        ImGui::SliderInt("Slow SMA", &state.slow, state.fast + 1, 120);
        ImGui::TableNextColumn();
        ImGui::InputDouble("Initial capital", &state.initial_capital, 1000.0, 10000.0, "%.0f");
        ImGui::SliderScalar("Position fraction", ImGuiDataType_Double, &state.position_fraction, &min_position, &max_position, "%.2f", ImGuiSliderFlags_AlwaysClamp);
        ImGui::EndTable();
    }
    champion::ui::SectionLabel("EXECUTION ASSUMPTIONS");
    ImGui::Text("Signals evaluate at bar close and fill at the next session open.");
    ImGui::InputDouble("Commission (bps)", &state.commission_bps, 1.0, 5.0, "%.1f");
    ImGui::SameLine();
    ImGui::InputDouble("Slippage (bps)", &state.slippage_bps, 1.0, 5.0, "%.1f");
    ImGui::TextDisabled("Daily NSE equity bars | long-only SMA crossover | liquidate at final close");
}

void draw_workspace_header(AppState& state) {
    champion::ui::BeginPanel("##workspace_header", ImVec2(0, 58));
    ImGui::TextColored(champion::ui::color::accent, "CHAMPION");
    ImGui::SameLine();
    ImGui::TextUnformatted("RESEARCH WORKSPACE");
    champion::ui::Badge("INDIAN EQUITIES", champion::ui::color::text_muted);
    champion::ui::Badge(state_name(state.data_state), state.data_state == DataState::Ready ? champion::ui::color::positive : champion::ui::color::warning);
    ImGui::SameLine(std::max(0.0f, ImGui::GetWindowWidth() - 190.0f));
    if (champion::ui::PrimaryButton("New experiment")) state.screen = Screen::StrategyTester;
    ImGui::TextDisabled("Investigate ideas, test assumptions, and keep every result reproducible.");
    champion::ui::EndPanel();
}

void draw_screen(AppState& state) {
    if (state.data_state != DataState::Ready) {
        draw_status(state);
        return;
    }

    const auto result = run_workspace_backtest(state);
    ImGui::TextColored(champion::ui::color::text, "%s", state.symbol.c_str());
    champion::ui::Badge("NSE · DAILY", champion::ui::color::text_muted);
    champion::ui::Badge("SELECT ONLY", champion::ui::color::positive);
    ImGui::SameLine();
    ImGui::TextDisabled("%zu bars · %s → %s", state.bars.size(), state.bars.front().date.c_str(), state.bars.back().date.c_str());
    if (state.screen == Screen::Chart || state.screen == Screen::Research) draw_market_snapshot(state);
    else draw_summary(result.summary);
    ImGui::Spacing();
    draw_chart_toolbar(state);
    draw_ohlc(state, state.bars, state.fast, state.slow, &result);

    if (state.screen == Screen::Chart) {
        champion::ui::SectionLabel("WORKSPACE OVERVIEW");
        ImGui::TextWrapped("Use the chart to form a hypothesis, then open Strategy Tester to make the assumptions explicit. Entries and exits are shown directly on the chart.");
        ImGui::Text("Latest close %.2f  |  Range %.2f - %.2f  |  Exposure %.1f%%", state.bars.back().close,
                    std::min_element(state.bars.begin(), state.bars.end(), [](const auto& a, const auto& b) { return a.low < b.low; })->low,
                    std::max_element(state.bars.begin(), state.bars.end(), [](const auto& a, const auto& b) { return a.high < b.high; })->high,
                    result.summary.exposure_pct);
    } else if (state.screen == Screen::StrategyTester) {
        draw_strategy_panel(state, result);
        champion::ui::SectionLabel("EQUITY AND RISK");
        if (ImPlot::BeginPlot("##equity", ImVec2(-1, 240))) {
            std::vector<double> x, equity, benchmark;
            x.reserve(result.equity_curve.size());
            equity.reserve(result.equity_curve.size());
            benchmark.reserve(result.equity_curve.size());
            const double first_close = state.bars.front().close;
            for (const auto& point : result.equity_curve) {
                x.push_back(static_cast<double>(point.bar_index));
                equity.push_back(point.equity);
                benchmark.push_back(first_close > 0.0 ? result.summary.initial_capital * point.close / first_close : result.summary.initial_capital);
            }
            ImPlot::SetupAxes("Bar", "Equity", ImPlotAxisFlags_NoHighlight, ImPlotAxisFlags_AutoFit);
            const int tick_count = std::min(8, static_cast<int>(state.bars.size()));
            std::vector<double> tick_positions;
            std::vector<const char*> tick_labels;
            for (int i = 0; i < tick_count; ++i) {
                const std::size_t index = static_cast<std::size_t>((state.bars.size() - 1) * i / std::max(1, tick_count - 1));
                tick_positions.push_back(static_cast<double>(index));
                tick_labels.push_back(state.bars[index].date.c_str());
            }
            ImPlot::SetupAxisTicks(ImAxis_X1, tick_positions.data(), tick_count, tick_labels.data());
            ImPlot::PlotLine("Equity", x.data(), equity.data(), static_cast<int>(equity.size()));
            ImPlot::PlotLine("Buy & hold", x.data(), benchmark.data(), static_cast<int>(benchmark.size()));
            ImPlot::EndPlot();
        }
        ImGui::Text("Win rate %.1f%%  |  Profit factor %.2f  |  Exposure %.1f%%  |  Sortino %.2f", result.summary.win_rate_pct, result.summary.profit_factor, result.summary.exposure_pct, result.summary.sortino_ratio);
    } else if (state.screen == Screen::Trades) {
        champion::ui::SectionLabel("TRADE FORENSICS");
        ImGui::TextDisabled("Each trade links the signal bar to the next-session fill and exposes all costs.");
        if (ImGui::BeginTable("##trades", 8, ImGuiTableFlags_Borders | ImGuiTableFlags_RowBg | ImGuiTableFlags_SizingStretchProp)) {
            for (const char* header : {"Entry", "Exit", "Qty", "Entry fill", "Exit fill", "Fees", "Slippage", "Net return"}) { ImGui::TableNextColumn(); ImGui::TextUnformatted(header); }
            for (const auto& trade : result.trades) {
                ImGui::TableNextRow();
                ImGui::TableNextColumn(); ImGui::TextUnformatted(trade.entry_timestamp.c_str());
                ImGui::TableNextColumn(); ImGui::TextUnformatted(trade.exit_timestamp.c_str());
                ImGui::TableNextColumn(); ImGui::Text("%.2f", trade.quantity);
                ImGui::TableNextColumn(); ImGui::Text("%.2f", trade.entry_fill_price);
                ImGui::TableNextColumn(); ImGui::Text("%.2f", trade.exit_fill_price);
                ImGui::TableNextColumn(); ImGui::Text("%.2f", trade.total_fees);
                ImGui::TableNextColumn(); ImGui::Text("%.2f", trade.total_slippage);
                ImGui::TableNextColumn(); ImGui::TextColored(trade.return_pct >= 0.0 ? champion::ui::color::positive : champion::ui::color::negative, "%+.2f%%", trade.return_pct);
            }
            ImGui::EndTable();
        }
    } else if (state.screen == Screen::Research) {
        champion::ui::SectionLabel("RESEARCH CONTEXT");
        ImGui::Text("Date range: %s -> %s", state.bars.front().date.c_str(), state.bars.back().date.c_str());
        champion::ui::SectionLabel("CORPORATE ACTIONS AND DEALS");
        if (state.events.empty()) {
            ImGui::TextDisabled("No research events found for this symbol.");
        } else if (ImGui::BeginTable("##research_events", 3, ImGuiTableFlags_Borders | ImGuiTableFlags_RowBg | ImGuiTableFlags_ScrollY, ImVec2(0, 260))) {
            for (const char* header : {"Date", "Type", "Detail"}) { ImGui::TableNextColumn(); ImGui::TextUnformatted(header); }
            for (const auto& event : state.events) {
                ImGui::TableNextRow();
                ImGui::TableNextColumn(); ImGui::TextUnformatted(event.date.c_str());
                ImGui::TableNextColumn(); ImGui::TextUnformatted(event.type.c_str());
                ImGui::TableNextColumn(); ImGui::TextWrapped("%s", event.detail.c_str());
            }
            ImGui::EndTable();
        }
    }
}

void draw_saved_experiments(AppState& state) {
    champion::ui::SectionLabel("SAVED EXPERIMENTS");
    if (state.saved_experiments.empty()) {
        ImGui::PushStyleColor(ImGuiCol_Text, champion::ui::color::text_muted);
        ImGui::TextWrapped("Save a configured backtest to make it reproducible.");
        ImGui::PopStyleColor();
        return;
    }
    for (std::size_t i = 0; i < state.saved_experiments.size(); ++i) {
        const auto& experiment = state.saved_experiments[i];
        ImGui::PushID(static_cast<int>(i));
        if (ImGui::Selectable(experiment.name.c_str(), false)) {
            state.fast = experiment.fast;
            state.slow = experiment.slow;
            state.date_range_days = experiment.date_range_days;
            state.initial_capital = experiment.initial_capital;
            state.position_fraction = experiment.position_fraction;
            state.commission_bps = experiment.commission_bps;
            state.slippage_bps = experiment.slippage_bps;
            std::snprintf(state.experiment_name, sizeof(state.experiment_name), "%s", experiment.name.c_str());
            if (state.symbol != experiment.symbol) request_symbol(state, experiment.symbol);
            state.screen = Screen::StrategyTester;
        }
        ImGui::PushStyleColor(ImGuiCol_Text, champion::ui::color::text_muted);
        ImGui::TextWrapped("%s  |  %+.2f%%  |  DD %.2f%%", experiment.symbol.c_str(), experiment.total_return_pct, experiment.max_drawdown_pct);
        ImGui::PopStyleColor();
        ImGui::PopID();
    }
}

void set_window_icon(GLFWwindow* window) {
    const char* candidates[] = {"assets/champion-trading-lab.png", "native/build/assets/champion-trading-lab.png"};
    int width = 0, height = 0, channels = 0;
    unsigned char* pixels = nullptr;
    for (const char* candidate : candidates) {
        pixels = stbi_load(candidate, &width, &height, &channels, 4);
        if (pixels) break;
    }
    if (!pixels) return;
    GLFWimage icon{width, height, pixels};
    glfwSetWindowIcon(window, 1, &icon);
    stbi_image_free(pixels);
}

} // namespace

int WINAPI WinMain(HINSTANCE, HINSTANCE, LPSTR, int) {
    if (!glfwInit()) return 1;
    glfwWindowHint(GLFW_CONTEXT_VERSION_MAJOR, 3);
    glfwWindowHint(GLFW_CONTEXT_VERSION_MINOR, 3);
    glfwWindowHint(GLFW_MAXIMIZED, GLFW_TRUE);
    GLFWwindow* window = glfwCreateWindow(1440, 900, "Champion Trading Lab", nullptr, nullptr);
    if (!window) { glfwTerminate(); return 1; }
    glfwMaximizeWindow(window);
    set_window_icon(window);
    glfwMakeContextCurrent(window);
    glfwSwapInterval(1);
    IMGUI_CHECKVERSION();
    ImGui::CreateContext();
    ImPlot::CreateContext();
    champion::ui::LoadFonts();
    champion::ui::ApplyTheme();
    ImGui_ImplGlfw_InitForOpenGL(window, true);
    ImGui_ImplOpenGL3_Init("#version 130");

    AppState state;
    load_experiments(state);
    request_symbol(state, state.symbol);
    while (!glfwWindowShouldClose(window)) {
        glfwPollEvents();
        poll_request(state);
        ImGui_ImplOpenGL3_NewFrame();
        ImGui_ImplGlfw_NewFrame();
        ImGui::NewFrame();
        ImGui::SetNextWindowPos(ImVec2(0, 0));
        ImGui::SetNextWindowSize(ImVec2(1280, 760), ImGuiCond_FirstUseEver);
        ImGui::SetNextWindowSizeConstraints(ImVec2(980, 620), ImVec2(FLT_MAX, FLT_MAX));
        ImGui::Begin("Champion Trading Lab", nullptr, ImGuiWindowFlags_NoDecoration | ImGuiWindowFlags_NoMove | ImGuiWindowFlags_NoResize);
        draw_workspace_header(state);
        ImGui::Separator();

        champion::ui::BeginPanel("##research_toolbar", ImVec2(0, 64));
        ImGui::AlignTextToFramePadding();
        ImGui::TextUnformatted("Instrument");
        ImGui::SameLine();
        ImGui::SetNextItemWidth(270);
        const bool submit_symbol = ImGui::InputTextWithHint("##symbol_search", "Search symbol (e.g. RELIANCE)", state.symbol_input, sizeof(state.symbol_input), ImGuiInputTextFlags_EnterReturnsTrue);
        ImGui::SameLine();
        if (champion::ui::PrimaryButton("Load") || submit_symbol) request_symbol(state, state.symbol_input);
        ImGui::SameLine();
        ImGui::TextDisabled("NSE equity");

        ImGui::SameLine(0.0f, 28.0f);
        ImGui::TextUnformatted("Timeframe");
        ImGui::SameLine();
        ImGui::SetNextItemWidth(150);
        if (ImGui::BeginCombo("##timeframe", state.timeframe_index == 0 ? "1D  Daily" : "Daily source only")) {
            if (ImGui::Selectable("1D  Daily", state.timeframe_index == 0)) state.timeframe_index = 0;
            ImGui::Selectable("1W  Coming soon", false, ImGuiSelectableFlags_Disabled);
            ImGui::Selectable("1M  Coming soon", false, ImGuiSelectableFlags_Disabled);
            ImGui::EndCombo();
        }

        ImGui::SameLine();
        ImGui::TextUnformatted("Range");
        ImGui::SameLine();
        ImGui::SetNextItemWidth(130);
        const char* range_label = state.date_range_days == 90 ? "3 months" : state.date_range_days == 180 ? "6 months" : state.date_range_days == 1095 ? "3 years" : "1 year";
        if (ImGui::BeginCombo("##date_range", range_label)) {
            const int ranges[] = {90, 180, 365, 1095};
            const char* labels[] = {"3 months", "6 months", "1 year", "3 years"};
            for (int i = 0; i < 4; ++i) {
                const bool selected = state.date_range_days == ranges[i];
                if (ImGui::Selectable(labels[i], selected)) {
                    state.date_range_days = ranges[i];
                    request_symbol(state, state.symbol);
                }
                if (selected) ImGui::SetItemDefaultFocus();
            }
            ImGui::EndCombo();
        }
        champion::ui::EndPanel();

        ImGui::BeginChild("##nav", ImVec2(280, 0), false);
        champion::ui::SectionLabel("WATCHLIST");
        ImGui::PushStyleColor(ImGuiCol_Text, champion::ui::color::text_muted);
        ImGui::TextWrapped("Click an instrument to load its workspace");
        ImGui::PopStyleColor();
        for (const char* symbol : {"RELIANCE", "HDFCBANK", "INFY", "TCS", "ICICIBANK", "SBIN"}) {
            if (ImGui::Selectable(symbol, state.symbol == symbol)) request_symbol(state, symbol);
        }
        ImGui::Spacing();
        ImGui::Separator();
        if (ImGui::CollapsingHeader("Diagnostics", state.show_diagnostics ? ImGuiTreeNodeFlags_DefaultOpen : 0)) {
            state.show_diagnostics = true;
            draw_diagnostics(state);
        } else {
            state.show_diagnostics = false;
        }
        ImGui::Spacing();
        draw_saved_experiments(state);
        ImGui::EndChild();
        ImGui::SameLine();
        ImGui::BeginChild("##content", ImVec2(0, 0), false, ImGuiWindowFlags_AlwaysVerticalScrollbar);
        if (ImGui::BeginTabBar("##workspace_tabs", ImGuiTabBarFlags_Reorderable)) {
            const struct Tab { const char* label; Screen screen; } tabs[] = {
                {"Chart", Screen::Chart},
                {"Strategy Tester", Screen::StrategyTester},
                {"Trades", Screen::Trades},
                {"Research", Screen::Research},
            };
            for (const auto& tab : tabs) {
                const ImGuiTabItemFlags flags = state.screen == tab.screen ? ImGuiTabItemFlags_SetSelected : 0;
                if (ImGui::BeginTabItem(tab.label, nullptr, flags)) {
                    state.screen = tab.screen;
                    draw_screen(state);
                    ImGui::EndTabItem();
                }
            }
            ImGui::EndTabBar();
        }
        ImGui::EndChild();
        ImGui::End();
        ImGui::Render();
        int width = 0, height = 0;
        glfwGetFramebufferSize(window, &width, &height);
        glViewport(0, 0, width, height);
        glClearColor(0.02f, 0.03f, 0.05f, 1.0f);
        glClear(GL_COLOR_BUFFER_BIT);
        ImGui_ImplOpenGL3_RenderDrawData(ImGui::GetDrawData());
        glfwSwapBuffers(window);
    }
    ImGui_ImplOpenGL3_Shutdown();
    ImGui_ImplGlfw_Shutdown();
    ImPlot::DestroyContext();
    ImGui::DestroyContext();
    glfwDestroyWindow(window);
    glfwTerminate();
    return 0;
}
