#include "streamer.hpp"
#include <iomanip>

using json = nlohmann::json;

Streamer::Streamer(const std::string& symbol, const std::string& interval, TradeData& trade)
    : tradePtr(&trade), depthPtr(nullptr), streamType(StreamType::Candle)
{
    stream = symbol + "@kline_" + interval;
    uri = "wss://stream.binance.com:9443/ws/" + stream;
    setup_handlers();
}

Streamer::Streamer(const std::string& symbol, MarketDepth& depth)
    : tradePtr(nullptr), depthPtr(&depth), streamType(StreamType::Depth)
{
    stream = symbol + "@depth@100ms";
    uri = "wss://stream.binance.com:9443/ws/" + stream;
    setup_handlers();
}

void Streamer::setup_handlers() {
    ws_client.set_access_channels(websocketpp::log::alevel::none);
    ws_client.clear_access_channels(websocketpp::log::alevel::all);

    ws_client.set_tls_init_handler([this](websocketpp::connection_hdl hdl) {
        return this->on_tls_init(hdl);
    });

    ws_client.set_message_handler([this](websocketpp::connection_hdl hdl, client::message_ptr msg) {
        this->on_message(hdl, msg);
    });

    ws_client.set_open_handler([this](websocketpp::connection_hdl hdl) {
        this->on_open(hdl);
    });

    ws_client.set_fail_handler([this](websocketpp::connection_hdl hdl) {
        this->on_fail(hdl);
    });

    ws_client.init_asio();
}

std::shared_ptr<boost::asio::ssl::context> Streamer::on_tls_init(websocketpp::connection_hdl) {
    auto ctx = std::make_shared<boost::asio::ssl::context>(boost::asio::ssl::context::tlsv12_client);
    try {
        ctx->set_options(
            boost::asio::ssl::context::default_workarounds |
            boost::asio::ssl::context::no_sslv2 |
            boost::asio::ssl::context::no_sslv3 |
            boost::asio::ssl::context::single_dh_use
        );
        ctx->set_verify_mode(boost::asio::ssl::verify_none);
        ctx->set_default_verify_paths();
    } catch (const std::exception& e) {
        std::cerr << "TLS init failed: " << e.what() << std::endl;
    }
    return ctx;
}

void Streamer::on_message(websocketpp::connection_hdl, client::message_ptr msg) {
    try {
        // Parse raw string buffer outside the lock to keep the network thread free
        json j = json::parse(msg->get_payload());

        if (streamType == StreamType::Candle) {
            on_message_candle(j);
        } else if (streamType == StreamType::Depth) {
            on_message_depth(j);
        }

    } catch (const std::exception& e) {
        std::cerr << "Error parsing JSON: " << e.what() << std::endl;
    }
}

void Streamer::on_message_candle(const json& j) {
    if (!tradePtr) return;

    const auto& k = j["k"];
    if (k["x"]) {
        // Extract out parameters completely before requesting lock access
        double open   = fast_parse_double(k["o"].get<std::string>());
        double high   = fast_parse_double(k["h"].get<std::string>());
        double low    = fast_parse_double(k["l"].get<std::string>());
        double close  = fast_parse_double(k["c"].get<std::string>());
        double volume = fast_parse_double(k["v"].get<std::string>());

        time_t rawtime = static_cast<time_t>(k["t"].get<long long>() / 1000);
        std::stringstream ts;
        ts << std::put_time(std::gmtime(&rawtime), "%Y-%m-%d %H:%M:%S");
        std::string ts_str = ts.str();

        {
            std::lock_guard<std::mutex> lock(tradePtr->mtx);
            tradePtr->open.push_back(open);
            tradePtr->high.push_back(high);
            tradePtr->low.push_back(low);
            tradePtr->close.push_back(close);
            tradePtr->volume.push_back(volume);
            tradePtr->timestamp.push_back(ts_str);
            tradePtr->updated = true;
        }
        tradePtr->cv.notify_one();

        std::cout << "CANDLE: O: " << open << "\nC: " << close << "\nH: " << high
                  << "\nL: " << low << "\nV: " << volume << "\nT: " << ts_str << std::endl;
    }
}

void Streamer::on_message_depth(const json& j) {
    if (!depthPtr) return;

    // Isolate data locally to keep the critical path inside the mutex tight
    const auto& bids = j["b"];
    const auto& asks = j["a"];

    {
        std::lock_guard<std::mutex> lock(depthPtr->mtx);

        for (const auto& level : bids) {
            double price = fast_parse_double(level[0].get<std::string>());
            double qty   = fast_parse_double(level[1].get<std::string>());
            if (qty > 0.0) {
                depthPtr->bids[price] = qty;
            } else {
                depthPtr->bids.erase(price);
            }
        }

        for (const auto& level : asks) {
            double price = fast_parse_double(level[0].get<std::string>());
            double qty   = fast_parse_double(level[1].get<std::string>());
            if (qty > 0.0) {
                depthPtr->asks[price] = qty;
            } else {
                depthPtr->asks.erase(price);
            }
        }
        depthPtr->updated = true;
    }
    depthPtr->cv.notify_one();

    // Debug output moved safely outside the lock to minimize blocking context
    if (!depthPtr->bids.empty() && !depthPtr->asks.empty()) {
        std::cout << std::fixed << std::setprecision(8);
        std::cout << "Top Bid: " << depthPtr->bids.begin()->first
                  << " Qty: " << depthPtr->bids.begin()->second << std::endl;
        std::cout << "Top Ask: " << depthPtr->asks.begin()->first
                  << " Qty: " << depthPtr->asks.begin()->second << std::endl;
    }
}

void Streamer::on_open(websocketpp::connection_hdl) {
    std::cout << "Connection opened to: " << stream << std::endl;
}

void Streamer::on_fail(websocketpp::connection_hdl hdl) {
    client::connection_ptr con = ws_client.get_con_from_hdl(hdl);
    std::cerr << "Connection failed: " << con->get_ec().message() << std::endl;
}

void Streamer::start() {
    websocketpp::lib::error_code ec;
    client::connection_ptr con = ws_client.get_connection(uri, ec);
    if (ec) {
        std::cerr << "Get connection error: " << ec.message() << std::endl;
        return;
    }

    ws_client.connect(con);
    ws_client.run();
}