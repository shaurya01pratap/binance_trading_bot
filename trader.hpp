#pragma once

#include <string>
#include <mutex>
#include <queue>
#include <thread>
#include <condition_variable>
#include <vector>
#include <atomic>
#include <curl/curl.h>

struct OrderRequest {
    std::string side;
    double quantity;
    double price;
};

class Trader {
public:
    Trader(const std::string& api_key, const std::string& secret_key, const std::string& symbol);
    ~Trader();

    void buy(double quantity, double price);   // Limit Buy
    void sell(double quantity, double price);  // Limit Sell

private:
    std::string api_key;
    std::string secret_key;
    std::string symbol;
    std::string base_url = "https://testnet.binance.vision";

    // Order Processing Queue & Workers
    std::queue<OrderRequest> order_queue;
    std::mutex queue_mtx;
    std::condition_variable queue_cv;
    std::vector<std::thread> workers;
    std::atomic<bool> stop_workers{false};

    void worker_thread();
    void place_order(const std::string& side, double quantity, double price);
    std::string hmac_sha256(const std::string& data);
};