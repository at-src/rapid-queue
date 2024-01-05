#pragma once

#include <chrono>
#include <thread>

namespace rapidqueue {

class backoff_policy {
public:
    void reset() noexcept { step_ = 0; }

    void pause() noexcept {
        if (step_ < 12) {
            ++step_;
            return;
        }
        if (step_ < 20) {
            ++step_;
            std::this_thread::yield();
            return;
        }
        std::this_thread::sleep_for(std::chrono::microseconds(50));
    }

private:
    unsigned step_ = 0;
};

} // namespace rapidqueue
