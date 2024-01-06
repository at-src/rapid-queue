#include <chrono>
#include <iostream>

#include "rapidqueue/scheduled_executor.hpp"

int main() {
    rapidqueue::scheduled_executor ex(4, 256);
    ex.start();

    auto now_task = ex.submit([]() { return 3; });
    auto delayed_task = ex.schedule_after(std::chrono::milliseconds(30), []() { return 7; });

    const int total = now_task.get() + delayed_task.first.get();
    std::cout << "scheduled sum: " << total << "\n";

    ex.stop();
    return 0;
}
