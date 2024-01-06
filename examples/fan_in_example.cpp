#include <iostream>
#include <thread>
#include <vector>

#include "rapidqueue/mpsc_ring_queue.hpp"

int main() {
    rapidqueue::mpsc_ring_queue<int> q(1024);

    std::vector<std::thread> producers;
    for (int p = 0; p < 3; ++p) {
        producers.emplace_back([&, p]() {
            for (int i = 0; i < 10; ++i) {
                while (q.try_push((p * 100) + i) != rapidqueue::queue_errc::ok) {
                    std::this_thread::yield();
                }
            }
        });
    }

    int total = 0;
    int value = 0;
    while (total < 30) {
        if (q.try_pop(value) == rapidqueue::queue_errc::ok) {
            std::cout << value << std::endl;
            ++total;
        } else {
            std::this_thread::yield();
        }
    }

    for (auto& t : producers) {
        t.join();
    }

    return 0;
}
