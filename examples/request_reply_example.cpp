#include <iostream>
#include <string>

#include "rapidqueue/queue_processor.hpp"

int main() {
    rapidqueue::queue_processor_config cfg;
    cfg.worker_count = 2;
    cfg.task_capacity = 256;
    cfg.result_capacity = 256;

    rapidqueue::queue_processor<int, std::string> processor(
        cfg,
        [](int v) {
            return std::string("task=") + std::to_string(v);
        }
    );

    processor.start();

    auto a = processor.submit_async(7);
    auto b = processor.submit_async(9);

    if (a) {
        std::cout << a->wait() << std::endl;
    }
    if (b) {
        std::cout << b->wait() << std::endl;
    }

    processor.stop();
    return 0;
}
