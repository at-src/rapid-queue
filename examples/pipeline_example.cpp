#include <iostream>

#include "rapidqueue/queue_processor.hpp"

int main() {
    rapidqueue::queue_processor_config cfg;
    cfg.worker_count = 4;
    cfg.task_capacity = 2048;
    cfg.result_capacity = 2048;

    rapidqueue::queue_processor<int, int> processor(
        cfg,
        [](int v) { return v * v; }
    );

    processor.start();

    for (int i = 1; i <= 10; ++i) {
        processor.submit(i);
    }

    int got = 0;
    int out = 0;
    while (got < 10) {
        if (processor.wait_result_for(out, std::chrono::milliseconds(100)) == rapidqueue::queue_errc::ok) {
            std::cout << out << std::endl;
            ++got;
        }
    }

    processor.stop();
    return 0;
}
