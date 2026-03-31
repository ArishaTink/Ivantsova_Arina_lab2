#include <iostream>
#include <thread>
#include <vector>
#include <queue>
#include <mutex>
#include <atomic>
#include <chrono>
#include <random>
#include <semaphore>

using namespace std;

struct Order {
    int id;
    int priority;

    bool operator<(const Order& other) const {
        return priority > other.priority;
    }
};

priority_queue<Order> orderQueue;
mutex queue_mtx;

counting_semaphore<100> order_sem(0);

vector<atomic<bool>> machine_alive(4);

random_device rd;
mt19937 gen(rd());

atomic<int> order_id{1};
atomic<bool> running{true};

void producer() {
    uniform_int_distribution<> priority_dist(1, 10);

    while (running && order_id <= 50) {
        Order ord;
        ord.id = order_id++;
        ord.priority = priority_dist(gen);

        {
            lock_guard<mutex> lock(queue_mtx);
            orderQueue.push(ord);
            cout << "Добавлен заказ #" << ord.id
                 << " (приоритет " << ord.priority << ")\n";
        }

        order_sem.release();

        this_thread::sleep_for(chrono::milliseconds(200));
    }
}

void machine(int id) {
    while (running) {

        order_sem.acquire();

        if (!machine_alive[id]) {
            order_sem.release();
            this_thread::sleep_for(chrono::milliseconds(200));
            continue;
        }

        Order ord;

        {
            lock_guard<mutex> lock(queue_mtx);
            if (orderQueue.empty()) continue;

            ord = orderQueue.top();
            orderQueue.pop();
        }

        cout << "Станок #" << id + 1
             << " выполняет заказ #" << ord.id
             << " (приоритет " << ord.priority << ")\n";

        for (int i = 0; i < 5; i++) {
            this_thread::sleep_for(chrono::milliseconds(100));

            {
                lock_guard<mutex> lock(queue_mtx);
                if (!orderQueue.empty() && orderQueue.top().priority < ord.priority) {
                    cout << "Станок #" << id + 1
                         << " прервал заказ #" << ord.id
                         << " из-за более срочного!\n";

                    orderQueue.push(ord);
                    order_sem.release();
                    goto next_iteration;
                }
            }
        }

        cout << "Станок #" << id + 1
             << " завершил заказ #" << ord.id << endl;

    next_iteration:
        continue;
    }
}

void breakdown_system() {
    uniform_int_distribution<> machine_dist(0, 3);

    while (running) {
        this_thread::sleep_for(chrono::seconds(3));

        int m = machine_dist(gen);

        if (machine_alive[m]) {
            machine_alive[m] = false;
            cout << "Станок #" << m + 1 << " ВЫШЕЛ ИЗ СТРОЯ\n";
        } else {
            machine_alive[m] = true;
            cout << "Станок #" << m + 1 << " ВОССТАНОВЛЕН\n";
        }
    }
}

int main() {

    for (int i = 0; i < 4; i++) {
        machine_alive[i] = true;
    }

    thread prod(producer);

    vector<thread> machines;
    for (int i = 0; i < 4; i++) {
        machines.emplace_back(machine, i);
    }

    thread breaker(breakdown_system);

    prod.join();

    this_thread::sleep_for(chrono::seconds(10));

    running = false;

    for (auto& m : machines) {
    	m.join();
    }
    breaker.join();

    cout << "Работа завершена\n";
    return 0;
}
