#include <iostream>
using namespace std;
#include <atomic>
#include <thread>
#include <mutex>
#include <vector>
#include <chrono>
#include <semaphore>
#include <random>
#include <queue>
#include <functional>
#include <condition_variable>
#include <boost/thread.hpp>


std::mutex mtx1;
std::mutex global_employee_mtx;
std::mutex global_queue_mtx;

struct Employee {
	int id;
	int priority;
	bool operator<(const Employee& other) const {
		return priority > other.priority;
	}
};

void producer(std::atomic<int>& employeeNumber, int queueNumber, std::priority_queue<Employee>& queue,
		std::mutex& queue_mtx, std::condition_variable& cv, std::vector<std::condition_variable>& all_cvs) {

	while (true){
		int id;
		bool is_last = false;

		{
			std::lock_guard<std::mutex> lock(global_employee_mtx);
		    if (employeeNumber.load() <= 0) break;
		    id = employeeNumber.load();
		    if (id == 1) is_last = true;
		    employeeNumber--;
		}

		{
			std::lock_guard<std::mutex> lock(queue_mtx);
			queue.push({id, id % 5});
		}

		cv.notify_one();

		if (is_last) {
			for (auto& c : all_cvs) c.notify_all();
		}

		{
			std::lock_guard<std::mutex> lock(mtx1);
			cout << "Сотрудник с id " << id << " встал в очередь #" << queueNumber << endl;
		}

		std::this_thread::sleep_for(std::chrono::milliseconds(250));
	}

}

void consumer(std::atomic<int>& employeeNumber, int queueNumber, std::priority_queue<Employee>& queue,
		std::mutex& queue_mtx, std::condition_variable& cv, std::vector<std::chrono::steady_clock::time_point>& last_activity) {

	std::random_device rd;
	std::mt19937 gen(rd());
	std::uniform_int_distribution<> dis(300, 600);

	while(true) {
		Employee emp;

		{
			std::unique_lock<std::mutex> lock(queue_mtx);
			while(queue.empty() && employeeNumber.load() > 0) {
				cv.wait(lock);
			}
			if (queue.empty()) break;
		    emp = queue.top();
		    queue.pop();
		}

		std::this_thread::sleep_for(std::chrono::milliseconds(dis(gen)));

		last_activity[queueNumber - 1] = std::chrono::steady_clock::now();

		std::lock_guard<std::mutex> lock(mtx1);
		cout << "Сотрудник с id " << emp.id << " прошёл через турникет в очереди #" << queueNumber << endl;
	}
}

int main() {
	std::atomic<int> employeeNumber{0};
	cout << "Введите количество сотрудников: ";
	int temp;
	cin >> temp;
	employeeNumber.store(temp);

	int queuesAmount = 5;
	vector<std::thread> producers;
	vector<std::thread> consumers;
	vector<std::priority_queue<Employee>> queues(10);
	vector<std::mutex> mutexes(10);
	vector<condition_variable> cond_vars(10);

	vector<std::chrono::steady_clock::time_point> last_activity(10);
	for (int i = 0; i < 10; i++) {
		last_activity[i] = std::chrono::steady_clock::now();
	}


	for (int i = 0; i < 5; i++) {
		producers.push_back(std::thread(producer, std::ref(employeeNumber), i+1,
				std::ref(queues[i]), std::ref(mutexes[i]), std::ref(cond_vars[i]), std::ref(cond_vars)));
		consumers.push_back(std::thread(consumer, std::ref(employeeNumber), i+1,
				std::ref(queues[i]), std::ref(mutexes[i]), std::ref(cond_vars[i]), std::ref(last_activity)));
	}

	while (employeeNumber.load() > 0 && queuesAmount != 10) {
		std::this_thread::sleep_for(std::chrono::milliseconds(500));
		bool queuesFull = true;
		{
			std::unique_lock<std::mutex> lock(global_queue_mtx);
			for (int i = 0; i < queuesAmount; i++) {
				if (queues[i].size() < 5) {
					queuesFull = false;
					break;
				}
			}
		}
		if (queuesFull) {
			cout << "Добавлена новая очередь!!"<< endl;
			producers.push_back(std::thread(producer, std::ref(employeeNumber), queuesAmount+1,
					std::ref(queues[queuesAmount]), std::ref(mutexes[queuesAmount]), std::ref(cond_vars[queuesAmount]), std::ref(cond_vars)));
			consumers.push_back(std::thread(consumer, std::ref(employeeNumber), queuesAmount+1,
					std::ref(queues[queuesAmount]), std::ref(mutexes[queuesAmount]), std::ref(cond_vars[queuesAmount]),std::ref(last_activity)));
			queuesAmount++;
		}

		for (int i = 0; i < queuesAmount; i++) {
			auto now = std::chrono::steady_clock::now();
			auto diff = std::chrono::duration_cast<std::chrono::seconds>(now - last_activity[i]).count();

			if (!queues[i].empty() && diff > 2) {
				int target = -1;
				size_t minSize = SIZE_MAX;

				for (int j = 0; j < queuesAmount; j++) {
					if (j == i) continue;

					std::lock_guard<std::mutex> lock(mutexes[j]);
					if (queues[j].size() < minSize) {
						minSize = queues[j].size();
						target = j;
					}
				}

				if (target == -1) continue;

				std::lock(mutexes[i], mutexes[target]);
				std::lock_guard<std::mutex> lock1(mutexes[i], std::adopt_lock);
				std::lock_guard<std::mutex> lock2(mutexes[target], std::adopt_lock);

				while (!queues[i].empty()) {
					queues[target].push(queues[i].top());
					queues[i].pop();
				}

				cond_vars[target].notify_all();

				cout << "Турникет #" << i + 1
						<< " завис! Перенаправление в самую короткую очередь #"
						<< target + 1 << endl;

				last_activity[i] = std::chrono::steady_clock::now();
			}
		}
	}

	for (auto& t : producers) t.join();
	for (auto& t : consumers) t.join();

	cout << "Все сотрудники обработаны!\n";
	cout << "Количество очередей: " << queuesAmount;

	return 0;
}
