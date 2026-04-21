#include <iostream>
#include <vector>
#include <thread>
#include <queue>
#include <mutex>
#include <condition_variable>
#include <functional>
#include <future>
#include <atomic>
#include <chrono>

class ThreadPool {
private:
    std::vector<std::thread> workers;
    std::queue<std::function<void()>> tasks;
    
    std::mutex queue_mutex;
    std::condition_variable condition;
    std::atomic<bool> stop;

public:
    // конструктор. запуск N рабочих потоков
    explicit ThreadPool(size_t threads) : stop(false) {
        for (size_t i = 0; i < threads; ++i) {
            workers.emplace_back([this]() {
                while (true) {
                    std::function<void()> task;
                    {
                        // ожидание задачи или сигнала остановки
                        std::unique_lock<std::mutex> lock(this->queue_mutex);
                        this->condition.wait(lock, [this]() {
                            return this->stop || !this->tasks.empty();
                        });

                        // завершаем поток если пул остановлен и очередь пуста
                        if (this->stop && this->tasks.empty()) {
                            return;
                        }

                        // извлекаем задачу из очереди
                        task = std::move(this->tasks.front());
                        this->tasks.pop();
                    }
                    task();
                }
            });
        }
    }

    // метод добавления задачи в очередь
    template<class F, class... Args>
    auto enqueue(F&& f, Args&&... args) 
        -> std::future<typename std::invoke_result_t<F, Args...>> {
        
        // тип возвращаемого значения функции
        using return_type = typename std::invoke_result_t<F, Args...>;

        // упаковываем задачу для асинхронного выполнения и получения результата
        auto task = std::make_shared<std::packaged_task<return_type()>>(
            std::bind(std::forward<F>(f), std::forward<Args>(args)...)
        );

        std::future<return_type> result = task->get_future();

        {
            // добавление задачи в очередь
            std::unique_lock<std::mutex> lock(queue_mutex);
            if (stop) {
                throw std::runtime_error("Добавление задачи в остановленный ThreadPool");
            }
            tasks.emplace([task]() { (*task)(); });
        }

        // будим один из ожидающих потоков
        condition.notify_one();
        return result;
    }

    // деструктор. остановить работу пула и дожидается завершения потоков
    ~ThreadPool() {
        {
            std::unique_lock<std::mutex> lock(queue_mutex);
            stop = true;
        }
        condition.notify_all();
        
        for (std::thread& worker : workers) {
            if (worker.joinable()) {
                worker.join();
            }
        }
    }
};

// тестовые функции для задач

// вычисление чисел Фибоначчи
long long fibonacci(int n) {
    if (n <= 1) return n;
    long long a = 0, b = 1;
    for (int i = 2; i <= n; ++i) {
        long long temp = a + b;
        a = b;
        b = temp;
    }
    return b;
}

// вычисление факториала
unsigned long long factorial(int n) {
    unsigned long long res = 1;
    for (int i = 1; i <= n; ++i) {
        res *= i;
    }
    return res;
}

// имитация долгих вычислений
std::string long_task(int id, int sleep_ms) {
    std::this_thread::sleep_for(std::chrono::milliseconds(sleep_ms));
    return "Задача " + std::to_string(id) + " завершена (спала " + std::to_string(sleep_ms) + " мс)";
}

int main() {
    setlocale(LC_ALL, "ru_RU.UTF-8");

    try {
        std::cout << "Создаём пул из 4 потоков...\n\n";
        ThreadPool pool(4);

        std::vector<std::future<long long>> fib_results;
        std::vector<std::future<unsigned long long>> fact_results;
        std::vector<std::future<std::string>> sleep_results;

        std::cout << "--- Добавляем 20 задач в очередь ---\n";
        
        for (int i = 1; i <= 8; ++i) {
            fib_results.emplace_back(pool.enqueue(fibonacci, i * 10));
            std::cout << "Добавлена задача: Fibonacci(" << i * 10 << ")\n";
        }

        for (int i = 1; i <= 8; ++i) {
            fact_results.emplace_back(pool.enqueue(factorial, i + 5));
            std::cout << "Добавлена задача: Factorial(" << i + 5 << ")\n";
        }

        for (int i = 1; i <= 4; ++i) {
            sleep_results.emplace_back(pool.enqueue(long_task, i, 500));
            std::cout << "Добавлена задача: Sleep(" << 500 << " мс)\n";
        }

        std::cout << "\n--- Ожидаем результаты выполнения ---\n";

        for (size_t i = 0; i < fib_results.size(); ++i) {
            std::cout << "Fibonacci(" << (i + 1) * 10 << ") = " << fib_results[i].get() << "\n";
        }

        for (size_t i = 0; i < fact_results.size(); ++i) {
            std::cout << "Factorial(" << (i + 1) + 5 << ") = " << fact_results[i].get() << "\n";
        }

        for (size_t i = 0; i < sleep_results.size(); ++i) {
            std::cout << sleep_results[i].get() << "\n";
        }

        std::cout << "\nВсе 20 задач успешно выполнены!\n";

    }
    catch (const std::exception& e) {
        std::cerr << "Произошла ошибка: " << e.what() << "\n";
        return 1;
    }

    return 0;
}