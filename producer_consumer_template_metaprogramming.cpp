
// ============================================================
// Producer-Consumer Pattern using Template Metaprogramming
// Modern C++ (C++17)
// ============================================================

#include <iostream>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <queue>
#include <atomic>
#include <vector>
#include <type_traits>
#include <chrono>

// ============================================================
// Policy Definitions
// ============================================================

struct BlockingPolicy {};
struct NonBlockingPolicy {};

// ============================================================
// Bounded Buffer (Compile-Time Capacity + Policy Based Design)
// ============================================================

template<typename T, size_t Capacity, typename Policy = BlockingPolicy>
class BoundedBuffer
{
    static_assert(Capacity > 0, "Capacity must be greater than zero");

public:
    using value_type = T;

    void push(const T& item)
    {
        if constexpr (std::is_same_v<Policy, BlockingPolicy>)
        {
            std::unique_lock<std::mutex> lock(m_mutex);
            m_not_full.wait(lock, [this] { return m_queue.size() < Capacity; });

            m_queue.push(item);
            m_not_empty.notify_one();
        }
        else
        {
            std::lock_guard<std::mutex> lock(m_mutex);
            if (m_queue.size() < Capacity)
            {
                m_queue.push(item);
            }
        }
    }

    bool pop(T& item)
    {
        if constexpr (std::is_same_v<Policy, BlockingPolicy>)
        {
            std::unique_lock<std::mutex> lock(m_mutex);
            m_not_empty.wait(lock, [this] { return !m_queue.empty(); });

            item = std::move(m_queue.front());
            m_queue.pop();
            m_not_full.notify_one();
            return true;
        }
        else
        {
            std::lock_guard<std::mutex> lock(m_mutex);
            if (m_queue.empty())
                return false;

            item = std::move(m_queue.front());
            m_queue.pop();
            return true;
        }
    }

private:
    std::queue<T> m_queue;
    std::mutex m_mutex;
    std::condition_variable m_not_full;
    std::condition_variable m_not_empty;
};

// ============================================================
// Producer
// ============================================================

template<typename Buffer>
class Producer
{
public:
    explicit Producer(Buffer& buffer) : m_buffer(buffer) {}

    template<typename... Args>
    void produce(Args&&... args)
    {
        m_buffer.push(typename Buffer::value_type(std::forward<Args>(args)...));
    }

private:
    Buffer& m_buffer;
};

// ============================================================
// Consumer
// ============================================================

template<typename Buffer>
class Consumer
{
public:
    explicit Consumer(Buffer& buffer) : m_buffer(buffer) {}

    void consume()
    {
        typename Buffer::value_type item;
        if (m_buffer.pop(item))
        {
            process(item);
        }
    }

private:
    void process(const typename Buffer::value_type& item)
    {
        std::cout << "Consumed: " << item << std::endl;
    }

    Buffer& m_buffer;
};

// ============================================================
// Example Usage
// ============================================================

int main()
{
    using Buffer = BoundedBuffer<int, 5, BlockingPolicy>;

    Buffer buffer;
    Producer<Buffer> producer(buffer);
    Consumer<Buffer> consumer(buffer);

    std::thread prod([&]() {
        for (int i = 0; i < 10; ++i)
        {
            producer.produce(i);
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
    });

    std::thread cons([&]() {
        for (int i = 0; i < 10; ++i)
        {
            consumer.consume();
        }
    });

    prod.join();
    cons.join();

    return 0;
}
