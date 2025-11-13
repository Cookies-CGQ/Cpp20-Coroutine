#include <iostream>
#include <exception>
#include "task.hpp"
#include "channel.hpp"
#include "result.hpp"
#include "awaiter.hpp"
#include "executor.hpp"

using namespace std;

// test1 ////////////////////////////////////////////////////////////////

// Task<int, AsyncExecutor> simple_task2()
// {
//     std::cout << "task 2 start ..." << std::endl;
//     using namespace std::chrono_literals;
//     std::this_thread::sleep_for(1s);
//     std::cout << "task 2 return after 1s." << std::endl;
//     co_return 2;
// }

// Task<int, NewThreadExecutor> simple_task3()
// {
//     std::cout << "task 3 start ..." << std::endl;
//     using namespace std::chrono_literals;
//     std::this_thread::sleep_for(2s);
//     std::cout << "task 3 return after 2s." << std::endl;
//     co_return 3;
// }

// Task<int,LooperExecutor> simple_task()
// {
//     //协程启动时就要调度到LooperExecutor上
//     std::cout << "task start ..." << std::endl;
//     auto result2 = co_await simple_task2();
//     //协程从simple_task2挂起后恢复执行，也要调度到LooperExecutor上
//     std::cout << "return from task2: " << result2 << std::endl;
//     auto result3 = co_await simple_task3();
//     //同上
//     std::cout << "return from task3: " << result3 << std::endl;

//     co_return 1 + result2 + result3;
// }

// int main()
// {
//     auto simpleTask = simple_task();

//     simpleTask.then([](int i)
//                     { std::cout << "simple task end: " << i << std::endl; })
//         .catching([](std::exception &e)
//                   { std::cout << "error occurred " << e.what() << std::endl; });

//     try
//     {
//         auto i = simpleTask.get_result();
//         std::cout << "simple task end from get: " << i << std::endl;
//     }
//     catch (const std::exception &e)
//     {
//         std::cout << "error: " << e.what() << std::endl;
//     }

//     return 0;
// }

// test2 ////////////////////////////////////////////////////////////////

Task<int, AsyncExecutor> simple_task2()
{
    std::cout << "task 2 start ..." << std::endl;
    using namespace std::chrono_literals;
    // 之前的写法，用sleep_for让当前线程睡眠1秒
    // 1s是chrono_literals中的字面值写法，表示1秒
    // std::this_thread::sleep_for(1s);

    // 改为使用co_await 1s;
    co_await 1s;
    std::cout << "task 2 return after 1s." << std::endl;
    co_return 2;
}

Task<int, NewThreadExecutor> simple_task3()
{
    std::cout << "task 3 start ..." << std::endl;
    // using namespace std::chrono_literals;
    // std::this_thread::sleep_for(2s);
    // 改为使用co_await 2s;
    co_await 2s;
    std::cout << "task 3 return after 2s." << std::endl;
    co_return 3;
}

Task<int, LooperExecutor> simple_task()
{
    // 协程启动时就要调度到LooperExecutor上
    std::cout << "task start ..." << std::endl;
    auto result2 = co_await simple_task2();
    // 协程从simple_task2挂起后恢复执行，也要调度到LooperExecutor上
    std::cout << "return from task2: " << result2 << std::endl;
    auto result3 = co_await simple_task3();
    // 同上
    std::cout << "return from task3: " << result3 << std::endl;

    co_return 1 + result2 + result3;
}

void testTask()
{
    auto simpleTask = simple_task();

    simpleTask.then([](int i)
                    { std::cout << "simple task end: " << i << std::endl; })
        .catching([](std::exception &e)
                  { std::cout << "error occurred " << e.what() << std::endl; });

    try
    {
        auto i = simpleTask.get_result();
        std::cout << "simple task end from get: " << i << std::endl;
    }
    catch (const std::exception &e)
    {
        std::cout << "error: " << e.what() << std::endl;
    }
}

void testScheduler()
{
    auto scheduler = Scheduler();

    std::cout << "start" << std::endl;
    scheduler.execute([]()
                      { std::cout << "2" << std::endl; }, 100);
    scheduler.execute([]()
                      { std::cout << "1" << std::endl; }, 50);
    scheduler.execute([]()
                      { std::cout << "6" << std::endl; }, 1000);
    scheduler.execute([]()
                      { std::cout << "5" << std::endl; }, 500);
    scheduler.execute([]()
                      { std::cout << "3" << std::endl; }, 200);
    scheduler.execute([]()
                      { std::cout << "4" << std::endl; }, 300);

    scheduler.shutdown();
    scheduler.join();
}

// test3 ////////////////////////////////////////////////////////////////
using namespace std::chrono_literals;

Task<void, LooperExecutor> Producer(Channel<int> &channel)
{
    int i = 0;
    while (i < 10)
    {
        std::cout << "send: " << i << std::endl;
        // 或者使用 write 函数：co_await channel.write(i++);
        co_await (channel << i++);
        co_await 300ms;
    }

    co_await 4000ms;
    channel.close();
    std::cout << "close channel, exit." << std::endl;
}

Task<void, LooperExecutor> Consumer(Channel<int> &channel)
{
    while (channel.is_active())
    {
        try
        {
            // 或者使用 read 函数：auto received = co_await channel.read();
            int received;
            co_await (channel >> received);
            std::cout << "receive: " << received << std::endl;
            co_await 2s;
        }
        catch (std::exception &e)
        {
            std::cout << "exception: " << e.what() << std::endl;
        }
    }

    std::cout << "exit." << std::endl;
}

Task<void, LooperExecutor> Consumer2(Channel<int> &channel)
{
    while (channel.is_active())
    {
        try
        {
            auto received = co_await channel.read();
            std::cout << "receive2: " << received << std::endl;
            co_await 3s;
        }
        catch (std::exception &e)
        {
            std::cout << "exception2: " << e.what() << std::endl;
        }
    }
    std::cout << "exit2." << std::endl;
}

void testChannel()
{
    auto channel = Channel<int>(2);
    auto producer = Producer(channel);
    auto consumer = Consumer(channel);
    auto consumer2 = Consumer2(channel);

    // 等待协程执行完成再退出
    producer.get_result();
    consumer.get_result();
    consumer2.get_result();
}

int main()
{
    testTask();
    //testScheduler();
    //testChannel();

    return 0;
}