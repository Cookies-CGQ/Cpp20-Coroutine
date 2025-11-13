#pragma once

#include <iostream>
#include <cstring>
#include <cstdlib>
#include <coroutine>
#include <exception>
#include <utility>
#include <optional>
#include <functional>
#include <mutex>
#include <condition_variable>
#include <list>
#include <memory>
#include <chrono>
#include <thread>
#include <unistd.h>
#include <future>
#include <queue>
using namespace std;


//调度器抽象接口
class AbstractExecutor 
{
public:
    virtual void execute(std::function<void()> &&func) = 0;
};

// 无操作调度器，直接在当前线程执行
class NoopExecutor : public AbstractExecutor
{
public:
    void execute(std::function<void()> &&func) override
    {
        func();
    }
};

//创建新线程调度器，每次调度都创建一个新的线程，detach表示线程不受主线程控制，主线程可以继续执行
class NewThreadExecutor : public AbstractExecutor
{
public:
    void execute(std::function<void()> &&func) override
    {
        std::thread(func).detach();
    }
};

//异步调度器，每次调度都创建一个新的线程，async表示线程会在后台执行，主线程可以继续执行
//与NewThreadExecutor差不多，区别是调度时交给std::async处理，利用async背后的线程调度，提升线程的利用率
class AsyncExecutor : public AbstractExecutor
{
public:
    void execute(std::function<void()> &&func) override 
    {
        auto future = std::async(func);
    }
};

//简单的单事件循环调度器
class LooperExecutor : public AbstractExecutor
{
private:
    std::condition_variable _queue_condition;
    std::mutex _queue_lock;
    std::queue<std::function<void()>> _executable_queue;

    //true为活动状态，false为停止状态
    std::atomic<bool> _is_active;
    //工作线程，用于处理事件循环
    std::thread _work_thread;

    //处理事件循环
    void run_loop()
    {
        //检查当前事件循环是否处于工作状态，或者调度器队列没有清空
        while(_is_active.load(std::memory_order_relaxed) || !_executable_queue.empty())
        {
            std::unique_lock lock(_queue_lock);
            //如果队列为空，就需要等待新任务加入队列或者关闭事件循环的通知
            if(_executable_queue.empty())
            {
                //队列为空，那么说明收到的是关闭的通知
                _queue_condition.wait(lock);
                //如果队列为空，那么说明收到的是关闭的通知
                if(_executable_queue.empty())
                {
                    //现有逻辑下此处break可以
                    //使用continue可以再次检查状态和队列，方便将来扩展
                    continue;
                }
            }
            //取出任务，解锁，执行任务
            auto func = _executable_queue.front();
            _executable_queue.pop();
            lock.unlock();

            func();
        }
    }

public:
    LooperExecutor()
    {
        _is_active.store(true, std::memory_order_relaxed);
        _work_thread = std::thread(&LooperExecutor::run_loop, this);
    }

    ~LooperExecutor()
    {
        shutdown(false);
        //等待线程执行完，防止出现意外情况
        join();
    }

    void execute(std::function<void()> &&func) override
    {
        std::unique_lock lock(_queue_lock);
        if(_is_active.load(std::memory_order_relaxed))
        {
            _executable_queue.push(func);
            lock.unlock();
            //通知队列，主要用于队列之前为空时调用wait等待的情况
            //通知不需要加锁，否则锁会交给wait方导致当前线程阻塞
            _queue_condition.notify_one();
        }
    }

    //关闭事件循环，wait_for_complete表示是否等待所有任务执行完毕
    void shutdown(bool wait_for_complete = true)
    {
        //修改后立即生效，在run_loop当中就能尽早（加锁前）就检测到_is_active的变化
        _is_active.store(false, std::memory_order_relaxed);
        if(!wait_for_complete)
        {
            std::unique_lock lock(_queue_lock);
            //清空任务队列
            decltype(_executable_queue) empty_queue;
            std::swap(_executable_queue, empty_queue);
            lock.unlock();
        }
        //通知wait函数，避免Looper线程不退出
        //不需要加锁，否则锁会交给wait方导致当前线程阻塞
        _queue_condition.notify_all();
    }

    void join()
    {
        if(_work_thread.joinable())
        {
            _work_thread.join();
        }
    }
};

//共享事件循环调度器，使用单例模式，作用就是让各个协程共享一个LooperExecutor实例
//使用时直接调用execute方法即可
class SharedLooperExecutor : public AbstractExecutor
{
public:
    void execute(std::function<void()> &&func) override
    {
        static LooperExecutor SharedLooperExecutor;
        SharedLooperExecutor.execute(std::move(func));
    }
};

//定时任务描述--包含一个函数和它要执行的绝对时间
class DelayedExecutable
{
public:
    DelayedExecutable(std::function<void()> &&func, long long delay)
        :_func(std::move(func))
    {
        using namespace std;
        using namespace std::chrono;
        
        auto now = system_clock::now();
        //当前时间戳，单位毫秒
        auto current = duration_cast<milliseconds>(now.time_since_epoch()).count();

        //计算出任务的计划执行时间
        _scheduled_time = current + delay;
    }

    //调用时，返回从当前时间还需要多少毫秒到任务执行时间
    long long delay() const 
    {
        using namespace std;
        using namespace std::chrono;
        
        auto now = system_clock::now();
        auto current = duration_cast<milliseconds>(now.time_since_epoch()).count();

        return _scheduled_time - current;
    }

    //返回执行时间
    long long get_scheduled_time() const
    {
        return _scheduled_time;
    }

    //执行任务
    void operator()()
    {
        _func();
    }
    
private:
    long long _scheduled_time;
    std::function<void()> _func;
};

//DelayedExecutable比较仿函数
class DelayedExecutableCompare
{
public:
    bool operator() (DelayedExecutable &left, DelayedExecutable &right)
    {
        //按照任务执行时间升序排列
        return left.get_scheduled_time() > right.get_scheduled_time();
    }
};

//定时任务调度器
class Scheduler
{
private:
    std::condition_variable _queue_condition;
    std::mutex _queue_lock;
    //注意这里改用优先级队列--小顶堆--greater，所以DelayExecutableCompare要用>符号
    std::priority_queue<DelayedExecutable, std::vector<DelayedExecutable>, DelayedExecutableCompare> _executable_queue;

    std::atomic<bool> _is_active;
    std::thread _work_thread;

    void run_loop()
    {
        while(_is_active.load(std::memory_order_relaxed) || !_executable_queue.empty())
        {
            std::unique_lock lock(_queue_lock);
            if(_executable_queue.empty())
            {
                _queue_condition.wait(lock);
                if(_executable_queue.empty())
                {
                    continue;
                }
            }

            //需要判断最先执行的任务是否到时间了
            auto executable = _executable_queue.top();
            long long delay = executable.delay();
            if(delay > 0)
            {
                //队头任务还没到时间，再等待delay毫秒
                auto status = _queue_condition.wait_for(lock, std::chrono::milliseconds(delay));
                //如果等待期间没有延时比 delay 更小的任务加入，这里就会返回 timeout
                //如果有小于 delay 毫秒的任务加入，wait被唤醒，这里就会返回 not_timeout
                if(status != std::cv_status::timeout)
                {
                    // 不是 timeout，需要重新计算队头的延时
                    continue;
                }
            }
            _executable_queue.pop();    
            lock.unlock();
            executable();//执行任务--operator()
        }
    }

public:
    Scheduler()
    {
        _is_active.store(true, std::memory_order_relaxed);
        _work_thread = std::thread(&Scheduler::run_loop, this);
    }

    ~Scheduler()
    {
        shutdown(false);
        //等待线程执行完，防止出现意外情况
        join();
    }

    void execute(std::function<void()> &&func, long long delay)
    {
        delay = delay < 0 ? 0 : delay;
        std::unique_lock lock(_queue_lock);
        if(_is_active.load(std::memory_order_relaxed))
        {
            // 只有队列为空或者比当前队头任务的延时更小时，需要调用 notify_one
            // 其他情况只需要按顺序依次执行即可
            bool need_notify = _executable_queue.empty() || _executable_queue.top().delay() > delay;
            _executable_queue.push(DelayedExecutable(std::move(func), delay));
            lock.unlock();
            if (need_notify)
            {
                _queue_condition.notify_one();
            }
        }
    }

    //关闭事件循环，wait_for_complete表示是否等待所有任务执行完毕
    void shutdown(bool wait_for_complete = true)
    {
        //修改后立即生效，在run_loop当中就能尽早（加锁前）就检测到_is_active的变化
        _is_active.store(false, std::memory_order_relaxed);
        if(!wait_for_complete)
        {
            std::unique_lock lock(_queue_lock);
            //清空任务队列
            decltype(_executable_queue) empty_queue;
            std::swap(_executable_queue, empty_queue);
            lock.unlock();
        }
        //通知wait函数，避免线程不退出
        //不需要加锁，否则锁会交给wait方导致当前线程阻塞
        _queue_condition.notify_all();
    }

    void join()
    {
        if(_work_thread.joinable())
        {
            _work_thread.join();
        }
    }

};