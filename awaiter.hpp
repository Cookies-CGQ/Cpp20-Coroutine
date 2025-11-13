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
#include "executor.hpp"
#include "task.hpp"
#include "result.hpp"
#include "channel.hpp"
using namespace std;

//前置声明
template <typename ResultType, typename Executor>
struct Task;

template <typename Executor>
struct Task<void, Executor>;

// 调度器的类型有多种，因此专门提供一个模板参数 Executor
template <typename Result, typename Executor>
struct TaskAwaiter
{
    explicit TaskAwaiter(AbstractExecutor *executor, Task<Result, Executor> &&task) noexcept
        : _executor(executor), _task(std::move(task))
    {
    }

    TaskAwaiter(TaskAwaiter &&completion) noexcept
        : _executor(completion._executor), _task(std::exchange(completion._task, {}))
    {
    }

    TaskAwaiter(TaskAwaiter &) = delete;

    TaskAwaiter &operator=(TaskAwaiter &) = delete;

    // constexpr的作用：
    // 1. 可以在编译时计算出结果
    // 2. 可以在编译时判断是否需要挂起
    constexpr bool await_ready() const noexcept
    {
        return false;
    }

    void await_suspend(std::coroutine_handle<> handle) noexcept
    {
        // //_task执行完之后才调用resume，此时一定有值
        // _task.finally([handle]()
        //               { handle.resume(); });

        // 改为调度器调度
        _task.finally([handle, this]()
                      { _executor->execute([handle]()
                                           { handle.resume(); }); });
    }

    // 这里是co_await之后的返回值
    Result await_resume() noexcept
    {
        return _task.get_result();
    }

private:
    Task<Result, Executor> _task;
    AbstractExecutor *_executor;
};


struct DispatchAwaiter
{
    explicit DispatchAwaiter(AbstractExecutor *executor) noexcept
        : _executor(executor)
    {
    }

    bool await_ready() const
    {
        return false;
    }

    void await_suspend(std::coroutine_handle<> handle) const
    {
        // 调度到协程对应的调度器上
        _executor->execute([handle]()
                           { handle.resume(); });
    }

    void await_resume() const
    {
    }

private:
    AbstractExecutor *_executor;
};

struct SleepAwaiter
{
    explicit SleepAwaiter(AbstractExecutor *executor, long long duration) noexcept
        : _executor(executor), _duration(duration)
    {
    }

    bool await_ready() const
    {
        return false;
    }

    void await_suspend(std::coroutine_handle<> handle)
    {
        // 自定义的定时任务调度器，全局只需要一个实例
        static Scheduler scheduler;

        scheduler.execute([this, handle]()
        {
            //_duration毫秒之后执行下面的代码
            _executor->execute([handle]()
            {
                handle.resume();
            }); 
        }, _duration);
    }

    void await_resume()
    {
    }

private:
    AbstractExecutor *_executor;
    long long _duration; // 等待的时间，单位为毫秒
};

template <typename ValueType>
struct WriterAwaiter
{
    WriterAwaiter(Channel<ValueType> *channel, ValueType value)
        : _channel(channel), _value(value)
    {
    }

    WriterAwaiter(WriterAwaiter &&other) noexcept
        : _channel(std::exchange(other._channel, nullptr)),
          _executor(std::exchange(other._executor, nullptr)),
          _value(other._value),
          _handle(other._handle)
    {
    }

    bool await_ready()
    {
        return false;
    }

    auto await_suspend(std::coroutine_handle<> coroutine_handle)
    {
        // 记录协程handle，恢复时用
        _handle = coroutine_handle;
        // 将自身传给Channel，Channel内部会根据自身状态处理是否立即恢复或者挂起
        _channel->try_push_writer(this);
    }

    void await_resume()
    {
        // Channel 关闭时也会将挂起的读写协程恢复
        // 要检查是否是关闭引起的恢复，如果是，check_closed 会抛出 Channel 关闭异常
        _channel->check_closed();
        _channel = nullptr;
    }

    // Channel当中恢复该协程时调用resume函数
    void resume()
    {
        // 将调度器调度的逻辑封装在这里
        if (_executor)
        {
            _executor->execute([this]()
                               { _handle.resume(); });
        }
        else
        {
            _handle.resume();
        }
    }

    ValueType value() const
    {
        return _value;
    }

    void set_executor(AbstractExecutor *executor)
    {
        if(executor)
        {
            _executor = executor;
        }
    }

    ~WriterAwaiter()
    {
        //_channel不为空，说明协程提前销毁了
        // 调用channel的remove_reader将自己直接移除
        if (_channel)
            _channel->remove_writer(this);
    }

private:
    Channel<ValueType> *_channel;
    AbstractExecutor *_executor = nullptr;
    ValueType _value;
    std::coroutine_handle<> _handle;
};

template <typename ValueType>
struct ReaderAwaiter
{
    explicit ReaderAwaiter(Channel<ValueType> *channel)
        : _channel(channel)
    {
    }

    // 实现移动构造函数，主要目的是原对象的channel置为空
    ReaderAwaiter(ReaderAwaiter &&other) noexcept
        : _channel(std::exchange(other._channel, nullptr)),
          _executor(std::exchange(other._executor, nullptr)),
          _value(other._value),
          _p_value(std::exchange(other._p_value, nullptr)),
          _handle(other._handle)
    {
    }

    bool await_ready()
    {
        return false;
    }

    auto await_suspend(std::coroutine_handle<> coroutine_handle)
    {
        _handle = coroutine_handle;
        // 将自身传给Channel，Channel内部会根据自身状态处理是否立即恢复或者挂起
        _channel->try_push_reader(this);
    }

    int await_resume()
    {
        // Channel 关闭时也会将挂起的读写协程恢复
        // 要检查是否是关闭引起的恢复，如果是，check_closed 会抛出 Channel 关闭异常
        _channel->check_closed();
        // 协程恢复，channel已经没用了，置空
        _channel = nullptr;
        // 读取到的值
        return _value;
    }

    // Channel当中恢复该协程时调用resume函数
    void resume(ValueType value)
    {
        _value = value;
        if (_p_value)
        {
            *_p_value = value;
        }
        resume();
    }

    // Channel 关闭时调用 resume() 函数来恢复该协程
    // 在 await_resume 当中，如果 Channel 关闭，会抛出 Channel 关闭异常
    void resume()
    {
        if (_executor)
        {
            _executor->execute([this]()
                               { _handle.resume(); });
        }
        else
        {
            _handle.resume();
        }
    }

    void set_p_value(ValueType *p_value)
    {
        _p_value = p_value;
    }

    void set_executor(AbstractExecutor *executor)
    {
        if(executor)
        {
            _executor = executor;
        }
    }

    ~ReaderAwaiter()
    {
        //_channel不为空，说明协程提前销毁了
        // 调用channel的remove_reader函数将自己直接移除
        if (_channel)
            _channel->remove_reader(this);
    }

private:
    Channel<ValueType> *_channel;
    AbstractExecutor *_executor = nullptr;
    ValueType _value;
    // 用于 channel >> received; 这种情况
    // 需要将变量的地址传入，协程恢复时写入变量内存
    ValueType *_p_value = nullptr;
    std::coroutine_handle<> _handle;
};