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
#include "awaiter.hpp"
#include "result.hpp"
using namespace std;

//前置声明
template <typename ResultType, typename Executor>
struct Task;

template <typename Executor>
struct Task<void, Executor>;

template <typename ResultType, typename Executor>
struct TaskPromise
{
    // 协程启动时也需要在恢复时实现调度
    DispatchAwaiter initial_suspend()
    {
        return DispatchAwaiter{&_executor};
    }

    std::suspend_always final_suspend() noexcept
    {
        return {};
    }

    Task<ResultType, Executor> get_return_object()
    {
        return Task{std::coroutine_handle<TaskPromise>::from_promise(*this)};
    }

    template <typename _ResultType, typename _Executor>
    TaskAwaiter<_ResultType, _Executor> await_transform(Task<_ResultType, _Executor> &&task)
    {
        return TaskAwaiter<_ResultType, _Executor>(&_executor, std::move(task));
    }

    template <typename _Rep, typename _Period>
    SleepAwaiter await_transform(std::chrono::duration<_Rep, _Period> &&duration)
    {
        return SleepAwaiter(&_executor, std::chrono::duration_cast<std::chrono::milliseconds>(duration).count());
    }

    template <typename _ValueType>
    ReaderAwaiter<_ValueType> await_transform(ReaderAwaiter<_ValueType> reader_awaiter)
    {
        reader_awaiter.executor = &_executor;
        return reader_awaiter;
    }

    template <typename _ValueType>
    WriterAwaiter<_ValueType> await_transform(WriterAwaiter<_ValueType> writer_awaiter)
    {
        writer_awaiter.executor = &_executor;
        return writer_awaiter;
    }

    void unhandled_exception()
    {
        std::lock_guard lock(_completion_lock);
        _result = Result<ResultType>(std::move(std::current_exception()));
        // 通知get_result当中的wait
        _completion.notify_all();
        // 调用回调
        notify_callback();
    }

    void return_value(ResultType value)
    {
        std::lock_guard lock(_completion_lock);
        _result = Result<ResultType>(std::move(value));
        _completion.notify_all();
        // 调用回调
        notify_callback();
    }

    // 获取结果，若没有结果则阻塞等待--提供给Task使用
    ResultType get_result()
    {
        // 如果_result没有值，则等待写入值之后调用notify_all
        std::unique_lock lock(_completion_lock);
        if (!_result.has_value())
        {
            // 等待写入值之后调用notify_all
            _completion.wait(lock);
        }
        // 有值，则返回（或者抛出异常）
        return _result->get_or_throw();
    }

    // 注册回调
    void on_completed(std::function<void(Result<ResultType>)> &&func)
    {
        std::unique_lock lock(_completion_lock);
        // 加锁判断result
        if (_result.has_value())
        {
            //_result有值，则调用回调
            auto value = _result.value();
            // 解锁之后调用func
            lock.unlock();
            func(std::move(value));
        }
        else
        {
            // 否则添加回调函数，等待回调
            _completion_callbacks.push_back(func);
        }
    }

private:
    Executor _executor;

    std::optional<Result<ResultType>> _result;

    std::mutex _completion_lock;
    std::condition_variable _completion;

    // 回调列表，我们允许对同一个 Task 添加多个回调
    std::list<std::function<void(Result<ResultType>)>> _completion_callbacks;

    // 通知回调，调用回调函数，将结果传递给回调函数
    void notify_callback()
    {
        auto value = _result.value();
        for (auto &callback : _completion_callbacks)
        {
            callback(value);
        }
        // 调用完成，清空回调
        _completion_callbacks.clear();
    }
};

//TaskPromise的void特化
template <typename Executor>
struct TaskPromise<void, Executor>
{
    // 协程启动时也需要在恢复时实现调度
    DispatchAwaiter initial_suspend()
    {
        return DispatchAwaiter{&_executor};
    }

    std::suspend_always final_suspend() noexcept
    {
        return {};
    }

    Task<void, Executor> get_return_object()
    {
        return Task{std::coroutine_handle<TaskPromise>::from_promise(*this)};
    }

    template <typename _ResultType, typename _Executor>
    TaskAwaiter<_ResultType, _Executor> await_transform(Task<_ResultType, _Executor> &&task)
    {
        return TaskAwaiter<_ResultType, _Executor>(&_executor, std::move(task));
    }

    template <typename _Rep, typename _Period>
    SleepAwaiter await_transform(std::chrono::duration<_Rep, _Period> &&duration)
    {
        return SleepAwaiter(&_executor, std::chrono::duration_cast<std::chrono::milliseconds>(duration).count());
    }

    template <typename _ValueType>
    ReaderAwaiter<_ValueType> await_transform(ReaderAwaiter<_ValueType> reader_awaiter)
    {
        reader_awaiter.set_executor(&_executor);
        return reader_awaiter;
    }

    template <typename _ValueType>
    WriterAwaiter<_ValueType> await_transform(WriterAwaiter<_ValueType> writer_awaiter)
    {
        writer_awaiter.set_executor(&_executor);
        return writer_awaiter;
    }

    void unhandled_exception()
    {
        std::lock_guard lock(_completion_lock);
        _result = Result<void>(std::move(std::current_exception()));
        // 通知get_result当中的wait
        _completion.notify_all();
        // 调用回调
        notify_callback();
    }

    // void return_value(ResultType value)
    // {
    //     std::lock_guard lock(_completion_lock);
    //     _result = Result<ResultType>(std::move(value));
    //     _completion.notify_all();
    //     // 调用回调
    //     notify_callback();
    // }

    void return_void()
    {
        std::lock_guard lock(_completion_lock);
        _result = Result<void>();
        _completion.notify_all();
        notify_callback();
    }

    // 获取结果，若没有结果则阻塞等待--提供给Task使用
    void get_result()
    {
        // 如果_result没有值，则等待写入值之后调用notify_all
        std::unique_lock lock(_completion_lock);
        if (!_result.has_value())
        {
            // 等待写入值之后调用notify_all
            _completion.wait(lock);
        }
        // 有值，则返回（或者抛出异常）
        _result->get_or_throw();
    }

    // 注册回调
    void on_completed(std::function<void(Result<void>)> &&func)
    {
        std::unique_lock lock(_completion_lock);
        // 加锁判断result
        if (_result.has_value())
        {
            //_result有值，则调用回调
            auto value = _result.value();
            // 解锁之后调用func
            lock.unlock();
            func(std::move(value));
        }
        else
        {
            // 否则添加回调函数，等待回调
            _completion_callbacks.push_back(func);
        }
    }

private:
    Executor _executor;

    std::optional<Result<void>> _result;

    std::mutex _completion_lock;
    std::condition_variable _completion;

    // 回调列表，我们允许对同一个 Task 添加多个回调
    std::list<std::function<void(Result<void>)>> _completion_callbacks;

    // 通知回调，调用回调函数，将结果传递给回调函数
    void notify_callback()
    {
        auto value = _result.value();
        for (auto &callback : _completion_callbacks)
        {
            callback(value);
        }
        // 调用完成，清空回调
        _completion_callbacks.clear();
    }
};

// NewThreadExecutor 是 AbstractExecutor 的子类，作为模板参数 Executor 的默认值
template <typename ResultType, typename Executor>
struct Task
{
    using promise_type = TaskPromise<ResultType, Executor>;

    ResultType get_result()
    {
        return _handle.promise().get_result();
    }

    // 如果有值，处理值
    Task &then(std::function<void(ResultType)> &&func)
    {
        _handle.promise().on_completed([func](auto result)
                                       {
            try 
            {
                func(result.get_or_throw());
            } 
            catch (std::exception &e) 
            {
                // 忽略异常
            } });
        return *this;
    }

    // 如果有异常，处理异常
    Task &catching(std::function<void(std::exception &)> &&func)
    {
        _handle.promise().on_completed([func](auto result)
                                       {
            try 
            {
                // 忽略返回值
                result.get_or_throw();
            } 
            catch (std::exception &e) 
            {
                func(e);
            } });
        return *this;
    }

    Task &finally(std::function<void()> &&func)
    {
        _handle.promise().on_completed([func](auto result)
                                       { func(); });
        return *this;
    }

    explicit Task(std::coroutine_handle<promise_type> handle) noexcept
        : _handle(handle)
    {
    }

    Task(Task &&task) noexcept
        : _handle(std::exchange(task._handle, {}))
    {
    }

    Task(Task &) = delete;

    Task &operator=(Task &) = delete;

    ~Task()
    {
        if (_handle)
        {
            _handle.destroy();
        }
    }

private:
    std::coroutine_handle<TaskPromise<ResultType, Executor>> _handle;
};

//Task的void特化
template <typename Executor>
struct Task<void, Executor>
{
    using promise_type = TaskPromise<void, Executor>;

    void get_result()
    {
        return _handle.promise().get_result();
    }

    // 如果有值，处理值
    Task &then(std::function<void()> &&func)
    {
        _handle.promise().on_completed([func](auto result)
                                       {
            try 
            {
                result.get_or_throw();
                func();
            } 
            catch (std::exception &e) 
            {
                // 忽略异常
            } });
        return *this;
    }

    // 如果有异常，处理异常
    Task &catching(std::function<void(std::exception &)> &&func)
    {
        _handle.promise().on_completed([func](auto result)
                                       {
            try 
            {
                // 忽略返回值
                result.get_or_throw();
            } 
            catch (std::exception &e) 
            {
                func(e);
            } });
        return *this;
    }

    Task &finally(std::function<void()> &&func)
    {
        _handle.promise().on_completed([func](auto result)
                                       { func(); });
        return *this;
    }

    explicit Task(std::coroutine_handle<promise_type> handle) noexcept
        : _handle(handle)
    {
    }

    Task(Task &&task) noexcept
        : _handle(std::exchange(task._handle, {}))
    {
    }

    Task(Task &) = delete;

    Task &operator=(Task &) = delete;

    ~Task()
    {
        if (_handle)
        {
            _handle.destroy();
        }
    }

private:
    std::coroutine_handle<TaskPromise<void, Executor>> _handle;
};