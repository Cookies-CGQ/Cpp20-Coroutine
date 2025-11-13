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
#include "awaiter.hpp"
using namespace std;

//前置声明
template <typename ValueType>
struct WriterAwaiter;

template <typename ValueType>
struct ReaderAwaiter;

template <typename ValueType>
struct Channel
{
    auto write(ValueType value)
    {
        check_closed();
        return WriterAwaiter<ValueType>(this, value);
    }

    auto operator<<(ValueType value)
    {
        return write(value); // 复用
    }

    auto read()
    {
        check_closed();
        return ReaderAwaiter<ValueType>(this);
    }

    auto operator>>(ValueType &value_ref)
    {
        auto awaiter = read();
        // 保存待赋值的变量的地址，方便后续写入
        awaiter.set_p_value(&value_ref);
        return awaiter;
    }

    // try_push_writer 调用时，意味着有一个新的写入者挂起准备写入值到 Channel 当中，这时候有以下几种情况：
    // 1、Channel 当中有挂起的读取者，写入者直接将要写入的值传给读取者，恢复读取者，恢复写入者
    // 2、Channel 的 buffer 没满，写入者把值写入 buffer，然后立即恢复执行。
    // 3、Channel 的 buffer 已满，则写入者被存入挂起列表（writer_list）等待新的读取者读取时再恢复。
    void try_push_writer(WriterAwaiter<ValueType> *writer_awaiter)
    {
        std::unique_lock lock(_channel_lock);
        check_closed();
        // 1、检查有没有挂起的读取者
        if (!_reader_list.empty())
        {
            auto reader = _reader_list.front();
            _reader_list.pop_front();
            lock.unlock();

            reader->resume(writer_awaiter->value());
            writer_awaiter->resume();
            return;
        }

        // 2、buffer 没满，写入buffer
        if (_buffer.size() < _buffer_capacity)
        {
            _buffer.push(writer_awaiter->value());
            lock.unlock();
            writer_awaiter->resume();
            return;
        }

        // 3、buffer 已满，写入者被存入挂起列表（writer_list）等待新的读取者读取时再恢复。
        _writer_list.push_back(writer_awaiter);
    }

    // 相对应的，try_push_reader 调用时，意味着有一个新的读取者挂起准备从 Channel 当中读取值，这时候有以下几种情况：
    // 1、Channel 的 buffer 非空，读取者从 buffer 当中读取值，如果此时有挂起的写入者，需要去队头的写入者将值写入 buffer，然后立即恢复该写入者和当次的读取者。
    // 2、Channel 当中有挂起的写入者，写入者直接将要写入的值传给读取者，恢复读取者，恢复写入者
    // 3、Channel 的 buffer 为空，则读取者被存入挂起列表（reader_list）等待新的写入者写入时再恢复。
    void try_push_reader(ReaderAwaiter<ValueType> *reader_awaiter)
    {
        std::unique_lock lock(_channel_lock);
        check_closed();

        // 1、buffer 非空，读取者从buffer当中读取值
        if (!_buffer.empty())
        {
            auto value = _buffer.front();
            _buffer.pop();
            // 如果有等待写入的，唤醒等待写入队列的第一个写入者
            if (!_writer_list.empty())
            {
                auto writer = _writer_list.front();
                _writer_list.pop_front();
                // 将值写入buffer
                _buffer.push(writer->value());
                lock.unlock();
                writer->resume();
            }
            else
            {
                lock.unlock();
            }
            reader_awaiter->resume(value);
            return;
        }

        // 2、有挂起的写入者，写入者直接将要写入的值传给读取者，恢复读取者，恢复写入者
        if (!_writer_list.empty())
        {
            auto writer = _writer_list.front();
            _writer_list.pop_front();
            lock.unlock();

            reader_awaiter->resume(writer->value());
            writer->resume();
            return;
        }

        // 3、buffer 为空，则读取者被存入挂起列表（reader_list）等待新的写入者写入时再恢复。
        _reader_list.push_back(reader_awaiter);
    }

    struct ChannelClosedException : public std::exception
    {
        const char *what() const noexcept override
        {
            return "Channel is closed.";
        }
    };

    void check_closed()
    {
        // 如果关闭，则抛出异常
        if (!_is_active.load(std::memory_order_relaxed))
        {
            throw ChannelClosedException();
        }
    }

    explicit Channel(int capacity = 0)
        : _buffer_capacity(capacity)
    {
        _is_active.store(true, std::memory_order_relaxed);
    }

    // true表示Channel尚未关闭
    bool is_active()
    {
        return _is_active.load(std::memory_order_relaxed);
    }

    // 关闭Channel
    void close()
    {
        bool expect = true;
        // 判断如果已经关闭，则不再重复操作
        // 比较 _is_active 为 true 时才会完成设置操作，并且返回 true
        if (_is_active.compare_exchange_strong(expect, false, std::memory_order_relaxed))
        {
            // 清理资源
            clean_up();
        }
    }

    // 移除
    void remove_reader(ReaderAwaiter<ValueType> *reader_awaiter)
    {
        std::lock_guard lock(_channel_lock);
        _reader_list.remove(reader_awaiter);
    }

    void remove_writer(WriterAwaiter<ValueType> *writer_awaiter)
    {
        std::lock_guard lock(_channel_lock);
        _writer_list.remove(writer_awaiter);
    }

    Channel(Channel &&) = delete;
    Channel(Channel &) = delete;
    Channel &operator=(Channel &) = delete;

    ~Channel()
    {
        close();
    }

private:
    void clean_up()
    {
        std::lock_guard lock(_channel_lock);
        // 需要对已经挂起等待的协程予以恢复执行
        for (auto writer : _writer_list)
        {
            writer->resume();
        }
        _writer_list.clear();

        for (auto reader : _reader_list)
        {
            reader->resume();
        }
        _reader_list.clear();

        // 清空buffer
        decltype(_buffer)().swap(_buffer);
        // //等价于
        // decltype(_buffer) empty_buffer;
        // _buffer.swap(empty_buffer);
    }

private:
    int _buffer_capacity;                               //_buffer容量
    std::queue<ValueType> _buffer;                      //_buffer队列
    std::list<WriterAwaiter<ValueType> *> _writer_list; // buffer已经满时，新来的写入者需要挂起保存在这里等待恢复
    std::list<ReaderAwaiter<ValueType> *> _reader_list; // buffer已经空时，新来的读取者需要挂起保存在这里等待恢复
    std::atomic<bool> _is_active;                       // Channel的状态标识
    std::mutex _channel_lock;                           // Channel的互斥锁
    std::condition_variable _channel_condition;         // Channel的条件变量
};