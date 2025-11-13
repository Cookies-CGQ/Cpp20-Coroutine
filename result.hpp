#pragma once

#include <iostream>
#include <exception>
using namespace std;

template <typename T>
struct Result
{
    // 初始化为默认值
    explicit Result() = default;

    // 当Task正常返回时用结果初始化Result
    explicit Result(T &&value)
        : _value(std::move(value))
    {
    }

    // 当Task抛出异常时用异常初始化Result
    explicit Result(std::exception_ptr &&exception_ptr)
        : _exception_ptr(std::move(exception_ptr))
    {
    }

    // 读取结果，有异常则抛出异常
    T get_or_throw()
    {
        if (_exception_ptr)
        {
            // 重新抛出
            std::rethrow_exception(_exception_ptr);
        }
        return _value;
    }

private:
    T _value;
    std::exception_ptr _exception_ptr;
};

//Result的void特化
template<>
struct Result<void>
{
    // 初始化为默认值
    explicit Result() = default;

    // 当Task抛出异常时用异常初始化Result
    explicit Result(std::exception_ptr &&exception_ptr)
        : _exception_ptr(std::move(exception_ptr))
    {
    }

    // 读取结果，有异常则抛出异常
    void get_or_throw()
    {
        if (_exception_ptr)
        {
            // 重新抛出
            std::rethrow_exception(_exception_ptr);
        }
    }

private:
    std::exception_ptr _exception_ptr;
};