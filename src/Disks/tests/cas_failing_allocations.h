#pragma once

#include <Common/CurrentMemoryTracker.h>
#include <Common/Exception.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>
#include <base/defines.h>
#include <base/scope_guard.h>
#include <base/types.h>

#include <exception>
#include <functional>
#include <thread>

/// Runs code on a thread whose tracked allocations fail, to test cleanup that must survive an allocation failure.
namespace DB::Cas::tests
{

/// A sanitizer build does not charge `operator new` to the memory tracker.
#if defined(SANITIZER)
inline constexpr bool kAllocationsReachTheTracker = false;
#else
inline constexpr bool kAllocationsReachTheTracker = true;
#endif

/// Allocations of at least this size fail once armed. A short literal fits a string's inline buffer, while the
/// CAS diagnostic texts do not.
inline constexpr UInt64 kFailFromBytes = 48;

/// Outlives the positive control's allocation, so the compiler cannot elide it.
inline String failing_allocation_sink;

/// The memory tracker of the thread `runWithFailingAllocations` runs, on that thread only.
inline thread_local MemoryTracker * limited_thread_tracker = nullptr;

/// Makes allocations of at least `kFailFromBytes` fail on the thread `runWithFailingAllocations` runs, until that
/// call returns. Callable from inside its `fn`, to fail only the allocations after a chosen point.
inline void armFailingAllocations()
{
    CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(kFailFromBytes);
    if (limited_thread_tracker)
        limited_thread_tracker->setHardLimit(1);
}

/// Runs `fn` on its own thread and returns what `fn` threw. Allocations there fail with `MEMORY_LIMIT_EXCEEDED` once
/// armed: from the start when `armed_from_start`, otherwise from the `fn`'s own `armFailingAllocations` call. Until
/// then the thread has no limit, because `Allocator` enforces one at any size. `control_code` gets what a
/// `kFailFromBytes` allocation threw on that thread right after `fn`, so 0 means the limit never reached that size.
inline std::exception_ptr runWithFailingAllocations(int & control_code, const std::function<void()> & fn, bool armed_from_start = true)
{
    const UInt64 saved_threshold = CurrentMemoryTracker::getMinAllocationSizeBytesToThrow();
    SCOPE_EXIT({ CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(saved_threshold); });
    std::exception_ptr error;
    std::thread limited([&]
    {
        MemoryTracker limit_tracker(&total_memory_tracker, VariableContext::Process, /*log_peak_memory_usage_in_destructor_=*/false);
        DB::ThreadStatus thread_status;
        thread_status.memory_tracker.setParent(&limit_tracker);
        thread_status.untracked_memory_limit = 0;
        limited_thread_tracker = &limit_tracker;
        SCOPE_EXIT({ limited_thread_tracker = nullptr; });
        if (armed_from_start)
            armFailingAllocations();
        try
        {
            fn();
        }
        catch (...)
        {
            error = std::current_exception();
        }
        try
        {
            failing_allocation_sink.resize(kFailFromBytes);
        }
        catch (const DB::Exception & e)
        {
            control_code = e.code();
        }
        failing_allocation_sink.clear();
        failing_allocation_sink.shrink_to_fit();
    });
    limited.join();
    return error;
}

}
