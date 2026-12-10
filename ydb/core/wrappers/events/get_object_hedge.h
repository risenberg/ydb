#pragma once

#include "abstract.h"

#include <chrono>
#include <condition_variable>
#include <functional>
#include <mutex>
#include <thread>
#include <vector>

namespace NKikimr::NWrappers::NExternalStorage {

class TGetObjectHedgeControl: public IRequestContext {
public:
    static constexpr size_t TailPercent = 5;

private:
    using TClock = std::chrono::steady_clock;
    static constexpr size_t Percent = 100;

    struct TPendingRequest {
        TClock::time_point StartedAt;
        std::function<void()> StartHedge;
    };

    std::mutex Mutex;
    std::condition_variable Wakeup;
    std::thread Worker;
    std::vector<TPendingRequest> Pending;
    std::vector<TClock::duration> CompletedDurations;
    TClock::duration Threshold = TClock::duration::zero();
    size_t Remaining = 0;
    size_t TailSize = 0;
    bool PortionsCountSet = false;
    bool Active = false;
    bool Stopped = false;

    void Run();
    void ActivateIfReady();

public:
    ~TGetObjectHedgeControl() override;

    void SetPortionsCount(size_t count);
    void OnPortionReady();
    void RegisterGetObjectHedge(TClock::time_point startedAt, std::function<void()> start);
    void RecordGetObjectDuration(TClock::duration duration);
};

}   // namespace NKikimr::NWrappers::NExternalStorage
