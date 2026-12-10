#include "abstract.h"
#include "get_object_hedge.h"

#include <algorithm>

namespace NKikimr::NWrappers::NExternalStorage {

void TGetObjectHedgeControl::Run() {
    std::unique_lock guard(Mutex);
    while (!Stopped) {
        if (Pending.empty()) {
            Wakeup.wait(guard);
            continue;
        }
        const auto next = std::min_element(Pending.begin(), Pending.end(), [](const auto& a, const auto& b) {
            return a.StartedAt < b.StartedAt;
        })->StartedAt + Threshold;
        if (Wakeup.wait_until(guard, next) != std::cv_status::timeout) {
            continue;
        }
        std::vector<std::function<void()>> ready;
        std::vector<TPendingRequest> waiting;
        const auto now = TClock::now();
        for (auto& request : Pending) {
            if (request.StartedAt + Threshold <= now) {
                ready.emplace_back(std::move(request.StartHedge));
            } else {
                waiting.emplace_back(std::move(request));
            }
        }
        Pending.swap(waiting);
        guard.unlock();
        for (auto& start : ready) {
            start();
        }
        guard.lock();
    }
}

void TGetObjectHedgeControl::ActivateIfReady() {
    if (Active || !PortionsCountSet || Remaining > TailSize || CompletedDurations.empty()) {
        return;
    }
    const size_t percentile = (CompletedDurations.size() * (Percent - TailPercent) + Percent - 1) / Percent - 1;
    std::nth_element(CompletedDurations.begin(), CompletedDurations.begin() + percentile, CompletedDurations.end());
    Threshold = CompletedDurations[percentile];
    CompletedDurations.clear();
    Active = true;
    Worker = std::thread([this] {
        Run();
    });
}

TGetObjectHedgeControl::~TGetObjectHedgeControl() {
    {
        std::lock_guard guard(Mutex);
        Stopped = true;
    }
    Wakeup.notify_one();
    if (Worker.joinable()) {
        Worker.join();
    }
}

void TGetObjectHedgeControl::SetPortionsCount(const size_t count) {
    std::lock_guard guard(Mutex);
    Remaining = count;
    TailSize = count * TailPercent / Percent;
    PortionsCountSet = true;
    ActivateIfReady();
}

void TGetObjectHedgeControl::OnPortionReady() {
    std::lock_guard guard(Mutex);
    if (Remaining) {
        --Remaining;
        ActivateIfReady();
    }
}

void TGetObjectHedgeControl::RegisterGetObjectHedge(TClock::time_point startedAt, std::function<void()> start) {
    bool active;
    {
        std::lock_guard guard(Mutex);
        Pending.emplace_back(TPendingRequest{ startedAt, std::move(start) });
        active = Active;
    }
    if (active) {
        Wakeup.notify_one();
    }
}

void TGetObjectHedgeControl::RecordGetObjectDuration(TClock::duration duration) {
    std::lock_guard guard(Mutex);
    if (!Active) {
        CompletedDurations.emplace_back(duration);
        ActivateIfReady();
    }
}

}   // namespace NKikimr::NWrappers::NExternalStorage
