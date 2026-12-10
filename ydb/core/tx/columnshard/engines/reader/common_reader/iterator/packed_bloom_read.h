#pragma once

#include <util/generic/string.h>
#include <util/system/mutex.h>

#include <functional>
#include <optional>
#include <vector>

namespace NKikimr::NOlap::NReader::NCommon {

class TPackedBloomReadState {
private:
    mutable TMutex Mutex;
    std::optional<std::vector<TString>> Data;
    std::vector<std::function<void()>> Waiters;
    bool Reading = false;
    bool Failed = false;

public:
    bool TryStartRead();
    bool IsFinished() const;
    bool HasFailed() const;
    TString GetFilter(const ui32 slot) const;
    void Subscribe(std::function<void()> waiter);
    void Publish(TString data);
    void Fail();
};

}   // namespace NKikimr::NOlap::NReader::NCommon
