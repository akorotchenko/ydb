#pragma once

#include <ydb/core/tablet_flat/cache/cache.h>

#include <ydb/library/actors/core/actorsystem.h>
#include <ydb/library/actors/core/executor_thread.h>

#include <util/generic/scope.h>

#include <memory>
#include <thread>

namespace NKikimr::NSharedCache {

class TCacheTestThreadContext {
public:
    explicit TCacheTestThreadContext(NActors::TActorSystem& system, ui32 index = 0)
        : Thread_(0, &system, nullptr, "cache-test")
        , Context_(Mailbox_, Thread_, GetCycleCountFast(), NActors::TActorId{})
        , Index_(index)
    {
        Y_ABORT_UNLESS(!NActors::TlsActivationContext && !HasCacheThreadIndex());
        NActors::TlsActivationContext = &Context_;
        TlsCacheThreadIndex = Index_;
    }

    ~TCacheTestThreadContext() {
        Y_DEBUG_ABORT_UNLESS(NActors::TlsActivationContext == &Context_);
        Y_DEBUG_ABORT_UNLESS(TlsCacheThreadIndex == Index_);
        NActors::TlsActivationContext = nullptr;
        TlsCacheThreadIndex = InvalidCacheThreadIndex;
    }

private:
    NActors::TMailbox Mailbox_;
    NActors::TExecutorThread Thread_;
    NActors::TActorContext Context_;
    ui32 Index_;
};

class TCacheThreadTestAccess {
    class TApplicationThreadSubSystem final : public NActors::ISubSystem {
    public:
        NActors::TSubSystemDependencies GetDependencies() const override {
            return NActors::DependsOn<TCacheThreadSubSystem>();
        }

        void OnAfterStart(NActors::TActorSystem& system) override {
            Context_ = MakeHolder<TCacheTestThreadContext>(system);
        }

        void OnBeforeStop(NActors::TActorSystem&) override {
            Context_.Reset();
        }

    private:
        THolder<TCacheTestThreadContext> Context_;
    };

    class TSimulatedThreadIndex {
    public:
        TSimulatedThreadIndex() {
            Y_ABORT_UNLESS(!HasCacheThreadIndex());
            TlsCacheThreadIndex = 0;
        }

        ~TSimulatedThreadIndex() {
            Y_ABORT_UNLESS(Thread_ == std::this_thread::get_id());
            Y_DEBUG_ABORT_UNLESS(TlsCacheThreadIndex == 0);
            TlsCacheThreadIndex = InvalidCacheThreadIndex;
        }

    private:
        const std::thread::id Thread_ = std::this_thread::get_id();
    };

public:
    static auto MakeSpace(
        const TCacheCapacityConfig& current,
        const TCacheCapacityConfig& reserved,
        ui32 count)
    {
        auto threads = MakeHolder<TCacheThreadSubSystem>(Max<ui32>(count, 1));
        auto space = TCacheSpace::Create(current, reserved, *threads);
        return std::pair(std::move(threads), std::move(space));
    }

    static TSpaceHazard& Hazard(const TCacheSpace& space, ui32 index = 0) {
        Y_ABORT_UNLESS(index < space.HazardCount_);
        return space.Hazards_[index];
    }

    template <class TTraits>
    static TSpaceHazard& Hazard(const TCacheImpl<TTraits>& cache, ui32 index = 0) {
        return Hazard(*cache.Space_, index);
    }

    template <class TTraits>
    static TSpaceHazard& CurrentHazard(const TCacheImpl<TTraits>& cache) {
        return Hazard(cache, TlsCacheThreadIndex);
    }

    static void SetTestCache(TCacheImpl<TTestTraits>& cache, ui32 index = 0) noexcept {
        Y_ABORT_UNLESS(index < cache.Space_->HazardCount_);
        TTestTraits::CurrentCache = &cache;
        TlsCacheThreadIndex = index;
    }

    static void ClearTestCache() noexcept {
        TlsCacheThreadIndex = InvalidCacheThreadIndex;
        TTestTraits::CurrentCache = nullptr;
    }

    template <class TRuntime>
    static void Setup(TRuntime& runtime);
};

// Inline implementations

template <class TRuntime>
inline void TCacheThreadTestAccess::Setup(TRuntime& runtime) {
    auto previous = std::move(runtime.SetupNodeSubSystems);
    const ui32 count = runtime.IsRealThreads() ? 1 : NActors::MaxWorkers;
    const bool simulatedNodes = !runtime.IsRealThreads() && runtime.GetNodeCount() > 1;
    const bool applicationThread = !runtime.IsRealThreads() && !simulatedNodes;
    runtime.SetupNodeSubSystems = [count, simulatedNodes, applicationThread,
                                   previous = std::move(previous),
                                   index = std::shared_ptr<TSimulatedThreadIndex>{}](
                                      ui32 node, NActors::TActorSystemSetup* setup) mutable
    {
        if (previous) {
            previous(node, setup);
        }
        if (!NActors::GetSubSystem<TCacheThreadSubSystem>(setup->SubSystems)) {
            if (simulatedNodes && !index) {
                index = std::make_shared<TSimulatedThreadIndex>();
            }
            setup->RegisterSubSystem(std::make_unique<TCacheThreadSubSystem>(count));
        }
        if (applicationThread
            && !NActors::GetSubSystem<TApplicationThreadSubSystem>(setup->SubSystems))
        {
            setup->RegisterSubSystem(std::make_unique<TApplicationThreadSubSystem>());
        }
    };
}

} // namespace NKikimr::NSharedCache
