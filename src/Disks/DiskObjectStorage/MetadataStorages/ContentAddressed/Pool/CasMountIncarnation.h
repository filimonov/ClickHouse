#pragma once

#include <Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Formats/CasServerRootFormats.h>
#include <cstdint>
#include <memory>
#include <utility>

namespace DB::Cas
{

/// Two pool opens can have identical counters. Keeping the tag alive prevents its address from being reused.
struct MountDomain final
{
    const bool writable;
};

/// Only `Pool` mints an origin after validating the sampled generation. Equality includes the per-open domain tag.
/// Deleted copy assignment prevents rebinding a holder to another incarnation, including this open's successor after a remount.
class MountIncarnation final
{
public:
    MountIncarnation(const MountIncarnation &) noexcept = default;
    MountIncarnation & operator=(const MountIncarnation &) = delete;

    uint64_t generation() const noexcept { return fence_generation; }
    uint64_t writerEpoch() const noexcept { return live.writer_epoch; }
    LiveEpochPair epochs() const noexcept { return live; }
    bool operator==(const MountIncarnation &) const noexcept = default;
    bool belongsTo(const MountDomain & candidate) const noexcept { return domain.get() == &candidate; }

private:
    friend class Pool;

    MountIncarnation(std::shared_ptr<const MountDomain> domain_, uint64_t generation_, LiveEpochPair epochs_) noexcept
        : domain(std::move(domain_))
        , fence_generation(generation_)
        , live(epochs_)
    {
    }

    std::shared_ptr<const MountDomain> domain;
    uint64_t fence_generation;
    LiveEpochPair live;
};

}
