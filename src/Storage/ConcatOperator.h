//
// Fulcrum - A fast & nimble SPV Server for Bitcoin Cash
// Copyright (C) 2019-2026 Calin A. Culianu <calin.culianu@gmail.com>
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program (see LICENSE.txt).  If not, see
// <https://www.gnu.org/licenses/>.
//
#pragma once

#include <rocksdb/merge_operator.h>
#include <rocksdb/slice.h>

#include <atomic>
#include <string>

namespace StorageDetail {

/// Merge operator used for scripthash history concatenation.
/// Implements PartialMergeMulti so RocksDB can collapse operand chains during compaction,
/// avoiding O(n²) copy work for long history keys during initial sync.
struct ConcatOperator : rocksdb::MergeOperator
{
    ~ConcatOperator() override;

    mutable std::atomic_size_t merges = 0u;

    bool FullMergeV2(const MergeOperationInput& merge_in,
                     MergeOperationOutput* merge_out) const override;

    bool PartialMergeMulti(const rocksdb::Slice& key,
                           const std::deque<rocksdb::Slice>& operand_list,
                           std::string* new_value,
                           rocksdb::Logger* logger) const override;

    bool AllowSingleOperand() const override { return true; }

    /* NOTE: This must be the same for the same db each time it is opened! */
    const char* Name() const override { return "ConcatOperator"; }
};

} // namespace StorageDetail
