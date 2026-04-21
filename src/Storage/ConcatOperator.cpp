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
#include "ConcatOperator.h"

namespace StorageDetail {

ConcatOperator::~ConcatOperator() {} // weak vtable warning prevention

bool ConcatOperator::FullMergeV2(const MergeOperationInput& merge_in,
                                  MergeOperationOutput* merge_out) const
{
    ++merges;
    size_t total = merge_in.existing_value ? merge_in.existing_value->size() : 0;
    for (const auto& op : merge_in.operand_list) total += op.size();
    merge_out->new_value.clear();
    merge_out->new_value.reserve(total);
    if (merge_in.existing_value)
        merge_out->new_value.append(merge_in.existing_value->data(), merge_in.existing_value->size());
    for (const auto& op : merge_in.operand_list)
        merge_out->new_value.append(op.data(), op.size());
    return true;
}

bool ConcatOperator::PartialMergeMulti(const rocksdb::Slice& /*key*/,
                                        const std::deque<rocksdb::Slice>& operand_list,
                                        std::string* new_value,
                                        rocksdb::Logger* /*logger*/) const
{
    size_t total = 0;
    for (const auto& op : operand_list) total += op.size();
    new_value->clear();
    new_value->reserve(total);
    for (const auto& op : operand_list)
        new_value->append(op.data(), op.size());
    return true;
}


} // namespace StorageDetail
