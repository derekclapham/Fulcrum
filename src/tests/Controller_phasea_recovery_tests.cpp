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

#include "Tests.h"
#include "Controller.h"

#include <algorithm>
#include <numeric>
#include <random>
#include <vector>

TEST_SUITE(phasea_recovery_checkpoint)

TEST_CASE(contiguous_range_from_zero) {
    std::vector<unsigned> heights(32);
    std::iota(heights.begin(), heights.end(), 0u);
    const auto s = Controller::computePhaseARecoveryCheckpoint(heights, 0u);
    TEST_CHECK(s.checkpoint.has_value());
    TEST_CHECK_EQUAL(*s.checkpoint, 31u);
    TEST_CHECK(!s.firstGapHeight.has_value());
    TEST_CHECK(s.maxRecoveredHeight.has_value());
    TEST_CHECK_EQUAL(*s.maxRecoveredHeight, 31u);
    TEST_CHECK_EQUAL(s.inputHeights, 32u);
    TEST_CHECK_EQUAL(s.uniqueHeights, 32u);
    TEST_CHECK_EQUAL(s.duplicateHeights, 0u);
};

TEST_CASE(duplicates_do_not_advance_checkpoint) {
    std::vector<unsigned> heights{0, 1, 2, 2, 2, 3, 3, 4, 6, 7, 7};
    const auto s = Controller::computePhaseARecoveryCheckpoint(heights, 0u);
    TEST_CHECK(s.checkpoint.has_value());
    TEST_CHECK_EQUAL(*s.checkpoint, 4u);
    TEST_CHECK(s.firstGapHeight.has_value());
    TEST_CHECK_EQUAL(*s.firstGapHeight, 5u);
    TEST_CHECK_EQUAL(s.inputHeights, 11u);
    TEST_CHECK_EQUAL(s.uniqueHeights, 7u);
    TEST_CHECK_EQUAL(s.duplicateHeights, 4u);
};

TEST_CASE(base_floor_applies_to_checkpoint) {
    std::vector<unsigned> heights;
    for (unsigned h = 0; h <= 24; ++h)
        if (h != 18u)
            heights.push_back(h);
    const auto s = Controller::computePhaseARecoveryCheckpoint(heights, 10u);
    TEST_CHECK(s.checkpoint.has_value());
    TEST_CHECK_EQUAL(*s.checkpoint, 17u);
    TEST_CHECK(s.firstGapHeight.has_value());
    TEST_CHECK_EQUAL(*s.firstGapHeight, 18u);
    TEST_CHECK(s.maxRecoveredHeight.has_value());
    TEST_CHECK_EQUAL(*s.maxRecoveredHeight, 24u);
};

TEST_CASE(no_contiguous_height_at_base_floor) {
    std::vector<unsigned> heights{0, 1, 2, 3, 5, 6, 7};
    const auto s = Controller::computePhaseARecoveryCheckpoint(heights, 4u);
    TEST_CHECK(!s.checkpoint.has_value());
    TEST_CHECK(s.firstGapHeight.has_value());
    TEST_CHECK_EQUAL(*s.firstGapHeight, 4u);
    TEST_CHECK(s.maxRecoveredHeight.has_value());
    TEST_CHECK_EQUAL(*s.maxRecoveredHeight, 7u);
};

TEST_CASE(deterministic_under_permutations) {
    std::vector<unsigned> heights;
    heights.reserve(400);
    for (unsigned h = 1000; h < 1300; ++h) {
        if (h == 1123 || h == 1188)
            continue; // deliberate gaps
        heights.push_back(h);
        if (!(h % 7))
            heights.push_back(h); // duplicates
    }

    const auto expected = Controller::computePhaseARecoveryCheckpoint(heights, 1000u);
    std::mt19937_64 prng(0xB17C0DEULL);
    for (int i = 0; i < 128; ++i) {
        auto shuffled = heights;
        std::shuffle(shuffled.begin(), shuffled.end(), prng);
        const auto got = Controller::computePhaseARecoveryCheckpoint(std::move(shuffled), 1000u);
        TEST_CHECK_EQUAL(got.checkpoint, expected.checkpoint);
        TEST_CHECK_EQUAL(got.firstGapHeight, expected.firstGapHeight);
        TEST_CHECK_EQUAL(got.maxRecoveredHeight, expected.maxRecoveredHeight);
        TEST_CHECK_EQUAL(got.uniqueHeights, expected.uniqueHeights);
        TEST_CHECK_EQUAL(got.duplicateHeights, expected.duplicateHeights);
    }
};

TEST_SUITE_END()
