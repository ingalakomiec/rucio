# Copyright European Organization for Nuclear Research (CERN) since 2012
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Auditor algorithm definitions."""

from .consistency_check import consistency_check_fast, consistency_check_faster, consistency_check_slow_reliable, consistency_check_with_partitioning

ALGORITHM_MAP = {
    "fast": {
        "algorithm": consistency_check_fast,
        "output_format": "dark_and_missing_lists",
    },
    "faster": {
        "algorithm": consistency_check_faster,
        "output_format": "dark_and_missing_lists",
    },
    "reliable": {
        "algorithm": consistency_check_slow_reliable,
        "output_format": "status_path_pairs",
    },
    "with_partitioning": {
        "algorithm": consistency_check_with_partitioning,
        "output_format": "dark_and_missing_lists"
    },
}
