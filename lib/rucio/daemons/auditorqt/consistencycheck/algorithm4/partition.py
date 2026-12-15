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

"""partition dumps for algorithm 4 in consistency check"""

from zlib import adler32


def get_partition_number(dump_path: str, nparts: int) -> int:
    """
    Return partition number for a given path using Adler-32 checksum.
    """

    # if there is only one partition - all paths belong to partition 0
    if nparts <= 1:
        return 0

    # convert the dump path to bytes using utf-8 encoding (adler32 operates on bytes)
    checksum = adler32(dump_path.encode('utf-8'))

    # calculate the partition number
    partition_number = checksum % nparts

    return partition_number
