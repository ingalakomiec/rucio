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

"""Generic auditor profiles."""

from __future__ import annotations

import logging
import os
from datetime import timedelta

from rucio.common.dumper import temp_file
from rucio.daemons.auditorqt.consistencycheck.consistency_check import consistency_check_slow_reliable
from rucio.daemons.auditorqt.output import bz2_compress_file, remove_cached_dumps
from rucio.daemons.auditorqt.parse_rucio_dumps import parse_rucio_dump
from rucio.daemons.auditorqt.profiles.generic.config import get_auditor_cache_directory, get_auditor_results_directory
from rucio.daemons.auditorqt.profiles.generic.fetch_rse_dump import fetch_rse_dump
from rucio.daemons.auditorqt.profiles.generic.fetch_rucio_dump import fetch_rucio_dump
from rucio.daemons.auditorqt.profiles.generic.parse_rse_dumps import parse_rse_dump


def generic_auditor(
        rse: str,
        keep_dumps: bool,
        no_declaration: bool,
        compress_results: bool
) -> str | None:

    """
    `rse` - the RSE name

    'keep_dumps' - keep RSE and Rucio dumps on cache or not

    'no_declaration' - do not perform action on consistency check output

    'compress_results' - compress a file with results of the consistency check

    Return value: path to results
    """

    logger = logging.getLogger('generic_auditor')

    # how many days older/newer than the RSE dump must the Rucio replica dump be
    days = timedelta(3)

    # dierectory where the dumps are cached
    cache_dir = get_auditor_cache_directory()

    # the directory where the results of the consistency check will be saved
    results_dir = get_auditor_results_directory()

    # fetching begin
    # paths to rse and rucio test dumps
    rse_dump_path = '/opt/rucio/lib/rucio/daemons/auditorqt/tmp/test_dumps/dump_20260722.gz'
    rucio_dump_before_path = '/opt/rucio/lib/rucio/daemons/auditorqt/tmp/test_dumps/rucio_dump_before/rucio_before.DESY-ZN_DATADISK_2026-07-19'
    rucio_dump_after_path = '/opt/rucio/lib/rucio/daemons/auditorqt/tmp/test_dumps/rucio_dump_after/rucio_after.DESY-ZN_DATADISK_2026-07-25'

    #   paths to rse and rucio dumps
    #    rse_dump_path = '/opt/rucio/lib/rucio/daemons/auditorqt/tmp/real_dumps/dump_20250127.bz2'
    #    rucio_dump_before_path = '/opt/rucio/lib/rucio/daemons/auditorqt/tmp/real_dumps/rucio_dump_before/rucio_before.DESY-ZN_DATADISK_2025-01-24.bz2'
    #    rucio_dump_after_path = '/opt/rucio/lib/rucio/daemons/auditorqt/tmp/real_dumps/rucio_dump_after/rucio_after.DESY-ZN_DATADISK_2025-01-30.bz2'

    # big dumps
    #    rse_dump_path = '/opt/rucio/lib/rucio/daemons/auditorqt/tmp/real_dumps/big_dumps/BNL-OSG2_DATADISK.dump_20250805'
    #    rucio_dump_before_path = '/opt/rucio/lib/rucio/daemons/auditorqt/tmp/real_dumps/big_dumps/BNL-OSG2_DATADISK_2025-08-02.bz2'
    #    rucio_dump_after_path = '/opt/rucio/lib/rucio/daemons/auditorqt/tmp/real_dumps/big_dumps/BNL-OSG2_DATADISK_2025-08-08.bz2'

    rse_dump_path_cache, date_rse = fetch_rse_dump(rse_dump_path, rse, cache_dir)
    rucio_dump_before_path_cache = fetch_rucio_dump(rucio_dump_before_path, rse, date_rse - days, cache_dir)
    rucio_dump_after_path_cache = fetch_rucio_dump(rucio_dump_after_path, rse, date_rse + days, cache_dir)
    # fetching end
    cached_dumps = [rucio_dump_before_path_cache, rse_dump_path_cache, rucio_dump_after_path_cache]

    result_file_name = f"result.{rse}_{date_rse:%Y%m%d}"
    results_path = f"{results_dir}/{result_file_name}"

    if os.path.exists(f"{results_path}") or os.path.exists(f"{results_path}.bz2"):
        logger.warning(f"Consistency check for {rse}, dump dated {date_rse:%d-%m-%Y}, already done. Skipping consistency check.")
        return results_path

    results = consistency_check_slow_reliable(
        rucio_dump_before_path_cache,
        rse_dump_path_cache,
        rucio_dump_after_path_cache,
        rse,
        cache_dir,
        rucio_dump_parser=parse_rucio_dump,
        rse_dump_parser=parse_rse_dump
    )

    with temp_file(results_dir, final_name=result_file_name) as (output, _):
        for status, path in results:
            output.write(status + (path).replace("/", ",", 1) + '\n')

    if not keep_dumps:
        remove_cached_dumps(cached_dumps)

    if compress_results:
        results_path = bz2_compress_file(results_path)
        logger.debug(f"Compressed {results_path}")

    return results_path
