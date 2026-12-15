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

"""ATLAS-specific auditor profile."""

from __future__ import annotations

import logging
import os
from datetime import timedelta

from rucio.common.dumper import temp_file
from rucio.daemons.auditorqt.consistencycheck import ALGORITHM_MAP
from rucio.daemons.auditorqt.output import bz2_compress_file, remove_cached_dumps
from rucio.daemons.auditorqt.parse_rucio_dumps import parse_rucio_dump
from rucio.daemons.auditorqt.profiles.atlas.config import get_algorithm, get_auditor_cache_directory, get_auditor_results_directory
from rucio.daemons.auditorqt.profiles.atlas.fetch_rse_dump import fetch_rse_dump
from rucio.daemons.auditorqt.profiles.atlas.fetch_rucio_dump import fetch_rucio_dump
from rucio.daemons.auditorqt.profiles.atlas.output import declare_dark_and_missing_replicas
from rucio.daemons.auditorqt.profiles.atlas.parse_rse_dumps import parse_rse_dump


def atlas_auditor(
        rse: str,
        keep_dumps: bool,
        no_declaration: bool,
        compress_results: bool
) -> str | None:

    """
    'rse'- the RSE name

    'keep_dumps'-  keep RSE and Rucio dumps on cache or not

    'no_declaration' - do not perform action on consistency check output

    'compress_results' - compress a file with results of the consistency check

    Return value: path to results
    """

    logger = logging.getLogger('atlas_auditor')

    # How many days older/newer than the RSE dump must the Rucio replica dumps be
    days = timedelta(3)

    # dierectory where the dumps are cached
    cache_dir = get_auditor_cache_directory()

    # the directory where the results of the consistency check will be saved
    results_dir = get_auditor_results_directory()

    # fetching begin
    rse_dump_path_cache, date_rse = fetch_rse_dump(rse, cache_dir)
    rucio_dump_before_path_cache = fetch_rucio_dump(rse, date_rse - days, cache_dir)
    rucio_dump_after_path_cache = fetch_rucio_dump(rse, date_rse + days, cache_dir)
    # fetching end

    cached_dumps = [rucio_dump_before_path_cache, rse_dump_path_cache, rucio_dump_after_path_cache]

    result_file_name = f"result.{rse}_{date_rse:%Y%m%d}"
    results_path = f"{results_dir}/{result_file_name}"

    if os.path.exists(f"{results_path}") or os.path.exists(f"{results_path}.bz2"):
        logger.warning(f"Consistency check for {rse}, dump dated {date_rse:%d-%m-%Y}, already done. Skipping consistency check.")
        return results_path

    # get algorithm from config in atlas profile
    algorithm = get_algorithm()

    if algorithm not in ALGORITHM_MAP:
        raise ValueError(f"Unknown consistency check algorithm: {algorithm}")

    algorithm_config = ALGORITHM_MAP[algorithm]
    consistency_check = algorithm_config["algorithm"]

    if algorithm_config["output_format"] == "dark_and_missing_lists":
        missing_files, dark_files = consistency_check(
            rucio_dump_before_path_cache,
            rse_dump_path_cache,
            rucio_dump_after_path_cache,
            rse,
            parse_rucio_dump,
            parse_rse_dump
        )

        with open(results_path, 'w') as file_results:
            for k in range(len(dark_files)):
                file_results.write('DARK' + (dark_files[k]).replace("/", ",", 1) + '\n')

            for k in range(len(missing_files)):
                file_results.write('MISSING' + (missing_files[k]).replace("/", ",", 1) + '\n')

    else:
        results = consistency_check(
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

    if no_declaration:
        logger.warning("No action on output performed")
    else:
        declare_dark_and_missing_replicas(rse, results_path)

    if compress_results:
        results_path = bz2_compress_file(results_path)
        logger.debug(f"Compressed {results_path}")

    return results_path
