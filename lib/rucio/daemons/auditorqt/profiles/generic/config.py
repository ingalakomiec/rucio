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

# config for auditorqt

import os
from configparser import NoSectionError

from rucio.common.config import config_get, config_has_section

# small test dumps
RSE_DUMP_PATH = '/opt/rucio/lib/rucio/daemons/auditorqt/tmp/test_dumps/dump_20260722.gz'
RUCIO_DUMP_BEFORE_PATH = '/opt/rucio/lib/rucio/daemons/auditorqt/tmp/test_dumps/rucio_dump_before/rucio_before.DESY-ZN_DATADISK_2026-07-19'
RUCIO_DUMP_AFTER_PATH = '/opt/rucio/lib/rucio/daemons/auditorqt/tmp/test_dumps/rucio_dump_after/rucio_after.DESY-ZN_DATADISK_2026-07-25'

#  real dumps
# RSE_DUMP_PATH = '/opt/rucio/lib/rucio/daemons/auditorqt/tmp/real_dumps/dump_20250127.bz2'
# RUCIO_DUMP_BEFORE_PATH = '/opt/rucio/lib/rucio/daemons/auditorqt/tmp/real_dumps/rucio_dump_before/rucio_before.DESY-ZN_DATADISK_2025-01-24.bz2'
# RUCIO_DUMP_AFTER_PATH = '/opt/rucio/lib/rucio/daemons/auditorqt/tmp/real_dumps/rucio_dump_after/rucio_after.DESY-ZN_DATADISK_2025-01-30.bz2'

# big real dumps
# RSE_DUMP_PATH = '/opt/rucio/lib/rucio/daemons/auditorqt/tmp/real_dumps/big_dumps/BNL-OSG2_DATADISK.dump_20250805'
# RUCIO_DUMP_BEFORE_PATH = '/opt/rucio/lib/rucio/daemons/auditorqt/tmp/real_dumps/big_dumps/BNL-OSG2_DATADISK_2025-08-02.bz2'
# RUCIO_DUMP_AFTER_PATH = '/opt/rucio/lib/rucio/daemons/auditorqt/tmp/real_dumps/big_dumps/BNL-OSG2_DATADISK_2025-08-08.bz2'


def get_auditor_cache_directory() -> str:
    if not config_has_section('auditor'):
        raise NoSectionError("Auditor section required in config tu run te auditor daemon.")

    cache_dir = config_get('auditor', 'cache')

    os.makedirs(cache_dir, exist_ok=True)

    return cache_dir


def get_auditor_results_directory() -> str:
    if not config_has_section('auditor'):
        raise NoSectionError("Auditor section required in config tu run te auditor daemon.")

    results_dir = config_get('auditor', 'results')

    os.makedirs(results_dir, exist_ok=True)

    return results_dir


def get_rse_dump_path() -> str:
    return RSE_DUMP_PATH


def get_rucio_dump_before_path() -> str:
    return RUCIO_DUMP_BEFORE_PATH


def get_rucio_dump_after_path() -> str:
    return RUCIO_DUMP_AFTER_PATH
