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

"""generic rse dump fetching"""

from __future__ import annotations

import hashlib
import logging
import os
import re
from datetime import datetime

from rucio.daemons.auditorqt.utils import copy_and_decode_local_file


def fetch_rse_dump(
    source_path: str,
    rse: str,
    cache_dir: str,
    ) -> tuple[str, datetime]:

    logger = logging.getLogger('auditor.fetch_rse_dump')

    # extract date from RSE dump filename
    filename_source = os.path.basename(source_path)
    date_match = re.search(r'dump_(\d{8})', filename_source)

    if date_match:
        date = datetime.strptime(date_match.group(1), "%Y%m%d")
    else:
        date = datetime.now()
        logger.warning(
            f"Cannot extract date from RSE dum filename: {filename_source}. "
            f"Using current date instead: {date:%Y-%m-%d}"
        )

    # hash added to get a distinct file name
    hash = hashlib.sha1(source_path.encode()).hexdigest()
    filename = f"ddmendpoint_{rse}_{date:%d-%m-%Y}_{hash}"
    filename = re.sub(r'\W', '-', filename)
    final_path = f"{cache_dir}/{filename}"

    copy_and_decode_local_file(source_path, final_path)

    logger.debug(f"RSE dump taken from: {source_path} and cached in: {final_path}")

    return (final_path, date)
