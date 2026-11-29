#!/usr/bin/env python3
# -------------------------------------------------------------------------------------------------
#  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
#  https://nautechsystems.io
#
#  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
# -------------------------------------------------------------------------------------------------
"""
Compare the fat-LTO and ThinLTO wheels on one runner.
"""

import json
import os
import runpy
import statistics
from pathlib import Path


def _main() -> None:
    source = Path("wheel-source").resolve()
    scratch = Path(os.environ["RUNNER_TEMP"])
    worker = scratch / "benchmark-backtest-versions.py"
    code = (source / "scripts/benchmark-backtest-versions.py").read_text(encoding="utf-8")
    venue_argument = "    engine.add_venue(\n"
    if code.count(venue_argument) != 1:
        raise ValueError("Expected one benchmark venue configuration")

    # The pinned v2 wheel requires an explicit fee model
    code = code.replace(
        venue_argument,
        "    from nautilus_trader.execution import MakerTakerFeeModel\n\n"
        "    engine.add_venue(\n"
        "        fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),\n",
        1,
    )
    worker.write_text(code, encoding="utf-8")
    benchmark = runpy.run_path(str(worker))

    runtimes = {}
    identities = {}

    for profile in ("fat", "thin"):
        (wheel,) = Path("wheels", profile).glob("*.whl")
        runtime = benchmark["Runtime"](
            python=scratch / profile / "bin/python",
            artifact=wheel.resolve(),
            source_root=source,
            commit=os.environ["SOURCE_SHA"],
            version=os.environ["WHEEL_VERSION"],
            backend="pyo3",
        )
        runtimes[profile] = runtime
        identities[profile] = benchmark["invoke_json"](
            benchmark["identity_command"](worker, runtime),
        )

    fat = identities["fat"]
    thin = identities["thin"]
    benchmark["require_identity_match"](
        {key: fat[key] for key in ("python_version", "high_precision", "source_commit")},
        thin,
        "Matching build inputs",
    )

    if fat["extension_sha256"] == thin["extension_sha256"]:
        raise ValueError("Expected distinct fat-LTO and ThinLTO extensions")

    results = {}

    for name in ("quote_trade_replay_multi", "l2_deltas_queue_passive", "depth10_liquidity_market"):
        case = (benchmark["scenario_by_name"](name), "run_preloaded")
        fingerprint = None
        pairs = []

        for session in range(8):
            order = ("fat", "thin") if session % 2 == 0 else ("thin", "fat")
            pair = {}

            for profile in order:
                command = benchmark["worker_command"](
                    worker,
                    runtimes[profile],
                    identities[profile],
                    case,
                    5,
                )
                samples = benchmark["invoke_json"](command)["samples"]
                for sample in samples:
                    if fingerprint is None:
                        fingerprint = sample["fingerprint"]
                    benchmark["require_fingerprint_match"](
                        fingerprint,
                        sample["fingerprint"],
                        f"{name} {profile}",
                    )
                pair[profile] = [sample["elapsed_ns"] for sample in samples]
            pairs.append(pair)

        changes = [
            (statistics.median(pair["thin"]) / statistics.median(pair["fat"]) - 1) * 100
            for pair in pairs
        ]
        median = statistics.median(changes)
        print(  # noqa: T201
            f"{name}  {median:+.2f}% (paired range {min(changes):+.2f}% to {max(changes):+.2f}%)",
        )
        results[name] = {"fingerprint": fingerprint, "elapsed_ns": pairs, "change_pct": changes}

    wheel_sizes = {
        profile: runtime.artifact.stat().st_size for profile, runtime in runtimes.items()
    }
    report = {"identities": identities, "wheel_size_bytes": wheel_sizes, "results": results}
    Path("runtime-samples.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    _main()
