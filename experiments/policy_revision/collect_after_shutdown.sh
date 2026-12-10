#!/bin/sh
set -eu
cd "$(dirname "$0")/../.."
collect() {
    if [ -x /tmp/thesis-campaign-venv/bin/python ]; then
        /tmp/thesis-campaign-venv/bin/python "$@"
    else
        # /tmp may be cleared on reboot. Recreate only the local analysis tools.
        uv run --no-project --python 3.13 --with 'pyyaml>=6,<7' \
            --with 'numpy>=2,<3' --with 'matplotlib>=3.10,<4' --with 'scipy>=1.16,<2' \
            python "$@"
    fi
}
collect experiments/policy_revision/reconnect_forecast.py \
    results/containernet/forecast-repeated/forecast-repeated-20261025
collect experiments/policy_revision/reconnect_oracle_setup.py \
    results/containernet/oracle-setup/oracle-setup-20261025
