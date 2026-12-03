import os
import subprocess

import pytest


@pytest.mark.docker
@pytest.mark.skipif(os.getenv("STRATUM_RUN_DOCKER_TESTS") != "1", reason="requires the core and Kafka services")
def test_kafka_to_iceberg_restart_and_replay():
    subprocess.run(
        [
            "docker", "compose", "--profile", "core", "--profile", "streaming",
            "run", "--rm", "--no-deps", "-T", "streaming", "/bin/bash", "-ec",
            'exec /opt/spark/bin/spark-submit --conf "spark.driver.host=$(hostname -i)" '
            "--conf spark.driver.bindAddress=0.0.0.0 --conf spark.cores.max=1 "
            "/opt/stratum/tests/integration/streaming_recovery_scenario.py",
        ],
        check=True,
        timeout=600,
    )
