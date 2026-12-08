#!/usr/bin/env python3
"""How far every Spark streaming query is behind Kafka, on K8s (run where kubectl works).

For each checkpoint in s3://gdelt-checkpoints (<app>/.../{offsets,commits}/N) take the offsets of the
newest *committed* batch and compare them with the Kafka end offsets of the same topics.
Spark reads with "all available" (no maxOffsetsPerTrigger), so the progress metric
max_offsets_behind_latest is always 0 and cannot tell whether a backlog is left.

Prints one line per query and exits 0 only when every query has committed the topic end.
"""
import json
import re
import subprocess
import sys
from collections import defaultdict

NS = "gdelt"
MC = "/opt/bitnami/minio-client/bin/mc"
TOPICS = ("gdelt.events", "gdelt.mentions", "gdelt.gkg")


def kubectl_exec(pod, script):
    return subprocess.run(["kubectl", "-n", NS, "exec", pod, "--", "sh", "-c", script],
                          check=True, capture_output=True, text=True).stdout


def mc(cmd):
    setup = MC + ' alias set m http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && '
    return kubectl_exec("minio-0", setup + MC + " " + cmd)


def kafka_end_offsets():
    out = kubectl_exec("kafka-0", "/opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server "
                       "kafka-0.kafka-headless.gdelt.svc.cluster.local:9092 --time -1 --topic '"
                       + "|".join(TOPICS) + "'")
    end = defaultdict(int)
    for line in out.split():
        topic, _part, off = line.rsplit(":", 2)
        end[topic] += int(off)
    return end


def main():
    latest = {}
    for line in mc("ls -r m/gdelt-checkpoints").splitlines():
        m = re.search(r"(\S+)/commits/(\d+)$", line)
        if m:
            latest[m.group(1)] = max(latest.get(m.group(1), -1), int(m.group(2)))
    if not latest:
        print("no committed batches yet")
        return 1
    end = kafka_end_offsets()
    behind_total = 0
    for ck, batch in sorted(latest.items()):
        # offsets/N: "v1", batch metadata, then one JSON line per source
        lines = mc("cat m/gdelt-checkpoints/%s/offsets/%d" % (ck, batch)).splitlines()[2:]
        behind = sum(end[t] - sum(parts.values())
                     for line in lines for t, parts in json.loads(line).items())
        behind_total += behind
        print("%-32s batch %-6d behind %d" % (ck, batch, behind))
    print("total behind %d" % behind_total)
    return 0 if behind_total == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
