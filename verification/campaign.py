import argparse
import tempfile
from pathlib import Path
from platform_run import broker, fetch_kafka
from edgestream.takeover import trial

if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--kafka-home', type=Path)
    parser.add_argument('--out', type=Path, required=True)
    parser.add_argument('--large', action='store_true')
    parser.add_argument("--repeat", type=int, default=1)
    args = parser.parse_args()
    if args.repeat < 1:
        parser.error("Positive repeat count required")
    args.out.mkdir(parents=True)
    with tempfile.TemporaryDirectory() as temp:
        work = Path(temp).resolve()
        kafka = args.kafka_home.resolve() if args.kafka_home else fetch_kafka(work)
        with broker(kafka, work/'cluster', args.out) as (address, _):
            if args.large:
                for policy in ("adaptive", "checkpoint"):
                    trial(address, args.out / f"million-{policy}", policy, 333333, 1000000)
            for i in range(args.repeat):
                for j, cutoff in enumerate((101, 166, 257)):
                    order = ["adaptive", "checkpoint"]
                    if (i+j) % 2:
                        order.reverse()
                    if not i:
                        order.extend(["batch", "sync"])
                    for policy in order:
                        trial(address, args.out / f"{i}-{cutoff}-{policy}", policy, cutoff, 4096)
