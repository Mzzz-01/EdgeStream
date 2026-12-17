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
    args = parser.parse_args()
    args.out.mkdir(parents=True)
    with tempfile.TemporaryDirectory() as temp:
        work = Path(temp).resolve()
        kafka = args.kafka_home.resolve() if args.kafka_home else fetch_kafka(work)
        with broker(kafka, work/'cluster', args.out) as (address, _):
            if args.large:
                trial(address,args.out/'million','adaptive',333333,1000000)
            for cutoff,order in [(101,['batch','adaptive','sync']), (166,['adaptive','batch','sync']), (257,['sync','batch','adaptive'])]:
                for policy in order:
                    trial(address,args.out/f'{cutoff}-{policy}',policy,cutoff,4096)
