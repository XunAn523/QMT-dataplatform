"""Create an offline runtime config bound to a present, explicit business profile."""
import argparse
from verify import load, dump, digest


def make(profile, output, epoch=1, shards=4, capacity=1024, pool=8192):
    value = load(profile)
    if value.get('schema') != 'qmt.reference-profile.v1' or value.get('live_authorized') is not False:
        raise ValueError('P1 requires an explicit offline reference profile')
    for name, number, maximum in [('epoch', epoch, 2**64-1), ('shards', shards, 256),
                                  ('capacity', capacity, 65536), ('pool', pool, 65536)]:
        if type(number) is not int or not 1 <= number <= maximum:
            raise ValueError('invalid '+name)
    if shards*(capacity+2) > 262144:
        raise ValueError('combined channel budget exceeded')
    config = dict(schema='qmt.runtime.v1', mode='standalone', profile_hash=digest(profile),
                  source_epoch=epoch, shards=shards, queue_capacity=capacity, pool_slots=pool, allow_live=False)
    dump(output, config)
    return config


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--profile', required=True)
    parser.add_argument('--output', required=True)
    args = parser.parse_args()
    make(args.profile, args.output)
