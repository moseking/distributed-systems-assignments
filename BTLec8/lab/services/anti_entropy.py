"""Compare metadata before moving payloads. Equal-version differences are errors."""
from models.kv_record import VersionConflict


def differences(local, remote):
    push, pull = [], []
    for key in sorted(set(local) | set(remote)):
        a, b = local.get(key), remote.get(key)
        if a and b and a['version_number'] == b['version_number']:
            if a['fingerprint'] != b['fingerprint']:
                raise VersionConflict(f'Digest conflict for {key} v{a["version_number"]}')
        elif a and (not b or a['version_number'] > b['version_number']):
            push.append(key)
        elif b:
            pull.append(key)
    return push, pull
