"""Cleanup receipts are collected via sockets from every fixed cluster member."""
from network.tcp_client import rpc, TransportError, RemoteError
from models.kv_record import KVRecord, newest, VersionConflict


def safe_cleanup(config, key, version):
    if type(version) is not int or version < 1:
        raise ValueError("Expected a positive deletion version")
    acknowledgers, failures, observed = [], {}, []
    for rid, endpoint in config.endpoints.items():
        try:
            result = rpc(endpoint, {'op':'read','key':key}, config.timeout)
            record = result['record']
            if record:
                observed.append(KVRecord.from_dict(record))
            if (result['replica_id'] == rid and record and record['key'] == key
                    and record['version_number'] == version and record['is_tombstone']):
                acknowledgers.append(rid)
        except (TransportError, RemoteError) as error:
            failures[rid] = str(error)
    try:
        newest(observed)  # Receipt metadata must not conceal a version conflict.
    except VersionConflict as error:
        return {'safe':False,'reason':str(error),'acknowledgers':acknowledgers}
    if set(acknowledgers) != set(config.endpoints):
        return {'safe':False,'reason':'not all fixed members confirmed this tombstone','acknowledgers':acknowledgers,'failures':failures}
    outcomes = {}
    for rid, endpoint in config.endpoints.items():
        try:
            outcomes[rid] = rpc(endpoint, {'op':'cleanup','key':key,'version':version,
                                           'acknowledgers':acknowledgers},config.timeout)
        except (TransportError, RemoteError) as error:
            outcomes[rid] = {'compacted':False,'reason':str(error)}
    # Cleanup is per-node. Incomplete work is retryable, never reported as complete.
    complete = all(v.get('compacted') or v.get('already_compacted') for v in outcomes.values())
    return {'safe':complete,'results':outcomes,'acknowledgers':acknowledgers}
