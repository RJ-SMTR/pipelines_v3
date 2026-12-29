# -*- coding: utf-8 -*-
from pipelines.common.utils.redis_pal import RedisClusterPal, RedisPal
from pipelines.common.utils.utils import is_running_locally

REDIS_CLUSTER_HOST = "redis-cluster-leader.redis.svc.cluster.local"


def get_redis_client(
    port: int = 6379,
    password: str | None = None,
) -> RedisPal | RedisClusterPal:
    """Return a standalone client locally and a Redis Cluster client in deployments."""
    if is_running_locally():
        return RedisPal(host="localhost", port=port, password=password)

    return RedisClusterPal(
        host=REDIS_CLUSTER_HOST,
        port=port,
        password=password,
        socket_connect_timeout=5,
        socket_timeout=5,
    )
