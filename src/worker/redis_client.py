import redis.asyncio as redis
from worker.config import REDIS_HOST, REDIS_PORT
from utils.logger import setup_logging

logger = setup_logging()

# Variable global para almacenar la conexión dentro de cada proceso
_redis_client = None

async def get_redis_connection(decode_responses=False):
    """
    Returns a cached Redis connection instance.
    
    In a multiprocessing environment, this ensures that each worker process
    creates exactly ONE connection and reuses it for all assigned tasks,
    instead of creating a new connection for every single document.
    """
    global _redis_client
    
    # Si ya existe una conexión en este proceso, la reutilizamos
    if _redis_client is not None:
        return _redis_client

    # Si no existe, creamos una nueva (ConnectionPool es manejado internamente por redis-py)
    # Socket keepalive y timeout son buenas prácticas para evitar conexiones "colgadas"
    _redis_client = redis.Redis(
        host=REDIS_HOST, 
        port=REDIS_PORT, 
        db=0,
        decode_responses=decode_responses,
        socket_keepalive=True,
        socket_connect_timeout=5
    )
    
    return _redis_client

async def push_to_redis(redis_conn, queue, data):
    """Serializes data with msgpack and pushes it to a Redis queue."""
    import msgpack
    try:
        packed_data = msgpack.packb(data, use_bin_type=True)
        await redis_conn.rpush(queue, packed_data)
    except redis.ConnectionError as e:
        logger.error(f"Failed to push to Redis queue '{queue}': {e}")
    except Exception as e:
        logger.error(f"Error packing or pushing data to Redis: {e}")

def close_redis_connection():
    """Explicitly closes the connection (useful for graceful shutdown)."""
    global _redis_client
    if _redis_client:
        _redis_client.close()
        _redis_client = None