import asyncio
import redis.asyncio as redis
from worker.config import INPUT_QUEUE, RESULT_QUEUE
from utils.logger import setup_logging

logger = setup_logging()

async def monitor_queues(redis_conn, processing_times_ref):
    """Periodically logs queue sizes and worker metrics."""
    try:
        await asyncio.sleep(30)

        input_q_size = await redis_conn.llen(INPUT_QUEUE)
        result_q_size = await redis_conn.llen(RESULT_QUEUE)
        
        avg_proc_time_sec = 0
        if processing_times_ref:
            avg_proc_time_sec = sum(processing_times_ref) / len(processing_times_ref)
            processing_times_ref.clear()

        logger.info(
            f"[MONITOR] Input Queue: {input_q_size} | Result Queue: {result_q_size} | "
            f"Avg Proc Time (30s): {avg_proc_time_sec:.3f}s"
        )

    except redis.ConnectionError:
        logger.warning("[MONITOR] Redis connection lost. Will retry on next cycle.")
    except Exception as e:
        logger.error(f"[MONITOR] Error during monitoring: {e}")
