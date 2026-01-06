import asyncio
import logging
import signal
import redis.asyncio as redis
from utils.logger import setup_logging
from utils.stats_monitor import StatsMonitor
from worker.redis_client import get_redis_connection
from worker.processing import process_message
from worker.monitoring import monitor_queues
from worker.config import INPUT_QUEUE
from biobit_ocr.ocr_engine import OcrEngine

logger = setup_logging()

# Configuración
MAX_CONCURRENT_TASKS = 20  # Ajusta según la VRAM de tu GPU L4 (ej. 20-50)
active_tasks = set()
processing_times = []
shutdown_event = asyncio.Event()

async def shutdown_signal_handler():
    """Manejador para detener el bucle suavemente."""
    logger.info("Se recibió señal de apagado (SIGINT/SIGTERM)...")
    shutdown_event.set()

async def main():
    # 1. Configurar manejo de señales (Ctrl+C)
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, lambda: asyncio.create_task(shutdown_signal_handler()))

    # 2. Conexión Inicial
    redis_conn = await get_redis_connection()
    if not redis_conn:
        logging.critical("No se pudo establecer conexión con Redis. Saliendo.")
        return

    # 3. Cargar Modelo (Pesado)
    logging.info("Cargando OCR engine (esto puede tardar)...")
    try:
        ocr_engine = OcrEngine()
        logging.info("✅ OCR engine cargado y listo.")
    except Exception as e:
        logging.critical(f"Fallo fatal al cargar OCR engine: {e}", exc_info=True)
        return

    # 4. Inicializar Stats Monitor
    stats_monitor = StatsMonitor()
    await stats_monitor.start()

    # 5. Iniciar Monitor de Queues
    monitor_task = asyncio.create_task(monitor_queues(redis_conn, processing_times))

    logging.info(f"🚀 Worker iniciado. Escuchando en '{INPUT_QUEUE}' con max {MAX_CONCURRENT_TASKS} tareas paralelas.")

    # --- BUCLE PRINCIPAL (EL CORAZÓN DEL WORKER) ---
    while not shutdown_event.is_set():
        try:
            # A. Control de Flujo (Backpressure)
            # Si ya tenemos muchas tareas corriendo, esperamos un poco antes de pedir más.
            # Esto protege la RAM y la GPU de saturarse.
            if len(active_tasks) >= MAX_CONCURRENT_TASKS:
                await asyncio.sleep(0.1)
                continue

            # B. Leer de Redis (Bloqueante con Timeout corto para chequear shutdown)
            # timeout=1 permite verificar 'shutdown_event' cada segundo si no hay mensajes
            message_tuple = await redis_conn.blpop([INPUT_QUEUE], timeout=1)

            if message_tuple:
                _, packed_message = message_tuple
                
                # C. Lanzar Tarea Asíncrona (Fire and Forget controlado)
                task = asyncio.create_task(
                    process_message(packed_message, redis_conn, processing_times, ocr_engine, stats_monitor)
                )
                
                # Registrar tarea
                active_tasks.add(task)
                task.add_done_callback(active_tasks.discard)

        except redis.ConnectionError:
            logging.error("❌ Conexión Redis perdida. Reintentando en 5s...")
            await asyncio.sleep(5)
            # Intentar reconectar (tu get_redis_connection ya maneja singleton, 
            # pero a veces es bueno forzar reinicio si la librería no reconecta sola)
            try:
                await redis_conn.ping()
            except:
                redis_conn = await get_redis_connection()

        except asyncio.CancelledError:
            logging.info("Main loop cancelled.")
            break
        except Exception as e:
            logging.error(f"Error inesperado en el bucle principal: {e}", exc_info=True)
            await asyncio.sleep(1)

    # --- FASE DE APAGADO (GRACEFUL SHUTDOWN) ---
    logging.info("🛑 Iniciando apagado graceful...")
    monitor_task.cancel()
    await stats_monitor.stop()
    
    if active_tasks:
        logging.info(f"Esperando a que terminen {len(active_tasks)} tareas activas...")
        # Esperamos a que terminen las tareas pendientes
        await asyncio.gather(*active_tasks, return_exceptions=True)
    
    logging.info("Cerrando conexión Redis...")
    await redis_conn.close()
    logging.info("👋 Worker finalizado correctamente.")

def run():
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        # Esto ya lo maneja el signal handler, pero por seguridad:
        pass

if __name__ == "__main__":
    run()