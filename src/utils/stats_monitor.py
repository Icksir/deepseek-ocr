import asyncio
import time
import logging
import os
import json
import msgpack
from collections import defaultdict
import psutil
import redis.asyncio as redis
from worker.config import REDIS_HOST, REDIS_PORT, INPUT_QUEUE, RESULT_QUEUE

class StatsMonitor:
    def __init__(self, log_path="logs/stats_summary.log", interval=1800, ram_threshold=80.0):
        """
        interval: Tiempo en segundos para el reporte (1800s = 30 min)
        ram_threshold: Umbral de RAM en porcentaje para logging detallado
        """
        self.log_path = log_path
        self.interval = interval
        self.ram_threshold = ram_threshold
        self.records = []
        self.running = False
        self._lock = asyncio.Lock()
        
        # Pool de Redis para eficiencia
        self.redis_pool = redis.ConnectionPool(host=REDIS_HOST, port=REDIS_PORT, db=0)

        # Asegurar que el directorio de logs existe
        os.makedirs(os.path.dirname(log_path), exist_ok=True)
        
        # --- Logger para resumen periódico ---
        self.summary_logger = logging.getLogger("stats_summary")
        self.summary_logger.setLevel(logging.INFO)
        if not self.summary_logger.handlers:
            summary_handler = logging.FileHandler(log_path)
            summary_formatter = logging.Formatter('%(asctime)s - %(message)s')
            summary_handler.setFormatter(summary_formatter)
            self.summary_logger.addHandler(summary_handler)

        # --- Logger para picos de RAM ---
        self.high_ram_logger = logging.getLogger("high_ram_usage")
        self.high_ram_logger.setLevel(logging.WARNING)
        if not self.high_ram_logger.handlers:
            ram_log_path = os.path.join(os.path.dirname(log_path), "high_ram_usage.log")
            ram_handler = logging.FileHandler(ram_log_path)
            ram_formatter = logging.Formatter('%(asctime)s - [HIGH RAM] - %(message)s')
            ram_handler.setFormatter(ram_formatter)
            self.high_ram_logger.addHandler(ram_handler)

    async def _get_queue_details(self):
        """Obtiene detalles de los items en las colas de Redis sin mostrar el contenido."""
        details = {
            "input_queue": {"count": 0, "items": []},
            "output_queue": {"count": 0, "items": []}
        }
        try:
            r = redis.Redis(connection_pool=self.redis_pool)

            # --- Input Queue ---
            input_items_raw = await r.lrange(INPUT_QUEUE, 0, -1)
            details["input_queue"]["count"] = len(input_items_raw)
            for item_raw in input_items_raw:
                item_info = {"size_bytes": len(item_raw)}
                try:
                    item_decoded = msgpack.unpackb(item_raw, raw=False)
                    item_info["notification_id"] = item_decoded.get("notification_id", "N/A")
                    item_info["doc_type"] = item_decoded.get("doc_type", "N/A")
                    images = item_decoded.get("images", [])
                    item_info["image_count"] = len(images) if images else 0
                except (msgpack.UnpackException, AttributeError):
                    item_info["notification_id"] = "DECODE_ERROR"
                details["input_queue"]["items"].append(item_info)

            # --- Output Queue ---
            output_items_raw = await r.lrange(RESULT_QUEUE, 0, -1)
            details["output_queue"]["count"] = len(output_items_raw)
            for item_raw in output_items_raw:
                item_info = {"size_bytes": len(item_raw)}
                try:
                    item_decoded = msgpack.unpackb(item_raw, raw=False)
                    item_info["notification_id"] = item_decoded.get("notification_id", "N/A")
                    item_info["status"] = item_decoded.get("status", "N/A")
                except (msgpack.UnpackException, AttributeError):
                    item_info["notification_id"] = "DECODE_ERROR"
                details["output_queue"]["items"].append(item_info)

            await r.close()
            return details
        except Exception as e:
            print(f"[StatsMonitor] Error conectando a Redis para obtener detalles de colas: {e}")
            return {
                "input_queue": {"count": "N/A", "error": str(e)},
                "output_queue": {"count": "N/A", "error": str(e)}
            }

    async def add_record(self, method: str, duration: float, context: dict = None):
        """
        Registra una petición completada y verifica el uso de RAM.
        context: Diccionario con info del documento (e.g., {'type': 'PDF', 'link': '...'})
        """
        mem = psutil.virtual_memory()
        mem_percent = mem.percent
        
        if mem_percent > self.ram_threshold:
            mem_used_gb = mem.used / 1024**3
            queue_details = await self._get_queue_details()
            
            # Formateamos los detalles de la cola para que sean legibles en el log
            queue_summary = json.dumps(queue_details, indent=2)

            log_message = (
                f"Uso de RAM: {mem_used_gb:.2f}GB ({mem_percent}%) | "
                f"Contexto del Job actual: {context or 'No disponible'}\n"
                f"--- Detalles de Colas Redis ---\n{queue_summary}"
            )
            self.high_ram_logger.warning(log_message)
            # Imprimimos un mensaje más corto en consola para no saturar
            print(f"[StatsMonitor] ALERTA: Uso de RAM alto ({mem_percent}%) detectado. Ver 'high_ram_usage.log' para detalles completos.")

        async with self._lock:
            self.records.append({
                "method": method,
                "duration": duration,
                "timestamp": time.time(),
                "context": context
            })

    async def start(self):
        """Inicia el ciclo de monitoreo en background"""
        self.running = True
        asyncio.create_task(self._monitor_loop())
        self.summary_logger.info(f"Monitor de estadísticas iniciado. Reporte cada {self.interval} segundos.")

    async def stop(self):
        """Detiene el monitor y procesa lo restante"""
        self.running = False
        await self._process_stats()
        self.summary_logger.info("Monitor de estadísticas detenido.")

    async def _monitor_loop(self):
        while self.running:
            await asyncio.sleep(self.interval)
            await self._process_stats()

    async def _process_stats(self):
        async with self._lock:
            if not self.records:
                return
            
            # Tomar los registros actuales y limpiar el buffer
            batch = self.records
            self.records = []

        total_count = len(batch)
        if total_count == 0:
            return

        method_counts = defaultdict(int)
        total_duration = 0
        
        for record in batch:
            method_counts[record['method']] += 1
            total_duration += record['duration']

        avg_time = total_duration / total_count if total_count > 0 else 0
        
        # Add memory usage info
        mem = psutil.virtual_memory()
        mem_used_gb = mem.used / 1024 / 1024 / 1024
        mem_percent = mem.percent

        log_message = (
            f"RESUMEN 30 MIN: "
            f"Total Documentos: {total_count} | "
            f"Tiempo Promedio: {avg_time:.2f}s | "
            f"Memoria: {mem_used_gb:.2f}GB ({mem_percent}%) | "
            f"Desglose por Método: {dict(method_counts)}"
        )
        
        self.logger.info(log_message)
        # También imprimir en consola para visibilidad inmediata
        print(f"[StatsMonitor] {log_message}")
