import time
import datetime
import msgpack
import io
from PIL import Image
from worker import redis_client
from worker.config import RESULT_QUEUE
from utils.logger import setup_logging
from biobit_ocr.ocr_engine import OcrEngine
from bs4 import BeautifulSoup
import re

logger = setup_logging()

def clean_deepseek_output(raw_text):
    """
    Limpia alucinaciones de tablas HTML y celdas vacías.
    """
    if not raw_text:
        return ""

    # 1. Si detectamos exceso de HTML de tablas, usamos BeautifulSoup
    if "</td>" in raw_text or "</tr>" in raw_text:
        try:
            soup = BeautifulSoup(raw_text, "html.parser")
            # get_text con separador de salto de línea
            text = soup.get_text(separator="\n")
        except Exception:
            text = raw_text
    else:
        text = raw_text

    # 2. Limpieza de líneas vacías y artefactos "None"
    cleaned_lines = []
    for line in text.splitlines():
        line = line.strip()
        # Filtramos líneas que sean solo 'None', vacías o símbolos raros
        if line and line != "None" and not re.match(r'^[,;.\-_]+$', line):
            cleaned_lines.append(line)

    return "\n".join(cleaned_lines)

async def process_message(packed_message, redis_conn, processing_times, ocr_engine: OcrEngine, stats_monitor=None):
    start_time = time.monotonic()
    notification_id = "N/A"
    batch_index = None
    total_batches = None

    try:
        message = msgpack.unpackb(packed_message, raw=False)
        notification_id = message.get("notification_id", "N/A")
        batch_index = message.get("batch_index")  # ← NUEVO
        total_batches = message.get("total_batches")  # ← NUEVO
        images_data = message.get("images")
        
        if not images_data:
            logger.error(f"[{notification_id}] El mensaje no contiene el campo 'images'")
            return
        
        batch_info = f" (batch {batch_index+1}/{total_batches})" if batch_index is not None else ""
        logger.info(f"[{notification_id}] Mensaje consumido con {len(images_data)} imágenes{batch_info}.")
    except msgpack.UnpackException as e:
        logger.error(f"Fallo al deserializar el mensaje: {e}. Mensaje (raw): {packed_message[:100]}...")
        return
    
    try:
        request_start_time = time.monotonic()
        pil_images_only = []
        
        for i, img_item in enumerate(images_data):
            final_image_bytes = None
            
            if isinstance(img_item, dict):
                final_image_bytes = img_item.get("data")
            elif isinstance(img_item, bytes):
                if not img_item.startswith(b'\xff\xd8'): 
                    try:
                        nested_item = msgpack.unpackb(img_item, raw=False)
                        if isinstance(nested_item, dict):
                             final_image_bytes = nested_item.get("data")
                    except Exception:
                        final_image_bytes = img_item
                else:
                    final_image_bytes = img_item

            if not final_image_bytes:
                logger.warning(f"[{notification_id}] Item {i} no contiene datos de imagen válidos.")
                continue

            try:
                img = Image.open(io.BytesIO(final_image_bytes))
                if img.mode != 'RGB':
                    img = img.convert('RGB')
                img.load()
                pil_images_only.append(img)
            except Exception as e:
                header_hex = final_image_bytes[:10].hex().upper() if final_image_bytes else "NONE"
                logger.error(f"[{notification_id}] Fallo PIL índice {i}. Header: {header_hex}. Error: {e}")
            finally:
                # ← NUEVO: Liberar memoria inmediatamente después de cargar cada imagen
                del final_image_bytes

        if not pil_images_only:
            raise ValueError("No se pudieron cargar imágenes válidas del payload")

        # Llamada al OCR
        result = await ocr_engine.process_images_async(pil_images_only, job_id=notification_id)
        processing_time_ms = (time.monotonic() - request_start_time) * 1000
        
        # ← NUEVO: Liberar imágenes PIL inmediatamente después del procesamiento
        del pil_images_only
        
        full_text = [res['content'] for res in result if res.get('content')]
        raw_combined_text = "\n\n".join(full_text)
        final_clean_text = clean_deepseek_output(raw_combined_text)

        success_result = {
            "notification_id": notification_id, 
            "batch_index": batch_index,  # ← NUEVO: Devolver batch info al orchestrator
            "total_batches": total_batches,  # ← NUEVO
            "status": "success",
            "inference_result": {
                "output_text": final_clean_text,
                "model": ocr_engine.model_name,
                "processing_time_ms": processing_time_ms,
            },
            "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat()
        }
        await redis_client.push_to_redis(redis_conn, RESULT_QUEUE, success_result)
        logger.info(f"[{notification_id}] Procesado exitosamente en {processing_time_ms:.2f} ms{batch_info}.")
        processing_times.append(time.monotonic() - start_time)
        
        if stats_monitor:
            context = {
                "notification_id": notification_id,
                "doc_type": message.get("doc_type", "N/A"),
                "links": message.get("links", []),
                "image_count": len(images_data) if images_data else 0,
                "batch_index": batch_index,  # ← NUEVO
                "total_batches": total_batches  # ← NUEVO
            }
            await stats_monitor.add_record(
                method="ocr_process",
                duration=(time.monotonic() - start_time),
                context=context
            )

    except Exception as e:
        logger.error(f"[{notification_id}] Error al procesar el trabajo: {e}", exc_info=True)
        error_result = {
            "notification_id": notification_id,
            "batch_index": batch_index,  # ← NUEVO: Incluir en errores también
            "total_batches": total_batches,  # ← NUEVO
            "status": "error",
            "error_type": "ProcessingError",
            "error_message": str(e),
            "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat()
        }
        await redis_client.push_to_redis(redis_conn, RESULT_QUEUE, error_result)

