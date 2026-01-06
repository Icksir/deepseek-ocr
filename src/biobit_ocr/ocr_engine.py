from pathlib import Path
import argparse
import io
import gc
import time
import asyncio
import uuid
import queue
from worker.config import INPUT_QUEUE
from worker.redis_client import get_redis_connection

from pdf2image import convert_from_path
from utils.logger import setup_logging
import msgpack

try:
    from vllm.engine.arg_utils import AsyncEngineArgs
    from vllm.engine.async_llm_engine import AsyncLLMEngine
    from vllm import SamplingParams
except ImportError:
    LLM = None
    SamplingParams = None
logger = setup_logging()

redis_conn = get_redis_connection()

class OcrEngine:
    def __init__(self, model_name='deepseek-ai/DeepSeek-OCR'):
        logger.info(f"Cargando {model_name} con AsyncLLMEngine (Continuous Batching)...")
        
        # 1. Configuración del Motor Asíncrono
        engine_args = AsyncEngineArgs(
            model=model_name,
            trust_remote_code=True,
            gpu_memory_utilization=0.95, # ¡Aquí forzamos el uso alto!
            max_model_len=4096,
            max_num_seqs=128,            # Permite hasta 128 docs simultáneos en VRAM
            quantization="fp8",
            enable_prefix_caching=False,
            disable_log_stats=False,
        )
        
        # 2. Inicializar el motor
        self.engine = AsyncLLMEngine.from_engine_args(engine_args)
        self.model_name = model_name
        
        # 3. Parámetros de muestreo fijos
        self.sampling_params = SamplingParams(
            temperature=0.0,
            max_tokens=4096,
            skip_special_tokens=False,
            # Si necesitas los logits processors custom de Deepseek:
            # logits_processors=[NGramPerReqLogitsProcessor] if NGramPerReqLogitsProcessor else None
            # Nota: AsyncEngine a veces maneja logits diferente, para simplificar probemos sin extra_args primero
            # si Deepseek lo exige, descomenta abajo:
            extra_args=dict(
                 ngram_size=30, 
                 window_size=90, 
                 whitelist_token_ids={128821, 128822}
            )
        )
        logger.info("✅ AsyncEngine Iniciado.")

    def _run_sync_ocr(self, images):
        """
        Ejecuta la inferencia de VLLM de forma síncrona en el pool de hilos.
        """
        prompt = "<image>\nExtract the text content from this page. Do not generate html tables or empty tags. Return plain text only."
        model_input = [
            {
                "prompt": prompt,
                "multi_modal_data": {"image": img}
            }
            for img in images
        ]
        
        logger.info(f"Procesando un lote de {len(images)} imágenes con VLLM...")
        request_start_time = time.monotonic()
        
        # Esta es una llamada síncrona y bloqueante
        model_outputs = self.llm.generate(model_input, self.sampling_params)
        
        processing_time_ms = (time.monotonic() - request_start_time) * 1000
        logger.info(f"Lote procesado en {processing_time_ms:.2f} ms.")

        results = []
        for i, output in enumerate(model_outputs):
            results.append({"page": i + 1, "content": output.outputs[0].text})
            
        # Liberar memoria de las imágenes explícitamente
        for img in images:
            img.close()
        gc.collect()
            
        return results

    def _image_loader_thread(self, pdf_path, total_pages, batch_size, image_queue, stop_event):
        """
        OPTIMIZACIÓN 1: Hilo Productor (CPU)
        Convierte PDFs a imágenes en background mientras la GPU trabaja.
        Maneja deadlocks con timeouts y eventos de parada.
        """
        logger.info("Loader thread iniciado.")
        try:
            for i in range(1, total_pages + 1, batch_size):
                if stop_event.is_set():
                    logger.warning("Loader thread: stop_event detectado, saliendo.")
                    break
                
                end_page = min(i + batch_size - 1, total_pages)
                try:
                    logger.info(f"Loader thread: Convirtiendo páginas {i}-{end_page}...")
                    images = convert_from_path(str(pdf_path), first_page=i, last_page=end_page, dpi=150, thread_count=4)
                    
                    batch_data = []
                    for idx, img in enumerate(images):
                        if img.mode != 'RGB': img = img.convert('RGB')
                        batch_data.append((i + idx, img))
                    
                    # Bucle para poner en cola con timeout, con log reducido
                    queue_full_logged = False
                    while not stop_event.is_set():
                        try:
                            image_queue.put(batch_data, timeout=1) # Pone el lote con timeout
                            logger.info(f"Loader thread: Lote para páginas {i}-{end_page} encolado.")
                            break # Exito, salir del bucle de reintento
                        except queue.Full:
                            if not queue_full_logged:
                                logger.warning("Loader thread: La cola está llena, esperando (este mensaje solo aparecerá una vez por lote)...")
                                queue_full_logged = True
                            continue # Reintentar hasta que haya espacio o se detenga

                except Exception as e:
                    logger.error(f"Loader thread: Error convirtiendo páginas {i}-{end_page}: {e}")
                    stop_event.set() # Señalizar al consumidor que algo falló
                    break

            # Poner None solo si el bucle terminó normalmente
            if not stop_event.is_set():
                image_queue.put(None)
                logger.info("Loader thread: Señal de fin (None) encolada.")
        
        except Exception as e:
            logger.error(f"Loader thread: Error inesperado: {e}")
        finally:
            logger.info("Loader thread terminado.")

    async def process_pdf(self, pdf_path, job_id):
        """
        Convierte un PDF a imágenes y encola el trabajo para el worker.
        """
        return await self._process_pdf_internal(pdf_path, job_id)

    async def _process_pdf_internal(self, pdf_path, job_id):
        """
        Lógica interna para convertir y encolar.
        """
        pdf_path = Path(pdf_path)
        loop = asyncio.get_running_loop()

        try:
            logger.info(f"[{job_id}] Convirtiendo PDF a imágenes...")
            images = await loop.run_in_executor(None, convert_from_path, str(pdf_path), dpi=150, thread_count=4)
            
            images_data = []
            for i, img in enumerate(images):
                with io.BytesIO() as output:
                    if img.mode != 'RGB':
                        img = img.convert('RGB')
                    img.save(output, format="JPEG")
                    images_data.append({"page": i + 1, "data": output.getvalue()})

            job_data = {
                "notification_id": job_id,
                "images": images_data,
            }

            packed_job = msgpack.packb(job_data, use_bin_type=True)
            redis_conn.rpush(INPUT_QUEUE, packed_job)
            
            logger.info(f"[{job_id}] Trabajo encolado en '{INPUT_QUEUE}' con {len(images_data)} imágenes.")

            return {"status": "enqueued", "images_count": len(images_data)}

        except Exception as e:
            logger.error(f"[{job_id}] Error al procesar y encolar el PDF: {e}", exc_info=True)
            return {"status": "error", "detail": str(e)}

    async def _process_single_page(self, image, request_id):
        """
        Helper para procesar una sola página y consumir el generador.
        """
        prompt = "<image>\nFree OCR."
        inputs = {
            "prompt": prompt,
            "multi_modal_data": {"image": image} # Una sola imagen
        }
        
        try:
            results_generator = self.engine.generate(
                inputs,
                self.sampling_params,
                request_id=request_id
            )

            final_output = None
            async for request_output in results_generator:
                final_output = request_output

            if final_output:
                return {"content": final_output.outputs[0].text}
            return {"content": ""}
            
        except Exception as e:
            logger.error(f"Error en request {request_id}: {e}", exc_info=True)
            return {"content": ""} # Retornar vacío en error para no romper el gather

    async def process_images_async(self, images, job_id=None):
        """
        Lanza N tareas simultáneas al motor, una por cada página (imagen).
        """
        if not job_id:
            job_id = str(uuid.uuid4())
            
        logger.info(f"[{job_id}] Distribuyendo {len(images)} páginas al AsyncEngine...")
        
        tasks = []
        for i, img in enumerate(images):
            # Generamos un ID único por PÁGINA
            page_req_id = f"req_{job_id}_p{i}_{uuid.uuid4().hex[:4]}"
            
            # Lanzamos la tarea sin esperarla (se ejecutará en paralelo)
            tasks.append(self._process_single_page(img, page_req_id))

        # Esperamos a que TODAS las páginas terminen. 
        # asyncio.gather mantiene el orden original de la lista 'images'.
        results = await asyncio.gather(*tasks)
        
        return results

if __name__ == "__main__":
    # Nota: Para ejecutar esto como script, se necesitaría un loop de asyncio
    parser = argparse.ArgumentParser(description="DeepSeek OCR Tool Optimized")
    parser.add_argument("pdf_path", help="Path to the PDF file")
    
    args = parser.parse_args()
    
    async def main():
        ocr = OcrEngine()
        result = await ocr.process_pdf(args.pdf_path, job_id=str(uuid.uuid4()))
        print(result)

    asyncio.run(main())
