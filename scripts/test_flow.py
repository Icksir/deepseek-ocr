import asyncio
import msgpack
import redis
import time
from pathlib import Path
from PIL import Image, ImageDraw

def create_test_image(path: Path):
    """
    Crea una imagen de prueba simple si no existe.
    La imagen es negra con el texto 'TEST' en amarillo.
    """
    if path.exists():
        print(f"La imagen de prueba ya existe en: {path}")
        return
    
    print(f"Creando imagen de prueba en: {path}...")
    img = Image.new('RGB', (200, 100), color='black')
    draw = ImageDraw.Draw(img)
    draw.text((10, 40), "ESTE ES UN DOCUMENTO DE PRUEBA", fill=(255, 255, 0))
    img.save(path)
    print("Imagen de prueba creada.")

async def test_ocr_flow():
    """
    Envía un trabajo de prueba a la cola de Redis, espera el resultado y lo imprime.
    Este script simula el flujo completo del proceso de OCR.
    """
    # --- Configuración ---
    # Asegúrate de que coincida con la configuración de tu worker y Redis.
    redis_host = "localhost"
    redis_port = 6379
    input_queue = "input_queue"
    result_queue = "result_queue"
    
    # --- Preparación de datos de prueba ---
    # Crea un directorio para los datos de prueba y una imagen de ejemplo.
    test_data_dir = Path("test_data")
    test_data_dir.mkdir(exist_ok=True)
    test_image_path = test_data_dir / "documento_de_prueba.png"
    create_test_image(test_image_path)

    # Lee los bytes de la imagen de prueba para enviarlos en el payload.
    with open(test_image_path, "rb") as f:
        image_bytes = f.read()

    # Construye el mensaje del trabajo con la lista de imágenes.
    job_id = f"test_{int(time.time())}"
    job_data = {
        "notification_id": job_id,
        "document_id": 98765,
        "images": [
            {"page": 1, "data": image_bytes}
        ],
        "prompt": "Transcribir el texto de la imagen de prueba.",
        "metadata": {
            "created_at": time.time(),
            "source": "test_script"
        }
    }

    # --- Envío del trabajo a Redis ---
    try:
        print(f"Conectando a Redis en {redis_host}:{redis_port}...")
        r = redis.Redis(host=redis_host, port=redis_port, db=0)
        # Serializa el mensaje usando msgpack.
        packed_job = msgpack.packb(job_data, use_bin_type=True)
        # Empuja el trabajo a la cola de entrada.
        r.rpush(input_queue, packed_job)
        print(f"Trabajo '{job_id}' enviado a la cola '{input_queue}'.")
    except redis.exceptions.ConnectionError as e:
        print(f"Error al conectar con Redis: {e}")
        print("Asegúrate de que Redis esté corriendo y accesible.")
        return

    # --- Espera del resultado ---
    print(f"Esperando resultado en la cola '{result_queue}' (timeout de 60s)...")
    start_time_wait = time.time()
    timeout = 60
    
    try:
        while time.time() - start_time_wait < timeout:
            # Usar blpop con un timeout corto para no bloquear el bucle de Python.
            result_tuple = r.blpop([result_queue], timeout=1)
            
            if result_tuple:
                _, packed_result = result_tuple
                result = msgpack.unpackb(packed_result, raw=False)
                
                # Comprobar si el ID de notificación coincide con el del trabajo enviado.
                if result.get("notification_id") == job_id:
                    print("\n--- ¡Resultado Recibido! ---")
                    import json
                    print(json.dumps(result, indent=2, ensure_ascii=False))
                    print("---------------------------\n")
                    return  # Salir de la función al encontrar el resultado correcto.
                else:
                    print(f"Resultado antiguo ignorado (ID: {result.get('notification_id')})")
        
        # Si el bucle termina sin encontrar el resultado, se ha alcanzado el timeout.
        print(f"Timeout: No se recibió un resultado para el trabajo '{job_id}' en {timeout} segundos.")
        print("Verifica que el worker se esté ejecutando y conectado a la misma instancia de Redis.")

    except redis.exceptions.ConnectionError as e:
        print(f"Error de conexión con Redis mientras se esperaba el resultado: {e}")
    except Exception as e:
        print(f"Ocurrió un error inesperado: {e}")

if __name__ == "__main__":
    # Ejecuta la función de prueba.
    asyncio.run(test_ocr_flow())
