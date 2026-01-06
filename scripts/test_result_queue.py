import redis

# Conexión directa local
r = redis.Redis(host='localhost', port=6379, db=0)

try:
    print("Intentando escribir en 'result_queue'...")
    # Empujamos un dato falso
    r.rpush("result_queue", "PRUEBA_MANUAL_DESDE_GCP")
    
    print("✅ Escritura exitosa.")
    print(f"Tamaño actual de la cola: {r.llen('result_queue')}")
    
except Exception as e:
    print(f"❌ Error escribiendo en Redis: {e}")