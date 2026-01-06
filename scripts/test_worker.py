import asyncio
import msgpack
import redis
import time
from pathlib import Path
from PIL import Image, ImageDraw

def create_test_image(path: Path):
    """Creates a simple black image with the text 'TEST'."""
    if path.exists():
        return
    img = Image.new('RGB', (100, 30), color = 'black')
    d = ImageDraw.Draw(img)
    d.text((10,10), "TEST", fill=(255,255,0))
    img.save(path)
    print(f"Created test image at: {path}")

async def main():
    """Pushes a test job to Redis and waits for the result."""
    # --- Configuration ---
    redis_host = "localhost"
    redis_port = 6379
    input_queue = "input_queue"
    result_queue = "result_queue"
    
    # --- Create Test Data ---
    test_image_dir = Path("test_data")
    test_image_dir.mkdir(exist_ok=True)
    test_image_path = test_image_dir / "test_image.png"
    create_test_image(test_image_path)

    job_data = {
        "notification_id": int(time.time()),
        "document_id": 12345,
        "file_path": str(test_image_path.absolute()),
        "prompt": "Transcribe the text from the image.",
        "image_data": b"", # Not used by worker, but good to have schema consistency
        "metadata": {
            "created_at": time.time(),
            "expediente_id": 999,
            "retries": 0
        }
    }

    # --- Push to Redis ---
    try:
        r = redis.Redis(host=redis_host, port=redis_port, db=0)
        packed_job = msgpack.packb(job_data, use_bin_type=True)
        r.rpush(input_queue, packed_job)
        print(f"Successfully pushed job {job_data['notification_id']} to '{input_queue}'.")
    except redis.exceptions.ConnectionError as e:
        print(f"Error connecting to Redis: {e}")
        return

    # --- Wait for Result ---
    print(f"Waiting for result on '{result_queue}'...")
    try:
        # BLPOP is a blocking call, it will wait for a result.
        # It returns a tuple: (queue_name, message)
        result_tuple = r.blpop([result_queue], timeout=120) # 120-second timeout
        
        if result_tuple:
            _, packed_result = result_tuple
            result = msgpack.unpackb(packed_result, raw=False)
            print("\n--- Received Result ---")
            import json
            print(json.dumps(result, indent=2))
            print("-----------------------\n")
        else:
            print("Timed out waiting for a result. Is the worker running?")

    except redis.exceptions.ConnectionError as e:
        print(f"Error connecting to Redis while waiting for result: {e}")
    except Exception as e:
        print(f"An unexpected error occurred: {e}")

if __name__ == "__main__":
    asyncio.run(main())
