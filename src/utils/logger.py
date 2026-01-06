import logging
import os
from logging.handlers import RotatingFileHandler 
from settings.env_config import env_settings

def setup_logging(file_path='logs/logs.log', log_level_name: str = None):
    # Get a project-level logger
    logger = logging.getLogger("biobit_ocr")
    
    # If handlers are already configured, just return the logger
    if logger.hasHandlers():
        return logger
        
    # Check if log file exists, create directory if needed
    log_dir = os.path.dirname(os.path.abspath(file_path))
    if log_dir and not os.path.exists(log_dir):
        os.makedirs(log_dir, exist_ok=True)

    # Configurar nivel según ambiente
    log_level = getattr(logging, env_settings.log_level.upper() if log_level_name is None else log_level_name.upper())
    
    # Create handlers
    c_handler = logging.StreamHandler()
    
    # --- CAMBIO AQUÍ: Usamos RotatingFileHandler en lugar de FileHandler ---
    f_handler = RotatingFileHandler(
        file_path, 
        maxBytes=10 * 1024 * 1024,  # 10 MB por archivo (ajusta si quieres 5MB pon 5)
        backupCount=5,              # Mantener 5 archivos de historia
        encoding='utf-8'            # Para soportar tildes sin errores
    )
    # ---------------------------------------------------------------------

    c_handler.setLevel(log_level)
    f_handler.setLevel(log_level)
    
    # Create formatters and add to handlers
    if env_settings.environment == "development":
        format_str = '%(asctime)s - %(name)s - %(levelname)s - %(funcName)s:%(lineno)d - %(message)s'
    else:
        format_str = '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
        
    c_format = logging.Formatter(format_str)
    f_format = logging.Formatter(format_str)
    c_handler.setFormatter(c_format)
    f_handler.setFormatter(f_format)
    
    # Add handlers to the logger
    logger.setLevel(log_level)
    logger.addHandler(c_handler)
    logger.addHandler(f_handler)

    # Prevent messages from being passed to the root logger
    logger.propagate = False
    
    return logger