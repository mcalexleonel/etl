import os
import sys
import socket
import logging
import datetime
import traceback
import threading
from typing import Optional, Dict, Any
from opensearchpy import OpenSearch
from opensearchpy.exceptions import OpenSearchException, ConnectionError
from opensearchpy.helpers import bulk

# OpenSearch Configuration with validation
def get_env_bool(key: str, default: str = 'false') -> bool:
    """Convert environment variable to boolean."""
    return os.getenv(key, default).lower() in ('true', '1', 'yes', 'on')

def get_env_int(key: str, default: int) -> int:
    """Convert environment variable to integer with fallback."""
    try:
        return int(os.getenv(key, str(default)))
    except ValueError:
        return default

# Configuration
OPENSEARCH_HOST = os.getenv('OPENSEARCH_HOST', 'opensearch')
OPENSEARCH_PORT = get_env_int('OPENSEARCH_PORT', 9200)
OPENSEARCH_USERNAME = os.getenv('OPENSEARCH_USERNAME', 'admin')
OPENSEARCH_PASSWORD = os.getenv('OPENSEARCH_PASSWORD', 'admin')
OPENSEARCH_INDEX_PREFIX = os.getenv('OPENSEARCH_INDEX_PREFIX', 'logs-security-scanner')
OPENSEARCH_USE_SSL = get_env_bool('OPENSEARCH_USE_SSL', 'true')
OPENSEARCH_VERIFY_CERTS = get_env_bool('OPENSEARCH_VERIFY_CERTS', 'false')
OPENSEARCH_TIMEOUT = get_env_int('OPENSEARCH_TIMEOUT', 30)
OPENSEARCH_MAX_RETRIES = get_env_int('OPENSEARCH_MAX_RETRIES', 3)
OPENSEARCH_BULK_SIZE = get_env_int('OPENSEARCH_BULK_SIZE', 100)

class OpenSearchHandler(logging.Handler):
    """Optimized logging handler that sends logs to OpenSearch with batching."""
    
    def __init__(self, opensearch_client: OpenSearch, index_prefix: str = 'logs-security-scanner'):
        super().__init__()
        self.opensearch_client = opensearch_client
        self.index_prefix = index_prefix
        self.hostname = socket.gethostname()
        self.process_id = os.getpid()
        
        # Batching for performance
        self._batch_lock = threading.Lock()
        self._log_batch = []
        self._batch_size = OPENSEARCH_BULK_SIZE
        
        # Cache for index names to avoid repeated string formatting
        self._index_cache = {}
        
    def _get_index_name(self) -> str:
        """Get index name with caching."""
        today_str = datetime.date.today().strftime('%Y-%m-%d')
        if today_str not in self._index_cache:
            self._index_cache[today_str] = f"{self.index_prefix}-{today_str}"
        return self._index_cache[today_str]
    
    def _create_log_document(self, record: logging.LogRecord) -> Dict[str, Any]:
        """Create optimized log document."""
        log_doc = {
            'timestamp': datetime.datetime.utcnow().isoformat(),
            'level': record.levelname,
            'logger': record.name,
            'message': record.getMessage(),
            'module': record.module,
            'function': record.funcName,
            'line': record.lineno,
            'hostname': self.hostname,
            'process_id': self.process_id,
            'thread_id': record.thread,
            'thread_name': record.threadName,
            'system': os.getenv('SYSTEM', 'security-scanner'),
            'component': os.getenv('COMPONENT', record.module),
            'environment': os.getenv('ENVIRONMENT', 'local'),
        }
        
        # Add exception info if present
        if record.exc_info:
            log_doc['exception'] = {
                'type': record.exc_info[0].__name__,
                'message': str(record.exc_info[1]),
                'traceback': ''.join(traceback.format_exception(*record.exc_info))
            }
        
        # Add extra fields from the log record
        if hasattr(record, 'extra_fields'):
            log_doc.update(record.extra_fields)
            
        return log_doc
    
    def emit(self, record: logging.LogRecord) -> None:
        """Send log record to OpenSearch with batching."""
        try:
            log_doc = self._create_log_document(record)
            
            with self._batch_lock:
                self._log_batch.append({
                    '_index': self._get_index_name(),
                    '_source': log_doc
                })
                
                # Send batch if it's full
                if len(self._log_batch) >= self._batch_size:
                    self._send_batch()
                    
        except Exception as e:
            # Fallback to console logging if OpenSearch fails
            print(f"Failed to add log to batch: {e}")
            print(f"Original log: {record.getMessage()}")
    
    def _send_batch(self) -> None:
        """Send batched logs to OpenSearch."""
        if not self._log_batch:
            return
            
        try:
            bulk(self.opensearch_client, self._log_batch, refresh=False)
            self._log_batch.clear()
        except Exception as e:
            print(f"Failed to send log batch to OpenSearch: {e}")
            self._log_batch.clear()  # Clear batch to prevent memory buildup
    
    def flush(self) -> None:
        """Flush any remaining logs in the batch."""
        with self._batch_lock:
            self._send_batch()
    
    def close(self) -> None:
        """Close handler and flush remaining logs."""
        self.flush()
        super().close()

def validate_opensearch_config() -> bool:
    """Validate OpenSearch configuration."""
    if not OPENSEARCH_HOST:
        print("Warning: OPENSEARCH_HOST not configured")
        return False
    
    if OPENSEARCH_PORT <= 0 or OPENSEARCH_PORT > 65535:
        print(f"Warning: Invalid OPENSEARCH_PORT: {OPENSEARCH_PORT}")
        return False
        
    return True

def create_opensearch_client() -> Optional[OpenSearch]:
    """Create and configure OpenSearch client with validation."""
    if not validate_opensearch_config():
        return None
        
    try:
        # Check if connecting to localhost or development environment
        is_localhost = OPENSEARCH_HOST.lower() in ['localhost', '127.0.0.1', '::1', 'opensearch']
        
        # Base configuration
        config = {
            'hosts': [{
                'host': OPENSEARCH_HOST,
                'port': OPENSEARCH_PORT
            }],
            'timeout': OPENSEARCH_TIMEOUT,
            'max_retries': OPENSEARCH_MAX_RETRIES,
            'retry_on_timeout': True,
            'ssl_show_warn': False
        }
        
        # Configure authentication and SSL based on environment
        if is_localhost:
            # Development/localhost configuration - no auth, no SSL
            config.update({
                'use_ssl': False,
                'verify_certs': False
            })
        else:
            # Production configuration - use auth and SSL settings
            config.update({
                'http_auth': (OPENSEARCH_USERNAME, OPENSEARCH_PASSWORD),
                'use_ssl': OPENSEARCH_USE_SSL,
                'verify_certs': OPENSEARCH_VERIFY_CERTS
            })
        
        client = OpenSearch(**config)
        
        # Test connection with timeout
        info = client.info()
        connection_type = "localhost" if is_localhost else "remote"
        cluster_name = info.get('cluster_name', 'Unknown')
        print(f"✓ Connected to OpenSearch cluster ({connection_type}): {cluster_name}")
        return client
        
    except ConnectionError as e:
        print(f"✗ OpenSearch connection failed: {e}")
        return None
    except OpenSearchException as e:
        print(f"✗ OpenSearch error: {e}")
        return None
    except Exception as e:
        print(f"✗ Unexpected error connecting to OpenSearch: {e}")
        return None

def setup_logger(
    name: str = 'security-scanner', 
    level: int = logging.INFO, 
    use_opensearch: bool = True,
    console_format: Optional[str] = None
) -> logging.Logger:
    """
    Set up an optimized logger with console and optional OpenSearch handlers.
    
    Args:
        name (str): Logger name
        level (int): Logging level
        use_opensearch (bool): Whether to use OpenSearch handler
        console_format (str, optional): Custom console log format
        
    Returns:
        logging.Logger: Configured logger
    """
    logger = logging.getLogger(name)
    logger.setLevel(level)
    
    # Clear existing handlers to avoid duplicates
    if logger.handlers:
        logger.handlers.clear()
    
    # Prevent duplicate logging to parent loggers
    logger.propagate = False
    
    # Console handler with optimized formatting
    console_handler = logging.StreamHandler(sys.stdout)
    
    if console_format is None:
        console_format = '%(asctime)s | %(name)s | %(levelname)-8s | %(message)s'
    
    console_formatter = logging.Formatter(
        console_format,
        datefmt='%Y-%m-%d %H:%M:%S'
    )
    console_handler.setFormatter(console_formatter)
    console_handler.setLevel(level)
    logger.addHandler(console_handler)
    
    # OpenSearch handler if enabled and available
    if use_opensearch:
        opensearch_client = create_opensearch_client()
        if opensearch_client:
            opensearch_handler = OpenSearchHandler(
                opensearch_client, 
                OPENSEARCH_INDEX_PREFIX
            )
            opensearch_handler.setLevel(level)
            logger.addHandler(opensearch_handler)
            logger.info("✓ OpenSearch logging enabled")
            
            # Set up proper cleanup on exit
            import atexit
            atexit.register(opensearch_handler.close)
        else:
            logger.warning("⚠ OpenSearch logging disabled - connection failed")
    else:
        logger.info("ℹ OpenSearch logging disabled by configuration")
    
    return logger

def get_logger(name: str) -> logging.Logger:
    """Get or create a logger with the same configuration as the default logger."""
    return setup_logger(name, use_opensearch=False)  # Reuse existing OpenSearch connection

# Create default logger with optimized settings
logger = setup_logger()
