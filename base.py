from abc import ABCMeta

class PipelineMeta(ABCMeta):
    """Metaclase para asegurar que cada pipeline implemente extract, transform, load"""
    def __new__(cls, name, bases, attrs):
        required = ["extract", "transform", "load"]
        for method in required:
            if method not in attrs:
                raise TypeError(f"❌ La clase '{name}' debe implementar '{method}'")
        return super().__new__(cls, name, bases, attrs)


from utils import log_execution, retry

class BasePipeline(metaclass=PipelineMeta):
    """Clase base para todos los pipelines ETL"""
    api_name: str

    @log_execution
    @retry(max_attempts=3, delay=5)
    def extract(self, **kwargs):
        raise NotImplementedError

    @log_execution
    def transform(self, raw_data):
        raise NotImplementedError

    @log_execution
    def load(self, df):
        raise NotImplementedError