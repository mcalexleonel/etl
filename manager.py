from utils import log_execution

class ETLManager:
    """Orquesta la ejecución de todos los pipelines"""
    def __init__(self, pipelines):
        self.pipelines = pipelines

    @log_execution
    def run_all(self):
        for pipeline in self.pipelines:
            raw = pipeline.extract()
            df = pipeline.transform(raw)
            pipeline.load(df)