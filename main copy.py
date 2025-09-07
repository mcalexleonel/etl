from manager import ETLManager
from extractors import MorningstarExtractor
from transformers import PortfolioTransformer
from loaders import DatabaseLoader

class PortfolioPipeline:
    api_name = "PortfolioBreakdown"

    def __init__(self, access_code, db_name):
        self.extractor = MorningstarExtractor(access_code)
        self.transformer = PortfolioTransformer()
        self.loader = DatabaseLoader(db_name)

    def extract(self):
        return self.extractor.fetch(endpoint="portfolio", params={"format": "json"})

    def transform(self, raw):
        return self.transformer.transform(raw)

    def load(self, df):
        self.loader.load(df, "portfolio_breakdown")

pipelines = [PortfolioPipeline(access_code="XYZ", db_name="morningstar")]

etl = ETLManager(pipelines)
etl.run_all()