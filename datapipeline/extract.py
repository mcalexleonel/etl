
import os
import requests
from time import sleep
from datetime import datetime
import xml.etree.ElementTree as ET

class MorningstarExtractor:
    """Class to handle Morningstar API extractions"""

    def __init__(self):
        self.universe_id = os.getenv('MORNINGSTAR_UNIVERSE_ID')
        self.access_code = os.getenv('MORNINGSTAR_ACCESS_CODE')
        self.create_user = os.getenv('ETL_USER', 'system')

        # Define all API endpoints
        self.api_endpoints = {
            'PortfolioBreakdown_AUSSurveyedAssetAllocation': 
            f'https://api.morningstar.com/v2/service/mf/xcdofk4ryhnssn8a/universeid/{self.universe_id}?accesscode={self.access_code}',
            'PortfolioBreakdown_APRASurveryedAssetAllocation':
            f'https://api.morningstar.com/v2/service/mf/d94vh2yh89bldqn2/universeid/{self.universe_id}?accesscode={self.access_code}',
            'PortfolioBreakdown_AssetAllocationAUS':
            f'https://api.morningstar.com/v2/service/mf/f5uzah3oei5h4hk7/universeid/{self.universe_id}?accesscode={self.access_code}',

            'Fundamentals_FundshareClass':
            f'https://api.morningstar.com/v2/service/mf/bm2qlfjqd5kbvvan/universeid/{self.universe_id}?accesscode={self.access_code}',
            'Fundamentals_APRAInvestmentStrategy':
            f'https://api.morningstar.com/v2/service/mf/qad8igpnarxtew3a/universeid/{self.universe_id}?accesscode={self.access_code}',
            'Fundamentals_PlatformBasicInfo':
            f'https://api.morningstar.com/v2/service/mf/kjmkt40hdy374va0/universeid/{self.universe_id}?accesscode={self.access_code}',
            'Fundamentals_TargetStrategicAssetAllocation':
            f'https://api.morningstar.com/v2/service/mf/b190hnb9s62kygvb/universeid/{self.universe_id}?accesscode={self.access_code}',
            'Fundamentals_TradingExchangeSetailsV2':
            f'https://api.morningstar.com/v2/service/mf/xjvdajy7i3ettg5d/universeid/{self.universe_id}?accesscode={self.access_code}',

            'FeeAndExpenses_AnnualReportFees':
            f'https://api.morningstar.com/v2/service/mf/dzm4feqx2qvyavu0/universeid/{self.universe_id}?accesscode={self.access_code}',
            'FeeAndExpenses_AnnualReportFeesCategory':
            f'https://api.morningstar.com/v2/service/mf/hr7fasgid48dkhfx/universeid/{self.universe_id}?accesscode={self.access_code}',
            'FeeAndExpenses_AUSFinancialYearEndFeeV2':
            f'https://api.morningstar.com/v2/service/mf/mk3wb07g7wvdhbh4/universeid/{self.universe_id}?accesscode={self.access_code}',
            'FeeAndExpenses_AUSPDSFeeV2':
            f'https://api.morningstar.com/v2/service/mf/mar7exwyi89ydv69/universeid/{self.universe_id}?accesscode={self.access_code}',
            'FeeAndExpenses_ProspectusFee':
            f'https://api.morningstar.com/v2/service/mf/wp9qoxwb0ajyqeut/universeid/{self.universe_id}?accesscode={self.access_code}',

            'RiskAndMeasures_RiskMeasures':
            f'https://api.morningstar.com/v2/service/mf/hsllubqsrlxnmm1r/universeid/{self.universe_id}?accesscode={self.access_code}',
            'RiskAndMeasures_RiskMeasuresCategory':
            f'https://api.morningstar.com/v2/service/mf/cg8gqiu5bqkdslkc/universeid/{self.universe_id}?accesscode={self.access_code}',
            'RiskAndMeasures_RiskMeasures_BroadassetClassCategory':
            f'https://api.morningstar.com/v2/service/mf/zu3el8mj9s5w7782/universeid/{self.universe_id}?accesscode={self.access_code}',
            'RiskAndMeasures_RelativeRiskMeasures_BroadassetClass':
            f'https://api.morningstar.com/v2/service/mf/gaflz0v2ifcnmeed/universeid/{self.universe_id}?accesscode={self.access_code}',
            'RiskAndMeasures_MPTStatistics':
            f'https://api.morningstar.com/v2/service/mf/hzfpl78jl832z1tb/universeid/{self.universe_id}?accesscode={self.access_code}',

            'TrainingMonthEndPerformance_TrainingTotalReturns':
            f'https://api.morningstar.com/v2/service/mf/wluwepialx87jocx/universeid/{self.universe_id}?accesscode={self.access_code}',
            'TrainingMonthEndPerformance_TrainingTotalReturnsCategory':
            f'https://api.morningstar.com/v2/service/mf/j6hyzx2fvkxtx4h2/universeid/{self.universe_id}?accesscode={self.access_code}',
            'TrainingMonthEndPerformance_TrainingTotalReturnsBestFitIndex':
            f'https://api.morningstar.com/v2/service/mf/iuxuxyqlhlz65v8a/universeid/{self.universe_id}?accesscode={self.access_code}',
        }

    @staticmethod
    def extract_api(api_endpoints, api_name: str):
        if api_name not in api_endpoints:
            options = "\n  - ".join(api_endpoints.keys())
            raise ValueError(f"No API with name '{api_name}'. Options are:\n  - {options}")

        response = requests.get(api_endpoints[api_name])
        response.raise_for_status()
        return response

    def extract(self, api_name: str, time_backoff: int = 10):
        """
        Extract data from Morningstar and log the result
        Returns:
            di_roots: dict of parsed XML roots
            success: bool
        """
        try:
            response = self.extract_api(self.api_endpoints, api_name)
            root = ET.fromstring(response.content)

            log_record = {
                'reload_datetime': datetime.now(),
                'success': True,
                'error_description': 'Extraction completed',
                'create_user': self.create_user
            }

        except Exception as e:
            print(f"❌ Error extracting {api_name}: {e}")
            log_record = {

                'reload_datetime': datetime.now(),
                'success': False,
                'error_description': str(e),
                'create_user': self.create_user
            }
            sleep(time_backoff)

        return root, log_record

