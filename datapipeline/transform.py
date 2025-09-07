"""
Padua Solutions | Sydney, Australia
Morningstar ETL Pipeline - Transform Class
Version: 1.1 | Date: 27 August 2025
Author: Alex Martinez
"""
import os
import pandas as pd
from datetime import datetime
from functools import wraps

import utils

def output_format(format_type="dataframe"):
    """
    Decorador para definir el formato de salida de las funciones:
    - "dataframe": devuelve siempre una lista de DataFrames
    - "json": devuelve siempre una lista de JSON
    """
    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            result = func(*args, **kwargs)

            # Caso 1: Un solo DataFrame
            if isinstance(result, pd.DataFrame):
                return [result] if format_type.lower() != "json" else [result.to_json(orient="records", date_format="iso")]

            # Caso 2: Tupla de DataFrames
            if isinstance(result, tuple) and all(isinstance(r, pd.DataFrame) for r in result):
                return (
                    list(result) if format_type.lower() != "json"
                    else [r.to_json(orient="records", date_format="iso") for r in result]
                )

            # Caso 3: Cualquier otro tipo de dato, lo envolvemos en una lista
            return [result]

        return wrapper
    return decorator


class MorningstarTransformer:

    def __init__(self):
        self.username = os.getenv('ETL_USER')

    # ------------------------------
    # Portfolio Data
    # ------------------------------
    def PortfolioBreakdown_AUSSurveyedAssetAllocation(self,root):
        """
        """
        data_list = []

        for data in root.findall('data'):
            mstarid = data.get('_id')
            api = data.find('api')
            if api is not None and len(api) > 0:
                allocations = {}
                effective_date = None
                for element in api:
                    if element.tag == 'ASAA-AUSSurveyedAssetAllocation':
                        asset_type = element.find('Type').text
                        value = float(element.find('Value').text)
                        allocations[asset_type] = allocations.get(asset_type, 0) + value
                    elif element.tag == 'ASAA-EffectiveDate':
                        effective_date = element.text
                if allocations:
                    row = {'mstarid': mstarid, 'effective_date': effective_date, **allocations}
                    data_list.append(row)

        df = pd.DataFrame(data_list)
        frames = []
        for col in df.columns[2:]:
            dftemp = df[['mstarid', 'effective_date', col]].copy()
            dftemp.columns = ['mstar_id', 'effective_date', 'value']
            dftemp = dftemp[~dftemp['value'].isna()].reset_index(drop=True)
            dftemp['asset_allocation'] = col
            frames.append(dftemp)

        dfAPI = pd.concat(frames).reset_index(drop=True)
        dfAPI = utils.ConvertStringsColumns(dfAPI, dfAPI.columns.to_list())
        dfAPI['effective_date'] = pd.to_datetime(dfAPI['effective_date'], errors='coerce')
        dfAPI['mstar_active'] = True
        dfAPI['create_user'] = self.username
        dfAPI['create_datetime'] = datetime.now()
        dfAPI['update_datetime'] = datetime.now()

        return dfAPI
    
    def PortfolioBreakdown_APRASurveryedAssetAllocation(self, root):
        """
        """
        rows = []
        for data_node in root.findall("data"):
            mstar_id = data_node.attrib.get('_id')
            api_node = data_node.find('api')
            if api_node is None or not list(api_node):
                continue
            survey_date = api_node.findtext('AAAPRA-SurveyEffectiveDate', default=None)
            for element in api_node:
                tag = element.tag
                if tag == 'AAAPRA-SurveyEffectiveDate':
                    continue
                allocation_type = tag.replace('AAAPRA-', '')
                asset_type = element.findtext('Type')
                value = element.findtext('Value')
                rows.append({
                    'mstar_id': mstar_id,
                    'api_category': allocation_type,
                    'asset_allocation': asset_type,
                    'value': float(value) if value is not None else None,
                    "effective_date": survey_date
                })

        df = pd.DataFrame(rows)
        df = df[df['value'] != 0].reset_index(drop=True)
        df = utils.ConvertStringsColumns(df, df.columns.to_list())
        df['effective_date'] = pd.to_datetime(df['effective_date'], errors='coerce')
        df['mstar_active'] = True
        df['create_user'] = self.username
        df['create_datetime'] = datetime.now()
        df['update_datetime'] = datetime.now()
        return df
    
    def PortfolioBreakdown_AssetAllocationAUS(self, root):
        """
        """
        data_list = []
        for data_element in root.findall('data'):
            mstar_id = data_element.get('_id')
            api_element = data_element.find('api')
            if len(api_element) == 0:
                continue
            fund_data = {'mstar_id': mstar_id}
            portfolio_date = api_element.find('AAA-PortfolioDate')
            if portfolio_date is not None:
                fund_data['PortfolioDate'] = portfolio_date.text
            for child in api_element:
                if child.tag.startswith('AAA-') and child.tag.endswith('Net') and child.tag != 'AAA-PortfolioDate':
                    clean_tag = child.tag[4:-3]
                    fund_data[clean_tag] = child.text
            data_list.append(fund_data)

        df = pd.DataFrame(data_list)
        numeric_cols = df.columns.difference(['mstar_id','PortfolioDate'])
        df[numeric_cols] = df[numeric_cols].apply(pd.to_numeric, errors='coerce')
        frames = []
        for col in df.columns[2:]:
            dftemp = df[['mstar_id', 'PortfolioDate', col]].copy()
            dftemp.columns = ['mstar_id', 'effective_date','value']
            dftemp = dftemp[~dftemp['value'].isna()].reset_index(drop=True)
            dftemp['asset_allocation'] = col
            frames.append(dftemp)

        dfAPI = pd.concat(frames).reset_index(drop=True)
        dfAPI = dfAPI[dfAPI['value'] != 0].reset_index(drop=True)
        dfAPI = utils.ConvertStringsColumns(dfAPI, dfAPI.columns.to_list())
        dfAPI['effective_date'] = pd.to_datetime(dfAPI['effective_date'], errors='coerce')
        dfAPI['mstar_active'] = True
        dfAPI['create_user'] = self.username
        dfAPI['create_datetime'] = datetime.now()
        dfAPI['update_datetime'] = datetime.now()
        return dfAPI

    # ------------------------------
    # Fundamentals
    # ------------------------------
    def Fundamentals_FundshareClass(self, root):
        """
        """
        records = []
        for data in root.findall('data'):
            api = data.find('api')
            record = {'mstar_id': data.get('_id')}
            for child in api:
                if child.tag in ['FSCBI-GlobalFundReports', 'FSCBI-MultilingualNames']:
                    record[f"{child.tag}-count"] = len(child)
                else:
                    record[child.tag] = child.text
            records.append(record)
        df = pd.DataFrame(records)
        cols = [col.replace('FSCBI-','').replace('-','_') for col in df.columns.to_list()]
        df.columns = cols
        df = df.drop(columns=['MStarID'])
        ls_tags = ['ID','PDS','ISIN','AUS','APIR','WKN','AMF','MEX', 'UK','VALOR','ARSN','ABN','ISO']
        df = utils.FixCols_postgress(df,ls_tags)
        df = df.fillna('')
        df = utils.ConvertStringsColumns(df, df.columns.to_list())
        df = utils.TransformColumnsToObjects(df)
        df['mstar_active'] = True
        df['create_user'] = self.username
        df['create_datetime'] = datetime.now()
        df['update_datetime'] = datetime.now()
        return df
    
    def Fundamentals_APRAInvestmentStrategy(self, root):
        """
        """
        allocation_records = []
        hedge_fund_records = []

        # Iterate through each data element
        for data in root.findall('data'):
            mstar_id = data.get('_id')
            api = data.find('api')
            if api is None:
                continue
            
            # Handle Asset Allocation records
            allocations = api.findall('APRAS-APRAStrategyAssetAllocation')
            if allocations:
                start_date = api.findtext('APRAS-StartDate')
                for alloc in allocations:
                    # Safely handle missing values
                    value_text = alloc.findtext('Value')
                    hedging_text = alloc.findtext('HedgingRatio')
                    lower_limit = alloc.findtext('LowerLimit')
                    upper_limit = alloc.findtext('UpperLimit')
                    
                    record = {
                        'mstar_id': mstar_id,
                        'api_id': api.get('_id'),
                        'start_date': start_date,
                        'type': alloc.findtext('Type'),
                        'value': value_text,
                        'hedging_ratio': hedging_text,
                        'lower_limit': lower_limit,
                        'upper_limit': upper_limit,
                    }
                    allocation_records.append(record)
            
            # Handle Hedge Fund attributes
            hedge_fund = api.findtext('APRAS-PrimaryHedgeFund')
            if hedge_fund is not None:
                record = {
                    'mstar_id': mstar_id,
                    'api_id': api.get('_id'),
                    'primary_hedge_fund': hedge_fund,
                    'primary_holding_period': api.findtext('APRAS-PrimaryHoldingPeriod'),
                    'primary_instrument': api.findtext('APRAS-PrimaryInstrument'),
                    'primary_investment_strategy': api.findtext('APRAS-PrimaryInvestmentStrategy'),
                    'primary_investment_style': api.findtext('APRAS-PrimaryInvestmentStyle'),
                    'primary_market_exposure': api.findtext('APRAS-PrimaryMarketExposure'),
                    'primary_trading_strategy': api.findtext('APRAS-PrimaryTradingStrategy')
                }
                hedge_fund_records.append(record)

        # Create DataFrames
        df_allocations = pd.DataFrame(allocation_records) if allocation_records else pd.DataFrame()
        df_allocations = utils.TransformColumnsToObjects(df_allocations)
        df_allocations['mstar_active']=True  
        df_allocations['create_user'] = self.username
        df_allocations['create_datetime'] = datetime.now()
        df_allocations['update_datetime'] = datetime.now()

        df_hedge_funds = pd.DataFrame(hedge_fund_records) if hedge_fund_records else pd.DataFrame()
        df_hedge_funds = utils.TransformColumnsToObjects(df_hedge_funds)
        df_hedge_funds['mstar_active']=True  
        df_hedge_funds['create_user'] = self.username
        df_hedge_funds['create_datetime'] = datetime.now()
        df_hedge_funds['update_datetime'] = datetime.now()
        
        return df_allocations, df_hedge_funds
    
    def Fundamentals_PlatformBasicInfo(self, root):
        """
        Parse XML content with platform information into a pandas DataFrame.
        
        Args:
            xml_content (str): XML string content
            
        Returns:
            pd.DataFrame: DataFrame containing all platform information
        """
        records = []
        
        for data in root.findall('data'):
            mstar_id = data.get('_id')
            api = data.find('api')
            if api is None:
                continue
            api_id = api.get('_id')
        
            for platform in api.findall('PBI-PlatformBasic'):
                platform_id = platform.findtext('PlatformId')
                if platform_id is None:
                    continue  
                record = {
                    'mstar_id': mstar_id,
                    'api_id': api_id,
                    'platform_id': platform_id,
                    'platform_company_id': platform.findtext('PlatformCompanyId'),
                    'platform_name': platform.findtext('PlatformName'),
                    'platform_short_name': platform.findtext('PlatformShortName'),
                    'platform_currency_id': platform.findtext('PlatformCurrencyId'),
                    'platform_currency': platform.findtext('PlatformCurrency'),
                    'platform_type': platform.findtext('PlatformType')
                }
                records.append(record)
        
        df = pd.DataFrame(records)
        df = df.replace('', None)
        df = df[~df[df.columns.to_list()[1:]].isna().all(axis=1)].reset_index(drop=True)
        df = utils.TransformColumnsToObjects(df)
        df['mstar_active']=True  
        df['create_user'] = self.username
        df['create_datetime'] = datetime.now()
        df['update_datetime'] = datetime.now()
        
        return df
    
    def Fundamentals_TargetStrategicAssetAllocation(self, root):
        """
        Parse XML content with platform information into a pandas DataFrame.
        
        Args:
            xml_content (str): XML string content
            
        Returns:
            pd.DataFrame: DataFrame containing all platform information
        """
        
        records = []
        
        for data in root.findall('data'):
            mstar_id = data.get('_id')  # e.g. "F0AUS06ZA0"
            api = data.find('api')
            if api is None:
                continue
            eff_date = api.findtext('TAA-TargetStrategicAssetAllocationEffectiveDate')
            for br in api.findall('TAA-TargetStrategicAssetAllocationBreakdown'):
                rec = {
                    'mstar_id':          mstar_id,
                    'type':              br.findtext('Type'),
                    'lower_limit':       br.findtext('LowerLimit'),
                    'upper_limit':       br.findtext('UpperLimit'),
                    'effective_date':    eff_date,
                }
                records.append(rec)
        df = pd.DataFrame(records)
        df = df[~df[df.columns.to_list()[1:]].isna().all(axis=1)].reset_index(drop=True)
        df = utils.TransformColumnsToObjects(df)
        df['mstar_active']=True  
        df['create_user'] = self.username
        df['create_datetime'] = datetime.now()
        df['update_datetime'] = datetime.now()
        
        return df
    
    def Fundamentals_TradingExchangeSetailsV2(self, root):
        """
        Parse XML content with trading exchange information into a pandas DataFrame.
        
        Args:
            xml_content (str): XML string content
            
        Returns:
            pd.DataFrame: DataFrame containing all trading exchange information
        """
        records = []
        
        for data in root.findall('data'):
            mstar_id = data.get('_id')
            api = data.find('api')
            if api is None:
                continue
            api_id = api.get('_id')
            # Process each trading exchange
            exchanges = api.find('TEIV2-TradingExchanges')
            if exchanges is None:
                continue
            for exchange in exchanges.findall('TradingExchange'):
                record = {
                    'mstar_id': mstar_id,
                    'api_id': api_id,
                    'exchange_id': exchange.findtext('ExchangeID'),
                    'exchange_name': exchange.findtext('ExchangeName'),
                    'date': exchange.findtext('Date'),
                    'trading_symbol': exchange.findtext('TradingSymbol'),
                    'is_primary_exchange': exchange.findtext('IsPrimaryExchange'),
                    'performance_id': exchange.findtext('PerformanceId'),
                    'currency_id': exchange.findtext('CurrencyId'),
                    'currency': exchange.findtext('Currency'),
                    'is_base_currency': exchange.findtext('IsBaseCurrency')
                }
                records.append(record)
        df = pd.DataFrame(records)
        bool_cols = ['is_primary_exchange', 'is_base_currency']
        for col in bool_cols:
            df[col] = df[col].str.lower() == 'true'
        if 'date' in df.columns:
            df['date'] = pd.to_datetime(df['date'])
        df = df[~df[df.columns.to_list()[1:]].isna().all(axis=1)].reset_index(drop=True)
        
        df['mstar_active']=True  
        df['create_user'] = self.username
        df['create_datetime'] = datetime.now()
        df['update_datetime'] = datetime.now()
        
        return df

    # ------------------------------
    # FeeAndExpenses
    # ------------------------------
    def FeeAndExpenses_AnnualReportFees(self, root):
        """
        Parse XML content with annual report information into a pandas DataFrame.
        
        Args:
            xml_content (str): XML string content
            
        Returns:
            pd.DataFrame: DataFrame containing all annual report information
        """
        records = []
        
        for data in root.findall('data'):
            mstar_id = data.get('_id')
            api = data.find('api')
            if api is None:
                continue
            api_id = api.get('_id')
            record = {
                'mstar_id': mstar_id,
                'api_id': api_id
            }
            report_date = api.findtext('ARF-AnnualReportDate')
            if report_date is not None:
                record['annual_report_date'] = report_date
                record['annual_report_performance_fee'] = api.findtext('ARF-AnnualReportPerformanceFee')
                record['indirect_cost_ratio'] = api.findtext('ARF-IndirectCostRatio')
                record['indirect_cost_include_performance_fee'] = api.findtext('ARF-IsIndirectCostIncludePerformanceFee')
                record['indirect_cost_ratio_estimated'] = api.findtext('ARF-IsIndirectCostRatioEstimated')
                records.append(record)

        df = pd.DataFrame(records)

        if not df.empty:
            if 'annual_report_date' in df.columns:
                df['annual_report_date'] = pd.to_datetime(df['annual_report_date'])
            
            num_cols = ['annual_report_performance_fee', 'indirect_cost_ratio']
            for col in num_cols:
                if col in df.columns:
                    df[col] = pd.to_numeric(df[col], errors='coerce')
            
            bool_cols = ['indirect_cost_include_performance_fee', 'indirect_cost_ratio_estimated']
            for col in bool_cols:
                if col in df.columns:
                    df[col] = df[col].str.lower() == 'true'

        df = df[~df[df.columns.to_list()[1:]].isna().all(axis=1)].reset_index(drop=True)
        df['mstar_active']=True  
        df['create_user'] = self.username
        df['create_datetime'] = datetime.now()
        df['update_datetime'] = datetime.now()
        
        return df
    
    def FeeAndExpenses_AnnualReportFeesCategory(self, root):
        """
        Parse XML content with annual report information into a pandas DataFrame.
        
        Args:
            xml_content (str): XML string content
            
        Returns:
            pd.DataFrame: DataFrame containing all annual report information
        """
        records = []

        for data in root.findall(".//data"):
            entry = {
                "mstar_id": data.attrib.get("_id"),
            }
            api = data.find("api")
            if api is not None:
                report_date = api.find("ARF-CategoryAnnualReportDate")
                if report_date is not None:
                    entry["category_annual_report_date"] = report_date.text 
                else:
                    continue
            records.append(entry)

        df = pd.DataFrame(records)
        df['mstar_active']=True  
        df['create_user'] = self.username
        df['create_datetime'] = datetime.now()
        df['update_datetime'] = datetime.now()
        
        return df
    
    def FeeAndExpenses_AUSFinancialYearEndFeeV2(self, root):
        """
        Parse XML content with financial year end fee information into a pandas DataFrame.
        
        Args:
            xml_content (str): XML string content
            
        Returns:
            pd.DataFrame: DataFrame containing all financial fee information
        """

        records = []

        di_fields = {
            'AFYEF-AdministrationFeeEstimate': 'administration_fee_estimate',
            'AFYEF-BorrowingCosts': 'borrowing_costs',
            'AFYEF-ExplicitCostsexclPropertyStampDuty': 'explicit_costsexcl_property_stamp_duty',
            'AFYEF-InterposedVehiclePerformanceFeeCostLastFY': 'interposed_vehicle_performance_fee_cost_last_fy',
            'AFYEF-InvestmentCostsOther': 'investment_costs_other',
            'AFYEF-InvestmentManageFeesAndCostsLastFYEstimate': 'investment_manage_fees_and_costs_last_fy_estimate',
            'AFYEF-InvestmentManagementFeesAndCostsLastFY': 'investment_management_fees_and_costs_last_fy',
            'AFYEF-InvestmentManagementFeesInterposedVehicle': 'investment_management_fees_interposed_vehicle',
            'AFYEF-InvestmentManagementFeesLastFY': 'investment_management_fees_last_fy',
            'AFYEF-InvestmentManagementOTCDerivativeCosts': 'investment_management_otc_derivative_costs',
            'AFYEF-MorningstarTotalCostRatioFY': 'morningstar_total_cost_ratio_fy',
            'AFYEF-NetPropertyOperatingCosts': 'net_property_operating_costs',
            'AFYEF-OTCDerivativeCostsTandOcosts': 'otc_derivative_costs_tand_o_costs',
            'AFYEF-OtherCostsTandOcosts': 'other_costs_tand_o_costs',
            'AFYEF-PerformanceFeeCostsLastFY': 'performance_fee_costs_last_fy',
            'AFYEF-PropertyStampDuty': 'property_stamp_duty',
            'AFYEF-RecoveredExpenses': 'recovered_expenses',
            'AFYEF-SuperOTCDerivativeCosts': 'super_otc_derivative_costs',
            'AFYEF-TotalAnnualDollarBasedChargesLastFY': 'total_annual_dollar_based_charges_last_fy',
            'AFYEF-TotalCostExRecoveredCosts': 'total_cost_ex_recovered_costs',
            'AFYEF-TotalCostsIncRecoveredCosts': 'total_costs_inc_recovered_costs',
            'AFYEF-TotalCostsRecoveredViaSpread': 'total_costs_recovered_via_spread',
            'AFYEF-TransactionalOperationalCostEstimate': 'transactional_operational_cost_estimate',
        }        

        for data in root.findall('data'):
            mstar_id = data.get('_id')
            api = data.find('api')
            if api is None:
                continue
            api_id = api.get('_id')
            record = {
                'mstar_id': mstar_id,
                'api_id': api_id
            }
            if api.find('*') is not None:
                fee_date = api.findtext('AFYEF-FinancialYearEndFeesDate')
                if fee_date is not None:
                    record['financial_year_end_date'] = fee_date
                    for key in di_fields.keys():
                        element_name = di_fields[key]
                        record[element_name] = api.findtext(key)
                    records.append(record)
        df = pd.DataFrame(records)
        if not df.empty:
            if 'financial_year_end_date' in df.columns:
                df['financial_year_end_date'] = pd.to_datetime(df['financial_year_end_date'])
            numeric_fields = [
                'borrowing_costs', 'explicit_costsexcl_property_stamp_duty',
                'interposed_vehicle_performance_fee_cost_last_fy', 'investment_costs_other',
                'investment_management_fees_and_costs_last_fy',
                'investment_management_fees_interposed_vehicle',
                'investment_management_fees_last_fy',
                'investment_management_otc_derivative_costs',
                'morningstar_total_cost_ratio_fy', 'net_property_operating_costs',
                'otc_derivative_costs_tand_o_costs', 'other_costs_tand_o_costs',
                'performance_fee_costs_last_fy', 'property_stamp_duty',
                'recovered_expenses', 'super_otc_derivative_costs',
                'total_annual_dollar_based_charges_last_fy',
                'total_cost_ex_recovered_costs', 'total_costs_inc_recovered_costs',
                'total_costs_recovered_via_spread'
            ]
            for field in numeric_fields:
                if field in df.columns:
                    df[field] = pd.to_numeric(df[field], errors='coerce')
            bool_fields = [
                'administration_fee_estimate',
                'investment_manage_fees_and_costs_last_fy_estimate',
                'transactional_operational_cost_estimate'
            ]
            for field in bool_fields:
                if field in df.columns:
                    df[field] = df[field].str.lower() == 'true'
        df = df[~df[df.columns.to_list()[1:]].isna().all(axis=1)].reset_index(drop=True)
        df['mstar_active']=True  
        df['create_user'] = self.username
        df['create_datetime'] = datetime.now()
        df['update_datetime'] = datetime.now()
        return df
    
    def FeeAndExpenses_AUSPDSFeeV2(self, root):
        """
        Parse XML content with financial year end fee information into a pandas DataFrame.
        
        Args:
            xml_content (str): XML string content
            
        Returns:
            pd.DataFrame: DataFrame containing all financial fee information
        """
        data_list = []

        for data_element in root.findall('data'):
            record = {}
            record['mstar_id'] = data_element.attrib.get('_id')
            api_element = data_element.find('api')
            if api_element is not None:
                for child in api_element:
                    tag_name = child.tag.replace('APF-','')
                    record[tag_name] = child.text
            data_list.append(record)
        df = pd.DataFrame(data_list)
        df = df[~df[df.columns.to_list()[1:]].isna().all(axis=1)].reset_index(drop=True)
        ls_tags = ['PDS','ISIN','AUS','APIR','WKN','AMF','MEX','UK','VALOR','ARSN','ABN','ISO']
        df = utils.FixCols_postgress(df,ls_tags)
        df = df.fillna('')
        df['mstar_active']=True  
        df['create_user'] = self.username
        df['create_datetime'] = datetime.now()
        df['update_datetime'] = datetime.now()
        return df
    
    def FeeAndExpenses_ProspectusFee(self, root):
        """
        Parse XML content with financial year end fee information into a pandas DataFrame.
        
        Args:
            xml_content (str): XML string content
            
        Returns:
            pd.DataFrame: DataFrame containing all financial fee information
        """
        data_list = []

        for data_element in root.findall('data'):
            record = {}
            record['mstar_id'] = data_element.attrib.get('_id')
            api_element = data_element.find('api')
            if api_element is not None:
                for child in api_element:
                    tag = child.tag.replace('PF-', '')  # Remove 'PF-' prefix
                    record[tag] = child.text
            data_list.append(record)

        df = pd.DataFrame(data_list)
        ls_tags = ['ID']
        df = utils.FixCols_postgress(df,ls_tags)
        df = df.fillna('')
        df = utils.ConvertStringsColumns(df, df.columns.to_list())

        df['mstar_active']=True  
        df['create_user'] = self.username
        df['create_datetime'] = datetime.now()
        df['update_datetime'] = datetime.now()
        
        return df

    # ------------------------------
    # RiskAndMeasures
    # ------------------------------
    def RiskAndMeasures_RiskMeasures(self, root):
        """
        Parse XML content with financial year end fee information into a pandas DataFrame.
        
        Args:
            xml_content (str): XML string content
            
        Returns:
            pd.DataFrame: DataFrame containing all financial fee information
        """
        data_list = []
        for data_element in root.findall('data'):
            record = {}
            record['mstar_id'] = data_element.attrib.get('_id')
            api_element = data_element.find('api')
            if api_element is not None:
                end_date = api_element.find('RM-EndDate')
                if end_date is not None:
                    record['end_date'] = end_date.text
                risk_currency = api_element.find('RM-RiskCurrency')
                if risk_currency is not None:
                    record['risk_currency'] = risk_currency.text
                time_periods = ['1Yr', '3Yr', '5Yr', '10Yr', '15Yr', '20Yr']
                metrics = ['Kurtosis', 'MaxDrawdown', 'Mean', 'SharpeRatio', 'Skewness', 'SortinoRatio', 'StdDev']
                
                for period in time_periods:
                    for metric in metrics:
                        element = api_element.find(f'RM-{metric}{period}')
                        if element is not None:
                            record[f'{utils.camel_to_snake(metric)}_{period.lower()}'] = element.text
                
                metrics = [utils.camel_to_snake(metric) for metric in metrics]
            data_list.append(record)
        df = pd.DataFrame(data_list)
        
        
        df = df.fillna('')
        numeric_cols = [col for col in df.columns if any(metric in col for metric in metrics)]
        for col in numeric_cols:
            df[col] = pd.to_numeric(df[col], errors='coerce')
            df[col] = df[col].fillna(0) 

        df['mstar_active']=True  
        df['create_user'] = self.username
        df['create_datetime'] = datetime.now()
        df['update_datetime'] = datetime.now()
        
        return df
    
    def RiskAndMeasures_RiskMeasuresCategory(self, root):
        """
        Parse XML content with financial year end fee information into a pandas DataFrame.
        
        Args:
            xml_content (str): XML string content
            
        Returns:
            pd.DataFrame: DataFrame containing all financial fee information
        """
        data_list = []

        metrics = ['Kurtosis', 'Mean', 'SharpeRatio', 'Skewness', 'SortinoRatio', 'StdDev']
        time_periods = ['1Yr', '3Yr', '5Yr', '10Yr', '15Yr', '20Yr']

        for data_element in root.findall('data'):
            record = {}
            record['mstar_id'] = data_element.attrib.get('_id')
            api_element = data_element.find('api')
            if api_element is not None:
                # Extract all category risk metrics
                for metric in metrics:
                    for period in time_periods:
                        element = api_element.find(f'RM-Category{metric}{period}')
                        if element is not None:
                            record[f'{utils.camel_to_snake(metric)}_{period.lower()}'] = element.text
                
                metrics = [utils.camel_to_snake(metric) for metric in metrics]
            data_list.append(record)
        df = pd.DataFrame(data_list)
        numeric_cols = [col for col in df.columns if any(metric in col for metric in metrics)]
        for col in numeric_cols:
            df[col] = pd.to_numeric(df[col], errors='coerce')
        id_cols = ['mstar_id']
        metric_cols = sorted([col for col in df.columns if col not in id_cols])
        df = df[id_cols + metric_cols]
        df['mstar_active']=True  
        df['create_user'] = self.username
        df['create_datetime'] = datetime.now()
        df['update_datetime'] = datetime.now()
        return df

    def RiskAndMeasures_RiskMeasures_BroadassetClassCategory(self, root):
        """
        Parse XML content with financial year end fee information into a pandas DataFrame.
        
        Args:
            xml_content (str): XML string content
            
        Returns:
            pd.DataFrame: DataFrame containing all financial fee information
        """
        data_list = []

        metrics = ['Alpha', 'BattingAverage', 'Beta', 'CaptureRatioDownside', 
                'CaptureRatioUpside', 'Correlation', 'InformationRatio', 
                'Rsquared', 'TrackingError', 'TreynorRatio']
        time_periods = ['1Yr', '3Yr', '5Yr', '10Yr', '15Yr', '20Yr']

        for data_element in root.findall('data'):
            record = {}
            record['mstar_id'] = data_element.attrib.get('_id')

            api_element = data_element.find('api')
            if api_element is not None:
                end_date = api_element.find('RMBAC-CategoryEndDate')
                if end_date is not None:
                    record['end_date'] = end_date.text
                index_id = api_element.find('RMBAC-CategoryIndexID')
                if index_id is not None:
                    record['index_id'] = index_id.text
                index_name = api_element.find('RMBAC-CategoryIndexName')
                if index_name is not None:
                    record['index_name'] = index_name.text
                for metric in metrics:
                    for period in time_periods:
                        element = api_element.find(f'RMBAC-Category{metric}{period}')
                        if element is not None:
                            record[f'{utils.camel_to_snake(metric)}_{period.lower()}'] = element.text
                metrics = [utils.camel_to_snake(metric) for metric in metrics]

            data_list.append(record)
        df = pd.DataFrame(data_list)
        numeric_cols = [col for col in df.columns if any(metric in col for metric in metrics)]
        for col in numeric_cols:
            df[col] = pd.to_numeric(df[col], errors='coerce')
        if 'end_date' in df.columns:
            df['end_date'] = pd.to_datetime(df['end_date'], errors='coerce')
        df = df[~df[df.columns.to_list()[1:]].isna().all(axis=1)].reset_index(drop=True)
        new_cols = [utils.camel_to_snake(col) for col in df.columns]
        df.columns = new_cols
        df['mstar_active']=True  
        df['create_user'] = self.username
        df['create_datetime'] = datetime.now()
        df['update_datetime'] = datetime.now()
        return df
    
    def RiskAndMeasures_RelativeRiskMeasures_BroadassetClass(self, root):
        """
        Parse XML content with financial year end fee information into a pandas DataFrame.
        
        Args:
            xml_content (str): XML string content
            
        Returns:
            pd.DataFrame: DataFrame containing all financial fee information
        """

        fund_data = []

        # Iterate through each fund in the XML
        for fund in root.findall('data'):
            mstar_id = fund.get('_id')
            api = fund.find('api')
            
            # Skip if no api data
            if api is None:
                continue
                
            # Initialize a dictionary for this fund's data
            fund_dict = {'mstar_id': mstar_id}
            
            # Extract all metrics from the api element
            for metric in api:
                # Remove 'RMBAC-' prefix from metric names
                metric_name = metric.tag.replace('RMBAC-', '')
                fund_dict[metric_name] = metric.text
            
            # Add to our list
            fund_data.append(fund_dict)
        # Convert to DataFrame
        df = pd.DataFrame(fund_data)
        # Convert numeric columns from strings to appropriate numeric types
        numeric_cols = [col for col in df.columns if col not in ['mstar_id', 'IndexID', 'index_name', 'EndDate']]
        df[numeric_cols] = df[numeric_cols].apply(pd.to_numeric, errors='coerce')
        # Check if all specified columns in a DataFrame contain only NA/NaN values.
        df = df[~df[df.columns.to_list()[1:]].isna().all(axis=1)].reset_index(drop=True)
        ls_tags = ['ID', '10Yr', '15Yr', '20Yr','1Yr', '3Yr', '5Yr']
        df = utils.FixCols_postgress(df.copy(),ls_tags)
        df['mstar_active']=True  
        df['create_user'] = self.username
        df['create_datetime'] = datetime.now()
        df['update_datetime'] = datetime.now()
        return df
    
    def RiskAndMeasures_MPTStatistics(self, root):

        fund_data = []

        for fund in root.findall('data'):
            mstar_id = fund.get('_id')
            api = fund.find('api')
            if api is None:
                continue
            fund_dict = {'mstar_id': mstar_id}
            for metric in api:
                metric_name = metric.tag.replace('t_t_r-_', '')
                fund_dict[metric_name] = metric.text
            fund_data.append(fund_dict)
        df = pd.DataFrame(fund_data)
        df.columns = [col.replace('MPTPI-', '') for col in df.columns]
        ls_tags = ['ID','15Yr','20Yr','10Yr','1Yr','2Yr','3Yr','4Yr','5Yr','6Yr','7Yr','8Yr','9Yr','1Mth','2Mth','3Mth','4Mth','5Mth','6Mth','7Mth','8Mth','9Mth','YTD']
        df = utils.FixCols_postgress(df.copy(),ls_tags)
        numeric_cols = [ col for col in df.columns if 'yr' in col]
        for col in numeric_cols:
            df[col] = pd.to_numeric(df[col], errors='coerce')
        if 'end_date' in df.columns:
            df['end_date'] = pd.to_datetime(df['end_date'], errors='coerce')
        df['mstar_active']=True  
        df['create_user'] = self.username
        df['create_datetime'] = datetime.now()
        df['update_datetime'] = datetime.now()
        return df
    
    # ------------------------------
    # TrainingMonthEndPerformance
    # ------------------------------  
    def TrainingMonthEndPerformance_TrainingTotalReturns(self, root):
        fund_data = []
        all_columns = set()
        for fund in root.findall('data'):
            api = fund.find('api')
            if api is not None:
                for metric in api:
                    all_columns.add(metric.tag.replace('TTR-', ''))
            ppi = fund.find('ProspectusPrimaryIndex')
            if ppi is not None:
                for metric in ppi:
                    all_columns.add(f"PPI_{metric.tag.replace('ProspectusPrimaryIndex', '')}")
        all_columns = sorted(all_columns)
        for fund in root.findall('data'):
            mstar_id = fund.get('_id')
            fund_dict = {'mstar_id': mstar_id}
            api = fund.find('api')
            if api is not None:
                for metric in api:
                    metric_name = metric.tag.replace('TTR-', '')
                    fund_dict[metric_name] = metric.text
            ppi = fund.find('ProspectusPrimaryIndex')
            if ppi is not None:
                ppi_id = ppi.get('_id')
                if ppi_id:
                    fund_dict['PPI_ID'] = ppi_id
                
                for metric in ppi:
                    metric_name = f"PPI_{metric.tag.replace('ProspectusPrimaryIndex', '')}"
                    fund_dict[metric_name] = metric.text
            fund_data.append(fund_dict)
        df = pd.DataFrame(fund_data)
        ls_tags = ['PPI', 'ID', 'YTD','9Mth','2Mth','1Mth','3Mth','6Mth','10Yr', '15Yr', '20Yr','1Yr','2Yr','3Yr','4Yr','5Yr','6Yr','7Yr','8Yr','9Yr']
        df = utils.FixCols_postgress(df.copy(),ls_tags)

        ls_filter = ['yr','mth','since_inception','ytd']
        
        cols = df.columns.to_list()
        datetime_cols=[]
        numeric_cols=[]
        for col in cols:
            if 'date' in col:
                datetime_cols.append(col)
            for tag in ls_filter:
                if tag in col:
                    numeric_cols.append(col)
                    break
        df[numeric_cols] = df[numeric_cols].apply(pd.to_numeric, errors='coerce')

        for col_date in datetime_cols:
            df[col_date] = pd.to_datetime(df[col_date], errors='coerce')
        df['mstar_active']=True  
        df['create_user'] = self.username
        df['create_datetime'] = datetime.now()
        df['update_datetime'] = datetime.now()

        new_cols, cols_rest = utils.ReorderColumns_TrainingMonthEndPerformance(df)
        df = df[new_cols]

        return df
    
    def TrainingMonthEndPerformance_TrainingTotalReturnsCategory(self, root):

        data_list = []

        for data_elem in root.findall('data'):
            record = {}
            record['mstar_id'] = data_elem.get('_id')
            api_elem = data_elem.find('api')
            if api_elem is not None:
                for child in api_elem:
                    tag_name = child.tag.replace('TTR-Category', '')
                    record[tag_name] = child.text
            if len(record) > 1:  # More than just the _id field
                data_list.append(record)
        df = pd.DataFrame(data_list)
        ls_tags = ['PPI', 'ID', 'YTD','9Mth','2Mth','1Mth','3Mth','6Mth','10Yr', '15Yr', '20Yr','1Yr','2Yr','3Yr','4Yr','5Yr','6Yr','7Yr','8Yr','9Yr']
        df = utils.FixCols_postgress(df.copy(),ls_tags)
        ls_filter = ['yr','mth','since_inception','ytd']
        
        cols = df.columns.to_list()
        datetime_cols=[]
        numeric_cols=[]
        for col in cols:
            if 'date' in col:
                datetime_cols.append(col)
            for tag in ls_filter:
                if tag in col:
                    numeric_cols.append(col)
                    break

        df[numeric_cols] = df[numeric_cols].apply(pd.to_numeric, errors='coerce')
        for col_date in datetime_cols:
            df[col_date] = pd.to_datetime(df[col_date], errors='coerce')
        df['mstar_active']=True  
        df['create_user'] = self.username
        df['create_datetime'] = datetime.now()
        df['update_datetime'] = datetime.now()
        new_cols, cols_rest = utils.ReorderColumns_TrainingMonthEndPerformance(df)
        df = df[new_cols]
        return df

    def TrainingMonthEndPerformance_TrainingTotalReturnsBestFitIndex(self, root):

        data_list = []

        for data_elem in root.findall('data'):
            record = {}
            record['mstar_id'] = data_elem.get('_id')
            api_elem = data_elem.find('api')
            if api_elem is not None:
                for child in api_elem:
                    tag_name = child.tag.replace('TTR-Category', '')
                    tag_name = utils.camel_to_snake(tag_name)
                    record[tag_name] = child.text
            if len(record) > 1:  # More than just the _id field
                data_list.append(record)
        df = pd.DataFrame(data_list)
        df['mstar_active']=True  
        df['create_user'] = self.username
        df['create_datetime'] = datetime.now()
        df['update_datetime'] = datetime.now()
        return df


    # ------------------------------
    # Método general para ejecutar transformación
    # ------------------------------
    @output_format(format_type="dataframe")  # Puedes ser "json"
    def transform(self, api_name, root):
        if hasattr(self, api_name):
            method = getattr(self, api_name)
            return method(root)
        else:
            raise ValueError(f"No transform method defined for API: {api_name}")


