"""
Padua Solutions | Sydney, Australia
Morningstar ETL Pipeline
Version: 1.1 | Date: 5 June 2025
Author: Alex Martinez 
"""

import os
from pathlib import Path
import requests
from datetime import datetime 

from time import sleep
import pandas as pd

from xml.etree import ElementTree as ET

from utils import *
from conn_old import db_name, query_table_to_dataframe, append_table_from_dataframe, insert_or_update_records, insert_or_update_records_dict



ListAPIs = ['PortfolioBreakdown_AUSSurveyedAssetAllocation',
            'PortfolioBreakdown_APRASurveryedAssetAllocation',
            'PortfolioBreakdown_AssetAllocationAUS',
            'Fundamentals_FundshareClass',
            'Fundamentals_APRAInvestmentStrategy',
            'Fundamentals_PlatformBasicInfo',
            'Fundamentals_TargetStrategicAssetAllocation',
            'Fundamentals_TradingExchangeSetailsV2',
            'FeeAndExpenses_AnnualReportFees',
            'FeeAndExpenses_AnnualReportFeesCategory',
            'FeeAndExpenses_AUSFinancialYearEndFeeV2',
            'FeeAndExpenses_AUSPDSFeeV2',
            'FeeAndExpenses_ProspectusFee',
            'RiskAndMeasures_RiskMeasures',
            'RiskAndMeasures_RiskMeasuresCategory',
            'RiskAndMeasures_RiskMeasures_BroadassetClassCategory',
            'RiskAndMeasures_RelativeRiskMeasures_BroadassetClass',
            'RiskAndMeasures_MPTStatistics',
            'TrainingMonthEndPerformance_TrainingTotalReturns',
            'TrainingMonthEndPerformance_TrainingTotalReturnsCategory']


api_calls = {
            'PortfolioBreakdown_AUSSurveyedAssetAllocation': {
                'pk': ['mstar_id', 'asset_allocation']
            },
            'PortfolioBreakdown_APRASurveryedAssetAllocation': {
                'pk': ['mstar_id', 'asset_allocation', 'api_category']
            },
            'PortfolioBreakdown_AssetAllocationAUS': {
                'pk': ['mstar_id', 'asset_allocation']
            },
            'Fundamentals_FundshareClass': {
                'pk': ['mstar_id']
            },
            'Fundamentals_APRAInvestmentStrategy': {
                'pk': [('Fundamentals_APRAInvestmentStrategy_Allocations', ['mstar_id', 'type']),
                    ('Fundamentals_APRAInvestmentStrategy_HedgeFunds', ['mstar_id'])],
                'multi_output': True
            },
            'Fundamentals_PlatformBasicInfo': {
                'pk': ['mstar_id', 'platform_id']
            },
            'Fundamentals_TargetStrategicAssetAllocation': {
                'pk': ['mstar_id', 'type']
            },
            'Fundamentals_TradingExchangeSetailsV2': {
                'pk': ['mstar_id']
            },
            'FeeAndExpenses_AnnualReportFees': {
                'pk': ['mstar_id']
            },
            'FeeAndExpenses_AnnualReportFeesCategory': {
                'pk': ['mstar_id']
            },
            'FeeAndExpenses_AUSFinancialYearEndFeeV2': {
                'pk': ['mstar_id']
            },
            'FeeAndExpenses_AUSPDSFeeV2': {
                'pk': ['mstar_id']
            },
            'FeeAndExpenses_ProspectusFee': {
                'pk': ['mstar_id']
            },
            'RiskAndMeasures_RiskMeasures': {
                'pk': ['mstar_id']
            },
            'RiskAndMeasures_RiskMeasuresCategory': {
                'pk': ['mstar_id']
            },
            'RiskAndMeasures_RiskMeasures_BroadassetClassCategory': {
                'pk': ['mstar_id']
            },
            'RiskAndMeasures_RelativeRiskMeasures_BroadassetClass': {
                'pk': ['mstar_id']
            },
            'RiskAndMeasures_MPTStatistics': {
                'pk': ['mstar_id']
            },
            'TrainingMonthEndPerformance_TrainingTotalReturns': {
                'pk': ['mstar_id']
            },
            'TrainingMonthEndPerformance_TrainingTotalReturnsCategory': {
                'pk': ['mstar_id']
            }
}



# Extract 

def Extract_API_Morningstar(universeId, accesscode, API_name = ''):

    diOptions = {
        'PortfolioBreakdown_AUSSurveyedAssetAllocation': 
        f'https://api.morningstar.com/v2/service/mf/xcdofk4ryhnssn8a/universeid/{universeId}?accesscode={accesscode}',
        'PortfolioBreakdown_APRASurveryedAssetAllocation':
        f'https://api.morningstar.com/v2/service/mf/d94vh2yh89bldqn2/universeid/{universeId}?accesscode={accesscode}',
        'PortfolioBreakdown_AssetAllocationAUS':
        f'https://api.morningstar.com/v2/service/mf/f5uzah3oei5h4hk7/universeid/{universeId}?accesscode={accesscode}',

        'Fundamentals_FundshareClass':
        f'https://api.morningstar.com/v2/service/mf/bm2qlfjqd5kbvvan/universeid/{universeId}?accesscode={accesscode}',
        'Fundamentals_APRAInvestmentStrategy':
        f'https://api.morningstar.com/v2/service/mf/qad8igpnarxtew3a/universeid/{universeId}?accesscode={accesscode}',
        'Fundamentals_PlatformBasicInfo':
        f'https://api.morningstar.com/v2/service/mf/kjmkt40hdy374va0/universeid/{universeId}?accesscode={accesscode}',
        'Fundamentals_TargetStrategicAssetAllocation':
        f'https://api.morningstar.com/v2/service/mf/b190hnb9s62kygvb/universeid/{universeId}?accesscode={accesscode}',
        'Fundamentals_TradingExchangeSetailsV2':
        f'https://api.morningstar.com/v2/service/mf/xjvdajy7i3ettg5d/universeid/{universeId}?accesscode={accesscode}',

        'FeeAndExpenses_AnnualReportFees':
        f'https://api.morningstar.com/v2/service/mf/dzm4feqx2qvyavu0/universeid/{universeId}?accesscode={accesscode}',
        'FeeAndExpenses_AnnualReportFeesCategory':
        f'https://api.morningstar.com/v2/service/mf/hr7fasgid48dkhfx/universeid/{universeId}?accesscode={accesscode}',
        'FeeAndExpenses_AUSFinancialYearEndFeeV2':
        f'https://api.morningstar.com/v2/service/mf/mk3wb07g7wvdhbh4/universeid/{universeId}?accesscode={accesscode}',
        'FeeAndExpenses_AUSPDSFeeV2':
        f'https://api.morningstar.com/v2/service/mf/mar7exwyi89ydv69/universeid/{universeId}?accesscode={accesscode}',
        'FeeAndExpenses_ProspectusFee':
        f'https://api.morningstar.com/v2/service/mf/wp9qoxwb0ajyqeut/universeid/{universeId}?accesscode={accesscode}',

        'RiskAndMeasures_RiskMeasures':
        f'https://api.morningstar.com/v2/service/mf/hsllubqsrlxnmm1r/universeid/{universeId}?accesscode={accesscode}',
        'RiskAndMeasures_RiskMeasuresCategory':
        f'https://api.morningstar.com/v2/service/mf/cg8gqiu5bqkdslkc/universeid/{universeId}?accesscode={accesscode}',
        'RiskAndMeasures_RiskMeasures_BroadassetClassCategory':
        f'https://api.morningstar.com/v2/service/mf/zu3el8mj9s5w7782/universeid/{universeId}?accesscode={accesscode}',
        'RiskAndMeasures_RelativeRiskMeasures_BroadassetClass':
        f'https://api.morningstar.com/v2/service/mf/gaflz0v2ifcnmeed/universeid/{universeId}?accesscode={accesscode}',
        'RiskAndMeasures_MPTStatistics':
        f'https://api.morningstar.com/v2/service/mf/hzfpl78jl832z1tb/universeid/{universeId}?accesscode={accesscode}',

        'TrainingMonthEndPerformance_TrainingTotalReturns':
        f'https://api.morningstar.com/v2/service/mf/wluwepialx87jocx/universeid/{universeId}?accesscode={accesscode}',
        'TrainingMonthEndPerformance_TrainingTotalReturnsCategory':
        f'https://api.morningstar.com/v2/service/mf/j6hyzx2fvkxtx4h2/universeid/{universeId}?accesscode={accesscode}',
        'TrainingMonthEndPerformance_TrainingTotalReturnsBestFitIndex':
        f'https://api.morningstar.com/v2/service/mf/iuxuxyqlhlz65v8a/universeid/{universeId}?accesscode={accesscode}',
    }
    
    response = None
    if API_name not in diOptions.keys():
        string_ = ' - '+'\n  - '.join(list(diOptions.keys()))
        print(f'error: there is not API strorage with a name {API_name}, option are: \n {string_} ' ) 
    else:
        response = requests.get(diOptions[API_name])

    return response

def Extract_Morningstar(variables):
    """
    Parameters:
    ----------
    universeId : str
        Identifier for the data universe (e.g., fund ID or data group).
    accesscode : str
        Access token or code for authenticating the API requests.
    create_user : str
        Username or ID of the user running the extraction.
    Returns:
    -------
    dict
        Updated diRoots dictionary with results of successful API extractions.
    """

    universeId = variables['universe_id']
    accesscode = variables['access_code']
    create_user = variables['create_user']
    time_backoff = variables['time_backoff']
    api_name = variables['api_name']

    diRoots = {}

    success = True

    try:
        response = Extract_API_Morningstar(universeId, accesscode, api_name)
        root = ET.fromstring(response.content)
        diRoots[api_name] = root

        # if api_name == 'PortfolioBreakdown_AUSSurveyedAssetAllocation':
        #     raise ValueError("⚠️ Simulated error for testing exception handling ")

        # Build success record
        new_record = {
            'api_name': api_name,
            'reload_datetime': datetime.now(),
            'success': success,
            'error_description': 'extraction completed',
            'create_user': create_user
        }

    except Exception as e:
        print(f"❌ Error processing {api_name} - extract:  {e}\n")

        success = False

        # Build failure record
        new_record = {
            'api_name': api_name,
            'reload_datetime': datetime.now(),
            'success': success,
            'error_description': str(e),
            'create_user': create_user
        }
        print(f'time time_backoff {str(time_backoff)}')
        sleep(time_backoff)

    
    df_new = pd.DataFrame([new_record])

    # Insert or update the extraction log
    insert_or_update_records(db_name, df_new, "APIs", ["api_name"])

    sleep(5)

    return diRoots, success

def Extract_Morningstar_manual(universeId, accesscode, create_user, diRoots, ls_apis=[]):
    """
    Manually run Morningstar API extractions and update the extraction log in the database.

    Parameters:
    ----------
    universeId : str
        Identifier for the data universe (e.g., fund ID or data group).
    accesscode : str
        Access token or code for authenticating the API requests.
    create_user : str
        Username or ID of the user running the extraction.
    diRoots : dict
        Dictionary to store parsed XML root elements from successful API responses.
    ls_apis : list, optional
        List of API names to run. If empty, a default set of APIs will be used.

    Returns:
    -------
    dict
        Updated diRoots dictionary with results of successful API extractions.
    """

    # Use default list if no APIs are provided
    if not ls_apis:
        diRoots = {}
        ls_apis = ListAPIs

    # Filter unrecognized APIs
    ls_apis = [api for api in ls_apis if api in ListAPIs or print(f"⚠️ API not recognized: {api}")]

    for api_name in ls_apis:
        try:
            response = Extract_API_Morningstar(universeId, accesscode, api_name)
            root = ET.fromstring(response.content)

            # Build success record
            new_record = {
                'api_name': api_name,
                'reload_datetime': datetime.now(),
                'success': True,
                'error_description': 'extraction completed',
                'create_user': create_user
            }

            diRoots[api_name] = root

        except Exception as e:
            print(f"❌ Error processing {api_name} - extract: {e}\n")

            # Build failure record
            new_record = {
                'api_name': api_name,
                'reload_datetime': datetime.now(),
                'success': False,
                'error_description': str(e),
                'create_user': create_user
            }

        df_new = pd.DataFrame([new_record])

        try:

            # Insert or update the extraction log
            insert_or_update_records(db_name, df_new, "APIs", ["api_name"])

            sleep(15)

        except Exception as e:

            print(f"❌ Error insert_or_update_records {api_name} - extract: {e}\n")


    return diRoots


# Transform

### Porfolio Data

def PortfolioBreakdown_AUSSurveyedAssetAllocation(root, username = 'system'):

    # url = f'https://api.morningstar.com/v2/service/mf/xcdofk4ryhnssn8a/universeid/{universeId}?accesscode={accesscode}'

    # response = requests.get(url)

    # root = ET.fromstring(response.content)

    # Initialize list to store data
    data_list = []

    # Iterate through each data element
    for data in root.findall('data'):
        mstarid = data.get('_id')
        api = data.find('api')
        
        # Only process if api has content
        if api is not None and len(api) > 0:
            allocations = {}
            effective_date = None
            
            for element in api:
                if element.tag == 'ASAA-AUSSurveyedAssetAllocation':
                    asset_type = element.find('Type').text
                    value = float(element.find('Value').text)
                    allocations[asset_type] = allocations.get(asset_type, 0) + value
                    # allocations[asset_type] = value
                elif element.tag == 'ASAA-EffectiveDate':
                    effective_date = element.text
            
            if allocations:  # Only add if we found allocation data
                row = {
                    'mstarid': mstarid,
                    'effective_date': effective_date,
                    **allocations
                }
                data_list.append(row)

    # Create DataFrame
    df = pd.DataFrame(data_list)

    cols = df.columns
    frames=[]
    for col in cols[2:]:
        dftemp = df[['mstarid', 'effective_date', col] ].copy()
        dftemp.columns = ['mstar_id', 'effective_date','value']
        dftemp = dftemp[~dftemp['value'].isna()].reset_index(drop=True)
        dftemp['asset_allocation'] = col
        frames.append(dftemp)

    dfAPI = pd.concat(frames).reset_index(drop=True)

    dfAPI = ConvertStringsColumns(dfAPI, dfAPI.columns.to_list())

    dfAPI['effective_date'] = pd.to_datetime(dfAPI['effective_date'], errors='coerce')
    dfAPI['mstar_active']=True
    dfAPI['create_user'] = username
    dfAPI['create_datetime'] = datetime.now()
    dfAPI['update_datetime'] = datetime.now()

    return dfAPI

def PortfolioBreakdown_APRASurveryedAssetAllocation(root, username = 'system'):

    # url = f'https://api.morningstar.com/v2/service/mf/d94vh2yh89bldqn2/universeid/{universeId}?accesscode={accesscode}'

    # # Step 1: Get response
    # response = requests.get(url)

    # root = ET.fromstring(response.content)

    # Step 2: Initialize data collection
    rows = []

    # Step 3: Iterate through each <data> block
    for data_node in root.findall("data"):
        mstar_id = data_node.attrib.get('_id')
        api_node = data_node.find('api')
        if api_node is None or not list(api_node):  # skip if no data
            continue

        survey_date = api_node.findtext('AAAPRA-SurveyEffectiveDate', default=None)

        for element in api_node:
            tag = element.tag
            if tag == 'AAAPRA-SurveyEffectiveDate':
                continue

            allocation_type = tag.replace('AAAPRA-', '')  # Clean prefix
            asset_type = element.findtext('Type')
            value = element.findtext('Value')

            rows.append({
                'mstar_id': mstar_id,
                'api_category': allocation_type,
                'asset_allocation': asset_type,
                'value': float(value) if value is not None else None,
                "effective_date": survey_date
            })

    # Step 4: Convert to DataFrame
    df = pd.DataFrame(rows)

    # Optional: Sort or pivot
    df.sort_values(["mstar_id", "api_category", "asset_allocation"], inplace=True)

    df = df[df['value']!=0].reset_index(drop=True)

    df['id']=df['mstar_id'] + df['asset_allocation']+ df['api_category']
    df = df[~df['id'].isna()].reset_index(drop=True)
    df = df.drop(columns=['id'])

    df = ConvertStringsColumns(df, df.columns.to_list())

    df['effective_date'] = pd.to_datetime(df['effective_date'], errors='coerce')
    df['mstar_active']=True
    df['create_user'] = username
    df['create_datetime'] = datetime.now()
    df['update_datetime'] = datetime.now()
    
    return df

def PortfolioBreakdown_AssetAllocationAUS(root, username = 'system'):

    # url = f'https://api.morningstar.com/v2/service/mf/f5uzah3oei5h4hk7/universeid/{universeId}?accesscode={accesscode}'
    # response = requests.get(url)

    # # Step 2: Parse the XML
    # root = ET.fromstring(response.content)

    # Initialize a list to store our data
    data_list = []

    # Iterate through each 'data' element in the XML
    for data_element in root.findall('data'):
        mstar_id = data_element.get('_id')
        api_element = data_element.find('api')
        
        # Skip if there are no AAA elements under api
        if len(api_element) == 0:
            continue
        
        # Create a dictionary for this fund's data
        fund_data = {'mstar_id': mstar_id}
        
        # Add the portfolio date first
        portfolio_date = api_element.find('AAA-PortfolioDate')
        if portfolio_date is not None:
            fund_data['PortfolioDate'] = portfolio_date.text
        
        # Add all other AAA elements
        for child in api_element:
            if child.tag.startswith('AAA-') and child.tag.endswith('Net') and child.tag != 'AAA-PortfolioDate':
                # Remove the 'AAA-' prefix
                clean_tag = child.tag[4:-3]

                fund_data[clean_tag] = child.text
        
        data_list.append(fund_data)

    # Create DataFrame
    df = pd.DataFrame(data_list)

    # Convert numeric columns to float (excluding PortfolioDate)
    numeric_cols = df.columns.difference(['mstar_id','PortfolioDate'])
    df[numeric_cols] = df[numeric_cols].apply(pd.to_numeric, errors='coerce')
    

    cols = df.columns
    frames=[]
    for col in cols[2:]:
        dftemp = df[['mstar_id', 'PortfolioDate', col] ].copy()
        dftemp.columns = ['mstar_id', 'effective_date','value']
        dftemp = dftemp[~dftemp['value'].isna()].reset_index(drop=True)
        dftemp['asset_allocation'] = col
        frames.append(dftemp)

    dfAPI = pd.concat(frames).reset_index(drop=True)

    

    dfAPI = dfAPI[dfAPI['value']!=0].reset_index(drop=True)
    
    dfAPI = ConvertStringsColumns(dfAPI, dfAPI.columns.to_list())

    dfAPI['effective_date'] = pd.to_datetime(dfAPI['effective_date'], errors='coerce')
    dfAPI['mstar_active']=True
    dfAPI['create_user'] = username
    dfAPI['create_datetime'] = datetime.now()
    dfAPI['update_datetime'] = datetime.now()
    
    return dfAPI

### Fundamentals

def Fundamentals_FundshareClass(root, username = 'system'):

    # url = f'https://api.morningstar.com/v2/service/mf/bm2qlfjqd5kbvvan/universeid/{universeId}?accesscode={accesscode}'
    # response = requests.get(url)

    # # Parse the XML
    # root = ET.fromstring(response.content)

    # Initialize list to hold all records
    records = []

    # Iterate through each data element
    for data in root.findall('data'):
        # Get the api element
        api = data.find('api')
        
        # Create a dictionary for this record
        record = {}
        
        # Add attributes from data element
        record['mstar_id'] = data.get('_id')
        

        # Add all child elements of api
        for child in api:
            # Handle nested elements like GlobalFundReports and MultilingualNames
            if child.tag in ['FSCBI-GlobalFundReports', 'FSCBI-MultilingualNames']:
                # For simplicity, we'll just count the number of reports/names
                record[f"{child.tag}-count"] = len(child)
            else:
                record[child.tag] = child.text
        
        records.append(record)

    # Create DataFrame
    df = pd.DataFrame(records)

    cols = [col.replace('FSCBI-','').replace('-','_') for col in df.columns.to_list()]
    df.columns = cols
    df = df.drop(columns=['MStarID'])

    # Convert columns 
    ls_tags = ['ID','PDS','ISIN','AUS','APIR','WKN','AMF','MEX', 'UK','VALOR','ARSN','ABN','ISO']
    df = FixCols_postgress(df,ls_tags)
   
    # # Check if all specified columns in a DataFrame contain only NA/NaN values.
    # df = df[~df[df.columns.to_list()[1:]].isna().all(axis=1)].reset_index(drop=True)
    df = df.fillna('')
    
    df = ConvertStringsColumns(df, df.columns.to_list())
    df = TransformColumnsToObjects(df)
    df['mstar_active']=True  
    df['create_user'] = username
    df['create_datetime'] = datetime.now()
    df['update_datetime'] = datetime.now()
    
    return df

def Fundamentals_APRAInvestmentStrategy(root, username = 'system'):

    # url = f'https://api.morningstar.com/v2/service/mf/qad8igpnarxtew3a/universeid/{universeId}?accesscode={accesscode}'
    # response = requests.get(url)

    # # Parse the XML
    # root = ET.fromstring(response.content)
    
    # Initialize lists to store both types of records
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
    df_allocations = TransformColumnsToObjects(df_allocations)
    df_allocations['mstar_active']=True  
    df_allocations['create_user'] = username
    df_allocations['create_datetime'] = datetime.now()
    df_allocations['update_datetime'] = datetime.now()

    df_hedge_funds = pd.DataFrame(hedge_fund_records) if hedge_fund_records else pd.DataFrame()
    df_hedge_funds = TransformColumnsToObjects(df_hedge_funds)
    df_hedge_funds['mstar_active']=True  
    df_hedge_funds['create_user'] = username
    df_hedge_funds['create_datetime'] = datetime.now()
    df_hedge_funds['update_datetime'] = datetime.now()
    
    return df_allocations, df_hedge_funds

def Fundamentals_PlatformBasicInfo(root, username = 'system'):
    """
    Parse XML content with platform information into a pandas DataFrame.
    
    Args:
        xml_content (str): XML string content
        
    Returns:
        pd.DataFrame: DataFrame containing all platform information
    """
    # url = f'https://api.morningstar.com/v2/service/mf/kjmkt40hdy374va0/universeid/{universeId}?accesscode={accesscode}'
    # response = requests.get(url)

    # # Parse the XML
    # root = ET.fromstring(response.content)
    
    # Initialize lists to store records
    records = []
    
    for data in root.findall('data'):
        mstar_id = data.get('_id')
        api = data.find('api')
        if api is None:
            continue
            
        api_id = api.get('_id')
        
        # Process each platform basic entry
        for platform in api.findall('PBI-PlatformBasic'):
            platform_id = platform.findtext('PlatformId')
            if platform_id is None:
                continue  # Skip if no PlatformId
                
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
    
    # Create DataFrame and handle missing values
    df = pd.DataFrame(records)
    
    # Convert empty strings to None
    df = df.replace('', None)
    
    # Check if all specified columns in a DataFrame contain only NA/NaN values.
    df = df[~df[df.columns.to_list()[1:]].isna().all(axis=1)].reset_index(drop=True)
    df = TransformColumnsToObjects(df)
    df['mstar_active']=True  
    df['create_user'] = username
    df['create_datetime'] = datetime.now()
    df['update_datetime'] = datetime.now()
    
    return df

def Fundamentals_TargetStrategicAssetAllocation(root, username = 'system'):
    """
    Parse XML content with platform information into a pandas DataFrame.
    
    Args:
        xml_content (str): XML string content
        
    Returns:
        pd.DataFrame: DataFrame containing all platform information
    """
    # url = f'https://api.morningstar.com/v2/service/mf/b190hnb9s62kygvb/universeid/{universeId}?accesscode={accesscode}'
    # response = requests.get(url)

    # # Parse the XML
    # root = ET.fromstring(response.content)
    
    # Initialize lists to store records
    records = []
    for data in root.findall('data'):
        mstar_id = data.get('_id')  # e.g. "F0AUS06ZA0"
        api = data.find('api')
        # may be missing entirely:
        if api is None:
            continue
        # pull out the effective date (may be None)
        eff_date = api.findtext('TAA-TargetStrategicAssetAllocationEffectiveDate')
        # for each breakdown under this api
        for br in api.findall('TAA-TargetStrategicAssetAllocationBreakdown'):
            rec = {
                'mstar_id':          mstar_id,
                'type':              br.findtext('Type'),
                'lower_limit':       br.findtext('LowerLimit'),
                'upper_limit':       br.findtext('UpperLimit'),
                'effective_date':    eff_date,
            }
            records.append(rec)

    # build DataFrame
    df = pd.DataFrame(records)

    # convert numeric columns
    # df['lower_limit'] = pd.to_numeric(df['lower_limit'], errors='coerce')
    # df['upper_limit'] = pd.to_numeric(df['upper_limit'], errors='coerce')
    # df['effective_date'] = pd.to_datetime(df['effective_date'], errors='coerce')
    
    # Check if all specified columns in a DataFrame contain only NA/NaN values.
    df = df[~df[df.columns.to_list()[1:]].isna().all(axis=1)].reset_index(drop=True)
    df = TransformColumnsToObjects(df)
    df['mstar_active']=True  
    df['create_user'] = username
    df['create_datetime'] = datetime.now()
    df['update_datetime'] = datetime.now()
    
    return df

def Fundamentals_TradingExchangeSetailsV2(root, username = 'system'):
    """
    Parse XML content with trading exchange information into a pandas DataFrame.
    
    Args:
        xml_content (str): XML string content
        
    Returns:
        pd.DataFrame: DataFrame containing all trading exchange information
    """
    # url = f'https://api.morningstar.com/v2/service/mf/xjvdajy7i3ettg5d/universeid/{universeId}?accesscode={accesscode}'
    # response = requests.get(url)

    # # Parse the XML
    # root = ET.fromstring(response.content)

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
    
    # Create DataFrame
    df = pd.DataFrame(records)
    
    # Convert boolean strings to actual booleans
    bool_cols = ['is_primary_exchange', 'is_base_currency']
    for col in bool_cols:
        df[col] = df[col].str.lower() == 'true'
    
    # Convert date to datetime
    if 'date' in df.columns:
        df['date'] = pd.to_datetime(df['date'])
    
    # Check if all specified columns in a DataFrame contain only NA/NaN values.
    df = df[~df[df.columns.to_list()[1:]].isna().all(axis=1)].reset_index(drop=True)
    
    df['mstar_active']=True  
    df['create_user'] = username
    df['create_datetime'] = datetime.now()
    df['update_datetime'] = datetime.now()
    
    return df


###  FeeAndExpenses

def FeeAndExpenses_AnnualReportFees(root, username = 'system'):
    """
    Parse XML content with annual report information into a pandas DataFrame.
    
    Args:
        xml_content (str): XML string content
        
    Returns:
        pd.DataFrame: DataFrame containing all annual report information
    """
    # url = f'https://api.morningstar.com/v2/service/mf/dzm4feqx2qvyavu0/universeid/{universeId}?accesscode={accesscode}'
    # response = requests.get(url)

    # # Parse the XML
    # root = ET.fromstring(response.content)

    records = []
    
    for data in root.findall('data'):
        mstar_id = data.get('_id')
        api = data.find('api')
        if api is None:
            continue
            
        api_id = api.get('_id')
        
        # Initialize record with IDs
        record = {
            'mstar_id': mstar_id,
            'api_id': api_id
        }
        
        # Extract all annual report fields
        report_date = api.findtext('ARF-AnnualReportDate')
        if report_date is not None:
            record['annual_report_date'] = report_date
            record['annual_report_performance_fee'] = api.findtext('ARF-AnnualReportPerformanceFee')
            record['indirect_cost_ratio'] = api.findtext('ARF-IndirectCostRatio')
            record['indirect_cost_include_performance_fee'] = api.findtext('ARF-IsIndirectCostIncludePerformanceFee')
            record['indirect_cost_ratio_estimated'] = api.findtext('ARF-IsIndirectCostRatioEstimated')
            
            records.append(record)
    
    # Create DataFrame
    df = pd.DataFrame(records)
    
    # Convert data types
    if not df.empty:
        # Convert date to datetime
        if 'annual_report_date' in df.columns:
            df['annual_report_date'] = pd.to_datetime(df['annual_report_date'])
        
        # Convert numeric fields
        num_cols = ['annual_report_performance_fee', 'indirect_cost_ratio']
        for col in num_cols:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors='coerce')
        
        # Convert boolean fields
        bool_cols = ['indirect_cost_include_performance_fee', 'indirect_cost_ratio_estimated']
        for col in bool_cols:
            if col in df.columns:
                df[col] = df[col].str.lower() == 'true'
    
    # Check if all specified columns in a DataFrame contain only NA/NaN values.
    df = df[~df[df.columns.to_list()[1:]].isna().all(axis=1)].reset_index(drop=True)
    df['mstar_active']=True  
    df['create_user'] = username
    df['create_datetime'] = datetime.now()
    df['update_datetime'] = datetime.now()
    
    return df

def FeeAndExpenses_AnnualReportFeesCategory(root, username = 'system'):
    """
    Parse XML content with annual report information into a pandas DataFrame.
    
    Args:
        xml_content (str): XML string content
        
    Returns:
        pd.DataFrame: DataFrame containing all annual report information
    """
    # url = f'https://api.morningstar.com/v2/service/mf/hr7fasgid48dkhfx/universeid/{universeId}?accesscode={accesscode}'
    # response = requests.get(url)

    # # Parse the XML
    # root = ET.fromstring(response.content)

    # Extract data into a list of dictionaries
    records = []
    for data in root.findall(".//data"):
        entry = {
            "mstar_id": data.attrib.get("_id"),
        }
        api = data.find("api")
        if api is not None:
            # Optional field
            report_date = api.find("ARF-CategoryAnnualReportDate")
            if report_date is not None:
                entry["category_annual_report_date"] = report_date.text 
            else:
                continue
        records.append(entry)

    # Convert to DataFrame
    df = pd.DataFrame(records)
    df['mstar_active']=True  
    df['create_user'] = username
    df['create_datetime'] = datetime.now()
    df['update_datetime'] = datetime.now()
    
    return df

def FeeAndExpenses_AUSFinancialYearEndFeeV2(root, username = 'system'):
    """
    Parse XML content with financial year end fee information into a pandas DataFrame.
    
    Args:
        xml_content (str): XML string content
        
    Returns:
        pd.DataFrame: DataFrame containing all financial fee information
    """
    # url = f'https://api.morningstar.com/v2/service/mf/mk3wb07g7wvdhbh4/universeid/{universeId}?accesscode={accesscode}'
    # response = requests.get(url)

    # # Parse the XML
    # root = ET.fromstring(response.content)
    
    records = []

    # Add all other fields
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
        
        # Initialize record with IDs
        record = {
            'mstar_id': mstar_id,
            'api_id': api_id
        }
        
        # Check if there are any financial fee elements
        if api.find('*') is not None:
            # Extract all financial fee fields
            fee_date = api.findtext('AFYEF-FinancialYearEndFeesDate')
            if fee_date is not None:
                record['financial_year_end_date'] = fee_date

                for key in di_fields.keys():
                    element_name = di_fields[key]
                    record[element_name] = api.findtext(key)
                
                records.append(record)
    
    # Create DataFrame
    df = pd.DataFrame(records)

    # Convert data types
    if not df.empty:
        # Convert date to datetime
        if 'financial_year_end_date' in df.columns:
            df['financial_year_end_date'] = pd.to_datetime(df['financial_year_end_date'])

        # Convert numeric fields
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
        
        # Convert boolean fields
        bool_fields = [
            'administration_fee_estimate',
            'investment_manage_fees_and_costs_last_fy_estimate',
            'transactional_operational_cost_estimate'
        ]
        
        for field in bool_fields:
            if field in df.columns:
                df[field] = df[field].str.lower() == 'true'

    # Check if all specified columns in a DataFrame contain only NA/NaN values.
    df = df[~df[df.columns.to_list()[1:]].isna().all(axis=1)].reset_index(drop=True)

    
    df['mstar_active']=True  
    df['create_user'] = username
    df['create_datetime'] = datetime.now()
    df['update_datetime'] = datetime.now()
    
    return df

def FeeAndExpenses_AUSPDSFeeV2(root, username = 'system'):
    """
    Parse XML content with financial year end fee information into a pandas DataFrame.
    
    Args:
        xml_content (str): XML string content
        
    Returns:
        pd.DataFrame: DataFrame containing all financial fee information
    """
    # url = f'https://api.morningstar.com/v2/service/mf/mar7exwyi89ydv69/universeid/{universeId}?accesscode={accesscode}'
    # response = requests.get(url)

    # # Parse the XML
    # root = ET.fromstring(response.content)

    # Initialize a list to store all the data
    data_list = []

    # Iterate through each 'data' element in the XML
    for data_element in root.findall('data'):
        record = {}
        # Get the ID attributes
        record['mstar_id'] = data_element.attrib.get('_id')
        
        # Get the api element
        api_element = data_element.find('api')
        if api_element is not None:
            # Iterate through all child elements of api
            for child in api_element:
                # Use the tag name as column name and text as value
                tag_name = child.tag.replace('APF-','')
                record[tag_name] = child.text
        
        # Add the record to our list
        data_list.append(record)

    # Create DataFrame
    df = pd.DataFrame(data_list)

    # Check if all specified columns in a DataFrame contain only NA/NaN values.
    df = df[~df[df.columns.to_list()[1:]].isna().all(axis=1)].reset_index(drop=True)

    ls_tags = ['PDS','ISIN','AUS','APIR','WKN','AMF','MEX','UK','VALOR','ARSN','ABN','ISO']
    df = FixCols_postgress(df,ls_tags)

    df = df.fillna('') 

    df['mstar_active']=True  
    df['create_user'] = username
    df['create_datetime'] = datetime.now()
    df['update_datetime'] = datetime.now()
    
    return df

def FeeAndExpenses_ProspectusFee(root, username = 'system'):
    """
    Parse XML content with financial year end fee information into a pandas DataFrame.
    
    Args:
        xml_content (str): XML string content
        
    Returns:
        pd.DataFrame: DataFrame containing all financial fee information
    """
    # url = f'https://api.morningstar.com/v2/service/mf/wp9qoxwb0ajyqeut/universeid/{universeId}?accesscode={accesscode}'
    # response = requests.get(url)

    # # Parse the XML
    # root = ET.fromstring(response.content)

    # Initialize a list to store all the data
    data_list = []

    # Iterate through each 'data' element in the XML
    for data_element in root.findall('data'):
        record = {}
        # Get the ID attributes
        record['mstar_id'] = data_element.attrib.get('_id')
        
        # Get the api element
        api_element = data_element.find('api')
        if api_element is not None:
            # Iterate through all child elements of api
            for child in api_element:
                # Use the tag name as column name and text as value
                tag = child.tag.replace('PF-', '')  # Remove 'PF-' prefix
                record[tag] = child.text
        
        # Add the record to our list
        data_list.append(record)

    # Create DataFrame
    df = pd.DataFrame(data_list)

    # # Convert numeric columns
    # numeric_cols = ['administration_fee', 'transaction_fee', 'switching_fee']
    # for col in numeric_cols:
    #     if col in df.columns:
    #         df[col] = pd.to_numeric(df[col], errors='coerce')
    #         df[col] = df[col].fillna(0) 

    # # Convert date columns
    # date_cols = ['latest_prospectus_date', 'prospectus_date']
    # for col in date_cols:
    #     if col in df.columns:
    #         df[col] = pd.to_datetime(df[col], errors='coerce')

    # # Check if all specified columns in a DataFrame contain only NA/NaN values.
    # df = df[~df[df.columns.to_list()[1:]].isna().all(axis=1)].reset_index(drop=True)

    # ls_tags = ['ID']
    # df = FixCols_postgress(df,ls_tags)

    # cols = list(df.columns)

    # cols =  SustractList(SustractList(list(df.columns), numeric_cols), date_cols)

    # for col in cols:
    #     df.loc[:,col] = df[col].fillna('')
        # convert column string name
    # ls_tags = ['ID', '10Yr', '15Yr', '20Yr', '10Yr',
    #         '1Yr','2Yr', '3Yr', '4Yr', '5Yr', '6Yr', '7Yr', '8Yr', '9Yr',
    #         '1Mth','2Mth','3Mth','4Mth','5Mth','6Mth','7Mth','8Mth','9Mth','YTD']
    # df = FixCols_postgress(df.copy(),ls_tags)

    ls_tags = ['ID']
    df = FixCols_postgress(df,ls_tags)
    df = df.fillna('')
    df = ConvertStringsColumns(df, df.columns.to_list())

    df['mstar_active']=True  
    df['create_user'] = username
    df['create_datetime'] = datetime.now()
    df['update_datetime'] = datetime.now()
    
    return df


###  RiskAndMeasures

def RiskAndMeasures_RiskMeasures(root, username = 'system'):
    """
    Parse XML content with financial year end fee information into a pandas DataFrame.
    
    Args:
        xml_content (str): XML string content
        
    Returns:
        pd.DataFrame: DataFrame containing all financial fee information
    """
    # url = f'https://api.morningstar.com/v2/service/mf/hsllubqsrlxnmm1r/universeid/{universeId}?accesscode={accesscode}'
    # response = requests.get(url)

    # # Parse the XML
    # root = ET.fromstring(response.content)

    # Initialize a list to store all the data
    data_list = []

    # Iterate through each 'data' element in the XML
    for data_element in root.findall('data'):
        record = {}
        # Get the ID attributes
        record['mstar_id'] = data_element.attrib.get('_id')
        
        # Get the api element
        api_element = data_element.find('api')
        if api_element is not None:
            # Add EndDate if it exists
            end_date = api_element.find('RM-EndDate')
            if end_date is not None:
                record['end_date'] = end_date.text
            
            # Add RiskCurrency if it exists
            risk_currency = api_element.find('RM-RiskCurrency')
            if risk_currency is not None:
                record['risk_currency'] = risk_currency.text
            
            # Process all metrics by time period
            time_periods = ['1Yr', '3Yr', '5Yr', '10Yr', '15Yr', '20Yr']
            metrics = ['Kurtosis', 'MaxDrawdown', 'Mean', 'SharpeRatio', 'Skewness', 'SortinoRatio', 'StdDev']
            
            for period in time_periods:
                for metric in metrics:
                    element = api_element.find(f'RM-{metric}{period}')
                    if element is not None:
                        record[f'{camel_to_snake(metric)}_{period.lower()}'] = element.text
            
            metrics = [camel_to_snake(metric) for metric in metrics]
        
        # Add the record to our list
        data_list.append(record)

    # Create DataFrame
    df = pd.DataFrame(data_list)
    
    
    df = df.fillna('')

    # Convert numeric columns
    numeric_cols = [col for col in df.columns if any(metric in col for metric in metrics)]
    for col in numeric_cols:
        df[col] = pd.to_numeric(df[col], errors='coerce')
        df[col] = df[col].fillna(0) 

    df['mstar_active']=True  
    df['create_user'] = username
    df['create_datetime'] = datetime.now()
    df['update_datetime'] = datetime.now()
    
    return df

def RiskAndMeasures_RiskMeasuresCategory(root, username = 'system'):
    """
    Parse XML content with financial year end fee information into a pandas DataFrame.
    
    Args:
        xml_content (str): XML string content
        
    Returns:
        pd.DataFrame: DataFrame containing all financial fee information
    """
    # url = f'https://api.morningstar.com/v2/service/mf/cg8gqiu5bqkdslkc/universeid/{universeId}?accesscode={accesscode}'
    # response = requests.get(url)

    # # Parse the XML
    # root = ET.fromstring(response.content)

    # Initialize a list to store all the data
    data_list = []

    # Define the metrics and time periods we want to extract
    metrics = ['Kurtosis', 'Mean', 'SharpeRatio', 'Skewness', 'SortinoRatio', 'StdDev']
    time_periods = ['1Yr', '3Yr', '5Yr', '10Yr', '15Yr', '20Yr']

    # Iterate through each 'data' element in the XML
    for data_element in root.findall('data'):
        record = {}
        # Get the ID attributes
        record['mstar_id'] = data_element.attrib.get('_id')
        
        # Get the api element
        api_element = data_element.find('api')
        if api_element is not None:
            # Extract all category risk metrics
            for metric in metrics:
                for period in time_periods:
                    element = api_element.find(f'RM-Category{metric}{period}')
                    if element is not None:
                        record[f'{camel_to_snake(metric)}_{period.lower()}'] = element.text
            
            metrics = [camel_to_snake(metric) for metric in metrics]
        
        # Add the record to our list
        data_list.append(record)

    # Create DataFrame
    df = pd.DataFrame(data_list)

    # Convert numeric columns (all metrics except IDs)
    numeric_cols = [col for col in df.columns if any(metric in col for metric in metrics)]
    for col in numeric_cols:
        df[col] = pd.to_numeric(df[col], errors='coerce')

    # Reorder columns to put identifiers first, then metrics sorted by type and period
    id_cols = ['mstar_id']
    metric_cols = sorted([col for col in df.columns if col not in id_cols])
    df = df[id_cols + metric_cols]

    # # Check if all specified columns in a DataFrame contain only NA/NaN values.
    # df = df[~df[df.columns.to_list()[1:]].isna().all(axis=1)].reset_index(drop=True)

    df['mstar_active']=True  
    df['create_user'] = username
    df['create_datetime'] = datetime.now()
    df['update_datetime'] = datetime.now()
    
    return df

def RiskAndMeasures_RiskMeasures_BroadassetClassCategory(root, username = 'system'):
    """
    Parse XML content with financial year end fee information into a pandas DataFrame.
    
    Args:
        xml_content (str): XML string content
        
    Returns:
        pd.DataFrame: DataFrame containing all financial fee information
    """
    # url = f'https://api.morningstar.com/v2/service/mf/zu3el8mj9s5w7782/universeid/{universeId}?accesscode={accesscode}'
    # response = requests.get(url)

    # # Parse the XML
    # root = ET.fromstring(response.content)

    # Initialize a list to store all the data
    data_list = []

    # Define the metrics and time periods we want to extract
    metrics = ['Alpha', 'BattingAverage', 'Beta', 'CaptureRatioDownside', 
            'CaptureRatioUpside', 'Correlation', 'InformationRatio', 
            'Rsquared', 'TrackingError', 'TreynorRatio']
    time_periods = ['1Yr', '3Yr', '5Yr', '10Yr', '15Yr', '20Yr']

    # Iterate through each 'data' element in the XML
    for data_element in root.findall('data'):
        record = {}
        # Get the ID attributes
        record['mstar_id'] = data_element.attrib.get('_id')
        
        # Get the api element
        api_element = data_element.find('api')
        if api_element is not None:
            # Add EndDate and Index info if they exist
            end_date = api_element.find('RMBAC-CategoryEndDate')
            if end_date is not None:
                record['end_date'] = end_date.text
            
            index_id = api_element.find('RMBAC-CategoryIndexID')
            if index_id is not None:
                record['index_id'] = index_id.text
                
            index_name = api_element.find('RMBAC-CategoryIndexName')
            if index_name is not None:
                record['index_name'] = index_name.text
            
            # Extract all category risk metrics
            for metric in metrics:
                for period in time_periods:
                    element = api_element.find(f'RMBAC-Category{metric}{period}')
                    if element is not None:
                        record[f'{camel_to_snake(metric)}_{period.lower()}'] = element.text
            
            metrics = [camel_to_snake(metric) for metric in metrics]

        # Add the record to our list
        data_list.append(record)

    # Create DataFrame
    df = pd.DataFrame(data_list)

    # Convert numeric columns (all metrics except IDs and text fields)
    numeric_cols = [col for col in df.columns if any(metric in col for metric in metrics)]
    for col in numeric_cols:
        df[col] = pd.to_numeric(df[col], errors='coerce')

    # Convert date column
    if 'end_date' in df.columns:
        df['end_date'] = pd.to_datetime(df['end_date'], errors='coerce')

    # Check if all specified columns in a DataFrame contain only NA/NaN values.
    df = df[~df[df.columns.to_list()[1:]].isna().all(axis=1)].reset_index(drop=True)

    # convert column string name
    new_cols = [camel_to_snake(col) for col in df.columns]
    df.columns = new_cols

    df['mstar_active']=True  
    df['create_user'] = username
    df['create_datetime'] = datetime.now()
    df['update_datetime'] = datetime.now()
    
    return df

def RiskAndMeasures_RelativeRiskMeasures_BroadassetClass(root, username = 'system'):
    """
    Parse XML content with financial year end fee information into a pandas DataFrame.
    
    Args:
        xml_content (str): XML string content
        
    Returns:
        pd.DataFrame: DataFrame containing all financial fee information
    """
    # url = f'https://api.morningstar.com/v2/service/mf/gaflz0v2ifcnmeed/universeid/{universeId}?accesscode={accesscode}'
    # response = requests.get(url)

    # # Parse the XML
    # root = ET.fromstring(response.content)

    # Initialize a list to store all fund data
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
    df = FixCols_postgress(df.copy(),ls_tags)

    df['mstar_active']=True  
    df['create_user'] = username
    df['create_datetime'] = datetime.now()
    df['update_datetime'] = datetime.now()
    
    return df

def RiskAndMeasures_MPTStatistics(root, username = 'system'):

    # url = f'https://api.morningstar.com/v2/service/mf/hzfpl78jl832z1tb/universeid/{universeId}?accesscode={accesscode}'
    # response = requests.get(url)

    # # Parse the XML
    # root = ET.fromstring(response.content)

    # Initialize a list to store all fund data
    fund_data = []

    # # Define all possible columns we might encounter
    # all_columns = set()

    # # First pass to collect all possible column names
    # for fund in root.findall('data'):
    #     api = fund.find('api')
    #     if api is not None:
    #         for metric in api:
    #             all_columns.add(metric.tag.replace('MPTPI-', ''))

    # # Convert to sorted list for consistent column order
    # all_columns = sorted(all_columns)

    # Second pass to collect data
    for fund in root.findall('data'):
        mstar_id = fund.get('_id')
        api = fund.find('api')
        
        if api is None:
            # Skip empty funds
            continue
            
        # Initialize a dictionary for this fund's data
        fund_dict = {'mstar_id': mstar_id}
        
        # Extract all metrics from the api element
        for metric in api:
            # Remove 'MPTPI-' prefix from metric names
            metric_name = metric.tag.replace('t_t_r-_', '')
            fund_dict[metric_name] = metric.text
        
        # Add to our list
        fund_data.append(fund_dict)

    # Create DataFrame
    df = pd.DataFrame(fund_data)
    
    df.columns = [col.replace('MPTPI-', '') for col in df.columns]

    # convert column string name
    ls_tags = ['ID', '15Yr', '20Yr', '10Yr',
            '1Yr','2Yr', '3Yr', '4Yr', '5Yr', '6Yr', '7Yr', '8Yr', '9Yr',
            '1Mth','2Mth','3Mth','4Mth','5Mth','6Mth','7Mth','8Mth','9Mth','YTD']
    df = FixCols_postgress(df.copy(),ls_tags)

    # Convert numeric columns (all metrics except IDs and text fields)
    numeric_cols = [ col for col in df.columns if 'yr' in col]
    for col in numeric_cols:
        df[col] = pd.to_numeric(df[col], errors='coerce')

    # Convert date column
    if 'end_date' in df.columns:
        df['end_date'] = pd.to_datetime(df['end_date'], errors='coerce')


    df['mstar_active']=True  
    df['create_user'] = username
    df['create_datetime'] = datetime.now()
    df['update_datetime'] = datetime.now()
    
    return df

###  TrainingMonthEndPerformance

def TrainingMonthEndPerformance_TrainingTotalReturns(root, username = 'system'):

    # url = f'https://api.morningstar.com/v2/service/mf/wluwepialx87jocx/universeid/{universeId}?accesscode={accesscode}'
    # response = requests.get(url)

    # # Parse the XML
    # root = ET.fromstring(response.content)

    # Initialize a list to store all fund data
    fund_data = []

    # Define all possible columns we might encounter
    all_columns = set()

    # First pass to collect all possible column names
    for fund in root.findall('data'):
        # Process api section
        api = fund.find('api')
        if api is not None:
            for metric in api:
                all_columns.add(metric.tag.replace('TTR-', ''))
        
        # Process ProspectusPrimaryIndex section
        ppi = fund.find('ProspectusPrimaryIndex')
        if ppi is not None:
            for metric in ppi:
                all_columns.add(f"PPI_{metric.tag.replace('ProspectusPrimaryIndex', '')}")

    # Convert to sorted list for consistent column order
    all_columns = sorted(all_columns)

    # Second pass to collect data
    for fund in root.findall('data'):
        mstar_id = fund.get('_id')
        
        # Initialize a dictionary for this fund's data
        fund_dict = {'mstar_id': mstar_id}
        
        # Process api section
        api = fund.find('api')
        if api is not None:
            for metric in api:
                # Remove 'TTR-' prefix from metric names
                metric_name = metric.tag.replace('TTR-', '')
                fund_dict[metric_name] = metric.text
        
        # Process ProspectusPrimaryIndex section
        ppi = fund.find('ProspectusPrimaryIndex')
        if ppi is not None:
            # Add PPI ID if exists
            ppi_id = ppi.get('_id')
            if ppi_id:
                fund_dict['PPI_ID'] = ppi_id
            
            for metric in ppi:
                metric_name = f"PPI_{metric.tag.replace('ProspectusPrimaryIndex', '')}"
                fund_dict[metric_name] = metric.text
        
        # Add to our list
        fund_data.append(fund_dict)

    # Create DataFrame
    df = pd.DataFrame(fund_data)

    ls_tags = ['PPI', 'ID', 'YTD','9Mth','2Mth','1Mth','3Mth','6Mth'
            ,'10Yr', '15Yr', '20Yr','1Yr','2Yr','3Yr','4Yr','5Yr','6Yr','7Yr','8Yr','9Yr']
    df = FixCols_postgress(df.copy(),ls_tags)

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
    # Convert numeric columns from strings to appropriate numeric types
    df[numeric_cols] = df[numeric_cols].apply(pd.to_numeric, errors='coerce')

    for col_date in datetime_cols:
        df[col_date] = pd.to_datetime(df[col_date], errors='coerce')
        
    
    df['mstar_active']=True  
    df['create_user'] = username
    df['create_datetime'] = datetime.now()
    df['update_datetime'] = datetime.now()

    new_cols, cols_rest = ReorderColumns_TrainingMonthEndPerformance(df)
    df = df[new_cols]

    return df

def TrainingMonthEndPerformance_TrainingTotalReturnsCategory(root, username = 'system'):

    # url = f'https://api.morningstar.com/v2/service/mf/j6hyzx2fvkxtx4h2/universeid/{universeId}?accesscode={accesscode}'
    # response = requests.get(url)

    # # Parse the XML
    # root = ET.fromstring(response.content)

    # Initialize a list to store all the data
    data_list = []

    # Iterate through each 'data' element in the XML
    for data_elem in root.findall('data'):
        record = {}
        # Get the _id attribute
        record['mstar_id'] = data_elem.get('_id')
        
        # Get the api element
        api_elem = data_elem.find('api')
        if api_elem is not None:
            # Iterate through all child elements of api
            for child in api_elem:
                # Remove 'TTR-Category' prefix from tag names
                tag_name = child.tag.replace('TTR-Category', '')
                record[tag_name] = child.text
        
        # Only add records that have data (not just the _id)
        if len(record) > 1:  # More than just the _id field
            data_list.append(record)

    # Convert to DataFrame
    df = pd.DataFrame(data_list)


    # Conver columns to a standar column name
    ls_tags = ['PPI', 'ID', 'YTD','9Mth','2Mth','1Mth','3Mth','6Mth'
            ,'10Yr', '15Yr', '20Yr','1Yr','2Yr','3Yr','4Yr','5Yr','6Yr','7Yr','8Yr','9Yr']
    df = FixCols_postgress(df.copy(),ls_tags)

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

    # Convert numeric columns from strings to appropriate numeric types
    df[numeric_cols] = df[numeric_cols].apply(pd.to_numeric, errors='coerce')

    for col_date in datetime_cols:
        df[col_date] = pd.to_datetime(df[col_date], errors='coerce')

    df['mstar_active']=True  
    df['create_user'] = username
    df['create_datetime'] = datetime.now()
    df['update_datetime'] = datetime.now()

    new_cols, cols_rest = ReorderColumns_TrainingMonthEndPerformance(df)
    df = df[new_cols]
    
    return df

def TrainingMonthEndPerformance_TrainingTotalReturnsBestFitIndex(root, username = 'system'):

    # url = f'https://api.morningstar.com/v2/service/mf/iuxuxyqlhlz65v8a/universeid/{universeId}?accesscode={accesscode}'
    # response = requests.get(url)
    
    # # Parse the XML
    # root = ET.fromstring(response.content)

    # Initialize a list to store all the data
    data_list = []

    # Iterate through each 'data' element in the XML
    for data_elem in root.findall('data'):
        record = {}
        # Get the _id attribute
        record['mstar_id'] = data_elem.get('_id')
        
        # Get the api element
        api_elem = data_elem.find('api')
        if api_elem is not None:
            # Iterate through all child elements of api
            for child in api_elem:
                # Remove 'TTR-Category' prefix from tag names
                tag_name = child.tag.replace('TTR-Category', '')
                tag_name = camel_to_snake(tag_name)
                record[tag_name] = child.text
        
        # Only add records that have data (not just the _id)
        if len(record) > 1:  # More than just the _id field
            data_list.append(record)

    # Convert to DataFrame
    df = pd.DataFrame(data_list)
    df['mstar_active']=True  
    df['create_user'] = username
    df['create_datetime'] = datetime.now()
    df['update_datetime'] = datetime.now()
    
    return df

# Transform all

def Transform_Morningstar(diRoots, create_user):
    diMorningstar = {}

    # Define all API calls with corresponding metadata
    api_calls = {
        'PortfolioBreakdown_AUSSurveyedAssetAllocation': {
            'func': PortfolioBreakdown_AUSSurveyedAssetAllocation,
            'pk': ['mstar_id', 'asset_allocation']
        },
        'PortfolioBreakdown_APRASurveryedAssetAllocation': {
            'func': PortfolioBreakdown_APRASurveryedAssetAllocation,
            'pk': ['mstar_id', 'asset_allocation', 'api_category']
        },
        'PortfolioBreakdown_AssetAllocationAUS': {
            'func': PortfolioBreakdown_AssetAllocationAUS,
            'pk': ['mstar_id', 'asset_allocation']
        },
        'Fundamentals_FundshareClass': {
            'func': Fundamentals_FundshareClass,
            'pk': ['mstar_id']
        },
        'Fundamentals_APRAInvestmentStrategy': {
            'func': Fundamentals_APRAInvestmentStrategy,
            'pk': [('Fundamentals_APRAInvestmentStrategy_Allocations', ['mstar_id', 'type']),
                   ('Fundamentals_APRAInvestmentStrategy_HedgeFunds', ['mstar_id'])],
            'multi_output': True
        },
        'Fundamentals_PlatformBasicInfo': {
            'func': Fundamentals_PlatformBasicInfo,
            'pk': ['mstar_id', 'platform_id']
        },
        'Fundamentals_TargetStrategicAssetAllocation': {
            'func': Fundamentals_TargetStrategicAssetAllocation,
            'pk': ['mstar_id', 'type']
        },
        'Fundamentals_TradingExchangeSetailsV2': {
            'func': Fundamentals_TradingExchangeSetailsV2,
            'pk': ['mstar_id']
        },
        'FeeAndExpenses_AnnualReportFees': {
            'func': FeeAndExpenses_AnnualReportFees,
            'pk': ['mstar_id']
        },
        'FeeAndExpenses_AnnualReportFeesCategory': {
            'func': FeeAndExpenses_AnnualReportFeesCategory,
            'pk': ['mstar_id']
        },
        'FeeAndExpenses_AUSFinancialYearEndFeeV2': {
            'func': FeeAndExpenses_AUSFinancialYearEndFeeV2,
            'pk': ['mstar_id']
        },
        'FeeAndExpenses_AUSPDSFeeV2': {
            'func': FeeAndExpenses_AUSPDSFeeV2,
            'pk': ['mstar_id']
        },
        'FeeAndExpenses_ProspectusFee': {
            'func': FeeAndExpenses_ProspectusFee,
            'pk': ['mstar_id']
        },
        'RiskAndMeasures_RiskMeasures': {
            'func': RiskAndMeasures_RiskMeasures,
            'pk': ['mstar_id']
        },
        'RiskAndMeasures_RiskMeasuresCategory': {
            'func': RiskAndMeasures_RiskMeasuresCategory,
            'pk': ['mstar_id']
        },
        'RiskAndMeasures_RiskMeasures_BroadassetClassCategory': {
            'func': RiskAndMeasures_RiskMeasures_BroadassetClassCategory,
            'pk': ['mstar_id']
        },
        'RiskAndMeasures_RelativeRiskMeasures_BroadassetClass': {
            'func': RiskAndMeasures_RelativeRiskMeasures_BroadassetClass,
            'pk': ['mstar_id']
        },
        'RiskAndMeasures_MPTStatistics': {
            'func': RiskAndMeasures_MPTStatistics,
            'pk': ['mstar_id']
        },
        'TrainingMonthEndPerformance_TrainingTotalReturns': {
            'func': TrainingMonthEndPerformance_TrainingTotalReturns,
            'pk': ['mstar_id']
        },
        'TrainingMonthEndPerformance_TrainingTotalReturnsCategory': {
            'func': TrainingMonthEndPerformance_TrainingTotalReturnsCategory,
            'pk': ['mstar_id']
        }
    }

    for api_name, meta in api_calls.items():
        if api_name in diRoots.keys():
            try:
                if meta.get('multi_output'):
                    result = meta['func'](diRoots[api_name])
                    for (sub_name, sub_pk), df in zip(meta['pk'], result):
                        diMorningstar[sub_name] = {'df': df, 'pk': sub_pk}
                else:
                    df = meta['func'](diRoots[api_name])
                    diMorningstar[api_name] = {'df': df, 'pk': meta['pk']}

                # Build success record
                new_record = {
                    'api_name': api_name,
                    'reload_datetime': datetime.now(),
                    'success': True,
                    'error_description': 'Transform completed',
                    'create_user': create_user
                }

            except Exception as e:
                print(f"❌ Error processing {api_name} - transform: {e}\n")

                # Build failure record
                new_record = {
                    'api_name': api_name,
                    'reload_datetime': datetime.now(),
                    'success': False,
                    'create_user': create_user
                }

            df_new = pd.DataFrame([new_record])

            # Insert or update the extraction log
            insert_or_update_records(db_name, df_new, "APIs", ["api_name"])


    return diMorningstar

# Loading

def split_dataframe(df_new: pd.DataFrame,  df_old: pd.DataFrame, cols_check: list, cols_merge: list) -> dict:
    """
    Compares two versions of a DataFrame and categorizes records into:
    - New records (present only in new version)
    - Deleted records (present only in old version)
    - Updated records (present in both but with changes)
    - Unchanged records (present in both with no changes)
    
    Parameters:
    -----------
    df_new : pd.DataFrame
        The new version of the DataFrame
    df_old : pd.DataFrame
        The old version of the DataFrame
    cols_check : list
        List of columns to compare between versions
    cols_merge : list
        List of columns used as primary keys for merging
        
    Returns:
    --------
    dict
        Dictionary containing four DataFrames:
        - 'df_append': Records only in new version
        - 'df_delete': Records only in old version
        - 'df_same': Unchanged records
        - 'df_updated': Changed records
        
    Example:
    --------
    >>> cols_check = ['mstar_id', 'api_category', 'asset_allocation', 'effective_date', 'value']
    >>> cols_merge = ['mstar_id', 'api_category', 'asset_allocation']
    >>> result = split_dataframe(df_new, df_old, cols_check, cols_merge)
    """
    
    ls_id = df_old['id'].to_list()

    # Prepare
    df1 = df_new[cols_check + ['update_datetime']].copy()
    df2 = df_old[cols_check].copy()
    df1.columns = [f"{col}_new" if col not in cols_merge else col for col in cols_check] + ['update_datetime']
    df2.columns = [f"{col}_old" if col not in cols_merge else col for col in cols_check]

    # add id column
    df2['id'] = ls_id

    # Merge with indicator
    df_merged = pd.merge(df1, df2, how='outer', on=cols_merge, indicator=True)

    # Splits
    df_append = df_merged[df_merged['_merge'] == 'left_only'].reset_index(drop=True)
    df_delete = df_merged[df_merged['_merge'] == 'right_only'].reset_index(drop=True)
    df_both   = df_merged[df_merged['_merge'] == 'both'].reset_index(drop=True)

    # Which non-key cols to compare
    cols_to_compare = [c for c in cols_check if c not in cols_merge]

    # Build per-column “is updated?” masks, skipping rows where both sides are NaN
    update_masks = []
    for col in cols_to_compare:
        new = df_both[f"{col}_new"].astype(str)
        old = df_both[f"{col}_old"].astype(str)
        # only mark True when they differ and not both null
        mask = (~(new.isna() & old.isna())) & (new != old)
        update_masks.append(mask)

    # Combine with OR: any col changed → updated
    if update_masks:
        updated_flag = update_masks[0]
        for m in update_masks[1:]:
            updated_flag |= m
    else:
        updated_flag = pd.Series(False, index=df_both.index)

    df_both = df_both.copy()  # avoid setting-with-copy warning
    df_both['updated'] = updated_flag

    # Final splits
    df_same    = df_both[~df_both['updated']].reset_index(drop=True)
    df_updated = df_both[ df_both['updated']].reset_index(drop=True)

    diSplit = {'append': df_append,'delete': df_delete,'same': df_same,'updated': df_updated}

    # # Print result
    # string_=[]
    # for key in diSplit.keys():
    #     string_.append(f'{key} shape:{diSplit[key].shape}')
    # print('\n'.join(string_))

    
    return diSplit

def CompareTables(dfNew, dfOld, ls_primary_key, ls_to_check , p=True):

    diSplit = split_dataframe(dfNew, dfOld, ls_to_check, ls_primary_key)
    string_=[]
    for key in diSplit.keys():
        string_.append(f'{key} shape:{diSplit[key].shape}')
    
    if p:
        print('\n'.join(string_))

    return diSplit

##

def ExtractUniqueChanges(df, diTypes, ls_primary_key, cols_to_compare, compare=False):
    def safe_datetime(value):
        return value.to_pydatetime() if pd.notna(value) else None

    # diTypes = df.dtypes.to_dict()

    data = df.to_dict(orient='records')
    records = []
    for element in data:
        ditemp = {}
        for key in ls_primary_key:
              ditemp[key] = element[key]
        if compare:
            for key in cols_to_compare:
                if  str(element[key+'_old']) != str(element[key+'_new']):
                    ditemp[key+'_new'] = str(element[key+'_new'])
                    ditemp[key+'_old'] = str(element[key+'_old'])
        else:
            for key in cols_to_compare:
                value = element[key+'_new']
                if  str(element[key+'_old']) != str(value):
                    if 'datetime' in str(diTypes[key]):
                        ditemp[key] = safe_datetime(value)
                    elif 'float' in str(diTypes[key]):
                        ditemp[key] = float(value) if pd.notna(value) else None
                    elif 'int' in str(diTypes[key]):
                        ditemp[key] = int(value) if pd.notna(value) else None
                    elif 'bool' in str(diTypes[key]):
                        ditemp[key] = bool(value) if pd.notna(value) else None
                    else:
                        ditemp[key] = str(element[key+'_new'])
        ditemp['update_datetime'] = element['update_datetime']
        records.append(ditemp)
    return records


def GetCompareRecords_Updates(db_name, dfNew, table_name, ls_primary_key, ls_to_check):
    """
    ls_exclude = ['morningstar_status', 'create_user', 'create_datetime', 'update_datetime','reload_datetime']
    ls_to_check = [ col for col in dfNew.columns.to_list() if col not in ls_exclude]
    """
    
    query=f'''SELECT * FROM public."{table_name}" '''
    dfOld = query_table_to_dataframe(db_name,query,p=False)

    # diSplit = CompareTables(dfNew, dfOld, ls_primary_key, ls_to_check )
    diSplit = split_dataframe(dfNew,  dfOld,  ls_to_check, ls_primary_key)
    dfUpdated = diSplit['updated'].copy()

    cols_to_compare = [c for c in ls_to_check if c not in ls_primary_key]
    records = ExtractUniqueChanges(dfUpdated, ls_primary_key, cols_to_compare, True)

    return records

##

def UpdateCreateRemove_Morningstar(dfNew, table_name, ls_primary_key):

    query=f'''SELECT * FROM public."{table_name}" '''
    dfOld = query_table_to_dataframe(db_name,query,p=False)
    diTypes = dfOld.dtypes.to_dict()

    drop_cols = [col for col in dfNew.columns.to_list() if col not in dfOld.columns.to_list()]
    if drop_cols:
        dfNew = dfNew.drop(columns=drop_cols)

    ls_exclude = ['create_user', 'create_datetime', 'update_datetime','reload_datetime']
    ls_to_check = [ col for col in dfNew.columns.to_list() if col not in ls_exclude]

    diSplit = split_dataframe(dfNew,  dfOld,  ls_to_check, ls_primary_key)

    #############

    dfAppend = diSplit['append'].copy()
    cre_num = len(dfAppend)

    if cre_num > 0:

        dfAppend = pd.merge(dfNew, dfAppend[ls_primary_key],  how='inner', on = ls_primary_key )
        append_table_from_dataframe(dfAppend, table_name, db_name)

    #############
    
    dfClose = diSplit['delete'].copy()
    close_num = len(dfClose)

    if  close_num > 0:

        records = []
        for index in dfClose.index:
            di={}
            for pk in ls_primary_key:
                di[pk] = dfClose[pk][index]
            di['mstar_active'] = False
            di['update_datetime'] = datetime.now()
            records.append(di)
        insert_or_update_records_dict(db_name, records, table_name, ls_primary_key)


    #############
    dfUpdated = diSplit['updated'].copy()
    
    dfReopen = dfUpdated[dfUpdated['mstar_active_old']==False].reset_index(drop=True)
    dfUpdated = dfUpdated[dfUpdated['mstar_active_old']==True].reset_index(drop=True)

    reopen_num = len(dfReopen) 
    if  reopen_num > 0 :    

        cols_to_compare = [c for c in ls_to_check if c not in ls_primary_key]
        records = ExtractUniqueChanges(dfReopen, diTypes, ls_primary_key, cols_to_compare)
        records_reopen = []
        for record in records:
            record['mstar_active'] = True
            records_reopen.append(record)

        insert_or_update_records_dict(db_name, records_reopen, table_name, ls_primary_key)
    
    update_num = len(dfUpdated) 
    if  update_num > 0 :    
        
        cols_to_compare = [c for c in ls_to_check if c not in ls_primary_key]
        records = ExtractUniqueChanges(dfUpdated, diTypes, ls_primary_key, cols_to_compare)
        insert_or_update_records_dict(db_name, records, table_name, ls_primary_key)
    
    diTemp={}
    diTemp['update_num'] = update_num
    diTemp['reopen_num'] = reopen_num
    diTemp['close_num'] = close_num 
    diTemp['cre_num'] = cre_num 
    
    return diTemp

def Loading_Morningstar_db(diMorningstar, create_user = 'system'):

    records = []
    for table_name in diMorningstar.keys():
        try:
            diTemp = UpdateCreateRemove_Morningstar(diMorningstar[table_name]['df'], table_name, diMorningstar[table_name]['pk'])

            update_num = diTemp['update_num']
            reopen_num = diTemp['reopen_num']
            close_num = diTemp['close_num']
            cre_num = diTemp['cre_num']

            print(f"information loaded in '{db_name}' db, table '{table_name}' - updated ({str(update_num)}) - reopen ({str(reopen_num)}) - closed ({str(close_num)}) - created ({str(cre_num)})")


            # Build success record
            new_record = {
                'table_name': table_name,
                'num_records':len(diMorningstar[table_name]['df']),
                'num_create':diTemp['cre_num'],
                'num_update':diTemp['update_num'],
                'num_reopen':diTemp['reopen_num'],
                'num_close':diTemp['close_num'],
                'reload_datetime': datetime.now(),
                'success': True,
                'error_description': 'Load completed',
                'create_user': create_user
            }

        except Exception as e:
            

            # Build failure record
            new_record = {
                'table_name': table_name,
                'reload_datetime': datetime.now(),
                'success': False,
                'error_description': str(e),
                'create_user': create_user
            }

            print( f"❌ Error processing {table_name} - loading: {e}\n")
    
        records.append(new_record)

    # Insert or update the extraction log
    insert_or_update_records_dict(db_name, records, "APIs_Tables", ["table_name"])

def Loading_Morningstar_csv(diMorningstar, path=None):


    for api_name in diMorningstar.keys():
        try:
            now = datetime.now()
            file_name = api_name+'_('+now.strftime("%d%m%Y")+').csv'
            if path:
                file_path = os.path.join(path,file_name)
            else:
                path=os.path.join(Path.cwd().parent,'temp_files')
                file_path = os.path.join(path,file_name)

            RemoveFilesOrFolders(path, [api_name])

            dftemp = diMorningstar[api_name]['df']
            dftemp.to_csv(file_path)
            print(f"success: {api_name} - created \n")
        except Exception as e:
            print(f"error: {api_name} - {e} \n")

### Run 

def run_morningstar_full(universeId, accesscode, create_user, ls_apis=[]):

    diRoots = {}

    diRoots = Extract_Morningstar_manual(universeId, accesscode, create_user, diRoots, ls_apis)

    diMorningstar = Transform_Morningstar(diRoots, create_user)

    Loading_Morningstar_db(diMorningstar, create_user)

    return diRoots

def run_morningstar(config, ls_apis=[]):
    """Run ETL for Morningstar data source"""
    create_user = config['create_user']
    backoff = config['backoff']

    # Use default list if no APIs are provided
    if not ls_apis:
        ls_apis = ListAPIs

    error_counter = 0

    while len(ls_apis) > 0:

        for api_name in ls_apis:

            variables = config
            variables['api_name'] = api_name

            ## Extract
            diRoots, success = Extract_Morningstar(variables)

            if success:
                ls_apis.remove(api_name)
            else:
                error_counter = error_counter+1

            if error_counter > backoff:
                raise ValueError(f"⚠️ Error max number of extraction {str(backoff)}")

            ## Transform

            diMorningstar = Transform_Morningstar(diRoots, create_user)

            ## Load

            Loading_Morningstar_db(diMorningstar, create_user)




