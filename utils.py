

import re
import pandas as pd
from datetime import datetime 
import os
import shutil
# import logging
# from opensearch_logger import OpenSearchHandler
# from dotenv import load_dotenv

# load_dotenv()

# handler = OpenSearchHandler(
#     index_name=os.getenv('ENVIRONMENT'),
#     hosts=os.getenv('OPENSEARCH_LOG_HOST'),
#     http_compress=True,
#     use_ssl=os.getenv('OPENSEARCH_LOG_SSL', False).lower() == 'true',
#     verify_certs=os.getenv('OPENSEARCH_LOG_SSL', False).lower() == 'true',
#     ssl_assert_hostname=os.getenv('OPENSEARCH_LOG_SSL', False).lower() == 'true',
#     ssl_show_warn=os.getenv('OPENSEARCH_LOG_SSL', False).lower() == 'true',
# )

# logger = logging.getLogger(__name__)
# logger.setLevel(logging.INFO)
# logger.addHandler(handler)

def camel_to_snake(name: str) -> str:
    return re.sub(r'(?<!^)(?=[A-Z])', '_', name).lower()

def FixCols_postgress(dfMain,ls_tags):
    df = dfMain.copy()
    cols_ls = []
    for col in df.columns.to_list():
        var = col
        for tag in ls_tags:
            if tag in col:
                var = var.replace(tag,'_'+tag.lower())
        var = camel_to_snake(var)
        var = var[1:] if var[0] == '_' else var
        var = var.replace('__','_')
        cols_ls.append(var)
    df.columns = cols_ls 
    return df


## random 

def SustractList(lst1, lst2):
    listSustract = [x for x in set(lst1) if x not in lst2]
    return list(set(listSustract))

def IntersectionList(lst1, lst2):
    return list(set(lst1).intersection(lst2))

###

def RemoveFilesOrFolders(source_folder, files_to_remove):

    # fetch all files
    for file_name in os.listdir(source_folder):
        for report_code in  files_to_remove:
            if report_code in file_name:
                source = os.path.join(source_folder,file_name)
                if os.path.isfile(source):
                    try:
                        os.remove(source)
                    except:
                        print('error - removing file: '+ source )  
                elif os.path.isdir(source):
                    try:
                        shutil.rmtree(source)
                    except:
                        print('error - removing folder: '+ source )
                else:
                    print(f'cant remove for permit issue or missing file: {source}')


###

def Long_Promedio_Columna_DataFrame(df, just_long = False):

    if just_long:
        for col in df.columns:
            if df[col].dtype == 'object':
                max_len = df[col].astype(str).map(len).max()
                avg_len = df[col].astype(str).map(len).mean()
                if max_len > 10000:
                    print(f'🚨 Columna sospechosa: {col} | Max length: {max_len}| Avg length: {avg_len:.2f}')
    else:
        # Revisar longitud promedio y máxima de texto por columna
        for col in df.columns:
            if df[col].dtype == 'object':
                max_len = df[col].astype(str).map(len).max()
                avg_len = df[col].astype(str).map(len).mean()
                print(f'🧪 Columna: {col} | Max length: {max_len} | Avg length: {avg_len:.2f}')

def ReorderList(lst_main, first=[],last=[],drop=[]):
    to_drop = list(set(first+last+drop))
    center = lst_main
    for re in to_drop:
        try:
            lst_main.remove(re)
        except:
            print(f'element {re} is not in list')
    new_order = first + center + last
    return new_order


def FixHeadColumnToOneLine(dfMain):
    df = dfMain.copy()
    df.columns = ['_'.join(col) for col in df.columns]
    return df


####

def ConvertStringsColumns(dfMain, columns):
    dftemp = dfMain.copy()
    for col in columns:
        
        if str(dftemp[col].dtype) != 'object':
            if 'int' in str(dftemp[col].dtype):
                dftemp[col] = dftemp[col].astype(float)
                dftemp[col] = dftemp[col].astype(str)
            else:
                dftemp[col] = dftemp[col].astype(str)
    return dftemp

###

def TransformColumnsToObjects(df):

    dfMain = df.copy()
    dfDtypes = pd.DataFrame(dfMain.dtypes).reset_index()
    dfDtypes.columns = ['column_name', 'column_type']
    for index in dfDtypes.index:
        column_name =  dfDtypes['column_name'][index]
        dtype_ =  str(dfDtypes['column_type'][index])
        if 'int' in dtype_:
            dfMain[column_name]  = dfMain[column_name].astype(float).astype(str)
        elif dtype_ != 'object':
            dfMain[column_name]  = dfMain[column_name].astype(str)
    
    return dfMain


def ReorderColumns_TrainingMonthEndPerformance(df):
    
    dftemp = df.copy()
    
    ##
    start_cols = ['mstar_id','month_end_date']
    last_cols = ['mstar_active','create_user','create_datetime','update_datetime']
    
    ###
    
    tags = ['_end_date','id']
    for i in range(20):
        tags.append(f'_{str(20 - i)}yr')
    for i in range(20):
        tags.append(f'_{str(20 - i)}mth')
    tags = tags + ['_ytd','_since_inception']
    
    ###
    
    cols_all = dftemp.columns.to_list()
    
    ###
    cols_rest = SustractList(SustractList(cols_all, start_cols), last_cols)
    
    ls_section = ['cumulative_return','primary_index','secondary_index','ppi_']
    body_list = []
    for section in ls_section:
        ls_temp=[]
        for col in cols_rest:
            if section in col:
                ls_temp.append(col)     
        ls_reorder=[]
        for tag in tags:
            for col in ls_temp:
                if tag in col:
                    ls_reorder.append(col)
        body_list = body_list + ls_reorder
    
    ###
    cols_rest = SustractList(cols_rest, body_list)
    
    ls_section = ['return']
    for section in ls_section:
        ls_temp=[]
        for col in cols_rest:
            if section in col:
                ls_temp.append(col)     
        ls_reorder=[]
        for tag in tags:
            for col in ls_temp:
                if tag in col:
                    ls_reorder.append(col)
        body_list = body_list + ls_reorder
    
    cols_rest = SustractList(cols_rest, body_list)
    new_cols = start_cols + body_list + last_cols
    
    return new_cols, cols_rest

####

def signature():

    def Print_P():  
        rows=[]
        for i in range(10):
            if i ==0:
                rows.append('****************     ')
            elif i ==5:
                rows.append('****************     ')
            elif i in (2,3):
                rows.append('*****        *****   ')
            elif i in (6,7,8,9):
                rows.append('*****                ')
            else:
                rows.append('******************   ')
        return rows
        
    def Print_A():
        rows=[]
        for i in range(10):
            if i ==0:
                rows.append('  **************     ')
            elif i in (2,3, 6,7,8,9):
                rows.append('*****        *****   ')
            else:
                rows.append('******************   ')
        return rows
    
    def Print_D():
        rows=[]
        for i in range(10):
            if i in (0,9):
                rows.append('****************     ')
            elif i in (3,4,5,6):
                rows.append('*****        *****   ')
            elif i in (2,7):
                rows.append('*****       ******   ')
            else:
                rows.append('******************   ')
        return rows
    
    def Print_U():
        rows=[]
        for i in range(10):
            if i == 9:
                rows.append('  **************     ')
            elif i in (0,1,2,3,4,5,6,7):
                rows.append('*****        *****   ')
            else:
                rows.append('******************   ')
        return rows
    
    rows_p = Print_P()
    rows_a = Print_A()
    rows_d = Print_D()
    rows_u = Print_U()
    
    rows=[]
    for p,a,d,u in zip(rows_p,rows_a,rows_d,rows_u):
        rows.append(p+a+d+u+a)

    line_sep = rows[0].replace('*', '-').replace(' ', '-')
    print(line_sep + "\n")
    print('\n'+ '\n'.join(rows) + '\n')
    print('Morningstar ETL Pipeline \n')
    print('Version: 1.1 | Date: 5 June 2025 \n')
    print('Author: Alex Martinez \n')
    print(line_sep + "\n")


def GenStartTables():

    ls_tables = ['FeeAndExpenses_AUSFinancialYearEndFeeV2',
        'FeeAndExpenses_AUSPDSFeeV2',
        'FeeAndExpenses_AnnualReportFees',
        'FeeAndExpenses_AnnualReportFeesCategory',
        'FeeAndExpenses_ProspectusFee',
        'Fundamentals_APRAInvestmentStrategy_Allocations',
        'Fundamentals_APRAInvestmentStrategy_HedgeFunds',
        'Fundamentals_FundshareClass',
        'Fundamentals_PlatformBasicInfo',
        'Fundamentals_TargetStrategicAssetAllocation',
        'Fundamentals_TradingExchangeSetailsV2',
        'PortfolioBreakdown_APRASurveryedAssetAllocation',
        'PortfolioBreakdown_AUSSurveyedAssetAllocation',
        'PortfolioBreakdown_AssetAllocationAUS',
        'RiskAndMeasures_MPTStatistics',
        'RiskAndMeasures_RelativeRiskMeasures_BroadassetClass',
        'RiskAndMeasures_RiskMeasures',
        'RiskAndMeasures_RiskMeasuresCategory',
        'RiskAndMeasures_RiskMeasures_BroadassetClassCategory',
        'TrainingMonthEndPerformance_TrainingTotalReturns',
        'TrainingMonthEndPerformance_TrainingTotalReturnsCategory']

    ls_apis = ['_'.join(api.split('_')[:2]) if 'Allocations'in api or 'HedgeFunds' in api else api for api in ls_tables]

    dfTables = pd.DataFrame({'table_name':ls_tables,'api_name':ls_apis})

    dfTables['num_records'] = 0
    dfTables['num_create'] = 0
    dfTables['num_update'] = 0
    dfTables['num_reopen'] = 0
    dfTables['num_close'] = 0

    dfTables['success'] = False

    dfTables['create_user'] = os.getenv('ETL_USER')
    dfTables['create_datetime'] = datetime.now()
    dfTables['update_datetime'] = datetime.now()
    dfTables['reload_datetime'] = datetime.now()
    dfTables['error_description'] = 'Starting table'

    ls_apis = sorted(list(set(ls_apis)))
    dfAPIs = pd.DataFrame({'api_name':ls_apis})

    dfAPIs['success'] = False
    dfAPIs['is_active'] = True

    dfAPIs['create_user'] = os.getenv('ETL_USER')
    dfAPIs['create_datetime'] = datetime.now()
    dfAPIs['update_datetime'] = datetime.now()
    dfAPIs['reload_datetime'] = datetime.now()
    dfAPIs['error_description'] = 'Starting table'

    requirement_tables = ["APIs","APIs_Tables"] + dfTables['table_name'].to_list()


    return requirement_tables, dfAPIs, dfTables

    
