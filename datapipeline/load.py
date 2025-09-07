
import os
from datetime import datetime 
import pandas as pd

from conn import EstablishConnection

class MorningstarLoader:

    def __init__(self):
        self.db_conn = EstablishConnection()
        self.username = os.getenv('ETL_USER')
        self.db_name = os.getenv('POSTGRES_DATABASE')
        self.api_calls = {
                            'PortfolioBreakdown_AUSSurveyedAssetAllocation': {
                                'pk': ['mstar_id', 'asset_allocation']
                            },
                            'PortfolioBreakdown_APRASurveryedAssetAllocation': {
                                'pk': ['mstar_id', 'asset_allocation', 'api_category']
                            },
                            'PortfolioBreakdown_AssetAllocationAUS': {
                                'pk': ['mstar_id', 'asset_allocation']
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
                        }

    def split_dataframe(self, df_new: pd.DataFrame,  df_old: pd.DataFrame, cols_check: list, cols_merge: list) -> dict:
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
        df1 = df_new[cols_check + ['update_datetime']].copy()
        df2 = df_old[cols_check].copy()
        df1.columns = [f"{col}_new" if col not in cols_merge else col for col in cols_check] + ['update_datetime']
        df2.columns = [f"{col}_old" if col not in cols_merge else col for col in cols_check]
        df2['id'] = ls_id
        df_merged = pd.merge(df1, df2, how='outer', on=cols_merge, indicator=True)
        df_append = df_merged[df_merged['_merge'] == 'left_only'].reset_index(drop=True)
        df_delete = df_merged[df_merged['_merge'] == 'right_only'].reset_index(drop=True)
        df_both   = df_merged[df_merged['_merge'] == 'both'].reset_index(drop=True)
        cols_to_compare = [c for c in cols_check if c not in cols_merge]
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
        df_same    = df_both[~df_both['updated']].reset_index(drop=True)
        df_updated = df_both[ df_both['updated']].reset_index(drop=True)

        diSplit = {'append': df_append,'delete': df_delete,'same': df_same,'updated': df_updated}
        
        return diSplit

    def ExtractUniqueChanges(self, df, diTypes, ls_primary_key, cols_to_compare, compare=False):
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

    def UpdateCreateRemove_Morningstar(self, table_name: str, dfNew, ls_primary_key: list):


        dfOld = self.db_conn.query_table_to_dataframe(f'''SELECT * FROM public."{table_name}" ''')
        diTypes = dfOld.dtypes.to_dict()

        # Convertimos las columnas de dfOld a un set para búsquedas rápidas
        old_cols = set(dfOld.columns)

        # Seleccionamos solo las columnas que existen en dfOld
        dfNew = dfNew[[col for col in dfNew.columns if col in old_cols]]

        ls_exclude = ['create_user', 'create_datetime', 'update_datetime','reload_datetime']
        ls_to_check = [ col for col in dfNew.columns.to_list() if col not in ls_exclude]

        diSplit = self.split_dataframe(dfNew,  dfOld,  ls_to_check, ls_primary_key)

        #############

        dfAppend = diSplit['append'].copy()
        cre_num = len(dfAppend)

        if cre_num > 0:

            dfAppend = pd.merge(dfNew, dfAppend[ls_primary_key],  how='inner', on = ls_primary_key )
            self.db_conn.append_table_from_dataframe(dfAppend, table_name)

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
            self.db_conn.insert_or_update_records_dict(records, table_name, ls_primary_key)


        #############
        dfUpdated = diSplit['updated'].copy()
        dfReopen = dfUpdated[dfUpdated['mstar_active_old']==False].reset_index(drop=True)
        dfUpdated = dfUpdated[dfUpdated['mstar_active_old']==True].reset_index(drop=True)

        reopen_num = len(dfReopen) 
        if  reopen_num > 0 :    

            cols_to_compare = [c for c in ls_to_check if c not in ls_primary_key]
            records = self.ExtractUniqueChanges(dfReopen, diTypes, ls_primary_key, cols_to_compare)
            records_reopen = []
            for record in records:
                record['mstar_active'] = True
                records_reopen.append(record)

            self.db_conn.insert_or_update_records_dict( records_reopen, table_name, ls_primary_key)
        
        update_num = len(dfUpdated) 
        if  update_num > 0 :    
            
            cols_to_compare = [c for c in ls_to_check if c not in ls_primary_key]
            records = self.ExtractUniqueChanges(dfUpdated, diTypes, ls_primary_key, cols_to_compare)
            self.db_conn.insert_or_update_records_dict(records, table_name, ls_primary_key)
        
        diTemp={}
        diTemp['update_num'] = update_num
        diTemp['reopen_num'] = reopen_num
        diTemp['close_num'] = close_num 
        diTemp['cre_num'] = cre_num 
        
        return diTemp

    def load(self, api_name: str, result: list, api_record: dict):

        affected_rows = self.db_conn.insert_or_update_records_dict(
            data=[api_record],          # Debe ser una lista de dicts
            table_name="APIs",
            key_columns=["api_name"]    # Clave única para ON CONFLICT
        )
        print(f"✅ Registros insertados o actualizados: {affected_rows}")

        diMorningstar={}
        if self.api_calls.get(api_name):
            meta = self.api_calls[api_name]
            if meta.get('multi_output'):
                for (sub_name, sub_pk), df in zip(meta['pk'], result):
                    diMorningstar[sub_name] = {'df': df, 'pk': sub_pk}
            else:
                diMorningstar[api_name] = {'df': result[0], 'pk': meta.get('pk')}
        else:
            diMorningstar[api_name] = {'df': result[0], 'pk': ['mstar_id']}

        records = []

        for table_name in diMorningstar.keys():

            dftemp = diMorningstar[table_name]['df']
            ls_pk = diMorningstar[table_name]['pk']

            try:
                diTemp = self.UpdateCreateRemove_Morningstar(table_name, dftemp,  ls_pk)
                update_num = diTemp['update_num']
                reopen_num = diTemp['reopen_num']
                close_num = diTemp['close_num']
                cre_num = diTemp['cre_num']

                print(f"information loaded in '{self.db_name}' db, table '{table_name}' - updated ({str(update_num)}) - reopen ({str(reopen_num)}) - closed ({str(close_num)}) - created ({str(cre_num)})")

                # Build success record
                new_record = {
                    'table_name': table_name,
                    'num_records':len(dftemp),
                    'num_create':diTemp['cre_num'],
                    'num_update':diTemp['update_num'],
                    'num_reopen':diTemp['reopen_num'],
                    'num_close':diTemp['close_num'],
                    'reload_datetime': datetime.now(),
                    'success': True,
                    'error_description': 'Load completed',
                    'create_user': self.username
                }

            except Exception as e:
        
                # Build failure record
                new_record = {
                    'table_name': table_name,
                    'reload_datetime': datetime.now(),
                    'success': False,
                    'error_description': str(e),
                    'create_user': self.username
                }

                print( f"❌ Error processing {table_name} - loading: {e}\n")
        
            records.append(new_record)

        # Insert or update the extraction log
        affected_rows = self.db_conn.insert_or_update_records_dict(records, "APIs_Tables", ["table_name"])

        print(f"✅ Registros insertados o actualizados: {affected_rows}")


