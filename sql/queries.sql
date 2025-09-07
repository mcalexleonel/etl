
-- Rows that have been created today
SELECT * 
FROM public."PortfolioBreakdown_AUSSurveyedAssetAllocation"
WHERE mstar_active = 'true' 
  AND create_datetime::date = CURRENT_DATE;

-- Rows that have been closed today
SELECT * 
FROM public."PortfolioBreakdown_AUSSurveyedAssetAllocation"
WHERE mstar_active = 'false' 
  AND update_datetime::date = CURRENT_DATE;

-- Rows that have been updated today
SELECT * 
FROM public."PortfolioBreakdown_AUSSurveyedAssetAllocation"
WHERE mstar_active = 'true' 
  AND update_datetime::date = CURRENT_DATE;


