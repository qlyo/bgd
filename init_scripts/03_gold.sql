DROP TABLE IF EXISTS gold_early_access_analysis;

CREATE TABLE gold_early_access_analysis AS
SELECT 
    app_name,
    COUNT(*) AS total_reviews,
    
    -- === FAZA EARLY ACCESS ===
    SUM(CASE WHEN early_access = TRUE THEN 1 ELSE 0 END) AS ea_total_reviews,
    SUM(CASE WHEN early_access = TRUE AND is_recommended = TRUE THEN 1 ELSE 0 END) AS ea_positive_reviews,
    SUM(CASE WHEN early_access = TRUE AND is_recommended = FALSE THEN 1 ELSE 0 END) AS ea_negative_reviews,
    ROUND(AVG(CASE WHEN early_access = TRUE THEN playtime_hours END), 2) AS ea_avg_playtime_hrs,
    
    -- === FAZA PO PREMIERZE (RELEASE) ===
    SUM(CASE WHEN early_access = FALSE THEN 1 ELSE 0 END) AS release_total_reviews,
    SUM(CASE WHEN early_access = FALSE AND is_recommended = TRUE THEN 1 ELSE 0 END) AS release_positive_reviews,
    SUM(CASE WHEN early_access = FALSE AND is_recommended = FALSE THEN 1 ELSE 0 END) AS release_negative_reviews,
    ROUND(AVG(CASE WHEN early_access = FALSE THEN playtime_hours END), 2) AS release_avg_playtime_hrs

FROM silver_steam_reviews
GROUP BY app_name

-- FILTRY BIZNESOWE (Tylko sensowne dane)
HAVING COUNT(*) > 500 
   -- Gra musi mieć przynajmniej jedną recenzję w fazie Early Access
   AND SUM(CASE WHEN early_access = TRUE THEN 1 ELSE 0 END) > 0 
   -- Gra musi mieć przynajmniej jedną recenzję po oficjalnej premierze
   AND SUM(CASE WHEN early_access = FALSE THEN 1 ELSE 0 END) > 0

ORDER BY total_reviews DESC;