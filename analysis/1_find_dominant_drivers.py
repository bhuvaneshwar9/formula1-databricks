# Databricks notebook source
# =============================================================================
# FORMULA 1 DATA PIPELINE — Analysis: Dominant Drivers
# =============================================================================
# Source  : f1_gold.driver_standings  /  f1_silver.race_results
# Purpose : Identify the most dominant drivers across all eras and by decade
# =============================================================================

# COMMAND ----------

# MAGIC %md
# MAGIC ## F1 Dominant Drivers Analysis
# MAGIC
# MAGIC This notebook analyses driver dominance using three lenses:
# MAGIC 1. **All-time** — minimum 50 race starts, ranked by avg points per race
# MAGIC 2. **By decade** — who dominated each era of the sport
# MAGIC 3. **Points progression** — top 5 drivers' career arc for visualisation

# COMMAND ----------

# MAGIC %sql
# MAGIC -- =========================================================================
# MAGIC -- Cell 1: All-time dominant drivers (min 50 race starts)
# MAGIC -- Metric: average points per race (normalises across different scoring eras)
# MAGIC -- =========================================================================
# MAGIC
# MAGIC CREATE OR REPLACE TEMP VIEW v_dominant_drivers AS
# MAGIC SELECT
# MAGIC     driver_name,
# MAGIC     driver_nationality,
# MAGIC     SUM(total_points)                               AS career_points,
# MAGIC     SUM(wins)                                       AS career_wins,
# MAGIC     SUM(total_races)                                AS total_races,
# MAGIC     ROUND(SUM(wins) / SUM(total_races) * 100, 2)   AS win_pct,
# MAGIC     ROUND(SUM(total_points) / SUM(total_races), 2) AS avg_points_per_race,
# MAGIC     MIN(race_year)                                  AS first_season,
# MAGIC     MAX(race_year)                                  AS last_season,
# MAGIC     CONCAT(MIN(race_year), '–', MAX(race_year))    AS era
# MAGIC FROM f1_gold.driver_standings
# MAGIC GROUP BY driver_name, driver_nationality
# MAGIC HAVING SUM(total_races) >= 50
# MAGIC ORDER BY avg_points_per_race DESC;
# MAGIC
# MAGIC SELECT * FROM v_dominant_drivers LIMIT 25;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- =========================================================================
# MAGIC -- Cell 2: Top 10 all-time dominant drivers — clean ranked table
# MAGIC -- =========================================================================
# MAGIC
# MAGIC SELECT
# MAGIC     ROW_NUMBER() OVER (ORDER BY avg_points_per_race DESC) AS `rank`,
# MAGIC     driver_name,
# MAGIC     driver_nationality,
# MAGIC     era,
# MAGIC     total_races,
# MAGIC     career_wins,
# MAGIC     CONCAT(win_pct, '%')          AS win_percentage,
# MAGIC     avg_points_per_race           AS avg_pts_per_race,
# MAGIC     career_points
# MAGIC FROM v_dominant_drivers
# MAGIC ORDER BY avg_points_per_race DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- =========================================================================
# MAGIC -- Cell 3: Dominant drivers by decade
# MAGIC -- Shows who dominated each 10-year era of Formula 1
# MAGIC -- =========================================================================
# MAGIC
# MAGIC CREATE OR REPLACE TEMP VIEW v_driver_decade AS
# MAGIC SELECT
# MAGIC     driver_name,
# MAGIC     driver_nationality,
# MAGIC     FLOOR(race_year / 10) * 10              AS decade,
# MAGIC     SUM(total_points)                        AS decade_points,
# MAGIC     SUM(wins)                                AS decade_wins,
# MAGIC     SUM(total_races)                         AS decade_races,
# MAGIC     ROUND(SUM(total_points)/SUM(total_races), 2) AS avg_pts
# MAGIC FROM f1_gold.driver_standings
# MAGIC GROUP BY driver_name, driver_nationality, FLOOR(race_year / 10) * 10
# MAGIC HAVING SUM(total_races) >= 10;
# MAGIC
# MAGIC -- Rank drivers within each decade
# MAGIC SELECT
# MAGIC     decade,
# MAGIC     CONCAT(decade, 's')                      AS era,
# MAGIC     driver_name,
# MAGIC     driver_nationality,
# MAGIC     decade_races,
# MAGIC     decade_wins,
# MAGIC     avg_pts,
# MAGIC     RANK() OVER (PARTITION BY decade ORDER BY avg_pts DESC) AS decade_rank
# MAGIC FROM v_driver_decade
# MAGIC ORDER BY decade DESC, decade_rank ASC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- =========================================================================
# MAGIC -- Cell 4: Decade champions — #1 driver in each decade
# MAGIC -- =========================================================================
# MAGIC
# MAGIC WITH decade_ranked AS (
# MAGIC     SELECT
# MAGIC         driver_name,
# MAGIC         FLOOR(race_year / 10) * 10           AS decade,
# MAGIC         SUM(total_points)                     AS decade_points,
# MAGIC         SUM(wins)                             AS decade_wins,
# MAGIC         SUM(total_races)                      AS decade_races,
# MAGIC         ROUND(SUM(total_points)/SUM(total_races), 2) AS avg_pts,
# MAGIC         RANK() OVER (
# MAGIC             PARTITION BY FLOOR(race_year / 10) * 10
# MAGIC             ORDER BY SUM(total_points)/SUM(total_races) DESC
# MAGIC         ) AS rn
# MAGIC     FROM f1_gold.driver_standings
# MAGIC     GROUP BY driver_name, FLOOR(race_year / 10) * 10
# MAGIC     HAVING SUM(total_races) >= 10
# MAGIC )
# MAGIC SELECT
# MAGIC     CONCAT(decade, 's')  AS decade,
# MAGIC     driver_name          AS dominant_driver,
# MAGIC     decade_wins          AS wins,
# MAGIC     decade_races         AS races,
# MAGIC     avg_pts              AS avg_points_per_race
# MAGIC FROM decade_ranked
# MAGIC WHERE rn = 1
# MAGIC ORDER BY decade DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- =========================================================================
# MAGIC -- Cell 5: Points progression for top 5 all-time drivers (season by season)
# MAGIC -- Best used with a Line Chart visualisation in Databricks
# MAGIC -- X-axis: race_year | Y-axis: cumulative_points | Series: driver_name
# MAGIC -- =========================================================================
# MAGIC
# MAGIC WITH top5 AS (
# MAGIC     SELECT driver_name
# MAGIC     FROM v_dominant_drivers
# MAGIC     ORDER BY avg_points_per_race DESC
# MAGIC     LIMIT 5
# MAGIC )
# MAGIC SELECT
# MAGIC     ds.race_year,
# MAGIC     ds.driver_name,
# MAGIC     SUM(ds.total_points) OVER (
# MAGIC         PARTITION BY ds.driver_name
# MAGIC         ORDER BY ds.race_year
# MAGIC         ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
# MAGIC     ) AS cumulative_points,
# MAGIC     ds.total_points AS season_points,
# MAGIC     ds.wins         AS season_wins
# MAGIC FROM f1_gold.driver_standings ds
# MAGIC INNER JOIN top5 t ON ds.driver_name = t.driver_name
# MAGIC ORDER BY ds.driver_name, ds.race_year;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- =========================================================================
# MAGIC -- Cell 6: Championship consistency — seasons finishing P1, P2, P3
# MAGIC -- =========================================================================
# MAGIC
# MAGIC SELECT
# MAGIC     driver_name,
# MAGIC     COUNT(CASE WHEN driver_standing = 1 THEN 1 END) AS championships,
# MAGIC     COUNT(CASE WHEN driver_standing = 2 THEN 1 END) AS runner_up,
# MAGIC     COUNT(CASE WHEN driver_standing = 3 THEN 1 END) AS third_place,
# MAGIC     COUNT(CASE WHEN driver_standing <= 3 THEN 1 END) AS podium_seasons,
# MAGIC     COUNT(*)                                          AS total_seasons
# MAGIC FROM f1_gold.driver_standings
# MAGIC GROUP BY driver_name
# MAGIC HAVING COUNT(CASE WHEN driver_standing = 1 THEN 1 END) >= 1
# MAGIC ORDER BY championships DESC, runner_up DESC
# MAGIC LIMIT 20;
