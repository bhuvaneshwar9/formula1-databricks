# Databricks notebook source
# =============================================================================
# FORMULA 1 DATA PIPELINE — Analysis: Dominant Constructors / Teams
# =============================================================================
# Source  : f1_gold.constructor_standings  /  f1_silver.race_results
# Purpose : Constructor dominance across all eras and by decade,
#           plus head-to-head team comparisons
# =============================================================================

# COMMAND ----------

# MAGIC %md
# MAGIC ## F1 Dominant Constructors Analysis
# MAGIC
# MAGIC Analysing team dominance across the sport's history:
# MAGIC 1. **All-time** — minimum 100 race entries, ranked by avg points per race
# MAGIC 2. **By decade** — era-defining teams
# MAGIC 3. **Head-to-head** — direct comparison between selected constructors

# COMMAND ----------

# MAGIC %sql
# MAGIC -- =========================================================================
# MAGIC -- Cell 1: All-time dominant constructors (min 100 race entries)
# MAGIC -- =========================================================================
# MAGIC
# MAGIC CREATE OR REPLACE TEMP VIEW v_dominant_constructors AS
# MAGIC SELECT
# MAGIC     constructor_name,
# MAGIC     SUM(total_points)                                AS career_points,
# MAGIC     SUM(wins)                                        AS career_wins,
# MAGIC     SUM(total_races)                                 AS total_race_entries,
# MAGIC     ROUND(SUM(wins) / SUM(total_races) * 100, 2)    AS win_pct,
# MAGIC     ROUND(SUM(total_points) / SUM(total_races), 2)  AS avg_points_per_race,
# MAGIC     COUNT(DISTINCT race_year)                        AS seasons_active,
# MAGIC     MIN(race_year)                                   AS first_season,
# MAGIC     MAX(race_year)                                   AS last_season,
# MAGIC     CONCAT(MIN(race_year), '–', MAX(race_year))     AS era
# MAGIC FROM f1_gold.constructor_standings
# MAGIC GROUP BY constructor_name
# MAGIC HAVING SUM(total_races) >= 100
# MAGIC ORDER BY avg_points_per_race DESC;
# MAGIC
# MAGIC SELECT * FROM v_dominant_constructors LIMIT 20;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- =========================================================================
# MAGIC -- Cell 2: Top 10 constructors ranked table
# MAGIC -- =========================================================================
# MAGIC
# MAGIC SELECT
# MAGIC     ROW_NUMBER() OVER (ORDER BY avg_points_per_race DESC) AS `rank`,
# MAGIC     constructor_name,
# MAGIC     era,
# MAGIC     seasons_active,
# MAGIC     total_race_entries,
# MAGIC     career_wins,
# MAGIC     CONCAT(win_pct, '%')   AS win_percentage,
# MAGIC     avg_points_per_race,
# MAGIC     career_points
# MAGIC FROM v_dominant_constructors
# MAGIC ORDER BY avg_points_per_race DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- =========================================================================
# MAGIC -- Cell 3: Constructor dominance by decade
# MAGIC -- =========================================================================
# MAGIC
# MAGIC CREATE OR REPLACE TEMP VIEW v_constructor_decade AS
# MAGIC SELECT
# MAGIC     constructor_name,
# MAGIC     FLOOR(race_year / 10) * 10               AS decade,
# MAGIC     SUM(total_points)                         AS decade_points,
# MAGIC     SUM(wins)                                 AS decade_wins,
# MAGIC     SUM(total_races)                          AS decade_races,
# MAGIC     ROUND(SUM(total_points)/SUM(total_races), 2) AS avg_pts,
# MAGIC     RANK() OVER (
# MAGIC         PARTITION BY FLOOR(race_year / 10) * 10
# MAGIC         ORDER BY SUM(total_points)/SUM(total_races) DESC
# MAGIC     ) AS decade_rank
# MAGIC FROM f1_gold.constructor_standings
# MAGIC GROUP BY constructor_name, FLOOR(race_year / 10) * 10
# MAGIC HAVING SUM(total_races) >= 20;
# MAGIC
# MAGIC SELECT
# MAGIC     CONCAT(decade, 's') AS era,
# MAGIC     decade_rank         AS `rank`,
# MAGIC     constructor_name,
# MAGIC     decade_races        AS races,
# MAGIC     decade_wins         AS wins,
# MAGIC     avg_pts             AS avg_points_per_race
# MAGIC FROM v_constructor_decade
# MAGIC WHERE decade_rank <= 5
# MAGIC ORDER BY decade DESC, decade_rank;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- =========================================================================
# MAGIC -- Cell 4: Decade-dominant team — #1 constructor per decade
# MAGIC -- =========================================================================
# MAGIC
# MAGIC WITH decade_winner AS (
# MAGIC     SELECT *,
# MAGIC            ROW_NUMBER() OVER (PARTITION BY decade ORDER BY avg_pts DESC) AS rn
# MAGIC     FROM v_constructor_decade
# MAGIC )
# MAGIC SELECT
# MAGIC     CONCAT(decade, 's') AS decade,
# MAGIC     constructor_name    AS dominant_team,
# MAGIC     decade_wins         AS wins,
# MAGIC     decade_races        AS races,
# MAGIC     avg_pts             AS avg_points_per_race
# MAGIC FROM decade_winner
# MAGIC WHERE rn = 1
# MAGIC ORDER BY decade DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- =========================================================================
# MAGIC -- Cell 5: Head-to-head constructor comparison
# MAGIC -- Edit the IN list to compare your teams of interest
# MAGIC -- =========================================================================
# MAGIC
# MAGIC SELECT
# MAGIC     race_year,
# MAGIC     constructor_name,
# MAGIC     total_points,
# MAGIC     wins,
# MAGIC     total_races,
# MAGIC     constructor_standing,
# MAGIC     ROUND(total_points / total_races, 2) AS points_per_race
# MAGIC FROM f1_gold.constructor_standings
# MAGIC WHERE constructor_name IN (
# MAGIC     'Ferrari', 'McLaren', 'Mercedes', 'Red Bull', 'Williams'
# MAGIC )
# MAGIC ORDER BY race_year DESC, constructor_standing;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- =========================================================================
# MAGIC -- Cell 6: Season-by-season points for top 5 teams (for line chart)
# MAGIC -- X-axis: race_year | Y-axis: total_points | Series: constructor_name
# MAGIC -- =========================================================================
# MAGIC
# MAGIC WITH top5_teams AS (
# MAGIC     SELECT constructor_name
# MAGIC     FROM v_dominant_constructors
# MAGIC     ORDER BY avg_points_per_race DESC
# MAGIC     LIMIT 5
# MAGIC )
# MAGIC SELECT
# MAGIC     cs.race_year,
# MAGIC     cs.constructor_name,
# MAGIC     cs.total_points          AS season_points,
# MAGIC     cs.wins                  AS season_wins,
# MAGIC     cs.constructor_standing,
# MAGIC     SUM(cs.total_points) OVER (
# MAGIC         PARTITION BY cs.constructor_name
# MAGIC         ORDER BY cs.race_year
# MAGIC         ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
# MAGIC     )                        AS cumulative_points
# MAGIC FROM f1_gold.constructor_standings cs
# MAGIC INNER JOIN top5_teams t ON cs.constructor_name = t.constructor_name
# MAGIC ORDER BY cs.constructor_name, cs.race_year;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- =========================================================================
# MAGIC -- Cell 7: Constructor championship tallies
# MAGIC -- =========================================================================
# MAGIC
# MAGIC SELECT
# MAGIC     constructor_name,
# MAGIC     COUNT(CASE WHEN constructor_standing = 1 THEN 1 END) AS constructors_titles,
# MAGIC     COUNT(CASE WHEN constructor_standing = 2 THEN 1 END) AS runner_up,
# MAGIC     COUNT(CASE WHEN constructor_standing = 3 THEN 1 END) AS third_place,
# MAGIC     COUNT(CASE WHEN constructor_standing <= 3 THEN 1 END) AS top3_seasons,
# MAGIC     COUNT(*)                                               AS seasons_entered,
# MAGIC     SUM(wins)                                              AS total_race_wins
# MAGIC FROM f1_gold.constructor_standings
# MAGIC GROUP BY constructor_name
# MAGIC HAVING COUNT(CASE WHEN constructor_standing = 1 THEN 1 END) >= 1
# MAGIC ORDER BY constructors_titles DESC, runner_up DESC;
