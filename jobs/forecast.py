"""Prévision de consommation du lendemain par bâtiment et par heure (Spark MLlib, arbres boostés).

Évaluée sur les 14 derniers jours, jamais vus à l'entraînement, face à une référence naïve :
« la même heure, la semaine précédente ».
"""
import json
import math
from datetime import timedelta

from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import Window
from pyspark.sql import functions as F

from common import DATA_DIR, Step, day_type, replace_table, spark

TEST_DAYS = 14
s = spark("forecast")
hourly = s.table("lake.gold.building_hourly").select("building_id", "hour_start", "kwh")
types = s.table("lake.silver.meters").select("building_id", "building_type").distinct()
weather = s.table("lake.silver.weather")
last = hourly.agg(F.max("hour_start")).first()[0]
horizon = last.replace(hour=0) if last.hour < 23 else last.replace(hour=0) + timedelta(days=1)  # premier jour à prévoir

future = s.range(24).select(F.expr(f"timestamp'{horizon}' + make_interval(0,0,0,0,cast(id as int))").alias("hour_start")).crossJoin(
    hourly.select("building_id").distinct()).withColumn("kwh", F.lit(None).cast("double"))
data = hourly.where(F.col("hour_start") < F.lit(horizon)).unionByName(future)


def lag_hours(df, h, name):
    past = hourly.select("building_id", (F.col("hour_start") + F.expr(f"INTERVAL {h} HOURS")).alias("hour_start"), F.col("kwh").alias(name))
    return df.join(past, ["building_id", "hour_start"], "left")


feat = data
for h, n in ((24, "lag_24"), (48, "lag_48"), (168, "lag_168"), (336, "lag_336")):
    feat = lag_hours(feat, h, n)
# moyenne des 24 heures de la veille : ne contient que des valeurs connues au moment de prévoir
day_mean = (hourly.groupBy("building_id", F.to_date("hour_start").alias("d")).agg(F.avg("kwh").alias("mean_prev_day"))
            .withColumn("d", F.date_add("d", 1)))
# température de la veille à la même heure (aucune météo future n'est utilisée)
wx = weather.select((F.col("hour_start") + F.expr("INTERVAL 24 HOURS")).alias("hour_start"), F.col("temperature_c").alias("temp_prev_day"))
mean_temp = float(weather.agg(F.avg("temperature_c")).first()[0])
kind = F.create_map(F.lit("ouvre"), F.lit(0), F.lit("samedi"), F.lit(1), F.lit("ferie"), F.lit(2))
feat = (feat.withColumn("d", F.to_date("hour_start")).join(day_mean, ["building_id", "d"], "left").join(F.broadcast(wx), "hour_start", "left")
        .join(F.broadcast(types), "building_id")
        .withColumn("temp_prev_day", F.coalesce("temp_prev_day", F.lit(mean_temp)))  # station muette : valeur neutre plutôt qu'un échec
        .withColumn("hour", F.hour("hour_start")).withColumn("dow", F.dayofweek("hour_start"))
        .withColumn("kind", kind[day_type(F.col("hour_start"))])
        .withColumn("kind_prev_week", kind[day_type(F.col("hour_start") - F.expr("INTERVAL 168 HOURS"))])
        .withColumn("scale", F.greatest(F.col("mean_prev_day"), F.lit(0.01)))
        .dropna(subset=["lag_336", "lag_24", "mean_prev_day"]))
rel = ["lag_24", "lag_48", "lag_168", "lag_336"]
for c in rel:  # le modèle apprend une forme relative : un petit et un gros bâtiment deviennent comparables
    feat = feat.withColumn(f"{c}_r", F.col(c) / F.col("scale"))
feat = feat.withColumn("label", F.col("kwh") / F.col("scale")).persist()

with Step("forecast") as info:
    split = horizon - timedelta(days=TEST_DAYS)
    train, test = feat.where(F.col("hour_start") < F.lit(split)).where("kwh IS NOT NULL"), feat.where(F.col("hour_start") >= F.lit(split)).where("kwh IS NOT NULL")
    stages = lambda: [StringIndexer(inputCol="building_type", outputCol="type_idx"),
                      VectorAssembler(inputCols=[f"{c}_r" for c in rel] + ["temp_prev_day", "hour", "dow", "kind", "kind_prev_week", "type_idx"], outputCol="features"),
                      GBTRegressor(maxIter=40, maxDepth=6, stepSize=0.15, subsamplingRate=0.8, seed=42)]
    model = Pipeline(stages=stages()).fit(train)

    def score(df, col):
        r = df.agg(F.avg(F.abs(F.col(col) - F.col("kwh"))).alias("mae"), F.sqrt(F.avg((F.col(col) - F.col("kwh")) ** 2)).alias("rmse"),
                   (F.sum(F.abs(F.col(col) - F.col("kwh"))) / F.sum("kwh")).alias("wape")).first()
        return {k: round(float(r[k]), 4) for k in ("mae", "rmse", "wape")}
    pred = model.transform(test).withColumn("yhat", F.greatest(F.col("prediction") * F.col("scale"), F.lit(0.0)))
    info.update(train_rows=train.count(), test_rows=test.count(), test_from=str(split), model=score(pred, "yhat"), naive_week=score(test, "lag_168"), naive_day=score(test, "lag_24"))
    final = Pipeline(stages=stages()).fit(feat.where("kwh IS NOT NULL"))
    out = (final.transform(feat.where(F.col("hour_start") >= F.lit(horizon)))
           .select("building_id", "hour_start", F.round(F.greatest(F.col("prediction") * F.col("scale"), F.lit(0.0)), 3).alias("forecast_kwh"), F.current_timestamp().alias("computed_at")))
    replace_table(out, "lake.gold.forecast")
    info["forecast_rows"] = s.table("lake.gold.forecast").count()
    info["forecast_day"] = str(horizon.date())
with open(f"{DATA_DIR}/metrics/forecast.json", "w") as f:
    json.dump(info, f, indent=2, default=str)
