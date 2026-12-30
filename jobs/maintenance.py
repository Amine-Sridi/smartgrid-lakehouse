"""Entretien Iceberg : compacte les petits fichiers produits par le streaming et purge les vieux instantanés."""
from datetime import timedelta

from common import BRONZE, SILVER, Step, now, spark

s = spark("lake-maintenance")
with Step("maintenance") as info:
    for t in (BRONZE, SILVER):
        short = t.replace("lake.", "")
        n0 = s.sql(f"SELECT count(*) FROM {t}.files").first()[0]
        s.sql(f"CALL lake.system.rewrite_data_files(table => '{short}', options => map('min-input-files', '4', 'partial-progress.enabled', 'false'))")
        # les 7 derniers jours restent interrogeables (time travel) ; la lecture incrémentale de Silver a besoin du dernier instantané lu
        s.sql(f"CALL lake.system.expire_snapshots(table => '{short}', older_than => TIMESTAMP '{(now() - timedelta(days=7)):%Y-%m-%d %H:%M:%S}', retain_last => 20)")
        info[short] = dict(files_before=n0, files_after=s.sql(f"SELECT count(*) FROM {t}.files").first()[0])
