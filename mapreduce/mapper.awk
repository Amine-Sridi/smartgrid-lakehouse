# Entrée : lignes CSV brutes. Sortie : mois <TAB> bâtiment <TAB> lignes <TAB> mesures exploitables <TAB> kWh
BEGIN { FS = ","; OFS = "\t" }
/^meter_id,/ { next }                       # en-tête, présent dans chaque fichier
{
  month = ($3 ~ /^[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T/) ? substr($3, 1, 7) : "illisible"
  ok = ($4 != "" && $4 + 0 >= 0)
  k = month OFS $2
  n[k]++; v[k] += ok; s[k] += ok ? $4 : 0   # agrégation locale (rôle d'un combiner)
}
END { for (k in n) printf "%s\t%d\t%d\t%.4f\n", k, n[k], v[k], s[k] }
