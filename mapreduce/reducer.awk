# Entrée triée par (mois, bâtiment). Sortie : une ligne agrégée par clé.
BEGIN { FS = OFS = "\t" }
{
  k = $1 OFS $2
  if (k != cur) { if (cur != "") flush(); cur = k; n = v = s = 0 }
  n += $3; v += $4; s += $5
}
END { if (cur != "") flush() }
function flush() { printf "%s\t%d\t%d\t%.4f\n", cur, n, v, s }
