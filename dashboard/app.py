"""SmartGrid Analytics : tableau de bord relié à Cassandra."""
from datetime import timedelta

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

import data

BLUE, ORANGE, GREY, RED, INK, MUTED, GRID = "#257de0", "#f47230", "#9aa0a6", "#dc3c3d", "#191919", "#666666", "#e6e8ea"
KINDS = {"surconsommation": "Surconsommation", "derive_nocturne": "Dérive nocturne", "coupure": "Coupure"}
KIND_COLOR = {"Surconsommation": BLUE, "Dérive nocturne": ORANGE, "Coupure": "#00b894"}
CHECKS = {"unicite_silver_doublons": "Doublons restants dans Silver", "validite_silver_valeurs_invalides": "Valeurs invalides dans Silver",
          "integrite_compteurs_orphelins": "Mesures sans compteur connu", "reconciliation_silver_gold_ecart_max_kwh": "Écart maximal Silver / Gold (kWh)",
          "completude_gold_ratio": "Complétude des mesures", "taux_rejet_bronze": "Part de mesures rejetées", "volume_bronze_lignes": "Lignes conservées dans Bronze"}
MONTHS = ["janv.", "févr.", "mars", "avr.", "mai", "juin", "juil.", "août", "sept.", "oct.", "nov.", "déc."]

st.set_page_config(page_title="SmartGrid Analytics", page_icon="⚡", layout="wide")
st.markdown("""<style>
.block-container{padding-top:2.2rem;max-width:1320px}
[data-testid=stMetric]{min-height:128px;background:#fff;border:1px solid #e6e8ea;border-radius:8px;padding:14px 18px}
[data-testid=stMetricValue]{font-variant-numeric:tabular-nums}
h1{font-size:1.7rem!important;padding-bottom:.2rem}h3{font-size:1.05rem!important}
</style>""", unsafe_allow_html=True)


def num(v, d=0):
    return f"{v:,.{d}f}".replace(",", "\u202f").replace(".", ",")


def style(fig, height=320, unit="", legend=True):
    fig.update_layout(height=height, margin=dict(l=8, r=8, t=8 if not legend else 34, b=8), paper_bgcolor="#fff", plot_bgcolor="#fff", hovermode="x unified",
                      font=dict(color=MUTED, size=12), showlegend=legend, legend=dict(orientation="h", y=1.12, x=0, font=dict(color=INK)), separators=", ",
                      hoverlabel=dict(bgcolor="#fff"), bargap=0.25)
    fig.update_xaxes(showgrid=False, linecolor=GRID)
    fig.update_yaxes(gridcolor=GRID, zeroline=False, ticksuffix=unit, rangemode="tozero")
    return fig


def show(fig, key):
    st.plotly_chart(fig, use_container_width=True, config={"displayModeBar": False}, key=key)


def names():
    b = data.buildings()
    return dict(zip(b.building_id, b.building_name)) if not b.empty else {}


def last_complete(s: pd.DataFrame):
    """Dernière tranche où au moins 95 % des compteurs ont répondu : la tranche en cours est toujours partielle."""
    n = data.buildings().meters.sum()
    c = s.groupby("slot_start").readings.sum()
    ok = c[c >= 0.95 * n]
    return ok.index.max() if len(ok) else c.index.max()


@st.fragment(run_every="3s")
def live():
    now = data.clock()
    if now is None:
        st.info("En attente du flux temps réel. Lancez le profil « stream » pour démarrer les compteurs simulés.")
        return
    d, s = now.date(), data.slots(now.date())
    if s.empty:
        st.info("Nouvelle journée simulée : premières mesures en cours de traitement.")
        return
    t = last_complete(s)
    prof = data.profile(data.day_type(d)).groupby("hour").expected_kw.sum()
    cur, usual = s[s.slot_start == t].load_kw.sum(), prof.get(t.hour, float("nan"))
    st_m, al = data.meter_state(), data.anomalies(d)
    active = (st_m.event_time >= pd.Timestamp(now) - timedelta(hours=1)).sum()
    st.caption(f"Heure simulée : {d.day} {MONTHS[d.month - 1]} {d.year}, {now:%H:%M}. Dernière tranche complète : {t:%H:%M}.")
    c = st.columns(4)
    c[0].metric("Puissance du réseau", f"{num(cur)} kW", f"{(cur / usual - 1) * 100:+.0f} % par rapport à l'habitude".replace("+", "+ ").replace("-", "− "), delta_color="off")
    c[1].metric("Énergie depuis minuit", f"{num(s.kwh.sum() / 1000, 1)} MWh")
    c[2].metric("Compteurs actifs", f"{active} / {len(st_m)}")
    c[3].metric("Compteurs en alerte aujourd'hui", "0" if al.empty else str(al.meter_id.nunique()))

    st.subheader("Puissance du réseau aujourd'hui")
    line = s[s.slot_start <= t].groupby("slot_start").load_kw.sum()
    fig = go.Figure()
    x = [pd.Timestamp(d) + timedelta(hours=int(h), minutes=30) for h in prof.index.sort_values()]
    fig.add_scatter(x=x, y=prof.sort_index(), name="Habituelle (28 derniers jours)", line=dict(color=GREY, width=2), hovertemplate="%{y:,.0f} kW")
    f = data.forecast(d)
    if not f.empty:
        g = f.groupby("hour_start").forecast_kwh.sum()
        fig.add_scatter(x=g.index + pd.Timedelta(minutes=30), y=g, name="Prévue (modèle de la veille)", line=dict(color=ORANGE, width=2), hovertemplate="%{y:,.0f} kW")
    fig.add_scatter(x=line.index, y=line, name="Mesurée", line=dict(color=BLUE, width=2.5), hovertemplate="%{y:,.0f} kW")
    fig.update_xaxes(range=[pd.Timestamp(d), pd.Timestamp(d) + timedelta(days=1)], tickformat="%H:%M")
    show(style(fig, 340, " kW"), "live_load")

    left, right = st.columns([1, 1], gap="large")
    with left:
        st.subheader("Bâtiments les plus sollicités")
        b = data.buildings().set_index("building_id")
        cur_b = s[s.slot_start == t].set_index("building_id").load_kw
        df = pd.DataFrame({"Bâtiment": b.building_name, "Puissance (kW)": cur_b.reindex(b.index), "Part de la puissance souscrite": (cur_b / b.subscribed_kw).reindex(b.index)}).dropna()
        st.dataframe(df.sort_values("Puissance (kW)", ascending=False).head(8), hide_index=True, use_container_width=True,
                     column_config={"Puissance (kW)": st.column_config.NumberColumn(format="%.1f"),
                                    "Part de la puissance souscrite": st.column_config.ProgressColumn(format="percent", min_value=0, max_value=1)})
    with right:
        st.subheader("Dernières alertes")
        alert_table(al, 8, compact=True)


def alert_table(al: pd.DataFrame, n: int, compact: bool = False):
    if al.empty:
        st.success("Aucune alerte pour cette journée.")
        return
    nm = names()
    v = al.sort_values(["event_time", "score"], ascending=[False, False]).drop_duplicates("meter_id").head(n)
    t = pd.DataFrame({"Heure": v.event_time.dt.strftime("%H:%M"), "Gravité": v.severity.map({"critique": "● Critique", "moyenne": "○ Moyenne"}), "Type": v.kind.map(KINDS),
                               "Bâtiment": v.building_id.map(nm), "Usage": v.usage, "Mesuré (kWh)": v.kwh, "Attendu (kWh)": v.expected_kwh})
    st.dataframe(t.drop(columns=["Gravité", "Usage"]) if compact else t, hide_index=True, use_container_width=True, column_config={k: st.column_config.NumberColumn(format="%.2f") for k in ("Mesuré (kWh)", "Attendu (kWh)")})


def history():
    h, now = data.horizon(), data.clock()
    if h is None:
        st.info("Aucune vue batch publiée. Lancez la chaîne batch.")
        return
    last = max(h, now.date()) if now else h
    choice = st.segmented_control("Période", ["30 derniers jours", "90 derniers jours", "Tout l'historique"], default="30 derniers jours")
    first = last - timedelta(days={"30 derniers jours": 29, "90 derniers jours": 89}.get(choice, 400))
    df = data.merged_daily(first, last)
    st.subheader("Énergie consommée par jour")
    st.caption(f"Jusqu'au {h:%d/%m/%Y}, les valeurs viennent des vues batch. Les jours suivants viennent du flux, en attendant le prochain passage du batch.")
    fig = go.Figure()
    for name, color in (("Batch", BLUE), ("Temps réel", ORANGE)):
        p = df[df.couche == name]
        fig.add_bar(x=p.day, y=p.kwh / 1000, name=name, marker=dict(color=color, line=dict(width=0)), hovertemplate="%{y:,.1f} MWh")
    fig.update_xaxes(tickformat="%d/%m")
    fig.update_layout(barmode="stack")
    show(style(fig, 340, " MWh"), "hist")

    months = sorted({f"{d:%Y-%m}" for d in pd.date_range(h - timedelta(days=200), h)}, reverse=True)
    m = st.selectbox("Mois", [x for x in months if not data.monthly(x).empty], format_func=lambda x: f"{MONTHS[int(x[5:]) - 1]} {x[:4]}")
    r = data.monthly(m).sort_values("rank")
    nm = names()
    c1, c2 = st.columns([1, 1.35], gap="large")
    with c1:
        st.subheader("Dix premiers consommateurs")
        top = r.head(10)[::-1]
        fig = go.Figure(go.Bar(x=top.kwh / 1000, y=top.building_id.map(nm), orientation="h", marker_color=BLUE, text=[num(v / 1000, 1) for v in top.kwh], textposition="outside",
                               cliponaxis=False, hovertemplate="%{x:,.1f} MWh<extra></extra>"))
        style(fig, 380, "", False)
        fig.update_layout(hovermode="closest")
        fig.update_xaxes(ticksuffix=" MWh", showgrid=False, range=[0, top.kwh.max() / 1000 * 1.15])
        fig.update_yaxes(showgrid=False, ticksuffix="  ")
        show(fig, "rank")
    with c2:
        st.subheader("Comparaison des bâtiments")
        t = pd.DataFrame({"Rang": r["rank"], "Bâtiment": r.building_id.map(nm), "Énergie (kWh)": r.kwh.round(), "kWh par m²": r.kwh_per_m2,
                          "Pointe (kW)": r.peak_kw, "Part de nuit": r.night_share, "Anomalies": r.anomalies})
        st.dataframe(t, hide_index=True, use_container_width=True, height=380, column_config={"Énergie (kWh)": st.column_config.NumberColumn(format="%d"), "kWh par m²": st.column_config.NumberColumn(format="%.2f"),
                     "Pointe (kW)": st.column_config.NumberColumn(format="%.0f"), "Part de nuit": st.column_config.NumberColumn(format="percent")})


@st.fragment(run_every="5s")
def alerts():
    now = data.clock()
    if now is None:
        st.info("En attente du flux temps réel.")
        return
    days = [now.date() - timedelta(days=i) for i in range(4)]
    d = st.selectbox("Journée", days, format_func=lambda x: f"{x:%d/%m/%Y}" + (" (en cours)" if x == days[0] else ""))
    al = data.anomalies(d)
    if al.empty:
        st.success("Aucune alerte pour cette journée.")
        return
    c = st.columns(3)
    for col, (k, label) in zip(c, KINDS.items()):
        x = al[al.kind == k]
        n = x.meter_id.nunique()
        col.metric(f"{label} : {len(x)} mesures", f"{n} compteur{'s' if n > 1 else ''}")
    st.subheader("Mesures anormales par heure")
    fig = go.Figure()
    for k, label in KINDS.items():
        x = al[al.kind == k].groupby(al.event_time.dt.hour).size().reindex(range(24), fill_value=0)
        fig.add_bar(x=[f"{h:02d} h" for h in x.index], y=x, name=label, marker=dict(color=KIND_COLOR[label], line=dict(color="#fff", width=1)))
    fig.update_layout(barmode="stack")
    show(style(fig, 260), "al_hour")
    st.subheader("Détail par compteur")
    alert_table(al, 200)
    nm = names()
    ids = al.building_id.value_counts().index.tolist()
    b = st.selectbox("Courbe d'un bâtiment", ids, format_func=lambda x: nm.get(x, x))
    s = data.slots(d)
    s = s[s.building_id == b].sort_values("slot_start")
    p = data.profile(data.day_type(d))
    p = p[p.building_id == b].sort_values("hour")
    a = al[al.building_id == b].event_time.unique()
    fig = go.Figure()
    fig.add_scatter(x=[pd.Timestamp(d) + timedelta(hours=int(h), minutes=30) for h in p.hour], y=p.expected_kw, name="Habituelle", line=dict(color=GREY, width=2), hovertemplate="%{y:,.1f} kW")
    fig.add_scatter(x=s.slot_start, y=s.load_kw, name="Mesurée", line=dict(color=BLUE, width=2.5), hovertemplate="%{y:,.1f} kW")
    q = s[s.slot_start.isin(a)]
    fig.add_scatter(x=q.slot_start, y=q.load_kw, name="Tranche avec alerte", mode="markers", marker=dict(color=RED, size=8, line=dict(color="#fff", width=2)), hoverinfo="skip")
    fig.update_xaxes(tickformat="%H:%M")
    show(style(fig, 300, " kW"), "al_b")


def platform():
    h, now = data.horizon(), data.clock()
    c = st.columns(3)
    c[0].metric("Horizon batch", f"{h:%d/%m/%Y}" if h else "aucun")
    c[1].metric("Heure du flux", f"{now:%d/%m/%Y %H:%M}" if now else "arrêté")
    c[2].metric("Couverts par le flux seul", f"{(now.date() - h).days} jours" if now and h else "0 jour")
    st.subheader("Contrôles de qualité du dernier passage batch")
    q = data.quality()
    if q.empty:
        st.info("Aucun contrôle exécuté.")
        return
    val = lambda r: f"{r.value * 100:.2f} %".replace(".", ",") if r.check_name in ("completude_gold_ratio", "taux_rejet_bronze") else (num(r.value) if r.value >= 1 or r.value == 0 else f"{r.value:.1e}")
    st.dataframe(pd.DataFrame({"Contrôle": q.check_name.map(CHECKS), "Valeur": [val(r) for r in q.itertuples()], "Résultat": q.status.map({"OK": "✓ Conforme", "ALERTE": "▲ À surveiller", "ECHEC": "✕ Échec"})}),
                 hide_index=True, use_container_width=True)
    st.caption(f"Exécuté le {q.run_at.max():%d/%m/%Y à %H:%M} (UTC).")


st.title("SmartGrid Analytics")
t1, t2, t3, t4 = st.tabs(["Temps réel", "Historique", "Alertes", "Plateforme"])
with t1:
    live()
with t2:
    history()
with t3:
    alerts()
with t4:
    platform()
