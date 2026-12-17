import sqlite3
import pandas as pd
import plotly.express as px
from dash import Dash, dcc, html, Input, Output

DB = "/home/bigdata/Desktop/chess_metrics.db"

def load(n=30):
    con = sqlite3.connect(DB)
    df = pd.read_sql_query(
        "SELECT * FROM metrics ORDER BY window_start DESC LIMIT ?", con, params=(n,))
    con.close()
    return df.sort_values("window_start")

def card(title, cid):
    return html.Div(
        [html.Div(title, style={"fontSize": "14px", "color": "#666"}),
         html.Div(id=cid, style={"fontSize": "32px", "fontWeight": "bold"})],
        style={"flex": "1", "padding": "16px", "background": "#f4f6f8",
               "borderRadius": "8px"})

app = Dash(__name__)
app.layout = html.Div([
    html.H2("Live Chess Stream (Lichess TV)"),
    html.Div([card("Moves (current minute)", "k_moves"),
              card("Avg clock left (s)", "k_clock"),
              card("Lowest clock (s)", "k_min"),
              card("Avg pieces on board", "k_pieces")],
             style={"display": "flex", "gap": "12px", "marginBottom": "16px"}),
    dcc.Graph(id="g_moves"),
    dcc.Graph(id="g_clock"),
    dcc.Graph(id="g_pieces"),
    dcc.Graph(id="g_games"),
    dcc.Interval(id="tick", interval=5000, n_intervals=0),
], style={"maxWidth": "1100px", "margin": "auto", "fontFamily": "Arial"})

def fmt(v, digits=1):
    return "-" if pd.isna(v) else f"{v:.{digits}f}"

@app.callback(
    [Output("k_moves", "children"), Output("k_clock", "children"),
     Output("k_min", "children"), Output("k_pieces", "children"),
     Output("g_moves", "figure"), Output("g_clock", "figure"),
     Output("g_pieces", "figure"), Output("g_games", "figure")],
    Input("tick", "n_intervals"))
def refresh(_):
    df = load()
    if df.empty:
        empty = px.line(title="Waiting for data...")
        return "-", "-", "-", "-", empty, empty, empty, empty
    last = df.iloc[-1]
    figs = [
        px.bar(df, x="window_start", y="moves", title="Moves per minute"),
        px.line(df, x="window_start", y=["avg_clock", "min_clock"],
                markers=True, title="Clock left (seconds): average vs lowest"),
        px.line(df, x="window_start", y="avg_pieces", markers=True,
                title="Average pieces on board (lower = games in the endgame)"),
        px.bar(df, x="window_start", y="new_games", title="New games started per minute"),
    ]
    for f in figs:
        f.update_layout(template="plotly_white", uirevision=True,
                        xaxis_title=None, margin=dict(t=50, b=30))
    return (fmt(last["moves"], 0), fmt(last["avg_clock"]), fmt(last["min_clock"], 0),
            fmt(last["avg_pieces"]), *figs)

if __name__ == "__main__":
    app.run_server(host="0.0.0.0", port=8050, debug=False)
