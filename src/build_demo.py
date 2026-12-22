"""İnternetsiz sunum için doğrulanmış tablolar ve ayrı bir karar ağacı."""
import json
import pandas as pd
from src.config import PROJECT_ROOT, FLIGHTS_ML_PARQUET, AIRLINES_PARQUET, OUTPUTS_DIR
from src.streaming.events import add_utc


def build():
    def table(stage, name):
        return pd.read_parquet(OUTPUTS_DIR / stage / (name + ".parquet"))

    data = pd.read_parquet(FLIGHTS_ML_PARQUET, columns=[
        "YEAR", "ARR_DELAY", "IS_DELAYED", "AIRLINE_CODE"])
    assert data.IS_DELAYED.eq(data.ARR_DELAY.gt(15)).all()
    result_path = OUTPUTS_DIR / "demo" / "mllib.json"
    report = json.loads(result_path.read_text(encoding="utf8"))
    assert report["rule"] == "ARR_DELAY > 15" and report["test"] == data.YEAR.eq(2023).sum()
    assert report["train"] == data.YEAR.lt(2023).sum()
    metrics = [report["roc_auc"], report["precision"], report["recall"]]
    totals = data.ARR_DELAY.clip(lower=0).groupby(data.AIRLINE_CODE).sum()
    carriers = pd.read_parquet(AIRLINES_PARQUET).set_index("AIRLINE_CODE")
    assert carriers.OF_ID.notna().all() and carriers.index.is_unique
    totals = carriers.join(totals.rename("minutes")).sort_values("minutes", ascending=False)
    from src.config import DATA_DIR
    flights = pd.read_parquet(DATA_DIR / "sunum/flights_clean.parquet")
    flights = add_utc(flights[flights.CANCELLED.eq(0) & flights.DEP_DELAY.notna()])
    flights["time"] = flights.DEP_UTC + flights.DEP_DELAY * 60000
    day = pd.Timestamp("2023-01-11", tz="UTC").timestamp() * 1000
    flights = flights[flights.time.between(day, day + 86399999)].sort_values("time")
    assert len(flights) and flights.DEP_DELAY.max() > 60
    routes = table("04", "routes")
    hubs = table("05", "hubs").sort_values("pagerank", ascending=False)
    result = dict(n=len(data), late=int(data.IS_DELAYED.sum()), metrics=metrics,
        carriers=totals.reset_index()[["AIRLINE_CODE","AIRLINE","minutes"]].values.tolist(),
        routes=routes[["src","dst","measured","mean_delay"]].round(3).values.tolist(),
        hubs=hubs[["id","degree","movements","pagerank"]].round(6).values.tolist(),
        hourly=table("04","hourly").sort_values("hr").mean_dep_delay.round(2).tolist(),
        daily=table("04","daily").sort_values("day_no").mean_dep_delay.round(2).tolist(),
        events=flights[["time","ORIGIN","DEST","DEP_DELAY"]].values.tolist())
    folder = PROJECT_ROOT / "demo"
    folder.mkdir(exist_ok=True)
    payload = json.dumps(result, ensure_ascii=False, allow_nan=False, separators=(",",":"))
    (folder / "data.js").write_text("const data = " + payload + ";\n", encoding="utf8")
    print(len(data), result["late"], metrics, len(flights))


if __name__ == "__main__":
    build()
