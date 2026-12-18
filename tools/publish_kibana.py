#!/usr/bin/env python3
"""Create the perf-bench data views, visualizations and dashboard in Kibana, then export them as NDJSON.

Auth: DSE_API_KEY from the environment. Re-running overwrites the same saved-object ids.
"""
import argparse, json, os, sys
import requests, urllib3

DV = {"jmeter": "perf-bench-jmeter-dv", "trino": "perf-bench-trino-dv"}
REF = "kibanaSavedObjectMeta.searchSourceJSON.index"


def search_source(query=""):
    return {"searchSourceJSON": json.dumps({"query": {"query": query, "language": "kuery"},
                                            "filter": [], "indexRefName": REF})}


def agg(i, typ, schema, **params):
    return {"id": str(i), "enabled": True, "type": typ, "schema": schema, "params": params}


def table(vid, title, dv, aggs, query=""):
    vis = {"title": title, "type": "table", "aggs": aggs,
           "params": {"perPage": 25, "showPartialRows": False, "showMetricsAtAllLevels": False,
                      "showTotal": False, "totalFunc": "sum", "percentageCol": ""}}
    return vis_obj(vid, title, dv, vis, query)


def line(vid, title, dv, metric, y_title, query=""):
    aggs = [metric,
            agg(2, "date_histogram", "segment", field="@timestamp", interval="auto",
                min_doc_count=1, extended_bounds={}),
            agg(3, "terms", "group", field="run", size=30, order="desc", orderBy="_key")]
    params = {
        "type": "line", "grid": {"categoryLines": False},
        "categoryAxes": [{"id": "CategoryAxis-1", "type": "category", "position": "bottom", "show": True,
                          "style": {}, "scale": {"type": "linear"},
                          "labels": {"show": True, "filter": True, "truncate": 100}, "title": {}}],
        "valueAxes": [{"id": "ValueAxis-1", "name": "LeftAxis-1", "type": "value", "position": "left",
                       "show": True, "style": {}, "scale": {"type": "linear", "mode": "normal"},
                       "labels": {"show": True, "rotate": 0, "filter": False, "truncate": 100},
                       "title": {"text": y_title}}],
        "seriesParams": [{"show": True, "type": "line", "mode": "normal",
                          "data": {"label": y_title, "id": "1"}, "valueAxis": "ValueAxis-1",
                          "drawLinesBetweenPoints": True, "lineWidth": 2, "interpolate": "linear",
                          "showCircles": True}],
        "addTooltip": True, "addLegend": True, "legendPosition": "right", "times": [],
        "addTimeMarker": False, "labels": {},
        "thresholdLine": {"show": False, "value": 10, "width": 1, "style": "full", "color": "#E7664C"}}
    vis = {"title": title, "type": "line", "aggs": aggs, "params": params}
    return vis_obj(vid, title, dv, vis, query)


def vis_obj(vid, title, dv, vis, query):
    return {"type": "visualization", "id": vid,
            "attributes": {"title": title, "visState": json.dumps(vis), "uiStateJSON": "{}",
                           "description": "", "version": 1, "kibanaSavedObjectMeta": search_source(query)},
            "references": [{"name": REF, "type": "index-pattern", "id": DV[dv]}]}


def objects():
    objs = [{"type": "index-pattern", "id": DV[k],
             "attributes": {"title": f"perf-bench-{k}", "name": f"perf-bench {k}", "timeFieldName": "@timestamp"},
             "references": []} for k in DV]
    run_rows = agg(10, "terms", "bucket", field="run", size=50, order="asc", orderBy="_key")
    vis = [
        table("pb-jmeter-by-run", "JMeter samples per run", "jmeter", [
            agg(1, "count", "metric"),
            agg(2, "percentiles", "metric", field="elapsed_ms", percents=[50, 95, 99]),
            agg(3, "max", "metric", field="elapsed_ms"),
            agg(4, "sum", "metric", field="gib"),
            run_rows,
            agg(11, "terms", "bucket", field="success", size=2, order="desc", orderBy="1")]),
        table("pb-trino-by-run", "Trino query stats per run", "trino", [
            agg(1, "count", "metric"),
            agg(2, "avg", "metric", field="planning_s"),
            agg(3, "max", "metric", field="planning_s"),
            agg(4, "max", "metric", field="queued_s"),
            agg(5, "percentiles", "metric", field="wall_s", percents=[50, 95]),
            agg(6, "sum", "metric", field="cpu_s"),
            agg(7, "sum", "metric", field="physical_input_gib"),
            agg(8, "max", "metric", field="peak_user_mem_gib"),
            run_rows,
            agg(11, "terms", "bucket", field="error_code", size=10, order="desc", orderBy="1",
                missingBucket=True, missingBucketLabel="none")]),
        table("pb-jmeter-errors", "JMeter errors by class", "jmeter", [
            agg(1, "count", "metric"),
            run_rows,
            agg(11, "terms", "bucket", field="error_class", size=20, order="desc", orderBy="1")],
            query="success:false"),
        line("pb-jmeter-elapsed", "JMeter response time over time (max per bucket, ms)", "jmeter",
             agg(1, "max", "metric", field="elapsed_ms"), "elapsed ms"),
        line("pb-jmeter-threads", "Active JMeter threads", "jmeter",
             agg(1, "max", "metric", field="active_threads"), "threads"),
        line("pb-trino-planning", "Trino planning time by query start (max per bucket, s)", "trino",
             agg(1, "max", "metric", field="planning_s"), "planning s"),
        line("pb-trino-queued", "Trino queued time by query start (max per bucket, s)", "trino",
             agg(1, "max", "metric", field="queued_s"), "queued s"),
        table("pb-trino-b24", "B24 customer-size queries (24 GiB): queue vs execution", "trino", [
            agg(1, "count", "metric"),
            agg(2, "percentiles", "metric", field="queued_s", percents=[50]),
            agg(3, "max", "metric", field="queued_s"),
            agg(4, "percentiles", "metric", field="exec_s", percents=[50]),
            agg(5, "percentiles", "metric", field="planning_s", percents=[50]),
            agg(6, "max", "metric", field="planning_s"),
            agg(7, "sum", "metric", field="physical_input_rows"),
            agg(8, "percentiles", "metric", field="peak_user_mem_gib", percents=[50]),
            run_rows,
            agg(11, "terms", "bucket", field="error_code", size=10, order="desc", orderBy="1",
                missingBucket=True, missingBucketLabel="none")],
            query="run:B24*"),
    ]
    layout = [(0, 0, 48, 14), (0, 14, 48, 16), (0, 30, 24, 14), (24, 30, 24, 14),
              (0, 44, 24, 14), (24, 44, 24, 14), (0, 58, 48, 12), (0, 70, 48, 14)]
    order = ["pb-jmeter-by-run", "pb-trino-by-run", "pb-jmeter-elapsed", "pb-trino-planning",
             "pb-jmeter-threads", "pb-trino-queued", "pb-jmeter-errors", "pb-trino-b24"]
    panels, refs = [], []
    for n, (vid, (x, y, w, h)) in enumerate(zip(order, layout), 1):
        panels.append({"type": "visualization", "panelIndex": str(n), "embeddableConfig": {},
                       "gridData": {"x": x, "y": y, "w": w, "h": h, "i": str(n)},
                       "panelRefName": f"panel_{n}"})
        refs.append({"name": f"panel_{n}", "type": "visualization", "id": vid})
    dash = {"type": "dashboard", "id": "perf-bench-dashboard",
            "attributes": {"title": "AIDP Trino concurrency benchmark", "description":
                           "JMeter samples and Trino query stats per benchmark run",
                           "panelsJSON": json.dumps(panels),
                           "optionsJSON": json.dumps({"useMargins": True, "hidePanelTitles": False}),
                           "timeRestore": False, "version": 1,
                           "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps(
                               {"query": {"query": "", "language": "kuery"}, "filter": []})}},
            "references": refs}
    return objs + vis + [dash]


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--kibana", default="https://kibana-https.ddse.lab9bgp.com")
    p.add_argument("--export", default="kibana/perf-bench-dashboard.ndjson")
    p.add_argument("--insecure", action="store_true")
    a = p.parse_args()
    key = os.environ.get("DSE_API_KEY") or sys.exit("DSE_API_KEY is not set")
    s = requests.Session()
    s.headers.update({"Authorization": f"ApiKey {key}", "kbn-xsrf": "true"})
    s.verify = not a.insecure
    if a.insecure:
        urllib3.disable_warnings()
    nd = "\n".join(json.dumps(o) for o in objects()) + "\n"
    r = s.post(f"{a.kibana}/api/saved_objects/_import?overwrite=true",
               files={"file": ("perf-bench.ndjson", nd, "application/ndjson")})
    r.raise_for_status()
    res = r.json()
    if not res.get("success"):
        sys.exit(f"import failed: {json.dumps(res.get('errors'))[:1500]}")
    print(f"imported {res.get('successCount')} objects")
    r = s.post(f"{a.kibana}/api/saved_objects/_export", headers={"Content-Type": "application/json"},
               data=json.dumps({"objects": [{"type": "dashboard", "id": "perf-bench-dashboard"}],
                                "includeReferencesDeep": True, "excludeExportDetails": True}))
    r.raise_for_status()
    open(a.export, "w").write(r.text)
    print(f"exported {len(r.text.splitlines())} objects to {a.export}")


if __name__ == "__main__":
    main()
