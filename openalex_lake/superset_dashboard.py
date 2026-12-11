"""Provision the Superset research dashboard on the Gold tables of a finished suite run.

Creates (once per run) the Trino database connection, one dataset per Gold table, the charts and a
dashboard with year/topic native filters. SQL Lab on the same connection serves interactive queries.
Re-running is safe: existing objects are reused and an existing dashboard for the run is kept.
"""

import argparse
from http.cookiejar import CookieJar
import json
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import HTTPCookieProcessor, Request, build_opener

from openalex_lake.cluster import object_store_forward
from openalex_lake.snapshot import json_bytes


DATABASE = "OpenAlex Lake (Trino)"
SQLALCHEMY_URI = "trino://superset@trino:8080/lake"
TABLES = ("gold_topic_year", "gold_citation_bins", "gold_country_year", "gold_institution_year",
          "gold_country_collaboration", "gold_emerging_topics")


class Superset:
    def __init__(self, endpoint, username, password):
        self.endpoint = endpoint
        self.opener = build_opener(HTTPCookieProcessor(CookieJar()))
        self.headers = {"Content-Type": "application/json", "Referer": endpoint}
        login = {"username": username, "password": password, "provider": "db", "refresh": True}
        self.headers["Authorization"] = "Bearer " + self.request("POST", "/api/v1/security/login", login)["access_token"]
        self.headers["X-CSRFToken"] = self.request("GET", "/api/v1/security/csrf_token/")["result"]

    def request(self, method, path, body=None, allow=()):
        data = None if body is None else json.dumps(body).encode()
        request = Request(self.endpoint + path, data=data, method=method, headers=self.headers)
        try:
            with self.opener.open(request, timeout=300) as response:
                return json.loads(response.read() or b"{}")
        except HTTPError as error:
            detail = error.read().decode("utf-8", "replace")
            if error.code in allow:
                return {"_status": error.code, "_detail": detail}
            raise RuntimeError(f"Superset {method} {path}: HTTP {error.code} {detail[:800]}") from None

    def find(self, resource, **equals):
        filters = ",".join(f"(col:{column},opr:eq,value:'{value}')" for column, value in equals.items())
        query = quote(f"(filters:!({filters}),page_size:100)", safe="")
        listing = self.request("GET", f"/api/v1/{resource}/?q={query}")
        matches = [row for row in listing["result"] if all(row.get(k) == v for k, v in equals.items())]
        return matches[0]["id"] if matches else None


def database_id(client):
    existing = client.find("database", database_name=DATABASE)
    if existing:
        return existing
    return client.request("POST", "/api/v1/database/", {
        "database_name": DATABASE, "sqlalchemy_uri": SQLALCHEMY_URI, "expose_in_sqllab": True,
        "allow_run_async": False, "allow_dml": False,
    })["id"]


def dataset_id(client, database, schema, table):
    """A virtual dataset named <schema>__<table>, one per run.

    Every run publishes the same Gold table names in its own schema. Registering them as physical
    datasets was rejected on the full cloud run, so each run gets an explicitly qualified SELECT with a
    run-unique name; reruns find and reuse it.
    """
    name = f"{schema}__{table}"
    existing = client.find("dataset", table_name=name, schema=schema)
    if existing is not None:
        return existing
    return client.request("POST", "/api/v1/dataset/", {
        "database": database, "schema": schema, "table_name": name,
        "sql": f'SELECT * FROM lake."{schema}"."{table}"',
    })["id"]


def metric(sql, label):
    return {"expressionType": "SQL", "sqlExpression": sql, "label": label}


def where(sql):
    return {"expressionType": "SQL", "sqlExpression": sql, "clause": "WHERE"}


def chart_specs(year):
    """(key, dataset table, title, width, form data). Year range keeps incomplete future years out."""
    years = [where(f"publication_year BETWEEN 1990 AND {year + 1}")]
    works = metric("SUM(works)", "Works")
    top = {"viz_type": "table", "query_mode": "aggregate", "order_desc": True, "row_limit": 25,
           "include_search": True, "adhoc_filters": years}
    return [
        ("output", "gold_topic_year", "Số công bố theo năm", 6, {
            "viz_type": "echarts_timeseries_bar", "x_axis": "publication_year", "metrics": [works],
            "groupby": [], "adhoc_filters": years, "row_limit": 10000}),
        ("oa", "gold_topic_year", "Tỷ lệ Open Access theo năm (%)", 6, {
            "viz_type": "echarts_timeseries_line", "x_axis": "publication_year",
            "metrics": [metric("100.0 * SUM(oa_true) / NULLIF(SUM(oa_known), 0)", "OA %")],
            "groupby": [], "adhoc_filters": years, "row_limit": 10000, "markerEnabled": True}),
        ("citations", "gold_citation_bins", "Phân bố citation theo năm", 6, {
            "viz_type": "echarts_timeseries_bar", "x_axis": "publication_year", "metrics": [works],
            "groupby": ["citation_bin"], "stack": "Stack", "adhoc_filters": years, "row_limit": 10000}),
        ("topics", "gold_topic_year", "Top topic theo số công bố", 6, {
            **top, "groupby": ["topic_name"], "metrics": [works], "timeseries_limit_metric": works}),
        ("map", "gold_country_year", "Sản lượng nghiên cứu theo quốc gia", 7, {
            "viz_type": "world_map", "entity": "country_code", "country_fieldtype": "cca2",
            "metric": works, "adhoc_filters": years, "row_limit": 500, "show_bubbles": False}),
        ("institutions", "gold_institution_year", "Top institution", 5, {
            **top, "groupby": ["institution_name", "country_code"], "metrics": [works],
            "timeseries_limit_metric": works}),
        ("collaboration", "gold_country_collaboration", "Cộng tác giữa hai quốc gia (work chung)", 6, {
            **top, "groupby": ["country_a", "country_b"],
            "metrics": [metric("SUM(shared_works)", "Shared works")],
            "timeseries_limit_metric": metric("SUM(shared_works)", "Shared works")}),
        ("emerging", "gold_emerging_topics", "Emerging topics (thay đổi tỷ trọng, điểm %)", 6, {
            "viz_type": "table", "query_mode": "raw", "row_limit": 50, "include_search": True,
            "all_columns": ["topic_name", "change_percentage_points", "recent_works", "recent_share",
                            "baseline_share"],
            "order_by_cols": [json.dumps(["change_percentage_points", False])], "adhoc_filters": []}),
    ]


def native_filter(filter_id, name, filter_type, dataset, column, chart_ids, excluded, control=None):
    return {
        "id": filter_id, "name": name, "filterType": filter_type, "type": "NATIVE_FILTER",
        "targets": [{"datasetId": dataset, "column": {"name": column}}],
        "controlValues": control or {}, "defaultDataMask": {"filterState": {}, "extraFormData": {}},
        "cascadeParentIds": [], "scope": {"rootPath": ["ROOT_ID"], "excluded": excluded},
        "chartsInScope": [chart for chart in chart_ids if chart not in excluded], "description": "",
    }


def layout(title, markdown, charts):
    position = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
        "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": title}},
    }
    rows = [[("MARKDOWN-scope", 12, None)]]
    current, used = [], 0
    for key, chart_id, width, name in charts:
        if used + width > 12:
            rows.append(current)
            current, used = [], 0
        current.append((f"CHART-{key}", width, (chart_id, name)))
        used += width
    rows.append(current)
    for number, row in enumerate(rows):
        row_id = f"ROW-{number}"
        position["GRID_ID"]["children"].append(row_id)
        position[row_id] = {"type": "ROW", "id": row_id, "children": [item[0] for item in row],
                            "parents": ["ROOT_ID", "GRID_ID"], "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        for item_id, width, chart in row:
            parents = ["ROOT_ID", "GRID_ID", row_id]
            if chart is None:
                position[item_id] = {"type": "MARKDOWN", "id": item_id, "children": [], "parents": parents,
                                     "meta": {"width": width, "height": 26, "code": markdown}}
            else:
                position[item_id] = {"type": "CHART", "id": item_id, "children": [], "parents": parents,
                                     "meta": {"width": width, "height": 56, "chartId": chart[0],
                                              "sliceName": chart[1]}}
    return position


def provision(endpoint, username, password, run_dir):
    results = json.loads((run_dir / "results.json").read_bytes())
    profile, publication = list(results["publications"].items())[-1]
    schema = publication["namespace"].split(".", 1)[1]
    slug = f"openalex-{schema.replace('_', '-')}"
    client = Superset(endpoint, username, password)
    database = database_id(client)
    datasets = {table: dataset_id(client, database, schema, table) for table in TABLES}

    existing = client.request("GET", f"/api/v1/dashboard/{slug}", allow=(404,))
    if "_status" not in existing:
        return {"dashboard_id": existing["result"]["id"], "slug": slug, "schema": schema, "created": False}

    title = f"OpenAlex Knowledge Lake · {profile.upper()} · release {publication['release']}"
    dashboard = client.request("POST", "/api/v1/dashboard/", {
        "dashboard_title": title, "slug": slug, "published": True,
    })["id"]
    charts = []
    for key, table, name, width, form in chart_specs(publication["last_complete_year"]):
        params = {**form, "datasource": f"{datasets[table]}__table"}
        chart = client.request("POST", "/api/v1/chart/", {
            "slice_name": name, "viz_type": form["viz_type"], "datasource_id": datasets[table],
            "datasource_type": "table", "params": json.dumps(params), "dashboards": [dashboard],
        })["id"]
        charts.append((key, chart, width, name, table))

    chart_ids = [chart for _, chart, _, _, _ in charts]
    no_year = [chart for _, chart, _, _, table in charts if table == "gold_emerging_topics"]
    no_topic = [chart for _, chart, _, _, table in charts if table != "gold_topic_year"]
    filters = [
        native_filter("NATIVE_FILTER-year", "Năm xuất bản", "filter_range", datasets["gold_topic_year"],
                      "publication_year", chart_ids, no_year),
        native_filter("NATIVE_FILTER-topic", "Topic", "filter_select", datasets["gold_topic_year"],
                      "topic_name", chart_ids, no_topic,
                      {"multiSelect": True, "searchAllOptions": True, "enableEmptyFilter": False}),
    ]
    snapshot = publication["snapshots"].get("gold_topic_year")
    works = publication["quality"]["table_rows"]["works"]
    markdown = (f"### {title}\n\nNguồn: Iceberg namespace `{publication['namespace']}` qua Trino, "
                f"snapshot `gold_topic_year` = `{snapshot}`. Tập con `{profile.upper()}` gồm {works:,} Works "
                "chọn theo shard với seed cố định; số liệu mô tả tập con, không ước lượng toàn OpenAlex. "
                "Institution/country dùng full counting. Bộ lọc năm áp dụng cho mọi chart có `publication_year`, "
                "bộ lọc topic áp dụng cho các chart dựa trên `gold_topic_year`.")
    client.request("PUT", f"/api/v1/dashboard/{dashboard}", {
        "position_json": json.dumps(layout(title, markdown, [(k, c, w, n) for k, c, w, n, _ in charts])),
        "json_metadata": json.dumps({
            "native_filter_configuration": filters, "color_scheme": "supersetColors",
            "refresh_frequency": 0, "cross_filters_enabled": False, "expanded_slices": {},
            "label_colors": {}, "shared_label_colors": {}, "timed_refresh_immune_slices": [],
            "default_filters": "{}", "chart_configuration": {},
        }),
    })
    return {"dashboard_id": dashboard, "slug": slug, "schema": schema, "created": True,
            "charts": {key: chart for key, chart, _, _, _ in charts}}


def provision_run(kubeconfig, run_dir, credentials):
    settings = dict(line.split("=", 1) for line in credentials.read_text(encoding="utf-8").splitlines() if "=" in line)
    with object_store_forward(kubeconfig, run_dir / "superset-forward.log", "svc/superset", 8088) as endpoint:
        result = provision(endpoint, "admin", settings["ADMIN_PASSWORD"], run_dir)
    result["open"] = (f"kubectl --kubeconfig {kubeconfig} -n openalex-lake port-forward svc/superset 8088:8088, "
                      f"then http://localhost:8088/superset/dashboard/{result['slug']}/ (user admin, "
                      f"password in {credentials})")
    (run_dir / "superset.json").write_bytes(json_bytes(result))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kubeconfig", type=Path, default=Path("data/runtime/openalex-lake.kubeconfig"))
    parser.add_argument("--credentials", type=Path, default=Path("data/runtime/superset.env"))
    parser.add_argument("--run-dir", type=Path, required=True, help="data/suite/<run> with results.json")
    options = parser.parse_args()
    print(json.dumps(provision_run(options.kubeconfig, options.run_dir, options.credentials), indent=2))


if __name__ == "__main__":
    main()
