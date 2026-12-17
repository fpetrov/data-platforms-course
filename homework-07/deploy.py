#!/usr/bin/env python3
"""Deploy the team30 taxi dashboard on an existing Superset connection."""

import argparse
import getpass
from html.parser import HTMLParser
import http.cookiejar
import json
from pathlib import Path
import sys
import urllib.error
import urllib.parse
import urllib.request


NAME = "team30_taxi_dashboard"
DATASET = "team30_taxi_trips"
DESCRIPTION = "NYC Taxi — team30, homework-07"
NO_FILTER = "No filter"


class DeployError(Exception):
    pass


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class CsrfField(HTMLParser):
    def __init__(self, html):
        super().__init__()
        self.value = None
        self.feed(html)

    def handle_starttag(self, tag, attrs):
        fields = dict(attrs)
        if tag == "input" and fields.get("name") == "csrf_token":
            self.value = fields.get("value")


class Superset:
    def __init__(self, base_url):
        self.base_url = base_url.rstrip("/")
        self.headers = {"Accept": "application/json", "Referer": self.base_url + "/"}
        self.opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({}),
            urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()),
            NoRedirect(),
        )

    def request(self, method, path, payload=None):
        data = None if payload is None else json.dumps(payload).encode()
        headers = self.headers.copy()
        if data is not None:
            headers["Content-Type"] = "application/json"
        request = urllib.request.Request(
            self.base_url + "/api/v1/" + path,
            data=data,
            headers=headers,
            method=method,
        )
        endpoint = path.split("?", 1)[0]
        try:
            with self.opener.open(request, timeout=30) as response:
                if response.status == 202:
                    raise DeployError(f"{endpoint}: сервер отложил запрос")
                return json.load(response)
        except urllib.error.HTTPError as error:
            suffix = " (проверьте права учетной записи)" if error.code == 403 else ""
            raise DeployError(f"{method} {endpoint}: HTTP {error.code}{suffix}") from None
        except (urllib.error.URLError, TimeoutError, ValueError):
            raise DeployError(f"{method} {endpoint}: нет ответа API в формате JSON") from None

    def authenticate_api(self, username, password):
        data = self.request("POST", "security/login", {
            "username": username,
            "password": password,
            "provider": "db",
            "refresh": False,
        })
        if not isinstance(data.get("access_token"), str):
            raise DeployError("Superset не выдал токен доступа")
        self.headers["Authorization"] = "Bearer " + data["access_token"]
        self.headers["X-CSRFToken"] = self.request("GET", "security/csrf_token/")["result"]

    def authenticate_web(self, username, password):
        login = self.base_url + "/login/"
        with self.opener.open(login, timeout=30) as response:
            csrf = CsrfField(response.read().decode()).value
        if not csrf:
            raise DeployError("В форме Superset отсутствует поле CSRF")
        form = urllib.parse.urlencode({
            "username": username, "password": password, "csrf_token": csrf,
        }).encode()
        request = urllib.request.Request(login, data=form, headers={"Referer": login})
        try:
            with self.opener.open(request, timeout=30):
                raise DeployError("Superset оставил открытой форму входа")
        except urllib.error.HTTPError as error:
            target = urllib.parse.urljoin(login, error.headers.get("Location", ""))
            if (error.code not in (302, 303) or not target.startswith(self.base_url + "/")
                    or urllib.parse.urlsplit(target).path.startswith("/login")):
                raise DeployError(f"Вход через форму Superset: HTTP {error.code}") from None
        welcome = self.base_url + "/superset/welcome/"
        with self.opener.open(welcome, timeout=30) as response:
            logged_in_csrf = CsrfField(response.read().decode()).value
        if not logged_in_csrf:
            raise DeployError("После входа Superset не выдал CSRF для сессии")
        self.headers["X-CSRFToken"] = logged_in_csrf

    def find(self, resource, field, value):
        page, found = 0, []
        while True:
            filters = f"(filters:!((col:{field},opr:ct,value:{value})),page:{page},page_size:50)"
            url = resource + "/?" + urllib.parse.urlencode({"q": filters})
            listing = self.request("GET", url)
            rows = listing["result"]
            found.extend(row for row in rows if row.get(field) == value)
            page += 1
            if not rows or page * 50 >= listing["count"]:
                break
        if len(found) > 1:
            raise DeployError(f"В Superset несколько объектов с именем {value}")
        return found[0] if found else None


def get_dataset(api, database_id, schema, sql):
    existing = api.find("dataset", "table_name", DATASET)
    if existing is None:
        return api.request("POST", "dataset/", {
            "database": database_id,
            "schema": schema,
            "table_name": DATASET,
            "sql": sql,
        })["id"]

    dataset_id = existing["id"]
    details = api.request("GET", f"dataset/{dataset_id}")["result"]
    database = details.get("database")
    actual_db = database.get("id") if isinstance(database, dict) else database
    if actual_db is None:
        actual_db = details.get("database_id")
    if (actual_db != database_id or details.get("schema") != schema
            or (details.get("sql") or "").strip().rstrip(";").strip() != sql):
        raise DeployError(f"Параметры существующего датасета {DATASET} отличаются")
    return dataset_id


def get_dashboard(api):
    existing = api.find("dashboard", "dashboard_title", NAME)
    if existing is None:
        dashboard_id = api.request("POST", "dashboard/", {
            "dashboard_title": NAME,
            "slug": NAME,
            "published": False,
        })["id"]
        return dashboard_id, {}
    dashboard_id = existing["id"]
    details = api.request("GET", f"dashboard/{dashboard_id}")["result"]
    if details.get("slug") != NAME:
        raise DeployError(f"Дашборд {NAME} уже существует с другим slug")
    return dashboard_id, json.loads(details.get("position_json") or "{}")


def metric(expression, label, name):
    return {
        "expressionType": "SQL",
        "sqlExpression": expression,
        "label": label,
        "hasCustomLabel": True,
        "optionName": "metric_" + name,
    }


def chart_definitions():
    trips = metric("COUNT(*)", "Поездки", "trips")
    fare = metric("SUM(amount_usd)", "Сумма, USD", "revenue")
    average = metric("AVG(amount_usd)", "Средняя оплата, USD", "average")
    return [
        ("trips", "big_number_total", [], trips, 1, {
            "metric": trips, "subheader": "Поездок", "y_axis_format": ",d",
        }),
        ("revenue", "big_number_total", [], fare, 1, {
            "metric": fare, "subheader": "Выручка, USD", "y_axis_format": ",.2f",
        }),
        ("avg_fare", "big_number_total", [], average, 1, {
            "metric": average, "subheader": "Средняя оплата, USD", "y_axis_format": ",.2f",
        }),
        ("trips_by_hour", "echarts_timeseries_bar", ["pickup_hour"], trips, 24, {
            "x_axis": "pickup_hour", "x_axis_title": "Час посадки",
            "y_axis_title": "Поездки", "show_legend": False,
            "x_axis_sort_asc": True, "x_axis_time_format": "smart_date",
        }),
        ("trips_by_day", "echarts_timeseries_line", ["pickup_day"], trips, 100, {
            "x_axis": "pickup_day", "x_axis_title": "Дата посадки",
            "y_axis_title": "Поездки", "show_legend": False,
            "x_axis_sort_asc": True, "x_axis_time_format": "%Y-%m-%d",
            "markerEnabled": True, "time_grain_sqla": "P1D",
        }),
        ("top_pickup_zones", "table", ["zone"], trips, 10, {
            "groupby": ["zone"], "query_mode": "aggregate", "show_cell_bars": True,
        }),
        ("revenue_by_borough", "pie", ["borough"], fare, 25, {
            "groupby": ["borough"], "metric": fare, "donut": True,
            "innerRadius": 45, "outerRadius": 75, "show_legend": True,
            "show_labels": True, "number_format": ",.2f",
        }),
    ]


def chart_payload(spec, dataset_id, dashboard_id):
    suffix, viz_type, columns, measure, limit, controls = spec
    by_time = bool(columns and columns[0] in ("pickup_hour", "pickup_day"))
    orderby = [[columns[0], True]] if by_time else [[measure, False]] if columns else []
    name = "team30_" + suffix
    source = {"id": dataset_id, "type": "table"}
    params = {
        "datasource": f"{dataset_id}__table",
        "viz_type": viz_type,
        "slice_name": name,
        "time_range": NO_FILTER,
        "adhoc_filters": [],
        "row_limit": limit,
        "metrics": [measure],
        "color_scheme": "supersetColors",
        **controls,
    }
    query = {
        "columns": columns, "metrics": [measure], "orderby": orderby,
        "filters": [], "row_limit": limit, "time_range": NO_FILTER,
    }
    if suffix == "trips_by_day":
        query["extras"] = {"time_grain_sqla": "P1D"}
    query_context = {
        "datasource": source, "force": False, "queries": [query],
        "form_data": params, "result_format": "json", "result_type": "full",
    }
    return {
        "slice_name": name,
        "description": DESCRIPTION,
        "datasource_id": dataset_id,
        "datasource_type": "table",
        "viz_type": viz_type,
        "dashboards": [dashboard_id],
        "params": json.dumps(params),
        "query_context": json.dumps(query_context),
    }


def save_chart(api, payload, dataset_id, dashboard_id):
    existing = api.find("chart", "slice_name", payload["slice_name"])
    if existing is None:
        return api.request("POST", "chart/", payload)["id"]

    if existing.get("datasource_id") != dataset_id or existing.get("description") != DESCRIPTION:
        raise DeployError(f"Имя {payload['slice_name']} уже занято другим графиком")
    ids = {x["id"] for x in existing.get("dashboards", [])}
    if ids - {dashboard_id}:
        raise DeployError(f"График {payload['slice_name']} используется в другом дашборде")
    chart_id = existing["id"]
    api.request("PUT", f"chart/{chart_id}", payload)
    return chart_id


def verify_chart(api, chart_id, name):
    response = api.request("GET", f"chart/{chart_id}/data/?force=true")
    result = response.get("result") or []
    if not result or any(query.get("error") or not query.get("data") for query in result):
        raise DeployError(f"График {name} не вернул данные")
    data = result[0]["data"]
    print(f"{name}: строк {len(data)}", flush=True)
    return data


def node(node_id, kind, children, parents, meta=None):
    return {
        "id": node_id, "type": kind, "children": children, "parents": parents,
        "meta": meta or {},
    }


def dashboard_layout(charts):
    rows = (("kpis", charts[:3]), ("trips", charts[3:5]), ("pickup", charts[5:]))
    root, grid, header = "ROOT_ID", "GRID_ID", "HEADER_ID"
    row_ids = ["ROW-" + key for key, _ in rows]
    layout = {
        "DASHBOARD_VERSION_KEY": "v2",
        root: node(root, "ROOT", [grid], []),
        grid: node(grid, "GRID", row_ids, [root]),
        header: node(header, "HEADER", [], [], {"text": NAME}),
    }
    for (key, group), row in zip(rows, row_ids):
        chart_ids = [f"CHART-{chart_id}" for chart_id, _ in group]
        layout[row] = node(row, "ROW", chart_ids, [root, grid], {"background": "BACKGROUND_TRANSPARENT"})
        for (chart_id, name), chart_key in zip(group, chart_ids):
            layout[chart_key] = node(chart_key, "CHART", [], [root, grid, row], {
                "chartId": chart_id,
                "sliceName": name,
                "width": 12 // len(group),
                "height": 16 if key == "kpis" else 44,
            })
    return layout


def deploy(api, database_id, schema, sql):
    dataset_id = get_dataset(api, database_id, schema, sql)
    dashboard_id, old_layout = get_dashboard(api)
    layout_charts = {
        entry["meta"]["chartId"] for entry in old_layout.values()
        if isinstance(entry, dict) and entry.get("type") == "CHART"
    }
    charts = []
    data = {}
    for spec in chart_definitions():
        payload = chart_payload(spec, dataset_id, dashboard_id)
        chart_id = save_chart(api, payload, dataset_id, dashboard_id)
        charts.append((chart_id, payload["slice_name"]))
        data[spec[0]] = verify_chart(api, chart_id, payload["slice_name"])

    trip_count = data["trips"][0]["Поездки"]
    if trip_count <= 0 or any(
        sum(row["Поездки"] for row in data[key]) != trip_count
        for key in ("trips_by_hour", "trips_by_day")
    ):
        raise DeployError("Сумма поездок по часам или дням расходится с общим счетчиком")
    if layout_charts - {chart_id for chart_id, _ in charts}:
        raise DeployError("В дашборде есть графики, которых нет в этой сборке")
    api.request("PUT", f"dashboard/{dashboard_id}", {
        "position_json": json.dumps(dashboard_layout(charts)),
        "published": True,
    })
    final = api.request("GET", f"dashboard/{dashboard_id}")["result"]
    if not final.get("published"):
        raise DeployError("Дашборд сохранен без публикации")
    print(f"Датасет {dataset_id}, дашборд {dashboard_id}, поездок {trip_count}")
    print(f"{api.base_url}/superset/dashboard/{NAME}/")


def main():
    parser = argparse.ArgumentParser(description="Собрать дашборд ДЗ7 в Superset")
    parser.add_argument("--url", required=True, help="Адрес Superset")
    parser.add_argument("--database-id", required=True, type=int, help="ID готового подключения")
    parser.add_argument("--schema", default="team30")
    parser.add_argument("--username", default="student")
    parser.add_argument("--auth", choices=("web", "api"), default="web",
                        help="Вход через форму (по умолчанию) или JWT API")
    parser.add_argument("--password-stdin", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    url = urllib.parse.urlsplit(args.url)
    localhost = url.hostname in ("127.0.0.1", "localhost", "::1")
    if (not url.hostname or url.username or url.password or url.path.rstrip("/")
            or url.query or url.fragment or not (url.scheme == "https" or (url.scheme == "http" and localhost))):
        parser.error("--url должен указывать на HTTPS или локальный порт SSH-туннеля")
    if args.database_id <= 0:
        parser.error("--database-id должен быть положительным числом")
    if not args.password_stdin and not sys.stdin.isatty():
        parser.error("Запустите скрипт в терминале или передайте пароль по stdin")
    sql = Path(__file__).with_name("dataset.sql").read_text(encoding="utf-8").strip().rstrip(";").strip()
    password = sys.stdin.readline().rstrip("\r\n") if args.password_stdin else getpass.getpass("Пароль Superset: ")
    api = Superset(args.url)
    if args.auth == "web":
        api.authenticate_web(args.username, password)
    else:
        api.authenticate_api(args.username, password)
    del password
    deploy(api, args.database_id, args.schema, sql)


if __name__ == "__main__":
    try:
        main()
    except (DeployError, OSError, KeyError, TypeError, ValueError) as error:
        sys.exit(f"Superset: {error}")
