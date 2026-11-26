# Grafana with the ClickHouse plugin and the GDELT dashboards baked in
# (no internet access needed at runtime, same image for compose and K8s).
FROM grafana/grafana:11.3.0
RUN grafana-cli plugins install grafana-clickhouse-datasource 4.5.1
COPY provisioning /etc/grafana/provisioning
COPY dashboards /var/lib/grafana/dashboards
ENV GF_AUTH_ANONYMOUS_ENABLED=true \
    GF_AUTH_ANONYMOUS_ORG_ROLE=Viewer \
    GF_DASHBOARDS_DEFAULT_HOME_DASHBOARD_PATH=/var/lib/grafana/dashboards/gdelt-analytics.json \
    CLICKHOUSE_HOST=clickhouse CLICKHOUSE_PORT=8123 CLICKHOUSE_USER=default
