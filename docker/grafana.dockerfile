FROM docker.arvancloud.ir/grafana/grafana:12.3.3

ARG CH_PLUGIN_VERSION=4.17.0

RUN mkdir -p /var/lib/grafana/plugins && \
    wget -q -O /tmp/ch-plugin.zip \
      "https://github.com/grafana/clickhouse-datasource/releases/download/v${CH_PLUGIN_VERSION}/grafana-clickhouse-datasource-${CH_PLUGIN_VERSION}.linux_amd64.zip" && \
    unzip -q /tmp/ch-plugin.zip -d /var/lib/grafana/plugins/ && \
    rm /tmp/ch-plugin.zip && \
    chown -R grafana:root /var/lib/grafana/plugins

ENV GF_PLUGINS_PREINSTALL=grafana-clickhouse-datasource
