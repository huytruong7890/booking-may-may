import json

with open('monitoring/grafana/provisioning/dashboards/kafka-connect.json', 'r') as f:
    d = json.load(f)

for panel in d.get('panels', []):
    if panel.get('type') == 'graph' and panel.get('id') == 8:
        panel['title'] = 'Throughput (Records/sec)'
        panel['targets'] = [{
            'expr': 'rate(kafka_connect_sink_task_metrics_sink_record_read_rate[1m]) or rate(kafka_connect_source_task_metrics_source_record_write_rate[1m])',
            'refId': 'A',
            'legendFormat': '{{connector}}'
        }]
    elif panel.get('type') == 'singlestat' and panel.get('id') == 12:
        panel['title'] = 'Connector Status'
        panel['targets'] = [{
            'expr': 'up{job="kafka-connect"}',
            'refId': 'A'
        }]
        panel['valueName'] = 'current'
    elif panel.get('type') == 'singlestat' and panel.get('id') == 11:
        panel['title'] = 'Error Rate'
        panel['targets'] = [{
            'expr': 'sum(rate(kafka_connect_task_error_metrics_total_errors_logged[1m]))',
            'refId': 'A'
        }]
        panel['valueName'] = 'current'
    elif panel.get('type') == 'table' and panel.get('id') == 9:
        panel['title'] = 'Consumer Lag'
        panel['targets'] = [{
            'expr': 'max by (client_id) (kafka_consumer_records_lag_max)',
            'format': 'table',
            'instant': True,
            'refId': 'A'
        }]

with open('monitoring/grafana/provisioning/dashboards/kafka-connect.json', 'w') as f:
    json.dump(d, f, indent=2)
