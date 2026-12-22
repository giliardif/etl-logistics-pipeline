import json
import tempfile
import unittest
from pathlib import Path
import pandas as pd
from etl_pipeline import clean_orders, extract_orders, parse_as_of, run_pipeline, summarize

AS_OF = parse_as_of('2026-07-01T00:00:00Z')


def order(**changes):
    row = dict(order_id='1', created_at='2026-06-01T00:00:00Z', delivered_at=None,
               status='Em Trânsito', carrier='Rota Sul', region='Nordeste', weight_kg=5,
               freight_cost=50, sla_days=3, customer_id='C1')
    row.update(changes)
    return row


class PipelineTest(unittest.TestCase):
    def test_deadline_boundaries_and_cancelled(self):
        rows = [order(order_id='a', status='Entregue', delivered_at='2026-06-04T00:00:00Z'),
                order(order_id='b', status='Entregue', delivered_at='2026-06-04T00:00:01Z'),
                order(order_id='c'), order(order_id='d', status='Cancelado'),
                order(order_id='e', created_at='2026-06-28T00:00:00Z')]
        silver, rejected, _ = clean_orders(pd.DataFrame(rows), AS_OF)
        self.assertEqual(len(rejected), 0)
        self.assertEqual(silver['on_time'].to_list(), [True, False, False, False, False])
        self.assertEqual(silver['overdue_open'].to_list(), [False, False, True, False, False])
        metric = summarize(silver, 'carrier').to_dicts()[0]
        self.assertEqual(metric['on_time_pct'], 50)
        self.assertEqual(metric['delivered'], 2)
        self.assertEqual(metric['overdue_open'], 1)
        self.assertEqual(metric['total_freight_cost'], 250)

    def test_invalid_values_are_quarantined_not_zeroed(self):
        rows = [order(order_id='a', freight_cost=-1), order(order_id='b', weight_kg=float('inf')),
                order(order_id='c', status='Entregue'), order(order_id='d', status='Pendente', delivered_at='2026-06-02'),
                order(order_id='e', created_at='invalid'), order(order_id='f', sla_days=1.5),
                order(order_id='g', delivered_at='bad date'), order(order_id='h', region='desconhecida')]
        silver, rejected, quality = clean_orders(pd.DataFrame(rows), AS_OF)
        self.assertEqual(silver.height, 0)
        self.assertEqual(quality['rejected_rows'], 8)
        self.assertEqual(rejected.iloc[0].freight_cost, -1)
        self.assertTrue(rejected.rejection_reason.str.len().gt(0).all())
        self.assertEqual(summarize(silver, 'carrier').height, 0)

    def test_duplicates_keep_first_valid_order(self):
        rows = [order(freight_cost=-2), order(freight_cost=30), order(freight_cost=80)]
        silver, rejected, quality = clean_orders(pd.DataFrame(rows), AS_OF)
        self.assertEqual(silver['freight_cost'].to_list(), [30])
        self.assertEqual(quality['duplicate_rows'], 1)
        self.assertEqual(len(rejected), 2)

    def test_dates_timezone_and_lead_time(self):
        rows = [order(status='Entregue', delivered_at='2026-06-03T21:00:00-03:00'),
                order(order_id='future', created_at='2027-01-01'),
                order(order_id='before', status='Entregue', delivered_at='2026-05-01')]
        silver, rejected, _ = clean_orders(pd.DataFrame(rows), AS_OF)
        self.assertEqual(silver.height, 1)
        self.assertTrue(silver['on_time'][0])
        self.assertEqual(silver['lead_time_days'][0], 3)
        self.assertEqual(len(rejected), 2)

    def test_no_deliveries_has_no_percentage(self):
        silver, _, _ = clean_orders(pd.DataFrame([order()]), AS_OF)
        metric = summarize(silver, 'carrier').to_dicts()[0]
        self.assertIsNone(metric['on_time_pct'])
        self.assertIsNone(metric['avg_lead_time_days'])

    def test_missing_file_and_schema_fail_explicitly(self):
        with self.assertRaises(FileNotFoundError):
            extract_orders('/nonexistent/orders.csv')
        with self.assertRaisesRegex(ValueError, 'Colunas obrigatórias'):
            clean_orders(pd.DataFrame({'order_id': ['1']}), AS_OF)

    def test_synthetic_data_is_reproducible_and_consistent(self):
        pd.testing.assert_frame_equal(extract_orders(), extract_orders())
        silver, rejected, quality = clean_orders(extract_orders(), AS_OF)
        self.assertEqual(len(rejected), 0)
        self.assertEqual(silver.height, quality['input_rows'])
        self.assertEqual(silver['created_at'].dt.strftime('%Y-%m').n_unique(), 6)

    def test_full_csv_run_and_artifacts(self):
        with tempfile.TemporaryDirectory() as temp:
            source = Path(temp) / 'orders.csv'
            pd.DataFrame([order(order_id='001'), order(order_id='bad', freight_cost=-10)]).to_csv(source, index=False)
            root = Path(temp) / 'output'
            report = run_pipeline(str(source), root, AS_OF.isoformat())
            saved = json.loads((root / 'gold/report.json').read_text())
            self.assertEqual(saved, report)
            self.assertEqual(saved['orders'][0]['order_id'], '001')
            self.assertEqual(report['quality']['rejected_rows'], 1)
            self.assertTrue((root / 'quarantine/rejected_orders.csv').exists())
            self.assertTrue((root / 'bronze/orders_latest.parquet').exists())
            self.assertEqual(len(saved['stages']), 4)

    def test_all_invalid_and_empty_csv_still_emit_valid_json(self):
        with tempfile.TemporaryDirectory() as temp:
            source = Path(temp) / 'orders.csv'
            for rows in ([order(freight_cost=-2)], []):
                pd.DataFrame(rows, columns=list(order())).to_csv(source, index=False)
                report = run_pipeline(str(source), Path(temp) / 'out', AS_OF.isoformat())
                self.assertEqual(report['orders'], [])
                self.assertEqual(report['tables']['carrier_kpis'], [])


if __name__ == '__main__':
    unittest.main()
