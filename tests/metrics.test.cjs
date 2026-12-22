const {test}=require('node:test');
const assert=require('node:assert/strict');
const fs=require('node:fs');
const M=require('../assets/metrics.js');
const report=JSON.parse(fs.readFileSync('data/gold/report.json','utf8'));
test('Indicadores do navegador reconciliam com todas as tabelas Gold',()=>{
  for(const [table,key] of [['carrier_kpis','carrier'],['region_summary','region'],['monthly_trend','month']]) {
    for(const metric of M.group(report.orders,key)) {
      const gold=report.tables[table].find(r=>r[key]===metric.name);
      assert.ok(gold);
      for(const field of ['total_orders','delivered','on_time','overdue_open','cancelled','late_delivered']) assert.equal(metric[field],gold[field]);
      for(const field of ['on_time_pct','avg_freight_cost','total_freight_cost','avg_lead_time_days']) assert.ok(Math.abs(metric[field]-gold[field])<=.011,`${table}: ${field}`);
    }
  }
});
test('Filtros combinam período inclusivo, região e transportadora',()=>{
  const filters={start:'2026-02-01',end:'2026-02-28',region:'Nordeste',carrier:'Rota Sul'};
  const rows=M.filter(report.orders,filters);assert.ok(rows.length>0);
  assert.ok(rows.every(r=>r.created_at.startsWith('2026-02')&&r.region==='Nordeste'&&r.carrier==='Rota Sul'));
  const boundary=M.filter([{created_at:'2026-02-01T00:00:00Z'},{created_at:'2026-02-28T23:59:59Z'},{created_at:'2026-03-01T00:00:00Z'}],{start:filters.start,end:filters.end});
  assert.equal(boundary.length,2);
});
test('Sem pedidos ou sem entregues não há divisão por zero nem percentual inventado',()=>{
  const empty=M.summarize([]);assert.equal(empty.on_time_pct,null);assert.equal(empty.avg_freight_cost,null);assert.equal(empty.total_orders,0);
  assert.equal(M.summarize([{status:'Pendente',freight_cost:50}]).on_time_pct,null);
});
