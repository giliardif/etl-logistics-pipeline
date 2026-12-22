/* Regras compartilhadas pelo dashboard e pelos testes sem dependências externas. */
(function (root, factory) {
  if (typeof module === 'object' && module.exports) module.exports = factory();
  else root.LogisticsMetrics = factory();
})(typeof globalThis !== 'undefined' ? globalThis : this, function () {
  function summarize(orders) {
    const delivered = orders.filter(o => o.status === 'Entregue');
    const onTime = delivered.filter(o => o.on_time).length;
    const cost = orders.reduce((sum, o) => sum + o.freight_cost, 0);
    return {
      total_orders: orders.length, delivered: delivered.length, on_time: onTime,
      on_time_pct: delivered.length ? onTime / delivered.length * 100 : null,
      overdue_open: orders.filter(o => o.overdue_open).length,
      late_delivered: orders.filter(o => o.late_delivered).length,
      cancelled: orders.filter(o => o.status === 'Cancelado').length,
      total_freight_cost: cost, avg_freight_cost: orders.length ? cost / orders.length : null,
      avg_lead_time_days: delivered.length ? delivered.reduce((sum, o) => sum + o.lead_time_days, 0) / delivered.length : null
    };
  }
  function group(orders, key) {
    const groups = new Map();
    orders.forEach(o => { const value = key === 'month' ? o.created_at.slice(0, 7) : o[key]; if (!groups.has(value)) groups.set(value, []); groups.get(value).push(o); });
    return [...groups].map(([name, rows]) => ({name, ...summarize(rows)})).sort((a,b) => a.name.localeCompare(b.name));
  }
  function filter(orders, filters) {
    return orders.filter(o => (!filters.start || o.created_at.slice(0,10) >= filters.start) &&
      (!filters.end || o.created_at.slice(0,10) <= filters.end) &&
      (!filters.region || o.region === filters.region) && (!filters.carrier || o.carrier === filters.carrier));
  }
  return { summarize, group, filter };
});
