'use strict';
const $ = id => document.getElementById(id);
const M = LogisticsMetrics;
const nf = new Intl.NumberFormat('pt-BR');
const money = n => n == null ? '—' : new Intl.NumberFormat('pt-BR', {style:'currency',currency:'BRL'}).format(n);
const pct = n => n == null ? '—' : n.toLocaleString('pt-BR',{maximumFractionDigits:1,minimumFractionDigits:1}) + '%';
const escapeXML = text => String(text).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&apos;'}[c]));
const icons = {
  overview:'<path d="m3 10 9-7 9 7v10H3Z"/><path d="M9 20v-7h6v7"/>',
  truck:'<path d="M2 5h12v12H2ZM14 9h4l4 4v4h-8"/><circle cx="6" cy="18" r="2"/><circle cx="18" cy="18" r="2"/>',
  chart:'<path d="M3 21V11h4v10M10 21V6h4v15M17 21V2h4v19"/>',
  layers:'<path d="m12 3 10 5-10 5L2 8Zm-10 9 10 5 10-5M2 16l10 5 10-5"/>',
  info:'<circle cx="12" cy="12" r="9"/><path d="M12 11v6M12 7h.01"/>',
  check:'<circle cx="12" cy="12" r="9"/><path d="m7 12 3 3 7-7"/>',
  cost:'<ellipse cx="12" cy="5" rx="8" ry="3"/><path d="M4 5v7c0 4 16 4 16 0V5M4 12v6c0 4 16 4 16 0v-6"/>',
  alert:'<path d="m12 3 10 18H2Z M12 9v5M12 17h.01"/>',
  download:'<path d="M12 2v13m-5-5 5 5 5-5M3 15v6h18v-6"/>',
  trend:'<path d="m3 17 6-7 5 4 7-10M16 4h5v5"/>',
  play:'<path d="m8 4 12 8-12 8Z"/>',
  refresh:'<path d="M20 10a8 8 0 1 0-1 8M20 3v7h-7"/>'
};
document.querySelectorAll('[data-icon]').forEach(el => { el.innerHTML = `<svg class="icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${icons[el.dataset.icon] || icons.info}</svg>`; });
let report, selected = [];
const titles = {
  overview:['Visão geral da operação','Desempenho logístico e eficiência de entregas'],
  carriers:['Transportadoras','Compare prazo, custo e tempo de entrega'],
  regions:['Desempenho por região','Uma visão da distribuição e dos prazos da operação'],
  pipeline:['Pipeline ETL','Qualidade e rastreabilidade dos dados publicados'],
  about:['Sobre o projeto','Logística, engenharia de dados e decisões de negócio']
};
function navigate() {
  const view = location.hash.slice(1) in titles ? location.hash.slice(1) : 'overview';
  document.body.dataset.view = view;
  $('page-title').textContent = titles[view][0];
  $('page-subtitle').textContent = titles[view][1];
  document.querySelectorAll('[data-view]').forEach(a => { if (a.dataset.view === view) a.setAttribute('aria-current','page'); else a.removeAttribute('aria-current'); });
  document.querySelectorAll('[data-panel]').forEach(panel => {panel.hidden = panel.dataset.panel !== view;});
  const analytical = ['overview','carriers','regions'].includes(view);
  ['filters','kpis','filter-message'].forEach(id => $(id).hidden = !analytical);
}
window.addEventListener('hashchange', navigate);
function empty(container, message = 'Nenhum pedido para os filtros selecionados.') {
  container.replaceChildren(); const el = document.createElement('p'); el.className = 'empty'; el.textContent = message; container.append(el);
}
function svg(container, width, height, label, content) {
  container.innerHTML = `<svg viewBox="0 0 ${width} ${height}" role="img" aria-label="${escapeXML(label)}" xmlns="http://www.w3.org/2000/svg"><title>${escapeXML(label)}</title>${content}</svg>`;
}
function trend(orders) {
  const container = $('trend-chart');
  if (!orders.length) return empty(container);
  const byMonth = new Map(M.group(orders,'month').map(r => [r.name,r]));
  const names = [...byMonth.keys()].sort();
  const months = [];
  let cursor = new Date(names[0] + '-01T00:00:00Z');
  const last = names.at(-1);
  while (cursor.toISOString().slice(0,7) <= last) {
    const name = cursor.toISOString().slice(0,7);
    months.push(byMonth.get(name) || {name,total_orders:0,delivered:0});
    cursor.setUTCMonth(cursor.getUTCMonth()+1);
  }
  const w=620,h=235,left=45,right=36,top=18,bottom=37,plotH=h-top-bottom;
  const max = Math.max(1,Math.ceil(Math.max(...months.map(r=>r.total_orders))/4)*4);
  const x = i => months.length === 1 ? (w+left-right)/2 : left+i*(w-left-right)/(months.length-1);
  const y = n => top + plotH - n/max*plotH;
  let s='';
  for(let i=0;i<=4;i++) {const val=max*i/4;s+=`<line x1="${left}" x2="${w-right}" y1="${y(val)}" y2="${y(val)}" stroke="#e8edf5"/><text x="${left-9}" y="${y(val)+4}" text-anchor="end" fill="#718096" font-size="11">${nf.format(val)}</text>`;}
  const step = Math.max(1,Math.ceil(months.length/7));
  months.forEach((r,i)=> {if(i%step===0 || i===months.length-1) { const label=new Date(r.name+'-01T00:00:00Z').toLocaleDateString('pt-BR',{month:'short',year:'2-digit',timeZone:'UTC'});s+=`<text x="${x(i)}" y="${h-10}" text-anchor="${i===months.length-1?'end':i===0?'start':'middle'}" fill="#718096" font-size="11">${escapeXML(label)}</text>`;}});
  ['delivered','total_orders'].forEach((key,idx)=> {
    const color=idx?'#2563eb':'#10b981';
    const pts=months.map((r,i)=>`${x(i)},${y(r[key])}`).join(' ');
    if (!idx) s+=`<polygon points="${x(0)},${y(0)} ${pts} ${x(months.length-1)},${y(0)}" fill="#10b981" fill-opacity=".08"/>`;
    s+=`<polyline points="${pts}" fill="none" stroke="${color}" stroke-width="2.7" stroke-linecap="round" stroke-linejoin="round"/>`;
    months.forEach((r,i)=>s+=`<circle cx="${x(i)}" cy="${y(r[key])}" r="3.5" fill="white" stroke="${color}" stroke-width="2"><title>${escapeXML(r.name)} · ${idx?'Pedidos':'Entregues'}: ${nf.format(r[key])}</title></circle>`);
  });
  svg(container,w,h,'Pedidos e entregues por mês de criação. '+months.map(r=>`${r.name}: ${r.total_orders} pedidos, ${r.delivered} entregues`).join('; '),s);
}
function carrierBars(rows) {
  const container=$('carrier-chart'); container.replaceChildren();
  if(!rows.length) return empty(container);
  [...rows].sort((a,b)=>(b.on_time_pct??-1)-(a.on_time_pct??-1)).forEach(r=> {
    const row=document.createElement('div');row.className='bar-row';
    const label=document.createElement('span'); label.className='bar-label';label.textContent=r.name;label.title=r.name;
    const track=document.createElement('div');track.className='bar-track';track.setAttribute('aria-hidden','true');
    const fill=document.createElement('div');fill.className='bar-fill'+(r.on_time_pct!=null&&r.on_time_pct<95?' warn':'');fill.style.width=(r.on_time_pct??0)+'%';track.append(fill);
    const value=document.createElement('strong');value.textContent=pct(r.on_time_pct);value.title=`${r.on_time} de ${r.delivered} entregas no prazo`;
    row.append(label,track,value);container.append(row);
  });
}
function regionChart(rows) {
  const container=$('region-chart'); if(!rows.length) return empty(container);
  const w=540,h=223,left=40,right=8,top=22,bottom=44,ph=h-top-bottom;
  const max=Math.max(1,Math.ceil(Math.max(...rows.map(r=>r.total_orders))/4)*4),slot=(w-left-right)/rows.length;
  let s='';
  for(let i=0;i<=4;i++){const v=max*i/4,y=top+ph-v/max*ph;s+=`<line x1="${left}" x2="${w-right}" y1="${y}" y2="${y}" stroke="#e8edf5"/><text x="${left-8}" y="${y+4}" fill="#718096" text-anchor="end" font-size="11">${nf.format(v)}</text>`;}
  rows.forEach((r,i)=>{const x=left+slot*i+slot*.21,bw=slot*.58,bh=r.total_orders/max*ph,y=top+ph-bh;s+=`<rect x="${x}" y="${y}" width="${bw}" height="${bh}" rx="4" fill="#2563eb"><title>${escapeXML(r.name)}: ${nf.format(r.total_orders)} pedidos</title></rect><text x="${x+bw/2}" y="${y-7}" text-anchor="middle" fill="#203148" font-size="12" font-weight="600">${nf.format(r.total_orders)}</text><text x="${x+bw/2}" y="${h-18}" text-anchor="middle" fill="#65758b" font-size="10">${escapeXML(r.name)}</text>`;});
  svg(container,w,h,'Volume por região. '+rows.map(r=>`${r.name}: ${r.total_orders} pedidos`).join('; '),s);
}
function table(containerId, rows, first, detailed=false) {
  const container=$(containerId); if(!rows.length) return empty(container);
  const table=document.createElement('table'),thead=document.createElement('thead'),header=document.createElement('tr'),tbody=document.createElement('tbody');
  const columns = detailed ? [first,'Pedidos','Entregues','No prazo','Vencidos abertos','Lead time','Frete médio','Custo total'] : [first,'Pedidos','No prazo','Frete médio'];
  columns.forEach(label=>{const th=document.createElement('th');th.scope='col';th.textContent=label;header.append(th);});thead.append(header);
  [...rows].sort((a,b)=>b.total_orders-a.total_orders || a.name.localeCompare(b.name)).forEach(r=>{
    const row=document.createElement('tr');
    const values=detailed?[r.name,nf.format(r.total_orders),nf.format(r.delivered),{pct:r.on_time_pct},nf.format(r.overdue_open),r.avg_lead_time_days==null?'—':r.avg_lead_time_days.toLocaleString('pt-BR',{maximumFractionDigits:1})+' d',money(r.avg_freight_cost),money(r.total_freight_cost)]:[r.name,nf.format(r.total_orders),{pct:r.on_time_pct},money(r.avg_freight_cost)];
    values.forEach((v,i)=>{const cell=document.createElement(i===0?'th':'td');if(i===0)cell.scope='row';if(typeof v==='object'){const badge=document.createElement('span');badge.className='badge'+(v.pct!=null&&v.pct<95?' warn':'');badge.textContent=pct(v.pct);cell.append(badge);}else cell.textContent=v;row.append(cell);});tbody.append(row);
  });table.append(thead,tbody);container.replaceChildren(table);
}
function update() {
  if(!report)return;
  const filters={start:$('start').value,end:$('end').value,region:$('region').value,carrier:$('carrier').value};
  const invalid=filters.start&&filters.end&&filters.start>filters.end;
  selected=invalid?[]:M.filter(report.orders,filters);
  const k=M.summarize(selected), carriers=M.group(selected,'carrier'), regions=M.group(selected,'region');
  $('filter-message').textContent=invalid?'A data inicial deve ser anterior ou igual à data final.':`${nf.format(selected.length)} de ${nf.format(report.orders.length)} pedidos · filtros aplicados a todos os indicadores e gráficos`;
  $('kpi-total').textContent=nf.format(k.total_orders);
  $('kpi-total-sub').textContent=`${nf.format(k.delivered)} entregues · ${nf.format(k.cancelled)} cancelados`;
  $('kpi-on-time').textContent=pct(k.on_time_pct);
  $('kpi-on-time-sub').textContent=`${nf.format(k.on_time)} de ${nf.format(k.delivered)} entregas concluídas`;
  $('kpi-cost').textContent=money(k.avg_freight_cost);
  $('kpi-overdue').textContent=nf.format(k.overdue_open);
  $('export').disabled=selected.length===0;
  trend(selected);carrierBars(carriers);regionChart(regions);
  table('overview-table',carriers,'Transportadora');table('carriers-table',carriers,'Transportadora',true);table('regions-table',regions,'Região',true);
}
function resetFilters() { ['start','end','region','carrier'].forEach(id=>$(id).value='');update(); }
function metadata() {
  const utc=new Intl.DateTimeFormat('pt-BR',{dateStyle:'short',timeStyle:'short',timeZone:'UTC'});
  const reference=utc.format(new Date(report.as_of))+' UTC', generated=utc.format(new Date(report.generated_at))+' UTC';
  $('source-label').textContent=report.source==='synthetic'?'Dados demonstrativos':'Dados de arquivo CSV';
  $('data-reference').textContent=`Referência dos prazos: ${reference} · Relatório gerado em ${generated}`;
  $('reference-about').textContent=`Instante de referência do relatório: ${reference}.`;
  $('execution-time').textContent='Gerado em '+generated;
  const quality=$('quality');quality.replaceChildren();
  [['input_rows','Recebidos'],['accepted_rows','Aprovados'],['rejected_rows','Rejeitados'],['duplicate_rows','Duplicados rejeitados']].forEach(([key,label])=>{const card=document.createElement('article'),name=document.createElement('span'),value=document.createElement('strong');name.textContent=label;value.textContent=nf.format(report.quality[key]);card.append(name,value);quality.append(card);});
  const stages=$('stages');stages.replaceChildren();report.stages.forEach(stage=>{const row=document.createElement('div');row.className='stage';const name=document.createElement('strong'),status=document.createElement('span'),time=document.createElement('span');name.textContent=stage.stage;status.className='badge';status.textContent=stage.status==='success'?'Concluída':'Falhou';time.className='meta';time.textContent=nf.format(stage.duration_ms)+' ms';row.append(name,status,time);stages.append(row);});
}
async function load() {
  const feedback=$('feedback');feedback.hidden=false;feedback.className='';feedback.textContent='Carregando os resultados do pipeline…';$('refresh').disabled=true;
  try {
    const response=await fetch('data/gold/report.json',{cache:'no-store'});
    if(!response.ok) throw new Error(`HTTP ${response.status}`);
    const data=await response.json();
    if(data.schema_version!==2 || !Array.isArray(data.orders) || !data.quality || !Array.isArray(data.stages) || !Number.isFinite(Date.parse(data.as_of)) || !Number.isFinite(Date.parse(data.generated_at))) throw new Error('Relatório incompatível');
    report=data;
    ['region','carrier'].forEach(key=>{
      const current=$(key).value;$(key).replaceChildren(new Option('Todas',''));
      [...new Set(report.orders.map(o=>o[key]))].sort().forEach(name=>$(key).add(new Option(name,name)));
      if([...$(key).options].some(o=>o.value===current))$(key).value=current;
    });
    metadata();update();navigate();$('application').hidden=false;feedback.hidden=true;
    return data;
  }catch(error){
    feedback.className='error';feedback.textContent=report?'Não foi possível atualizar o relatório. Os dados da última leitura permanecem na tela.':'Não foi possível carregar os dados. Confira a publicação de data/gold/report.json.';
    const retry=document.createElement('button');retry.type='button';retry.className='button';retry.textContent='Tentar novamente';retry.addEventListener('click',load);feedback.append(retry);
    console.error('Falha na leitura do relatório:',error);
    return null;
  }finally{$('refresh').disabled=false;}
}
$('export').addEventListener('click',()=>{
  const columns=['order_id','created_at','delivered_at','status','carrier','region','weight_kg','freight_cost','sla_days','on_time','overdue_open','lead_time_days'];
  const field=value=>{let text=value==null?'':String(value);if(/^[=+@\-\t\r\n]/.test(text))text="'"+text;return '"'+text.replace(/"/g,'""')+'"';};
  const csv='\uFEFF'+[columns,...selected.map(o=>columns.map(key=>o[key]))].map(row=>row.map(field).join(';')).join('\r\n');
  const url=URL.createObjectURL(new Blob([csv],{type:'text/csv;charset=utf-8;'}));const link=document.createElement('a');link.href=url;link.download='logistics-pedidos.csv';document.body.append(link);link.click();link.remove();setTimeout(()=>URL.revokeObjectURL(url),1000);
});
['start','end','region','carrier'].forEach(id=>$(id).addEventListener('change',update));
$('reset').addEventListener('click',resetFilters);
navigate();load();
