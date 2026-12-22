'use strict';
(() => {
  const stageInfo = [
    ['Extração','Leitura da base de pedidos'],
    ['Bronze','Preservação dos dados de origem'],
    ['Silver','Validação, limpeza e cálculo de prazos'],
    ['Gold','Geração dos indicadores e arquivos Parquet'],
    ['Publicação','Disponibilização do novo relatório ao painel']
  ];
  const labels = {pending:'Aguardando',running:'Em execução',success:'Concluída',failed:'Falhou'};
  let available=false, busy=false, currentRun=null, timer=null, retryTimer=null, monitorErrors=0;
  const formatDuration = ms => ms==null?'—':ms<1000?Math.round(ms)+' ms':(ms/1000).toLocaleString('pt-BR',{maximumFractionDigits:2})+' s';
  function message(text,error=false) {
    $('run-message').textContent=text;$('run-message').classList.toggle('run-error',error);
  }
  function enableButton() {
    $('run-pipeline').disabled=!available||busy;
    $('run-button-label').textContent=busy?'Executando…':currentRun?'Executar novamente':'Executar pipeline';
  }
  function render(run) {
    currentRun=run;
    const stages=run?.stages||stageInfo.map(([stage])=>({stage,status:'pending',duration_ms:null}));
    const completed=stages.filter(stage=>stage.status==='success').length;
    $('run-progress').value=completed;$('run-count').textContent=`${completed} de 5 concluídas`;
    $('live-stages').replaceChildren();
    stages.forEach((stage,i)=>{
      const li=document.createElement('li');li.className='live-stage '+stage.status;
      const marker=document.createElement('span');marker.className='stage-marker';marker.textContent=stage.status==='success'?'✓':stage.status==='failed'?'!':String(i+1);
      const detail=document.createElement('div'),title=document.createElement('strong'),description=document.createElement('span');
      title.textContent=stage.stage;description.textContent=stageInfo[i][1];detail.append(title,description);
      const state=document.createElement('span');state.className='stage-state';state.textContent=run?.status==='failed'&&stage.status==='pending'?'Não executada':labels[stage.status]||'Aguardando';
      const duration=document.createElement('span');duration.className='stage-duration';duration.textContent=formatDuration(stage.duration_ms);
      li.append(marker,detail,state,duration);$('live-stages').append(li);
    });
    const stateLabels={queued:'Preparando execução',running:'Processamento em andamento',success:'Processamento concluído',failed:'Processamento interrompido'};
    $('run-state').textContent=run?stateLabels[run.status]:'Pronto para executar';
    $('run-state').className='run-state '+(run?.status||'ready');
    $('run-duration').textContent=run?.duration_ms==null?'':`Duração: ${formatDuration(run.duration_ms)}`;
    $('run-id').textContent=run?run.id.slice(0,8):'Ainda não executado';$('run-id').title=run?.id||'';
    $('run-start').textContent=run?new Date(run.started_at).toLocaleString('pt-BR'):'—';
    $('run-total-duration').textContent=formatDuration(run?.duration_ms);enableButton();
  }
  function schedulePoll(id,delay=600) {clearTimeout(timer);timer=setTimeout(()=>poll(id),delay);}
  async function refreshDashboard(run) {
    $('run-dashboard-state').textContent='Carregando novo relatório…';
    const data=await load();
    if(data?.run_id===run.id) {
      $('run-dashboard-state').textContent='Indicadores atualizados';
      message(`Execução concluída. ${nf.format(run.quality.accepted_rows)} pedidos processados e ${nf.format(run.quality.rejected_rows)} rejeitados. O painel está atualizado.`);
    } else {
      $('run-dashboard-state').textContent=data?'Relatório mais recente disponível':'Atualização pendente';
      message('O processamento terminou. Recarregue o relatório para conferir a versão mais recente.',true);
    }
  }
  async function poll(id) {
    try {
      const response=await fetch('/api/pipeline/runs/'+encodeURIComponent(id),{cache:'no-store'});
      if(!response.ok)throw new Error('Consulta indisponível');
      const run=await response.json();monitorErrors=0;render(run);
      if(['queued','running'].includes(run.status)) {
        busy=true;enableButton();const active=run.stages.find(s=>s.status==='running');
        message(active?`${active.stage}: processamento em andamento…`:'Preparando o processamento…');schedulePoll(id);
      } else {
        busy=false;enableButton();
        if(run.status==='success')await refreshDashboard(run);
        else {$('run-dashboard-state').textContent='Relatório anterior preservado';message(run.error||'O processamento não foi concluído.',true);}
      }
    } catch(error) {
      monitorErrors+=1;
      if(monitorErrors<=3){message('A conexão foi interrompida. Consultando o andamento novamente…',true);schedulePoll(id,1500);}
      else {
        busy=false;available=false;enableButton();$('runner-connection').textContent='Conexão interrompida';
        $('run-dashboard-state').textContent='Andamento não confirmado';
        message('Não foi possível confirmar o andamento. Use “Reconectar execução” antes de iniciar outra execução.',true);$('reconnect-pipeline').hidden=false;
      }
    }
  }
  async function connect() {
    $('reconnect-pipeline').hidden=true;
    try {
      const response=await fetch('/api/pipeline',{cache:'no-store'});
      if(!response.ok)throw new Error('API indisponível');
      const state=await response.json();if(state.enabled!==true)throw new Error('Execução indisponível');
      available=true;monitorErrors=0;$('runner-connection').textContent=state.environment==='production'?'Processamento conectado':'Ambiente de teste conectado';
      const run=state.latest_run;busy=!!run&&['queued','running'].includes(run.status);render(run);
      if(run)await poll(run.id);else message('Tudo pronto. Clique em “Executar pipeline” para processar a base demonstrativa.');
    } catch(error) {
      available=false;busy=false;enableButton();$('runner-connection').textContent='Servidor Python indisponível';
      $('run-state').textContent='Execução indisponível';message('Não foi possível conectar ao processamento. Tente reconectar em alguns instantes.',true);$('reconnect-pipeline').hidden=false;
    }
  }
  $('run-pipeline').addEventListener('click',async()=>{
    if(!available||busy)return;
    const previousRun=currentRun;busy=true;render(null);enableButton();
    $('run-state').textContent='Iniciando processamento';message('Solicitando a execução ao Python…');$('run-dashboard-state').textContent='Aguardando processamento';
    try {
      const response=await fetch('/api/pipeline/runs',{method:'POST',headers:{'X-Pipeline-Request':'dashboard'}});
      const data=await response.json();
      if(response.status===409&&data.run){render(data.run);message('Acompanhando a execução já em andamento…');schedulePoll(data.run.id,0);return;}
      if(response.status===429){
        busy=false;render(previousRun);$('run-dashboard-state').textContent=previousRun?.status==='success'?'Relatório anterior disponível':'Aguardando execução';
        message(`Aguarde ${data.retry_after} segundos antes de executar novamente.`,true);available=false;enableButton();
        clearTimeout(retryTimer);retryTimer=setTimeout(()=>{available=true;enableButton();},data.retry_after*1000);return;
      }
      if(!response.ok)throw new Error('O processamento não iniciou');render(data);schedulePoll(data.id,0);
    }catch(error){
      busy=false;available=false;enableButton();message('Não foi possível confirmar o início. Reconecte para verificar se a execução foi aceita.',true);$('reconnect-pipeline').hidden=false;
    }
  });
  $('refresh').addEventListener('click',async()=>{if(currentRun?.status==='success')await refreshDashboard(currentRun);else await load();});
  const reconnect=document.createElement('button');reconnect.type='button';reconnect.id='reconnect-pipeline';reconnect.className='button';reconnect.textContent='Reconectar execução';reconnect.hidden=true;reconnect.addEventListener('click',connect);$('run-message').after(reconnect);
  render(null);connect();
})();
