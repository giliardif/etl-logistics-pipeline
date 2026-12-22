# Logistics — Data Intelligence

Pipeline de engenharia de dados e dashboard de desempenho logístico de **Giliardi Freitas**.

**[Abrir dashboard](https://logistics-data-intelligence.onrender.com/)** · [LinkedIn](https://www.linkedin.com/in/giliardi-freitas)

## Problema e solução

Uma operação precisa comparar transportadoras, identificar pedidos vencidos e entender o custo de frete. O projeto transforma pedidos em uma base validada e indicadores reproduzíveis, com navegação por visão geral, transportadoras, regiões, pipeline e metodologia.

A demonstração contém **1.200 pedidos sintéticos**, distribuídos entre janeiro e junho de 2026, com transportadoras fictícias. Sua referência de prazo é **01/07/2026 às 00:00 UTC**. Os resultados são ilustrativos, não representam empresas reais nem ganhos operacionais medidos.

## Arquitetura

| Etapa | Comportamento | Saída |
|---|---|---|
| Extração | CSV informado ou demonstração determinística com seed 42 | DataFrame Pandas |
| Bronze | Preserva a entrada e adiciona horário de ingestão | `data/bronze/orders_latest.parquet` |
| Silver | Valida tipos, datas, valores, status e duplicidades; calcula prazo e lead time com Polars | `data/silver/orders_clean.parquet` |
| Quarentena | Mantém os registros rejeitados e o motivo | `data/quarantine/rejected_orders.csv` |
| Gold | Agrega por transportadora, região e mês de criação | Parquet e `data/gold/report.json` |
| Dashboard | Lê o JSON do Python; recalcula resultados ao filtrar | HTML, CSS e JavaScript sem CDN |

O JSON inclui versão do contrato, instante de referência, origem, qualidade, duração das etapas, pedidos validados e tabelas agregadas. Sua gravação usa substituição atômica para evitar leitura parcial pelo navegador.

O botão **Executar pipeline** inicia o processamento real no servidor. **Recarregar relatório** apenas lê os resultados já produzidos. Não há terminal simulado, métricas aleatórias no navegador ou dados de fallback que escondam erros de carregamento.

## Executar

Requer Python 3.12 e, para os testes do navegador em JavaScript, Node.js 22 ou superior.

```bash
git clone https://github.com/giliardif/etl-logistics-pipeline.git
cd etl-logistics-pipeline
python -m venv .venv
# Linux / macOS
source .venv/bin/activate
# Windows PowerShell: .venv\Scripts\Activate.ps1
pip install -r requirements-api.txt
python pipeline_server.py
```

Abra `http://localhost:8000`. Abrir o HTML diretamente com `file://` não permite o carregamento do JSON em navegadores comuns.

### Fonte própria

```bash
python etl_pipeline.py --source pedidos.csv --output-dir data_local --as-of 2026-07-01T00:00:00Z
```

Se o caminho informado não existir, o comando falha explicitamente. Para usar o relatório de fonte própria no dashboard local, copie `data_local/gold/report.json` para `data/gold/report.json`. O JSON inclui pedidos individuais e `customer_id`: mantenha dados reais em ambiente privado e publique somente a demonstração sintética no portfólio.

### Contrato do CSV

| Coluna | Regra |
|---|---|
| `order_id` | Texto obrigatório; preserva zeros à esquerda |
| `created_at` | Data válida, até o instante de referência |
| `delivered_at` | Obrigatória somente para entregues; sem data para outros status |
| `status` | `Entregue`, `Em Trânsito`, `Pendente`, `Cancelado` ou legado `Atrasado` |
| `carrier` | Nome obrigatório da transportadora |
| `region` | `Nordeste`, `Sudeste`, `Sul`, `Norte` ou `Centro-Oeste` |
| `weight_kg` | Número finito, maior ou igual a zero |
| `freight_cost` | Custo de frete finito, maior ou igual a zero |
| `sla_days` | Inteiro positivo em dias corridos |
| `customer_id` | Texto obrigatório |

Datas aceitam ISO 8601. Datas sem fuso são interpretadas como UTC; datas com fuso são convertidas para UTC. A entrega deve ser igual ou posterior à criação e não pode estar no futuro da referência. Campos de texto são aparados. Colunas extras são mantidas na Bronze, mas não entram na Silver.

Linhas inválidas são separadas na quarentena, sem converter custos negativos em zero. Entre duplicatas válidas, a primeira ocorrência do `order_id` vence. O status legado `Atrasado` é normalizado para `Em Trânsito`; o vencimento é calculado pela data e pelo SLA. CSV sem linhas ou totalmente rejeitado produz relatório vazio válido.

## Regras dos indicadores

| Indicador | Definição |
|---|---|
| Pedidos | Quantidade de pedidos aceitos nos filtros, incluindo cancelados |
| Entregas no prazo | Entregues com `delivered_at <= created_at + sla_days`, divididos por todos os entregues |
| Vencidos em aberto | Pendentes ou em trânsito com prazo estritamente anterior à referência; exclui cancelados |
| Frete médio | Custo total informado dividido por todos os pedidos, incluindo cancelados |
| Lead time médio | Tempo entre criação e entrega em dias, somente dos entregues |
| Evolução mensal | Pedidos e entregues agrupados pelo **mês de criação do pedido** |

Sem entregues, a taxa no prazo e o lead time ficam indisponíveis (`null`, mostrado como `—`). Sem pedidos, o frete médio também fica indisponível. O período dos filtros é inclusivo e usa a data de criação em UTC. O valor de 95% é apenas uma referência visual documentada para as cores, não uma meta contratual.

Transportadoras e regiões são recalculadas sobre a mesma seleção de pedidos. A exportação CSV respeita os filtros. O dashboard usa os mesmos campos de SLA calculados na Silver; testes reconciliam suas agregações com as tabelas Gold.

## Verificação

```bash
pip install -r requirements-dev.txt
python -m unittest discover -s tests -v
node --check assets/dashboard.js
node --check assets/pipeline.js
node --check assets/hosting.js
node --test tests/*.test.cjs
```

Os testes cobrem limites de prazo, cancelamentos, fusos, datas inconsistentes, duplicatas, linhas inválidas, ausência de entregues, fontes ausentes, execução CSV, reprodutibilidade, relatórios vazios, filtros e reconciliação Python/JavaScript. O GitHub Actions executa essas verificações em pushes e pull requests.

## Publicação

Produção: https://logistics-data-intelligence.onrender.com/
Homologação: https://logistics-pipeline-preview.onrender.com/

O dashboard e a API Python são publicados juntos no Render. O botão executa a base sintética no servidor e atualiza os indicadores no mesmo endereço. O endereço original do GitHub Pages encaminha para essa versão, preservando os links existentes no portfólio.

A branch `production` é a fonte do serviço de produção. A branch `feat/real-pipeline-preview` mantém a homologação separada. A branch `main` recebe as versões aprovadas. Todos os serviços usam o plano gratuito; execuções e histórico são temporários, e a demonstração versionada é restaurada quando o processo reinicia.

## Limites e evolução

O pipeline processa um lote CSV por execução; não oferece ingestão incremental, conexão a ERP/API, orquestrador externo ou histórico persistente de execuções. `orders_latest.parquet` e o relatório representam o último lote. Integração com banco, agendamento e fontes reais são extensões futuras, não recursos implementados.

**Autor:** Giliardi Freitas — Logística, Dados e Automação.


## Execução do servidor Python

O servidor é o mesmo na homologação e na produção. Para iniciar localmente:

```bash
pip install -r requirements-api.txt
python pipeline_server.py
```

Abra `http://localhost:8000/#pipeline`. O botão inicia o Python em segundo plano. Cada etapa emite estados e duração reais; ao concluir, o navegador lê o novo relatório. A fonte é exclusivamente a base sintética fixa: os indicadores são reproduzíveis e o identificador/horário mudam a cada execução.

Os arquivos versionados não são alterados. Cada job grava os Parquet e o JSON em diretório temporário próprio. Em caso de falha, o último relatório válido permanece disponível. Há uma execução por vez, intervalo mínimo de 10 segundos e limite global de 60 execuções por hora. Solicitações simultâneas recebem a execução ativa para acompanhamento.

O servidor usa um único processo. O histórico em memória é limitado a 10 execuções e os resultados são temporários: reiniciar ou reativar o serviço restaura a demonstração versionada. Esta é uma demonstração pública de dados sintéticos, sem autenticação de usuários nem fila durável. Não disponibiliza upload, fontes arbitrárias ou execução de comandos.

Render: Python 3.12, build `pip install -r requirements-api.txt`, start `python pipeline_server.py`, health check `/healthz`, compute plan `free`. O programa usa `PORT` fornecida pela plataforma. `RENDER_EXTERNAL_URL` define a origem pública para validar solicitações do navegador. Os limites de threads são definidos nas variáveis do serviço para o plano gratuito.

Endpoints: `GET /healthz`, `GET /api/pipeline`, `POST /api/pipeline/runs`, `GET /api/pipeline/runs/{id}`, `GET /data/gold/report.json`. O POST exige `X-Pipeline-Request: dashboard` e origem compatível. Relatórios e estados usam `Cache-Control: no-store`.

Para testar a API, instale `requirements-dev.txt` e execute os testes Python existentes. Defina `APP_ENV=production` no serviço de produção; a homologação mantém o valor padrão `preview`. O deploy utiliza uma instância e um processo Python.
