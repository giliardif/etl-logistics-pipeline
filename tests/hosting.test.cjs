const {test}=require('node:test');
const assert=require('node:assert/strict');
const vm=require('node:vm');
const fs=require('node:fs');
const source=fs.readFileSync('assets/hosting.js','utf8');
function execute(hostname,pathname,search='',hash='') {
  let target=null;
  vm.runInNewContext(source,{location:{hostname,pathname,search,hash,replace:url=>target=url}});
  return target;
}
test('Link antigo encaminha para o servidor e preserva aba e consulta',()=>{
  assert.equal(execute('giliardif.github.io','/etl-logistics-pipeline/','?origem=portfolio','#pipeline'),'https://logistics-data-intelligence.onrender.com/?origem=portfolio#pipeline');
  assert.equal(execute('giliardif.github.io','/etl-logistics-pipeline'),'https://logistics-data-intelligence.onrender.com/');
});
test('Produção, homologação e outros projetos não são redirecionados',()=>{
  assert.equal(execute('logistics-data-intelligence.onrender.com','/'),null);
  assert.equal(execute('logistics-pipeline-preview.onrender.com','/'),null);
  assert.equal(execute('giliardif.github.io','/outro-projeto/'),null);
});
