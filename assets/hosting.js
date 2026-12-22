'use strict';
// Preserva o endereço já compartilhado, encaminhando a versão estática para o servidor Python.
(() => {
  const legacyHost = 'giliardif.github.io';
  const legacyPath = '/etl-logistics-pipeline';
  if (location.hostname === legacyHost && (location.pathname === legacyPath || location.pathname.startsWith(legacyPath + '/'))) {
    location.replace('https://logistics-data-intelligence.onrender.com/' + location.search + location.hash);
  }
})();
