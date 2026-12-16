const { operation, service } = require('nexus-rpc');

exports.greetings = service('greetings', {
  greet: operation(), greetAsync: operation(), wait: operation(), fail: operation(),
  failSync: operation(), cancelSync: operation(),
});
