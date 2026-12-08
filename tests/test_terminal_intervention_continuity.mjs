import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';

const source = readFileSync(new URL('../src/aq_next/static/js/terminal/wiring.js', import.meta.url), 'utf8')
  .replace(/^import .* from ['"].*['"];\r?\n/gm, '').replace(/^export /gm, '');
function deferred() { let resolve, reject; const promise=new Promise((yes,no)=>{resolve=yes;reject=no;}); return {promise,resolve,reject}; }
const settle=()=>new Promise(resolve=>setImmediate(resolve));
function harness(handlers={}) {
  const notices=[], buttons=[], listeners=[];
  let state={account_setup:{account:{account_id:'A'}},runtime:{ledger:{account_id:'A'}}};
  let clickListener;
  const root={contains:button=>buttons.includes(button),addEventListener:(name,fn)=>{if(name==='click')clickListener=fn;}};
  const call=(name)=>()=>handlers[name]?.();
  const context=vm.createContext({
    archiveActions:{},optimizationActions:{},homeConversationActions:{},setupActions:{configure:call('configure')},
    homeActions:{pause:call('pause'),resume:call('resume'),stop:call('stop'),'emergency-stop':call('emergency-stop')},
    ledgerActions:{'cancel-order':call('cancel-order'),'submit-order':call('submit-order')},
    strategyActions:{},teamActions:{'submit-research':call('submit-research')},submitCloseBatch:call('close-available'),
    bindArchiveSelections(){},notice:(...args)=>notices.push(args),getState:()=>state,subscribe:fn=>listeners.push(fn),
  });
  new vm.Script(source,{filename:'terminal/wiring.js'}).runInContext(context);context.bindActions(root);
  function button(name) { const value={disabled:false,isConnected:true,textContent:name,getAttribute:k=>k==='data-act'?name:null,closest:s=>s==='[data-act]'?value:null};buttons.push(value);return value; }
  function click(value) {clickListener({target:value,preventDefault(){}});}
  function account(id) { state={account_setup:{account:{account_id:id}},runtime:{ledger:{account_id:id}}};for(const fn of listeners)fn(state); }
  return {button,click,account,notices};
}

test('pending research never blocks stop, emergency stop, cancel or close of existing exposure',async()=>{
  const research=deferred(),stop=deferred(),emergency=deferred(),cancel=deferred(),close=deferred(),calls=[];
  const h=harness({'submit-research':()=>{calls.push('research');return research.promise;},stop:()=>{calls.push('stop');return stop.promise;},
    'emergency-stop':()=>{calls.push('emergency');return emergency.promise;},'cancel-order':()=>{calls.push('cancel');return cancel.promise;},
    'close-available':()=>{calls.push('close');return close.promise;},'submit-order':()=>calls.push('submit'),resume:()=>calls.push('resume')});
  const work=h.button('submit-research'),stopButton=h.button('stop'),emergencyButton=h.button('emergency-stop'),
    cancelButton=h.button('cancel-order'),closeButton=h.button('close-available'),submit=h.button('submit-order'),resume=h.button('resume');
  h.click(work);h.click(stopButton);h.click(emergencyButton);h.click(cancelButton);h.click(closeButton);h.click(submit);h.click(resume);
  assert.deepEqual(calls,['research','stop','emergency','cancel','close']);
  stop.resolve();emergency.resolve();cancel.resolve();close.resolve();await settle();h.click(submit);assert.deepEqual(calls,['research','stop','emergency','cancel','close']);
  research.resolve();await settle();h.click(submit);await settle();assert.deepEqual(calls,['research','stop','emergency','cancel','close','submit']);
  assert.deepEqual(h.notices,[]);
});

test('account changes release only the view, retain original lock and ignore stale completion',async()=>{
  const first=deferred(),second=deferred(),calls=[];let n=0;
  const h=harness({'submit-research':()=>{calls.push(++n);return n===1?first.promise:second.promise;}});
  const shared=h.button('submit-research'),another=h.button('submit-research');
  h.click(shared);assert.equal(shared.disabled,true);
  h.account('B');assert.equal(shared.disabled,false);h.click(shared);assert.equal(shared.disabled,true);
  h.account('A');h.click(another);assert.deepEqual(calls,[1,2],'original account command remains locked');
  h.account('B');h.click(shared);assert.deepEqual(calls,[1,2],'new account command remains locked');
  first.reject(new Error('old account error'));await settle();assert.deepEqual(h.notices,[]);
  h.click(shared);assert.deepEqual(calls,[1,2],'old finally cannot release new account lock');
  second.resolve();await settle();h.click(shared);await settle();assert.deepEqual(calls,[1,2,3]);
});

test('a pending risk intervention prevents a new normal action while allowing another urgent action',async()=>{
  const stop=deferred(),emergency=deferred(),calls=[];
  const h=harness({stop:()=>{calls.push('stop');return stop.promise;},'emergency-stop':()=>{calls.push('emergency');return emergency.promise;},
    'submit-order':()=>calls.push('submit'),resume:()=>calls.push('resume')});
  h.click(h.button('stop'));h.click(h.button('submit-order'));h.click(h.button('resume'));h.click(h.button('emergency-stop'));
  assert.deepEqual(calls,['stop','emergency']);stop.resolve();await settle();h.click(h.button('resume'));assert.deepEqual(calls,['stop','emergency']);
  emergency.resolve();await settle();h.click(h.button('resume'));await settle();assert.deepEqual(calls,['stop','emergency','resume']);
});
