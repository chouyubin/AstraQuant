import assert from 'node:assert/strict';
import test from 'node:test';
class Element {
  constructor(tag) { this.tag=tag; this.children=[]; this.textContent=''; }
  append(...children) { this.children.push(...children); }
  replaceChildren(...children) { this.children=children; }
}
globalThis.document={createElement: tag=>new Element(tag),getElementById:()=>null};
const {buildConfiguredHistoryRequest,renderResult}=await import('../src/aq_next/static/js/configured-history.js');
const args={providerId:'IFIND',symbol:'600000.sh',start:'2026-10-30',end:'2026-10-30',interval:'1m'};
const text=el=>typeof el==='string'?el:[el.textContent,...el.children.map(text)].join(' ');
test('minute UI builds same-day Beijing request and refuses unsupported scope',()=>{
 assert.deepEqual(buildConfiguredHistoryRequest(args),{provider_id:'IFIND',symbol:'600000.SH',start:'2026-10-30T09:30:00+08:00',end:'2026-10-30T15:00:00+08:00',adjust:'raw',interval:'1m'});
 assert.throws(()=>buildConfiguredHistoryRequest({...args,providerId:'TUSHARE'}),/MINUTE_PROVIDER_UNSUPPORTED/);
 assert.throws(()=>buildConfiguredHistoryRequest({...args,end:'2026-10-31'}),/MINUTE_SAME_DAY_REQUIRED/);
});
const response=()=>({provider_id:'IFIND',symbol:'600000.SH',adjust:'raw',interval:'1m',source:{provider_id:'IFIND'},rows:[{timestamp:'2026-10-30T09:31:00+08:00',provider_id:'IFIND',open:10,high:11,low:9,close:10.5,volume:null,amount:null}],cache:{written:0,duplicates:0},cache_status:'NOT_STORED',cache_reason_code:'IFIND_MINUTE_PERSISTENCE_UNAVAILABLE',missing:[{field:'volume',code:'IFIND_MINUTE_VOLUME_UNIT_UNVERIFIED'}],paper_data_eligible:false,execution_authority:false});
test('minute display renders returned prices without claiming storage or fill eligibility',()=>{
 const target=new Element('div'); assert.equal(renderResult(target,response(),buildConfiguredHistoryRequest(args)),true);
 assert.match(text(target),/2026-10-30T09:31:00\+08:00/); assert.match(text(target),/10.5/);
 assert.match(text(target),/未写入/);assert.match(text(target),/IFIND_MINUTE_VOLUME_UNIT_UNVERIFIED/);
});
test('minute display rejects foreign provider and time outside original request',()=>{
 for(const change of [{provider_id:'OTHER'},{timestamp:'2026-10-31T09:31:00+08:00'}]){
  const value=response();Object.assign(value.rows[0],change);const target=new Element('div');
  assert.equal(renderResult(target,value,buildConfiguredHistoryRequest(args)),false);assert.match(text(target),/不匹配/);
 }
});
