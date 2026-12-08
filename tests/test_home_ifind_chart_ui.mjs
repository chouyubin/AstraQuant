import test from 'node:test';
import assert from 'node:assert/strict';
import {webcrypto} from 'node:crypto';
globalThis.window={location:{hash:'#/home'},__AQN_TOKEN:'',addEventListener(){},removeEventListener(){}};
globalThis.crypto??=webcrypto;
globalThis.document={getElementById:()=>null,querySelector:()=>null,querySelectorAll:()=>[],addEventListener(){},removeEventListener(){}};
globalThis.localStorage={getItem:()=>null,setItem(){},removeItem(){}};
const makeState=id=>({stage:'ENGINEERING_VALIDATION',user_paper_uat:'NOT_READY',broker_enabled:false,live_enabled:false,snapshots:[],results:[],resource_gaps:[],recovery_errors:[],readiness:null,validation:null,scheduler:null,
 runtime:{ledger_capability:true,ledger:{account_id:id,account_type:'PAPER_CASH',version:1,cash:'1000.00',available_cash:'1000.00',initial_cash:'1000.00',lots:[],orders:{}}},application:{status:'READY',mode:'PAPER',broker_capability:false,live_capability:false},account_setup:{status:'INITIALIZED',account:{account_id:id,initial_cash:'1000.00'}},account_configuration:{status:'CONFIGURED',configuration:{digest:'cfg',symbols:['600000.SH','000001.SZ']}},strategy_workspace:{messages:[]},data_sources:[{provider_id:'IFIND',source_revision:'dsr_'+ '1'.repeat(32),source_revision_status:'TRACKED'}],research_team:{status:'NO_TEAM_RUN_YET'}});
let state=makeState('chart-A');const calls=[];let respond;
const json=(body,status=200)=>({ok:status<400,status,json:async()=>body});
globalThis.fetch=async(url,init={})=>{
 if(url==='/api/workbench')return json(state);
 if(String(url).startsWith('/api/market-data')){const call={url:new URL(url,'http://local'),signal:init.signal};calls.push(call);return respond(call);}
 throw Error('unexpected endpoint '+url);
};
const home=await import('../src/aq_next/static/js/views/home.js');
const {refresh}=await import('../src/aq_next/static/js/terminal/store.js');
const bar=(time,extra={})=>({time,open:'10',high:'11',low:'9',close:'10.5',volume:null,amount:null,...extra});
function payload(call,overrides={}){
 const symbol=call.url.searchParams.get('symbol'),interval=call.url.searchParams.get('interval');
 const time=interval==='1m'?'2026-10-31T10:00:00+08:00':'2026-10-30';
 return {symbol,interval,instrument_id:`CN.${symbol.slice(-2)}.${symbol.slice(0,6)}`,bars:[bar(time)],quote:{last:'10.5',price_basis:'BAR_CLOSE',previous_close:null,change:null,change_pct:null,as_of:time,volume:null},source:{provider_id:'IFIND'},missing:[{field:'volume',code:'IFIND_VOLUME_UNIT_UNVERIFIED'}],data:{source_revision:call.url.searchParams.get('expected_source_revision'),source_revision_status:'TRACKED',provider_id:'IFIND',provider:'IFIND',source_key:'IFIND',origin:'OBSERVED_PROVIDER_UNVERIFIED',display_only:true,execution_evidence:false,model_input_authorized:false,execution_authority:false,paper_data_eligible:false,volume_status:'UNVERIFIED',amount_status:'UNVERIFIED',rights_status:'UNKNOWN',retrieved_at:'2026-10-31T10:02:00+08:00',fresh_at:'2026-10-31T10:02:00+08:00',source_available_at:null},...overrides};
}
async function selection(provider='IFIND',interval='1d'){await refresh();home.selectHomeSymbol('600000.SH');home.selectHomeMarketProvider(provider);home.selectHomeInterval(interval);}
respond=call=>json(payload(call));await selection();

test('explicit iFinD supports original 1d/1m GET and separates bar close, source time and local retrieval',async()=>{
 const ledger=JSON.stringify(state.runtime.ledger);let html=await home.renderHome(state);
 assert.match(html,/value="IFIND" selected/);assert.equal(calls.at(-1).url.searchParams.get('provider_id'),'IFIND');assert.equal(calls.at(-1).url.searchParams.get('interval'),'1d');
 home.selectHomeInterval('1m');html=await home.renderHome(state);assert.equal(calls.at(-1).url.searchParams.get('interval'),'1m');
 assert.match(html,/提供方 K 线原时间：2026-10-31T10:00:00\+08:00/);assert.match(html,/本机取得时间：2026-10-31T10:02:00\+08:00/);
 assert.match(html,/末根 K 线收盘，不是实时最新价/);assert.match(html,/无可信昨收，不计算涨跌/);assert.match(html,/来源观察记录，尚未独立核验/);
 assert.match(html,/成交量未提供/);assert.doesNotMatch(html,/class="volume-bar/);assert.match(html,/IFIND_VOLUME_UNIT_UNVERIFIED/);
 assert.equal(JSON.stringify(state.runtime.ledger),ledger);assert.match(html,/iFinD 最新价 · 手动读取/);
});

test('iFinD chart identifies original missing price times without presenting them as no trading',async()=>{
 state=makeState('chart-price-gaps');await selection('IFIND','1m');
 respond=call=>{const p=payload(call);p.data.price_completeness='PARTIAL';p.data.price_gap_count=1;
  p.missing=[{provider_id:'IFIND',field:'open',timestamp:'2026-10-31T09:32:00+08:00',code:'IFIND_MINUTE_PRICE_MISSING'}];return json(p);};
 const html=await home.renderHome(state);
 assert.match(html,/data-chart-bars=/);assert.match(html,/1 个时间点缺少价格/);
 assert.match(html,/不代表当时没有交易/);assert.match(html,/开盘价 · 2026-10-31T09:32:00\+08:00/);
 respond=call=>{const p=payload(call);p.data.price_completeness='UNATTESTED';p.data.price_gap_count=0;return json(p);};
 const unattested=await home.renderHome(state);assert.match(unattested,/数据时间覆盖仍未核验/);
});

test('saved iFinD daily chart is an explicit local choice with original acquisition time',async()=>{
 state=makeState('chart-local-history');state.data_sources=[];await selection('IFIND_LOCAL','1d');
 respond=call=>{const p=payload(call);p.source_mode='LOCAL_HISTORY';
  p.source={provider_id:'IFIND',acquired_at_start:'2026-10-29T15:00:00+08:00',acquired_at_end:'2026-10-30T15:00:00+08:00'};
  Object.assign(p.data,{transport:'LOCAL_RECEIPT',origin:'LOCAL_IFIND_HISTORY_UNVERIFIED',fresh_at:null,
   source_revision:null,source_revision_status:'HISTORICAL_UNTRACKED'});return json(p);};
 const html=await home.renderHome(state), request=calls.at(-1).url;
 assert.equal(request.searchParams.get('provider_id'),'IFIND');assert.equal(request.searchParams.get('history_mode'),'LOCAL_HISTORY');
 assert.equal(request.searchParams.has('expected_source_revision'),false);assert.match(html,/data-chart-bars=/);
 assert.match(html,/本地保存的历史观察/);assert.match(html,/原采集时间区间/);assert.match(html,/不代表当前行情/);
 respond=call=>{const p=payload(call);p.source_mode='LOCAL_HISTORY';p.data.transport='NETWORK';return json(p);};
 const wrong=await home.renderHome(state);assert.doesNotMatch(wrong,/data-chart-bars=/);assert.match(wrong,/来源或只读身份无法确认/);
});

test('missing saved iFinD history gives an actionable offline explanation without fallback',async()=>{
 state=makeState('chart-local-missing');state.data_sources=[];await selection('IFIND_LOCAL','1d');
 respond=()=>json({error:'BACKTEST_HISTORY_CACHE_MISSING'},503);
 const before=calls.length,html=await home.renderHome(state);
 assert.equal(calls.length,before+1);assert.equal(calls.at(-1).url.searchParams.get('history_mode'),'LOCAL_HISTORY');
 assert.match(html,/尚无已保存的 iFinD 日线记录/);assert.match(html,/此处未联网/);assert.doesNotMatch(html,/data-chart-bars=/);
});

test('saved iFinD history explains unsupported minute interval without making a request',async()=>{
 state=makeState('chart-local-minute');state.data_sources=[];await selection('IFIND_LOCAL','1m');
 const before=calls.length,html=await home.renderHome(state);
 assert.equal(calls.length,before);assert.match(html,/已保存 iFinD 历史图表只支持日 K/);
 assert.match(html,/不会联网、自动聚合或切换来源/);
});

test('remote iFinD choice never presents a local-history response as the requested source',async()=>{
 state=makeState('chart-remote-not-local');await selection('IFIND','1d');
 respond=call=>{const p=payload(call);p.source_mode='LOCAL_HISTORY';p.data.transport='LOCAL_RECEIPT';return json(p);};
 const html=await home.renderHome(state);
 assert.doesNotMatch(html,/data-chart-bars=/);assert.match(html,/返回却标为本地历史/);assert.match(html,/未自动切换来源/);
});
test('unsupported iFinD periods refuse without source fallback, aggregation or HTTP call',async()=>{
 const before=calls.length;for(const interval of ['5m','1w','1mo']){home.selectHomeInterval(interval);const html=await home.renderHome(state);assert.match(html,/iFinD 图表只支持日 K 和一分钟/);assert.match(html,/value="IFIND" selected/);assert.match(html,new RegExp(`data-market-interval="${interval}" aria-pressed="true" disabled`));}
 assert.equal(calls.length,before);home.selectHomeMarketProvider('EFINANCE');home.selectHomeInterval('1m');const html=await home.renderHome(state);assert.match(html,/一分钟目前仅接入 iFinD/);assert.equal(calls.length,before);
});
test('null/blank volume never draws a zero bar and genuine zero is not inflated to one pixel',async()=>{
 await selection('', '1d');respond=call=>{const p=payload(call);p.data.provider_id='EFINANCE';p.data.provider='EFINANCE';p.bars=[bar('2026-10-28',{volume:null}),bar('2026-10-29',{volume:0}),bar('2026-10-30',{volume:''}),bar('2026-10-31',{volume:100})];return json(p);};
 const html=await home.renderHome(state);assert.match(html,/成交量未提供或无效：2 \/ 4 根/);assert.equal((html.match(/class="volume-bar/g)||[]).length,1);
});
test('invalid OHLC or original time gives an explicit gap instead of a zero-price chart',async()=>{
 await selection();for(const change of [{open:null},{time:''},{time:'2026-02-30'},{time:'2026-10-30nonsense'}]){
  respond=call=>{const p=payload(call);Object.assign(p.bars[0],change);p.quote.last=p.bars[0].close;p.quote.as_of=p.bars[0].time;return json(p);};
  const html=await home.renderHome(state);assert.match(html,/K 线存在价格或时间缺口/);assert.doesNotMatch(html,/data-chart-bars=/);
 }
});
test('wrong symbol, interval, source or bar-close identity never displays another response',async()=>{
 await selection();for(const field of ['symbol','interval','source','close']){
  respond=call=>{const p=payload(call);if(field==='symbol')p.symbol='000001.SZ';if(field==='interval')p.interval='1m';if(field==='source')p.data.provider='EFINANCE';if(field==='close')p.quote.last='999';return json(p);};
  const html=await home.renderHome(state);assert.match(html,/与请求不一致/);assert.doesNotMatch(html,/data-chart-bars=/);
 }
});
test('symbol and interval switches abort/dismiss late chart responses',async()=>{
 await selection();const pending=[];respond=call=>new Promise(resolve=>pending.push({call,resolve}));
 const first=home.renderHome(state);home.selectHomeSymbol('000001.SZ');const second=home.renderHome(state);
 assert.equal(pending[0].call.signal.aborted,true);pending[1].resolve(json(payload(pending[1].call)));const newer=await second;assert.match(newer,/000001.SZ/);
 pending[0].resolve(json(payload(pending[0].call)));assert.equal(await first,'');
 const oldPeriod=home.renderHome(state);home.selectHomeInterval('1m');const newPeriod=home.renderHome(state);
 pending[3].resolve(json(payload(pending[3].call)));const minute=await newPeriod;assert.match(minute,/data-market-interval="1m" aria-pressed="true"/);
 pending[2].resolve(json(payload(pending[2].call)));assert.equal(await oldPeriod,'');
});
test('A-B-A account epochs prevent old chart replies and last-good fallback crossing accounts',async()=>{
 await selection();const pending=[];respond=call=>new Promise(resolve=>pending.push({call,resolve}));const old=home.renderHome(state);
 state=makeState('chart-B');await refresh();state=makeState('chart-A');await refresh();home.selectHomeMarketProvider('IFIND');home.selectHomeInterval('1d');const current=home.renderHome(state);
 assert.equal(pending[0].call.signal.aborted,true);pending[1].resolve(json(payload(pending[1].call)));await current;
 pending[0].resolve(json(payload(pending[0].call)));assert.equal(await old,'');
 state=makeState('chart-C');await refresh();home.selectHomeMarketProvider('IFIND');respond=()=>json({error_code:'IFIND_HISTORY_NOT_AVAILABLE'},503);
 const html=await home.renderHome(state);assert.doesNotMatch(html,/data-chart-bars=/);assert.doesNotMatch(html,/暂显上次成功数据/);
});


test('same-context overlapping refresh shares one pending request and completed refresh reads anew',async()=>{
 state=makeState('chart-dedupe');await selection();const pending=[];
 respond=call=>new Promise(resolve=>pending.push({call,resolve}));
 const first=home.renderHome(state),second=home.renderHome(state),third=home.renderHome(state);
 assert.equal(pending.length,1);assert.equal(pending[0].call.signal.aborted,false);
 pending[0].resolve(json(payload(pending[0].call)));
 for(const html of await Promise.all([first,second,third]))assert.match(html,/data-chart-bars=/);
 const fresh=home.renderHome(state);assert.equal(pending.length,2);
 pending[1].resolve(json(payload(pending[1].call)));await fresh;
 const old=home.renderHome(state);
 state.account_configuration.configuration.digest='new-configuration';await refresh();
 const current=home.renderHome(state);assert.equal(pending.length,4);assert.equal(pending[2].call.signal.aborted,true);
 pending[3].resolve(json(payload(pending[3].call)));await current;
 pending[2].resolve(json(payload(pending[2].call)));assert.equal(await old,'');
 state.account_configuration.configuration.digest='third-configuration';await refresh();
 respond=()=>json({error_code:'IFIND_HISTORY_NOT_AVAILABLE'},503);
 assert.doesNotMatch(await home.renderHome(state),/data-chart-bars=/);
});
