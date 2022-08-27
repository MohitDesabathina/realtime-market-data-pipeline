'use strict';
const h=React.createElement;
const {useState,useEffect,useRef}=React;
const price=n=>n==null?'—':(Number(n)/100).toFixed(2);
const pct=n=>n==null?'—':Number(n).toFixed(2)+'%';
const direction=b=>b.closing>b.opening?'up':b.closing<b.opening?'down':'flat';
const sign=b=>({up:'▲',down:'▼',flat:'='})[direction(b)];
const row=b=>[b.minute,price(b.opening),price(b.high),price(b.low),price(b.closing),b.volume,b.trades];
const headings=['Minute','Open','High','Low','Close','Volume','Ticks'];

async function call(path,body) {
  const options=body===undefined?{}:{
    method:'POST',headers:{'Content-Type':'application/json','X-Lab':'local'},body:JSON.stringify(body)
  };
  const r=await fetch('/api/'+path,{...options,signal:AbortSignal.timeout(20000),cache:'no-store'});
  if (!r.ok) throw new Error({
    400:'Check the sequence count and seed.',
    409:'Wait until the pipeline drains before replaying.',
    429:'The backlog is full. Send a smaller burst after it drains.'
  }[r.status]||'Local service unavailable.');
  return r.json();
}
function Theme() {
  const [dark,set]=useState(()=>{
    if (location.hash) return location.hash==='#dark';
    try {return localStorage.dark==='true'} catch {return false}
  });
  useEffect(()=>{
    document.body.classList.toggle('dark',dark);
    try {localStorage.dark=String(dark)} catch {}
  },[dark]);
  return h('button',{onClick:()=>set(!dark)},dark?'Light mode':'Dark mode');
}
function Stats({feed}) {
  const {summary:s,quality:q}=feed;
  const cells=[
    ['Unique ticks',s.ticks,'ticks'],['Pending',feed.pending,'pending'],['Duplicates',s.duplicates],
    ['Late ticks',s.late],['Gaps',s.gaps,'gaps'],['Coverage',pct(q.coveragePct)]
  ];
  return h('dl',{className:'stats'},...cells.map(([k,v,id])=>
    h('div',{key:k},h('dt',null,k),h('dd',{id},v))));
}
function Controls({send,disabled,feed,message}) {
  return h('section',null,
    h('h2',null,'Generate ticks'),
    h('form',{onSubmit:e=>{
      e.preventDefault();
      const f=new FormData(e.currentTarget);
      send('burst',{count:Number(f.get('count')),seed:Number(f.get('seed'))});
    }},
      h('div',{className:'form'},
        h('label',null,'Sequences (1–2,000)',h('input',{name:'count',id:'count',type:'number',min:1,max:2000,required:true,defaultValue:50})),
        h('label',null,'Random seed',h('input',{name:'seed',id:'seed',type:'number',min:Number.MIN_SAFE_INTEGER,max:Number.MAX_SAFE_INTEGER,required:true,defaultValue:22}))),
      h('div',{className:'actions'},
        h('button',{id:'submit',className:'primary',disabled},'Send burst'),
        h('button',{id:'replay',type:'button',disabled:disabled||!!feed?.pending||!feed?.quality.horizon,onClick:()=>send('replay',{})},'Replay all trades'))),
    h('output',{role:'status'},message),
    h('p',{className:'hint'},'Replay rebuilds the projections from stored trades. It cannot restore omitted sequences.'));
}
function Diagnostics({feed,disabled,check,audit}) {
  const {summary:s,quality:q,ranges,pending}=feed;
  return h('section',null,
    h('div',{className:'row'},h('h2',null,'Feed integrity'),h('span',{className:'badge '+(pending||s.gaps?'':'online')},pending?'In flight':s.gaps?'Gaps detected':'Drained')),
    h('div',{className:'row divider'},h('b',null,'Pending delivery'),h('small',null,pending+' / '+q.capacity)),
    h('progress',{max:q.capacity,value:Math.min(pending,q.capacity),'aria-label':'Pending deliveries against admission capacity'}),
    h('p',null,pending?'Projection is provisional. Wait for delivery before reconciling.':'Queue drained · '+q.receipts+' receipts logged'),
    h('div',{className:'row divider'},h('b',null,'Missing sequences'),h('small',null,'Through '+q.horizon)),
    ranges.length?h('div',{className:'chips'},...ranges.map(r=>h('span',{key:r.first},r.first===r.last?'#'+r.first:'#'+r.first+'–'+r.last))):h('p',{className:'hint'},'No gaps in the observed range.'),
    h('p',{className:'hint'},'First 20 ranges shown. The simulator skips every 17th sequence. Coverage counts unique ticks through the current horizon.'),
    h('details',null,h('summary',null,'Late arrivals · '+pct(q.latePct)),
      h('p',{className:'hint'},'Maximum delay behind the prior event-time watermark: '+(Number(q.maxDelayMs||0)/1000).toFixed(1)+' s. Late trades update their original minute. Highest sequence received: '+q.receivedThrough+'.')),
    h('button',{id:'reconcile',disabled:disabled||!!pending||!q.horizon,onClick:check},'Reconcile with source'),
    h('div',{id:'audit',role:'status'},audit?h(React.Fragment,null,
      h('b',{className:audit.status},audit.status),audit.status==='PENDING'?'Delivery in progress.':audit.ticks+' ticks · '+audit.bars+' bars · '+audit.volume+' volume',
      audit.mismatches?.length?h('ul',null,...audit.mismatches.map((m,i)=>h('li',{key:i},m))):null):null),
    h('p',{className:'hint'},'Compare all stored source events with the current projection, including intentional gaps.'));
}
function exportBars(bars) {
  const csv=[headings,...bars.map(row)].map(r=>r.join(',')).join('\r\n')+'\r\n';
  const a=document.createElement('a');
  a.href=URL.createObjectURL(new Blob([csv],{type:'text/csv;charset=utf-8'}));
  a.download='tickline-bars-'+bars.at(-1).minute+'-'+bars[0].minute+'.csv';
  a.click();
  setTimeout(()=>URL.revokeObjectURL(a.href),30000);
}
function Chart({bars,selected,select}) {
  const points=[...bars].reverse();
  const low=Math.min(...points.map(b=>b.low)), high=Math.max(...points.map(b=>b.high));
  const pad=Math.max(1,Math.ceil((high-low)*.07));
  const top=high+pad,span=top-low+pad,step=716/points.length;
  const x=i=>64+(i+.5)*step, y=n=>15+156*(top-n)/span;
  const maxVolume=Math.max(...points.map(b=>b.volume));
  const barWidth=Math.min(35,.55*step);
  return h('div',{className:'chart-wrap'},
    h('svg',{className:'chart',viewBox:'0 0 790 266','aria-label':'One-minute candles and relative volume for displayed bars. Select a candle for details.'},
      ...[0,.25,.5,.75,1].map(t=>h('g',{key:t},
        h('line',{x1:64,x2:780,y1:y(top-span*t),y2:y(top-span*t),stroke:'var(--grid)',strokeDasharray:'3 3'}),
        h('text',{x:55,y:y(top-span*t)+4,textAnchor:'end'},price(top-span*t)))),
      h('text',{x:55,y:212,textAnchor:'end',className:'label'},'VOL'),
      h('line',{x1:64,x2:780,y1:237,y2:237,stroke:'var(--grid)'}),
      ...points.map((b,i)=>{
        const color='var(--'+(direction(b)==='flat'?'muted':direction(b))+')';
        const volume=48*b.volume/maxVolume;
        const active=b.minute===selected.minute;
        const label=headings.map((k,j)=>k+' '+row(b)[j]).join(', ');
        return h('g',{key:b.minute,className:'plot',role:'button',tabIndex:0,'aria-pressed':active,'aria-label':label,
          onClick:()=>select(b.minute),onKeyDown:e=>{
            if (e.key==='Enter'||e.key===' ') {e.preventDefault();select(b.minute)}
          }},
          h('title',null,label),
          h('rect',{className:'focus',x:x(i)-step/2+1,y:5,width:step-2,height:232,rx:5,fill:active?'var(--wash)':'transparent'}),
          h('line',{x1:x(i),x2:x(i),y1:y(b.high),y2:y(b.low),stroke:color,strokeWidth:1.8}),
          h('rect',{x:x(i)-barWidth/2,y:y(Math.max(b.opening,b.closing)),width:barWidth,height:Math.max(2,Math.abs(y(b.opening)-y(b.closing))),rx:1,fill:color}),
          h('rect',{x:x(i)-barWidth/2,y:237-volume,width:barWidth,height:volume,rx:1,fill:color,opacity:.65}),
          i%Math.ceil(points.length/8)===0?h('text',{x:x(i),y:255,textAnchor:'middle'},b.minute):null);
      })));
}

function Bars({feed}) {
  const [period,windowSize]=useState('30'),[side,filter]=useState('all');
  const [min,limit]=useState(''),[minute,select]=useState(null);
  const bars=feed.bars.slice(0,Number(period)).filter(b=>
    (side==='all'||direction(b)===side) && b.volume>=Number(min));
  const selected=bars.find(b=>b.minute===minute)||bars[0];
  const {quality:q,summary:s}=feed;
  return h('article',null,
    h('section',null,
      h('div',{className:'row'},h('h2',null,'Event-time bars'),h('button',{id:'export',disabled:!bars.length,onClick:()=>exportBars(bars)},'Export CSV ↓')),
      h('div',{className:'filters'},
        h('label',null,'Lookback',h('select',{id:'window',value:period,onChange:e=>windowSize(e.target.value)},...[5,15,30].map(n=>h('option',{key:n,value:n},'Last '+n+' bars')))),
        h('label',null,'Direction',h('select',{id:'direction',value:side,onChange:e=>filter(e.target.value)},
          ...Object.entries({all:'All bars',up:'▲ Rising',down:'▼ Falling',flat:'= Flat'}).map(([v,k])=>h('option',{key:v,value:v},k)))),
        h('label',null,'Min. volume',h('input',{id:'minimum',type:'number',min:0,value:min,placeholder:'0',onChange:e=>limit(e.target.value===''?'':String(Math.max(0,Math.floor(Number(e.target.value)))))})),
        h('button',{id:'clear',onClick:()=>{limit('');filter('all');windowSize('30');select(null)}},'Reset')),
      h('div',{className:'chart-info'},h('span',null,'Full feed · Volume ',h('b',null,s.volume),' · VWAP ',h('b',{title:'Quantity-weighted price across unique ticks'},price(q.vwapCents))),
        h('span',null,h('b',null,bars.length),' bars shown')),
      !selected?h('div',{className:'empty'},h('b',null,feed.bars.length?'No matching bars':'Waiting for trades'),
        h('p',null,feed.bars.length?'Reset filters or lower the minimum volume.':'Send a burst to populate the chart.')):
        h(React.Fragment,null,h(Chart,{bars,selected,select}),
          h('div',{className:'detail','aria-live':'polite'},
            h('b',{className:direction(selected)},sign(selected)+' Minute '+selected.minute),
            ...row(selected).slice(1).map((v,i)=>h('span',{key:i},headings[i+1]+' '+v))),
          h('p',{className:'hint'},'Select a candle to inspect it. Bars are equally spaced by observation. Horizontal labels are minutes from the synthetic origin.'))),
    selected?h('section',null,h('div',{className:'row'},h('h2',null,'Bar ledger'),h('small',null,'Newest first · Prices in dollars')),
      h('div',{className:'scroll'},h('table',{'aria-label':'Filtered OHLCV by event minute'},
        h('thead',null,h('tr',null,...headings.map(k=>h('th',{key:k,scope:'col'},k)))),
        h('tbody',null,...bars.map(b=>h('tr',{key:b.minute,className:b.minute===selected.minute?'highlight':''},
          h('td',null,h('button',{'aria-label':'Inspect minute '+b.minute,'aria-pressed':b.minute===selected.minute,onClick:()=>select(b.minute)},b.minute)),
          ...row(b).slice(1).map((v,i)=>h('td',{key:i,className:i===3?direction(b):''},i===3?sign(b)+' '+v:v)))))))):null);
}
function App() {
  const [data,set]=useState(null),[msg,notify]=useState(''),[error,warn]=useState('');
  const [busy,wait]=useState(false),[paused,pause]=useState(false),[audit,record]=useState(null);
  const serial=useRef(0);
  async function refresh() {
    const id=++serial.current;
    try {
      const next=await call('state');
      if (id!==serial.current) return;
      set(next);warn('');
      record(a=>a && a.horizon===next.feed.quality.horizon && !next.feed.pending?a:null);
    } catch {
      if (id===serial.current) warn('Connection lost. Shown values may be stale. Refresh to reconnect.');
    }
  }
  useEffect(()=>{
    if (paused || busy) return;
    let stopped=false,timer;
    async function poll() {
      await refresh();
      if (!stopped) timer=setTimeout(poll,1200);
    }
    poll();
    return ()=>{stopped=true;clearTimeout(timer);serial.current++};
  },[paused,busy]);
  async function send(path,body) {
    if (busy) return;
    wait(true);record(null);notify(path==='reconcile'?'Checking source…':'Sending…');
    try {
      const result=await call(path,body);
      if (path==='reconcile') {record({...result,horizon:data.feed.quality.horizon});notify('')}
      else notify('Queued '+path);
    } catch(e) {
      notify(e.message+(path!=='reconcile'?' Check the feed before resending.':''));
    } finally {
      if (paused) await refresh();
      wait(false);
    }
  }
  const feed=data?.feed,disabled=busy||!!error||!data?.online;
  return h('main',null,
    h('header',null,
      h('div',{className:'brand'},h('svg',{width:35,height:35,viewBox:'0 0 36 36','aria-hidden':true},
        h('path',{d:'M5 20h6l3-11 6 18 3-11h8',stroke:'currentColor',strokeWidth:2.5,strokeLinejoin:'round',fill:'none'})),'Tickline'),
      h('div',{className:'group'},h('strong',{id:'health',className:data?.online&&!error?'online':'offline'},
        error?'Disconnected':data?.online?'Kafka online':data?'Kafka offline':'Connecting'),h(Theme))),
    h('div',{className:'row hero'},h('div',null,h('h1',null,'Market data replay'),h('p',null,'MOCK · Synthetic trades · One-minute candles')),
      h('span',{className:'signal'},paused?'Snapshot paused':busy?'Working…':'Refresh every 1.2 s')),
    error?h('div',{role:'alert',className:'alert'},error):null,
    feed?h(Stats,{feed}):null,
    h('div',{className:'grid'},h('aside',null,
      h(Controls,{send,disabled,feed,message:msg}),
      feed?h(Diagnostics,{feed,disabled,check:()=>send('reconcile'),audit}):null,
      h('div',{className:'group'},
        h('button',{id:'pause',disabled:busy,onClick:()=>pause(!paused)},paused?'Resume updates':'Pause updates'),
        h('button',{id:'refresh',disabled:busy,onClick:refresh},'Refresh now'))),
      feed?h(Bars,{feed}):h('section',null,h('p',null,error?'No snapshot available.':'Connecting to the local feed…'))));
}
ReactDOM.createRoot(document.getElementById('root')).render(h(App));

