// Old shared season links should open the matching game centre.
function routeSeason(){
 const season=new URLSearchParams(location.hash.slice(1)).get('season')
 if (!season) return false
 const page=Array.from(document.querySelectorAll('.season-tabs a')).find(a=>a.dataset.season===season)
 if (!page) return false
 location.replace(page.href)
 return true
}
document.addEventListener('change',event=>{
 const select=event.target
 if (!select.matches('.season-select')) return
 const url=select.value
 // Keep the original label intact when returning via the browser Back button.
 select.value=select.querySelector('[selected]').value
 location.assign(url)
})
function show(){
 if(routeSeason()) return
 const el=document.getElementById(location.hash.slice(1))?.closest('section') || document.querySelector('#home')
 document.querySelectorAll('section').forEach(e=>e.classList.toggle('on',e===el))
 document.querySelectorAll('nav a').forEach(a=>a.classList.toggle('active',a.dataset.tab===el.dataset.tab))
 const panel=el.querySelector('.flow')
 if(panel && !panel.children.length)renderPlays(panel)
 el.querySelector('.stat-scroll')?.scrollTo(0,0)
 scrollTo(0,0)
}
window.addEventListener('hashchange',show)
// Size columns to show whole stats at every width, including with a scrollbar.
for(const area of document.querySelectorAll('.stat-scroll')){
 const [prev,next]=area.querySelectorAll('button')
 const count=area.querySelector('thead tr').cells.length-1
 area.style.setProperty('--count',count)
 function controls(){
  const limit=area.scrollWidth-area.clientWidth
  prev.hidden=next.hidden=limit<=1
  prev.disabled=area.scrollLeft<=1
  next.disabled=area.scrollLeft>=limit-1
 }
 function size(){
  const width=area.clientWidth
  if(!width)return
  const visible=Math.min(count,Math.max(3,Math.floor((width-190)/53)))
  // Whole pixels keep the final snap point within the browser's scroll range.
  const stat=Math.max(52,Math.round((width-Math.min(width*.53,218))/visible))
  area.style.setProperty('--name',(width-stat*visible)+'px')
  area.style.setProperty('--stat',stat+'px')
  controls()
 }
 new ResizeObserver(size).observe(area)
 // Reopening a ranking brings its highlighted column back into view.
 area.closest('section').querySelector('.rank-tabs').addEventListener('click',event=>{
  if(event.target.matches('a.sel'))area.scrollTo(0,0)
 })
 area.addEventListener('scroll',controls,{passive:true})
 area.addEventListener('click',event=>{
  const arrow=event.target.closest('button[data-step]')
  if(arrow){
   const page=area.clientWidth-area.querySelector('th').offsetWidth
   area.scrollBy({left:page*Number(arrow.dataset.step),behavior:matchMedia('(prefers-reduced-motion: reduce)').matches?'instant':'smooth'})
   controls()
  }else if(event.target.closest('td')){
   event.target.closest('tr').querySelector('a').click()
  }
 })
}

// Open the existing run in the interactive timeline, even after filtering by player.
document.querySelector('[data-show-run]')?.addEventListener('click',event=>{
 if(event.ctrlKey||event.metaKey||event.shiftKey||event.altKey)return
 const target=event.currentTarget.hash
 window.addEventListener('hashchange',()=>{
  if(location.hash===target)document.querySelector(target+' .runs [data-run="0"]')?.click()
 },{once:true})
})
let current=0
const slides=document.querySelectorAll('.story'),previous=document.getElementById('prev'),forward=document.getElementById('next')
function move(delta){
 current=(current+delta+slides.length)%slides.length
 slides.forEach((s,i)=>s.hidden=i!==current)
 document.querySelectorAll('.progress i').forEach((el,i)=>el.classList.toggle('lit',i<=current))
 previous.disabled=current===0
 forward.textContent=current===slides.length-1?'Replay':'Next'
}
previous.onclick=()=>move(-1)
forward.onclick=()=>move(1)
document.addEventListener('keydown',e=>{
 if(location.hash!=='#wrapped')return
 if(e.key==='ArrowRight')move(1)
 if(e.key==='ArrowLeft'&&current>0)move(-1)
})
