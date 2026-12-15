// Legacy feeds sometimes omit a number or list two players wearing it.
// The internal suffix only disambiguates the player in filters and box scores.
const shirtNumber = key => String(key).split(':')[0]
const shirtLabel = key => shirtNumber(key) ? '#'+shirtNumber(key)+' ' : ''
const periodLabel = q => q<=4 ? 'Q'+q : 'OT'+(q-4)
function jerseyNumber(number,kog,back=false){
 const text=String(number)
 return kog&&!back&&/^[0-9]$/.test(text)?'_'+text:text
}
let courtSerial=0
const threeDuration=2350
// Time the apex to the wrist snap. Both sheets continue another 94 px
// below the normal crop, so the shorts can rise without exposing a cut edge.
const jumpHeight=90
function jumpOffset(ms){
 if(ms<300)return 29*(1-Math.cos(Math.PI*ms/300))
 if(ms<455){
  const u=(ms-300)/155
  return 58*(1-u*u)
 }
 if(ms<=1005)return jumpHeight*(((ms-730)/275)**2-1)
 if(ms<1090){
  const u=(ms-1005)/85
  return 28*u*(2-u)
 }
 if(ms<1270)return 14*(1+Math.cos(Math.PI*(ms-1090)/180))
 return 0
}
// 63841.jpg is an 8-column, two-plane flipbook. All coordinates are in source pixels.
const foulShot=(()=>{
 const W=340,H=765
 const canvas=(w,h)=>{const a=document.createElement('canvas');a.width=w;a.height=h;return a}
 const ctx=a=>a.getContext('2d',{willReadFrequently:true})
 const source=new Image(),crest=new Image()
 source.src='ui/free-throw.jpg'
 crest.src=document.querySelector('header img').src
 // Markers follow the left shoulder and collar. Quads run TL, TR, BR, BL.
 const fit=[
  {arms:[-3,-26],quad:[120,440,243,445,235,506,118,507]},
  {arms:[-1,-24],quad:[120,443,242,447,234,508,118,510]},
  {arms:[19,-13],quad:[121,432,237,437,231,501,116,501]},
  {arms:[18,-15],quad:[123,422,238,427,234,489,121,491]},
  {arms:[16,-16],quad:[124,417,239,421,235,484,120,485]},
  {arms:[16,-16],quad:[124,417,239,421,235,484,120,485]},
  {arms:[17,-14],quad:[123,422,238,427,234,489,121,491]},
  {arms:[-4,-28],quad:[122,430,240,435,234,499,119,500]}
 ]
 const matte=(n,plane)=>{
  const c=canvas(W,H),g=ctx(c)
  g.drawImage(source,n*W,plane*H,W,H,0,0,W,H)
  keyGreen(g)
  return c
 }
 function keyGreen(g){
  const data=g.getImageData(0,0,W,g.canvas.height),px=data.data
  for(let i=0;i<px.length;i+=4){
   const r=px[i],green=px[i+1],b=px[i+2]
   const spill=green-Math.max(r,b)
   if(spill>108){px[i+3]=0;continue}
   if(spill>0){
    // JPEG subsampling smears the green key across the dark silhouette.
    const a=1-Math.min(1,Math.max(0,(spill-8)/100))
    const y=.299*r+.587*green+.114*b
    const l=Math.max(0,(y-148*(1-a))/Math.max(.06,a))
    px[i]=px[i+1]=px[i+2]=l
    px[i+3]=255*a
   }
  }
  g.putImageData(data,0,0)
 }
 const kits=new Map(),layers=[]
 // Finish loading the embedded digits before caching the first player's frames.
 const jerseyFont=document.fonts.load('100px KOGCompactV2','0123456789_').then(faces=>faces.length>0,()=>false)
 let hasDigits=false
 const ready=Promise.all([source.decode(),crest.decode(),jerseyFont]).then(([, ,loaded])=>{hasDigits=loaded}).then(()=>{
  for(let n=0;n<8;n++)layers.push([matte(n,0),attach(matte(n,1),n)])
 })
 // Coordinates follow the armhole, side seam and waistband in each sprite cell.
 // The shirt and shorts are separate so the red waistband stays visible.
 const sidePanels=[
  'M62 464Q76 493 101 461C102 493 111 538 106 561S89 594 102 618L68 610Q58 592 67 574C79 543 65 502 62 464ZM66 628L104 640Q89 670 97 765H57Q49 666 66 628Z',
  'M60 463Q74 494 100 460C99 491 108 540 103 560S87 594 98 618L62 609Q52 594 62 569C76 535 60 495 60 463ZM60 628L99 641Q82 672 96 765H54Q39 666 60 628Z',
  'M59 452Q75 484 102 450C103 489 113 536 108 557S93 590 105 616L66 605Q56 589 65 568C80 527 59 493 59 452ZM63 625L101 637Q87 669 95 765H53Q46 664 63 625Z',
  'M62 441Q80 473 105 440C109 486 117 522 112 547S97 576 110 608L72 599Q61 586 69 565C85 518 64 493 62 441ZM71 619L109 630Q98 658 92 765H50Q56 656 71 619Z',
  'M64 438Q81 469 108 435C109 481 122 519 115 550S103 578 116 605L78 593Q64 577 74 555C87 525 66 483 64 438ZM74 616L113 628Q104 656 95 765H53Q61 653 74 616Z',
  'M64 438Q81 471 108 435C110 481 123 519 116 550S105 578 117 606L79 594Q65 577 75 555C88 525 66 483 64 438ZM75 617L115 629Q105 656 97 765H54Q63 653 75 617Z',
  'M62 443Q80 475 105 441C109 488 122 524 115 550S104 579 114 610L79 600Q65 585 75 558C86 522 64 491 62 443ZM75 622L115 634Q105 662 97 765H54Q63 657 75 622Z',
  'M60 451Q76 482 102 452C108 498 119 536 112 563S103 586 115 617L76 606Q65 590 72 568C84 536 61 491 60 451ZM74 629L113 640Q103 668 95 765H54Q60 665 74 629Z'
 ].map(d=>new Path2D(d))
 function shadeFabric(px,i,brightness,kit,strength=1){
  for(let k=0;k<3;k++){
   const tone=kit.rgb[k]
   const value=brightness<1?tone*brightness:tone+(255-tone)*Math.min(.4,(brightness-1)*.55)
   px[i+k]+=(value-px[i+k])*strength
  }
 }
 function guestKit(body,n,kit){
  const c=canvas(W,H),g=ctx(c)
  g.drawImage(body,0,0)
  const data=g.getImageData(0,0,W,H),px=data.data
  const neck=fit[n].quad[1]-15
  for(let y=neck-78;y<H;y++)for(let x=0;x<W;x++){
   if(y<neck&&Math.abs(x-183)<(neck-y)*.78+16)continue
   const i=(y*W+x)*4
   if(!px[i+3])continue
   const light=px[i+1],t=Math.min(1,(light-19)/37,(122-light)/26)
   if(t<=0)continue
   shadeFabric(px,i,light/74,kit,t)
  }
  g.putImageData(data,0,0)
  // Hide any remaining stripe edges along the silhouette, keeping the outer ink.
  const panel=sidePanels[n]
  g.globalCompositeOperation='source-atop'
  g.save()
  g.beginPath()
  const waist=[610,609,605,599,593,594,600,606][n]
  g.rect(30,455,53,waist-456)
  g.rect(30,waist+26,53,H-waist-26)
  g.clip()
  g.strokeStyle='#211c28'
  g.lineWidth=12
  g.stroke(panel)
  g.restore()
  // The sleeve, waistband and hands are separate from this fabric.
  const fabric=g.createLinearGradient(51,0,110,0)
  fabric.addColorStop(0,'#c7cdda')
  fabric.addColorStop(.7,'#f8faff')
  fabric.addColorStop(1,'#ffffff')
  g.globalCompositeOperation='source-over'
  g.fillStyle=kit.darkTrim?kit.trim:fabric
  g.fill(panel)
  g.lineJoin='round'
  g.lineWidth=1.65
  g.strokeStyle='#251c2b'
  g.stroke(panel)
  g.save()
  g.clip(panel)
  g.translate(0,waist)
  g.fillStyle='#74819a40'
  g.fill(new Path2D('M50 -47L93 -27L61 -37ZM72 -4L122 -33L94 -10L116 11L87 2Z'))
  g.restore()
  return c
 }
 // Bevelled, athletic numerals keep the counter shapes open at card size.
 const digits=[
 'M9 0H43L52 9V65L43 74H9L0 65V9ZM16 15V59H36V15Z',
 'M4 13L20 0H35V60H47V74H4V60H18V17L4 25Z',
 'M0 0H43L52 9V35L43 44H16V59H52V74H0V39L9 30H36V15H0Z',
 'M0 0H43L52 9V30L45 37L52 44V65L43 74H0V59H36V44H12V30H36V15H0Z',
 'M3 0H19V36H32V0H48V36H54V51H48V74H32V51H3Z',
 'M0 0H52V15H16V29H43L52 38V65L43 74H0V59H36V44H0Z',
 'M9 0H52V15H16V29H43L52 38V65L43 74H9L0 65V9ZM16 43V59H36V43Z',
 'M0 0H52V15L29 74H11L34 15H0Z',
 'M9 0H43L52 9V30L45 37L52 44V65L43 74H9L0 65V44L7 37L0 30V9ZM16 14V30H36V14ZM16 44V60H36V44Z',
 'M9 0H43L52 9V65L43 74H0V59H36V45H9L0 36V9ZM16 15V31H36V15Z'
 ].map(s=>new Path2D(s))
 function print(number,kog,back,kit){
  const c=canvas(440,240),g=ctx(c)
  g.scale(2,2)
  if(kog&&!back)g.drawImage(crest,2,12,76,92)
  const text=jerseyNumber(number,kog,back)
  if(kog&&hasDigits){
   // Compact V2 ink sits 0.1em to the right of the advance centre,
   // spanning 0.05em to 0.95em above the baseline. Keep leading zeroes.
   const size=Math.min(88,126/(.8*text.length-.16))
   g.font=size+'px KOGCompactV2'
   g.textAlign='center'
   g.lineJoin='round'
   g.lineWidth=4
   g.strokeStyle='#121621'
   g.fillStyle='#fff'
   const x=148-.1*size,y=60+.5*size
   g.strokeText(text,x,y)
   g.fillText(text,x,y)
   if(back)return g.getImageData(154,27,284,188)
   return g.getImageData(0,0,c.width,c.height)
  }
  const dx=(kog?150:110)-(text.length-1)*31-26
  g.transform(1,-.005,-.05,1.24,dx+2,15)
  for(const digit of text){
   const d=digit==='_'?new Path2D('M0 59H52V74H0Z'):digits[Number(digit)]
   if(d){
    g.strokeStyle=kog||!kit.darkTrim?'#121621':'#fff';g.lineWidth=5;g.lineJoin='round';g.stroke(d)
    g.fillStyle=kog?'#fff':kit.trim;g.fill(d,'evenodd')
   }
   g.translate(62,0)
  }
  if(back)return g.getImageData(kog?168:88,14,264,218)
  return g.getImageData(0,0,c.width,c.height)
 }
 // Inverse mapping from the fabric to the transfer. Curve towards the far seam,
 // arc across the chest and sample the local fabric value for the print shading.
 function applyInk(g,art,quad,kog,back=false){
  const [ax,ay,bx,by,cx,cy,dx,dy]=quad
  const x0=Math.min(ax,dx)-2,y0=Math.min(ay,by)-6
  const crop=g.getImageData(x0,y0,Math.max(bx,cx)-x0+3,Math.max(cy,dy)-y0+8),p=crop.data
  for(let j=0;j<crop.height;j++)for(let i=0;i<crop.width;i++){
   const x=x0+i+.5,y=y0+j+.5
   let u=(x-ax)/(bx-ax),v=(y-ay)/(dy-ay)
   for(let pass=0;pass<3;pass++){
    const left=ax+(dx-ax)*v,right=bx+(cx-bx)*v
    u=(x-left)/(right-left)
    const top=ay+(by-ay)*u,base=dy+(cy-dy)*u
    v=(y-top-3.1*Math.sin(u*Math.PI))/(base-top)
   }
   if(u<0||u>=1||v<0||v>=1)continue
   const k=4*(i+j*crop.width)
   const light=kog?p[k+1]:76
   u-=(back?-.12:.115)*u*(1-u)
   const sx=Math.floor(u*art.width),sy=Math.floor(v*art.height)
   const shade=(.96-.19*Math.pow(u,4)-.095*v+.046*Math.sin(Math.PI*u*3))*Math.max(.52,Math.min(1.025,light/73))
   if(sx<1||sy<1||sx>=art.width-2||sy>=art.height-2)continue
   let alpha=0,value=0
   for(let row=sy-1;row<=sy+2;row++)for(let col=sx-1;col<=sx+2;col++){
    const idx=4*(row*art.width+col),a=art.data[idx+3]/4080
    alpha+=a;value+=a*art.data[idx]
   }
   for(let c=0;c<3;c++)p[k+c]=p[k+c]*(1-alpha)+value*shade*(.97+c*.015)
  }
  g.putImageData(crop,x0,y0)
 }
 // Widen each upper arm around its own shoulder. Fade the correction out
 // toward the hands to keep the ball round and the grip unchanged.
 function attach(arms,n){
  const c=canvas(400,H),g=ctx(c)
  const [dx,dy]=fit[n].arms
  const raised=n>=2&&n<=6
  const ease=f=>{const t=Math.min(1,Math.max(0,f));return t*t*(3-2*t)}
  const split=164
  if(!raised){
   const lift=n===7?-47:-32
   for(let y=390;y<H;y++){
    const a=1-ease((y-450)/140)
    const w=1+.17*a
    const l=116,r=n===1?288:225
    const b=n===7?1.65-.82*ease((y-505)/185):n===1?0:1-ease((y-460)/115)
    g.drawImage(arms,0,y,l,1,25+dx+l*(1-w),y+lift,l*w,1)
    g.drawImage(arms,l,y,r-l,1,25+dx+l,y+lift,r-l,1)
    g.drawImage(arms,r,y-(n===0?8*b:0),W-r,1,25+dx+r-(n===0?6*b*(1-ease((y-413)/62)):0),y+lift,(W-r)*(1+.24*b),1)
   }
  }else{
   const cut=245
   g.drawImage(arms,0,0,W,cut,25+dx,dy,W,cut)
   for(let y=cut;y<483;y++){
    const a=ease((y-cut)/132)
    const w=1+.20*a
    const left=25+dx+((n===2?82:79)-dx-80*w)*a
    const right=25+dx+split+((n===2?11:13)-dx+(split-210)*.18)*a
    const sy=y+(n===2?19-12*ease((y-374)/100):n===3?8:14)*a
    g.drawImage(arms,0,sy,split,1,left,y+dy,split*w,1)
    g.drawImage(arms,split,y+17*a,W-split,1,right,y+dy,(W-split)*(1+.18*a),1)
   }
  }
  return c
 }
 // Coordinates are local to each 340px column and use the original sheet's y-axis.
 // Quads follow the nape, the nearer armhole and the changing angle of the waist.
 const backs=[
  [
   [52,850,164,855,159,975,40,965],
   [45,852,151,850,154,970,38,966],
   [57,844,163,840,180,957,67,961],
   [66,836,180,829,200,945,78,955],
   [75,836,190,828,211,943,88,952],
   [85,840,202,826,222,943,96,956],
   [103,837,213,826,230,948,109,958],
   [96,839,209,826,228,948,105,956]
  ],[
   [68,866,79,873,78,958,44,948],
   [65,853,95,865,105,968,49,953],
   [70,841,111,853,131,958,66,942],
   [66,831,114,843,139,949,70,930],
   [58,829,100,841,132,951,59,937],
   [57,830,109,842,135,955,59,937],
   [62,832,122,840,153,956,73,937],
   [60,831,121,842,156,955,73,936]
  ]
 ]
 // Mask the fabric before recolouring it. The arm is in front on the profile sheet.
 const uniforms=[
  [
   'M35 902Q52 834 99 812Q129 822 165 813L194 832Q144 875 199 941L206 944L196 1055L260 1218H0V898Z',
   'M32 886Q46 826 95 813Q120 822 151 813L183 830Q144 872 191 930L207 920L200 1055L265 1218H0V884Z',
   'M42 897Q46 798 92 803Q108 821 153 800L185 801Q168 868 210 896L229 900L222 1043L216 1052L254 1218H0V900Z',
   'M46 898Q54 797 93 800Q114 813 156 791H186Q184 874 231 891L256 1218H0V900Z',
   'M52 913Q58 791 98 802Q114 812 164 790L188 788Q218 888 239 890L276 1218H0V925Z',
   'M62 824L97 805Q132 813 166 792L183 790Q204 797 237 885L265 1218H41L70 1068L77 1027Q72 980 68 951Q79 890 62 824Z',
   'M73 824L105 806Q147 811 170 791L184 790Q217 800 244 886L272 1218H49L80 1028L91 994L77 937Q97 877 73 824Z',
   'M69 824L99 805Q141 812 164 791L178 790Q214 799 242 886L270 1218H48L70 1034L80 991L73 936Q95 874 69 824Z'
  ],[
   'M0 849L105 814Q148 816 163 849L197 960L150 958L150 922Q170 889 152 859Q121 806 90 856Q74 880 87 910L94 996L98 1015Q129 1026 163 1021L207 1150L238 1218H0Z',
   'M0 854L91 814Q118 818 136 820L151 828Q92 830 101 905Q111 950 176 928L185 935L178 1041L227 1150L260 1218H0Z',
   'M0 842L89 804Q115 807 137 800L148 801Q102 827 126 882Q137 932 193 863L212 864L226 1150L254 1218H0Z',
   'M55 846Q62 806 90 796L136 790Q112 815 123 859Q135 903 168 894Q191 889 196 845L218 847L228 1150L263 1218H0V882Z',
   'M0 852L91 801L125 792Q99 835 119 871Q145 904 177 894L199 852L223 1150L251 1218H0Z',
   'M48 846L71 811L122 795Q101 842 128 881Q159 916 185 876L196 852L204 1020L193 1039L206 1063L227 1150L255 1218H0L44 898Z',
   'M76 807L112 792L128 791Q117 847 147 884Q181 908 207 867L235 1150L260 1218H63L70 1040L70 1010L76 979Q33 905 76 807Z',
   'M77 808L111 793L133 791Q120 849 149 881Q177 911 207 873L236 1150L261 1218H69L74 1040L72 1013L78 973Q38 896 77 808Z'
  ]
 ]
 const panels=[
  [
   'M179 928L211 935Q189 1004 184 1059L154 1053Q164 994 179 928ZM151 1071L188 1074L213 1140H169Z',
   'M173 914Q181 934 213 914Q186 993 187 1057L151 1054Q158 962 173 914ZM151 1072L189 1075L212 1140H169Z',
   'M198 896Q211 909 224 902L225 1044L180 1040Q194 948 197 887ZM183 1058L212 1059L245 1140H199Z',
   'M212 878Q225 889 237 889L233 1033L199 1031L215 903ZM198 1050L226 1050L256 1140H219Z',
   'M220 885L239 890V1032L207 1034Q218 987 220 885ZM213 1050L239 1048L251 1140H229ZM48 911L77 981L69 1039L59 1035ZM59 1054L79 1056L72 1140H47Z',
   'M223 866L248 883L244 1032H217ZM217 1050H238L252 1140H231ZM64 929L86 991L78 1039H66ZM66 1053H91L73 1140H60Z',
   'M234 874L254 890L246 1030H223ZM224 1049H246L262 1140H238ZM72 928L102 985L94 1043L73 1041ZM72 1057H105L92 1140H62Z',
   'M231 870L249 883L246 1030H219ZM219 1049H245L260 1140H236ZM66 926L98 986L92 1045L69 1042ZM69 1058H105L92 1140H58Z'
  ],[
   'M78 925L119 923L111 1056L62 1046ZM60 1065L112 1072L163 1218H100Z',
   'M111 913Q128 935 158 926Q141 988 136 1053L89 1048Q97 980 111 913ZM87 1066L132 1070L180 1218H129Z',
   'M138 897Q154 912 180 890L168 1038L123 1036ZM121 1054H165L196 1218H146Z',
   'M140 880Q162 903 186 878L180 1031L135 1028ZM131 1048H175L210 1218H161Z',
   'M132 887Q159 904 176 885L175 1034L126 1032ZM124 1050H168L203 1218H154Z',
   'M134 889Q159 907 176 887L179 1036L130 1035ZM129 1053H172L204 1218H155Z',
   'M153 882Q179 904 197 881L202 1037L157 1038ZM154 1053H197L223 1218H180Z',
   'M155 882Q180 904 199 881L206 1035L159 1037ZM158 1052H199L232 1218H182Z'
  ]
 ]
 const threeSources=['ui/63848.jpg','ui/63849.jpg'].map(src=>{const img=new Image();img.src=src;return img})
 const threeReady=threeSources.map(img=>img.decode())
 const cropTop=360
 // The source JPEG has several slightly different greys for the same
 // midtone. Map that band to the kit colour, keeping ink, folds and stripes.
 const jerseyBase='#455060'
 const kitRGB=jerseyBase.slice(1).match(/../g).map(channel=>parseInt(channel,16))
 function graphite(g,n){
  const y=785-cropTop,h=g.canvas.height-y
  const layer=canvas(W,h),t=ctx(layer)
  const fabric=g.getImageData(0,y,W,h),p=fabric.data
  for(let i=0;i<p.length;i+=4){
   const value=p[i+1]
   if(!p[i+3]||value<18||value>207)continue
   const shade=Math.min(1,(value-18)/93)
   const light=Math.max(0,(value-119)/88)
   for(let c=0;c<3;c++){
    const mid=18+shade*(kitRGB[c]-18)
    p[i+c]=mid+light*(207-mid)
   }
  }
  t.putImageData(fabric,0,0)
  g.save()
  g.translate(0,-cropTop)
  g.clip(new Path2D(uniforms[0][n]))
  g.globalCompositeOperation='source-atop'
  g.drawImage(layer,0,785)
  g.restore()
 }
 function jumper(angle,n,kog,kit){
  const height=H+jumpHeight
  const c=canvas(W,height),g=ctx(c)
  // 2720x1530. Exclude the vertical grid lines and keep the airborne ball.
  g.drawImage(threeSources[angle],n*W+8,cropTop,W-16,height,8,0,W-16,height)
  keyGreen(g)
  if(kog){graphite(g,n);return c}
  const tinted=canvas(W,height),t=ctx(tinted)
  const data=g.getImageData(0,0,W,height),p=data.data
  for(let i=0;i<p.length;i+=4){
   if(!p[i+3])continue
   const l=p[i+1]
   if(l<20)continue
   shadeFabric(p,i,l/111,kit)
  }
  t.putImageData(data,0,0)
  g.save()
  g.translate(0,-cropTop)
  g.clip(new Path2D(uniforms[angle][n]))
  g.globalCompositeOperation='source-atop'
  g.drawImage(tinted,0,cropTop)
  const material=g.createLinearGradient(0,880,0,1050)
  material.addColorStop(0,'#e1e4eb')
  material.addColorStop(.58,'#fff')
  material.addColorStop(1,'#cbd1dc')
  const cut=new Path2D(panels[angle][n])
  g.fillStyle=kit.darkTrim?kit.trim:material;g.fill(cut)
  g.strokeStyle='#32122a';g.lineWidth=1.6;g.stroke(cut)
  g.restore()
  // Keep the outside ink line where a white panel meets the silhouette.
  const final=g.getImageData(0,0,W,height),out=final.data
  for(let i=4*W*(870-cropTop);i<out.length;i+=4){
   if(!out[i+3]||out[i+1]<130)continue
   if(out[i-5]===0||out[i+11]===0){
    out[i]=30;out[i+1]=24;out[i+2]=36
   }
  }
  g.putImageData(final,0,0)
  return c
 }
 function threeFrames(e,kog,kit){
  const angle=e.threeAngle,art=print(shirtNumber(e.n),kog,true,kit)
  return backs[angle].map((quad,n)=>{
   const sprite=jumper(angle,n,kog,kit)
   const c=canvas(400,sprite.height),g=ctx(c)
   g.drawImage(sprite,30,0)
   applyInk(g,art,quad.map((v,k)=>v+(k%2?-cropTop:30)),kog,true)
   return c
  })
 }
 function frames(e){
  const kog=e.side==='KOG',kit=jerseyColors.palette(e.opponent)
  const key=[e.side,e.n,e.threeAngle,kog?'':kit.color].join('/')
  if(kits.has(key))return kits.get(key)
  const art=e.points===3?null:print(shirtNumber(e.n),kog,false,kit)
  const set=e.points===3?threeFrames(e,kog,kit):layers.map(([body,arms],n)=>{
   const c=canvas(400,H),g=ctx(c)
   g.drawImage(kog?body:guestKit(body,n,kit),25,0)
   applyInk(g,art,fit[n].quad.map((v,k)=>v+(k%2?0:25)),kog)
   if(n>=2&&n<=6){
    // The far shoulder goes behind the jersey, the near arm and hands in front.
    const x=190,y=306
    g.globalCompositeOperation='destination-over'
    g.drawImage(arms,x,y,400-x,H-y,x,y,400-x,H-y)
    g.globalCompositeOperation='source-over'
    g.drawImage(arms,0,0,400,y,0,0,400,y)
    g.drawImage(arms,0,y,x,H-y,0,y,x,H-y)
   }else if(n===0||n===7){
    g.globalCompositeOperation='destination-over'
    g.drawImage(arms,180,0,220,443,180,0,220,443)
    g.globalCompositeOperation='source-over'
    g.drawImage(arms,0,0,180,443,0,0,180,443)
    g.drawImage(arms,0,443,400,H-443,0,443,400,H-443)
   }else g.drawImage(arms,0,0)
   return c
  })
  if(kits.size>=3)kits.delete(kits.keys().next().value)
  kits.set(key,set)
  return set
 }
 const preview=document.createElement('dialog')
 preview.id='shotView'
 preview.setAttribute('aria-labelledby','shot-title')
 document.body.append(preview)
 const reduce=matchMedia('(prefers-reduced-motion: reduce)')
 const starts=[0,290,435,550,645,730,885,1060]
 function paintFrame(node,set,n,offset=0,flight=null){
  if(flight===null&&node.dataset.frame===String(n)&&node.dataset.offset===String(offset))return
  const g=node.getContext('2d')
  const headroom=node.height-H
  g.clearRect(0,0,node.width,node.height)
  // Frame 5 has a detached ball above the wrist. On profile threes it
  // keeps rising independently of the shooter and the separate SVG hoop.
  const top=n===5&&node.closest('.shot-scene')?150:0
  if(flight!==null){
   const rise=3.1*flight-.002*flight*flight
   g.drawImage(set[n],0,0,400,top,.88*flight,headroom-jumpHeight+48-rise,400,top)
  }
  const height=set[n].height-top
  g.drawImage(set[n],0,top,400,height,0,headroom+top+offset,400,height)
  node.dataset.offset=offset
  node.dataset.frame=n
 }
 // A visit survives rerenders and visibility changes until a different play is selected.
 function screen(node,set,visit){
  const scene=node.closest('.shot-scene'),three=scene.classList.contains('three-scene')
  const rear=scene.classList.contains('rear-view')
  const profile=three&&!rear
  if(profile){
   // Extend the flight area above and to the right in the 770×765 scene.
   // The shooter stays anchored at the lower left at the original scale.
   node.width=540
   node.height=H+500
   node.style.width=(100*node.width/770)+'%'
   node.style.height=(100*node.height/H)+'%'
  }
  const duration=three?threeDuration:1410
  const hoop=rear?rearBasket(scene,set):three?threeBasket(scene):swish(scene)
  let id,last
  function draw(){
   const ms=visit.still?duration:visit.elapsed
   const n=visit.still&&!three?5:starts.findLastIndex(t=>ms>=t)
   const flight=profile&&n===5?ms-starts[5]:null
   paintFrame(node,set,n,three?Math.round(jumpOffset(ms)):0,flight)
   hoop.seek(visit.still&&rear?rimTime:visit.still&&!three?303:ms-starts[5])
  }
  function stop(){
   cancelAnimationFrame(id)
   id=last=undefined
  }
  function tick(now){
   if(!node.isConnected||!node.getClientRects().length||document.hidden){stop();return}
   visit.elapsed=Math.min(duration,visit.elapsed+Math.max(0,now-last))
   last=now
   draw()
   id=visit.elapsed<duration?requestAnimationFrame(tick):undefined
  }
  function start(){
   if(reduce.matches)stop()
   if(id!==undefined||visit.elapsed>=duration||visit.still)return
   if(reduce.matches){visit.still=true;draw();return}
   last=performance.now()
   id=requestAnimationFrame(tick)
  }
  draw()
  return {start,stop}
 }
 function expand(e,set,startAt){
  pauseAll()
  preview.className=e.side==='KOG'?'us':'them'
  const play=e.points===3?'Three-pointer':'Free throw'
  preview.innerHTML=`<div class="row"><div><small class="cap a">${e.team} · ${play}</small><h2 id="shot-title">${shirtLabel(e.n)}${e.name}</h2></div><button class="dismiss">Close</button></div>
   <div class="studio"><canvas width="400" height="765" aria-label="${play} by ${e.name}"></canvas></div>
   <div class="steps">${starts.map((_,i)=>`<button aria-label="Frame ${i+1}">${i+1}</button>`).join('')}</div>
   <small>Tap a frame to inspect it. Move to another play and back to replay the shot.</small>`
  const keys=[...preview.querySelectorAll('.steps button')],node=preview.querySelector('canvas')
  function inspect(n){
   paintFrame(node,set,n)
   keys.forEach((b,i)=>b.setAttribute('aria-pressed',n===i))
  }
  keys.forEach((b,n)=>b.onclick=()=>inspect(n))
  preview.querySelector('.dismiss').onclick=()=>preview.close()
  preview.onclose=sync
  preview.onkeydown=ev=>{
   if(ev.key==='ArrowRight'||ev.key==='ArrowLeft'){
    ev.preventDefault()
    const n=Number(preview.querySelector('canvas').dataset.frame)
    inspect(Math.max(0,Math.min(starts.length-1,n+(ev.key==='ArrowRight'?1:-1))))
   }
  }
  preview.showModal()
  inspect(startAt)
 }
 let active,screening,watcher,inView=false
 function sync(){
  const target=document.querySelector('section.on .shot-button')
  if(active!==target){
   screening?.stop();watcher?.disconnect()
   active=target;screening=null;inView=false
  }
  if(!target)return
  if(screening){
   if(!inView||preview.open||document.hidden||document.querySelector('#quick').open)screening.stop()
   else screening.start()
   return
  }
  const e=games[target.dataset.game][target.dataset.play]
  const loaded=e.points===3?Promise.all([ready,threeReady[e.threeAngle]]):ready
  loaded.then(()=>{
   if(active!==target||screening||!target.isConnected)return
   const set=frames(e),node=target.querySelector('canvas')
   screening=screen(node,set,target.closest('.flow').shotVisit)
   target.onclick=()=>{screening.stop();expand(e,set,Number(node.dataset.frame))}
   watcher=new IntersectionObserver(([entry])=>{
    if(active!==target)return
    inView=entry.isIntersecting
    sync()
   })
   watcher.observe(target)
  })
 }
 function markup(e,index){
  return `<button class="shot-button" data-game="${index}" data-play="${e.idx}" aria-label="Enlarge ${e.name}’s ${e.points===3?'three-pointer':'free throw'} and inspect frames">
   ${e.points===3?threeScene(e):freeThrowScene()}
   <svg class="shot-expand" aria-hidden="true" viewBox="0 0 24 24"><path d="M3 9V3H9M15 3H21V9M21 15V21H15M9 21H3V15"/></svg></button>`
 }
 document.addEventListener('visibilitychange',sync)
 window.addEventListener('hashchange',sync)
 document.querySelector('#quick').addEventListener('close',sync)
 reduce.addEventListener('change',sync)
 return {sync,markup,ready,frames}
})()
const actions={
 '2p':['🏀','Two-pointer',2],'3p':['🎯','Three-pointer',3],'Mål':['🎫','Free throw',1],
 P:['🥊','Personal foul'],T:['🥊','Technical foul'],U:['🥊','Unsportsmanlike foul'],DI:['🥊','Disqualifying foul'],FL:['🥊','Foul limit'],
 Timeout:['🛑','Timeout'],'#20':['📋','Score sheet entry #12 / #20']
}
const opponent=g=>g.opponent.replace('KFUM ','').split(' ')[0]
const fmt=v=>v>0?'+'+v:String(v)
// The score sheet records points only. Assign each illustration once, before filtering.
const twoPoses=['pull-up','floater','hook','fade','layup']
const threeFinishes=['right-rim','left-rim','toward-camera','swish']
const games=DATA.logs.map((d,i)=>{
 let lead=0,changes=0,rearIndex=(4-i%4)%4,twos=i+1,fouls=(i+1)%4
 return d.events.filter(e=>e.length===5).map(([q,score,n,side,key],idx)=>{
  const pair=score.split('-').map(Number)
  if(d.homeOrAway==='away')pair.reverse()
  const [icon,label,points=0]=actions[key]||['📋',key],diff=pair[0]-pair[1],sign=Math.sign(diff)
  const flip=sign&&lead&&sign!==lead
  if(flip)changes++
  if(sign)lead=sign
  const tag=flip?'Lead change':points&&!diff?'Tied':''
  const threeAngle=points===3?(side==='KOG'?0:1):null
  const finish=threeAngle===0?threeFinishes[rearIndex++%threeFinishes.length]:null
  return {opponent:d.opponent,q,threeAngle,finish,foulPose:icon==='🥊'?fouls++%4:null,pose:points===2?twoPoses[twos++%twoPoses.length]:null,score:pair.join('–'),n,side,icon,label,points,idx,diff,tag,changes,
   name:d.rosters[side][n],team:side==='KOG'?'KOG':opponent(d)}
 })
})
const dialog=document.querySelector('#quick')
function playerCard(id){
 const [i,side,n]=id.split(','),log=DATA.logs[i],name=log.rosters[side][n]
 const plays=games[i].filter(e=>e.side===side&&e.n===n)
 const total=rows=>rows.reduce((s,e)=>s+e.points,0)
 const season=side==='KOG'?DATA.players.findIndex(p=>p.name===name):-1
 const counts=['🏀','🎯','🎫','🥊'].map((emoji,j)=>`<div><b>${emoji} ${plays.filter(e=>e.icon===emoji).length}</b><small>${['Twos','Threes','FT made','Fouls'][j]}</small></div>`).join('')
 dialog.innerHTML=`<div class="row"><small class="cap a">${side==='KOG'?'KOG':opponent(log)}${shirtNumber(n)?' · #'+shirtNumber(n):''}</small><button class="dismiss">Close</button></div>
 <h2 id="player-title">${name}</h2><p>${total(plays)} points · KOG vs ${opponent(log)}</p>
 <div class="personal">${counts}</div>
 ${[...new Set(games[i].map(e=>e.q))].map(q=>{
 const rows=plays.filter(e=>e.q===q)
 return `<div class="strip"><b>${periodLabel(q)}</b><span>${rows.map(e=>`<span title="${e.label}" aria-label="${e.label}">${e.icon}</span>`).join(' ')||'–'}</span><b>${total(rows)} pts</b></div>`}).join('')}
 <p class="tiny">In play order. A dash means no recorded action.</p>
 <div class="actions">${plays.length?`<a href="#play${i}" data-focus="${id}">Player’s plays</a>`:''}${season>=0?`<a href="#p${season}">Season profile</a>`:''}</div>`
 dialog.querySelector('.dismiss').onclick=()=>dialog.close()
 dialog.showModal()
 foulShot.sync()
}
document.addEventListener('click',e=>{
 const target=e.target.closest('[data-player]')
 if(target)playerCard(target.dataset.player)
 const link=e.target.closest('dialog a')
 if(link){
  dialog.close()
  if(link.dataset.focus){
   e.preventDefault()
   const [index,side,n]=link.dataset.focus.split(',')
   const panel=document.querySelector('#play'+index+' .flow')
   const dest='#play'+index
   if(location.hash!==dest)location.hash=dest
   renderPlays(panel,side+','+n)
   window.scrollTo(0,0)
  }
 }
 if(e.target===dialog && (e.clientX<dialog.getBoundingClientRect().left||e.clientX>dialog.getBoundingClientRect().right||e.clientY<dialog.getBoundingClientRect().top||e.clientY>dialog.getBoundingClientRect().bottom))dialog.close()
})
window.addEventListener('hashchange',()=>{if(dialog.open)dialog.close()})
// Original cutout art in the same coordinate system across both teams.
function playerArt(e,whistle){
 const ft=e.points===1, kog=e.side==='KOG'
 const pose=ft?'line':e.pose
 const ink='#161528', white='#f7f9ff', gray='#bac5d5', edge='#76869b'
 const guest=jerseyColors.palette(e.opponent)
 const kit=home=>home?['#444653','#20212e','#636775','#131524']:[guest.color,guest.shadow,guest.light,guest.trim]
 const [cloth,deep]=kit(kog)
 const tr=(move,content)=>`<g transform="${move}">${content}</g>`
 const path=(d,fill='none',stroke='none',width=2)=>`<path d="${d}" fill="${fill}" stroke="${stroke}" stroke-width="${width}"/>`
 const line=(d,stroke,w)=>path(d,'none',stroke,w)
 const shape=(d,fill=gray,w=2.7)=>path(d,fill,ink,w)
 const oval=(x,y,a,b,fill)=>`<ellipse cx="${x}" cy="${y}" rx="${a}" ry="${b}" fill="${fill}"/>`
 const fx=(x,y,size)=>tr(`translate(${x} ${y}) scale(${size})`,path('M0 -13L3 -3L12 0L3 3L0 13L-3 3L-12 0L-3 -3Z','#ffed98'))
 function ball(x,y,r,tilt){
  return tr(`translate(${x} ${y}) rotate(${tilt}) scale(${r/25})`,
   `<circle r="25" fill="#ff9935" stroke="${ink}" stroke-width="2.7"/>`+
   path('M-22 8Q9 27 19 -15Q32 6 11 20Q-11 31 -22 8','#ef5927')+
   line('M-21 -12Q6 -8 19 15M-11 -22Q-16 -5 -8 23M-24 0Q-5 -3 3 -24M4 24Q4 4 24 -5',ink,2.2)+
   line('M-18 -9Q-14 -17 -5 -20','#ffe690',3))
 }
 // Broad shoulder, taper to a narrow wrist. Highlights follow each limb.
 function segment(a,b,fore,w,sleeve){
  const [x,y]=a,dx=b[0]-x,dy=b[1]-y,len=Math.hypot(dx,dy),deg=Math.atan2(dy,dx)*180/Math.PI
  return tr(`translate(${x} ${y}) rotate(${deg}) scale(${len/60} ${w})`,
   shape(fore?'M-6 -6Q2 -12 15 -11Q33 -10 46 -7L61 -5L62 5Q43 7 28 11Q12 15 0 9Q-10 5 -6 -6Z':'M-11 7Q-16 -3 -9 -11Q-2 -18 13 -14L24 -11Q39 -13 53 -8Q67 -9 68 1Q67 11 56 10Q41 10 29 13Q18 15 9 13Q-5 17 -11 7Z',sleeve?'#343849':gray,2.45)+
   path(fore?'M-5 4Q13 8 34 3L60 1V5Q42 6 27 10Q5 15 -5 4Z':'M-11 4Q2 12 20 1L12 9Q30 8 41 4Q49 8 65 3Q64 9 54 9L29 12Q18 14 8 12Q-6 15 -11 4',sleeve?'#191c2d':edge)+
   path(fore?'M0 -6Q13 -15 43 -6Q17 -7 8 -2Z':'M-9 -6Q-5 -18 22 -10Q2 -11 -4 -3ZM23 -7Q39 -14 50 -7Q39 -8 27 -3',sleeve?'#666d7e':white)+
   line(fore?'M1 7Q8 8 18 2':'M8 11Q17 8 22 0M49 7L61 5',ink,1.3)+
   (sleeve?line('M52 -6L52 6',white,2):''))
 }
 function hand(x,y,deg,k,kind){
  const release=kind==='release'
  return tr(`translate(${x} ${y}) rotate(${deg}) scale(${k})`,
   shape(release?
    'M-4 -5L4 -7Q11 -8 17 -4L30 5Q32 9 28 9L18 3L27 12Q27 16 24 15L14 7L20 14Q20 18 16 16L7 9L2 6L1 12Q-2 15 -4 10L-5 4Z':
    'M-4 -5L4 -6L15 -15Q19 -16 18 -12L12 -5L28 -9Q32 -8 29 -5L19 -2L32 -3Q36 -1 32 1L19 3L29 4Q33 6 29 8L17 8L24 11Q26 14 21 14L7 10L-4 5Z',gray,2.2)+
   path('M-3 -3L7 -5L14 -4L5 0L-2 2Z',white)+
   line('M3 5L10 6M6 2L11 3',edge,1.5))
 }
 function arm(a,b,c,rot,k=1,kind='hold',sleeve=false){
  return segment(a,b,false,k,false)+segment(b,c,true,k,sleeve)+hand(...c,rot,k,kind)
 }
 function player(x,y,tilt,lean=1,headTilt=22,scale=1,rival=false){
  const kog=(e.side==='KOG')!==rival
  const [cloth,deep,light,seam]=kit(kog)
  const net=kog?tr('translate(-21 23) scale(.73)',line('M-10 -5L0 15L10 -5M-10 -5L-6 17L4 -4L9 16M-8 15L-3 -4L7 17L10 -5',white,2.1)):''
  return tr(`translate(${x} ${y}) rotate(${tilt}) scale(${lean*scale} ${scale})`,
   (rival?shape('M-34 96L-53 181H-6L3 138L19 181H64L36 93Z',cloth,3)+
    path('M-32 119L-41 164L-7 130L13 125L41 136L33 109Z',deep)+
    line('M-31 114L-44 168M35 113L54 164',kog?white:seam,kog?3:9):'')+
   shape('M-14 -34L-13 -16L-30 -8L-11 18L13 19L25 -6L12 -15L13 -32Z')+
   path('M-14 -31L-11 -16L-18 -10L4 5L11 -5L7 -16L11 -22Z',edge)+
   shape('M-15 -15L-32 -10Q-28 13 -43 26L-34 51L-38 62L-34 69L-40 80L-36 90L-41 116H44L38 89L41 78L36 68L38 58L34 50L43 25Q29 15 32 -10L15 -15Q11 -3 0 4Q-9 -3 -15 -15Z',cloth)+
   path('M-31 -6L-25 16L-17 10L-25 28L-20 51L-29 40L-24 55L-5 77L-25 67L-23 74L-38 79L-34 68L-38 62L-33 50L-42 26Q-28 16 -31 -6M29 -8Q26 20 40 26L33 49L20 63L31 57L3 83L25 76L36 65L34 49L30 29L22 15Z',deep)+
   path('M-22 -8L-17 -10L-1 14L-14 8L-25 15ZM20 -10Q28 -8 24 5L14 24L13 12L4 20ZM-16 46L15 60L5 61L-3 66L-21 52ZM-28 77L24 94L-8 93L-27 90Z',light)+
   line('M-14 -14Q-9 -5 0 4Q11 -4 15 -14M-32 -9Q-28 12 -42 26M32 -9Q29 15 42 25',seam,5)+
   line('M-17 -13L0 8L18 -13',kog?white:seam,2.2)+
   (kog?line('M-40 26L-33 52L-36 60L-33 68L-38 80L-35 88L-39 114M40 26L33 52L36 61L34 68L39 78L36 88L41 113',white,2.2):
    path('M-42 26Q-35 20 -31 14L-26 48L-28 60L-24 69L-28 81L-24 91L-28 115H-39L-35 90L-39 80L-33 69L-37 62L-33 51ZM42 25Q35 19 31 14L26 48L28 60L25 68L30 79L26 90L31 115H42L37 89L40 78L35 68L37 58L33 50Z',seam))+
   line('M-29 -10Q-24 17 -38 28M29 -10Q26 18 38 28M-34 62L-14 74L-29 71M6 79L33 59L20 72M-26 83L9 90M-15 58L2 65',ink,1.5)+net+
   (rival?'':tr('skewY(4)',kog?`<text x="6.4" y="44" text-anchor="middle" fill="#fff" stroke="${ink}" stroke-width="2.6" paint-order="stroke" font-size="26" font-family="KOGCompactV2,sans-serif" font-weight="400">${jerseyNumber(shirtNumber(e.n),kog)}</text>`:`<text x="0" y="44" text-anchor="middle" fill="${seam}" stroke="${guest.darkTrim?white:ink}" stroke-width="2.6" paint-order="stroke" font-size="${ft?35:32}" font-family="Arial,sans-serif" font-weight="1000" font-style="italic">${shirtNumber(e.n)}</text>`))+
   tr(`translate(2 -33) rotate(${headTilt})`,
    shape('M-18 -2C-20 -17 -12 -25 0 -25C13 -25 19 -17 19 -4Q20 7 12 20Q8 25 1 24Q-12 20 -16 9Z','#d4ddea')+
    path('M-17 -5Q-16 -18 -6 -21Q-13 -9 -7 4Q-1 16 12 16Q7 24 0 22Q-16 15 -17 -5',edge)+
    path('M-7 -18Q4 -29 14 -14Q8 -18 -2 -12L-7 -4Z',white)+
    line('M16 -8Q19 2 11 13','#f8fbff',2.4)))
 }
 // Fictional comic panels. Only the player's side and number come from the foul entry.
 function foulComic(){
  const variant=e.foulPose,kick=variant%2===1,high=variant>=2
  const pose=['jab','side-kick','uppercut','flying-kick'][variant]
  const speed=path('M4 197L93 128L6 149L77 112L17 61L102 87L83 9L153 74L201 12L198 85L289 22L256 98L309 70L276 136L309 157L253 167L298 222L203 197L176 244L126 212L16 238L71 184Z','#ffffff21')+
   line('M9 96L47 106M26 94L53 102M12 214L55 187M15 225L70 192M202 60L214 49M209 72L223 58','#fff4d8',3)+
   fx(27,65,.93)+fx(284,41,.85)+fx(147,204,.78)
  function mitt(x,y,deg,s=1){
   return tr(`translate(${x} ${y}) rotate(${deg}) scale(${s})`,
    shape('M-8 -14L4 -16Q17 -33 32 -23Q47 -15 41 6Q38 22 17 20L5 14L-9 13Z','#ff7731',3.4)+
    path('M7 3Q27 11 40 -4Q42 22 13 18Z','#d83436')+
    shape('M5 10Q19 -4 24 6Q29 19 10 16Z','#ff9742',2.4)+
    shape('M-14 -14H3L5 15H-14Z','#fff6da',3)+line('M-8 -11V12','#ff5736',5)+
    path('M6 -13Q21 -32 34 -17Q21 -20 11 -7Z','#ffef9f'))
  }
  function sneaker(x,y,deg){
   return tr(`translate(${x} ${y}) rotate(${deg})`,
    shape('M-19 -15L-3 -18L9 -28Q14 -44 24 -41Q32 -40 32 -25L23 10Q20 21 5 19L-16 13Z',white,3.3)+
    path('M-15 -11L-6 -15L8 -19L4 1L-14 3Z','#ff7530')+
    path('M7 5L18 -17L9 16L-13 10Z',edge)+
    shape('M25 -40Q35 -38 33 -23L24 15Q19 27 9 21L11 14L18 1Z','#ffc755',2.6)+
    line('M0 -17L6 -11M6 -22L11 -16M16 12L22 14M21 2L26 4M26 -16L31 -15',ink,2.4))
  }
  function impact(x,y){
   return tr(`translate(${x} ${y}) scale(.72)`,`<g class="comic-pop">`+
    path('M-8 -23L-33 -54L-11 -37L-17 -73L2 -35L23 -58L17 -29L47 -34L23 -8L56 1L26 12L48 39L14 24L19 64L-2 32L-27 56L-21 17L-47 25L-29 1L-63 -16Z','#ff7630',ink,3.5)+
    path('M-21 -23L-5 -14L-8 -43L4 -21L15 -33L10 -15L31 -22L13 -3L37 1L16 7L28 22L6 11L13 43L-4 19L-19 35L-11 7L-42 12L-17 -4Z','#fff182')+
    path('M-13 1L-5 -22L3 -6L20 -10L6 3L8 16L-2 9L-17 16Z',white)+
    line('M-37 -45L-49 -56M-37 38L-52 48M-8 54L-6 69','#fff7a4',4)+'</g>')
  }
  // The other side is unnumbered because the ledger doesn't identify a second player.
  const recoil=high?24:19,cy=high?103:117
  const other='<g class="comic-recoil">'+
   (high?arm([266,cy+10],[300,cy+34],[333,cy+5],-30,.8,'release'):arm([268,cy+9],[298,cy-5],[292,cy-41],-105,.76,'release'))+
   player(247,cy,recoil,-1.02,high?5:12,1,true)+
   (high?arm([225,cy],[251,cy+56],[287,cy+74],6,.84,'release',true):arm([224,cy-1],[241,cy+45],[283,cy+27],-29,.86,'release',true))+'</g>'+
   (high?tr('translate(228 28)',`<g class="comic-ball">`+line('M37 18L25 8M23 27L14 17','#ffefbc',3)+ball(0,0,22,32)+'</g>'):'')
  function punch(){
   const far=high?
    segment([99,156],[153,164],false,1.08)+segment([154,164],[189,124],true,1.09,true)+mitt(190,123,-46):
    segment([122,129],[162,121],false,1.03)+segment([162,121],[193,117],true,1.02,true)+mitt(193,117,-5)
   const guard=high?
    segment([40,148],[25,195],false,1)+segment([25,195],[35,147],true,1)+mitt(35,146,-82,.82):
    segment([50,116],[25,166],false,1)+segment([25,166],[44,125],true,.97)+mitt(44,125,-68,.81)
   return (high?line('M117 185Q168 176 186 147M129 193Q161 184 174 172',white,3):
    line('M128 100L169 98M146 91L180 92M136 145L181 141',white,3))+
    impact(216,high?111:123)+far+
    (high?player(77,153,6,1,18,1.14):player(85,125,17,1,14,1.12))+guard
  }
  // Both poses use the centre of the waistband as their origin. The shorts
  // connect the planted hip and kicking hip, with a continuous outer seam.
  function kickOff(){
   const [,shade,highlight,trim]=kit(kog)
   const waist=high?'translate(92 150) rotate(-33)':'translate(82 148) rotate(-14)'
   const tucked=shape('M87 201Q84 212 76 215L38 206L38 193Q52 193 62 197L79 199Z','#35394c')+
    path('M60 198L79 202L73 208L52 197Z','#727a90')+
    shape('M54 196L50 212L29 205L32 190Z',white,2)+line('M47 196L44 208',ink,2.4)+
    tr('translate(32 198) rotate(191) scale(.57)',sneaker(0,0,0))+
    shape('M68 191Q61 210 75 218Q87 224 94 209L101 192Z',gray,2.4)+
    path('M69 199L76 214L84 219L74 217Q64 211 69 199Z',edge)+
    path('M82 216L87 205L93 205Q90 214 82 216Z',white)
   const support=high?'':
    shape('M-41 42Q-50 67 -48 82L-51 93L-39 127L-24 122L-26 83Q-22 60 -11 43Z')+
    path('M-43 56Q-47 76 -40 82L-33 78L-40 91L-28 114L-28 83L-20 57Z',edge)+
    shape('M-48 83L-26 79L-23 124L-42 130Z','#303446')+
    line('M-48 90L-26 86',white,2)
   const rearShorts=shape(high?
    'M-25 -3L22 0L22 23L-6 40L-23 54Q-43 45 -52 28L-35 13Z':
    'M-24 -2L22 1L12 33L-10 42L-17 63Q-37 63 -53 52L-40 25L-32 13Z',cloth,2.7)+
    path(high?'M-47 32L-10 19L16 23L-7 38L-24 52Z':'M-42 53L-30 29L-9 12L14 23L-11 38L-19 60Z',shade)+
    (high?line('M-19 3L-33 17L-46 30',kog?white:trim,kog?2:8)+
     (kog?line('M-14 5L-29 21L-42 34M-10 7L-25 24L-38 37',white,2):''):
     line('M-19 2L-32 22L-46 52',kog?white:trim,kog?2:8)+
     (kog?line('M-14 4L-28 25L-41 54M-10 6L-23 27L-36 56',white,2):''))+
    line(high?'M-48 24Q-37 41 -20 50':'M-50 48Q-39 56 -17 58',ink,2)
   // Near thigh, kneecap and tapered calf. The toe and heel rotate with the ankle.
   const shin=shape('M-13 -10Q-4 -14 5 -10L13 -8Q33 -9 53 -5L56 5L38 7Q23 13 14 11L4 9Q-3 13 -15 12Z',gray,2.5)+
    path('M-10 5Q-4 9 4 3L0 8L10 6L6 3Q15 9 26 5L46 2L48 5Q25 12 13 10L4 8L-11 11Z',edge)+
    path('M-7 -8Q1 -13 8 -6L-1 -6L-7 -2ZM12 -6Q27 -9 42 -5L17 -3Z',white)+
    line('M-4 -8L1 -8M6 3L11 6M2 8L-2 9',ink,1.3)+
    shape('M31 -8L53 -6L54 6L32 10Z',white,2.1)+
    line('M36 -6L37 8M40 -6L41 7','#313546',2)+
    tr('translate(53 0) rotate(-7) scale(.61)',sneaker(0,0,0))
   const thigh=shape('M29 -2Q46 -9 62 -8Q68 -7 67 5Q67 14 53 16L32 21Z',gray,2.5)+
    path('M33 8Q53 11 63 8L53 14L33 20Z',edge)+
    path('M35 0L56 -6L52 -3L39 2Z',white)
   const shorts=path('M-23 1L17 -1Q31 -8 42 -6L44 -3L49 -2L47 20L40 23Q15 36 0 34L-13 30L-25 16Z',cloth)+
    path('M-15 15L5 27L-4 17L11 22L37 9L29 17L46 11L46 19L15 33L-4 34L-21 25Z',shade)+
    path('M-19 6L8 4L-4 10L7 9L-10 17ZM17 6L36 -4L40 -3L30 7Z',highlight)+
    (kog?line('M-2 11Q16 3 39 -2M0 15Q24 6 40 3M2 19Q28 10 41 8',white,2.15):
     path('M-8 12Q18 0 40 -3L42 6Q22 8 0 21Z',trim))+
    line('M19 -1Q33 -8 42 -6L44 -3L49 -2L47 20L40 23Q10 40 -10 32M43 0L42 20',ink,2.5)+
    line('M-17 24L-7 28M-4 26L14 29L27 23M-12 9L-5 5',ink,1.35)
   const leg=thigh+tr('translate(62 2)',`<g class="comic-calf" style="--bend:${high?8:14}deg">${shin}</g>`)+shorts
   const belt=shape('M-25 -5Q-2 1 24 -5L25 3Q-2 9 -26 3Z',shade,2)+
    line('M-19 0L-19 3M-14 1L-14 4M-8 1V5M12 1V4M17 0V3',cloth,2.6)
   // The shirt ends at the waist, leaving both legs and the number clear.
   const shirt=tr('translate(0 -70) scale(.85 .9)',
    '<svg x="-55" y="-62" width="110" height="140" viewBox="-55 -62 110 140" overflow="hidden">'+
    player(0,0,0,1,high?42:30,1)+'</svg>')
   const farArm=high?arm([25,-73],[37,-37],[61,-35],36,.72,'release'):
    arm([25,-73],[39,-37],[43,-64],-95,.78,'release')
   const nearArm=high?arm([-26,-73],[-48,-49],[-71,-26],144,.81,'release',true):
    arm([-26,-73],[-54,-40],[-61,-9],104,.82,'release',true)
   return (high?line('M129 196Q170 181 207 127M153 192L181 170',white,3):
    line('M122 203Q174 197 201 171M140 210L172 197',white,3))+
    (high?tucked:'')+impact(high?211:217,high?97:147)+
    tr(waist,support+rearShorts+farArm+shirt+tr(high?'rotate(1 5 17)':'rotate(8 5 17)','<g class="comic-thigh">'+leg+'</g>')+belt+nearArm)
  }
  return `<div class="foul-comic" data-pose="${pose}">
   <svg class="comic-scene" aria-hidden="true" viewBox="0 0 310 234" preserveAspectRatio="xMidYMax meet" fill="none" stroke-linecap="round" stroke-linejoin="round">
    ${speed}${other}<g class="comic-lead">${kick?kickOff():punch()}</g>
    <g transform="translate(103 -2) scale(.70)"><g class="comic-whistle">${whistle}</g></g>
   </svg>
   <span>Fictional scene</span>
  </div>`
 }
 if(e.icon==='🥊')return foulComic()
 function free(){
  // Three-quarter view of the stripe with the shooter planted behind it.
  const court=`<g stroke="#fff" stroke-width="2.4" opacity=".55" fill="none">
   <path d="M5 217Q21 157 136 153L223 169M91 159L154 220M102 171Q39 187 38 218M111 178L229 192"/>
   <path d="M102 171Q189 159 203 186" stroke-dasharray="6 6"/></g>`
  const foot=`<path d="M-5 -2L5 -2L9 2L22 7Q28 11 22 13H-7L-8 9Z" fill="#fafafa" stroke="#151224" stroke-width="2.6"/><path d="M-7 7L3 10H22M5 3L1 6M10 6L6 8" stroke="#303441" stroke-width="2" fill="none"/>`
  const legs=tr('translate(75 90) scale(.53)',
    shape('M-28 102L-32 145L-27 192H-13L-8 145L-1 116L16 146L18 186H33L39 132L31 101Z')+
    path('M-28 132L-21 183L-13 147L-9 114ZM17 131L23 180L32 137Z',edge)+
    shape('M-38 76L36 76L45 134L10 141L0 111L-11 143L-47 136Z',cloth)+
    path('M-35 88L-41 133L-30 135L-23 96L-1 110L14 137L22 130L12 107L26 99L-1 104L-15 88Z',deep)+
    line('M-32 81L-41 132L-12 138M33 87L39 130L11 136',white,3)+
    path('M-29 174H-12V193H-30ZM18 169H34V187H18Z',ink)+
    tr('translate(26 184)',foot)+tr('translate(-21 193)',foot))
  return court+oval(83,198,39,5,'#20114180')+legs+
   arm([87,90],[107,67],[99,41],-61,.48,'hold')+
   player(75,90,3,.94,24,.53)+
   arm([59,90],[71,61],[88,30],5,.54,'release',true)+
   line('M101 26Q156 -5 212 59','#ffefa0',2.4).replace('<path','<path stroke-dasharray="5 7"')+
   tr("translate(0 0)","<g class=\"release-ball\">"+ball(131,15,12,17)+"</g>")+
   tr('translate(213 62) rotate(-6)',
    shape('M14 -35L23 -40V29L14 25Z','#ffde98',2.2)+
    line('M-22 0L-13 31M-11 0L-2 31M0 0L10 31M11 0L4 31M0 0L-10 31M-11 0L-16 20M-16 29Q-3 34 9 30M-18 17H11',white,2)+
    line('M-24 0Q-6 4 17 0',ink,8)+line('M-24 0Q-6 4 17 0','#ff8734',4.2))+
   fx(177,71,.7)+fx(38,109,.62)
 }
 const accents=path('M18 219L80 150L3 188L69 122L1 127L56 97L11 39L78 72L84 6L119 79L182 13L168 94L241 60L204 114L240 121L176 152L232 202L158 175L169 220Z','#ffffff21')+
  line('M8 172L62 130M15 152L45 129M177 185L233 133M198 180L225 155M12 214L28 200','#fff7cc',3)+fx(30,93,.83)+fx(208,98,.9)+fx(190,182,.55)
 function torso(){
  const streak=d=>line(d,'#fff7c0',2.8)
  const swoosh=d=>line(d,white,3)
  const snap=(x,y,k=1)=>tr(`translate(${x} ${y}) scale(${k})`,
   shape('M-6 2Q-4 -9 5 -10L20 -6Q24 -5 26 -1L31 12Q31 16 28 15L23 5L25 16Q24 20 21 17L17 5L17 16Q16 19 13 16L11 6L9 12Q6 16 5 12L5 2L1 7Q-5 8 -6 2Z',gray,2.1)+
   path('M-4 1Q-2 -8 6 -8L21 -4L24 -1Q10 -4 5 -2L0 3Z',white)+
   path('M3 1L11 -1L17 2L11 2L7 6L5 2L1 6Z',edge)+line('M16 1L18 6M22 1L24 6',ink,1.3))
  if(pose==='layup')return arm([81,136],[53,158],[28,190],139,.82)+
    player(116,142,17,1,1)+
    arm([149,151],[172,106],[189,59],-19,1)+
    ball(194,32,25,-25)+line('M208 68L198 85M223 58L213 77',white,3)
  if(pose==='pull-up')return (
   swoosh('M157 39Q172 18 201 12M169 39L178 31')+
   arm([72,151],[45,101],[71,57],-54,.88)+
   player(105,149,-5,.99,22,1.04)+
   segment([139,146],[147,92],false,1.03)+segment([147,92],[146,46],true,1)+snap(146,46,.96)+
   ball(206,30,24,-17)+streak('M123 39L126 24M174 68L183 61'))
  if(pose==='floater')return (
   streak('M18 127L45 119M11 140L30 134M93 58L104 39')+
   arm([85,141],[49,165],[28,139],-119,.91,'release')+
   player(118,151,20,1.04,-6,1.05)+
   segment([151,160],[181,122],false,1.06)+segment([181,122],[184,80],true,1)+
   tr('translate(184 80) rotate(24)',shape('M-6 2L-10 -9L-8 -22Q-7 -26 -4 -24L-4 -15L-3 -28Q-2 -31 1 -29L1 -16L3 -26Q5 -30 7 -27L6 -15L10 -22Q13 -23 13 -20L10 -8L14 -11Q18 -11 16 -7L6 3Z',gray,2.1)+path('M-7 -9L-5 -14L-3 -6L1 -11L-3 1L-5 0Z',white)+line('M3 -3L8 -8M-5 -12L-1 -11',edge,1.4))+
   ball(185,27,22,29)+
   swoosh('M139 54Q138 36 151 20M151 53L155 41')+fx(114,24,.6))
  if(pose==='hook')return arm([141,135],[181,152],[211,127],-69,.9)+
    player(110,143,-15,1,32)+
    arm([77,151],[47,104],[50,54],-38,.97)+ball(46,27,24,7)+
    line('M75 15Q117 5 142 30M81 22L112 20',white,3)
  return arm([121,126],[153,90],[131,47],-62,.89,'hold')+
    player(94,144,-30,1,37)+
    arm([64,157],[39,100],[79,52],-11,1,'release')+
    ball(136,27,23,48)+line('M73 33L105 18M89 36L109 28',white,3)
 }
 return `<svg class="art shooter" data-pose="${pose}" viewBox="0 0 240 220" preserveAspectRatio="xMidYMax meet" aria-hidden="true" fill="none" stroke-linecap="round" stroke-linejoin="round">${ft?free():accents+torso()}</svg>`
}
function basketParts(){
 const back=` <path d="M66 70H139L130 122Q113 133 80 123Z" fill="#211538" opacity=".65"/>`
 const net=` <g stroke="#fff9ee" fill="none" stroke-width="2.3" stroke-linejoin="round">
 <path d="M64 68L81 125M79 70L98 127M96 70L112 127M113 70L130 123M130 70L136 94M144 69L129 125M128 70L114 127M111 70L96 127M94 70L80 123M77 69L71 92"/>
 <path d="M81 125Q102 130 130 124M75 106Q105 111 135 106M70 87Q105 92 139 87"/></g>`
 const ring=` <path d="M145 31V77L152 75V30Z" fill="#ffc16a" stroke="#24132e" stroke-width="3"/>
 <ellipse cx="104" cy="68" rx="43" ry="7" stroke="#321833" stroke-width="8" fill="#331b45"/>
 <path d="M62 67Q103 55 146 67" stroke="#ff7533" stroke-width="4" fill="none"/>`
 const ball=` <circle cx="92" cy="47" r="31" fill="#ff9636" stroke="#241330" stroke-width="3.3"/>
 <path d="M66 63Q103 78 115 26Q132 63 101 76Q81 83 66 63" fill="#f35a31"/>
 <g stroke="#33162d" stroke-width="2.7" fill="none">
 <path d="M66 64Q78 33 120 36M80 18Q118 42 100 76M62 49Q84 50 94 17M77 74Q98 48 123 48"/>
 </g><path d="M68 40Q72 26 85 23" stroke="#ffe494" fill="none" stroke-width="4" stroke-linecap="round"/>`
 const lip=` <path d="M61 68Q97 81 146 69" fill="none" stroke="#31132d" stroke-width="9"/><path d="M61 68Q97 81 146 69" fill="none" stroke="#ff6c30" stroke-width="5.5"/>`
 const burst=` <path d="M8 61L51 58L21 23L72 42L64 6L100 35L141 4L133 53L164 60L130 83L150 129L95 99L49 130L57 89L4 105L40 72Z" fill="#fae8ff" opacity=".17"/>
 <path d="M9 33L50 48M27 29L56 40M9 85L37 78" stroke="#fff" stroke-width="3" stroke-linecap="round" opacity=".8"/>
 <path d="M33 53L37 65L49 69L37 73L33 85L29 73L17 69L29 65ZM129 4L132 13L141 16L132 19L129 28L126 19L117 16L126 13ZM53 104L55 111L62 113L55 115L53 122L51 115L44 113L51 111Z" fill="#ffe98b"/>
`
 return {back,net,ring,ball,lip,burst}
}
// The rear camera shares a 770 x 765 stage with the original free-throw card.
// The ball passes behind the near rim and mesh, with the shooter in front.
function rearScene(e){
 const id='court-'+(++courtSerial)
 const paint=e.side==='KOG'?'#7341cf':'#bf344b'
 const cone=e.side==='KOG'?'#af82fc':'#ff9671'
 const crowd=Array.from({length:36},(_,i)=>{
  const x=70+i*34,y=422+12*Math.sin(i*37)-.034*x
  return `<path transform="translate(${x} ${y})" d="M-19 42L-17 18Q-16 5 -6 5C-21 -18 17 -18 7 5Q19 5 20 24L24 42Z"/>`
 }).join('')
 return `<span class="shot-scene three-scene rear-view" data-angle="0" data-finish="${e.finish}" aria-hidden="true">
 <svg class="rear-court" viewBox="0 0 770 765" fill="none" stroke-linejoin="round" stroke-linecap="round">
  <defs>
   <linearGradient id="${id}-fade"><stop stop-color="white" stop-opacity="0"/><stop offset=".22" stop-color="white"/></linearGradient>
   <mask id="${id}-mask" maskUnits="userSpaceOnUse" x="0" y="0" width="1300" height="850"><rect width="1300" height="850" fill="url(#${id}-fade)"/></mask>
   <linearGradient id="${id}-wood" x2="0" y2="1"><stop stop-color="#ffce72"/><stop offset=".33" stop-color="#ef9347"/><stop offset="1" stop-color="#bc533e"/></linearGradient>
   <linearGradient id="${id}-sky" x2="0" y2="1"><stop stop-color="${paint}" stop-opacity="0"/><stop offset=".56" stop-color="${paint}" stop-opacity=".85"/><stop offset="1" stop-color="#231c53"/></linearGradient>
   <linearGradient id="${id}-glass" x2=".3" y2="1"><stop stop-color="#ecf8ff"/><stop offset="1" stop-color="#a1b9ed"/></linearGradient>
   <radialGradient id="${id}-light"><stop stop-color="#fffcdc" stop-opacity=".7"/><stop offset="1" stop-color="#fff" stop-opacity="0"/></radialGradient>
  </defs>
  <g mask="url(#${id}-mask)">
   <path d="M0 16H1300V570H0Z" fill="url(#${id}-sky)"/>
   <path d="M120 328Q534 359 1200 249V552H120Z" fill="#2a2153" opacity=".82"/>
   <path d="M120 355Q534 380 1200 282M120 394Q534 410 1200 327" stroke="${cone}" stroke-width="9" opacity=".6"/>
   <path d="M122 331Q534 358 1200 251" stroke="#fff4cf" stroke-dasharray="19 13" stroke-width="8" opacity=".82"/>
   <g fill="#191638">${crowd}</g>
   <path d="M0 459L1300 421V535H0Z" fill="#191634"/>
   <path d="M0 462L1300 424" stroke="#ac9ddc" stroke-width="6"/>
   <path d="M95 481L1250 447" stroke="${cone}" stroke-dasharray="56 21 9 23" stroke-width="8"/>
   <g fill="url(#${id}-light)"><circle cx="250" cy="260" r="115"/><circle cx="728" cy="200" r="122"/></g>
   <path d="M213 228L355 520H422L265 242ZM749 182L562 516H695L776 180Z" fill="#fff5c3" opacity=".1"/>
   <path d="M0 534L1300 494V850H0Z" fill="url(#${id}-wood)"/>
   <path d="M0 550L1300 515M0 587L1300 551M0 631L1300 595M0 685L1300 647M0 749L1300 713M1090 510L1300 712M880 514L1220 843M764 516L1010 843M256 524L-43 843M331 523L78 843" stroke="#8f432f" opacity=".48" stroke-width="4"/>
   <path d="M0 544L1300 504" stroke="#fff6cb" stroke-width="7"/>
   <path d="M388 533L620 526L829 846H161Z" fill="${paint}" opacity=".94" stroke="#fff6cf" stroke-width="8"/>
   <path d="M314 637L278 640M661 603L697 602M708 668L746 667M267 708L225 709M371 664C390 596 616 582 646 653" stroke="#fff8d5" stroke-width="7"/>
   <path d="M199 806Q401 626 789 777" stroke="#fff8cf" stroke-width="7"/>
   <path d="M336 626L688 613L704 638L327 650Z" fill="#fff6c4" opacity=".11"/>
   <path d="M608 169L733 299V491H688V320L598 236Z" fill="#394174" stroke="#17142e" stroke-width="11"/>
   <path d="M652 228L717 308V426" stroke="#989ed2" stroke-width="9"/>
   <path d="M679 379L726 374L747 384L752 507L677 510Z" fill="#262044" stroke="#16132e" stroke-width="8"/>
   <path d="M685 387L722 383L727 496L686 498Z" fill="${paint}"/>
   <path d="M691 393L716 390" stroke="#fff0d9" stroke-width="5"/>
  </g>
  <g stroke="#19142f">
   <path d="M338 135L655 123L669 135L664 322L340 331L328 315Z" fill="#59587e" stroke-width="10"/>
   <path d="M329 129L654 120L650 309L333 318Z" fill="url(#${id}-glass)" stroke-width="8"/>
   <path d="M344 144L640 135L636 295L348 303Z" stroke="#454477" stroke-width="6"/>
   <path d="M356 151L414 148L350 226ZM454 146L484 145L353 289L351 259ZM624 198L622 281L538 284Z" fill="#fff" opacity=".57" stroke="none"/>
   <path d="M431 273L430 193L556 189L557 269Z" fill="#8496bf" stroke-width="14"/>
   <path d="M431 273L430 193L556 189L557 269Z" stroke="#fff" stroke-width="7"/>
   <path d="M332 297L652 289V313L334 322Z" fill="#f46a30" stroke-width="7"/>
   <path d="M469 250H526V288H469Z" fill="#e24f26" stroke-width="7"/>
   <g class="rim-section">
   <ellipse cx="498" cy="282" rx="68" ry="13" stroke-width="19" fill="#422335"/>
   <ellipse cx="498" cy="282" rx="68" ry="13" stroke-width="9" stroke="#ff7829"/>
   </g>
  </g>
  <ellipse class="court-shadow" fill="#251538" opacity="0" rx="41" ry="10"/>
  <image class="three-ball" x="-60" y="-60" width="120" height="120" visibility="hidden"/>
  <g class="rim-section">
   <g transform="translate(498 288)">
   <g class="court-net">
    <path fill="#211239" fill-opacity=".19" stroke="#302442" stroke-width="8"/>
    <path stroke="#fffbed" stroke-width="4.3"/>
   </g>
   <path d="M-69 -6Q0 17 69 -6" stroke="#221433" stroke-width="21"/>
   <path d="M-69 -6Q0 17 69 -6" stroke="#ff6c30" stroke-width="12"/>
   <path d="M-65 -8Q-29 3 -8 2" stroke="#ffbb62" stroke-width="4"/>
   </g>
  </g>
  <path class="rim-contact" opacity="0" stroke="#fff5a8" stroke-width="7" d="M8 -19L14 -40M22 -11L46 -25M23 5L39 10"/>
 </svg>
 <canvas width="400" height="765"></canvas>
 </span>`
}

// The four finishes are illustrations. Timing is in ms from the release frame,
// coordinates are in the court's 770 x 765 viewBox. Axis +x points right.
const rimSide=finish=>finish==='right-rim'?1:finish==='left-rim'?-1:0
const rimTime=610
function rearFlight(finish,ms){
 const side=rimSide(finish)
 const clean=finish==='swish',near=finish==='toward-camera'
 const hit=rimTime,land=side?975:clean?855:920
 const contactX=498+side*35,contactY=side?270:282
 const floorX=side?498-side*135:clean?530:550
 const floorY=side?660:clean?616:631
 const radius=side?35:clean?33:39
 const clamp=u=>Math.max(0,Math.min(1,u))
 const t=ms-hit,after=ms-land
 let x,y,r,ground=floorY
 if(t<=0){
  // Ease the camera motion just before the rim so the contact reads on a phone.
  const u=ms/hit,v=u+.53*u**6*(1-u)
  // Launch at the raised fingertips. Keep the four existing rim targets.
  const releaseY=132-jumpHeight
  x=282+(contactX-282)*v*(1.55-.55*v)
  y=releaseY+(contactY-releaseY)*v-1530*v*(1-v)
  r=31+27.5*(1-v)**2
 }else if(after<=0){
  const u=t/(land-hit)
  x=contactX+(floorX-contactX)*u
  // The inside edge redirects the ball across the cylinder. A swish
  // maintains its downward speed instead of taking that impact.
  y=contactY+(floorY-radius-contactY)*u-(side?154:clean?24:69)*u*(1-u)
  r=31+(radius-31)*u*u
 }else if(clean){
  const u=clamp(after/530),roll=clamp((after-530)/160)
  x=floorX+102*u+30*roll*(2-roll)
  ground+=19*u
  r=radius
  y=ground-r-512*u*(1-u)
 }else if(side===1){
  // The left exit runs behind the shooter and below the score copy.
  const u=clamp(after/620),hop=clamp(after/267)
  // Carry the lateral spin along the baseline after the low bounce.
  x=floorX-u*(590+1150*u)
  r=radius+6*hop
  ground+=75*hop+6*u
  y=ground-r-304*hop*(1-hop)
 }else{
  // Project the rebound toward the near baseline. The rising scale and
  // advancing contact shadow put the ball at the viewer's feet on the close shot.
  const u=clamp(after/620)
  const depth=near?1/(1-.82*u):1/(1-.46*u)
  r=radius*depth
  x=floorX-(near?28:side*340)*u*depth
  ground+=(near?155:170)*u*depth
  y=ground-r-(near?645:531)*u*(1-u)*depth
 }
 const press=.14*clamp(1-Math.abs(after)/41)+(clean?.055*clamp(1-Math.abs(after-530)/30):0)
 let spin=-.42*Math.min(ms,hit)+(side?-side*.67:-.36)*Math.max(0,t)
 if(after>0){
  if(clean){
   const roll=clamp((after-530)/160)
   spin+=.36*after+.34*Math.min(after,530)+52*roll*(2-roll)
  }else if(near)spin+=.94*after
  else if(side===1)spin-=.00135*after*after
 }
 return {x,y,r,ground,spin,press,forward:near&&after>=0}
}

// Mesh rows share a fixed top cord. Change the height, width, twist and
// lateral displacement independently so the bottom can flip up through the net.
function drawMesh(net,side,clean,t){
 const pulse=(at,width)=>Math.exp(-(((t-at)/width)**2))
 const pull=clean?pulse(89,56):pulse(136,83)
 const flip=clean?pulse(213,73):.27*pulse(264,65)
 const settle=clean?pulse(325,58):0
 const kick=clean?pulse(425,66):0
 const sway=side?side*(9*pulse(55,39)-29*pull+13*flip):clean?7*pull+13*flip-6*settle:16*pull
 const coords=(row,col)=>{
  const v=row/4,twist=flip*v
  const w=(62-24*v)*(1+v*(.14*pull-.43*twist))
  const a=col/4
  const x=sway*v*v+w*a+twist*10*Math.sin(v*Math.PI)
  const y=3+v*(90+6*(1-a*a)+(clean?36:24)*pull+11*settle-9*kick)
    -flip*(90*v*v-12*v)+twist*a*10
  return [x.toFixed(1),y.toFixed(1)].join(' ')
 }
 let cords=''
 for(let row=0;row<4;row++){
  const start=row%2?-3:-4
  for(let col=start;col<=-start;col+=2){
   for(const next of [col-1,col+1]){
    if(Math.abs(next)<=4)cords+='M'+coords(row,col)+'L'+coords(row+1,next)
   }
  }
 }
 const edge='M'+coords(0,-4)+'L'+coords(2,-4)+'L'+coords(4,-4)
  +'Q'+coords(4,0)+' '+coords(4,4)+'L'+coords(2,4)+'L'+coords(0,4)
 net.children[0].setAttribute('d',edge)
 net.children[1].setAttribute('d',cords+edge)
}

function rearBasket(scene,set){
 const ball=scene.querySelector('.three-ball'),net=scene.querySelector('.court-net')
 const shadow=scene.querySelector('.court-shadow'),finish=scene.dataset.finish
 const rims=scene.querySelectorAll('.rim-section'),flash=scene.querySelector('.rim-contact')
 const side=rimSide(finish)
 const crop=document.createElement('canvas')
 crop.width=crop.height=120
 crop.getContext('2d').drawImage(set[5],234,15,120,120,0,0,120,120)
 ball.setAttribute('href',crop.toDataURL())
 const clamp=u=>Math.min(1,Math.max(0,u))
 let atRest=false
 return {seek(ms){
  const t=ms-rimTime
  const still=t<0||t>600
  if(!still||!atRest){
   drawMesh(net,side,finish==='swish',still?-1000:t)
   atRest=still
  }
  if(side){
   const shake=t<0?0:side*3*Math.sin(t*.071)*Math.exp(-t/65)
   for(const rim of rims)rim.setAttribute('transform',`rotate(${shake} 498 282)`)
   const progress=clamp(t/150)
   flash.setAttribute('opacity',t<0?0:1-progress*progress)
   flash.setAttribute('transform',`translate(${498+side*62} 274) scale(${side*(.66+progress)} ${.66+progress})`)
  }
  ball.setAttribute('visibility',ms<0?'hidden':'visible')
  if(ms<0)return
  const {x,y,r,ground,spin,press,forward}=rearFlight(finish,ms)
  // After the floor bounce the approaching ball can overlap the net.
  if(forward&&ball.nextElementSibling)ball.parentNode.append(ball)
  ball.setAttribute('transform',`translate(${x} ${y+r*press}) scale(${r*(1+press)/58.5} ${r*(1-press)/58.5}) rotate(${spin})`)
  const proximity=clamp(1-(ground-y-r)/(9*r))
  shadow.setAttribute('transform',`translate(${x} ${ground}) scale(${(1.45-proximity*.52)*r/33} ${r/33})`)
  shadow.setAttribute('opacity',.52*proximity)
 }}
}
function threeScene(e){
 if(e.threeAngle===0)return rearScene(e)
 // Cut to the illustrated ball only after the sprite ball has left the card.
 const {back,net,ring,ball,lip,burst}=basketParts()
 const rim='translate(598 300) scale(2.84) rotate(-9) translate(-104 -68)'
 return `<span class="shot-scene three-scene" data-angle="${e.threeAngle}" aria-hidden="true">
   <canvas width="400" height="765"></canvas>
   <svg class="shot-hoop" viewBox="0 0 770 765" fill="none">
    <g transform="translate(345 102) scale(2.54)">${burst}</g>
    <g transform="${rim}"><g class="three-mesh">${back}</g>${ring}</g>
    <g class="three-ball" opacity="0"><g transform="translate(-92 -47)">${ball}</g></g>
    <g transform="${rim}"><g class="three-mesh">${net}</g>${lip}</g>
    <g class="three-sign" opacity="0" stroke-linecap="round" stroke-linejoin="round">
     <path d="M-54 -20L-67 -29M-46 -37L-54 -52M-56 -2L-72 -2" stroke="#fff299" stroke-width="6"/>
     <path d="M56 -28L60 -16L72 -12L60 -8L56 4L52 -8L40 -12L52 -16Z" fill="#fff6ae"/>
     <g transform="translate(-50 -50)" stroke="#301733" stroke-width="4.3">
      <path fill="#ffca39" fill-rule="evenodd" d="M33 87Q23 82 14 67L6 55Q2 49 9 43Q4 35 14 28Q28 17 42 27L34 11C30 1 43 -3 47 7L58 32L57 9C57 -1 70 -1 71 9L72 34L80 17C85 8 96 14 92 24L82 56Q79 76 65 88L64 96L34 96ZM18 44C26 32 40 36 39 48C38 61 24 57 18 44Z"/>
      <path fill="#ff9427" stroke="none" d="M37 88Q65 82 76 58Q74 73 62 86V94H36Z"/>
      <path d="M9 43L18 44M31 56Q52 53 56 70M42 27L48 39M58 31L59 38M72 34L71 40" fill="none" stroke="#a34822" stroke-width="3"/>
     </g>
    </g>
   </svg>
  </span>`
}
function threeBasket(scene){
 const ball=scene.querySelector('.three-ball'),mesh=scene.querySelectorAll('.three-mesh')
 const sign=scene.querySelector('.three-sign')
 return {seek(ms){
  // Match the rear shot's release-to-rim time, then let the net slow the drop.
  const t=ms-rimTime
  const visible=t>=-380&&t<=245
  ball.setAttribute('opacity',visible?1:0)
  if(visible){
   const x=598+t*(t<0 ? .56 : .4),y=300+t*(t<0?2.55:2.05)+.002*t*t
   ball.setAttribute('transform',`translate(${x} ${y}) scale(${2.2+Math.min(t,0)*.002}) rotate(${-.56*t})`)
  }
  // Stretch and recoil around the fixed rim, keeping the mesh in front of the ball.
  const pull=t>0&&t<190?Math.sin(Math.PI*t/190):0
  const snap=t>145&&t<405?Math.sin(Math.PI*(t-145)/260)**2:0
  const warp=`translate(104 68) skewX(${4*pull-9*snap}) scale(${1+.11*pull-.09*snap} ${1+.25*pull-.36*snap}) translate(-104 -68)`
  for(const layer of mesh)layer.setAttribute('transform',warp)
  const u=Math.min(1,Math.max(0,(t-90)/300))
  const pop=1+(u-1)**2*(3*(u-1)+2)
  sign.setAttribute('opacity',Math.min(1,u*5))
  sign.setAttribute('transform',`translate(518 ${165-54*pop}) rotate(${24-36*pop}) scale(${1.65*pop})`)
 }}
}
function freeThrowScene(){
 const {back,net,ring,ball,lip,burst}=basketParts()
 const rim='translate(598 300) scale(2.84) rotate(-9) translate(-104 -68)'
 return `<span class="shot-scene" aria-hidden="true">
   <canvas width="400" height="765"></canvas>
   <svg class="shot-hoop" viewBox="0 0 770 765" fill="none">
    <g transform="translate(345 102) scale(2.54)">${burst}</g>
    <g transform="${rim}">${back}${ring}</g>
    <g class="shot-flight" opacity="0"><g transform="translate(-92 -47)">${ball}</g></g>
    <g transform="${rim}"><g class="shot-net">${net}</g>${lip}</g>
   </svg>
  </span>`
}
// Continue the ball's path from the shooter's fingertips to the rim.
// The first five frames still use the ball held in the source artwork.
function swish(scene){
 const ball=scene.querySelector('.shot-flight'),net=scene.querySelector('.shot-net')
 const flight=[]
 for(let i=0;i<=30;i++){
  const t=i/30
  const x=196+402*t*(1.55-.55*t),y=117-300*t+483*t*t
  flight.push({offset:.60*t,transform:`translate(${x}px,${y}px) scale(${2.02+.18*t}) rotate(${-195*t}deg)`,opacity:1})
 }
 flight.push(
  {offset:.73,transform:'translate(621px,417px) scale(1.98) rotate(-251deg)',opacity:1},
  {offset:.88,transform:'translate(643px,566px) scale(1.92) rotate(-311deg)',opacity:1},
  {offset:1,transform:'translate(657px,712px) scale(1.87) rotate(-355deg)',opacity:0}
 )
 const travel=ball.animate(flight,{duration:575,fill:'both'})
 const mesh=net.animate([
  {offset:0,transform:'none'},
  {offset:.56,transform:'none'},
  {offset:.74,transform:'skewX(11deg) scale(1.12,1.27)'},
  {offset:.88,transform:'skewX(-7deg) scale(.98,.94)'},
  {offset:1,transform:'none'}
 ],{duration:575,fill:'both'})
 // Drive the ball and net from the same clock as the shooter, including after a pause.
 const effects=[travel,mesh]
 for(const effect of effects)effect.pause()
 let last
 return {seek(ms){
  const time=ms<0?-1:Math.min(ms,575)
  if(time===last)return
  if(last===undefined||last<0)ball.style.visibility=time<0?'hidden':'visible'
  last=time
  if(ms>=0)for(const effect of effects)effect.currentTime=time
 }}
}
function artwork(e){
 if(e.points===2)return playerArt(e)
 const score=e.points>0,timeout=e.icon==='🛑',note=e.icon==='📋'
 const {back,net,ring,ball,lip,burst}=basketParts()
 const rim=`<g transform="rotate(-9 92 90)">${back}${net}${ring}<g class="basketball">${ball}</g>${lip}</g>`
 const whistle=`<g transform="rotate(-22 90 70)" stroke="#271337" stroke-width="4" stroke-linejoin="round">
 <circle cx="38" cy="77" r="11" fill="none" stroke="#fff6d8" stroke-width="6"/>
 <path d="M72 40H145L150 66L103 74A33 33 0 1 1 72 40" fill="#ff6d33"/>
 <path fill="#ffc453" d="M72 40H145V54H92L72 40"/>
 <circle cx="72" cy="73" r="21" fill="#ffab49"/><path d="M57 71Q61 57 74 59" stroke="#ffedac" stroke-linecap="round" fill="none"/>
 <path d="M101 41H115V53H101Z" fill="#321334"/>
 </g><path d="M66 22L60 8M82 21L87 7M51 31L39 26" stroke="#ffe780" stroke-width="5" stroke-linecap="round"/>`
 if(e.icon==='🥊')return playerArt(e,whistle)
 const pause=`<g transform="rotate(10 94 68)"><circle cx="92" cy="69" r="45" fill="#ff9e38" stroke="#2d173c" stroke-width="4"/><circle cx="92" cy="69" r="35" fill="#39235a" stroke="#fff" stroke-width="3"/><path d="M82 53V85M103 53V85" stroke="white" stroke-width="10"/></g>`
 return `<svg class="art" aria-hidden="true" viewBox="0 0 164 138" fill="none">
 ${burst}
 ${score?rim:timeout||note?pause:whistle}</svg>`
}
function renderPlays(panel,focus=''){
 panel.cleanup?.()
 const index=panel.dataset.index,events=games[index],g=DATA.games[index],opp=opponent(g),final=events.at(-1)
 const qtr=[...new Set(events.map(e=>e.q))],peak=Math.max(0,...events.map(e=>e.diff)),low=Math.min(0,...events.map(e=>e.diff))
 const range=q=>events.filter(e=>e.q===q)
 const under=range(final.q).filter(e=>e.points).slice(-6)[0]?.idx??final.idx
 const runs=[]
 for(const event of events){
  if(!event.points)continue
  if(runs.at(-1)?.side!==event.side)runs.push({side:event.side,team:event.team,first:event.idx,total:0})
  const run=runs.at(-1)
  run.total+=event.points
  run.end=event.idx
 }
 const best=['KOG','Opponent'].map(team=>runs.filter(r=>r.side===team).sort((a,b)=>b.total-a.total)[0]).filter(Boolean)
 const teamList=['KOG','Opponent'].map(side=>`<optgroup label="${side==='KOG'?'KOG':opp}">`+Object.entries(DATA.logs[index].rosters[side]).filter(([n])=>events.some(e=>e.n===n&&e.side===side)).map(([n,name])=>`<option value="${side},${n}">${shirtLabel(n)}${name}</option>`).join('')+'</optgroup>').join('')
 const x3=i=>3+(i+1)*314/events.length
 const svgY=v=>4+(peak-v)*66/(peak-low)
 const base=svgY(0)
 const curve='M3 '+base+events.map(e=>' H'+x3(e.idx)+' V'+svgY(e.diff)).join('')
 const quarterLines=qtr.map(q=>{
  const seq=range(q),start=x3(seq[0].idx-1),end=x3(seq.at(-1).idx)
  return `<path stroke="#514965" stroke-dasharray="3 4" d="M${end} 0V74"/><text x="${(end+start)/2}" y="90" font-size="12" fill="#c6c3d6" text-anchor="middle">${periodLabel(q)}</text>`
 }).join('')
 const glyphs={
  prev:'M17 5l-8 7 8 7z M6 5v14',next:'M7 5l8 7-8 7z M18 5v14',start:'M7 4L20 12 7 20Z',pause:'M7 5H10V19H7ZM14 5H17V19H14Z'
 }
 const icon=k=>`<svg width="20" height="20" viewBox="0 0 24 24" fill="currentColor" stroke="currentColor" stroke-linejoin="round" stroke-width="1.7" aria-hidden="true"><path d="${glyphs[k]}"/></svg>`
 const title=panel.closest('section')
 title.classList.add('replay')
 const summary=title.querySelector('.headline')
 panel.innerHTML=`<div class="now" aria-live="polite"></div>
 <div class="frame"></div>
 <div class="reel-top"><span class="play-count"></span><span>Swipe through plays</span></div>
 <div class="rail" role="group" aria-label="Game timeline, in play order" tabindex="0"><div class="track"></div></div>
 <div class="transport"><button class="prev" aria-label="Previous play">${icon('prev')}</button><button class="go"></button><button class="next" aria-label="Next play">${icon('next')}</button></div>
 <div class="periods">${[...qtr.map(periodLabel),'Finish'].map((v,n)=>`<button data-period="${qtr[n]??-1}">${v}</button>`).join('')}</div>
 <div class="filters"><select aria-label="Filter by player"><option value="">All players</option>${teamList}</select><button aria-pressed="false">Scoring only</button></div>
 <div class="plot">
 <div class="row"><b>Lead tracker</b><small>${final.changes} lead changes</small></div>
 <div class="row tags"><span class="mint">● KOG +${peak}</span><span class="red">● ${opp} +${-low}</span></div>
 <svg role="img" aria-label="KOG margin in play order. Biggest lead ${peak}, largest deficit ${-low}." viewBox="0 0 320 96">
 <defs><linearGradient id="tone${index}" gradientUnits="userSpaceOnUse" x1="0" y1="0" x2="0" y2="74"><stop offset="${base/74}" stop-color="#57e5ac"/><stop offset="${base/74}" stop-color="#ff867e"/></linearGradient></defs>
 ${quarterLines}<path d="${curve} V${base}H3Z" fill="url(#tone${index})" opacity=".22"/>
 <path stroke="#9893aa" d="M0 ${base}H320"/><path d="${curve}" fill="none" stroke="url(#tone${index})" stroke-width="1.8" stroke-linejoin="round"/>
 <path class="marker" stroke="white" opacity=".85"/><circle class="pin" r="4" fill="white" stroke="#181624" stroke-width="1.5"/></svg>
 <small>Each step represents a recorded play. Clock times are unavailable.</small></div>
 <div class="runs"><small>Best runs</small>${best.map((r,j)=>`<button data-run="${j}">${r.team} ${r.total}–0</button>`).join("")}</div>
 ${DATA.logs[index].periodNote?`<details class="note"><summary>Why the quarter scores differ</summary><small>${DATA.logs[index].periodNote} This view follows the log.</small></details>`:''}
 <details class="longlist"><summary>Full play log · KOG score first</summary><div class="feed"></div></details>`
 el('.longlist').before(summary)
 function el(s){return panel.querySelector(s)}
 const rail=el('.rail'),track=el('.track'),filter=el('select'),scoring=el('.filters button'),go=el('.go')
 let list=[],pos=-1,only=false,timer=null,drag=null,step=0,skip=false
 const reduced=matchMedia('(prefers-reduced-motion: reduce)')
 const getStep=()=>track.firstElementChild?.getBoundingClientRect().width||0
 const whom=e=>e.name?`<button class="who" data-player="${index},${e.side},${e.n}">${shirtLabel(e.n)}${e.name}</button>`:`<span class="who">${e.team}</span>`
 function explanation(e){
  const count=events.slice(0,e.idx+1).filter(t=>t.n===e.n&&t.side===e.side)
  const pts=count.reduce((s,t)=>s+t.points,0)
  const fouls=count.filter(k=>k.icon==='🥊').length
  const run=runs.find(r=>r.first<=e.idx&&r.end>=e.idx)
  const amount=run?events.slice(run.first,e.idx+1).reduce((s,t)=>s+t.points,0):0
  const ahead=e.diff>0?'KOG':opp
  if(e.idx===final.idx)return `Final · ${ahead} by ${Math.abs(e.diff)}`
  if(e.tag==='Tied')return `Tie game · ${pts} pts so far`
  if(e.tag)return `Lead change · ${ahead} by ${Math.abs(e.diff)}`
  if(e.label==='Score sheet entry #12 / #20')return 'Recorded as #12 / #20'
  if(!e.points)return e.icon==='🥊'?`${fouls} foul${fouls===1?'':'s'} · ${pts} pts`:e.diff?`${ahead} lead by ${Math.abs(e.diff)}`:'All square'
  if(amount>=6)return `${e.team} on a ${amount}–0 run`
  if(e.diff===peak||e.diff===low)return `${ahead}’s largest lead · ${Math.abs(e.diff)} pts`
  return `${pts} pts · ${ahead} lead by ${Math.abs(e.diff)}`
 }
 function controls(){
  el('.prev').disabled=pos<=0
  el('.next').disabled=pos>=list.length-1
  go.disabled=list.length<2
  go.innerHTML=timer?icon('pause')+' Pause':icon('start')+(pos===list.length-1?' Replay':' Play')
 }
 function stop(){clearTimeout(timer);timer=null;controls()}
 function paint(k,force=false){
  if(!list[k]||(!force&&pos===k))return
  track.children[pos]?.removeAttribute('aria-current')
  pos=k
  const e=list[k],node=track.children[k]
  node.setAttribute('aria-current','step')
  const [ours,theirs]=e.score.split('–'),isKog=e.side==='KOG'
  const playName=e.icon==='📋'?'Score entry':e.points===3?'Three!':e.points===2?'Two points':e.points===1?'Free throw':e.label==='Personal foul'?'Foul':e.label.replace('Score sheet entry','Entry')
  el('.now').innerHTML=`<div class="our-score"><span>KOG</span>${ours}</div><div class="mid"><b>${periodLabel(e.q)}</b><small>${e.diff===0?'Tied':(e.diff>0?'KOG':opp)+' +'+Math.abs(e.diff)}</small></div><div class="their-score">${theirs}<span>${opp}</span></div>`
  if(e.points!==1&&e.points!==3)panel.shotVisit=null
  else if(panel.shotVisit?.play!==e.idx)panel.shotVisit={play:e.idx,elapsed:0,still:false}
  el('.frame').className='frame '+(isKog?'us':'them')
  el('.frame').innerHTML=`${e.points===1||e.points===3?foulShot.markup(e,index):artwork(e)}<div class="story-copy"><div class="cap">${e.team} ${e.points?' &nbsp; +'+e.points+(e.points===1?' PT':' PTS'):''}</div><h2 class="${playName.length>12?'long':''}">${playName}</h2>${whom(e)}<div class="insight">${explanation(e)}</div></div>`
  foulShot.sync()
  el('.play-count').textContent=list.length===events.length?`Play ${e.idx+1} of ${events.length}`:`Play ${k+1} of ${list.length}`
  panel.querySelectorAll('[data-period]').forEach(b=>b.setAttribute('aria-pressed',+b.dataset.period===e.q))
  el('.marker').setAttribute('d',`M${x3(e.idx)} 0V74`)
  el('.pin').setAttribute('cx',x3(e.idx));el('.pin').setAttribute('cy',svgY(e.diff))
  if(k===list.length-1)stop()
  else controls()
 }
 const center=(k,smooth=false)=>{
  step=getStep()||step
  if(k<0||k>=list.length)return
  const soft=smooth&&!reduced.matches&&Math.abs(k-pos)===1
  rail.scrollTo({left:step*k,behavior:soft?'smooth':'instant'})
  if(!soft)paint(k,true)
 }
 function fill(target){
  stop()
  const keep=events.filter(e=>!filter.value||e.side+','+e.n===filter.value)
  scoring.disabled=!keep.some(e=>e.points)
  if(scoring.disabled)only=false
  scoring.setAttribute('aria-pressed',only)
  list=keep.filter(e=>!only||e.points)
  pos=-1
  track.innerHTML=list.map((e,j)=>{
   const split=j>0&&e.q!==list[j-1].q
   return `<button type="button" class="dot ${e.side==='KOG'?'us':'them'}${split?' split':''}" tabindex="-1" data-pos="${j}" aria-label="${periodLabel(e.q)}, ${e.team}, ${e.name||''}, ${e.label}, ${e.score}">
   ${split?`<span class="division">${periodLabel(e.q)}</span>`:''}<i></i>
   <span class="station"><span class="symbol">${e.icon}</span><b>${e.score}</b></span></button>`
  }).join('')
  let slot=list.findIndex(e=>e.idx>=target)
  center(slot===-1?list.length-1:slot)
 }
 function jump(target){
  filter.value='';only=false
  fill(target)
 }
 rail.onscroll=()=>{
  if(rail.clientWidth&&step===getStep())paint(Math.round(rail.scrollLeft/step))
 }
 function shift(delta){
  stop();center(pos+delta,true)
 }
 rail.onkeydown=ev=>{
  if(!['ArrowLeft','ArrowRight','Home','End'].includes(ev.key))return
  ev.preventDefault();stop()
  if(ev.key==='Home'||ev.key==='End')center(ev.key==='Home'?0:list.length-1)
  else shift(ev.key==='ArrowRight'?1:-1)
 }
 rail.onclick=ev=>{
  const button=ev.target.closest('.dot')
  if(!button||skip)return
  stop()
  const k=+button.dataset.pos
  if(k===pos&&list[pos].n){const e=list[pos];playerCard([index,e.side,e.n].join(','))}
  else center(k,true)
 }
 rail.onpointerdown=e=>{
  stop();skip=false
  if(e.pointerType==='mouse'&&e.button===0)drag={x:e.clientX,left:rail.scrollLeft}
 }
 rail.onpointermove=e=>{
  if(!drag)return
  const dx=drag.x-e.clientX
  if(!skip&&Math.abs(dx)<4)return
  skip=true;rail.setPointerCapture(e.pointerId)
  rail.classList.add('dragging')
  rail.scrollLeft=drag.left+dx
 }
 rail.onlostpointercapture=rail.onpointercancel=rail.onpointerup=()=>{
  if(drag&&skip){
   const landing=Math.round(rail.scrollLeft/step)
   rail.classList.remove('dragging');center(landing)
  }
  drag=null
 }
 rail.onwheel=()=>stop()
 el('.prev').onclick=()=>shift(-1)
 el('.next').onclick=()=>shift(1)
 go.onclick=()=>{
  if(timer){stop();return}
  if(pos===list.length-1)center(0)
  function advance(k){
   timer=setTimeout(()=>{
    if(!title.classList.contains('on')||document.hidden||dialog.open||pos===list.length-1)return stop()
    const next=pos+1
    center(next,true)
    if(timer)advance(next)
   },list[k]?.points===3?threeDuration+350:1550)
  }
  advance(pos)
  controls()
 }
 el('.periods').onclick=e=>{
  const q=Number(e.target.dataset.period)
  if(q)jump(q===-1?under:range(q)[0].idx)
 }
 scoring.onclick=()=>{only=!only;fill(list[pos].idx)}
 filter.onchange=()=>fill(0)
 el('.runs').onclick=e=>{
  const button=e.target.closest('[data-run]')
  if(button){
   jump(best[button.dataset.run].first)
   title.scrollIntoView({block:'start'})
  }
 }
 el('.plot svg').onclick=e=>{
  const bounds=e.currentTarget.getBoundingClientRect()
  jump(Math.max(0,Math.round(((e.clientX-bounds.left)/bounds.width*320-3)*events.length/314)-1))
  title.scrollIntoView({block:'start'})
 }
 let prev=0
 el('.feed').innerHTML=events.map(e=>{
   const term=e.side==='KOG'?'mint':'red'
   let header=''
   if(e.q!==prev){
    const seq=range(e.q)
    const sum=side=>seq.reduce((v,k)=>v+(k.side===side?k.points:0),0)
    header=`<div class="row cap period-title"><b>${periodLabel(e.q)} · Period score</b><span>KOG ${sum('KOG')}–${sum('Opponent')} ${opp}</span></div>`
    prev=e.q
   }
   return header+`<div class="event ${e.tag?'decisive':''}"><span class="icon">${e.icon}</span><div><small><b class="${term}">${e.team}</b> · ${e.label}</small>
   ${e.name?`<button class="player-name" data-player="${index},${e.side},${e.n}">${e.name}</button>`:''}</div>
   <button class="jump" data-event="${e.idx}" aria-label="Show play ${e.idx+1}">${e.score}<small class="a">${e.tag}</small></button></div>`
 }).join('')
 el('.feed').onclick=e=>{
  const node=e.target.closest('[data-event]')
  if(node){jump(+node.dataset.event);title.scrollIntoView({block:'start'})}
 }
 panel.onpointerdown=e=>{if(timer&&!go.contains(e.target))stop()}
 let swipe
 const frame=el('.frame')
 frame.onpointerdown=e=>{swipe={x:e.clientX,y:e.clientY}}
 frame.onpointercancel=()=>{swipe=null}
 frame.onpointerup=e=>{
  if(!swipe)return
  const dx=e.clientX-swipe.x
  if(Math.abs(dx)>34&&Math.abs(dx)>Math.abs(e.clientY-swipe.y)){
   frame.addEventListener('click',ev=>{ev.preventDefault();ev.stopPropagation()},{once:true,signal:AbortSignal.timeout(350)})
   shift(dx<0?1:-1)
  }
  swipe=null
 }
 panel.pause=stop
 const size=new ResizeObserver(()=>{if(rail.clientWidth){step=getStep();rail.scrollTo({left:step*pos,behavior:"instant"})}})
 size.observe(rail)
 panel.cleanup=()=>{stop();size.disconnect()}
 filter.value=focus
 fill(focus?0:under)

}
function pauseAll(){document.querySelectorAll('.flow').forEach(p=>p.pause?.())}
window.addEventListener('hashchange',pauseAll)
document.addEventListener('visibilitychange',pauseAll)
window.addEventListener('pagehide',pauseAll)
show()
