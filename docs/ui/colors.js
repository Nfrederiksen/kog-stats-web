// The season file is shared. Only changed teams are previewed in this browser.
const jerseyColors = (() => {
  const fallback = '#e5233d'
  const storageKey = 'kog:jerseys:' + DATA.season
  const list = document.querySelector('#kit-list')
  const status = document.querySelector('#kit-status')
  const reset = document.querySelector('#kit-reset')
  const output = document.querySelector('#kit-publish textarea')
  const inputs = new Map()
  const valid = value => typeof value === 'string' && /^#[0-9a-f]{6}$/i.test(value)
  const shared = new Map()
  const preview = new Map()
  const primary = name => preview.get(name) || shared.get(name) || fallback
  let available = false

  function palette(name) {
    const color = primary(name)
    const rgb = color.slice(1).match(/../g).map(hex => parseInt(hex,16))
    const [r,g,b] = rgb
    const darkTrim = .299*r + .587*g + .114*b >= 160
    const trim = darkTrim ? '#000000' : '#ffffff'
    const blend = (v,amount) => 'rgb(' + rgb.map(c => Math.round(c + (v-c)*amount)).join(',') + ')'
    return {color, rgb, darkTrim, trim, shadow:blend(0,.29), light:blend(255,.24)}
  }

  function refresh() {
    const settings = {}
    for (const [name,row] of inputs) {
      const {color,trim} = palette(name)
      row.style.setProperty('--primary',color)
      row.style.setProperty('--trim',trim)
      row.querySelector('input').value = color
      row.querySelector('small').textContent = color.toUpperCase()
      settings[name] = color
    }
    output.value = JSON.stringify(settings,null,2) + '\n'
    reset.disabled = !preview.size
    status.textContent = preview.size ? 'Preview saved on this device' : 'Season colors · ' + inputs.size + ' teams'
    try {
      if (preview.size) localStorage.setItem(storageKey,JSON.stringify(Object.fromEntries(preview)))
      else localStorage.removeItem(storageKey)
    } catch { status.textContent = 'Preview for this visit only' }
    if (!available) status.textContent = 'Season colors unavailable. Local preview only.'
    // Clear hidden replays so that the next visit draws the new uniforms.
    for (const panel of document.querySelectorAll('.flow:not(:empty)')) {
      panel.cleanup?.()
      const headline = panel.querySelector('.headline')
      if (headline) panel.before(headline)
      panel.replaceChildren()
      panel.pause = panel.cleanup = null
      panel.shotVisit = null
    }
  }

  async function load() {
    try {
      const res = await fetch('data/' + DATA.season + '/opponent_colors.json',{cache:'no-store'})
      if (!res.ok) throw Error(res.status)
      const config = await res.json()
      for (const name of DATA.opponents) {
        if (valid(config[name])) shared.set(name,config[name].toLowerCase())
      }
      available = true
    } catch { document.querySelector('#kit-publish').hidden = true }
    let saved
    try { saved = JSON.parse(localStorage.getItem(storageKey)) } catch {}
    for (const name of DATA.opponents) {
      if (valid(saved?.[name]) && saved[name] !== primary(name)) preview.set(name,saved[name])
      const row = document.createElement('label')
      row.className = 'kit-row'
      row.innerHTML = `<svg viewBox="0 0 56 60" aria-hidden="true">
        <path d="M7 4L19 1Q28 16 37 1L49 4Q45 20 54 25L50 57Q28 60 6 57L2 25Q11 20 7 4Z" fill="var(--primary)" stroke="#ffffff55"/>
        <path d="M9 5Q13 21 5 26L9 56M47 5Q43 21 51 26L47 56M17 3Q28 21 39 3" fill="none" stroke="var(--trim)" stroke-width="4"/>
        <path d="M10 44L33 52L19 44L47 38V56H10Z" fill="#171526" opacity=".16"/>
        <text x="28" y="39" text-anchor="middle" fill="var(--trim)" font-size="21" font-weight="900">23</text>
      </svg><span><b></b><small></small></span><input type="color">`
      row.querySelector('b').textContent = name
      const input = row.querySelector('input')
      input.setAttribute('aria-label',name+' primary color')
      input.addEventListener('input', () => {
        if (input.value === (shared.get(name) || fallback)) preview.delete(name)
        else preview.set(name,input.value)
        refresh()
      })
      inputs.set(name,row)
      list.append(row)
    }
    refresh()
    if (document.querySelector('section.on .flow')) show()
  }
  reset.onclick = () => { preview.clear(); refresh() }
  document.querySelector('#kit-copy').onclick = async () => {
    const message = document.querySelector('#kit-message')
    try {
      await navigator.clipboard.writeText(output.value)
      message.textContent = 'Copied. Paste into the GitHub file to publish.'
    } catch {
      output.select()
      message.textContent = 'Copy the selected text and paste it into the GitHub file.'
    }
  }
  return {palette,ready:load()}
})()
