export interface CronPreset {
  label: string
  value: string
}

export const CRON_PRESETS: readonly CronPreset[] = [
  { label: 'Mỗi giờ', value: '0 * * * *' },
  { label: 'Hằng ngày lúc 2h', value: '0 2 * * *' },
  { label: 'Hằng tuần (thứ 2, 2h)', value: '0 2 * * 1' },
]

const WEEKDAYS = ['Chủ nhật', 'Thứ 2', 'Thứ 3', 'Thứ 4', 'Thứ 5', 'Thứ 6', 'Thứ 7']
const NUM = /^\d+$/

function pad(n: string): string {
  return n.padStart(2, '0')
}

/** Best-effort Vietnamese description for common cron shapes; null when unrecognized. */
export function describeCron(expr: string): string | null {
  const parts = expr.trim().split(/\s+/)
  if (parts.length !== 5) return null
  const [minute, hour, dom, month, dow] = parts
  const everyN = /^\*\/(\d+)$/

  if (month !== '*') return null
  if (minute === '*' && hour === '*' && dom === '*' && dow === '*') return 'Mỗi phút'
  const stepMin = minute.match(everyN)
  if (stepMin && hour === '*' && dom === '*' && dow === '*') return `Mỗi ${stepMin[1]} phút`
  if (!NUM.test(minute)) return null
  const stepHour = hour.match(everyN)
  if (stepHour && dom === '*' && dow === '*') return `Mỗi ${stepHour[1]} giờ, phút ${minute}`
  if (hour === '*' && dom === '*' && dow === '*') return `Mỗi giờ, phút ${minute}`
  if (!NUM.test(hour)) return null
  const time = `${pad(hour)}:${pad(minute)}`
  if (dom === '*' && dow === '*') return `Hằng ngày lúc ${time}`
  if (dom === '*' && NUM.test(dow) && Number(dow) <= 7) return `${WEEKDAYS[Number(dow) % 7]} hằng tuần lúc ${time}`
  if (dom === '*' && dow === '1-5') return `Thứ 2–6 lúc ${time}`
  if (NUM.test(dom) && dow === '*') return `Ngày ${dom} hằng tháng lúc ${time}`
  return null
}
