import { Badge } from '../../components/ui/Badge'

/** Costs are shown only when the provider returns the billed amount; others are token-only. */
export function CostHint({ reportsCost }: { reportsCost: boolean }) {
  return reportsCost ? (
    <Badge tone="success" title="Response của provider có chi phí thực tế của từng lần gọi">
      Provider báo chi phí thực tế
    </Badge>
  ) : (
    <Badge tone="neutral" title="Provider không trả chi phí trong response; chỉ ghi nhận số token">
      Chỉ đếm token (provider không trả chi phí)
    </Badge>
  )
}
