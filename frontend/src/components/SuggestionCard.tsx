interface Props {
  campo: string
  valorAtual: string | null
  valorCorreto: number
  justificativa: string
  applied: boolean | null  // null = pending, true = aceito, false = rejeitado
  onAccept: () => void
  onReject: () => void
}

function formatBR(v: number | null): string {
  if (v === null || v === undefined || Number.isNaN(v)) return '—'
  return v.toLocaleString('pt-BR', { minimumFractionDigits: 2, maximumFractionDigits: 2 })
}

export default function SuggestionCard({
  campo, valorAtual, valorCorreto, justificativa, applied, onAccept, onReject,
}: Props) {
  const atual = valorAtual != null && valorAtual !== '' ? parseFloat(valorAtual) : null
  const isDone = applied !== null

  return (
    <div className={`my-2 rounded-xl border px-3 py-2.5 ${
      applied === true  ? 'bg-emerald-50 border-emerald-200' :
      applied === false ? 'bg-gray-50  border-gray-200 opacity-60' :
                          'bg-blue-50  border-blue-200'
    }`}>
      <div className="flex items-center gap-1.5 mb-1.5">
        <svg className="w-3.5 h-3.5 text-blue-600 shrink-0" fill="none" stroke="currentColor" viewBox="0 0 24 24">
          <path strokeLinecap="round" strokeLinejoin="round" strokeWidth={2} d="M13 16h-1v-4h-1m1-4h.01M21 12a9 9 0 11-18 0 9 9 0 0118 0z" />
        </svg>
        <span className="text-[11px] font-semibold uppercase tracking-wide text-blue-700">
          Sugestão de correção
        </span>
      </div>

      <div className="text-xs text-gray-700 font-mono mb-1">{campo}</div>

      <div className="flex items-center gap-2 text-sm font-medium tabular-nums mb-1.5">
        <span className="text-gray-500 line-through">{formatBR(atual)}</span>
        <svg className="w-3 h-3 text-gray-400 shrink-0" fill="none" stroke="currentColor" viewBox="0 0 24 24">
          <path strokeLinecap="round" strokeLinejoin="round" strokeWidth={2} d="M17 8l4 4m0 0l-4 4m4-4H3" />
        </svg>
        <span className="text-gray-900 font-semibold">{formatBR(valorCorreto)}</span>
      </div>

      <div className="text-[11px] text-gray-600 leading-snug mb-2">{justificativa}</div>

      {isDone ? (
        <div className={`text-[11px] font-medium ${applied ? 'text-emerald-700' : 'text-gray-500'}`}>
          {applied ? '✓ Aplicado' : 'Rejeitado'}
        </div>
      ) : (
        <div className="flex gap-1.5">
          <button
            onClick={onAccept}
            className="flex-1 text-[11px] font-semibold bg-emerald-600 text-white px-2.5 py-1 rounded-md hover:bg-emerald-700 transition-colors"
          >
            Aceitar
          </button>
          <button
            onClick={onReject}
            className="flex-1 text-[11px] font-medium bg-white text-gray-600 border border-gray-200 px-2.5 py-1 rounded-md hover:bg-gray-50 transition-colors"
          >
            Rejeitar
          </button>
        </div>
      )}
    </div>
  )
}
